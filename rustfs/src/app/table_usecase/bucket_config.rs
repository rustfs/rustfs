// Copyright 2024 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Catalog discovery configuration and table-bucket lifecycle (enable, disable, cleanup, retirement).

use super::*;
use crate::storage::storage_api::contract::bucket::{BucketOperations as _, BucketOptions};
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

#[cfg(test)]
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

pub(super) async fn set_table_bucket_marker(
    store: &ECStore,
    bucket: &str,
    publication: &dyn crate::table_catalog::TableCommitPublication,
    enabled: bool,
) -> S3Result<()> {
    let marker = if enabled {
        crate::table_catalog::table_bucket_marker_json()
            .map_err(|err| s3_error!(InternalError, "failed to serialize table bucket marker: {}", err))?
    } else {
        Vec::new()
    };
    store
        .update_bucket_metadata_config_validated(bucket, crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG, marker, || {
            if publication.holds_table_bucket(bucket) {
                Ok(())
            } else {
                Err(crate::app::storage_api::table_usecase::StorageError::other(
                    "table bucket publication fence was lost",
                ))
            }
        })
        .await
        .map(|_| ())
        .map_err(|err| {
            if enabled {
                s3_error!(InvalidRequest, "failed to enable table bucket {bucket}: {}", err)
            } else {
                ApiError::other(format!("failed to disable table bucket: {err}")).into()
            }
        })
}

/// Whether the persisted metadata of `bucket` has the table marker. A node's cached metadata can
/// miss a change that another node made.
async fn table_bucket_marker_persisted(
    store: &ECStore,
    bucket: &str,
) -> Result<bool, crate::app::storage_api::table_usecase::StorageError> {
    match store.get_bucket_metadata_from_disk(bucket).await {
        Ok(metadata) => Ok(metadata.table_bucket_enabled()),
        Err(crate::app::storage_api::table_usecase::StorageError::ConfigNotFound) => Ok(false),
        Err(err) => Err(err),
    }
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
        let pending = || {
            s3_error!(
                ServiceUnavailable,
                "table bucket {} is still being enabled: {}",
                bucket,
                TABLE_BUCKET_ENABLEMENT_PENDING
            )
        };
        match store.get_table_bucket(bucket).await.map_err(catalog_store_error)? {
            Some(entry) if entry.state == crate::table_catalog::TableCatalogEntryState::Active => return Ok(()),
            // Its completer finishes it. Starting one here covers an enable or delete that stopped
            // before starting its own; a running one is not duplicated.
            Some(entry) if entry.state == crate::table_catalog::TableCatalogEntryState::Enabling => {
                spawn_table_bucket_enablement_completer(TableBucketEnablementContext::for_store(store), bucket.to_string());
                return Err(pending());
            }
            Some(_) => return Err(table_bucket_not_found(bucket)),
            // A marker without an entry has no completer yet: start one with this server's
            // context and try once inline. `NotFound` means a concurrent request stored the entry.
            None => match store.ensure_table_bucket(enabling_table_bucket_entry(bucket)).await {
                Ok(()) | Err(crate::table_catalog::TableCatalogStoreError::NotFound(_)) => {}
                Err(err) => return Err(catalog_store_error(err)),
            },
        }
        let context = TableBucketEnablementContext::for_store(store);
        spawn_table_bucket_enablement_completer(context.clone(), bucket.to_string());
        match complete_table_bucket_enablement(&context, store, bucket).await {
            TableBucketEnablement::Active => Ok(()),
            TableBucketEnablement::Inactive => Err(table_bucket_not_found(bucket)),
            TableBucketEnablement::Pending(_) => Err(pending()),
        }
    })
}

fn table_bucket_not_found(bucket: &str) -> S3Error {
    catalog_store_error(crate::table_catalog::TableCatalogStoreError::NotFound(format!("table bucket {bucket}")))
}

/// A new `Enabling` entry. Its creation time makes each enablement's bytes, and so the version
/// its activation is conditional on, differ from an earlier one of a deleted same-named bucket.
fn enabling_table_bucket_entry(bucket: &str) -> crate::table_catalog::TableBucketEntry {
    let now = time::OffsetDateTime::now_utc()
        .format(&time::format_description::well_known::Rfc3339)
        .ok();
    crate::table_catalog::TableBucketEntry {
        state: crate::table_catalog::TableCatalogEntryState::Enabling,
        created_at: now.clone(),
        updated_at: now,
        ..table_bucket_entry_from_metadata_marker(bucket)
    }
}

/// What table-bucket enablement needs from the server it runs in.
#[derive(Clone)]
pub(crate) struct TableBucketEnablementContext {
    /// `None` when the owning server is unknown, which leaves enablement pending outside tests.
    object_store: Option<std::sync::Arc<ECStore>>,
    /// Supplies the current peers on each attempt.
    app: Option<crate::app::runtime_sources::AppContext>,
    /// A server whose application context, once installed, supplies the peers.
    server: Option<std::sync::Arc<crate::runtime_sources::ServerContextSlot>>,
    multi_node: bool,
    drain_timeout: std::time::Duration,
}

impl TableBucketEnablementContext {
    /// The server that owns `object_store`, with the request's application context if it has one.
    pub(crate) fn for_request(
        object_store: std::sync::Arc<ECStore>,
        app_context: Option<&crate::app::runtime_sources::AppContext>,
    ) -> Self {
        Self {
            app: app_context.cloned(),
            server: None,
            multi_node: multi_node(&object_store),
            object_store: Some(object_store),
            drain_timeout: crate::storage::storage_api::get_lock_acquire_timeout(),
        }
    }

    /// For a startup task, which can run before the server installs its application context.
    pub(crate) fn for_server(
        object_store: std::sync::Arc<ECStore>,
        server: std::sync::Arc<crate::runtime_sources::ServerContextSlot>,
    ) -> Self {
        Self {
            server: Some(server),
            ..Self::for_request(object_store, None)
        }
    }

    /// The server that owns `store`, never another server of this process.
    fn for_store<S: crate::table_catalog::TableCatalogStore + ?Sized>(store: &S) -> Self {
        #[cfg(test)]
        if let Some(context) = TABLE_BUCKET_ENABLEMENT_TEST_CONTEXT.lock().clone() {
            return context;
        }
        let owner = store.owner();
        match owner.and_then(|owner| owner.downcast_ref::<crate::app::runtime_sources::AppContext>()) {
            Some(context) => Self::for_request(context.object_store(), Some(context)),
            // A request's catalog carries its server. Without one the peers are unknown and count
            // as unconfirmed; test processes have none.
            None => Self {
                object_store: None,
                app: None,
                server: None,
                multi_node: !cfg!(test),
                drain_timeout: crate::storage::storage_api::get_lock_acquire_timeout(),
            },
        }
    }

    /// A context with a short drain timeout, whose peers are unreachable when `multi_node`.
    #[cfg(test)]
    pub(crate) fn for_test(object_store: std::sync::Arc<ECStore>, multi_node: bool) -> Self {
        Self {
            multi_node,
            drain_timeout: std::time::Duration::from_millis(100),
            ..Self::for_request(object_store, None)
        }
    }
}

/// The other nodes in the topology of `object_store`'s own server, or `None` when it is unknown.
fn remote_hosts(object_store: &ECStore) -> Option<Vec<String>> {
    let hosts = object_store.instance_endpoints()?.peer_grid_host_slots_sorted();
    Some(
        hosts
            .into_iter()
            .filter(|(_, _, local)| !local)
            .map(|(host, ..)| host)
            .collect(),
    )
}

fn multi_node(object_store: &ECStore) -> bool {
    remote_hosts(object_store).is_none_or(|hosts| !hosts.is_empty())
}

#[cfg(test)]
static TABLE_BUCKET_ENABLEMENT_TEST_CONTEXT: parking_lot::Mutex<Option<TableBucketEnablementContext>> =
    parking_lot::Mutex::new(None);

/// Makes catalog requests in this test process enable through `context` until the guard drops.
#[cfg(test)]
pub(crate) fn use_table_bucket_enablement_context_for_test(context: TableBucketEnablementContext) -> impl Drop {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            *TABLE_BUCKET_ENABLEMENT_TEST_CONTEXT.lock() = None;
        }
    }
    *TABLE_BUCKET_ENABLEMENT_TEST_CONTEXT.lock() = Some(context);
    Reset
}

/// Where table-bucket enablement stands after [`complete_table_bucket_enablement`].
pub(crate) enum TableBucketEnablement {
    /// The catalog is usable.
    Active,
    /// Some node may still run writes admitted as ordinary-bucket writes before the marker. The
    /// detail can name peers, so it belongs in the server log only.
    Pending(String),
    /// The entry is missing or retired, for example by a disablement that cancelled enablement.
    Inactive,
}

/// The reason clients see for a pending enablement.
const TABLE_BUCKET_ENABLEMENT_PENDING: &str = "some node may still be finishing writes admitted before the table marker";

/// Completes the enablement of a bucket whose entry is `Enabling`: drains this node and then
/// every peer, and activates the entry only if it is still the version read before the drain.
/// The marker must be persisted before the drain, so every write admitted after the drain is a
/// table-bucket write, and enablement never publishes the marker for an earlier `Enabling`
/// version. Any failure leaves enablement pending.
pub(crate) async fn complete_table_bucket_enablement<S>(
    context: &TableBucketEnablementContext,
    store: &S,
    bucket: &str,
) -> TableBucketEnablement
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    use crate::table_catalog::TableCatalogEntryState::{Active, Enabling};
    let version = match store.get_table_bucket_versioned(bucket).await {
        Ok(Some((entry, version))) if entry.state == Enabling => version,
        Ok(Some((entry, _))) if entry.state == Active => return TableBucketEnablement::Active,
        Ok(_) => return TableBucketEnablement::Inactive,
        Err(err) => return TableBucketEnablement::Pending(err.to_string()),
    };
    // Without a marker the drains below would wait for nothing: the enablement stopped before it
    // published one, or the bucket is gone. A failed read can be temporary.
    if let Some(object_store) = &context.object_store {
        match table_bucket_marker_persisted(object_store, bucket).await {
            Ok(true) => {}
            Ok(false) => return TableBucketEnablement::Inactive,
            Err(err) => return TableBucketEnablement::Pending(err.to_string()),
        }
    }
    if let Err(err) = drain_local_ordinary_bucket_writers(context, bucket).await {
        return TableBucketEnablement::Pending(err.to_string());
    }
    let multi_node = context.multi_node || context.object_store.as_deref().is_some_and(multi_node);
    let peers = context
        .app
        .clone()
        .or_else(|| {
            context
                .server
                .as_ref()
                .and_then(|server| server.installed_app_context())
                .map(|app| (*app).clone())
        })
        .and_then(|app| app.notification_system().handle());
    match peers {
        // The process shares one notification system, so its peers can be another server's.
        Some(peers) if multi_node => match peers.load_bucket_metadata_report(bucket).await {
            Ok(report)
                if context.object_store.as_deref().and_then(remote_hosts)
                    != Some(report.iter().map(|peer| peer.host.clone()).collect()) =>
            {
                return TableBucketEnablement::Pending("the reload did not reach this server's peers".to_string());
            }
            Ok(report) => {
                if let Some(peer) = report.iter().find(|peer| peer.err.is_some()) {
                    return TableBucketEnablement::Pending(format!("peer {} did not confirm: {:?}", peer.host, peer.err));
                }
            }
            Err(err) => return TableBucketEnablement::Pending(err.to_string()),
        },
        None if multi_node => {
            return TableBucketEnablement::Pending("the peer notification system is not available".to_string());
        }
        _ => {}
    }
    // Nodes that admit ordinary writes under the publication fence, because the write gate is off
    // or they run an older release, may have admitted some before their reload; an exclusive
    // fence is granted only once those have finished.
    let publication = context.object_store.as_ref().map(|object_store| {
        crate::app::table_usecase::publication::TableCommitObjectBackend::preauthorized(
            crate::table_catalog::EcStoreTableCatalogObjectBackend::new(std::sync::Arc::clone(object_store)),
        )
    });
    if let Some(publication) = &publication {
        if let Err(err) = crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket).await {
            return TableBucketEnablement::Pending(format!("the table-bucket publication fence was not granted: {err}"));
        }
        if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
            return TableBucketEnablement::Pending("the table-bucket publication fence was not granted".to_string());
        }
    }
    let _fence = publication
        .as_ref()
        .map(|publication| crate::table_catalog::TableCommitPublicationCompletion::new(publication));
    // A bucket deleted during the drains can leave its entry behind; it is not activated.
    if let Some(object_store) = &context.object_store {
        match table_bucket_marker_persisted(object_store, bucket).await {
            Ok(true) => {}
            Ok(false) => return TableBucketEnablement::Inactive,
            Err(err) => return TableBucketEnablement::Pending(err.to_string()),
        }
    }
    let held = publication
        .as_ref()
        .map(|publication| publication as &dyn crate::table_catalog::TableCommitPublication);
    match store.activate_enabling_table_bucket(bucket, version.as_deref(), held).await {
        Ok(true) => TableBucketEnablement::Active,
        // Another enablement wrote the entry during the drain: it completes on its own drain.
        Ok(false) => match store.get_table_bucket(bucket).await {
            Ok(Some(entry)) if entry.state == Active => TableBucketEnablement::Active,
            Ok(Some(entry)) if entry.state == Enabling => {
                TableBucketEnablement::Pending("enablement restarted during the drain".to_string())
            }
            Ok(_) => TableBucketEnablement::Inactive,
            Err(err) => TableBucketEnablement::Pending(err.to_string()),
        },
        Err(err) => TableBucketEnablement::Pending(err.to_string()),
    }
}

/// Reloads this node's metadata for `bucket` and drains its gate when the metadata shows the
/// marker. After a cancellation it does not drain, so new ordinary-bucket admissions wait at
/// most for a drain that was already queued.
async fn drain_local_ordinary_bucket_writers(context: &TableBucketEnablementContext, bucket: &str) -> S3Result<()> {
    // Without the owning server no write is known to drain, and enablement stays pending.
    let Some(object_store) = context.object_store.as_ref() else {
        return Ok(());
    };
    crate::storage::storage_api::reload_bucket_metadata(std::sync::Arc::clone(object_store), bucket)
        .await
        .map_err(|err| s3_error!(ServiceUnavailable, "failed to reload the metadata of {}: {}", bucket, err))?;
    crate::storage::authorization::drain_ordinary_bucket_writers_after_reload(object_store, bucket, context.drain_timeout).await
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
        Ok(table_bucket_response_from_entry(bucket, enabled, entry))
    })
}

fn table_bucket_response_from_entry(
    bucket: &str,
    enabled: bool,
    entry: Option<crate::table_catalog::TableBucketEntry>,
) -> TableBucketResponse {
    // A marked bucket is not ready until missing or retired entries have also recovered.
    let enablement_pending = enabled
        && entry
            .as_ref()
            .is_none_or(|entry| entry.state != crate::table_catalog::TableCatalogEntryState::Active);
    let (catalog_type, warehouse_location, properties, catalog_entry_present) = match entry {
        Some(entry) => (entry.catalog_type, entry.warehouse_root, entry.properties, true),
        None => (
            crate::table_catalog::TABLE_BUCKET_CATALOG_TYPE.to_string(),
            format!("s3://{bucket}/"),
            BTreeMap::new(),
            false,
        ),
    };

    TableBucketResponse {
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
    }
}

pub(super) async fn enabled_table_bucket_response<S: crate::table_catalog::TableCatalogStore + ?Sized>(
    store: &S,
    bucket: &str,
) -> S3Result<TableBucketResponse> {
    use crate::table_catalog::TableCatalogEntryState::{Active, Enabling};
    // Build the response from the same snapshot we validate, since a disable can
    // retire the entry immediately after the drain returns.
    let entry = store.get_table_bucket(bucket).await.map_err(catalog_store_error)?;
    if !entry.as_ref().is_some_and(|entry| matches!(entry.state, Active | Enabling)) {
        return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
            "table bucket {bucket} was disabled while it was being enabled"
        ))));
    }
    Ok(table_bucket_response_from_entry(bucket, true, entry))
}

// Instance identity survives a pool reload but changes across embedded server
// restarts, even when the two runtimes share a deployment ID.
static TABLE_BUCKET_ENABLEMENT_COMPLETERS: std::sync::LazyLock<parking_lot::Mutex<std::collections::HashSet<(usize, String)>>> =
    std::sync::LazyLock::new(Default::default);

pub(crate) struct EnablementRegistration((usize, String));

impl EnablementRegistration {
    fn key(store: &ECStore, bucket: &str) -> (usize, String) {
        (store.weak_instance_ctx().as_ptr().addr(), bucket.to_owned())
    }

    fn acquire(store: &ECStore, bucket: &str) -> Option<Self> {
        let key = Self::key(store, bucket);
        TABLE_BUCKET_ENABLEMENT_COMPLETERS
            .lock()
            .insert(key.clone())
            .then(|| Self(key))
    }
}

impl Drop for EnablementRegistration {
    fn drop(&mut self) {
        TABLE_BUCKET_ENABLEMENT_COMPLETERS.lock().remove(&self.0);
    }
}

#[cfg(test)]
pub(crate) fn has_enablement_completer(store: &ECStore, bucket: &str) -> bool {
    TABLE_BUCKET_ENABLEMENT_COMPLETERS
        .lock()
        .contains(&EnablementRegistration::key(store, bucket))
}

/// Pending attempts between warnings for one enablement.
const TABLE_BUCKET_ENABLEMENT_WARN_EVERY: u32 = 10;

/// Finishes a pending enablement of `bucket` in the background, unless a completer for it already
/// runs on this node. Each attempt completes as [`complete_table_bucket_enablement`] does, whose
/// local drain returns as soon as the earlier writes end; a pending attempt is retried with
/// backoff from 1 s to 30 s and a warning every ten attempts. The completer stops once no
/// `Enabling` entry is left, and checks again after deregistering, so an enablement that starts
/// while it stops is never left without a completer.
pub(crate) fn spawn_table_bucket_enablement_completer(mut context: TableBucketEnablementContext, bucket: String) {
    let Some(mut object_store) = context.object_store.clone() else {
        return;
    };
    let Some(mut registration) = EnablementRegistration::acquire(&object_store, &bucket) else {
        return;
    };
    tokio::spawn(async move {
        let shutdown = object_store.background_cancel_token().unwrap_or_default();
        let mut delay = std::time::Duration::from_secs(1);
        let mut attempts = 0u32;
        loop {
            // A pool reload replaces the store this completer started with.
            object_store = object_store.live_generation().unwrap_or(object_store);
            context.object_store = Some(std::sync::Arc::clone(&object_store));
            let store = crate::table_catalog::ObjectTableCatalogStore::new(
                crate::table_catalog::EcStoreTableCatalogObjectBackend::new(std::sync::Arc::clone(&object_store)),
            );
            let Some(result) = shutdown
                .run_until_cancelled(complete_table_bucket_enablement(&context, &store, &bucket))
                .await
            else {
                break;
            };
            match result {
                TableBucketEnablement::Pending(detail) => {
                    attempts += 1;
                    if attempts.is_multiple_of(TABLE_BUCKET_ENABLEMENT_WARN_EVERY) {
                        tracing::warn!(
                            event = "table_bucket_enablement",
                            component = "table_catalog",
                            result = "pending",
                            bucket = %bucket,
                            attempts,
                            detail = %detail,
                            "table bucket enablement is still pending"
                        );
                    }
                    if shutdown.run_until_cancelled(tokio::time::sleep(delay)).await.is_none() {
                        break;
                    }
                    delay = (delay * 2).min(std::time::Duration::from_secs(30));
                }
                TableBucketEnablement::Active | TableBucketEnablement::Inactive => {
                    drop(registration);
                    let Some(next) = reclaim_pending_enablement(&object_store, &store, &bucket).await else {
                        return;
                    };
                    registration = next;
                }
            }
        }
    });
}

/// After deregistration, take over a new enablement that was suppressed by the
/// old registration, unless another task already claimed it.
pub(crate) async fn reclaim_pending_enablement<S>(
    object_store: &ECStore,
    store: &S,
    bucket: &str,
) -> Option<EnablementRegistration>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    // A read failure counts as still enabling, so the completer keeps trying.
    let enabling = store.get_table_bucket(bucket).await.map_or(true, |entry| {
        entry.is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Enabling)
    }) && table_bucket_marker_persisted(object_store, bucket).await.unwrap_or(true);
    if enabling {
        EnablementRegistration::acquire(object_store, bucket)
    } else {
        None
    }
}

/// Starts a completer for every table bucket whose enablement was pending when this node
/// stopped, including interrupted deletes that left the marker set. Retry reads up to ten times before an
/// unreadable entry is skipped or the scan stops; a catalog request into a pending bucket also
/// starts its completer.
pub(crate) fn spawn_pending_table_bucket_enablement_resume(context: TableBucketEnablementContext) {
    let Some(object_store) = context.object_store.clone() else {
        return;
    };
    let shutdown = object_store.background_cancel_token().unwrap_or_default();
    tokio::spawn(shutdown.run_until_cancelled_owned(async move {
        let store = crate::table_catalog::ObjectTableCatalogStore::new(
            crate::table_catalog::EcStoreTableCatalogObjectBackend::new(object_store.clone()),
        );
        let mut cursor = None;
        loop {
            match next_table_bucket_for_resume(&store, &mut cursor).await {
                Ok(Some(entry)) if entry.state == crate::table_catalog::TableCatalogEntryState::Enabling => {
                    spawn_table_bucket_enablement_completer(context.clone(), entry.table_bucket);
                }
                Ok(Some(entry)) if entry.state == crate::table_catalog::TableCatalogEntryState::Deleted => {
                    // Skip completed disables and deletes without taking a distributed lock.
                    // The restore retries failed reads and rechecks both facts under a fresh
                    // publication fence before returning the bucket to Enabling.
                    if table_bucket_marker_persisted(&object_store, &entry.table_bucket)
                        .await
                        .unwrap_or(true)
                    {
                        spawn_table_bucket_restore(context.clone(), entry.table_bucket);
                    }
                }
                Ok(Some(_)) => {}
                Ok(None) => return,
                Err(_) => {
                    tracing::warn!(
                        event = "table_bucket_enablement",
                        component = "table_catalog",
                        result = "failed",
                        "could not scan for pending table bucket enablements; catalog requests resume them"
                    );
                    return;
                }
            }
        }
    }));
}

/// Retry the same page or entry on a transient failure. After the retry
/// budget, skip only an entry the scanner actually advanced past.
pub(super) async fn next_table_bucket_for_resume<B: crate::table_catalog::TableCatalogObjectBackend>(
    store: &crate::table_catalog::ObjectTableCatalogStore<B>,
    cursor: &mut Option<String>,
) -> crate::table_catalog::TableCatalogStoreResult<Option<crate::table_catalog::TableBucketEntry>> {
    let mut failures = 0u32;
    loop {
        let before = cursor.clone();
        match store.next_table_bucket_for_rename_recovery(cursor).await {
            Err(_) if failures < 10 => {
                *cursor = before;
                failures += 1;
                tokio::time::sleep(std::time::Duration::from_secs(1 << failures.min(5))).await;
            }
            Err(_) if *cursor != before => failures = 0,
            result => return result,
        }
    }
}

/// Enables `bucket` as a table bucket: stores an `Enabling` entry and publishes the marker under the
/// publication fence, registers a background completer, and tries once to complete inline. The
/// completer finishes a pending enablement, also when this request is dropped; the bucket is
/// protected from the marker on.
pub(crate) fn enable_table_bucket_response<'a, S>(
    context: &'a TableBucketEnablementContext,
    store: &'a S,
    publication: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<TableBucketResponse>>
where
    S: crate::table_catalog::TableCatalogStore + Clone + 'static,
{
    Box::pin(async move {
        // Dropping the request must not separate storing the enabling entry and
        // publishing the marker from registering the recovery task.
        let registration = {
            let (context, store, publication, bucket) = (context.clone(), store.clone(), publication.clone(), bucket.to_owned());
            tokio::spawn(async move {
                let object_store = context
                    .object_store
                    .as_deref()
                    .ok_or_else(|| s3_error!(InternalError, "table bucket enablement requires an object store"))?;
                let begun = begin_table_bucket_enablement(&store, &publication, object_store, &bucket).await;
                // A marker write that reports an error can still have been persisted. Without a
                // marker the completer stops at once.
                spawn_table_bucket_enablement_completer(context, bucket);
                begun
            })
        };
        registration
            .await
            .map_err(|_| s3_error!(InternalError, "table bucket enablement task failed"))??;
        if let TableBucketEnablement::Inactive = complete_table_bucket_enablement(context, store, bucket).await {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                "table bucket {bucket} was disabled while it was being enabled"
            ))));
        }
        enabled_table_bucket_response(store, bucket).await
    })
}

/// Stores a new `Enabling` entry and then publishes the marker, both under the publication fence,
/// which orders them against disablement and table-bucket writes. Losing the fence at any point
/// thus leaves either a bucket without a marker, which is still an ordinary bucket, or a marker
/// whose `Enabling` entry a completer or the startup scan finishes. An `Enabling` entry without its
/// marker is written again rather than reused, because an earlier completion may have drained for
/// that version. An `Active` entry keeps its marker, because disablement retires the entry before
/// it clears the marker, so it only gets the marker again. The fence is released before the drain, so
/// writes admitted after the marker never wait for earlier ones.
async fn begin_table_bucket_enablement<S>(
    store: &S,
    publication: &impl crate::table_catalog::TableCatalogObjectBackend,
    object_store: &ECStore,
    bucket: &str,
) -> S3Result<()>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
{
    use crate::table_catalog::TableCatalogEntryState::{Active, Deleted, Enabling};
    crate::table_catalog::TableCommitPublication::begin_table_bucket(publication, bucket)
        .await
        .map_err(catalog_store_error)?;
    if !crate::table_catalog::TableCommitPublication::holds_table_bucket(publication, bucket) {
        return Err(s3_error!(InternalError, "table bucket enablement requires a publication fence"));
    }
    let _publication_completion = crate::table_catalog::TableCommitPublicationCompletion::new(publication);
    let mut entry = match store.get_table_bucket(bucket).await.map_err(catalog_store_error)? {
        None => enabling_table_bucket_entry(bucket),
        Some(entry) if entry.state == Active => return set_table_bucket_marker(object_store, bucket, publication, true).await,
        Some(entry) if entry.state == Deleted => entry,
        Some(entry) if entry.state == Enabling => {
            if table_bucket_marker_persisted(object_store, bucket)
                .await
                .map_err(ApiError::from)?
            {
                return Ok(());
            }
            entry
        }
        Some(_) => {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                "table bucket {bucket} has an operation in progress"
            ))));
        }
    };
    // Without this check a missing bucket would be left with a catalog entry.
    object_store
        .get_bucket_info(bucket, &BucketOptions::default())
        .await
        .map_err(|err| s3_error!(InvalidRequest, "failed to enable table bucket {bucket}: {}", err))?;
    entry.state = Enabling;
    store
        .put_table_bucket_with_publication(entry, publication)
        .await
        .map_err(catalog_store_error)?;
    set_table_bucket_marker(object_store, bucket, publication, true).await
}

/// Reactivates the catalog entry of a table bucket whose delete failed after retiring it.
///
/// The delete held the publication fence from its enabled check onwards and kept the marker,
/// and it only retires an `Active` entry, so every write admitted meanwhile was a table-bucket
/// write and there is nothing to drain. A bucket without its marker is an ordinary bucket, for
/// example after a disablement, and its entry stays retired.
pub(crate) fn restore_table_bucket_after_failed_delete<'a, S>(
    store: &'a S,
    publication: &'a impl crate::table_catalog::TableCatalogObjectBackend,
    object_store: &'a ECStore,
    bucket: &'a str,
    was_active: bool,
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
        if !table_bucket_marker_persisted(object_store, bucket)
            .await
            .map_err(ApiError::from)?
        {
            return table_bucket_response(store, bucket, false).await;
        }
        if let Some(mut entry) = store.get_table_bucket(bucket).await.map_err(catalog_store_error)?
            && entry.state == crate::table_catalog::TableCatalogEntryState::Deleted
        {
            // An entry that was not active may have ordinary writes to drain, so it comes back as
            // enabling, and the caller starts its completer.
            entry.state = if was_active {
                crate::table_catalog::TableCatalogEntryState::Active
            } else {
                crate::table_catalog::TableCatalogEntryState::Enabling
            };
            store
                .put_table_bucket_with_publication(entry, publication)
                .await
                .map_err(catalog_store_error)?;
        }
        table_bucket_response(store, bucket, true).await
    })
}

/// Repeats [`restore_table_bucket_after_failed_delete`] in the background, each time under a new
/// publication fence, after the delete lost its own. Other requests may have run since, so the
/// entry comes back as enabling and its completer drains it.
pub(crate) fn spawn_table_bucket_restore(context: TableBucketEnablementContext, bucket: String) {
    let Some(object_store) = context.object_store.clone() else {
        return;
    };
    let shutdown = object_store.background_cancel_token().unwrap_or_default();
    tokio::spawn(shutdown.run_until_cancelled_owned(async move {
        let mut attempts = 0u32;
        loop {
            // A pool reload replaces the store this task started with.
            let object_store = object_store.live_generation().unwrap_or_else(|| object_store.clone());
            let backend = crate::table_catalog::EcStoreTableCatalogObjectBackend::new(std::sync::Arc::clone(&object_store));
            let store = crate::table_catalog::ObjectTableCatalogStore::new(backend.clone());
            let publication = TableCommitObjectBackend::preauthorized(backend);
            if restore_table_bucket_after_failed_delete(&store, &publication, &object_store, &bucket, false)
                .await
                .is_ok()
            {
                break;
            }
            attempts += 1;
            if attempts.is_multiple_of(TABLE_BUCKET_ENABLEMENT_WARN_EVERY) {
                tracing::warn!(
                    event = "table_bucket_enablement",
                    component = "table_catalog",
                    result = "pending",
                    bucket = %bucket,
                    attempts,
                    "restoring a table bucket after a failed delete is still pending"
                );
            }
            tokio::time::sleep(std::time::Duration::from_secs(1 << attempts.min(5))).await;
        }
        spawn_table_bucket_enablement_completer(context, bucket);
    }));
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
        // Cleanup does not drain ordinary-bucket writes, so it waits for a pending enablement to
        // finish; a plain disable cancels one.
        if store
            .get_table_bucket(bucket)
            .await
            .map_err(catalog_store_error)?
            .is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Enabling)
        {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                "table bucket {bucket} is still being enabled; finish enabling it or disable it without cleanup"
            ))));
        }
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

/// Refuses an S3 DeleteBucket of a bucket whose table-bucket enablement is pending: deleting it
/// would leave the enablement's ordinary writes undrained. Disabling the bucket cancels it. The
/// check runs before the delete takes the publication fence, so an enable that slips in between
/// is cancelled by the delete: its catalog entry goes with the bucket, its completer finds the
/// entry gone, and a recreated bucket's entry has another version.
pub(crate) async fn refuse_bucket_delete_while_enabling(object_store: std::sync::Arc<ECStore>, bucket: &str) -> S3Result<()> {
    let catalog = crate::table_catalog::ObjectTableCatalogStore::new(
        crate::table_catalog::EcStoreTableCatalogObjectBackend::new(std::sync::Arc::clone(&object_store)),
    );
    if catalog
        .get_table_bucket(bucket)
        .await
        .map_err(catalog_store_error)?
        .is_some_and(|entry| entry.state == crate::table_catalog::TableCatalogEntryState::Enabling)
        // A cancelled or failed enable can leave the entry without its marker.
        && table_bucket_marker_persisted(&object_store, bucket)
            .await
            .map_err(ApiError::from)?
    {
        return Err(s3_error!(
            OperationAborted,
            "table bucket {} is still being enabled; finish enabling it or disable it first",
            bucket
        ));
    }
    Ok(())
}

/// Retire the catalog entry for a table-bucket delete without clearing the
/// marker: the marker keeps table data-plane authorization active until the
/// physical delete removes it together with the bucket. The caller must hold
/// the fence from [`begin_table_bucket_delete_fence`] across the delete.
/// Returns whether the entry was active, which decides how a failed delete restores it.
pub(crate) fn retire_table_bucket_entry_for_delete<'a, S, B>(
    store: &'a S,
    publication: &'a TableCommitObjectBackend<B>,
    object_store: &'a ECStore,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<bool>>
where
    S: crate::table_catalog::TableCatalogStore + ?Sized,
    B: crate::table_catalog::TableCatalogObjectBackend,
{
    Box::pin(async move {
        let state = store
            .get_table_bucket(bucket)
            .await
            .map_err(catalog_store_error)?
            .map(|entry| entry.state);
        if state == Some(crate::table_catalog::TableCatalogEntryState::Enabling) {
            return Err(catalog_store_error(crate::table_catalog::TableCatalogStoreError::Conflict(format!(
                "table bucket {bucket} is still being enabled; finish enabling it or disable it first"
            ))));
        }
        retire_table_bucket_entry_locked(store, publication, object_store, bucket, false).await?;
        Ok(state == Some(crate::table_catalog::TableCatalogEntryState::Active))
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
            set_table_bucket_marker(object_store, bucket, publication, false).await?;
        }
        Ok(())
    })
}
