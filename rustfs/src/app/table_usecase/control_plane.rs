// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The AWS S3 Tables control plane's table-bucket operations over the table catalog.
//!
//! Responsible for: validating, authorizing and executing `CreateTableBucket`,
//! `GetTableBucket`, `ListTableBuckets` and `DeleteTableBucket` on the same buckets and catalog
//! entries the admin table-catalog surface owns, and formatting the SDK's table-bucket summaries.
//! NOT responsible for: SigV4 verification, routing, or REST-JSON rendering
//! (`server/s3tables.rs` and `rustfs-s3tables-protocol`).
//! Upstream: the S3 Tables gateway service. Downstream: the bucket and catalog stores.

use super::*;
use crate::app::storage_api::table_usecase::contract::bucket::{
    BucketOperations, BucketOptions, DeleteBucketOptions, MakeBucketOptions,
};
use crate::table_catalog::TableCatalogObjectBackend as _;
use rustfs_credentials::Credentials;
use rustfs_s3tables_protocol::s3tables::{
    TableBucketError, TableBucketSummary, table_bucket_summary, validate_table_bucket_name,
};

const fn const_str_eq(left: &str, right: &str) -> bool {
    let left = left.as_bytes();
    let right = right.as_bytes();
    if left.len() != right.len() {
        return false;
    }
    let mut idx = 0;
    while idx < left.len() {
        if left[idx] != right[idx] {
            return false;
        }
        idx += 1;
    }
    true
}

const _: () = assert!(const_str_eq(
    rustfs_s3tables_protocol::s3tables::BUCKET_VECTOR_STORAGE_PREFIX,
    crate::app::storage_api::managed::BUCKET_VECTOR_STORAGE_PREFIX,
));

fn table_bucket_error_from_s3(error: S3Error) -> TableBucketError {
    match error.status_code().map(|status| status.as_u16()) {
        Some(400) | Some(406) => TableBucketError::BadRequest(error.message().unwrap_or("invalid request").to_owned()),
        Some(403) => TableBucketError::AccessDenied,
        Some(404) => TableBucketError::NotFound(error.message().unwrap_or("table bucket not found").to_owned()),
        Some(409) => TableBucketError::Conflict(error.message().unwrap_or("conflicting table bucket state").to_owned()),
        Some(503) => TableBucketError::Unavailable(error.message().unwrap_or("table catalog is unavailable").to_owned()),
        _ => TableBucketError::Internal(error.message().unwrap_or("table catalog operation failed").to_owned()),
    }
}

/// Creates an ordinary bucket, marks it as a table bucket, and registers its catalog entry, all
/// under the table-bucket publication fence the admin surface uses.
pub(crate) async fn create_table_bucket(
    envelope: &RequestEnvelope,
    credentials: &Credentials,
    is_owner: bool,
    region: &str,
    name: &str,
) -> Result<TableBucketSummary, TableBucketError> {
    validate_table_bucket_name(name)?;
    authorize(envelope, credentials, is_owner, AdminAction::SetTableBucketAction, name).await?;

    let object_store = runtime_sources::object_store_from_envelope(envelope)
        .ok_or_else(|| TableBucketError::Unavailable("request object store is not initialized".to_owned()))?;
    let info_store = object_store.clone();
    let backend = table_catalog_backend_from_envelope(envelope).map_err(table_bucket_error_from_s3)?;
    let app_context = runtime_sources::app_context_from_envelope(envelope);
    let name_owned = name.to_owned();
    let lock_store = object_store.clone();

    // Serialize the bucket namespace mutation with site replication's own
    // bucket create/delete decisions, so a create cannot overtake a same-name
    // delete (or the reverse).
    crate::site_replication::with_site_replication_bucket_mutation_lock(lock_store, name, move || async move {
        let store = table_catalog_store_from_backend(backend.clone()).map_err(table_bucket_error_from_s3)?;
        let publication = TableCommitObjectBackend::preauthorized(backend);
        object_store
            .make_bucket(&name_owned, &MakeBucketOptions::default())
            .await
            .map_err(|error| match error {
                crate::app::storage_api::table_usecase::StorageError::BucketExists(_) => {
                    TableBucketError::Conflict(format!("table bucket {name_owned} already exists"))
                }
                error => TableBucketError::Internal(format!("failed to create table bucket {name_owned}: {error}")),
            })?;
        // A pending enablement already has a background completer; the bucket is created.
        let enablement = TableBucketEnablementContext::for_request(object_store.clone(), app_context.as_deref());
        let enabled = enable_table_bucket_response(&enablement, &store, &publication, &name_owned).await;
        if let Err(error) = enabled {
            let _ = object_store.delete_bucket(&name_owned, &DeleteBucketOptions::default()).await;
            crate::app::bucket_usecase::notify_table_bucket_metadata_reload(
                name_owned.clone(),
                "rollback create table bucket",
                app_context.clone(),
            )
            .await;
            return Err(table_bucket_error_from_s3(error));
        }
        crate::app::bucket_usecase::notify_table_bucket_metadata_reload(name_owned, "create table bucket", app_context).await;
        Ok::<(), TableBucketError>(())
    })
    .await
    .map_err(table_bucket_error_from_s3)??;

    let created = info_store
        .get_bucket_info(name, &BucketOptions::default())
        .await
        .ok()
        .and_then(|bucket| bucket.created)
        .unwrap_or_else(OffsetDateTime::now_utc);
    Ok(table_bucket_summary(region, name, created))
}

/// Reads one table bucket by its name; the caller has already resolved the ARN.
pub(crate) async fn get_table_bucket(
    envelope: &RequestEnvelope,
    credentials: &Credentials,
    is_owner: bool,
    region: &str,
    name: &str,
) -> Result<TableBucketSummary, TableBucketError> {
    validate_table_bucket_name(name)?;
    authorize(envelope, credentials, is_owner, AdminAction::GetTableBucketAction, name).await?;
    let object_store = runtime_sources::object_store_from_envelope(envelope)
        .ok_or_else(|| TableBucketError::Unavailable("request object store is not initialized".to_owned()))?;
    if !table_bucket_enabled(&object_store, name).await? {
        return Err(TableBucketError::NotFound(format!("table bucket {name} does not exist")));
    }
    let created = object_store
        .get_bucket_info(name, &BucketOptions::default())
        .await
        .map_err(|_| TableBucketError::NotFound(format!("table bucket {name} does not exist")))?
        .created
        .unwrap_or_else(OffsetDateTime::now_utc);
    Ok(table_bucket_summary(region, name, created))
}

/// Authorizes ListTableBuckets without listing a bucket. A branch that answers
/// an empty or filtered list must still reject a denied principal.
pub(crate) async fn authorize_list_table_buckets(
    envelope: &RequestEnvelope,
    credentials: &Credentials,
    is_owner: bool,
) -> Result<(), TableBucketError> {
    authorize(envelope, credentials, is_owner, AdminAction::GetTableBucketAction, "").await
}

/// Lists the table-enabled buckets, in name order, after an opaque continuation token.
pub(crate) async fn list_table_buckets(
    envelope: &RequestEnvelope,
    credentials: &Credentials,
    is_owner: bool,
    region: &str,
    prefix: Option<&str>,
    continuation_token: Option<&str>,
    max_buckets: Option<usize>,
) -> Result<(Vec<TableBucketSummary>, Option<String>), TableBucketError> {
    authorize(envelope, credentials, is_owner, AdminAction::GetTableBucketAction, "").await?;
    let object_store = runtime_sources::object_store_from_envelope(envelope)
        .ok_or_else(|| TableBucketError::Unavailable("request object store is not initialized".to_owned()))?;
    let limit = max_buckets.unwrap_or(100).clamp(1, 1000);
    let mut buckets = object_store
        .list_bucket(&BucketOptions::default())
        .await
        .map_err(|error| TableBucketError::Internal(format!("failed to list table buckets: {error}")))?;
    buckets.sort_by(|left, right| left.name.cmp(&right.name));

    let mut summaries: Vec<TableBucketSummary> = Vec::new();
    for bucket in buckets {
        if continuation_token.is_some_and(|token| bucket.name.as_str() <= token) {
            continue;
        }
        if prefix.is_some_and(|prefix| !bucket.name.starts_with(prefix)) {
            continue;
        }
        // The account-scope check above admits the list request. Re-check each
        // bucket before any storage lookup so a bucket-specific Deny cannot
        // leak its name, ARN, owner, or creation time through the listing or an
        // error raised while reading its metadata.
        match authorize(envelope, credentials, is_owner, AdminAction::GetTableBucketAction, &bucket.name).await {
            Ok(()) => {}
            Err(TableBucketError::AccessDenied) => continue,
            Err(error) => return Err(error),
        }
        if !table_bucket_enabled(&object_store, &bucket.name).await? {
            continue;
        }
        if summaries.len() == limit {
            let next = summaries
                .last()
                .map(|summary| summary.name.clone())
                .ok_or_else(|| TableBucketError::Internal("table bucket page lost its cursor".to_owned()))?;
            return Ok((summaries, Some(next)));
        }
        summaries.push(table_bucket_summary(
            region,
            &bucket.name,
            bucket.created.unwrap_or_else(OffsetDateTime::now_utc),
        ));
    }
    Ok((summaries, None))
}

/// Deletes an empty table bucket: its catalog entry is retired under the publication fence, then
/// the bucket itself is removed. A bucket that still holds namespaces, tables or objects is a
/// conflict, as AWS answers it.
pub(crate) async fn delete_table_bucket(
    envelope: &RequestEnvelope,
    credentials: &Credentials,
    is_owner: bool,
    name: &str,
) -> Result<(), TableBucketError> {
    validate_table_bucket_name(name)?;
    authorize(envelope, credentials, is_owner, AdminAction::SetTableBucketAction, name).await?;
    let object_store = runtime_sources::object_store_from_envelope(envelope)
        .ok_or_else(|| TableBucketError::Unavailable("request object store is not initialized".to_owned()))?;
    let backend = table_catalog_backend_from_envelope(envelope).map_err(table_bucket_error_from_s3)?;
    let purge_backend = backend.clone();
    let app_context = runtime_sources::app_context_from_envelope(envelope);
    let request_context = envelope.request_context().cloned();
    let name_owned = name.to_owned();
    let lock_store = object_store.clone();

    // Serialize the delete with site-replication's bucket namespace mutations
    // and with same-name creates. The config transaction owns the delete and
    // rollback even when the request stops waiting for its result.
    crate::site_replication::with_site_replication_bucket_mutation_lock(lock_store, name, move || async move {
        delete_table_bucket_locked(object_store, backend, app_context, request_context, name_owned).await
    })
    .await
    .map_err(table_bucket_error_from_s3)??;
    if let Ok(store) = table_catalog_store_from_backend(purge_backend) {
        best_effort_purge_rest_idempotency_receipts(&store, name).await;
    }
    Ok(())
}

/// The delete decision and mutation, serialized against same-name bucket mutations.
async fn delete_table_bucket_locked(
    object_store: std::sync::Arc<crate::app::storage_api::table_usecase::ECStore>,
    backend: crate::table_catalog::EcStoreTableCatalogObjectBackend<crate::app::storage_api::table_usecase::ECStore>,
    app_context: Option<std::sync::Arc<crate::app::runtime_sources::AppContext>>,
    request_context: Option<crate::app::storage_api::table_usecase::RequestContext>,
    name: String,
) -> Result<(), TableBucketError> {
    let store = table_catalog_store_from_backend(backend.clone()).map_err(table_bucket_error_from_s3)?;
    let publication = TableCommitObjectBackend::preauthorized(backend);

    // Hold the publication fence from the decision through the physical delete
    // and any rollback. Otherwise an EnableTableBucket could re-activate the
    // entry, a namespace could be created, and the delete below could wipe it;
    // or a disable that completed before the fence could turn the bucket into
    // an ordinary S3 bucket between the enabled check and the fence.
    let fence = begin_table_bucket_delete_fence(&publication, &name)
        .await
        .map_err(table_bucket_error_from_s3)?;
    if !table_bucket_enabled(&object_store, &name).await? {
        return Err(TableBucketError::NotFound(format!("table bucket {name} does not exist")));
    }

    let namespaces = store
        .list_namespaces(&name)
        .await
        .map_err(catalog_store_error)
        .map_err(table_bucket_error_from_s3)?;
    if !namespaces.is_empty() {
        return Err(TableBucketError::Conflict(format!("table bucket {name} is not empty")));
    }
    let objects = publication
        .backend
        .list_objects_page(&name, "", None, NonZeroUsize::MIN)
        .await
        .map_err(catalog_store_error)
        .map_err(table_bucket_error_from_s3)?;
    if !objects.objects.is_empty() || objects.is_truncated {
        return Err(TableBucketError::Conflict(format!("table bucket {name} is not empty")));
    }

    // The marker stays until the bucket is gone, so data-plane authorization
    // never has an off window.
    let was_active = match retire_table_bucket_entry_for_delete(&store, &publication, object_store.as_ref(), &name).await {
        Ok(active) => active,
        Err(error) => {
            // Retirement may have committed before the lease was lost. Recovery
            // rechecks the marker and retired state under a fresh fence.
            if !crate::table_catalog::TableCommitPublication::holds_table_bucket(&publication, &name) {
                drop(fence);
                let context = TableBucketEnablementContext::for_request(object_store, app_context.as_deref());
                crate::app::table_usecase::bucket_config::spawn_table_bucket_restore(context, name);
            }
            return Err(table_bucket_error_from_s3(error));
        }
    };
    let delete_result = object_store
        .delete_bucket_with_notification_under_publication_lock(&name, false)
        .await;
    match delete_result {
        Ok(_) | Err(crate::app::storage_api::table_usecase::StorageError::BucketNotFound(_)) => {
            drop(fence);
            // A concurrent delete that won after retirement converges to success,
            // and either way peers must drop their cached bucket metadata.
            crate::app::bucket_usecase::notify_bucket_metadata_delete(name, request_context);
            Ok(())
        }
        Err(error) => {
            // Restore the retired entry under the same fence. Dropping it first
            // would leave the entry Deleted while the marker is still active and
            // let an enable or a namespace creation interleave.
            let rollback =
                restore_table_bucket_after_failed_delete(&store, &publication, object_store.as_ref(), &name, was_active).await;
            drop(fence);
            // A rollback that fails, for example because the fence was lost, is repeated under a
            // new fence: a marker with a retired entry would refuse every request.
            let enablement = TableBucketEnablementContext::for_request(object_store.clone(), app_context.as_deref());
            if rollback.is_err() {
                crate::app::table_usecase::bucket_config::spawn_table_bucket_restore(enablement, name.clone());
            } else if !was_active {
                crate::app::table_usecase::bucket_config::spawn_table_bucket_enablement_completer(enablement, name.clone());
            }
            if let Err(rollback) = rollback {
                return Err(TableBucketError::Internal(format!(
                    "failed to delete table bucket {name}: {error}; restoring its table entry also failed and is retried: {rollback}"
                )));
            }
            crate::app::bucket_usecase::notify_table_bucket_metadata_reload(
                name.clone(),
                "rollback disable table bucket",
                app_context,
            )
            .await;
            Err(match error {
                crate::app::storage_api::table_usecase::StorageError::BucketNotEmpty(_)
                | crate::app::storage_api::table_usecase::StorageError::BucketNotEmptyWithDetails { .. } => {
                    TableBucketError::Conflict(format!("table bucket {name} is not empty"))
                }
                error => TableBucketError::Internal(format!("failed to delete table bucket {name}: {error}")),
            })
        }
    }
}

async fn table_bucket_enabled(
    object_store: &crate::app::storage_api::table_usecase::ECStore,
    name: &str,
) -> Result<bool, TableBucketError> {
    match object_store.table_bucket_enabled(name).await {
        Ok(enabled) => Ok(enabled),
        Err(
            crate::app::storage_api::table_usecase::StorageError::BucketNotFound(_)
            | crate::app::storage_api::table_usecase::StorageError::ConfigNotFound,
        ) => Ok(false),
        Err(error) => Err(TableBucketError::Internal(format!("failed to read table bucket {name}: {error}"))),
    }
}

async fn authorize(
    envelope: &RequestEnvelope,
    credentials: &Credentials,
    is_owner: bool,
    action: AdminAction,
    bucket: &str,
) -> Result<(), TableBucketError> {
    let server_ctx = envelope
        .server_context()
        .ok_or_else(|| TableBucketError::Unavailable("server context is not ready".to_owned()))?;
    let app_context = server_ctx
        .installed_app_context()
        .ok_or_else(|| TableBucketError::Unavailable("application context is not ready".to_owned()))?;
    let conditions = crate::auth::get_condition_values_with_client_info(
        envelope.headers(),
        credentials,
        None,
        None,
        envelope.policy_source_addr(),
        envelope.client_info(),
    );
    let allowed = app_context
        .iam()
        .handle()
        .is_allowed(&rustfs_policy::policy::Args {
            account: &credentials.access_key,
            groups: &credentials.groups,
            action: Action::AdminAction(action),
            conditions: &conditions,
            is_owner,
            claims: credentials.claims_or_empty(),
            deny_only: false,
            bucket,
            object: "",
        })
        .await;
    if !allowed {
        return Err(TableBucketError::AccessDenied);
    }
    Ok(())
}
