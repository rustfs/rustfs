// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The AWS S3 Tables control plane's table-bucket operations over the table catalog.
//!
//! Responsible for: validating, authorizing and executing `CreateTableBucket`,
//! `GetTableBucket`, `ListTableBuckets` and `DeleteTableBucket` on the same buckets and catalog
//! entries the admin table-catalog surface owns, and formatting the SDK's table-bucket summaries.
//! NOT responsible for: SigV4 verification, routing, or REST-JSON rendering
//! (`server/s3tables.rs`).
//! Upstream: the S3 Tables gateway service. Downstream: the bucket and catalog stores.

use super::*;
use crate::admin::storage_api::contract::bucket::{BucketOperations, BucketOptions, DeleteBucketOptions, MakeBucketOptions};
use crate::table_catalog::TableCatalogObjectBackend as _;
use rustfs_credentials::Credentials;
use time::format_description::well_known::Rfc3339;

/// The account id RustFS publishes in S3 Tables ARNs. AWS requires a 12-digit account field; the
/// deployment has no account namespace, so every table bucket carries this one.
pub(crate) const TABLE_BUCKET_ACCOUNT_ID: &str = "123456789012";

/// The credential-scope service and ARN service the control plane answers.
pub(crate) const TABLE_BUCKET_ARN_SERVICE: &str = "s3tables";

/// A table bucket as the S3 Tables API describes it.
#[derive(Debug, Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct TableBucketSummary {
    pub arn: String,
    pub name: String,
    pub owner_account_id: String,
    pub created_at: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub table_bucket_id: Option<String>,
}

/// Why a table-bucket operation failed, in the shape the S3 Tables API names its errors.
#[derive(Debug)]
pub(crate) enum TableBucketError {
    BadRequest(String),
    NotFound(String),
    Conflict(String),
    AccessDenied,
    Unavailable(String),
    Internal(String),
}

impl TableBucketError {
    fn from_s3(error: S3Error) -> Self {
        match error.status_code().map(|status| status.as_u16()) {
            Some(400) | Some(406) => Self::BadRequest(error.message().unwrap_or("invalid request").to_owned()),
            Some(403) => Self::AccessDenied,
            Some(404) => Self::NotFound(error.message().unwrap_or("table bucket not found").to_owned()),
            Some(409) => Self::Conflict(error.message().unwrap_or("conflicting table bucket state").to_owned()),
            Some(503) => Self::Unavailable(error.message().unwrap_or("table catalog is unavailable").to_owned()),
            _ => Self::Internal(error.message().unwrap_or("table catalog operation failed").to_owned()),
        }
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
    let backend = table_catalog_backend_from_envelope(envelope).map_err(TableBucketError::from_s3)?;
    let app_context = runtime_sources::app_context_from_envelope(envelope);
    let name_owned = name.to_owned();
    let lock_store = object_store.clone();

    // Serialize the bucket namespace mutation with site replication's own
    // bucket create/delete decisions, so a create cannot overtake a same-name
    // delete (or the reverse).
    crate::site_replication::with_site_replication_bucket_mutation_lock(lock_store, name, move || async move {
        let store = table_catalog_store_from_backend(backend.clone()).map_err(TableBucketError::from_s3)?;
        let publication = TableCommitObjectBackend::preauthorized(backend);
        object_store
            .make_bucket(&name_owned, &MakeBucketOptions::default())
            .await
            .map_err(|error| match error {
                crate::admin::storage_api::error::StorageError::BucketExists(_) => {
                    TableBucketError::Conflict(format!("table bucket {name_owned} already exists"))
                }
                error => TableBucketError::Internal(format!("failed to create table bucket {name_owned}: {error}")),
            })?;
        if let Err(error) = enable_table_bucket_response(&store, &publication, object_store.as_ref(), &name_owned).await {
            let _ = object_store.delete_bucket(&name_owned, &DeleteBucketOptions::default()).await;
            crate::app::bucket_usecase::notify_table_bucket_metadata_reload(
                name_owned.clone(),
                "rollback create table bucket",
                app_context.clone(),
            )
            .await;
            return Err(TableBucketError::from_s3(error));
        }
        crate::app::bucket_usecase::notify_table_bucket_metadata_reload(name_owned, "create table bucket", app_context).await;
        Ok::<(), TableBucketError>(())
    })
    .await
    .map_err(TableBucketError::from_s3)??;

    let created = info_store
        .get_bucket_info(name, &BucketOptions::default())
        .await
        .ok()
        .and_then(|bucket| bucket.created)
        .unwrap_or_else(OffsetDateTime::now_utc);
    Ok(summary(region, name, created))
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
    Ok(summary(region, name, created))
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
        summaries.push(summary(region, &bucket.name, bucket.created.unwrap_or_else(OffsetDateTime::now_utc)));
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
    let backend = table_catalog_backend_from_envelope(envelope).map_err(TableBucketError::from_s3)?;
    let purge_backend = backend.clone();
    let app_context = runtime_sources::app_context_from_envelope(envelope);
    let request_context = envelope.request_context().cloned();
    let name_owned = name.to_owned();
    let lock_store = object_store.clone();

    // Serialize the delete with site-replication's bucket namespace mutations
    // and with same-name creates.
    crate::site_replication::with_site_replication_bucket_mutation_lock(lock_store, name, move || async move {
        delete_table_bucket_locked(object_store, backend, app_context, request_context, name_owned).await
    })
    .await
    .map_err(TableBucketError::from_s3)??;
    if let Ok(store) = table_catalog_store_from_backend(purge_backend) {
        best_effort_purge_rest_idempotency_receipts(&store, name).await;
    }
    Ok(())
}

/// The delete decision and mutation, serialized against same-name bucket mutations.
async fn delete_table_bucket_locked(
    object_store: std::sync::Arc<crate::admin::storage_api::runtime::ECStore>,
    backend: crate::table_catalog::EcStoreTableCatalogObjectBackend<crate::admin::storage_api::runtime::ECStore>,
    app_context: Option<std::sync::Arc<crate::storage::runtime_sources::AppContext>>,
    request_context: Option<crate::storage::request_context::RequestContext>,
    name: String,
) -> Result<(), TableBucketError> {
    let store = table_catalog_store_from_backend(backend.clone()).map_err(TableBucketError::from_s3)?;
    let publication = TableCommitObjectBackend::preauthorized(backend);

    // Hold the publication fence from the decision through the physical delete
    // and any rollback. Otherwise an EnableTableBucket could re-activate the
    // entry, a namespace could be created, and the delete below could wipe it;
    // or a disable that completed before the fence could turn the bucket into
    // an ordinary S3 bucket between the enabled check and the fence.
    let fence = begin_table_bucket_delete_fence(&publication, &name)
        .await
        .map_err(TableBucketError::from_s3)?;
    if !table_bucket_enabled(&object_store, &name).await? {
        return Err(TableBucketError::NotFound(format!("table bucket {name} does not exist")));
    }

    let namespaces = store
        .list_namespaces(&name)
        .await
        .map_err(catalog_store_error)
        .map_err(TableBucketError::from_s3)?;
    if !namespaces.is_empty() {
        return Err(TableBucketError::Conflict(format!("table bucket {name} is not empty")));
    }
    let objects = publication
        .backend
        .list_objects_page(&name, "", None, NonZeroUsize::MIN)
        .await
        .map_err(catalog_store_error)
        .map_err(TableBucketError::from_s3)?;
    if !objects.objects.is_empty() || objects.is_truncated {
        return Err(TableBucketError::Conflict(format!("table bucket {name} is not empty")));
    }

    // The marker stays until the bucket is gone, so data-plane authorization
    // never has an off window.
    if let Err(error) = retire_table_bucket_entry_for_delete(&store, &publication, object_store.as_ref(), &name).await {
        return Err(TableBucketError::from_s3(error));
    }
    let delete_result = object_store
        .delete_bucket_with_notification_under_publication_lock(&name, false)
        .await;
    match delete_result {
        Ok(_) | Err(crate::admin::storage_api::error::StorageError::BucketNotFound(_)) => {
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
            let rollback = enable_table_bucket_response(&store, &publication, object_store.as_ref(), &name).await;
            drop(fence);
            if let Err(rollback) = rollback {
                return Err(TableBucketError::Internal(format!(
                    "failed to delete table bucket {name}: {error}; restoring its table entry also failed: {rollback}"
                )));
            }
            crate::app::bucket_usecase::notify_table_bucket_metadata_reload(
                name.clone(),
                "rollback disable table bucket",
                app_context,
            )
            .await;
            Err(match error {
                crate::admin::storage_api::error::StorageError::BucketNotEmpty(_)
                | crate::admin::storage_api::error::StorageError::BucketNotEmptyWithDetails { .. } => {
                    TableBucketError::Conflict(format!("table bucket {name} is not empty"))
                }
                error => TableBucketError::Internal(format!("failed to delete table bucket {name}: {error}")),
            })
        }
    }
}

/// Whether the storage layer will accept the name as an ordinary bucket.
///
/// Managed vector buckets (`rustfs-v-*`) and `rustfs` are reserved; anything
/// this predicate rejects would fail `make_bucket` after the control plane has
/// already claimed the request, turning a client error into an internal one.
fn is_valid_table_bucket_name(name: &str) -> bool {
    (3..=63).contains(&name.len())
        && name != "rustfs"
        && !name.starts_with(crate::admin::storage_api::managed::BUCKET_VECTOR_STORAGE_PREFIX)
        && name.as_bytes().first().is_some_and(|byte| byte.is_ascii_alphanumeric())
        && name.as_bytes().last().is_some_and(|byte| byte.is_ascii_alphanumeric())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

fn validate_table_bucket_name(name: &str) -> Result<(), TableBucketError> {
    if is_valid_table_bucket_name(name) {
        Ok(())
    } else {
        Err(TableBucketError::BadRequest(format!(
            "invalid table bucket name {name:?}: expected 3-63 lowercase letters, digits or hyphens, \\
             starting and ending with a letter or digit, and not a reserved name"
        )))
    }
}

async fn table_bucket_enabled(
    object_store: &crate::admin::storage_api::runtime::ECStore,
    name: &str,
) -> Result<bool, TableBucketError> {
    match object_store.table_bucket_enabled(name).await {
        Ok(enabled) => Ok(enabled),
        Err(
            crate::admin::storage_api::error::StorageError::BucketNotFound(_)
            | crate::admin::storage_api::error::StorageError::ConfigNotFound,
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
    validate_admin_action_with_bucket_object_for_iam(
        app_context.iam().handle(),
        envelope.headers(),
        credentials,
        is_owner,
        Action::AdminAction(action),
        envelope,
        AdminResourceScope::bucket(bucket),
    )
    .await
    .map_err(TableBucketError::from_s3)
}

fn summary(region: &str, name: &str, created: OffsetDateTime) -> TableBucketSummary {
    TableBucketSummary {
        arn: table_bucket_arn(region, name),
        name: name.to_owned(),
        owner_account_id: TABLE_BUCKET_ACCOUNT_ID.to_owned(),
        created_at: created.format(&Rfc3339).unwrap_or_else(|_| "1970-01-01T00:00:00Z".to_owned()),
        table_bucket_id: None,
    }
}

/// The ARN the control plane publishes and accepts for `name`.
pub(crate) fn table_bucket_arn(region: &str, name: &str) -> String {
    format!("arn:aws:{TABLE_BUCKET_ARN_SERVICE}:{region}:{TABLE_BUCKET_ACCOUNT_ID}:bucket/{name}")
}

/// The table-bucket name an ARN names, or `None` when it is not a table-bucket ARN for `region`.
pub(crate) fn table_bucket_name_from_arn<'a>(region: &str, arn: &'a str) -> Option<&'a str> {
    let mut fields = arn.splitn(6, ':');
    if fields.next() != Some("arn") {
        return None;
    }
    if fields.next()? != "aws" {
        return None;
    }
    if fields.next()? != TABLE_BUCKET_ARN_SERVICE || fields.next()? != region {
        return None;
    }
    if fields.next()? != TABLE_BUCKET_ACCOUNT_ID {
        return None;
    }
    fields
        .next()?
        .strip_prefix("bucket/")
        .filter(|name| is_valid_table_bucket_name(name))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn table_bucket_arns_round_trip_through_the_published_form() {
        let arn = table_bucket_arn("us-east-1", "tables-01");
        assert_eq!(arn, "arn:aws:s3tables:us-east-1:123456789012:bucket/tables-01");
        assert_eq!(table_bucket_name_from_arn("us-east-1", &arn), Some("tables-01"));
    }

    #[test]
    fn n_foreign_arns_are_refused() {
        for arn in [
            "arn:aws:s3vectors:us-east-1:123456789012:bucket/tables-01",
            "arn:aws:s3tables:eu-west-1:123456789012:bucket/tables-01",
            "arn:aws:s3tables:us-east-1:12345:bucket/tables-01",
            "arn:aws:s3tables:us-east-1:999999999999:bucket/tables-01",
            "arn:aws-cn:s3tables:us-east-1:123456789012:bucket/tables-01",
            "arn:aws:s3tables:us-east-1:123456789012:table/tables-01",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/../escape",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/RustFS",
            "arn:aws:s3tables:us-east-1:123456789012:bucket/rustfs-v-1",
            "tables-01",
        ] {
            assert_eq!(table_bucket_name_from_arn("us-east-1", arn), None, "{arn}");
        }
    }

    #[test]
    fn table_bucket_names_follow_the_sdk_shape() {
        for name in ["abc", "tables-01", "000", "a-b", &"a".repeat(63)] {
            assert!(validate_table_bucket_name(name).is_ok(), "{name}");
        }
        for name in [
            "",
            "ab",
            "Tables",
            "tables_01",
            "tables.01",
            "-ab",
            "ab-",
            "rustfs",
            "rustfs-v-1",
            "..",
            &"a".repeat(64),
        ] {
            assert!(validate_table_bucket_name(name).is_err(), "{name}");
        }
    }

    proptest! {
        #[test]
        fn table_bucket_arns_round_trip_for_valid_names(name in "[a-z0-9]([a-z0-9-]{1,61})[a-z0-9]") {
            prop_assume!(!name.starts_with("rustfs-v-") && name != "rustfs");
            prop_assert!(validate_table_bucket_name(&name).is_ok());
            let arn = table_bucket_arn("us-east-1", &name);
            prop_assert_eq!(table_bucket_name_from_arn("us-east-1", &arn), Some(name.as_str()));
        }

        #[test]
        fn table_bucket_arn_parser_handles_malformed_and_boundary_input(
            data in proptest::collection::vec(any::<u8>(), 0..256)
        ) {
            let input = String::from_utf8_lossy(&data);
            if let Some(name) = table_bucket_name_from_arn("us-east-1", &input) {
                prop_assert!(!name.is_empty());
            }
        }
    }
}
