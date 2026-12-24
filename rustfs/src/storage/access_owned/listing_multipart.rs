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

//! Authorization shapes that only migration batch B2 (rustfs/backlog#2765) uses: object listings, multipart listings, and multipart create and abort.
//!
//! Responsible for: the owned authorization function of each such operation, generic over
//! `AuthorizationRequest`, so the legacy `S3Access` hook and `Served::authorize` call the same code.
//! Not responsible for: shapes more than one batch shares (those stay in `storage/access.rs`), the
//! policy evaluation itself (`authorize_request`), or the operation's use case.
//! Upstream: the legacy hook in `storage/access.rs` and the batch's `server/gateway_handlers/listing_multipart.rs`.
//! Downstream: the shared shapes in `storage/access.rs`.

use crate::auth::facts::AuthzTarget;
use crate::error::ApiError;
use crate::storage::authorization::*;
use crate::storage::authorization_actions::list_parts_authorize_action;
use crate::storage::options::destination_version_id;
use crate::storage::storage_api::runtime_sources_consumer::{ServerContextSlot, runtime_sources};
use crate::storage::{ObjectOptions, StorageError};
use futures::future::BoxFuture;
use rustfs_policy::policy::Args;
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use rustfs_utils::http::SUFFIX_INCLUDE_DELETED;
use rustfs_utils::http::get_header;
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use time::OffsetDateTime;

const TABLE_DATA_PLANE_LIST_CURSOR_KEY_CONTEXT: &[u8] = b"rustfs-table-list-cursor-key:v1";

/// The authorization of an object listing (ListObjects, ListObjectsV2, ListObjectVersions and the
/// metadata listings): `action` on `bucket`; `ListBucketVersions` as well when a `ListBucket`
/// listing asks for delete markers through `include-deleted: true`; then the snapshot of the
/// tables of a table bucket the caller may list, which the use case pages through.
///
/// The repeated-query refusal (`InvalidRequest`) is part of the policy decision itself
/// (`authorize_request`); `ListBucketVersions` requires its own grant even for anonymous callers.
///
/// # Errors
///
/// `InternalError` when the access phase installed no `ReqInfo`; otherwise what the policy
/// decision or the table catalog refuses.
pub(crate) fn authorize_bucket_listing<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    bucket: &'a str,
    action: S3Action,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_bucket_listing_erased(req.as_dyn_mut(), bucket, action)
}

fn authorize_bucket_listing_erased<'a>(
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    action: S3Action,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        authorize_bucket_request(req, bucket, Action::S3Action(action)).await?;
        if action == S3Action::ListBucketAction && get_header(req.headers(), SUFFIX_INCLUDE_DELETED).as_deref() == Some("true") {
            authorize_request(req, Action::S3Action(S3Action::ListBucketVersionsAction)).await?;
        }
        prepare_table_data_plane_list_access(req, bucket, action).await
    })
}

/// The authorization of ListMultipartUploads: the bucket generation captured before the decision,
/// `ListBucketMultipartUploads` on the bucket, the table snapshot, and the generation handed on
/// after an allow (a generation that could not be read is raised then, not before the decision).
///
/// # Errors
///
/// `InternalError` when the access phase installed no `ReqInfo`; otherwise what the policy
/// decision, the table catalog or the generation read refuses.
pub(crate) fn authorize_list_multipart_uploads<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_list_multipart_uploads_erased(server_ctx, req.as_dyn_mut(), bucket)
}

fn authorize_list_multipart_uploads_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let bucket_generation = load_bucket_generation(server_ctx, req, bucket).await;
        let action = S3Action::ListBucketMultipartUploadsAction;
        authorize_bucket_request(req, bucket, Action::S3Action(action)).await?;
        prepare_table_data_plane_list_access(req, bucket, action).await?;
        req.install_bucket_generation(bucket_generation?);
        Ok(())
    })
}

/// Checks ListMultipartUploadParts on the object and hands its bucket generation to the use case.
pub(crate) fn authorize_list_parts<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_list_parts_erased(server_ctx, req.as_dyn_mut(), bucket, key)
}

fn authorize_list_parts_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let bucket_generation = load_bucket_generation(server_ctx, req, bucket).await;
        let req_info = req_info_mut(req)?;
        req_info.bucket = Some(bucket.to_owned());
        req_info.object = Some(key.to_owned());

        authorize_request(req, list_parts_authorize_action()).await?;
        req.install_bucket_generation(bucket_generation?);
        Ok(())
    })
}

/// Checks the three object actions GetPart requires: `s3:GetObject`, `s3:GetIncompleteUpload`
/// and `s3:GetObjectVersion`, and hands its bucket generation to the use case.
pub(crate) fn authorize_get_part<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_get_part_erased(server_ctx, req.as_dyn_mut(), bucket, key)
}

fn authorize_get_part_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let bucket_generation = load_bucket_generation(server_ctx, req, bucket).await;
        authorize_get_part_request(req, bucket, key).await?;
        req.install_bucket_generation(bucket_generation?);
        Ok(())
    })
}

#[derive(Clone, Copy)]
enum GetPartAuthorization<'a> {
    Active { version_id: Option<&'a str> },
    Completed { version_id: Option<&'a str> },
    Unresolved,
}

enum ResolvedGetPartAuthorization {
    Active(Option<String>),
    Completed(Option<String>),
    Unresolved,
}

fn normalize_get_part_version_id(version_id: Option<&str>) -> Option<String> {
    version_id.map(|version_id| {
        if version_id.eq_ignore_ascii_case("null") {
            uuid::Uuid::nil().to_string()
        } else {
            version_id.to_owned()
        }
    })
}

fn request_upload_id<R: AuthorizationRequest + ?Sized>(req: &R) -> Option<String> {
    let query = req.uri().query()?;
    let (_, value) = url::form_urlencoded::parse(query.as_bytes()).find(|(name, _)| name == "uploadId")?;
    let upload_id = value.into_owned();
    let plausible = !upload_id.is_empty()
        && !upload_id.starts_with(['/', '\\'])
        && !upload_id.bytes().any(|byte| byte < 0x20 || byte == 0x7f)
        && !upload_id.split(['/', '\\']).any(|segment| segment == "..");
    plausible.then_some(upload_id)
}

async fn resolve_get_part_authorization<R: AuthorizationRequest + ?Sized>(
    req: &R,
    bucket: &str,
    key: &str,
) -> ResolvedGetPartAuthorization {
    let Some(upload_id) = request_upload_id(req) else {
        return ResolvedGetPartAuthorization::Unresolved;
    };
    let Ok(store) = request_object_store(req) else {
        return ResolvedGetPartAuthorization::Unresolved;
    };
    let opts = ObjectOptions::default();
    // Resolution only refines a provisional denial. Any lookup failure leaves
    // that denial in place instead of replacing it with a storage error.
    match store.lookup_multipart_part_binding(bucket, key, &upload_id, &opts).await {
        Ok((info, Some(_owner))) => {
            ResolvedGetPartAuthorization::Active(normalize_get_part_version_id(info.version_id.as_deref()))
        }
        Ok((_, None)) | Err(StorageError::InvalidUploadID(..)) | Err(StorageError::MalformedUploadID(..)) => {
            match store.lookup_completed_multipart_object(bucket, key, &upload_id, &opts).await {
                Ok(Some(completed)) => {
                    ResolvedGetPartAuthorization::Completed(completed.info.version_id.map(|version_id| version_id.to_string()))
                }
                _ => ResolvedGetPartAuthorization::Unresolved,
            }
        }
        Err(_) => ResolvedGetPartAuthorization::Unresolved,
    }
}

async fn authorize_get_part_actions<R: AuthorizationRequest + ?Sized>(
    req: &mut R,
    bucket: &str,
    key: &str,
    authorization: GetPartAuthorization<'_>,
) -> S3Result<()> {
    let version_id = match authorization {
        GetPartAuthorization::Active { version_id } | GetPartAuthorization::Completed { version_id } => version_id,
        GetPartAuthorization::Unresolved => None,
    };
    let req_info = req_info_mut(req)?;
    req_info.bucket = Some(bucket.to_owned());
    req_info.object = Some(key.to_owned());
    req_info.version_id = version_id.map(str::to_owned);
    match authorization {
        GetPartAuthorization::Active { .. } => {
            req.install_object_tag_conditions(ObjectTagConditions::new(bucket, key, version_id, HashMap::new()));
        }
        GetPartAuthorization::Completed { .. } => {
            let _ = req.take_object_tag_conditions();
        }
        GetPartAuthorization::Unresolved => {}
    }

    for action in [
        S3Action::GetObjectAction,
        S3Action::GetIncompleteUploadAction,
        S3Action::GetObjectVersionAction,
    ] {
        authorize_request(req, Action::S3Action(action)).await?;
    }
    Ok(())
}

/// Authorizes the GetPart actions before the upload has been resolved.
///
/// A versionless allow is sufficient because the use case re-authorizes against
/// the resolved upload before serving a part. A versionless denial is retried
/// against the upload's actual version and object tags, so policies that allow
/// a historical completed version are not refused while the current latest
/// version or a delete marker does not match.
pub(crate) fn authorize_get_part_request<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let (suppress_log, suppress_audit) = {
            let info = req_info_ref(req)?;
            (info.suppress_denial_log, info.suppress_denial_audit)
        };
        {
            let info = req_info_mut(req)?;
            info.suppress_denial_log = true;
            info.suppress_denial_audit = true;
        }
        let provisional = authorize_get_part_actions(req, bucket, key, GetPartAuthorization::Unresolved).await;
        {
            let info = req_info_mut(req)?;
            info.suppress_denial_log = suppress_log;
            info.suppress_denial_audit = suppress_audit;
        }
        match provisional {
            Ok(()) => return Ok(()),
            Err(error) if error.code() != &S3ErrorCode::AccessDenied => return Err(error),
            Err(_) => {}
        }

        let resolved = resolve_get_part_authorization(req, bucket, key).await;
        match resolved {
            ResolvedGetPartAuthorization::Active(version_id) => {
                authorize_get_part_actions(
                    req,
                    bucket,
                    key,
                    GetPartAuthorization::Active {
                        version_id: version_id.as_deref(),
                    },
                )
                .await
            }
            ResolvedGetPartAuthorization::Completed(version_id) => {
                authorize_get_part_actions(
                    req,
                    bucket,
                    key,
                    GetPartAuthorization::Completed {
                        version_id: version_id.as_deref(),
                    },
                )
                .await
            }
            ResolvedGetPartAuthorization::Unresolved => {
                authorize_get_part_actions(req, bucket, key, GetPartAuthorization::Unresolved).await
            }
        }
    })
}

/// Re-checks the three GetPart actions against an active upload. An unpublished
/// upload has no object tags, so ExistingObjectTag conditions must not resolve
/// the current published object at the same key.
pub(crate) fn authorize_get_part_active<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move { authorize_get_part_actions(req, bucket, key, GetPartAuthorization::Active { version_id }).await })
}

/// Re-checks the three GetPart actions against the object version a completed
/// upload actually published, so version and existing-object-tag conditions do
/// not keep evaluating against the current version selected before `uploadId`
/// was resolved.
pub(crate) fn authorize_get_part_version<'a, R: AuthorizationRequest + ?Sized>(
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
    version_id: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move { authorize_get_part_actions(req, bucket, key, GetPartAuthorization::Completed { version_id }).await })
}

/// Authorizes Abort on the object and installs the bucket generation captured before the decision.
pub(crate) fn authorize_abort_multipart_upload<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_abort_multipart_upload_erased(server_ctx, req.as_dyn_mut(), bucket, key)
}

fn authorize_abort_multipart_upload_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let bucket_generation = load_bucket_generation(server_ctx, req, bucket).await;
        let req_info = req_info_mut(req)?;
        req_info.bucket = Some(bucket.to_owned());
        req_info.object = Some(key.to_owned());

        authorize_request(req, Action::S3Action(S3Action::AbortMultipartUploadAction)).await?;
        req.install_bucket_generation(bucket_generation?);
        Ok(())
    })
}

/// Decoded request facts used by both multipart initiation access hooks.
pub(crate) struct CreateMultipartAuthorization<'a> {
    pub(crate) bucket: &'a str,
    pub(crate) key: &'a str,
    pub(crate) query_version: Option<&'a str>,
    pub(crate) retain_until: Option<OffsetDateTime>,
    pub(crate) legal_hold_present: bool,
    pub(crate) retention_present: bool,
}

/// Binds authorization to the requested object and captures its bucket incarnation before
/// checking write, replication and Object Lock permissions.
pub(crate) fn authorize_create_multipart_upload<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    facts: CreateMultipartAuthorization<'a>,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_create_multipart_upload_erased(server_ctx, req.as_dyn_mut(), facts)
}

fn authorize_create_multipart_upload_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    facts: CreateMultipartAuthorization<'a>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let bucket_generation = load_bucket_generation(server_ctx, req, facts.bucket).await;
        let version = destination_version_id(facts.query_version, req.headers());
        let req_info = req_info_mut(req)?;
        req_info.bucket = Some(facts.bucket.to_owned());
        req_info.object = Some(facts.key.to_owned());
        req_info.version_id = version;

        let (retain_until, legal_hold_present, retention_present) =
            super::object_write::resolve_hoisted_object_lock_authorization(
                req,
                false,
                facts.retain_until,
                facts.legal_hold_present,
                facts.retention_present,
            )?;
        set_requested_object_lock_retain_until(req, retain_until);
        authorize_request(req, Action::S3Action(S3Action::PutObjectAction)).await?;
        authorize_replication_only_put_headers(req).await?;
        super::object_commit::authorize_write_request_tagging(req, false).await?;
        if legal_hold_present {
            authorize_request(req, Action::S3Action(S3Action::PutObjectLegalHoldAction)).await?;
        }
        if retention_present {
            authorize_request(req, Action::S3Action(S3Action::PutObjectRetentionAction)).await?;
        }
        req.install_bucket_generation(bucket_generation?);
        Ok(())
    })
}

/// The authorization of ListObjectsV2: the object listing's, with the bucket generation an
/// on-demand migration merge binds to captured before the decision and handed on after an allow.
///
/// # Errors
///
/// As [`authorize_bucket_listing`]. A generation that could not be read is handed on, not raised:
/// the use case surfaces it only if it has to consult the source.
pub(crate) fn authorize_list_objects_v2<'a, R: AuthorizationRequest + ?Sized>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut R,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    authorize_list_objects_v2_erased(server_ctx, req.as_dyn_mut(), bucket)
}

fn authorize_list_objects_v2_erased<'a>(
    server_ctx: &'a ServerContextSlot,
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let source_generation = capture_odm_read_generation(server_ctx, req, bucket).await;
        authorize_bucket_listing_erased(req, bucket, S3Action::ListBucketAction).await?;
        req.install_odm_read_generation(source_generation);
        Ok(())
    })
}

fn update_table_list_fingerprint_field(hasher: &mut Sha256, value: &[u8]) {
    hasher.update((value.len() as u64).to_be_bytes());
    hasher.update(value);
}

fn table_list_principal_fingerprint(cred: Option<&rustfs_credentials::Credentials>, is_owner: bool) -> String {
    let mut hasher = Sha256::new();
    update_table_list_fingerprint_field(
        &mut hasher,
        cred.map_or(b"anonymous".as_slice(), |credential| credential.access_key.as_bytes()),
    );
    hasher.update([u8::from(is_owner)]);
    hex_simd::encode_to_string(hasher.finalize(), hex_simd::AsciiCase::Lower)
}

fn table_list_snapshot_fingerprint(resources: &[TableDataPlaneListResource]) -> String {
    let mut hasher = Sha256::new();
    for entry in resources {
        for value in [
            entry.resource.table_bucket.as_bytes(),
            entry.resource.namespace.as_bytes(),
            entry.resource.table.as_bytes(),
            entry.resource.table_id.as_bytes(),
            entry.resource.warehouse_object_prefix.as_bytes(),
        ] {
            update_table_list_fingerprint_field(&mut hasher, value);
        }
        hasher.update([u8::from(entry.allowed)]);
    }
    hex_simd::encode_to_string(hasher.finalize(), hex_simd::AsciiCase::Lower)
}

fn table_list_cursor_key<R: AuthorizationRequest + ?Sized>(req: &R) -> S3Result<[u8; 32]> {
    let credentials = match req.server_context() {
        Some(server_ctx) => server_ctx
            .installed_app_context()
            .and_then(|context| context.action_credentials().get()),
        None => runtime_sources::current_action_credentials(),
    }
    .ok_or_else(|| table_data_plane_list_internal_error("action credentials are not initialized"))?;
    let mut hasher = Sha256::new();
    update_table_list_fingerprint_field(&mut hasher, TABLE_DATA_PLANE_LIST_CURSOR_KEY_CONTEXT);
    update_table_list_fingerprint_field(&mut hasher, credentials.access_key.as_bytes());
    update_table_list_fingerprint_field(&mut hasher, credentials.secret_key.as_bytes());
    Ok(hasher.finalize().into())
}

/// Snapshots which tables of a table bucket the caller may list, for the listing's use case. A
/// bucket that is not a table bucket installs nothing.
fn prepare_table_data_plane_list_access<'a>(
    req: &'a mut dyn AuthorizationRequest,
    bucket: &'a str,
    action: S3Action,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if !table_bucket_enabled_for_data_plane(req, bucket).await? {
            return Ok(());
        }
        retain_table_bucket_publication_guard(req, bucket).await?;
        if !table_bucket_enabled_for_data_plane(req, bucket).await? {
            return Err(S3Error::from(ApiError::access_denied()));
        }

        let (cred, is_owner) = {
            let req_info = req.req_info().ok_or_else(missing_req_info_error)?;
            (req_info.cred.clone(), req_info.is_owner)
        };
        let default_cred = rustfs_credentials::Credentials::default();
        let condition_cred = cred.as_ref().unwrap_or(&default_cred);
        let root_access_key = root_access_key();
        let principal = request_principal(req, condition_cred, &root_access_key);
        let facts = request_authz_facts(
            req,
            AuthzTarget {
                action: Action::S3Action(action),
                bucket,
                object: "",
                version_id: None,
                location_constraint: None,
            },
        );
        let conditions = authorization_conditions(req, &principal, &facts)?;
        let iam_store = cred.as_ref().map(|_| request_iam_store(req)).transpose()?;
        let store = table_catalog_store_for_data_plane(req)?;
        let tables = crate::table_catalog::TableCatalogStore::list_all_tables(&store, bucket)
            .await
            .map_err(table_list_catalog_error)?;
        let default_claims = HashMap::new();
        let claims = cred
            .as_ref()
            .and_then(|credential| credential.claims.as_ref())
            .unwrap_or(&default_claims);
        let mut resources = Vec::with_capacity(tables.len());
        for table in tables {
            let warehouse_object_prefix =
                crate::table_catalog::table_warehouse_object_prefix(&table).map_err(table_list_catalog_error)?;
            let resource = crate::table_catalog::table_data_plane_resource_from_entry(table.clone(), warehouse_object_prefix);
            let allowed = match (cred.as_ref(), iam_store.as_ref()) {
                (Some(credential), Some(iam_store)) => {
                    let resource_object = resource.catalog_resource_object();
                    iam_store
                        .is_allowed(&Args {
                            account: &credential.access_key,
                            groups: &credential.groups,
                            action: Action::AdminAction(AdminAction::GetTableMetadataAction),
                            bucket,
                            conditions: &conditions,
                            is_owner,
                            object: &resource_object,
                            claims,
                            deny_only: false,
                        })
                        .await
                }
                _ => false,
            };
            resources.push(TableDataPlaneListResource { resource, allowed });
        }
        resources.sort_by(|left, right| {
            left.resource
                .warehouse_object_prefix
                .cmp(&right.resource.warehouse_object_prefix)
        });
        if resources.windows(2).any(|window| {
            crate::table_catalog::warehouse_object_prefixes_overlap(
                &window[0].resource.warehouse_object_prefix,
                &window[1].resource.warehouse_object_prefix,
            )
        }) {
            return Err(S3Error::from(ApiError::access_denied()));
        }
        let access = TableDataPlaneListAccess {
            bucket: bucket.to_string(),
            principal_fingerprint: table_list_principal_fingerprint(cred.as_ref(), is_owner),
            snapshot_fingerprint: table_list_snapshot_fingerprint(&resources),
            cursor_key: table_list_cursor_key(req)?,
            resources,
        };
        req.install_table_list_access(access);
        Ok(())
    })
}
