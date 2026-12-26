// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Per-bucket durability and ETag overrides. Each section has its own revision,
//! including when there is no override.

mod receipt;
#[cfg(test)]
mod tests;

use super::admin_v5::{
    etag_mismatch, read_json_body_with_validated_query, read_limited_json_body, single_node_deployment, valid_etag,
};
use super::bucket_settings_v5::present_value;
use super::operation_claims_v5::credential_digest;
use super::pagination_v5::parse_query;
use super::upload_v5::{request_id, request_id_reused};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{
    app_context_from_envelope, current_notification_system_for_context, object_store_from_envelope,
};
use crate::admin::storage_api::bucket::{
    durability::BucketDurabilityConfig,
    etag::BucketEtagConfig,
    metadata::{BUCKET_DURABILITY_CONFIG, BUCKET_ETAG_CONFIG, BucketMetadata},
    metadata_sys::BucketSettingsSnapshot,
    utils::check_valid_bucket_name_strict,
};
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::{
    ECStore, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
};
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

const BODY_LIMIT: usize = 16 * 1024;
const COMMIT_MARKER: &str = "rustfs_mode_commit";

pub(super) struct GetBucketDurabilityV5Handler;
pub(super) struct UpdateBucketDurabilityV5Handler;
pub(super) struct ResetBucketDurabilityV5Handler;
pub(super) struct GetBucketEtagConfigV5Handler;
pub(super) struct UpdateBucketEtagConfigV5Handler;
pub(super) struct ResetBucketEtagConfigV5Handler;

#[derive(Clone, Copy)]
enum Section {
    Durability,
    Etag,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateQuery {
    update_mask: String,
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    name: String,
    etag: String,
    mode: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Reset {
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

struct Change {
    section: Section,
    bucket: String,
    etag: String,
    mode: Option<String>,
}

#[derive(Clone, Serialize, Deserialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
struct Resource {
    name: String,
    mode: String,
    inherited: bool,
    etag: String,
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

impl Section {
    fn suffix(self) -> &'static str {
        match self {
            Self::Durability => "durability",
            Self::Etag => "etagConfig",
        }
    }

    fn name(self, bucket: &str) -> String {
        format!("buckets/{bucket}/{}", self.suffix())
    }

    fn file(self) -> &'static str {
        match self {
            Self::Durability => BUCKET_DURABILITY_CONFIG,
            Self::Etag => BUCKET_ETAG_CONFIG,
        }
    }

    fn stored(self, row: &BucketMetadata) -> (&[u8], OffsetDateTime) {
        match self {
            Self::Durability => (&row.durability_config_json, row.durability_config_updated_at),
            Self::Etag => (&row.etag_config_json, row.etag_config_updated_at),
        }
    }

    fn validate_mode(self, mode: &str) -> S3Result<()> {
        let valid = match self {
            Self::Durability => BucketDurabilityConfig::is_valid_mode(mode),
            Self::Etag => BucketEtagConfig::is_valid_algorithm(mode),
        };
        if !valid || mode.trim() != mode || mode.bytes().any(|c| c.is_ascii_uppercase()) {
            return Err(s3_error!(InvalidArgument, "invalid bucket mode"));
        }
        Ok(())
    }

    fn encode(self, mode: Option<&str>, marker: Option<Uuid>) -> S3Result<Vec<u8>> {
        // Use the persisted types: in particular file-sync must remain strict
        // for old readers that do not know the additional file_sync flag.
        let mut value = match (self, mode) {
            (Self::Durability, Some(mode)) => json!(BucketDurabilityConfig::new(mode)),
            (Self::Etag, Some(mode)) => json!(BucketEtagConfig::new(mode)),
            (_, None) if marker.is_some() => json!({}),
            (_, None) => return Ok(Vec::new()),
        };
        if let Some(marker) = marker {
            value[COMMIT_MARKER] = json!(marker);
        }
        serde_json::to_vec(&value).map_err(|_| unavailable())
    }

    fn decode(self, raw: &[u8]) -> S3Result<(Option<String>, Option<Uuid>)> {
        if raw.is_empty() {
            return Ok((None, None));
        }
        let mut fields: serde_json::Map<String, Value> = serde_json::from_slice(raw).map_err(|_| unavailable())?;
        let marker = fields
            .remove(COMMIT_MARKER)
            .map(|value| {
                serde_json::from_value::<Uuid>(value)
                    .ok()
                    .filter(|id| !id.is_nil())
                    .ok_or_else(unavailable)
            })
            .transpose()?;
        // A reset with an idempotency key has no mode or algorithm field.
        // Legacy readers also resolve this payload to the inherited policy.
        if marker.is_some() && fields.is_empty() {
            return Ok((None, marker));
        }
        let value = Value::Object(fields);
        let mode = match self {
            Self::Durability => serde_json::from_value::<BucketDurabilityConfig>(value)
                .ok()
                .and_then(|c| c.normalized_mode()),
            Self::Etag => serde_json::from_value::<BucketEtagConfig>(value)
                .ok()
                .and_then(|c| c.normalized_algorithm()),
        }
        .ok_or_else(unavailable)?;
        Ok((Some(mode), marker))
    }

    fn project(
        self,
        snapshot: &BucketSettingsSnapshot,
        row: &BucketMetadata,
        raw: &[u8],
        revision: OffsetDateTime,
    ) -> S3Result<(Resource, Option<Uuid>)> {
        let (configured, marker) = self.decode(raw)?;
        let mode = match self {
            Self::Durability => snapshot.effective_durability(configured.as_deref()),
            Self::Etag => configured.as_deref().unwrap_or("md5"),
        };
        let name = self.name(&row.name);
        let etag = revision_etag(&name, row.bucket_incarnation_id, raw, revision, mode);
        Ok((
            Resource {
                name,
                mode: mode.to_owned(),
                inherited: configured.is_none(),
                etag,
            },
            marker,
        ))
    }
}

fn revision_etag(name: &str, incarnation: Uuid, raw: &[u8], revision: OffsetDateTime, effective: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(name);
    hash.update(incarnation.as_bytes());
    hash.update(revision.unix_timestamp_nanos().to_be_bytes());
    hash.update(effective);
    hash.update([0]);
    hash.update(raw);
    format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
}

async fn authorize(req: &AdminRequest, bucket: &str) -> S3Result<[u8; 32]> {
    let credential = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::ConfigUpdateAdminAction)],
        AdminResourceScope::bucket(bucket),
    )
    .await?;
    Ok(credential_digest(&credential))
}

async fn read(store: &Arc<ECStore>, bucket: &str) -> S3Result<BucketSettingsSnapshot> {
    let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket)
        .await
        .map_err(|_| unavailable())?;
    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    if row.engine_config().is_some() {
        return Err(s3_error!(AccessDenied));
    }
    Ok(snapshot)
}

fn update_query(query: Option<&str>) -> S3Result<Option<Uuid>> {
    let query: UpdateQuery = parse_query(query)?;
    if query.update_mask != "mode" {
        return Err(s3_error!(InvalidArgument, "updateMask must select only mode"));
    }
    request_id(query.request_id.as_deref())
}

fn parameter(params: Params<'_, '_>) -> S3Result<String> {
    let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
    check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
    if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket) {
        return Err(s3_error!(NoSuchBucket));
    }
    Ok(bucket.to_owned())
}

async fn get_mode(req: AdminRequest, params: Params<'_, '_>, section: Section) -> S3Result<AdminResponse> {
    let bucket = parameter(params)?;
    authorize(&req, &bucket).await?;
    if !req.body_is_known_empty() || req.uri().query().is_some_and(|q| !q.is_empty()) {
        return Err(s3_error!(InvalidRequest));
    }
    let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let snapshot = read(&store, &bucket).await?;
    let row = snapshot.metadata().ok_or_else(unavailable)?;
    let (bytes, revision) = section.stored(row);
    let (resource, _) = section.project(&snapshot, row, bytes, revision)?;
    owned_json_response(StatusCode::OK, &resource)
}

async fn update_mode(mut req: AdminRequest, params: Params<'_, '_>, section: Section) -> S3Result<AdminResponse> {
    let bucket = parameter(params)?;
    let caller = authorize(&req, &bucket).await?;
    let id = update_query(req.uri().query())?;
    let input: Update = read_json_body_with_validated_query(&mut req, BODY_LIMIT).await?;
    if input.name != section.name(&bucket) {
        return Err(s3_error!(InvalidArgument));
    }
    section.validate_mode(&input.mode)?;
    let change = Change {
        section,
        bucket,
        etag: input.etag,
        mode: Some(input.mode),
    };
    mutate(req, change, caller, id).await
}

async fn reset_mode(mut req: AdminRequest, params: Params<'_, '_>, section: Section) -> S3Result<AdminResponse> {
    let bucket = parameter(params)?;
    let caller = authorize(&req, &bucket).await?;
    let input: Reset = read_limited_json_body(&mut req, BODY_LIMIT).await?;
    let id = request_id(input.request_id.as_deref())?;
    let change = Change {
        section,
        bucket,
        etag: input.etag,
        mode: None,
    };
    mutate(req, change, caller, id).await
}

async fn mutate(req: AdminRequest, change: Change, caller: [u8; 32], id: Option<Uuid>) -> S3Result<AdminResponse> {
    if !valid_etag(&change.etag) {
        return Err(s3_error!(InvalidArgument, "invalid bucket mode etag"));
    }
    let store = object_store_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    let Some(id) = id else {
        return change.commit(&req, &store, None).await;
    };
    let path = change.receipt_path(store.id, &caller, id)?;
    with_config_object_write_lock(store.clone(), format!("{path}:attempt"), move |guard| async move {
        if authorize(&req, &change.bucket).await? != caller {
            return Err(s3_error!(AccessDenied));
        }
        change.commit(&req, &store, Some((&path, &guard))).await
    })
    .await
    .map_err(|_| unavailable())?
}

#[async_trait::async_trait]
impl Operation for GetBucketDurabilityV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        get_mode(req, params, Section::Durability).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdateBucketDurabilityV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        update_mode(req, params, Section::Durability).await
    }
}

#[async_trait::async_trait]
impl Operation for ResetBucketDurabilityV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        reset_mode(req, params, Section::Durability).await
    }
}

#[async_trait::async_trait]
impl Operation for GetBucketEtagConfigV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        get_mode(req, params, Section::Etag).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdateBucketEtagConfigV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        update_mode(req, params, Section::Etag).await
    }
}

#[async_trait::async_trait]
impl Operation for ResetBucketEtagConfigV5Handler {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        reset_mode(req, params, Section::Etag).await
    }
}

impl Change {
    async fn commit(
        &self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        attempt: Option<(&str, &WriteCommitGuard)>,
    ) -> S3Result<AdminResponse> {
        let snapshot = read(store, &self.bucket).await?;
        let row = snapshot.metadata().ok_or_else(unavailable)?;
        let (bytes, revision) = self.section.stored(row);
        let (current, marker) = self.section.project(&snapshot, row, bytes, revision)?;
        let mut claim = if let Some((path, guard)) = attempt {
            let claim = receipt::Claim::lookup(store, path, self, row.bucket_incarnation_id, guard).await?;
            if let Some(saved) = claim.saved() {
                return owned_json_response(StatusCode::OK, saved);
            }
            Some(claim)
        } else {
            None
        };
        let committed = if claim.as_ref().is_some_and(|claim| Some(claim.marker()) == marker) {
            // The metadata commit survived, but the acknowledgement did not.
            // Only repeat the peer reload, never the protected mutation.
            current
        } else {
            if current.etag != self.etag {
                return Err(etag_mismatch());
            }
            if let Some(claim) = &mut claim {
                claim.admit(store).await?;
            }
            let updated = self
                .section
                .encode(self.mode.as_deref(), claim.as_ref().map(receipt::Claim::marker))?;
            let revision = snapshot
                .replace_write_mode(self.section.file(), updated.clone(), attempt.map(|(_, guard)| guard))
                .await
                .map_err(|error| match error {
                    StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => etag_mismatch(),
                    _ => unavailable(),
                })?;
            self.section.project(&snapshot, row, &updated, revision)?.0
        };
        if !single_node_deployment(store) {
            let context = app_context_from_envelope(req.envelope());
            let sys = current_notification_system_for_context(context.as_deref()).ok_or_else(unavailable)?;
            let peers = sys
                .load_bucket_metadata_report(&self.bucket)
                .await
                .map_err(|_| unavailable())?;
            if peers.iter().any(|peer| peer.err.is_some()) {
                return Err(unavailable());
            }
        }
        if let Some(claim) = claim {
            claim.finish(store, &committed).await?;
        }
        owned_json_response(StatusCode::OK, &committed)
    }
}
