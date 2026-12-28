// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Short-lived, caller-owned exports with purpose-specific permissions.

mod bucket_metadata;
pub(super) mod diagnostic_report_v5;
pub(super) mod inspection;
pub(super) mod profile_v5;
mod source;
pub(super) use bucket_metadata::CreateBucketMetadataExportV5Handler;
use source::{Purpose, Source};

use super::admin_v5::read_json_body_with_validated_query;
use super::bucket_settings_v5::authenticate_settings_request;
use super::operation_claims_v5::caller_digest;
use super::pagination_v5::parse_query;
use super::upload_v5::{canonical_id, request_id, request_id_reused};
use super::user::{IAM_EXPORT_FILES, build_iam_export_archive};
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::{
    ECStore, RUSTFS_META_BUCKET, StorageObjectOptions,
    contract::object::{HTTPPreconditions, ObjectOperations as _},
    ecstore_config::com,
    ecstore_error::Error as StorageError,
    ecstore_object::WriteCompletion,
    is_err_object_not_found,
};
use http::{HeaderMap, HeaderValue, StatusCode, header};
use matchit::Params;
use rustfs_config::MAX_IAM_IMPORT_SIZE;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3Result, s3_error};
use rustfs_utils::http::metadata_compat::{get_str_ref, insert_str};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;
use zeroize::Zeroizing;

const LIFETIME: Duration = Duration::minutes(15);
pub(super) struct CreateIamExport;
pub(super) struct GetArtifact;
pub(super) struct DownloadArtifact;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateBody {
    #[serde(default, deserialize_with = "read_include")]
    include: Option<Vec<String>>,
}

fn read_include<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<Option<Vec<String>>, D::Error> {
    Vec::deserialize(deserializer).map(Some)
}

fn export_files(include: Option<Vec<String>>) -> S3Result<Vec<&'static str>> {
    let Some(include) = include else {
        return Ok(IAM_EXPORT_FILES.to_vec());
    };
    let selected: Vec<_> = IAM_EXPORT_FILES
        .iter()
        .copied()
        .filter(|file| include.iter().any(|value| value == file))
        .collect();
    if selected.is_empty() || selected.len() != include.len() {
        return Err(s3_error!(InvalidArgument, "include must contain unique IAM ZIP member names"));
    }
    Ok(selected)
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Artifact {
    #[serde(rename = "files")]
    source: Source,
    size: usize,
    sha256: String,
    #[serde(with = "time::serde::rfc3339")]
    created: OffsetDateTime,
    #[serde(skip)]
    retired: bool,
}

impl Artifact {
    fn from_metadata(metadata: &str, purpose: Purpose) -> S3Result<Self> {
        if metadata.len() > purpose.max_record() {
            return Err(unavailable());
        }
        let record: Self = serde_json::from_str(metadata).map_err(|_| unavailable())?;
        if record.size == 0 || record.size > purpose.limit() {
            return Err(unavailable());
        }
        record.source.validate(purpose)?;
        Ok(record)
    }

    fn require_active(&self) -> S3Result<()> {
        if self.retired || self.expiration()? <= OffsetDateTime::now_utc() {
            return Err(not_found());
        }
        Ok(())
    }

    fn expiration(&self) -> S3Result<OffsetDateTime> {
        self.created.checked_add(LIFETIME).ok_or_else(unavailable)
    }

    fn view(&self, id: Uuid) -> S3Result<Value> {
        let purpose = self.source.purpose();
        Ok(json!({
            "name": format!("artifacts/{}{id}",purpose.artifact_prefix()),
            "mediaType": purpose.media_type(),
            "sizeBytes": self.size.to_string(),
            "sha256": self.sha256,
            "expireTime": self.expiration()?.format(&Rfc3339).map_err(|_| unavailable())?,
        }))
    }

    fn operation(&self, id: Uuid) -> S3Result<AdminResponse> {
        owned_json_response(StatusCode::OK, &self.operation_value(id)?)
    }

    fn operation_value(&self, id: Uuid) -> S3Result<Value> {
        self.require_active()?;
        let artifact = self.view(id)?;
        let response = match &self.source {
            Source::KmsBackup { backup } => backup.view(artifact),
            _ => artifact,
        };
        Ok(json!({
            "name": format!("operations/{}{id}",self.source.purpose().operation_prefix()),
            "done": true,
            "metadata": {
                "target": self.source.purpose().target(),
                "state": "SUCCEEDED",
                "createTime": self.created.format(&Rfc3339).map_err(|_| unavailable())?,
                "cancelable": false,
                "resultsAvailable": false,
            },
            "response": response,
        }))
    }
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable, "export is temporarily unavailable")
}

fn not_found() -> S3Error {
    s3_error!(NoSuchKey, "export not found")
}

fn artifact_id(req: &AdminRequest, params: &Params<'_, '_>) -> S3Result<(Purpose, Uuid)> {
    if req.uri().query().is_some_and(|query| !query.is_empty()) {
        return Err(s3_error!(InvalidArgument, "artifact reads take no query parameters"));
    }
    params.get("artifact").and_then(Purpose::parse_artifact).ok_or_else(not_found)
}

struct Caller {
    store: Arc<ECStore>,
    owner: String,
    purpose: Purpose,
}

impl Caller {
    async fn authorize(req: &AdminRequest, store: Arc<ECStore>, purpose: Purpose) -> S3Result<Self> {
        if !matches!(purpose, Purpose::BucketMetadata | Purpose::ReplicationDiff) {
            purpose.authorize(req, "").await?;
        }
        Ok(Self {
            store,
            owner: faster_hex::hex_string(&caller_digest(req)?),
            purpose,
        })
    }

    async fn authenticate(req: &mut AdminRequest, purpose: Purpose) -> S3Result<Self> {
        let store = authenticate_settings_request(req).await?;
        Self::authorize(req, store, purpose).await
    }

    async fn reauthorize(&self, req: &mut AdminRequest, source: &Source) -> S3Result<()> {
        source.validate(self.purpose)?;
        let current = Self::authenticate(req, self.purpose).await?;
        if self.owner != current.owner || !Arc::ptr_eq(&self.store, &current.store) {
            return Err(s3_error!(AccessDenied));
        }
        source.authorize_buckets(req, &self.store).await
    }

    fn app(&self, req: &AdminRequest) -> S3Result<Arc<AppContext>> {
        app_context_from_envelope(req.envelope())
            .filter(|app| Arc::ptr_eq(&app.object_store(), &self.store))
            .ok_or_else(unavailable)
    }

    fn path(&self, id: Uuid) -> String {
        if self.purpose == Purpose::Profile {
            return format!("{}{}/{id}.json", profile_v5::prefix(self.store.id), self.owner);
        }
        if self.purpose == Purpose::DiagnosticReport {
            return diagnostic_report_v5::path(self.store.id, &self.owner, id);
        }
        format!("admin-v5/media/artifacts/{}/{}{id}", self.owner, self.purpose.artifact_prefix())
    }

    async fn read(&self, id: Uuid) -> S3Result<Option<Artifact>> {
        match self
            .store
            .get_object_info(RUSTFS_META_BUCKET, &self.path(id), &StorageObjectOptions::default())
            .await
        {
            Ok(info) if matches!(self.purpose, Purpose::DiagnosticReport | Purpose::Profile) && info.size <= 1 => {
                Err(not_found())
            }
            Ok(info) => get_str_ref(&info.user_defined, self.purpose.metadata_key())
                .ok_or_else(unavailable)
                .and_then(|data| Artifact::from_metadata(data, self.purpose))
                .map(|mut artifact| {
                    artifact.retired = info.size <= 1;
                    Some(artifact)
                }),
            Err(error) if is_err_object_not_found(&error) => Ok(None),
            Err(_) => Err(unavailable()),
        }
    }

    async fn store(&self, id: Uuid, artifact: &Artifact, ciphertext: Vec<u8>) -> S3Result<()> {
        artifact.source.validate(self.purpose)?;
        if ciphertext.len() > self.purpose.sealed_limit() {
            return Err(unavailable());
        }
        let record = serde_json::to_string(artifact).map_err(|_| unavailable())?;
        if record.len() > self.purpose.max_record() {
            return Err(unavailable());
        }
        let mut options = StorageObjectOptions {
            max_parity: true,
            write_completion: WriteCompletion::TailDrained,
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        insert_str(&mut options.user_defined, self.purpose.metadata_key(), record);
        com::save_config_with_opts_quiet(self.store.clone(), &self.path(id), ciphertext, &options)
            .await
            .map_err(|error| match error {
                StorageError::PreconditionFailed => request_id_reused(),
                _ => unavailable(),
            })
    }
}

fn reissue(artifact: &Artifact, id: Uuid, source: &Source) -> S3Result<AdminResponse> {
    if !artifact.source.same_request(source) {
        return Err(request_id_reused());
    }
    artifact.operation(id)
}

pub(super) fn root_key(app: &AppContext) -> Option<Vec<u8>> {
    app.action_credentials_ref()
        .get_shared()
        .map(|credential| credential.secret_key.as_bytes().to_vec())
        .filter(|key| !key.is_empty())
}

pub(super) struct DiffExport {
    caller: Caller,
    source: Source,
    id: Uuid,
}

impl DiffExport {
    pub(super) async fn new(req: &mut AdminRequest, id: Uuid, bucket: &str, prefix: &str) -> S3Result<Self> {
        let caller = Caller::authenticate(req, Purpose::ReplicationDiff).await?;
        caller.purpose.authorize_key(req, bucket, prefix).await?;
        let incarnation = caller
            .store
            .find_live_bucket_incarnation_id_from_disk(bucket)
            .await
            .map_err(|error| match error {
                StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
                _ => unavailable(),
            })?
            .ok_or_else(|| s3_error!(NoSuchBucket))?;
        Ok(Self {
            caller,
            source: Source::ReplicationDiff {
                bucket: bucket.to_owned(),
                prefix: prefix.to_owned(),
                incarnation,
            },
            id,
        })
    }

    pub(super) async fn existing(&self, req: &mut AdminRequest) -> S3Result<Option<AdminResponse>> {
        existing(&self.caller, req, self.id, &self.source).await
    }

    pub(super) async fn publish(self, req: &mut AdminRequest, bytes: Vec<u8>) -> S3Result<AdminResponse> {
        publish(&self.caller, req, self.id, self.source, bytes).await
    }
}

/// The caller serializes the snapshot under the KMS service guard. Only the
/// immutable encrypted artifact is published, so it doubles as the receipt.
pub(super) async fn export_kms_backup(
    req: &mut AdminRequest,
    id: Uuid,
    requested: Option<&str>,
    prepare: impl std::future::Future<Output = S3Result<(super::kms_backup::v5::Backup, Vec<u8>)>> + Send,
) -> S3Result<AdminResponse> {
    let caller = Caller::authenticate(req, Purpose::KmsBackup).await?;
    if let Some(artifact) = caller.read(id).await? {
        caller.reauthorize(req, &artifact.source).await?;
        let Source::KmsBackup { backup } = &artifact.source else {
            return Err(unavailable());
        };
        if !backup.matches(requested) {
            return Err(request_id_reused());
        }
        return artifact.operation(id);
    }
    let (backup, body) = prepare.await?;
    publish(&caller, req, id, Source::KmsBackup { backup }, body).await
}

pub(super) async fn read_export_operation(
    req: &mut AdminRequest,
    store: Arc<ECStore>,
    name: &str,
) -> S3Result<Option<AdminResponse>> {
    let Some((purpose, id)) = Purpose::parse_operation(name)? else {
        return Ok(None);
    };
    let caller = Caller::authorize(req, store, purpose).await?;
    let artifact = caller.read(id).await?.ok_or_else(not_found)?;
    caller.reauthorize(req, &artifact.source).await?;
    artifact.operation(id).map(Some)
}

async fn existing(caller: &Caller, req: &mut AdminRequest, id: Uuid, source: &Source) -> S3Result<Option<AdminResponse>> {
    let Some(artifact) = caller.read(id).await? else {
        return Ok(None);
    };
    caller.reauthorize(req, &artifact.source).await?;
    reissue(&artifact, id, source).map(Some)
}

async fn publish(caller: &Caller, req: &mut AdminRequest, id: Uuid, source: Source, body: Vec<u8>) -> S3Result<AdminResponse> {
    let body = Zeroizing::new(body);
    if body.is_empty() || body.len() > caller.purpose.limit() {
        return Err(s3_error!(EntityTooLarge, "export exceeds the size limit"));
    }
    let app = caller.app(req)?;
    let key = Zeroizing::new(
        rustfs_iam::keyring::encrypt_key()
            .or_else(|| root_key(&app))
            .ok_or_else(unavailable)?,
    );
    let (size, sha256, ciphertext) = tokio::task::spawn_blocking(move || {
        let digest = faster_hex::hex_string(&Sha256::digest(body.as_slice()));
        rustfs_crypto::encrypt_stream_io(&key, &body).map(|ciphertext| (body.len(), digest, ciphertext))
    })
    .await
    .map_err(|_| unavailable())?
    .map_err(|_| unavailable())?;
    caller.reauthorize(req, &source).await?;
    if let Source::DiagnosticReport { report } = &source {
        report.check_node(&app)?;
    }
    let artifact = Artifact {
        source,
        size,
        sha256,
        created: OffsetDateTime::now_utc(),
        retired: false,
    };
    match caller.store(id, &artifact, ciphertext).await {
        Ok(()) => artifact.operation(id),
        Err(error) if error.code().as_str() == "RequestIdReused" => {
            existing(caller, req, id, &artifact.source).await?.ok_or_else(unavailable)
        }
        Err(error) => Err(error),
    }
}

/// Publish the exact JSON whose digest is used for subsequent recovery decisions.
/// The caller validates the current observation before supplying the evidence.
pub(super) async fn export_recovery_record(
    req: &mut AdminRequest,
    id: Uuid,
    record: &str,
    observation_receipt: &str,
    evidence: impl std::future::Future<Output = S3Result<Vec<u8>>> + Send,
) -> S3Result<AdminResponse> {
    let caller = Caller::authenticate(req, Purpose::RecoveryRecord).await?;
    let binding = Zeroizing::new(serde_json::to_vec(&(record, observation_receipt)).map_err(|_| unavailable())?);
    let source = Source::RecoveryRecord {
        observation: Sha256::digest(binding.as_slice()).into(),
    };
    if let Some(operation) = existing(&caller, req, id, &source).await? {
        return Ok(operation);
    }
    publish(&caller, req, id, source, evidence.await?).await
}

#[async_trait::async_trait]
impl Operation for CreateIamExport {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = Caller::authenticate(&mut req, Purpose::Iam).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let body: CreateBody = read_json_body_with_validated_query(&mut req, 2048).await?;
        let files = export_files(body.include)?;
        let source = Source::Iam(files.iter().map(|file| (*file).to_owned()).collect());
        if let Some(operation) = existing(&caller, &mut req, id, &source).await? {
            return Ok(operation);
        }
        let app = caller.app(&req)?;
        let iam = app.iam();
        if !iam.is_ready() {
            return Err(unavailable());
        }
        let zip = build_iam_export_archive(&iam.handle(), &files)
            .await
            .map_err(|_| unavailable())?;
        publish(&caller, &mut req, id, source, zip).await
    }
}

#[async_trait::async_trait]
impl Operation for GetArtifact {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (purpose, id) = artifact_id(&req, &params)?;
        let caller = Caller::authenticate(&mut req, purpose).await?;
        let artifact = caller.read(id).await?.ok_or_else(not_found)?;
        caller.reauthorize(&mut req, &artifact.source).await?;
        artifact.require_active()?;
        owned_json_response(StatusCode::OK, &artifact.view(id)?)
    }
}

#[async_trait::async_trait]
impl Operation for DownloadArtifact {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (purpose, id) = artifact_id(&req, &params)?;
        let caller = Caller::authenticate(&mut req, purpose).await?;
        let first = caller.read(id).await?.ok_or_else(not_found)?;
        first.require_active()?;
        first.source.authorize_buckets(&req, &caller.store).await?;
        let (ciphertext, info) = com::read_config_limited_preserve_empty_with_metadata_opts(
            caller.store.clone(),
            &caller.path(id),
            &StorageObjectOptions::default(),
            purpose.sealed_limit(),
        )
        .await
        .map_err(|error| match error {
            StorageError::ConfigNotFound => not_found(),
            _ => unavailable(),
        })?;
        let artifact = get_str_ref(&info.user_defined, purpose.metadata_key())
            .ok_or_else(unavailable)
            .and_then(|data| Artifact::from_metadata(data, purpose))?;
        if first.source != artifact.source || first.sha256 != artifact.sha256 {
            return Err(unavailable());
        }
        if ciphertext.len() <= 1 {
            return Err(not_found());
        }
        artifact.require_active()?;
        let app = caller.app(&req)?;
        let keys: Vec<_> = rustfs_iam::keyring::decrypt_keys()
            .into_iter()
            .chain(root_key(&app))
            .map(Zeroizing::new)
            .collect();
        let body = tokio::task::spawn_blocking(move || {
            keys.iter()
                .find_map(|key| rustfs_crypto::decrypt_stream_io(key, &ciphertext).ok())
        })
        .await
        .map_err(|_| unavailable())?
        .ok_or_else(unavailable)?;
        if body.len() != artifact.size || faster_hex::hex_string(&Sha256::digest(&body)) != artifact.sha256 {
            return Err(unavailable());
        }
        caller.reauthorize(&mut req, &artifact.source).await?;
        artifact.source.authorize_payload(&req, &body).await?;
        artifact.require_active()?;
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(purpose.media_type()));
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        headers.insert(header::CONTENT_DISPOSITION, HeaderValue::from_static(purpose.disposition()));
        headers.insert(header::CONTENT_LENGTH, HeaderValue::from(body.len()));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), headers))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn export_selection_uses_zip_order_for_replays() {
        let files = vec!["users.json".into(), "policies.json".into()];
        assert_eq!(export_files(Some(files)).unwrap(), ["policies.json", "users.json"]);
        assert_eq!(export_files(None).unwrap(), IAM_EXPORT_FILES);
        assert!(export_files(Some(vec!["users.json".into(), "users.json".into()])).is_err());
        assert!(export_files(Some(vec![])).is_err());
        assert!(serde_json::from_str::<CreateBody>(r#"{"include":null}"#).is_err());
    }

    #[tokio::test]
    async fn export_archive_and_receipt_survive_store_reopen() {
        use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
            isolated_store_over_temp_disks, open_store_over_temp_disks,
        };

        let (dirs, store) = isolated_store_over_temp_disks().await;
        let caller = Caller {
            store,
            owner: "test-owner".to_owned(),
            purpose: Purpose::Iam,
        };
        let id = Uuid::new_v4();
        let encrypted = vec![65, 71, 91];
        let artifact = Artifact {
            source: Source::Iam(vec!["users.json".to_owned()]),
            size: 42,
            sha256: "0".repeat(64),
            created: OffsetDateTime::now_utc(),
            retired: false,
        };
        caller.store(id, &artifact, encrypted.clone()).await.unwrap();
        assert!(caller.store(id, &artifact, vec![97, 113]).await.is_err());
        drop(caller);

        let store = open_store_over_temp_disks(&dirs).await;
        let owner = Caller {
            store: store.clone(),
            owner: "test-owner".to_owned(),
            purpose: Purpose::Iam,
        };
        let other = Caller {
            store,
            owner: "test-other".to_owned(),
            purpose: Purpose::Iam,
        };
        assert!(other.read(id).await.unwrap().is_none());
        let stored = owner.read(id).await.unwrap().unwrap();
        assert!(reissue(&stored, id, &Source::Iam(vec!["users.json".into()])).is_ok());
        assert_eq!(
            reissue(&stored, id, &Source::Iam(vec!["policies.json".into()]))
                .unwrap_err()
                .status_code(),
            Some(StatusCode::CONFLICT)
        );
        assert_eq!(com::read_config(owner.store.clone(), &owner.path(id)).await.unwrap(), encrypted);
    }

    #[test]
    fn expired_artifact_hides_its_operation() {
        let artifact = Artifact {
            source: Source::Iam(vec!["users.json".to_owned()]),
            size: 42,
            sha256: "0".repeat(64),
            created: OffsetDateTime::now_utc() - LIFETIME,
            retired: false,
        };
        assert_eq!(artifact.operation(Uuid::new_v4()).unwrap_err().status_code(), Some(StatusCode::NOT_FOUND));
    }

    proptest! {
        #[test]
        fn export_selection_rejects_non_members(member in "invalid[A-Za-z0-9_/.]{0,28}") {
            prop_assert!(export_files(Some(vec![member])).is_err());
        }
    }
}
