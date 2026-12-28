// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Admission and byte staging for short-lived, caller-owned administrative uploads.

use super::admin_v5::{UPLOAD_STATE_CHANGED, deployment_methods, read_json_body_with_validated_query};
use super::bucket_settings_v5::{authenticate_settings_request, present_value, settings_etag_mismatch};
use super::operation_claims_v5::caller_digest;
use super::pagination_v5::parse_query;
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::utils::owned_json_response;
use crate::storage::storage_api::{
    ECStore, RUSTFS_META_BUCKET, StorageObjectOptions,
    contract::object::{HTTPPreconditions, ObjectOperations as _},
    ecstore_config::com,
    ecstore_error::Error as StorageError,
    ecstore_object::WriteCompletion,
    is_err_object_not_found, with_config_object_write_lock,
};
use http::{StatusCode, header};
use matchit::Params;
use rustfs_config::{MAX_BUCKET_METADATA_IMPORT_SIZE, MAX_IAM_IMPORT_SIZE};
use rustfs_policy::policy::action::{Action, AdminAction, KmsAction};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::metadata_compat::{get_str_ref, insert_str};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::{Uuid, Variant, Version};

pub(super) mod metadata;

const MAX_RECORD: usize = 2048;
const MAX_CREATE_BODY: usize = 16 * 1024;
const UPLOAD_METADATA: &str = "admin-v5-upload";
const UPLOAD_LIFETIME: Duration = Duration::minutes(15);
const BUCKET_UPLOAD_PREFIX: &str = "bucket-metadata-";
const KMS_UPLOAD_PREFIX: &str = "kms-restore-";
const TLS_UPLOAD_PREFIX: &str = "tls-certificate-";
const INSPECTION_UPLOAD_PREFIX: &str = "inspection-public-key-";

pub(super) struct CreateUpload;
pub(super) struct GetUpload;
pub(super) struct WriteUpload;
pub(super) struct DeleteUpload;

#[derive(Clone, Copy, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Purpose {
    IamImport,
    BucketMetadataImport,
    KmsRestore,
    TlsCertificatePublish,
    InspectionPublicKey,
}

impl Purpose {
    fn target(self) -> &'static str {
        match self {
            Self::IamImport => "iamImports",
            Self::BucketMetadataImport => "bucketMetadataImports",
            Self::KmsRestore => "kmsRestores",
            Self::TlsCertificatePublish => "tlsCertificate",
            Self::InspectionPublicKey => "inspectionArchives",
        }
    }

    fn action(self) -> Action {
        match self {
            Self::IamImport => Action::AdminAction(AdminAction::ImportIAMAction),
            Self::BucketMetadataImport => Action::AdminAction(AdminAction::ImportBucketMetadataAction),
            Self::KmsRestore => Action::KmsAction(KmsAction::RestoreAction),
            Self::TlsCertificatePublish => Action::AdminAction(AdminAction::TLSCertificatePublishAdminAction),
            Self::InspectionPublicKey => Action::AdminAction(AdminAction::InspectDataAction),
        }
    }

    fn limit(self) -> usize {
        match self {
            Self::IamImport => MAX_IAM_IMPORT_SIZE,
            Self::BucketMetadataImport => MAX_BUCKET_METADATA_IMPORT_SIZE,
            Self::KmsRestore => super::kms_backup::v5::MAX_ARCHIVE_BYTES,
            Self::TlsCertificatePublish => 128 * 1024,
            Self::InspectionPublicKey => super::inspect_archive::MAX_PUBLIC_KEY_PEM_BYTES,
        }
    }

    fn name(self, id: Uuid) -> String {
        match self {
            Self::IamImport => format!("uploads/{id}"),
            Self::BucketMetadataImport => format!("uploads/{BUCKET_UPLOAD_PREFIX}{id}"),
            Self::KmsRestore => format!("uploads/{KMS_UPLOAD_PREFIX}{id}"),
            Self::TlsCertificatePublish => format!("uploads/{TLS_UPLOAD_PREFIX}{id}"),
            Self::InspectionPublicKey => format!("uploads/{INSPECTION_UPLOAD_PREFIX}{id}"),
        }
    }
}

#[derive(Clone, Deserialize, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Binding {
    purpose: Purpose,
    target: String,
    #[serde(default, skip_serializing_if = "Option::is_none", deserialize_with = "present_value")]
    bucket: Option<String>,
    size_bytes: String,
    sha256: String,
}

impl Binding {
    fn size(&self) -> S3Result<usize> {
        let invalid = || s3_error!(InvalidArgument, "invalid upload purpose, target, size, or digest");
        let size = self.size_bytes.parse::<usize>().map_err(|_| invalid())?;
        if self.target != self.purpose.target()
            || self.bucket.as_deref().is_some_and(|bucket| {
                self.purpose != Purpose::BucketMetadataImport || !super::bucket_meta_v5::valid_bucket(bucket)
            })
            || size == 0
            || self.size_bytes != size.to_string()
            || self.sha256.len() != 64
            || !self
                .sha256
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
        {
            return Err(invalid());
        }
        if size > self.purpose.limit() {
            return Err(s3_error!(EntityTooLarge, "upload exceeds the size limit"));
        }
        Ok(size)
    }

    fn matches(&self, body: &[u8], size: usize) -> bool {
        body.len() == size && faster_hex::hex_string(&Sha256::digest(body)) == self.sha256
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum State {
    Pending,
    Ready,
    Invalid,
    Consumed,
    Deleted,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Upload {
    binding: Binding,
    #[serde(with = "time::serde::rfc3339")]
    expires: OffsetDateTime,
    state: State,
    revision: Uuid,
    deleted_from: Option<String>,
    #[serde(skip)]
    retired: bool,
}

impl Upload {
    fn new(binding: Binding) -> Self {
        Self {
            binding,
            expires: OffsetDateTime::now_utc() + UPLOAD_LIFETIME,
            state: State::Pending,
            revision: Uuid::new_v4(),
            deleted_from: None,
            retired: false,
        }
    }

    fn etag(&self) -> String {
        format!("\"{}\"", self.revision)
    }

    fn view(&self, id: Uuid) -> S3Result<Value> {
        let expires = self.expires.format(&Rfc3339).map_err(|_| unavailable())?;
        let mut value = json!({
            "name": self.binding.purpose.name(id), "purpose": self.binding.purpose,
            "target": self.binding.target, "sizeBytes": self.binding.size_bytes, "sha256": self.binding.sha256,
            "state": self.state, "expireTime": expires, "etag": self.etag(),
        });
        if let Some(bucket) = &self.binding.bucket {
            value["bucket"] = json!(bucket);
        }
        Ok(value)
    }

    fn active(&self) -> bool {
        !self.retired && self.state != State::Deleted && self.expires > OffsetDateTime::now_utc()
    }

    fn change_state(&mut self, state: State) {
        self.state = state;
        self.revision = Uuid::new_v4();
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteQuery {
    etag: String,
    request_id: Option<String>,
}

#[derive(Deserialize, PartialEq, Eq, Serialize)]
#[serde(deny_unknown_fields)]
struct DeleteClaim {
    upload: Uuid,
    etag: String,
}

pub(super) fn canonical_id(raw: &str) -> Option<Uuid> {
    let id = Uuid::try_parse(raw).ok()?;
    (id.get_variant() == Variant::RFC4122 && id.get_version() == Some(Version::Random) && id.hyphenated().to_string() == raw)
        .then_some(id)
}

pub(super) fn request_id(raw: Option<&str>) -> S3Result<Option<Uuid>> {
    raw.map(|value| canonical_id(value).ok_or_else(|| s3_error!(InvalidArgument, "requestId must be a canonical UUIDv4")))
        .transpose()
}

async fn read_create_request(req: &mut AdminRequest) -> S3Result<(Option<Uuid>, Binding)> {
    let query: CreateQuery = parse_query(req.uri().query())?;
    let id = request_id(query.request_id.as_deref())?;
    let binding: Binding = read_json_body_with_validated_query(req, MAX_CREATE_BODY).await?;
    binding.size()?;
    Ok((id, binding))
}

fn upload_id(params: &Params<'_, '_>) -> S3Result<(Purpose, Uuid)> {
    let raw = params.get("upload").ok_or_else(not_found)?;
    let (purpose, raw) = if let Some(id) = raw.strip_prefix(BUCKET_UPLOAD_PREFIX) {
        (Purpose::BucketMetadataImport, id)
    } else if let Some(id) = raw.strip_prefix(KMS_UPLOAD_PREFIX) {
        (Purpose::KmsRestore, id)
    } else if let Some(id) = raw.strip_prefix(TLS_UPLOAD_PREFIX) {
        (Purpose::TlsCertificatePublish, id)
    } else if let Some(id) = raw.strip_prefix(INSPECTION_UPLOAD_PREFIX) {
        (Purpose::InspectionPublicKey, id)
    } else {
        (Purpose::IamImport, raw)
    };
    Ok((purpose, canonical_id(raw).ok_or_else(not_found)?))
}

fn no_query(req: &AdminRequest) -> S3Result<()> {
    if req.uri().query().is_some_and(|query| !query.is_empty()) {
        return Err(s3_error!(InvalidArgument, "this upload method does not accept query parameters"));
    }
    Ok(())
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable, "administrative upload storage is unavailable")
}

fn not_found() -> S3Error {
    s3_error!(NoSuchKey, "upload not found")
}

fn conflict() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom(UPLOAD_STATE_CHANGED.into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

pub(super) fn request_id_reused() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("RequestIdReused".into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

struct StoredUpload {
    upload: Upload,
    storage_etag: String,
}

struct Caller {
    store: Arc<ECStore>,
    prefix: String,
    purpose: Purpose,
    bucket: Option<String>,
}

impl Caller {
    async fn authenticate(req: &mut AdminRequest, purpose: Purpose) -> S3Result<Self> {
        let store = authenticate_settings_request(req).await?;
        Self::authorize(req, store, purpose, None).await
    }

    async fn authenticate_upload(req: &mut AdminRequest, purpose: Purpose, id: Uuid) -> S3Result<Self> {
        let store = authenticate_settings_request(req).await?;
        Self::authorize_upload(req, store, purpose, id).await
    }

    async fn authorize_upload(req: &AdminRequest, store: Arc<ECStore>, purpose: Purpose, id: Uuid) -> S3Result<Self> {
        // Only the authenticated owner's persisted binding can select the
        // bucket for a follow-up request. No archive bytes are read here.
        let bucket = if purpose == Purpose::BucketMetadataImport {
            let prefix = Self::prefix(&caller_digest(req)?);
            Self::read_upload(&store, &format!("{prefix}/{id}"))
                .await?
                .filter(|record| record.upload.binding.purpose == purpose)
                .and_then(|record| record.upload.binding.bucket)
        } else {
            None
        };
        Self::authorize(req, store, purpose, bucket).await
    }

    fn prefix(owner: &[u8; 32]) -> String {
        format!("admin-v5/media/uploads/{}", faster_hex::hex_string(owner))
    }

    async fn authorize(req: &AdminRequest, store: Arc<ECStore>, purpose: Purpose, bucket: Option<String>) -> S3Result<Self> {
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            cred,
            info.is_owner && cred.session_token.is_empty() && !cred.is_service_account(),
            vec![purpose.action()],
            bucket
                .as_deref()
                .map_or_else(|| AdminResourceScope::bucket_object("", ""), AdminResourceScope::bucket),
        )
        .await?;
        if purpose == Purpose::TlsCertificatePublish {
            super::tls_certificate::publish_v5::transport(req, &store)?;
        }
        let owner = match purpose {
            Purpose::IamImport => super::groups_v5::batch::owner(req).await?,
            Purpose::BucketMetadataImport
            | Purpose::KmsRestore
            | Purpose::TlsCertificatePublish
            | Purpose::InspectionPublicKey => caller_digest(req)?,
        };
        Ok(Self {
            store,
            prefix: Self::prefix(&owner),
            purpose,
            bucket,
        })
    }

    async fn reauthorize(&self, req: &mut AdminRequest) -> S3Result<()> {
        let store = authenticate_settings_request(req).await?;
        let current = Self::authorize(req, store, self.purpose, self.bucket.clone()).await?;
        if !Arc::ptr_eq(&self.store, &current.store) || self.prefix != current.prefix {
            return Err(s3_error!(AccessDenied));
        }
        Ok(())
    }

    fn record(&self, id: Uuid) -> String {
        format!("{}/{id}", self.prefix)
    }

    fn encryption_key(&self, req: &AdminRequest) -> S3Result<Vec<u8>> {
        let app = app_context_from_envelope(req.envelope())
            .filter(|app| Arc::ptr_eq(&app.object_store(), &self.store))
            .ok_or_else(unavailable)?;
        rustfs_iam::keyring::encrypt_key()
            .or_else(|| {
                app.action_credentials_ref()
                    .get_shared()
                    .map(|credential| credential.secret_key.as_bytes().to_vec())
            })
            .filter(|key| !key.is_empty())
            .ok_or_else(unavailable)
    }

    fn lock(&self) -> String {
        format!("{}:mutate", self.prefix)
    }

    async fn read<T: serde::de::DeserializeOwned>(&self, name: &str) -> S3Result<Option<T>> {
        match com::read_config_limited_preserve_empty_with_metadata_opts(
            self.store.clone(),
            name,
            &StorageObjectOptions::default(),
            MAX_RECORD,
        )
        .await
        {
            Ok((data, _)) => serde_json::from_slice(&data).map(Some).map_err(|_| unavailable()),
            Err(StorageError::ConfigNotFound) => Ok(None),
            Err(_) => Err(unavailable()),
        }
    }

    async fn put_claim(&self, path: &str, claim: &DeleteClaim) -> S3Result<()> {
        let data = serde_json::to_vec(claim).map_err(|_| unavailable())?;
        if data.len() > MAX_RECORD {
            return Err(unavailable());
        }
        self.put(path, data, new_record_options(None)).await
    }

    async fn put(&self, path: &str, data: Vec<u8>, options: StorageObjectOptions) -> S3Result<()> {
        com::save_config_with_opts_quiet(self.store.clone(), path, data, &options)
            .await
            .map_err(|error| match error {
                StorageError::PreconditionFailed => conflict(),
                _ => unavailable(),
            })
    }

    async fn load_upload(&self, id: Uuid) -> S3Result<Option<StoredUpload>> {
        Self::read_upload(&self.store, &self.record(id)).await
    }

    async fn read_upload(store: &Arc<ECStore>, path: &str) -> S3Result<Option<StoredUpload>> {
        let info = match store
            .get_object_info(RUSTFS_META_BUCKET, path, &StorageObjectOptions::default())
            .await
        {
            Ok(info) => info,
            Err(error) if is_err_object_not_found(&error) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let metadata = get_str_ref(&info.user_defined, UPLOAD_METADATA)
            .filter(|record| record.len() <= MAX_RECORD)
            .ok_or_else(unavailable)?;
        let mut upload: Upload = serde_json::from_str(metadata).map_err(|_| unavailable())?;
        upload.binding.size().map_err(|_| unavailable())?;
        upload.retired = info.size <= 1;
        let storage_etag = info.etag.filter(|etag| !etag.is_empty()).ok_or_else(unavailable)?;
        Ok(Some(StoredUpload { upload, storage_etag }))
    }

    fn matches(&self, binding: &Binding) -> bool {
        self.purpose == binding.purpose && self.bucket == binding.bucket
    }

    async fn active_upload(&self, id: Uuid) -> S3Result<StoredUpload> {
        self.load_upload(id)
            .await?
            .filter(|current| self.matches(&current.upload.binding) && current.upload.active())
            .ok_or_else(not_found)
    }

    async fn save_upload(&self, id: Uuid, upload: &Upload, previous: Option<String>, sealed: Option<Vec<u8>>) -> S3Result<()> {
        if (upload.state == State::Ready) != sealed.is_some() {
            return Err(unavailable());
        }
        let record = serde_json::to_string(upload).map_err(|_| unavailable())?;
        if record.len() > MAX_RECORD {
            return Err(unavailable());
        }
        let mut options = new_record_options(previous);
        insert_str(&mut options.user_defined, UPLOAD_METADATA, record);
        // The storage ETag must change even when only the upload state changes.
        let body = sealed.unwrap_or_else(|| upload.revision.as_bytes().to_vec());
        self.put(&self.record(id), body, options).await
    }
}

fn new_record_options(previous: Option<String>) -> StorageObjectOptions {
    let preconditions = match previous {
        Some(etag) => HTTPPreconditions {
            if_match: Some(etag),
            ..Default::default()
        },
        None => HTTPPreconditions {
            if_none_match: Some("*".to_owned()),
            ..Default::default()
        },
    };
    StorageObjectOptions {
        max_parity: true,
        write_completion: WriteCompletion::TailDrained,
        http_preconditions: Some(preconditions),
        ..Default::default()
    }
}

/// Overwrite expired or deleted upload payloads with a one-byte tombstone while
/// retaining `user_defined` metadata so `requestId` reuse and delete replays stay intact.
pub(in crate::admin::handlers) async fn retire_expired(
    store: &Arc<ECStore>,
    name: &str,
    now: OffsetDateTime,
) -> Result<(), StorageError> {
    let info = store
        .get_object_info(RUSTFS_META_BUCKET, name, &StorageObjectOptions::default())
        .await?;
    if info.size <= 1 {
        return Ok(());
    }
    let metadata = get_str_ref(&info.user_defined, UPLOAD_METADATA)
        .filter(|record| record.len() <= MAX_RECORD)
        .ok_or(StorageError::CorruptedFormat)?;
    let upload: Upload = serde_json::from_str(metadata).map_err(|_| StorageError::CorruptedFormat)?;
    upload.binding.size().map_err(|_| StorageError::CorruptedFormat)?;
    if upload.state != State::Deleted && upload.expires > now {
        return Ok(());
    }
    let etag = info.etag.filter(|tag| !tag.is_empty()).ok_or(StorageError::CorruptedFormat)?;
    let mut opts = new_record_options(Some(etag));
    insert_str(&mut opts.user_defined, UPLOAD_METADATA, metadata.to_owned());
    com::save_config_with_opts_quiet(store.clone(), name, vec![0], &opts).await
}

#[async_trait::async_trait]
impl Operation for CreateUpload {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let (request, binding) = read_create_request(&mut req).await?;
        let caller = Caller::authorize(&req, store, binding.purpose, binding.bucket.clone()).await?;
        let required = match binding.purpose {
            Purpose::IamImport => None,
            Purpose::BucketMetadataImport => Some("CreateBucketMetadataImport"),
            Purpose::KmsRestore => Some("ValidateKmsRestore"),
            Purpose::TlsCertificatePublish => Some("PublishTlsCertificate"),
            Purpose::InspectionPublicKey => Some("CreateInspectionArchive"),
        };
        if let Some(method) = required
            && !deployment_methods(&req, &caller.store).await.contains(&method)
        {
            return Err(unavailable());
        }
        let id = request.unwrap_or_else(Uuid::new_v4);
        caller.encryption_key(&req)?;
        with_config_object_write_lock(caller.store.clone(), caller.lock(), move |guard| async move {
            caller.reauthorize(&mut req).await?;
            if let Some(StoredUpload { upload, .. }) = caller.load_upload(id).await? {
                if upload.binding != binding {
                    return Err(request_id_reused());
                }
                if !upload.active() {
                    return Err(not_found());
                }
                return owned_json_response(StatusCode::OK, &upload.view(id)?);
            }
            let upload = Upload::new(binding);
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            caller.save_upload(id, &upload, None, None).await?;
            owned_json_response(StatusCode::OK, &upload.view(id)?)
        })
        .await
        .map_err(|_| unavailable())?
    }
}

#[async_trait::async_trait]
impl Operation for GetUpload {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (purpose, id) = upload_id(&params)?;
        let caller = Caller::authenticate_upload(&mut req, purpose, id).await?;
        no_query(&req)?;
        let StoredUpload { upload, .. } = caller.active_upload(id).await?;
        caller.reauthorize(&mut req).await?;
        owned_json_response(StatusCode::OK, &upload.view(id)?)
    }
}

#[async_trait::async_trait]
impl Operation for WriteUpload {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (purpose, id) = upload_id(&params)?;
        let caller = Caller::authenticate_upload(&mut req, purpose, id).await?;
        no_query(&req)?;
        let StoredUpload { upload, .. } = caller.active_upload(id).await?;
        if purpose == Purpose::InspectionPublicKey
            && !deployment_methods(&req, &caller.store)
                .await
                .contains(&"CreateInspectionArchive")
        {
            return Err(unavailable());
        }
        if purpose == Purpose::TlsCertificatePublish
            && !deployment_methods(&req, &caller.store)
                .await
                .contains(&"PublishTlsCertificate")
        {
            return Err(unavailable());
        }
        if upload.state != State::Pending {
            return Err(conflict());
        }
        if req
            .headers()
            .get(header::CONTENT_TYPE)
            .is_none_or(|value| value != "application/octet-stream")
        {
            return Err(s3_error!(InvalidArgument, "expected application/octet-stream"));
        }
        let size = upload.binding.size()?;
        let body = req.take_body().store_all_limited(size).await;
        let sealed = match body {
            Ok(body) if upload.binding.matches(&body, size) => {
                let key = caller.encryption_key(&req)?;
                let encrypted = tokio::task::spawn_blocking(move || rustfs_crypto::encrypt_stream_io(&key, &body))
                    .await
                    .map_err(|_| unavailable())?
                    .map_err(|_| unavailable())?;
                Ok(encrypted)
            }
            Ok(_) => Err(s3_error!(InvalidArgument, "upload length or digest did not match")),
            Err(error) if error.is::<rustfs_s3_types::BodyTooLarge>() => {
                Err(s3_error!(EntityTooLarge, "upload exceeds the declared size"))
            }
            Err(_) => Err(s3_error!(InvalidRequest, "upload stream did not complete")),
        };
        with_config_object_write_lock(caller.store.clone(), caller.lock(), move |guard| async move {
            caller.reauthorize(&mut req).await?;
            let StoredUpload {
                upload: mut current,
                storage_etag,
            } = caller.active_upload(id).await?;
            if current.revision != upload.revision {
                return Err(conflict());
            }
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            match sealed {
                Ok(sealed) => {
                    current.change_state(State::Ready);
                    caller.save_upload(id, &current, Some(storage_etag), Some(sealed)).await?;
                    owned_json_response(
                        StatusCode::OK,
                        &json!({
                            "name": current.binding.purpose.name(id), "sizeBytes": current.binding.size_bytes,
                            "sha256": current.binding.sha256, "state": current.state,
                        }),
                    )
                }
                Err(error) => {
                    current.change_state(State::Invalid);
                    caller.save_upload(id, &current, Some(storage_etag), None).await?;
                    Err(error)
                }
            }
        })
        .await
        .map_err(|_| unavailable())?
    }
}

#[async_trait::async_trait]
impl Operation for DeleteUpload {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (purpose, id) = upload_id(&params)?;
        let caller = Caller::authenticate_upload(&mut req, purpose, id).await?;
        let query: DeleteQuery = parse_query(req.uri().query())?;
        let request = request_id(query.request_id.as_deref())?;
        with_config_object_write_lock(caller.store.clone(), caller.lock(), move |guard| async move {
            caller.reauthorize(&mut req).await?;
            let claim = DeleteClaim {
                upload: id,
                etag: query.etag,
            };
            let claim_path = request.map(|id| format!("{}/delete/{id}.json", caller.prefix));
            let mut replay = false;
            if let Some(path) = &claim_path
                && let Some(stored) = caller.read::<DeleteClaim>(path).await?
            {
                if stored != claim {
                    return Err(request_id_reused());
                }
                replay = true;
            }
            let StoredUpload {
                mut upload,
                storage_etag,
            } = caller
                .load_upload(id)
                .await?
                .filter(|stored| caller.matches(&stored.upload.binding))
                .ok_or_else(not_found)?;
            if upload.state == State::Deleted && replay && upload.deleted_from.as_ref() == Some(&claim.etag) {
                return owned_json_response(StatusCode::OK, &json!({}));
            }
            if !upload.active() {
                return Err(not_found());
            }
            if upload.state == State::Consumed {
                return Err(conflict());
            }
            if upload.etag() != claim.etag {
                return Err(settings_etag_mismatch());
            }
            if guard.is_lock_lost() {
                return Err(unavailable());
            }
            if let Some(path) = &claim_path
                && !replay
            {
                caller.put_claim(path, &claim).await?;
            }
            caller.reauthorize(&mut req).await?;
            if guard.is_lock_lost() || !upload.active() {
                return Err(unavailable());
            }
            upload.deleted_from = Some(claim.etag);
            upload.change_state(State::Deleted);
            caller.save_upload(id, &upload, Some(storage_etag), None).await?;
            owned_json_response(StatusCode::OK, &json!({}))
        })
        .await
        .map_err(|_| unavailable())?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use http::Method;
    use proptest::prelude::*;

    #[tokio::test]
    async fn create_upload_accepts_only_one_valid_request_id_query() {
        let id = Uuid::new_v4();
        let body = json!({
            "purpose": "IAM_IMPORT",
            "target": "iamImports",
            "sizeBytes": "1",
            "sha256": "0".repeat(64),
        })
        .to_string();
        let request = |query: &str| {
            TestRequest::new(Method::POST, format!("/rustfs/admin/v5/uploads{query}"))
                .header("content-type", "application/json")
                .body(rustfs_s3_types::Body::from(body.clone().into_bytes()))
                .build()
        };

        let mut req = request(&format!("?requestId={id}"));
        let (parsed, binding) = read_create_request(&mut req).await.unwrap();
        assert_eq!(parsed, Some(id));
        assert_eq!(binding.size().unwrap(), 1);

        assert!(read_create_request(&mut request("")).await.unwrap().0.is_none());
        assert!(
            read_create_request(&mut request(&format!("?requestId={id}&requestId={id}")))
                .await
                .is_err()
        );
        assert!(read_create_request(&mut request("?unknown=value")).await.is_err());
    }

    #[test]
    fn upload_bucket_is_optional_only_for_bucket_metadata_import() {
        let mut input = json!({
            "purpose":"BUCKET_METADATA_IMPORT","target":"bucketMetadataImports",
            "sizeBytes":"1","sha256":"a".repeat(64)
        });
        let legacy: Binding = serde_json::from_value(input.clone()).unwrap();
        assert_eq!(serde_json::to_value(&legacy).unwrap(), input);
        assert!(
            Upload::new(legacy.clone())
                .view(Uuid::new_v4())
                .unwrap()
                .get("bucket")
                .is_none()
        );

        input["bucket"] = json!("photos");
        let scoped: Binding = serde_json::from_value(input.clone()).unwrap();
        assert_eq!(scoped.size().unwrap(), 1);
        assert!(scoped != legacy);
        let record = serde_json::to_vec(&Upload::new(scoped)).unwrap();
        let read: Upload = serde_json::from_slice(&record).unwrap();
        assert_eq!(read.view(Uuid::new_v4()).unwrap()["bucket"], "photos");

        for invalid in [
            Value::Null,
            json!(""),
            json!("*"),
            json!("a/b"),
            json!("ab"),
            json!("a".repeat(64)),
        ] {
            input["bucket"] = invalid;
            assert!(!serde_json::from_value::<Binding>(input.clone()).is_ok_and(|binding| binding.size().is_ok()));
        }
        let mut other = read.binding;
        for purpose in [
            Purpose::IamImport,
            Purpose::KmsRestore,
            Purpose::TlsCertificatePublish,
            Purpose::InspectionPublicKey,
        ] {
            other.purpose = purpose;
            other.target = purpose.target().into();
            assert!(other.size().is_err());
        }
    }

    #[test]
    fn bucket_metadata_upload_uses_a_distinct_permission_name_target_and_limit() {
        let id = Uuid::new_v4();
        let input = json!({
            "purpose":"BUCKET_METADATA_IMPORT","target":"bucketMetadataImports",
            "sizeBytes":MAX_BUCKET_METADATA_IMPORT_SIZE.to_string(),"sha256":"a".repeat(64)
        });
        let mut binding: Binding = serde_json::from_value(input).expect("metadata upload");
        assert_eq!(binding.size().expect("metadata size"), MAX_BUCKET_METADATA_IMPORT_SIZE);
        assert_eq!(binding.purpose.action(), Action::AdminAction(AdminAction::ImportBucketMetadataAction));
        assert_eq!(binding.purpose.name(id), format!("uploads/bucket-metadata-{id}"));
        binding.size_bytes = (MAX_BUCKET_METADATA_IMPORT_SIZE + 1).to_string();
        assert!(binding.size().is_err());
        binding.size_bytes = "1".into();
        binding.target = "iamImports".into();
        assert!(binding.size().is_err());
        binding.purpose = Purpose::IamImport;
        assert_eq!(binding.purpose.name(id), format!("uploads/{id}"));
        assert_eq!(binding.purpose.action(), Action::AdminAction(AdminAction::ImportIAMAction));
        binding.size_bytes = (MAX_IAM_IMPORT_SIZE + 1).to_string();
        assert!(binding.size().is_err());
        binding.size_bytes = "1".into();
        binding.target = "bucketMetadataImports".into();
        assert!(binding.size().is_err());
    }

    #[test]
    fn inspection_archive_key_upload_is_purpose_scoped_and_bounded() {
        let id = Uuid::new_v4();
        let purpose = Purpose::InspectionPublicKey;
        assert_eq!(purpose.action(), Action::AdminAction(AdminAction::InspectDataAction));
        assert_eq!(metadata::parse_inspection_name(&purpose.name(id)).unwrap(), id);
        for other in [
            Purpose::IamImport,
            Purpose::BucketMetadataImport,
            Purpose::KmsRestore,
            Purpose::TlsCertificatePublish,
        ] {
            assert!(metadata::parse_inspection_name(&other.name(id)).is_err());
        }
        let mut binding = Binding {
            bucket: None,
            purpose,
            target: "inspectionArchives".into(),
            size_bytes: "16384".into(),
            sha256: "a".repeat(64),
        };
        assert_eq!(binding.size().unwrap(), 16 * 1024);
        binding.size_bytes = "16385".into();
        assert!(binding.size().is_err());
    }

    #[test]
    fn tls_certificate_upload_requires_its_own_purpose_privilege_and_limit() {
        let id = Uuid::new_v4();
        let purpose = Purpose::TlsCertificatePublish;
        assert_eq!(purpose.action(), Action::AdminAction(AdminAction::TLSCertificatePublishAdminAction));
        assert_eq!(metadata::parse_tls_name(&purpose.name(id)).unwrap(), id);
        for other in [Purpose::IamImport, Purpose::BucketMetadataImport, Purpose::KmsRestore] {
            assert!(metadata::parse_tls_name(&other.name(id)).is_err());
        }
        let mut binding = Binding {
            bucket: None,
            purpose,
            target: "tlsCertificate".into(),
            size_bytes: "131072".into(),
            sha256: "0".repeat(64),
        };
        assert_eq!(binding.size().unwrap(), 128 * 1024);
        assert_eq!(serde_json::to_value(&binding).unwrap()["purpose"], "TLS_CERTIFICATE_PUBLISH");
        let mut expired = Upload::new(binding.clone());
        expired.change_state(State::Ready);
        expired.expires = OffsetDateTime::now_utc();
        assert!(!expired.active());
        binding.size_bytes = "131073".into();
        assert!(binding.size().is_err());
        binding.size_bytes = "1".into();
        binding.target = "kmsRestores".into();
        assert!(binding.size().is_err());
    }

    #[test]
    fn kms_restore_upload_requires_its_own_name_scope_and_size() {
        let id = Uuid::new_v4();
        let name = Purpose::KmsRestore.name(id);
        assert_eq!(metadata::parse_kms_name(&name).ok(), Some(id));
        assert!(metadata::parse_name(&name).is_err());
        for purpose in [Purpose::IamImport, Purpose::BucketMetadataImport] {
            assert!(metadata::parse_kms_name(&purpose.name(id)).is_err());
        }
        assert_eq!(Purpose::KmsRestore.action(), Action::KmsAction(KmsAction::RestoreAction));
        let mut binding = Binding {
            bucket: None,
            purpose: Purpose::KmsRestore,
            target: "kmsRestores".into(),
            size_bytes: Purpose::KmsRestore.limit().to_string(),
            sha256: "a".repeat(64),
        };
        assert_eq!(binding.size().ok(), Some(64 * 1024 * 1024));
        binding.size_bytes = (Purpose::KmsRestore.limit() + 1).to_string();
        assert!(binding.size().is_err());
        binding.size_bytes = "1".into();
        binding.target = "bucketMetadataImports".into();
        assert!(binding.size().is_err());
    }

    #[tokio::test]
    async fn upload_conflicts_keep_their_error_reasons() {
        use super::super::admin_v5::{handler_error, response};

        for (error, reason) in [
            (conflict(), "UPLOAD_STATE_CHANGED"),
            (request_id_reused(), "REQUEST_ID_REUSED"),
        ] {
            let (status, _, mut body) = response(handler_error(error)).into_parts();
            let bytes = body.store_all_limited(4096).await.unwrap();
            let wire: Value = serde_json::from_slice(&bytes).unwrap();
            assert_eq!(status, StatusCode::CONFLICT);
            assert_eq!(wire["error"]["status"], "ABORTED");
            assert_eq!(wire["error"]["details"][0]["reason"], reason);
        }
    }

    #[tokio::test]
    async fn upload_record_and_payload_advance_together_across_reopen() {
        use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
            isolated_store_over_temp_disks, open_store_over_temp_disks,
        };

        let (dirs, store) = isolated_store_over_temp_disks().await;
        let mut caller = Caller {
            bucket: None,
            store,
            purpose: Purpose::IamImport,
            prefix: "admin-v5/media/uploads/storage-fixture".to_owned(),
        };
        let id = Uuid::new_v4();
        let plaintext = b"example IAM ZIP fixture";
        let sealed = rustfs_crypto::encrypt_stream_io(b"upload-storage-fixture", plaintext).unwrap();
        let mut upload = Upload::new(Binding {
            bucket: None,
            purpose: Purpose::IamImport,
            target: "iamImports".to_owned(),
            size_bytes: plaintext.len().to_string(),
            sha256: faster_hex::hex_string(&Sha256::digest(plaintext)),
        });
        caller.save_upload(id, &upload, None, None).await.unwrap();
        let pending = caller.active_upload(id).await.unwrap();
        upload.change_state(State::Ready);
        caller
            .save_upload(id, &upload, Some(pending.storage_etag.clone()), Some(sealed.clone()))
            .await
            .unwrap();
        let denied = caller
            .save_upload(id, &pending.upload, Some(pending.storage_etag), None)
            .await;
        assert!(denied.is_err());

        let prefix = caller.prefix.clone();
        drop(caller);
        let store = open_store_over_temp_disks(&dirs).await;
        caller = Caller {
            bucket: None,
            store,
            prefix,
            purpose: Purpose::IamImport,
        };
        caller.purpose = Purpose::BucketMetadataImport;
        assert!(caller.active_upload(id).await.is_err(), "an IAM upload cannot be read as bucket metadata");
        caller.purpose = Purpose::IamImport;
        let ready = caller.active_upload(id).await.unwrap();
        assert!(ready.upload.state == State::Ready);
        assert_eq!(ready.upload.etag(), upload.etag());
        let path = caller.record(id);
        assert_eq!(com::read_config(caller.store.clone(), &path).await.unwrap(), sealed);

        upload.change_state(State::Deleted);
        caller.save_upload(id, &upload, Some(ready.storage_etag), None).await.unwrap();
        assert!(caller.active_upload(id).await.is_err());
        assert!(caller.load_upload(id).await.unwrap().unwrap().upload.state == State::Deleted);
        assert_eq!(com::read_config(caller.store, &path).await.unwrap(), upload.revision.as_bytes());
    }

    #[tokio::test]
    async fn expired_and_deleted_upload_payloads_are_reclaimed_without_breaking_idempotency() {
        use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
            isolated_store_over_temp_disks, open_store_over_temp_disks,
        };

        let (dirs, store) = isolated_store_over_temp_disks().await;
        let owner = [9u8; 32];
        let prefix = Caller::prefix(&owner);
        let caller = Caller {
            bucket: None,
            store: store.clone(),
            purpose: Purpose::IamImport,
            prefix: prefix.clone(),
        };
        let now = OffsetDateTime::now_utc();
        let plaintext = vec![0x42u8; 4096];
        let sealed = rustfs_crypto::encrypt_stream_io(b"upload-cleanup-fixture", &plaintext).unwrap();
        let binding = Binding {
            bucket: None,
            purpose: Purpose::IamImport,
            target: "iamImports".to_owned(),
            size_bytes: plaintext.len().to_string(),
            sha256: faster_hex::hex_string(&Sha256::digest(&plaintext)),
        };

        let expired_id = Uuid::new_v4();
        let mut expired = Upload::new(binding.clone());
        expired.expires = now - Duration::minutes(1);
        expired.change_state(State::Ready);
        caller
            .save_upload(expired_id, &expired, None, Some(sealed.clone()))
            .await
            .unwrap();

        let active_id = Uuid::new_v4();
        let mut active = Upload::new(binding.clone());
        active.expires = now + UPLOAD_LIFETIME;
        active.change_state(State::Ready);
        caller
            .save_upload(active_id, &active, None, Some(sealed.clone()))
            .await
            .unwrap();

        let deleted_id = Uuid::new_v4();
        let mut deleted = Upload::new(binding.clone());
        deleted.expires = now + UPLOAD_LIFETIME;
        let deleted_etag = deleted.etag();
        deleted.deleted_from = Some(deleted_etag.clone());
        deleted.change_state(State::Deleted);
        caller.save_upload(deleted_id, &deleted, None, None).await.unwrap();

        let claim_id = Uuid::new_v4();
        let claim_path = format!("{prefix}/delete/{claim_id}.json");
        let claim = DeleteClaim {
            upload: deleted_id,
            etag: deleted_etag.clone(),
        };
        caller.put_claim(&claim_path, &claim).await.unwrap();

        drop((caller, store));
        let store = open_store_over_temp_disks(&dirs).await;
        let (a, b) = tokio::join!(
            crate::admin::handlers::artifact_v5::diagnostic_report_v5::sweep_uploads(store.clone(), None, now),
            crate::admin::handlers::artifact_v5::diagnostic_report_v5::sweep_uploads(store.clone(), None, now),
        );
        assert!(a.unwrap().is_none() && b.unwrap().is_none());

        let caller = Caller {
            bucket: None,
            store: store.clone(),
            purpose: Purpose::IamImport,
            prefix,
        };
        assert_eq!(com::read_config(store.clone(), &caller.record(expired_id)).await.unwrap(), vec![0]);
        assert_eq!(com::read_config(store.clone(), &caller.record(deleted_id)).await.unwrap(), vec![0]);
        assert_eq!(com::read_config(store.clone(), &caller.record(active_id)).await.unwrap(), sealed);
        assert!(caller.read::<DeleteClaim>(&claim_path).await.unwrap() == Some(claim));

        assert!(caller.active_upload(expired_id).await.is_err());
        assert!(caller.active_upload(deleted_id).await.is_err());
        assert!(caller.active_upload(active_id).await.is_ok());

        let retired_expired = caller.load_upload(expired_id).await.unwrap().expect("expired claim");
        assert!(retired_expired.upload.retired);
        assert!(retired_expired.upload.binding == binding);

        let retired_deleted = caller.load_upload(deleted_id).await.unwrap().expect("deleted claim");
        assert!(retired_deleted.upload.retired);
        assert_eq!(retired_deleted.upload.deleted_from.as_deref(), Some(deleted_etag.as_str()));
    }

    proptest! {
        #[test]
        fn scoped_upload_never_treats_invalid_buckets_as_global(bucket in ".{0,80}") {
            let value = json!({
                "purpose":"BUCKET_METADATA_IMPORT","target":"bucketMetadataImports",
                "sizeBytes":"1","sha256":"a".repeat(64),"bucket":bucket
            });
            let binding: Binding = serde_json::from_value(value).unwrap();
            prop_assert_eq!(binding.bucket.as_deref(), Some(bucket.as_str()));
            prop_assert_eq!(binding.size().is_ok(), super::super::bucket_meta_v5::valid_bucket(&bucket));
        }

        #[test]
        fn upload_binding_rejects_unknown_fields_and_noncanonical_sizes(
            length in 1..=MAX_IAM_IMPORT_SIZE,
            extra in "extra[A-Za-z0-9]{0,20}",
        ) {
            let mut value = json!({
                "purpose": "IAM_IMPORT", "target": "iamImports", "sizeBytes": length.to_string(),
                "sha256": "0".repeat(64),
            });
            let binding: Binding = serde_json::from_value(value.clone()).unwrap();
            prop_assert_eq!(binding.size().unwrap(), length);
            value[&extra] = Value::Bool(true);
            prop_assert!(serde_json::from_value::<Binding>(value.clone()).is_err());
            value.as_object_mut().unwrap().remove(&extra);
            value["sizeBytes"] = Value::String(format!("0{length}"));
            prop_assert!(serde_json::from_value::<Binding>(value).unwrap().size().is_err());
        }

        #[test]
        fn upload_binding_accepts_only_the_exact_bytes(body in prop::collection::vec(any::<u8>(), 1..256)) {
            let binding = Binding {
                bucket: None,
                purpose: Purpose::IamImport,
                target: "iamImports".into(),
                size_bytes: body.len().to_string(),
                sha256: faster_hex::hex_string(&Sha256::digest(&body)),
            };
            let size = binding.size().unwrap();
            prop_assert!(binding.matches(&body, size));
            let mut corrupted = body;
            corrupted[0] ^= 1;
            prop_assert!(!binding.matches(&corrupted, size));
            prop_assert!(!binding.matches(&corrupted[..size - 1], size));
        }

        #[test]
        fn upload_request_id_rejects_extra_path_bytes(suffix in "[a-zA-Z0-9:/%.]{1,8}") {
            let id = Uuid::new_v4();
            prop_assert_eq!(canonical_id(&id.to_string()), Some(id));
            prop_assert_eq!(canonical_id(&format!("{id}{suffix}")), None);
        }
    }
}
