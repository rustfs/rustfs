// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Short-lived, caller-owned IAM archives.

use super::admin_v5::read_json_body_with_validated_query;
use super::bucket_settings_v5::authenticate_settings_request;
use super::operation_claims_v5::caller_digest;
use super::pagination_v5::parse_query;
use super::upload_v5::{canonical_id, request_id};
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
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::metadata_compat::{get_str_ref, insert_str};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::{Duration, OffsetDateTime, format_description::well_known::Rfc3339};
use uuid::Uuid;
use zeroize::Zeroizing;

const LIFETIME: Duration = Duration::minutes(15);
const MAX_RECORD: usize = 2048;
const MAX_SEALED: usize = MAX_IAM_IMPORT_SIZE + 16 * 1024;
const ARTIFACT_METADATA: &str = "admin-v5-iam-export";
const ZIP_MEDIA_TYPE: &str = "application/zip";
const OPERATION_PREFIX: &str = "create-iam-export-";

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
    files: Vec<String>,
    size: usize,
    sha256: String,
    #[serde(with = "time::serde::rfc3339")]
    created: OffsetDateTime,
}

impl Artifact {
    fn from_metadata(metadata: &str) -> S3Result<Self> {
        if metadata.len() > MAX_RECORD {
            return Err(unavailable());
        }
        let record: Self = serde_json::from_str(metadata).map_err(|_| unavailable())?;
        if record.size == 0 || record.size > MAX_IAM_IMPORT_SIZE {
            return Err(unavailable());
        }
        Ok(record)
    }

    fn require_active(&self) -> S3Result<()> {
        if self.expiration()? <= OffsetDateTime::now_utc() {
            return Err(not_found());
        }
        Ok(())
    }

    fn expiration(&self) -> S3Result<OffsetDateTime> {
        self.created.checked_add(LIFETIME).ok_or_else(unavailable)
    }

    fn view(&self, id: Uuid) -> S3Result<Value> {
        Ok(json!({
            "name": format!("artifacts/{id}"),
            "mediaType": ZIP_MEDIA_TYPE,
            "sizeBytes": self.size.to_string(),
            "sha256": self.sha256,
            "expireTime": self.expiration()?.format(&Rfc3339).map_err(|_| unavailable())?,
        }))
    }

    fn operation(&self, id: Uuid) -> S3Result<AdminResponse> {
        self.require_active()?;
        owned_json_response(
            StatusCode::OK,
            &json!({
                "name": format!("operations/{OPERATION_PREFIX}{id}"),
                "done": true,
                "metadata": {
                    "target": "iamExports",
                    "state": "SUCCEEDED",
                    "createTime": self.created.format(&Rfc3339).map_err(|_| unavailable())?,
                    "cancelable": false,
                    "resultsAvailable": false,
                },
                "response": self.view(id)?,
            }),
        )
    }
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable, "IAM archive is temporarily unavailable")
}

fn not_found() -> S3Error {
    s3_error!(NoSuchKey, "IAM archive not found")
}

fn request_conflict() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("RequestIdReused".into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

fn artifact_id(req: &AdminRequest, params: &Params<'_, '_>) -> S3Result<Uuid> {
    if req.uri().query().is_some_and(|query| !query.is_empty()) {
        return Err(s3_error!(InvalidArgument, "artifact reads take no query parameters"));
    }
    params.get("artifact").and_then(canonical_id).ok_or_else(not_found)
}

struct Caller {
    store: Arc<ECStore>,
    owner: String,
}

impl Caller {
    async fn authorize(req: &AdminRequest, store: Arc<ECStore>) -> S3Result<Self> {
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            cred,
            info.is_owner && cred.session_token.is_empty() && !cred.is_service_account(),
            vec![Action::AdminAction(AdminAction::ExportIAMAction)],
            AdminResourceScope::bucket_object("", ""),
        )
        .await?;
        Ok(Self {
            store,
            owner: faster_hex::hex_string(&caller_digest(req)?),
        })
    }

    async fn authenticate(req: &mut AdminRequest) -> S3Result<Self> {
        let store = authenticate_settings_request(req).await?;
        Self::authorize(req, store).await
    }

    async fn reauthorize(&self, req: &mut AdminRequest) -> S3Result<()> {
        let current = Self::authenticate(req).await?;
        if self.owner != current.owner || !Arc::ptr_eq(&self.store, &current.store) {
            return Err(s3_error!(AccessDenied));
        }
        Ok(())
    }

    fn app(&self, req: &AdminRequest) -> S3Result<Arc<AppContext>> {
        app_context_from_envelope(req.envelope())
            .filter(|app| Arc::ptr_eq(&app.object_store(), &self.store))
            .ok_or_else(unavailable)
    }

    fn path(&self, id: Uuid) -> String {
        format!("admin-v5/media/artifacts/{}/{id}", self.owner)
    }

    async fn read(&self, id: Uuid) -> S3Result<Option<Artifact>> {
        match self
            .store
            .get_object_info(RUSTFS_META_BUCKET, &self.path(id), &StorageObjectOptions::default())
            .await
        {
            Ok(info) => get_str_ref(&info.user_defined, ARTIFACT_METADATA)
                .ok_or_else(unavailable)
                .and_then(Artifact::from_metadata)
                .map(Some),
            Err(error) if is_err_object_not_found(&error) => Ok(None),
            Err(_) => Err(unavailable()),
        }
    }

    async fn store(&self, id: Uuid, artifact: &Artifact, ciphertext: Vec<u8>) -> S3Result<()> {
        if ciphertext.len() > MAX_SEALED {
            return Err(unavailable());
        }
        let record = serde_json::to_string(artifact).map_err(|_| unavailable())?;
        if record.len() > MAX_RECORD {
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
        insert_str(&mut options.user_defined, ARTIFACT_METADATA, record);
        com::save_config_with_opts_quiet(self.store.clone(), &self.path(id), ciphertext, &options)
            .await
            .map_err(|error| match error {
                StorageError::PreconditionFailed => request_conflict(),
                _ => unavailable(),
            })
    }
}

fn reissue(artifact: &Artifact, id: Uuid, files: &[&str]) -> S3Result<AdminResponse> {
    if !artifact.files.iter().map(String::as_str).eq(files.iter().copied()) {
        return Err(request_conflict());
    }
    artifact.operation(id)
}

fn root_key(app: &AppContext) -> Option<Vec<u8>> {
    app.action_credentials_ref()
        .get_shared()
        .map(|credential| credential.secret_key.as_bytes().to_vec())
        .filter(|key| !key.is_empty())
}

pub(super) async fn read_export_operation(
    req: &mut AdminRequest,
    store: Arc<ECStore>,
    name: &str,
) -> S3Result<Option<AdminResponse>> {
    let Some(raw) = name.strip_prefix(OPERATION_PREFIX) else {
        return Ok(None);
    };
    let id = canonical_id(raw).ok_or_else(not_found)?;
    let caller = Caller::authorize(req, store).await?;
    let artifact = caller.read(id).await?.ok_or_else(not_found)?;
    caller.reauthorize(req).await?;
    artifact.operation(id).map(Some)
}

#[async_trait::async_trait]
impl Operation for CreateIamExport {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = Caller::authenticate(&mut req).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let body: CreateBody = read_json_body_with_validated_query(&mut req, 2048).await?;
        let files = export_files(body.include)?;
        if let Some(artifact) = caller.read(id).await? {
            caller.reauthorize(&mut req).await?;
            return reissue(&artifact, id, &files);
        }
        let app = caller.app(&req)?;
        let iam = app.iam();
        if !iam.is_ready() {
            return Err(unavailable());
        }
        let key = rustfs_iam::keyring::encrypt_key()
            .or_else(|| root_key(&app))
            .ok_or_else(unavailable)?;
        let key = Zeroizing::new(key);
        let zip = build_iam_export_archive(&iam.handle(), &files)
            .await
            .map_err(|_| unavailable())?;
        if zip.len() > MAX_IAM_IMPORT_SIZE {
            return Err(s3_error!(EntityTooLarge, "IAM export exceeds the archive size limit"));
        }
        let zip = Zeroizing::new(zip);
        let (size, sha256, ciphertext) = tokio::task::spawn_blocking(move || {
            let digest = faster_hex::hex_string(&Sha256::digest(zip.as_slice()));
            rustfs_crypto::encrypt_stream_io(&key, &zip).map(|ciphertext| (zip.len(), digest, ciphertext))
        })
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?;
        caller.reauthorize(&mut req).await?;
        let artifact = Artifact {
            files: files.iter().map(|name| (*name).to_owned()).collect(),
            size,
            sha256,
            created: OffsetDateTime::now_utc(),
        };
        match caller.store(id, &artifact, ciphertext).await {
            Ok(()) => artifact.operation(id),
            Err(error) if error.code().as_str() == "RequestIdReused" => {
                let stored = caller.read(id).await?.ok_or_else(unavailable)?;
                caller.reauthorize(&mut req).await?;
                reissue(&stored, id, &files)
            }
            Err(error) => Err(error),
        }
    }
}

#[async_trait::async_trait]
impl Operation for GetArtifact {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = Caller::authenticate(&mut req).await?;
        let id = artifact_id(&req, &params)?;
        let artifact = caller.read(id).await?.ok_or_else(not_found)?;
        caller.reauthorize(&mut req).await?;
        artifact.require_active()?;
        owned_json_response(StatusCode::OK, &artifact.view(id)?)
    }
}

#[async_trait::async_trait]
impl Operation for DownloadArtifact {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = Caller::authenticate(&mut req).await?;
        let id = artifact_id(&req, &params)?;
        caller.read(id).await?.ok_or_else(not_found)?.require_active()?;
        let (ciphertext, info) = com::read_config_limited_preserve_empty_with_metadata_opts(
            caller.store.clone(),
            &caller.path(id),
            &StorageObjectOptions::default(),
            MAX_SEALED,
        )
        .await
        .map_err(|error| match error {
            StorageError::ConfigNotFound => not_found(),
            _ => unavailable(),
        })?;
        let artifact = get_str_ref(&info.user_defined, ARTIFACT_METADATA)
            .ok_or_else(unavailable)
            .and_then(Artifact::from_metadata)?;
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
        caller.reauthorize(&mut req).await?;
        artifact.require_active()?;
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(ZIP_MEDIA_TYPE));
        headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
        headers.insert(
            header::CONTENT_DISPOSITION,
            HeaderValue::from_static("attachment; filename=iam-assets.zip"),
        );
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
        };
        let id = Uuid::new_v4();
        let encrypted = vec![65, 71, 91];
        let artifact = Artifact {
            files: vec!["users.json".to_owned()],
            size: 42,
            sha256: "0".repeat(64),
            created: OffsetDateTime::now_utc(),
        };
        caller.store(id, &artifact, encrypted.clone()).await.unwrap();
        assert!(caller.store(id, &artifact, vec![97, 113]).await.is_err());
        drop(caller);

        let store = open_store_over_temp_disks(&dirs).await;
        let owner = Caller {
            store: store.clone(),
            owner: "test-owner".to_owned(),
        };
        let other = Caller {
            store,
            owner: "test-other".to_owned(),
        };
        assert!(other.read(id).await.unwrap().is_none());
        let stored = owner.read(id).await.unwrap().unwrap();
        assert!(reissue(&stored, id, &["users.json"]).is_ok());
        assert_eq!(
            reissue(&stored, id, &["policies.json"]).unwrap_err().status_code(),
            Some(StatusCode::CONFLICT)
        );
        assert_eq!(com::read_config(owner.store.clone(), &owner.path(id)).await.unwrap(), encrypted);
    }

    #[test]
    fn expired_artifact_hides_its_operation() {
        let artifact = Artifact {
            files: vec!["users.json".to_owned()],
            size: 42,
            sha256: "0".repeat(64),
            created: OffsetDateTime::now_utc() - LIFETIME,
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
