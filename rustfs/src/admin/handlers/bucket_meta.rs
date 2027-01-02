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

use crate::admin::handlers::site_replication::site_replication_bucket_meta_hook;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::storage_api::bucket::utils::{deserialize, serialize};
use crate::admin::storage_api::bucket::{
    metadata::{
        BUCKET_LIFECYCLE_CONFIG, BUCKET_NOTIFICATION_CONFIG, BUCKET_POLICY_CONFIG, BUCKET_QUOTA_CONFIG_FILE,
        BUCKET_REPLICATION_CONFIG, BUCKET_SSECONFIG, BUCKET_TAGGING_CONFIG, BUCKET_TARGETS_FILE, BUCKET_VERSIONING_CONFIG,
        BucketMetadata, OBJECT_LOCK_CONFIG,
    },
    metadata_sys,
    quota::BucketQuota,
    target::BucketTargets,
};
use crate::admin::storage_api::contract::bucket::{BucketOperations, BucketOptions, MakeBucketOptions};
use crate::admin::storage_api::error::StorageError;
use crate::app::bucket_usecase::{
    set_lifecycle_item, validate_object_lock_configuration_input, validate_versioning_configuration_shape,
    versioning_configuration_excludes_keys,
};
use crate::error::ApiError;
use crate::storage::storage_api::lock_bucket_targets_metadata;
use crate::{
    admin::{
        auth::{
            AdminResourceScope, authenticate_envelope_credentials_with_context,
            authorize_authenticated_admin_envelope_with_context_and_scope,
        },
        router::{AdminOperation, S3Router},
    },
    server::ADMIN_PREFIX,
};
use futures::future::BoxFuture;
use http::header::{CONTENT_DISPOSITION, CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderMap, StatusCode};
use hyper::Method;
use matchit::Params;
use rustfs_config::{
    MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE, MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE, MAX_BUCKET_METADATA_IMPORT_SIZE,
};
use rustfs_gateway_types::cors_tagging::PersistedTagging as Tagging;
use rustfs_gateway_types::persistence::{
    PersistedBucketEncryptionConfiguration as ServerSideEncryptionConfiguration, PersistedNotificationConfiguration,
    PersistedObjectLockConfiguration as ObjectLockConfiguration, PersistedVersioningConfiguration as VersioningConfiguration,
};
use rustfs_gateway_types::persistence::{PersistedLifecycleConfiguration, PersistedReplicationConfiguration};
use rustfs_madmin::{SITE_REPL_API_VERSION, SRBucketMeta};
use rustfs_policy::policy::{
    BucketPolicy, Validator as _,
    action::{Action, AdminAction},
};
use rustfs_s3_types::{Body, S3Result, s3_error};
use rustfs_utils::path::{SLASH_SEPARATOR, path_join_buf};
use serde_urlencoded::from_bytes;
use std::{
    collections::{BTreeSet, HashMap},
    io::{Cursor, Read as _, Write as _},
};
use time::OffsetDateTime;
use tracing::warn;
use zip::{ZipArchive, ZipWriter, write::SimpleFileOptions};

const DIAGNOSTIC_EXPORT_PREFIX: &str = "_diagnostic";
const DIAGNOSTIC_EXPORT_MANIFEST: &str = "_diagnostic-manifest.json";

/// Earlier partial exports omitted configurations and carried this marker.
/// Reject those archives before import can create an incomplete replacement.
const EXPORT_UNREADABLE_MANIFEST: &str = "rustfs-unreadable-configs.json";

/// The bucket configuration filenames exported by `ExportBucketMetadata` and
/// accepted by `ImportBucketMetadata`.
const BUCKET_METADATA_CONFIG_FILES: &[&str] = &[
    BUCKET_POLICY_CONFIG,
    BUCKET_NOTIFICATION_CONFIG,
    BUCKET_LIFECYCLE_CONFIG,
    BUCKET_SSECONFIG,
    BUCKET_TAGGING_CONFIG,
    BUCKET_QUOTA_CONFIG_FILE,
    OBJECT_LOCK_CONFIG,
    BUCKET_VERSIONING_CONFIG,
    BUCKET_REPLICATION_CONFIG,
    BUCKET_TARGETS_FILE,
];

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_BUCKET_META: &str = "bucket_meta";
const EVENT_ADMIN_BUCKET_META_STATE: &str = "admin_bucket_meta_state";

fn export_internal_error(message: impl Into<String>) -> rustfs_s3_types::S3Error {
    let message = message.into();
    s3_error!(InternalError, "{message}")
}

/// Why one of a bucket's configurations could not be exported.
///
/// Ordinary backups fail on either variant. Explicit diagnostics may report
/// unreadable configurations, but output failures still abort the archive.
#[derive(Debug)]
enum ExportConfigError {
    /// The configuration is stored but this build cannot read it: a
    /// MinIO-origin or otherwise undecodable blob, or a revision that moved
    /// underneath the export. Only an explicit diagnostic export may omit it.
    Unreadable(String),
    /// This build failed to produce its own output for a configuration it had
    /// already decoded. Nothing about the stored bytes is in doubt, so the
    /// export fails closed rather than reporting healthy metadata as
    /// unreadable.
    Internal(rustfs_s3_types::S3Error),
}

impl ExportConfigError {
    fn unreadable(message: impl Into<String>) -> Self {
        Self::Unreadable(message.into())
    }

    fn internal(message: impl Into<String>) -> Self {
        Self::Internal(export_internal_error(message))
    }
}

fn checked_raw_xml<T, E, F>(validated: &T, raw: Vec<u8>, parse: F) -> Result<Vec<u8>, ExportConfigError>
where
    T: PartialEq,
    E: std::fmt::Display,
    F: FnOnce(&[u8]) -> Result<T, E>,
{
    let selected = parse(&raw).map_err(|e| {
        ExportConfigError::unreadable(format!("persisted bucket metadata changed to invalid XML during export: {e}"))
    })?;
    if selected != *validated {
        return Err(ExportConfigError::unreadable("bucket metadata changed during export"));
    }
    Ok(raw)
}

fn checked_versioning_xml(validated: &VersioningConfiguration, raw: Vec<u8>) -> Result<Vec<u8>, ExportConfigError> {
    if raw.is_empty() {
        if *validated != VersioningConfiguration::default() {
            return Err(ExportConfigError::unreadable("bucket metadata changed during export"));
        }
        return serialize(validated).map_err(|e| ExportConfigError::internal(format!("serialize config failed: {e}")));
    }
    checked_raw_xml(validated, raw, deserialize::<VersioningConfiguration>)
}

/// Bytes to export for one of a bucket's configurations.
///
/// `Ok(None)` means the bucket has not configured it. An `Err` never becomes an
/// exported configuration — a fabricated default here would reach an importer
/// as a real one — and its variant tells the caller whether the failure belongs
/// to the stored bytes or to this build's own output; see [`ExportConfigError`].
fn exported_bucket_config<'a>(bucket: &'a str, conf: &'a str) -> BoxFuture<'a, Result<Option<Vec<u8>>, ExportConfigError>> {
    Box::pin(async move {
        match conf {
            BUCKET_POLICY_CONFIG => {
                let config: BucketPolicy = match metadata_sys::get_bucket_policy(bucket).await {
                    Ok((res, _)) => res,
                    Err(e) => {
                        if e == StorageError::ConfigNotFound {
                            return Ok(None);
                        }
                        return Err(ExportConfigError::unreadable(format!("failed to load bucket metadata: {e}")));
                    }
                };
                let config_json = serde_json::to_vec(&config)
                    .map_err(|e| ExportConfigError::internal(format!("failed to serialize config: {e}")))?;
                Ok(Some(config_json))
            }
            BUCKET_NOTIFICATION_CONFIG => {
                let metadata = metadata_sys::get(bucket)
                    .await
                    .map_err(|e| ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")))?;
                if metadata.notification_config_xml.is_empty() {
                    return Ok(None);
                }
                let config = metadata
                    .notification_config
                    .as_ref()
                    .ok_or_else(|| ExportConfigError::unreadable("persisted bucket notification configuration is invalid"))?;
                let config_xml = checked_raw_xml(
                    config,
                    metadata.notification_config_xml.clone(),
                    deserialize::<PersistedNotificationConfiguration>,
                )?;
                Ok(Some(config_xml))
            }
            BUCKET_LIFECYCLE_CONFIG => {
                let metadata = metadata_sys::get(bucket)
                    .await
                    .map_err(|e| ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")))?;
                if metadata.lifecycle_config_xml.is_empty() {
                    return Ok(None);
                }
                let config = metadata
                    .lifecycle_config
                    .as_ref()
                    .ok_or_else(|| ExportConfigError::unreadable("persisted bucket lifecycle configuration is invalid"))?;
                let config_xml = checked_raw_xml(
                    config,
                    metadata.lifecycle_config_xml.clone(),
                    deserialize::<PersistedLifecycleConfiguration>,
                )?;
                Ok(Some(config_xml))
            }
            BUCKET_TAGGING_CONFIG => {
                let metadata = metadata_sys::get(bucket)
                    .await
                    .map_err(|e| ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")))?;
                if metadata.tagging_config_xml.is_empty() {
                    return Ok(None);
                }
                let config = metadata
                    .tagging_config
                    .as_ref()
                    .ok_or_else(|| ExportConfigError::unreadable("persisted bucket tagging configuration is invalid"))?;
                let config_xml = checked_raw_xml(config, metadata.tagging_config_xml.clone(), deserialize::<Tagging>)?;
                Ok(Some(config_xml))
            }
            BUCKET_QUOTA_CONFIG_FILE => {
                let config: BucketQuota = match metadata_sys::get_quota_config(bucket).await {
                    Ok((res, _)) => res,
                    Err(e) => {
                        if e == StorageError::ConfigNotFound {
                            return Ok(None);
                        }
                        return Err(ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")));
                    }
                };
                let config_json = serde_json::to_vec(&config)
                    .map_err(|e| ExportConfigError::internal(format!("serialize config failed: {e}")))?;

                Ok(Some(config_json))
            }
            OBJECT_LOCK_CONFIG => {
                let config = match metadata_sys::get_object_lock_config(bucket).await {
                    Ok((res, _)) => res,
                    Err(e) => {
                        if e == StorageError::ConfigNotFound {
                            return Ok(None);
                        }
                        return Err(ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")));
                    }
                };
                let raw_config = metadata_sys::get(bucket)
                    .await
                    .map_err(|e| ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")))?
                    .object_lock_config_xml
                    .clone();
                let config_xml = checked_raw_xml(&config, raw_config, deserialize::<ObjectLockConfiguration>)?;

                Ok(Some(config_xml))
            }
            BUCKET_SSECONFIG => {
                let config = match metadata_sys::get_sse_config(bucket).await {
                    Ok((res, _)) => res,
                    Err(e) => {
                        if e == StorageError::ConfigNotFound {
                            return Ok(None);
                        }
                        return Err(ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")));
                    }
                };
                let raw_config = metadata_sys::get(bucket)
                    .await
                    .map_err(|e| ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")))?
                    .encryption_config_xml
                    .clone();
                let config_xml = checked_raw_xml(&config, raw_config, deserialize::<ServerSideEncryptionConfiguration>)?;

                Ok(Some(config_xml))
            }
            BUCKET_VERSIONING_CONFIG => {
                let config = match metadata_sys::get_versioning_config(bucket).await {
                    Ok((res, _)) => res,
                    Err(e) => {
                        if e == StorageError::ConfigNotFound {
                            return Ok(None);
                        }
                        return Err(ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")));
                    }
                };
                let raw_config = metadata_sys::get(bucket)
                    .await
                    .map_err(|e| ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")))?
                    .versioning_config_xml
                    .clone();
                let config_xml = checked_versioning_xml(&config, raw_config)?;

                Ok(Some(config_xml))
            }
            BUCKET_REPLICATION_CONFIG => {
                let config = match metadata_sys::get_replication_config(bucket).await {
                    Ok((res, _)) => res,
                    Err(e) => {
                        if e == StorageError::ConfigNotFound {
                            return Ok(None);
                        }
                        return Err(ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")));
                    }
                };
                let raw_config = metadata_sys::get(bucket)
                    .await
                    .map_err(|e| ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")))?
                    .replication_config_xml
                    .clone();
                let config_xml = checked_raw_xml(&config, raw_config, deserialize::<PersistedReplicationConfiguration>)?;

                Ok(Some(config_xml))
            }
            BUCKET_TARGETS_FILE => {
                let config: BucketTargets = match metadata_sys::get_bucket_targets_config(bucket).await {
                    Ok(res) => res,
                    Err(e) => {
                        if e == StorageError::ConfigNotFound {
                            return Ok(None);
                        }
                        return Err(ExportConfigError::unreadable(format!("get bucket metadata failed: {e}")));
                    }
                };

                let config_json = serde_json::to_vec(&config.redacted_credentials())
                    .map_err(|e| ExportConfigError::internal(format!("serialize config failed: {e}")))?;

                Ok(Some(config_json))
            }
            _ => Ok(None),
        }
    })
}

#[derive(Debug, Default, serde::Deserialize)]
pub struct ExportBucketMetadataQuery {
    #[serde(default)]
    pub bucket: String,
    #[serde(default)]
    pub diagnostic: bool,
}

pub struct ExportBucketMetadata {}

pub fn register_bucket_meta_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    for (method, path, operation) in [
        (Method::GET, "/export-bucket-metadata", AdminOperation(&ExportBucketMetadata {})),
        (Method::GET, "/v3/export-bucket-metadata", AdminOperation(&ExportBucketMetadata {})),
        (Method::PUT, "/import-bucket-metadata", AdminOperation(&ImportBucketMetadata {})),
        (Method::PUT, "/v3/import-bucket-metadata", AdminOperation(&ImportBucketMetadata {})),
    ] {
        r.insert(method, &format!("{ADMIN_PREFIX}{path}"), operation)?;
    }
    Ok(())
}

#[async_trait::async_trait]
impl Operation for ExportBucketMetadata {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query = {
            if let Some(query) = req.uri().query() {
                let input: ExportBucketMetadataQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                ExportBucketMetadataQuery::default()
            }
        };

        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };
        let (cred, owner) = authenticate_envelope_credentials_with_context(input_cred, req.envelope()).await?;
        let actions = vec![Action::AdminAction(AdminAction::ExportBucketMetadataAction)];
        authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            &cred,
            owner,
            actions.clone(),
            AdminResourceScope::bucket(&query.bucket),
        )
        .await?;

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(s3_error!(InternalError, "object store is not initialized"));
        };

        let buckets = if query.bucket.is_empty() {
            store
                .list_bucket(&BucketOptions::default())
                .await
                .map_err(|e| s3_error!(InternalError, "failed to list buckets: {e}"))?
        } else {
            if BucketMetadata::is_canonical_vector_storage_bucket_id(&query.bucket) {
                return Err(s3_error!(
                    InvalidRequest,
                    "vector storage buckets are not managed via S3 bucket metadata export"
                ));
            }
            let bucket = store
                .get_bucket_info(&query.bucket, &BucketOptions::default())
                .await
                .map_err(|e| s3_error!(InternalError, "failed to load bucket: {e}"))?;
            vec![bucket]
        };

        let mut zip_writer = ZipWriter::new(Cursor::new(Vec::new()));
        let mut errors = Vec::new();

        for bucket in buckets {
            if BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
                continue;
            }
            if query.bucket.is_empty() {
                authorize_authenticated_admin_envelope_with_context_and_scope(
                    req.envelope(),
                    &cred,
                    owner,
                    actions.clone(),
                    AdminResourceScope::bucket(&bucket.name),
                )
                .await?;
            }
            for &conf in BUCKET_METADATA_CONFIG_FILES {
                let conf_path = path_join_buf(&[bucket.name.as_str(), conf]);
                let config = match exported_bucket_config(&bucket.name, conf).await {
                    Ok(Some(config)) => config,
                    Ok(None) => continue,
                    Err(ExportConfigError::Unreadable(error)) => {
                        if !query.diagnostic {
                            return Err(export_internal_error(format!("failed to export {conf_path}: {error}")));
                        }
                        // Diagnostics identify omitted configurations without
                        // exposing payloads or parser details.
                        errors.push(serde_json::json!({
                            "bucket": bucket.name,
                            "config": conf,
                            "code": "configuration_unavailable",
                        }));
                        continue;
                    }
                    Err(ExportConfigError::Internal(error)) => return Err(error),
                };
                let conf_path = if query.diagnostic {
                    path_join_buf(&[DIAGNOSTIC_EXPORT_PREFIX, &conf_path])
                } else {
                    conf_path
                };
                zip_writer
                    .start_file(conf_path, SimpleFileOptions::default())
                    .map_err(|e| s3_error!(InternalError, "failed to start archive entry: {e}"))?;
                zip_writer
                    .write_all(&config)
                    .map_err(|e| s3_error!(InternalError, "failed to write archive entry: {e}"))?;
            }
        }

        if query.diagnostic {
            let manifest = serde_json::to_vec(&serde_json::json!({
                "version": 1,
                "mode": "diagnostic",
                "complete": errors.is_empty(),
                "errors": errors,
            }))
            .map_err(|e| s3_error!(InternalError, "failed to serialize diagnostic manifest: {e}"))?;
            zip_writer
                .start_file(DIAGNOSTIC_EXPORT_MANIFEST, SimpleFileOptions::default())
                .map_err(|e| s3_error!(InternalError, "failed to start diagnostic manifest: {e}"))?;
            zip_writer
                .write_all(&manifest)
                .map_err(|e| s3_error!(InternalError, "failed to write diagnostic manifest: {e}"))?;
        }

        let zip_bytes = zip_writer
            .finish()
            .map_err(|e| s3_error!(InternalError, "failed to finalize export archive: {e}"))?;
        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/zip".parse().expect("valid header value"));
        header.insert(
            CONTENT_DISPOSITION,
            if query.diagnostic {
                "attachment; filename=bucket-meta-diagnostic.zip"
            } else {
                "attachment; filename=bucket-meta.zip"
            }
            .parse()
            .expect("valid header value"),
        );
        if query.diagnostic {
            header.insert("x-rustfs-bucket-metadata-export", "diagnostic".parse().expect("valid header value"));
        }
        header.insert(CONTENT_LENGTH, zip_bytes.get_ref().len().to_string().parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(zip_bytes.into_inner()), header))
    }
}

fn validate_import_bucket_metadata_query(uri: &hyper::Uri) -> S3Result<()> {
    let Some(query) = uri.query() else {
        return Ok(());
    };
    let mut params = url::form_urlencoded::parse(query.as_bytes());
    match params.next() {
        None => Ok(()),
        Some((key, value)) if key == "bucket" && value.is_empty() && params.next().is_none() => Ok(()),
        Some(_) => Err(s3_error!(
            InvalidArgument,
            "import-bucket-metadata does not accept query parameters other than a single empty bucket"
        )),
    }
}

pub struct ImportBucketMetadata {}

#[async_trait::async_trait]
impl Operation for ImportBucketMetadata {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let Some(input_cred) = req.credentials() else {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        };
        let (cred, owner) = authenticate_envelope_credentials_with_context(input_cred, req.envelope()).await?;

        validate_import_bucket_metadata_query(req.uri())?;

        let mut input = req.take_body();
        let body = match input.store_all_limited(MAX_BUCKET_METADATA_IMPORT_SIZE).await {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    event = EVENT_ADMIN_BUCKET_META_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_BUCKET_META,
                    action = "import_bucket_metadata",
                    result = "body_read_failed",
                    error = ?e,
                    "admin bucket meta state"
                );
                return Err(s3_error!(InvalidRequest, "bucket metadata import body too large or failed to read"));
            }
        };

        let file_contents = tokio::task::spawn_blocking(move || {
            read_bucket_metadata_import_archive(
                &body,
                MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE,
                MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE,
            )
        })
        .await
        .map_err(|e| s3_error!(InternalError, "bucket metadata import decompression task failed: {e}"))??;

        let targets: BTreeSet<&str> = file_contents
            .iter()
            .filter_map(|(file_path, _)| file_path.split(SLASH_SEPARATOR).next())
            .filter(|bucket| !bucket.is_empty())
            .collect();
        let actions = vec![Action::AdminAction(AdminAction::ImportBucketMetadataAction)];
        for bucket in targets.iter().copied().chain(targets.is_empty().then_some("")) {
            authorize_authenticated_admin_envelope_with_context_and_scope(
                req.envelope(),
                &cred,
                owner,
                actions.clone(),
                AdminResourceScope::bucket(bucket),
            )
            .await?;
        }

        let durable_quota_import = imported_quota_requires_fleet_proof(&file_contents)?;
        let quota_fleet_proof = if durable_quota_import {
            Some(
                crate::admin::storage_api::acquire_or_probe_cross_pool_fence_fleet_proof()
                    .await
                    .ok_or_else(|| {
                        s3_error!(ServiceUnavailable, "durable quota capability is not confirmed across the cluster")
                    })?,
            )
        } else {
            None
        };

        // Validate each bucket's complete protection settings before creating or writing any bucket.
        let mut protections = HashMap::<String, ImportedProtection>::new();
        for (file_path, content) in &file_contents {
            let file_path_split = file_path.split(SLASH_SEPARATOR).collect::<Vec<&str>>();

            if file_path_split.len() < 2 {
                warn!(
                    event = EVENT_ADMIN_BUCKET_META_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_BUCKET_META,
                    action = "import_bucket_metadata",
                    result = "invalid_file_path",
                    file_path = %file_path,
                    "admin bucket meta state"
                );
                continue;
            }

            let bucket_name = file_path_split[0].to_string();
            if BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket_name) {
                continue;
            }
            let config = file_path_split[1];
            // An archive is a new write. Reject an invalid policy before restoring any of the other entries.
            if config == BUCKET_POLICY_CONFIG
                && !serde_json::from_slice::<BucketPolicy>(content)
                    .is_ok_and(|policy| !policy.version.is_empty() && policy.is_valid().is_ok())
            {
                return Err(s3_error!(InvalidArgument, "invalid imported bucket policy"));
            }
            protections.entry(bucket_name).or_default().record(config, content)?;
        }

        // Get existing bucket metadata
        let mut bucket_metadatas: HashMap<String, BucketMetadata> = HashMap::new();
        for (bucket_name, protection) in &protections {
            match metadata_sys::get_config_from_disk(bucket_name).await {
                Ok(res) => {
                    validate_imported_protection(&res, protection.object_lock, protection.versioning.as_ref())?;
                    bucket_metadatas.insert(bucket_name.clone(), res);
                }
                Err(e) => {
                    if e == StorageError::ConfigNotFound {
                        validate_imported_protection(
                            &BucketMetadata::new(bucket_name),
                            protection.object_lock,
                            protection.versioning.as_ref(),
                        )?;
                        warn!(
                            event = EVENT_ADMIN_BUCKET_META_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_BUCKET_META,
                            action = "import_bucket_metadata",
                            result = "bucket_metadata_missing",
                            error = %e,
                            "admin bucket meta state"
                        );
                        continue;
                    }
                    if protection.object_lock || protection.versioning.is_some() {
                        return Err(ApiError::from(e).into());
                    }
                    warn!(
                        event = EVENT_ADMIN_BUCKET_META_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_BUCKET_META,
                        action = "import_bucket_metadata",
                        result = "bucket_metadata_load_failed",
                        error = %e,
                        "admin bucket meta state"
                    );
                    continue;
                }
            };
        }

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(s3_error!(InternalError, "object store is not initialized"));
        };

        let update_at = OffsetDateTime::now_utc();
        let mut imported = HashMap::<String, BTreeSet<String>>::new();

        // Second pass: process file contents
        for (file_path, content) in file_contents {
            let file_path_split = file_path.split(SLASH_SEPARATOR).collect::<Vec<&str>>();

            if file_path_split.len() < 2 {
                warn!(
                    event = EVENT_ADMIN_BUCKET_META_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_BUCKET_META,
                    action = "import_bucket_metadata",
                    result = "invalid_file_path",
                    file_path = %file_path,
                    "admin bucket meta state"
                );
                continue;
            }

            let bucket_name = file_path_split[0];
            if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket_name) {
                continue;
            }
            let conf_name = file_path_split[1];

            // create bucket if not exists
            if !bucket_metadatas.contains_key(bucket_name) {
                if let Err(e) = store
                    .make_bucket(
                        bucket_name,
                        &MakeBucketOptions {
                            force_create: true,
                            ..Default::default()
                        },
                    )
                    .await
                {
                    warn!(
                        event = EVENT_ADMIN_BUCKET_META_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_BUCKET_META,
                        action = "import_bucket_metadata",
                        result = "bucket_create_failed",
                        bucket = %bucket_name,
                        error = %e,
                        "admin bucket meta state"
                    );
                    continue;
                }

                let metadata = metadata_sys::get(bucket_name).await.unwrap_or_default();

                bucket_metadatas.insert(bucket_name.to_string(), (*metadata).clone());
            }

            match conf_name {
                BUCKET_POLICY_CONFIG => {
                    let metadata = match bucket_metadatas.get_mut(bucket_name) {
                        Some(m) => m,
                        None => continue,
                    };
                    metadata.policy_config_json = content;
                    metadata.policy_config_updated_at = update_at;
                }
                BUCKET_NOTIFICATION_CONFIG
                | BUCKET_LIFECYCLE_CONFIG
                | BUCKET_SSECONFIG
                | BUCKET_TAGGING_CONFIG
                | OBJECT_LOCK_CONFIG
                | BUCKET_VERSIONING_CONFIG
                | BUCKET_REPLICATION_CONFIG
                | BUCKET_TARGETS_FILE => {
                    if let Err(e) =
                        apply_imported_bucket_config(&mut bucket_metadatas, bucket_name, conf_name, content, update_at)
                    {
                        warn!(
                            event = EVENT_ADMIN_BUCKET_META_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_BUCKET_META,
                            action = "import_bucket_metadata",
                            result = "config_deserialize_failed",
                            bucket = %bucket_name,
                            config_name = %conf_name,
                            error = %e,
                            "admin bucket meta state"
                        );
                        continue;
                    }
                }

                BUCKET_QUOTA_CONFIG_FILE => {
                    let metadata = match bucket_metadatas.get_mut(bucket_name) {
                        Some(m) => m,
                        None => continue,
                    };
                    metadata.quota_config_json = content;
                    metadata.quota_config_updated_at = update_at;
                }

                _ => {}
            }
            imported
                .entry(bucket_name.to_string())
                .or_default()
                .insert(conf_name.to_string());
        }

        for (bucket_name, metadata) in &bucket_metadatas {
            let protection = protections
                .get(bucket_name)
                .ok_or_else(|| s3_error!(InternalError, "missing import settings"))?;
            for (config_file, mut data) in imported_configs_to_persist(metadata) {
                // The snapshot also holds the settings that were not imported. Writing them again could undo a change made
                // here since, and would win over a newer one on another site.
                if !imported.get(bucket_name).is_some_and(|files| files.contains(config_file)) {
                    continue;
                }
                let site_replication_item = prepare_imported_config(bucket_name, metadata, config_file, &mut data)?;
                let targets_guard = if matches!(config_file, BUCKET_REPLICATION_CONFIG | BUCKET_TARGETS_FILE) {
                    Some(lock_bucket_targets_metadata(bucket_name).await)
                } else {
                    None
                };
                let mut lifecycle = None;
                let persist_result = if matches!(config_file, OBJECT_LOCK_CONFIG | BUCKET_VERSIONING_CONFIG) {
                    // Recheck the companion on disk inside the same incarnation fence as this write.
                    let guard = metadata_sys::acquire_bucket_metadata_transaction_lock_for_incarnation(
                        bucket_name,
                        metadata.bucket_incarnation_id,
                    )
                    .await
                    .map_err(ApiError::from)?;
                    let current = metadata_sys::get_config_from_disk(bucket_name)
                        .await
                        .map_err(ApiError::from)?;
                    if config_file == OBJECT_LOCK_CONFIG {
                        validate_imported_protection(&current, true, None)?;
                    } else {
                        validate_imported_protection(&current, false, protection.versioning.as_ref())?;
                    }
                    drop(current);
                    metadata_sys::update_under_transaction_lock(&guard, bucket_name, config_file, data).await
                } else if config_file == BUCKET_LIFECYCLE_CONFIG {
                    // The expiry rules are edited now, whatever time they have in the archive.
                    let config = deserialize::<PersistedLifecycleConfiguration>(&data)
                        .map_err(|e| s3_error!(InternalError, "failed to decode imported bucket lifecycle: {e}"))?;
                    metadata_sys::update_lifecycle_config(
                        bucket_name,
                        config,
                        Some(metadata.bucket_incarnation_id),
                        OffsetDateTime::now_utc(),
                    )
                    .await
                    .map(|(stored, written_at)| {
                        lifecycle = Some(stored);
                        written_at
                    })
                } else if config_file == BUCKET_QUOTA_CONFIG_FILE {
                    let quota: BucketQuota =
                        serde_json::from_slice(&data).map_err(|e| s3_error!(InvalidRequest, "invalid bucket quota: {e}"))?;
                    if quota.uses_durable_reservations() {
                        let proof = quota_fleet_proof.as_ref().ok_or_else(|| {
                            s3_error!(ServiceUnavailable, "durable quota capability is not confirmed across the cluster")
                        })?;
                        metadata_sys::update_quota_if_incarnation(bucket_name, data, metadata.bucket_incarnation_id, proof).await
                    } else {
                        metadata_sys::update_if_incarnation(bucket_name, config_file, data, metadata.bucket_incarnation_id).await
                    }
                } else {
                    metadata_sys::update_if_incarnation(bucket_name, config_file, data, metadata.bucket_incarnation_id).await
                };
                let written_at = match persist_result {
                    Ok(written_at) => written_at,
                    Err(e) => {
                        warn!(
                            event = EVENT_ADMIN_BUCKET_META_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_BUCKET_META,
                            action = "import_bucket_metadata",
                            result = "config_persist_failed",
                            bucket = %bucket_name,
                            config_name = %config_file,
                            error = %e,
                            "admin bucket meta state"
                        );
                        return Err(s3_error!(
                            InternalError,
                            "failed to persist imported bucket metadata for {bucket_name}/{config_file}: {e}"
                        ));
                    }
                };
                drop(targets_guard);
                if let Some(item) = site_replication_item
                    .map(|item| stamp_imported_item(item, written_at, lifecycle.as_ref()))
                    .transpose()?
                    && let Err(err) = site_replication_bucket_meta_hook(item).await
                {
                    warn!(
                        event = EVENT_ADMIN_BUCKET_META_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_BUCKET_META,
                        action = "import_bucket_metadata",
                        result = "site_replication_notify_failed",
                        bucket = %bucket_name,
                        config_name = %config_file,
                        error = %err,
                        "admin bucket meta state"
                    );
                }
            }
        }

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

fn is_non_restorable_export_marker(path: &str) -> bool {
    path == DIAGNOSTIC_EXPORT_MANIFEST
        || path == DIAGNOSTIC_EXPORT_PREFIX
        || path
            .strip_prefix(DIAGNOSTIC_EXPORT_PREFIX)
            .is_some_and(|suffix| suffix.starts_with('/'))
        || path.rsplit('/').next() == Some(EXPORT_UNREADABLE_MANIFEST)
}

fn is_importable_bucket_config_path(path: &str) -> bool {
    let mut parts = path.split(SLASH_SEPARATOR);
    let Some(_bucket_name) = parts.next().filter(|segment| !segment.is_empty()) else {
        return false;
    };
    let Some(conf_name) = parts.next().filter(|segment| !segment.is_empty()) else {
        return false;
    };
    if parts.next().is_some() {
        return false;
    }
    BUCKET_METADATA_CONFIG_FILES.contains(&conf_name)
}

/// Read one member of a bucket metadata import archive, enforcing both a per-member
/// expanded size cap and a shared archive-wide expansion budget.
///
/// `MAX_BUCKET_METADATA_IMPORT_SIZE` bounds the compressed upload only. Because ZIP
/// members can expand far beyond their compressed length, reading through `Read::take`
/// guarantees neither individual config files nor the archive as a whole can exceed
/// the configured memory and persistence limits.
fn read_import_member(file: &mut impl std::io::Read, member_limit: u64, remaining_budget: &mut u64) -> S3Result<Vec<u8>> {
    let allowed = member_limit.min(*remaining_budget);
    let mut content = Vec::new();
    // Read one byte past the effective limit: if it arrives, the member exceeded
    // either the per-member cap or the remaining archive-wide expansion budget.
    let read_bytes = file
        .take(allowed.saturating_add(1))
        .read_to_end(&mut content)
        .map_err(|e| s3_error!(InvalidRequest, "failed to read archive entry content: {e}"))?;
    let read = u64::try_from(read_bytes).map_err(|_| {
        s3_error!(
            EntityTooLarge,
            "bucket metadata import archive expands beyond the {MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE} byte limit"
        )
    })?;

    if read > member_limit {
        return Err(s3_error!(
            EntityTooLarge,
            "bucket metadata import entry exceeds the {member_limit} byte limit"
        ));
    }

    if read > *remaining_budget {
        return Err(s3_error!(
            EntityTooLarge,
            "bucket metadata import archive expands beyond the {MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE} byte limit"
        ));
    }

    *remaining_budget -= read;
    Ok(content)
}

fn read_bucket_metadata_import_archive(body: &[u8], member_limit: u64, archive_budget: u64) -> S3Result<Vec<(String, Vec<u8>)>> {
    read_import_archive(body, member_limit, archive_budget, None)
}

pub(super) fn read_import_archive(
    body: &[u8],
    member_limit: u64,
    archive_budget: u64,
    strict_bucket_limit: Option<usize>,
) -> S3Result<Vec<(String, Vec<u8>)>> {
    let mut zip_reader =
        ZipArchive::new(Cursor::new(body)).map_err(|e| s3_error!(InvalidRequest, "failed to read import archive: {e}"))?;

    // Reject diagnostic or incomplete archives before decompressing any entry,
    // even when the marker is malformed or follows ordinary config entries, and
    // skip unrecognized member paths before allocating or decompressing content.
    if strict_bucket_limit.is_some_and(|max| zip_reader.len() > max * (BUCKET_METADATA_CONFIG_FILES.len() + 1)) {
        return Err(s3_error!(InvalidRequest, "too many archive entries"));
    }
    let mut recognized_entries = Vec::new();
    for i in 0..zip_reader.len() {
        let (is_dir, file_path) = zip_reader
            .by_index_raw(i)
            .and_then(|file| Ok((file.is_dir(), file.name()?.into_owned())))
            .map_err(|e| s3_error!(InvalidRequest, "failed to read archive entry: {e}"))?;

        if is_non_restorable_export_marker(&file_path) {
            return Err(s3_error!(
                InvalidRequest,
                "diagnostic or incomplete bucket metadata archives cannot be imported"
            ));
        }

        if !is_dir && is_importable_bucket_config_path(&file_path) {
            recognized_entries.push((i, file_path));
        } else if strict_bucket_limit.is_some() && !is_dir {
            return Err(s3_error!(InvalidRequest, "unknown bucket metadata configuration"));
        }
    }

    // Shared across every recognized member below, so the archive as a whole is
    // bounded while each individual config file is capped by `member_limit`.
    let mut remaining_budget = archive_budget;
    let mut file_contents = Vec::with_capacity(recognized_entries.len());
    for (i, file_path) in recognized_entries {
        let mut file = zip_reader
            .by_index(i)
            .map_err(|e| s3_error!(InvalidRequest, "failed to read archive entry: {e}"))?;
        let content = read_import_member(&mut file, member_limit, &mut remaining_budget)?;
        file_contents.push((file_path, content));
    }

    Ok(file_contents)
}

#[derive(Default)]
pub(super) struct ImportedProtection {
    pub(super) object_lock: bool,
    pub(super) versioning: Option<VersioningConfiguration>,
}

impl ImportedProtection {
    pub(super) fn record(&mut self, file: &str, content: &[u8]) -> S3Result<()> {
        match file {
            OBJECT_LOCK_CONFIG => {
                let config = deserialize::<ObjectLockConfiguration>(content)
                    .map_err(|_| s3_error!(InvalidRequest, "invalid imported Object Lock XML"))?;
                validate_object_lock_configuration_input(&config)
                    .map_err(|_| s3_error!(InvalidRequest, "invalid imported Object Lock settings"))?;
                self.object_lock = true;
            }
            BUCKET_VERSIONING_CONFIG => {
                let config = deserialize::<VersioningConfiguration>(content)
                    .map_err(|_| s3_error!(InvalidRequest, "invalid imported versioning XML"))?;
                validate_versioning_configuration_shape(&config)
                    .map_err(|_| s3_error!(InvalidRequest, "invalid imported versioning settings"))?;
                self.versioning = Some(config);
            }
            _ => {}
        }
        Ok(())
    }
}

pub(super) fn validate_imported_protection(
    current: &BucketMetadata,
    enabling_lock: bool,
    versioning: Option<&VersioningConfiguration>,
) -> S3Result<()> {
    // Even unreadable lock bytes require protection until a valid replacement is installed.
    if (enabling_lock || (versioning.is_some() && (current.lock_enabled || !current.object_lock_config_xml.is_empty())))
        && !versioning
            .or(current.versioning_config.as_ref())
            .is_some_and(|config| config.status.as_deref() == Some("Enabled") && !versioning_configuration_excludes_keys(config))
    {
        return Err(s3_error!(InvalidRequest, "Object Lock requires enabled versioning without exclusions"));
    }
    Ok(())
}

fn imported_quota_requires_fleet_proof(file_contents: &[(String, Vec<u8>)]) -> S3Result<bool> {
    let mut durable = false;
    for (file_path, content) in file_contents {
        let mut parts = file_path.split(SLASH_SEPARATOR);
        let Some(bucket) = parts.next() else {
            continue;
        };
        if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket) {
            continue;
        }
        if parts.next() != Some(BUCKET_QUOTA_CONFIG_FILE) {
            continue;
        }
        let quota: BucketQuota =
            serde_json::from_slice(content).map_err(|e| s3_error!(InvalidRequest, "invalid bucket quota: {e}"))?;
        if quota.has_unsupported_reservation_protocol() {
            return Err(s3_error!(InvalidRequest, "unsupported bucket quota reservation protocol"));
        }
        durable |= quota.uses_durable_reservations();
    }
    Ok(durable)
}

/// Store one imported bucket config that follows the shared validate-then-store shape: the seven
/// validated XML configs plus the JSON bucket-targets file.
///
/// A single `conf_name` match owns both the type a payload must parse as and the [`BucketMetadata`]
/// field it lands in, so a config file cannot be validated as one type but stored into another
/// config's field. Validation runs before the metadata lookup, so an unparsable payload is rejected
/// whether or not `bucket_name` has in-memory metadata.
///
/// `Err` carries the parse error's display form and leaves every bucket untouched. `Ok(false)` means
/// nothing was stored because `conf_name` is not one of these configs, or because `bucket_name` has
/// no in-memory metadata.
pub(super) fn apply_imported_bucket_config(
    bucket_metadatas: &mut HashMap<String, BucketMetadata>,
    bucket_name: &str,
    conf_name: &str,
    mut content: Vec<u8>,
    update_at: OffsetDateTime,
) -> Result<bool, String> {
    macro_rules! validated_config {
        ($validate:expr, $payload_field:ident, $updated_at_field:ident) => {{
            $validate(&content).map_err(|e| e.to_string())?;
            |metadata: &mut BucketMetadata, payload: Vec<u8>, updated_at: OffsetDateTime| {
                metadata.$payload_field = payload;
                metadata.$updated_at_field = updated_at;
            }
        }};
    }

    if conf_name == BUCKET_TARGETS_FILE {
        let mut targets: BucketTargets = serde_json::from_slice(&content).map_err(|error| error.to_string())?;
        if targets.targets.iter().any(|target| target.replica_repair_endpoint.is_some()) {
            for target in &mut targets.targets {
                target.replica_repair_endpoint = None;
            }
            content = serde_json::to_vec(&targets).map_err(|error| error.to_string())?;
        }
    }
    let store: fn(&mut BucketMetadata, Vec<u8>, OffsetDateTime) = match conf_name {
        BUCKET_NOTIFICATION_CONFIG => validated_config!(
            deserialize::<PersistedNotificationConfiguration>,
            notification_config_xml,
            notification_config_updated_at
        ),
        BUCKET_LIFECYCLE_CONFIG => {
            validated_config!(
                deserialize::<PersistedLifecycleConfiguration>,
                lifecycle_config_xml,
                lifecycle_config_updated_at
            )
        }
        BUCKET_SSECONFIG => validated_config!(
            deserialize::<ServerSideEncryptionConfiguration>,
            encryption_config_xml,
            encryption_config_updated_at
        ),
        BUCKET_TAGGING_CONFIG => validated_config!(deserialize::<Tagging>, tagging_config_xml, tagging_config_updated_at),
        OBJECT_LOCK_CONFIG => {
            validated_config!(
                deserialize::<ObjectLockConfiguration>,
                object_lock_config_xml,
                object_lock_config_updated_at
            )
        }
        BUCKET_VERSIONING_CONFIG => {
            validated_config!(
                deserialize::<VersioningConfiguration>,
                versioning_config_xml,
                versioning_config_updated_at
            )
        }
        BUCKET_REPLICATION_CONFIG => {
            validated_config!(
                deserialize::<PersistedReplicationConfiguration>,
                replication_config_xml,
                replication_config_updated_at
            )
        }
        BUCKET_TARGETS_FILE => |metadata, payload, updated_at| {
            metadata.bucket_targets_config_json = payload;
            metadata.bucket_targets_config_updated_at = updated_at;
        },
        _ => return Ok(false),
    };

    let Some(metadata) = bucket_metadatas.get_mut(bucket_name) else {
        return Ok(false);
    };
    store(metadata, content, update_at);
    Ok(true)
}

/// The `(config_file, data)` pairs to persist for an imported bucket's metadata: every non-empty
/// config field keyed by its on-disk config-file name, as owned data ready for
/// `metadata_sys::update`. Empty fields are skipped so an import never overwrites an existing
/// on-disk config with an empty payload. Shared by [`import_bucket_metadata`] and its tests so both
/// exercise the same mapping.
pub(super) fn imported_configs_to_persist(metadata: &BucketMetadata) -> Vec<(&'static str, Vec<u8>)> {
    let configs: [(&'static str, &Vec<u8>); 10] = [
        (BUCKET_POLICY_CONFIG, &metadata.policy_config_json),
        (BUCKET_NOTIFICATION_CONFIG, &metadata.notification_config_xml),
        (BUCKET_LIFECYCLE_CONFIG, &metadata.lifecycle_config_xml),
        (BUCKET_SSECONFIG, &metadata.encryption_config_xml),
        (BUCKET_TAGGING_CONFIG, &metadata.tagging_config_xml),
        (BUCKET_QUOTA_CONFIG_FILE, &metadata.quota_config_json),
        // A failed second write can leave versioning enabled, but never a lock without versioning.
        (BUCKET_VERSIONING_CONFIG, &metadata.versioning_config_xml),
        (OBJECT_LOCK_CONFIG, &metadata.object_lock_config_xml),
        (BUCKET_REPLICATION_CONFIG, &metadata.replication_config_xml),
        (BUCKET_TARGETS_FILE, &metadata.bucket_targets_config_json),
    ];
    configs
        .into_iter()
        .filter(|(_, d)| !d.is_empty())
        .map(|(name, d)| (name, d.clone()))
        .collect()
}

/// Prepare the bytes to persist and the corresponding site replication item together.
pub(super) fn prepare_imported_config(
    bucket_name: &str,
    metadata: &BucketMetadata,
    config_file: &str,
    data: &mut Vec<u8>,
) -> S3Result<Option<SRBucketMeta>> {
    let mut item = match config_file {
        BUCKET_POLICY_CONFIG => site_replication_bucket_meta_item(bucket_name, "policy", metadata.policy_config_updated_at),
        BUCKET_LIFECYCLE_CONFIG => {
            site_replication_bucket_meta_item(bucket_name, "lc-config", metadata.lifecycle_config_updated_at)
        }
        BUCKET_SSECONFIG => site_replication_bucket_meta_item(bucket_name, "sse-config", metadata.encryption_config_updated_at),
        BUCKET_TAGGING_CONFIG => site_replication_bucket_meta_item(bucket_name, "tags", metadata.tagging_config_updated_at),
        BUCKET_QUOTA_CONFIG_FILE => {
            site_replication_bucket_meta_item(bucket_name, "quota-config", metadata.quota_config_updated_at)
        }
        OBJECT_LOCK_CONFIG => {
            site_replication_bucket_meta_item(bucket_name, "object-lock-config", metadata.object_lock_config_updated_at)
        }
        BUCKET_VERSIONING_CONFIG => {
            site_replication_bucket_meta_item(bucket_name, "version-config", metadata.versioning_config_updated_at)
        }
        BUCKET_REPLICATION_CONFIG => {
            site_replication_bucket_meta_item(bucket_name, "replication-config", metadata.replication_config_updated_at)
        }
        _ => return Ok(None),
    };

    match config_file {
        BUCKET_POLICY_CONFIG => {
            let mut policy = serde_json::from_slice(data)
                .map_err(|e| s3_error!(InternalError, "failed to decode imported bucket policy: {e}"))?;
            if BucketPolicy::normalize_cors_actions(&mut policy) {
                *data = serde_json::to_vec(&policy)
                    .map_err(|e| s3_error!(InternalError, "failed to encode imported bucket policy: {e}"))?;
            }
            item.policy = Some(policy);
        }
        BUCKET_LIFECYCLE_CONFIG => set_imported_config_string(&mut item.expiry_lc_config, config_file, data)?,
        BUCKET_SSECONFIG => set_imported_config_string(&mut item.sse_config, config_file, data)?,
        BUCKET_TAGGING_CONFIG => set_imported_config_string(&mut item.tags, config_file, data)?,
        BUCKET_QUOTA_CONFIG_FILE => {
            item.quota = Some(
                serde_json::from_slice(data)
                    .map_err(|e| s3_error!(InternalError, "failed to encode imported bucket quota for site replication: {e}"))?,
            );
        }
        OBJECT_LOCK_CONFIG => set_imported_config_string(&mut item.object_lock_config, config_file, data)?,
        BUCKET_VERSIONING_CONFIG => set_imported_config_string(&mut item.versioning, config_file, data)?,
        BUCKET_REPLICATION_CONFIG => set_imported_config_string(&mut item.replication_config, config_file, data)?,
        _ => unreachable!(),
    }

    Ok(Some(item))
}

fn site_replication_bucket_meta_item(bucket_name: &str, item_type: &str, updated_at: OffsetDateTime) -> SRBucketMeta {
    SRBucketMeta {
        bucket: bucket_name.to_string(),
        r#type: item_type.to_string(),
        updated_at: Some(updated_at),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    }
}

/// The peers must see the time stored here. A long import writes a config well after its start, and an older time would
/// lose there against a change that this write has replaced here. `lifecycle` is the lifecycle configuration as it is stored
/// here, if the item is about it.
pub(super) fn stamp_imported_item(
    mut item: SRBucketMeta,
    written_at: OffsetDateTime,
    lifecycle: Option<&PersistedLifecycleConfiguration>,
) -> S3Result<SRBucketMeta> {
    item.updated_at = Some(written_at);
    if let Some(stored) = lifecycle {
        set_lifecycle_item(&mut item, stored)?;
    }
    Ok(item)
}

fn set_imported_config_string(target: &mut Option<String>, config_file: &str, data: &[u8]) -> S3Result<()> {
    *target = Some(
        String::from_utf8(data.to_vec())
            .map_err(|e| s3_error!(InternalError, "imported bucket metadata {config_file} is not valid UTF-8: {e}"))?,
    );
    Ok(())
}

#[cfg(test)]
mod import_expansion_tests {
    use super::*;
    use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
    use rustfs_s3_types::S3ErrorCode;

    fn build_zip(entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        for (name, payload) in entries {
            writer
                .start_file(*name, SimpleFileOptions::default())
                .expect("start test archive entry");
            writer.write_all(payload).expect("write test archive entry");
        }
        writer.finish().expect("finish test archive").into_inner()
    }

    fn build_zip_with_compression(entries: &[(&str, &[u8])], method: zip::CompressionMethod) -> Vec<u8> {
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        let options = SimpleFileOptions::default().compression_method(method);
        for (name, payload) in entries {
            writer.start_file(*name, options).expect("start test archive entry");
            writer.write_all(payload).expect("write test archive entry");
        }
        writer.finish().expect("finish test archive").into_inner()
    }

    #[test]
    fn import_member_read_enforces_per_member_and_shared_archive_budgets() {
        let oversized = vec![b'a'; 1024];
        let mut budget: u64 = 4096;
        let err = read_import_member(&mut oversized.as_slice(), 512, &mut budget)
            .expect_err("a member larger than the per-member cap must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::EntityTooLarge);
        assert_eq!(budget, 4096, "rejected read must not modify the shared budget");

        let member = vec![b'b'; 400];
        let mut shared_budget: u64 = 1000;
        let first = read_import_member(&mut member.as_slice(), 512, &mut shared_budget).expect("first member fits");
        assert_eq!(first.len(), 400);
        assert_eq!(shared_budget, 600);

        read_import_member(&mut member.as_slice(), 512, &mut shared_budget).expect("second member fits");
        assert_eq!(shared_budget, 200);

        let err = read_import_member(&mut member.as_slice(), 512, &mut shared_budget)
            .expect_err("third member must be rejected once the shared archive budget is exhausted");
        assert_eq!(*err.code(), S3ErrorCode::EntityTooLarge);
    }

    #[test]
    fn compressed_zip_bomb_member_is_rejected_by_expanded_size() {
        const EXPANDED_SIZE: usize = 256 * 1024;
        let zeros = vec![0u8; EXPANDED_SIZE];
        let archive = build_zip(&[(&format!("demo/{BUCKET_POLICY_CONFIG}"), &zeros)]);
        assert!(
            archive.len() < EXPANDED_SIZE / 32,
            "compressed bomb fixture must compress far smaller than its expanded size"
        );

        let err = read_bucket_metadata_import_archive(&archive, EXPANDED_SIZE as u64 - 1, EXPANDED_SIZE as u64 * 4)
            .expect_err("compressed member expanding past the per-member cap must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::EntityTooLarge);

        let err = read_bucket_metadata_import_archive(&archive, EXPANDED_SIZE as u64, EXPANDED_SIZE as u64 - 1)
            .expect_err("compressed member expanding past the archive budget must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::EntityTooLarge);

        let entries = read_bucket_metadata_import_archive(&archive, EXPANDED_SIZE as u64, EXPANDED_SIZE as u64)
            .expect("member exactly matching both limits must be accepted");
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].1.len(), EXPANDED_SIZE);
    }

    #[test]
    fn bucket_metadata_import_archive_reads_supported_compression_methods_byte_for_byte() {
        let path = format!("demo/{BUCKET_VERSIONING_CONFIG}");
        let versioning = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        for method in [
            zip::CompressionMethod::Bzip2,
            zip::CompressionMethod::Stored,
            zip::CompressionMethod::Deflated,
        ] {
            let archive = build_zip_with_compression(&[(&path, versioning)], method);
            let entries = read_bucket_metadata_import_archive(
                &archive,
                MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE,
                MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE,
            )
            .expect("bucket metadata import should decode supported ZIP compression methods");
            assert_eq!(entries, vec![(path.clone(), versioning.to_vec())], "compression {method:?}");
        }
    }

    #[test]
    fn total_expanded_budget_is_enforced_across_multiple_members() {
        let payload = vec![b' '; 64 * 1024];
        let archive = build_zip(&[
            (&format!("bucket-a/{BUCKET_POLICY_CONFIG}"), &payload),
            (&format!("bucket-b/{BUCKET_POLICY_CONFIG}"), &payload),
            (&format!("bucket-c/{BUCKET_POLICY_CONFIG}"), &payload),
        ]);

        // Each member fits under the 64 KiB per-member cap, while the combined 192 KiB
        // exceeds the 150 KiB archive-wide expansion budget.
        let err = read_bucket_metadata_import_archive(&archive, 64 * 1024, 150 * 1024)
            .expect_err("combined expanded size exceeding total archive budget must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::EntityTooLarge);
    }

    #[test]
    fn oversized_whitespace_padded_policy_json_member_is_rejected() {
        let mut padded_policy = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        let target_len = usize::try_from(MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE).expect("1 MiB fits in usize") + 1;
        padded_policy.resize(target_len, b' ');
        let archive = build_zip(&[(&format!("demo/{BUCKET_POLICY_CONFIG}"), &padded_policy)]);
        assert!(archive.len() < 16 * 1024, "whitespace-padded policy compresses well below upload limits");

        let err = read_bucket_metadata_import_archive(
            &archive,
            MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE,
            MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE,
        )
        .expect_err("oversized single policy.json member must be rejected by the per-member cap");
        assert_eq!(*err.code(), S3ErrorCode::EntityTooLarge);
    }

    #[test]
    fn unrecognized_archive_members_are_skipped_without_decompression() {
        let huge_unrecognized = vec![0u8; 4 * 1024 * 1024];
        let versioning = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        let archive = build_zip(&[
            ("padding", &huge_unrecognized),
            ("demo/unknown-extra.bin", &huge_unrecognized),
            ("demo/policy.json/nested", &huge_unrecognized),
            (&format!("demo/{BUCKET_VERSIONING_CONFIG}"), versioning),
        ]);

        let entries = read_bucket_metadata_import_archive(
            &archive,
            MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE,
            MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE,
        )
        .expect("unrecognized members must be skipped without exhausting expansion budgets");
        assert_eq!(entries, vec![(format!("demo/{BUCKET_VERSIONING_CONFIG}"), versioning.to_vec())]);
    }

    #[test]
    fn diagnostic_markers_are_rejected_before_decompressing_archive_members() {
        let oversized_policy = vec![b' '; 2 * 1024 * 1024];
        for marker in [
            DIAGNOSTIC_EXPORT_MANIFEST.to_string(),
            DIAGNOSTIC_EXPORT_PREFIX.to_string(),
            format!("{DIAGNOSTIC_EXPORT_PREFIX}/demo/{BUCKET_VERSIONING_CONFIG}"),
            format!("demo/{EXPORT_UNREADABLE_MANIFEST}"),
        ] {
            let archive = build_zip(&[(&format!("demo/{BUCKET_POLICY_CONFIG}"), &oversized_policy), (&marker, b"{}")]);
            let err = read_bucket_metadata_import_archive(
                &archive,
                MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE,
                MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE,
            )
            .expect_err("diagnostic or incomplete marker must reject the whole archive up front");
            assert_eq!(
                *err.code(),
                S3ErrorCode::InvalidRequest,
                "marker {marker:?} must be rejected with InvalidRequest before decompressing earlier entries"
            );
        }
    }

    #[test]
    fn corrupt_bucket_metadata_import_archive_is_invalid_request() {
        let err = read_bucket_metadata_import_archive(b"not a zip archive", 512, 4096)
            .expect_err("a corrupt bucket metadata archive must be rejected");
        assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);
        assert!(
            err.message()
                .is_some_and(|message| message.contains("failed to read import archive"))
        );
    }

    #[test]
    fn valid_bucket_metadata_archive_imports_recognized_configs_and_constants_align() {
        assert!(
            MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE >= MAX_BUCKET_METADATA_IMPORT_SIZE as u64,
            "expanded archive budget must not be smaller than the compressed upload cap"
        );
        assert_eq!(
            MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE, MAX_ADMIN_REQUEST_BODY_SIZE as u64,
            "per-member cap should match MAX_ADMIN_REQUEST_BODY_SIZE"
        );

        let policy = br#"{"Version":"2012-10-17","Statement":[]}"#;
        let versioning = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>";
        let archive = build_zip(&[
            (&format!("alpha/{BUCKET_POLICY_CONFIG}"), policy),
            (&format!("beta/{BUCKET_VERSIONING_CONFIG}"), versioning),
        ]);

        let entries = read_bucket_metadata_import_archive(
            &archive,
            MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE,
            MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE,
        )
        .expect("valid metadata archive must import cleanly");
        assert_eq!(
            entries,
            vec![
                (format!("alpha/{BUCKET_POLICY_CONFIG}"), policy.to_vec()),
                (format!("beta/{BUCKET_VERSIONING_CONFIG}"), versioning.to_vec()),
            ]
        );
    }
}

#[cfg(test)]
mod imported_config_apply_tests {
    use super::*;

    const BUCKET: &str = "restored-bucket";

    /// Distinct from every `BucketMetadata::new` default, so a written timestamp is visible.
    fn imported_at() -> OffsetDateTime {
        OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1_755_000_000)
    }

    /// One imported config file, the [`BucketMetadata`] field pair it owns, and payloads its type
    /// accepts and rejects.
    struct ImportCase {
        conf_name: &'static str,
        valid: &'static [u8],
        invalid: &'static [u8],
        payload: fn(&BucketMetadata) -> &Vec<u8>,
        updated_at: fn(&BucketMetadata) -> OffsetDateTime,
    }

    /// The `conf_name` -> (validated type, metadata field) mapping the import handler must honour.
    /// Storing a config file's payload into another config's field is the regression this table
    /// pins down.
    fn import_cases() -> Vec<ImportCase> {
        vec![
            ImportCase {
                conf_name: BUCKET_NOTIFICATION_CONFIG,
                valid: b"<NotificationConfiguration></NotificationConfiguration>",
                invalid: b"not xml",
                payload: |m| &m.notification_config_xml,
                updated_at: |m| m.notification_config_updated_at,
            },
            ImportCase {
                conf_name: BUCKET_LIFECYCLE_CONFIG,
                valid: b"<LifecycleConfiguration><Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter><Expiration><Days>30</Days></Expiration></Rule></LifecycleConfiguration>",
                invalid: b"not xml",
                payload: |m| &m.lifecycle_config_xml,
                updated_at: |m| m.lifecycle_config_updated_at,
            },
            ImportCase {
                conf_name: BUCKET_SSECONFIG,
                valid: b"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>",
                invalid: b"not xml",
                payload: |m| &m.encryption_config_xml,
                updated_at: |m| m.encryption_config_updated_at,
            },
            ImportCase {
                conf_name: BUCKET_TAGGING_CONFIG,
                valid: b"<Tagging><TagSet><Tag><Key>team</Key><Value>storage</Value></Tag></TagSet></Tagging>",
                invalid: b"not xml",
                payload: |m| &m.tagging_config_xml,
                updated_at: |m| m.tagging_config_updated_at,
            },
            ImportCase {
                conf_name: OBJECT_LOCK_CONFIG,
                valid: b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
                invalid: b"not xml",
                payload: |m| &m.object_lock_config_xml,
                updated_at: |m| m.object_lock_config_updated_at,
            },
            ImportCase {
                conf_name: BUCKET_VERSIONING_CONFIG,
                valid: b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
                invalid: b"not xml",
                payload: |m| &m.versioning_config_xml,
                updated_at: |m| m.versioning_config_updated_at,
            },
            ImportCase {
                conf_name: BUCKET_REPLICATION_CONFIG,
                valid: b"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/replication</Role><Rule><Status>Enabled</Status><Priority>1</Priority><DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication><Filter><Prefix></Prefix></Filter><Destination><Bucket>arn:aws:s3:::backup</Bucket></Destination></Rule></ReplicationConfiguration>",
                invalid: b"not xml",
                payload: |m| &m.replication_config_xml,
                updated_at: |m| m.replication_config_updated_at,
            },
            ImportCase {
                conf_name: BUCKET_TARGETS_FILE,
                valid: br#"{"targets":[]}"#,
                invalid: b"[]",
                payload: |m| &m.bucket_targets_config_json,
                updated_at: |m| m.bucket_targets_config_updated_at,
            },
        ]
    }

    fn imported_bucket() -> HashMap<String, BucketMetadata> {
        HashMap::from([(BUCKET.to_string(), BucketMetadata::new(BUCKET))])
    }

    #[test]
    fn a_valid_payload_lands_only_in_the_field_its_config_file_owns() {
        for case in import_cases() {
            let mut metadatas = imported_bucket();
            let stored = apply_imported_bucket_config(&mut metadatas, BUCKET, case.conf_name, case.valid.to_vec(), imported_at())
                .unwrap_or_else(|e| panic!("{} payload must validate: {e}", case.conf_name));
            assert!(stored, "{} must be stored", case.conf_name);

            let metadata = &metadatas[BUCKET];
            assert_eq!((case.payload)(metadata), case.valid, "{} landed in the wrong field", case.conf_name);
            assert_eq!((case.updated_at)(metadata), imported_at(), "{} timestamp was not written", case.conf_name);
            for other in import_cases().iter().filter(|other| other.conf_name != case.conf_name) {
                assert!(
                    (other.payload)(metadata).is_empty(),
                    "{} payload leaked into the {} field",
                    case.conf_name,
                    other.conf_name
                );
            }
        }
    }

    #[test]
    fn g_d3_005_new_writer_backup_payloads_pass_old_import_validators() {
        // Captured from the gateway persistence writers at a16e94426b36c6a454dc200a5639c711b590e1eb.
        // Keep these bytes independent of RustFS's old serializer so rollback drift stays visible.
        let new_writer_payloads: [(&str, &[u8]); 7] = [
            (
                BUCKET_NOTIFICATION_CONFIG,
                b"<NotificationConfiguration></NotificationConfiguration>",
            ),
            (
                BUCKET_LIFECYCLE_CONFIG,
                b"<LifecycleConfiguration><Rule><Expiration><Days>30</Days></Expiration><Filter><Prefix>logs/</Prefix></Filter><ID>expire</ID><Status>Enabled</Status></Rule></LifecycleConfiguration>",
            ),
            (
                BUCKET_SSECONFIG,
                b"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule></ServerSideEncryptionConfiguration>",
            ),
            (
                BUCKET_TAGGING_CONFIG,
                b"<Tagging><TagSet><Tag><Key>team</Key><Value>storage</Value></Tag></TagSet></Tagging>",
            ),
            (
                OBJECT_LOCK_CONFIG,
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
            ),
            (
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
            ),
            (
                BUCKET_REPLICATION_CONFIG,
                b"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/replication</Role><Rule><DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication><Destination><Bucket>arn:aws:s3:::backup</Bucket></Destination><Filter><Prefix></Prefix></Filter><Priority>1</Priority><Status>Enabled</Status></Rule></ReplicationConfiguration>",
            ),
        ];

        let imported_xml_cases = import_cases()
            .into_iter()
            .filter(|case| case.conf_name != BUCKET_TARGETS_FILE)
            .collect::<Vec<_>>();
        assert_eq!(new_writer_payloads.len(), imported_xml_cases.len());
        assert!(
            imported_xml_cases
                .iter()
                .all(|case| new_writer_payloads.iter().any(|(name, _)| *name == case.conf_name))
        );

        let mut metadatas = imported_bucket();
        for (conf_name, payload) in new_writer_payloads {
            assert!(
                apply_imported_bucket_config(&mut metadatas, BUCKET, conf_name, payload.to_vec(), imported_at())
                    .unwrap_or_else(|error| panic!("new-writer {conf_name} must pass the old import validator: {error}"))
            );
            let case = imported_xml_cases
                .iter()
                .find(|case| case.conf_name == conf_name)
                .unwrap_or_else(|| panic!("{conf_name} must have an import mapping"));
            assert_eq!((case.payload)(&metadatas[BUCKET]), payload);
        }
    }

    #[test]
    fn a_rejected_payload_leaves_the_field_untouched() {
        for case in import_cases() {
            let mut metadatas = imported_bucket();
            let before = metadatas[BUCKET].clone();
            let error = match apply_imported_bucket_config(
                &mut metadatas,
                BUCKET,
                case.conf_name,
                case.invalid.to_vec(),
                imported_at(),
            ) {
                Ok(_) => panic!("{} must reject an unparsable payload", case.conf_name),
                Err(e) => e,
            };
            assert!(!error.is_empty(), "{} must report why the payload was rejected", case.conf_name);

            let metadata = &metadatas[BUCKET];
            assert_eq!((case.payload)(metadata), (case.payload)(&before), "{} field was mutated", case.conf_name);
            assert_eq!(
                (case.updated_at)(metadata),
                (case.updated_at)(&before),
                "{} timestamp was mutated",
                case.conf_name
            );
        }
    }

    #[test]
    fn a_rejected_payload_does_not_stop_the_remaining_configs() {
        // The handler warns and moves to the next archive entry, so a rejected config must not
        // keep the entries after it from being imported.
        let mut metadatas = imported_bucket();
        for case in import_cases() {
            assert!(
                apply_imported_bucket_config(&mut metadatas, BUCKET, case.conf_name, case.invalid.to_vec(), imported_at())
                    .is_err()
            );
        }
        assert!(imported_configs_to_persist(&metadatas[BUCKET]).is_empty());

        for case in import_cases() {
            assert!(
                apply_imported_bucket_config(&mut metadatas, BUCKET, case.conf_name, case.valid.to_vec(), imported_at())
                    .unwrap_or_else(|e| panic!("{} payload must validate: {e}", case.conf_name))
            );
        }
        assert_eq!(imported_configs_to_persist(&metadatas[BUCKET]).len(), import_cases().len());
    }

    #[test]
    fn an_absent_bucket_is_skipped_without_masking_a_parse_error() {
        // Validation runs before the metadata lookup, so an unparsable payload is still reported
        // for a bucket that has no in-memory metadata.
        for case in import_cases() {
            let mut metadatas = HashMap::new();
            assert!(
                !apply_imported_bucket_config(&mut metadatas, BUCKET, case.conf_name, case.valid.to_vec(), imported_at())
                    .unwrap_or_else(|e| panic!("{} payload must validate: {e}", case.conf_name))
            );
            assert!(
                apply_imported_bucket_config(&mut metadatas, BUCKET, case.conf_name, case.invalid.to_vec(), imported_at())
                    .is_err()
            );
        }
    }

    #[test]
    fn policy_and_quota_keep_their_own_handling() {
        // Both are imported by their own match arms; this helper must not claim them.
        for conf_name in [BUCKET_POLICY_CONFIG, BUCKET_QUOTA_CONFIG_FILE] {
            let mut metadatas = imported_bucket();
            assert!(
                !apply_imported_bucket_config(&mut metadatas, BUCKET, conf_name, br#"{"quota":1024}"#.to_vec(), imported_at())
                    .expect("configs outside the shared shape are not validated here")
            );
            assert!(imported_configs_to_persist(&metadatas[BUCKET]).is_empty());
        }
    }
}

#[cfg(test)]
mod import_persist_tests {
    use super::*;

    #[test]
    fn imported_versioning_and_policy_are_scheduled_for_persistence() {
        // State the second pass builds in memory after importing a versioning + policy config.
        let mut metadata = BucketMetadata::new("restored-bucket");
        metadata.versioning_config_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
        metadata.policy_config_json = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();

        let plan = imported_configs_to_persist(&metadata);

        // The bug: the old handler produced zero persistence calls (mutated memory, returned 200).
        assert_eq!(plan.len(), 2, "both imported configs must be persisted, got {plan:?}");
        assert!(
            plan.iter()
                .any(|(n, d)| *n == BUCKET_VERSIONING_CONFIG && d == &metadata.versioning_config_xml)
        );
        assert!(
            plan.iter()
                .any(|(n, d)| *n == BUCKET_POLICY_CONFIG && d == &metadata.policy_config_json)
        );
    }

    #[test]
    fn empty_configs_are_not_persisted() {
        // A freshly-created metadata with no imported configs must schedule nothing, so import
        // never overwrites existing on-disk configs with empty payloads.
        let metadata = BucketMetadata::new("untouched-bucket");
        assert!(imported_configs_to_persist(&metadata).is_empty());
    }

    #[test]
    fn imported_cors_policy_uses_the_same_actions_for_storage_and_replication() {
        let metadata = BucketMetadata::new("restored-bucket");
        let mut data = br#"{"Version":"2012-10-17","Statement":[{
            "Effect":"Deny","Principal":"*","Resource":"arn:aws:s3:::restored-bucket",
            "NotAction":["S3:GETBUCKETCORS","s3:PutBucketCORS","S3:deletebucketcors"]
        }]}"#
            .to_vec();
        let item = prepare_imported_config("restored-bucket", &metadata, BUCKET_POLICY_CONFIG, &mut data)
            .expect("prepare policy")
            .expect("policy replication");
        let stored: serde_json::Value = serde_json::from_slice(&data).expect("stored JSON");
        assert_eq!(
            stored["Statement"][0]["NotAction"],
            serde_json::json!(["s3:GetBucketCors", "s3:PutBucketCors", "s3:DeleteBucketCors"])
        );
        assert_eq!(item.policy, Some(stored));
    }

    #[test]
    fn imported_configs_are_scheduled_for_site_replication() {
        let updated_at = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(42);
        let mut metadata = BucketMetadata::new("restored-bucket");
        metadata.policy_config_json = br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec();
        metadata.policy_config_updated_at = updated_at;
        metadata.versioning_config_xml = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
        metadata.versioning_config_updated_at = updated_at;
        metadata.lifecycle_config_xml = b"<LifecycleConfiguration></LifecycleConfiguration>".to_vec();
        metadata.lifecycle_config_updated_at = updated_at;
        metadata.quota_config_json = br#"{"quota":1024}"#.to_vec();
        metadata.quota_config_updated_at = updated_at;

        let mut items = imported_configs_to_persist(&metadata)
            .into_iter()
            .filter_map(|(config_file, mut data)| {
                prepare_imported_config("restored-bucket", &metadata, config_file, &mut data)
                    .expect("site replication item should encode")
            })
            .collect::<Vec<_>>();
        items.sort_by(|left, right| left.r#type.cmp(&right.r#type));

        assert_eq!(items.len(), 4);
        assert!(items.iter().all(|item| item.bucket == "restored-bucket"));
        assert!(items.iter().all(|item| item.updated_at == Some(updated_at)));
        assert!(
            items
                .iter()
                .all(|item| item.api_version.as_deref() == Some(SITE_REPL_API_VERSION))
        );
        assert!(items.iter().any(|item| item.r#type == "policy" && item.policy.is_some()));
        assert!(
            items
                .iter()
                .any(|item| item.r#type == "version-config" && item.versioning.is_some())
        );
        assert!(items.iter().any(|item| {
            // The time of the expiry rules is known when they are stored.
            item.r#type == "lc-config" && item.expiry_lc_config.is_some() && item.expiry_updated_at.is_none()
        }));
        assert!(items.iter().any(|item| item.r#type == "quota-config" && item.quota.is_some()));
    }

    #[test]
    fn unsupported_imported_configs_are_not_site_replicated() {
        let mut metadata = BucketMetadata::new("restored-bucket");
        metadata.notification_config_xml = b"<NotificationConfiguration></NotificationConfiguration>".to_vec();
        metadata.bucket_targets_config_json = b"[]".to_vec();

        let has_site_replication_item = imported_configs_to_persist(&metadata)
            .into_iter()
            .filter_map(|(config_file, mut data)| {
                prepare_imported_config("restored-bucket", &metadata, config_file, &mut data)
                    .expect("unsupported configs should be skipped")
            })
            .next()
            .is_some();

        assert!(!has_site_replication_item);
    }

    #[test]
    fn quota_import_preflight_rejects_invalid_and_unknown_protocols() {
        let missing_limit = vec![(
            format!("bucket/{BUCKET_QUOTA_CONFIG_FILE}"),
            br#"{"quota":0,"reservation_protocol":1}"#.to_vec(),
        )];
        assert!(imported_quota_requires_fleet_proof(&missing_limit).is_err());

        let unknown_protocol = vec![(
            format!("bucket/{BUCKET_QUOTA_CONFIG_FILE}"),
            br#"{"quota":0,"reservation_protocol":3,"reservation_quota":1024}"#.to_vec(),
        )];
        assert!(imported_quota_requires_fleet_proof(&unknown_protocol).is_err());
    }

    #[test]
    fn quota_import_preflight_requires_proof_only_for_durable_quota() {
        let legacy = vec![(format!("bucket/{BUCKET_QUOTA_CONFIG_FILE}"), br#"{"quota":1024}"#.to_vec())];
        assert!(!imported_quota_requires_fleet_proof(&legacy).expect("legacy quota should remain compatible"));

        let durable = vec![(
            format!("bucket/{BUCKET_QUOTA_CONFIG_FILE}"),
            serde_json::to_vec(&BucketQuota::new(Some(1024))).expect("durable quota should encode"),
        )];
        assert!(imported_quota_requires_fleet_proof(&durable).expect("durable quota should pass preflight"));

        let skipped_vector = vec![(
            format!("rustfs-v-0123456789abcdef0123456789abcdef/{BUCKET_QUOTA_CONFIG_FILE}"),
            serde_json::to_vec(&BucketQuota::new_sharded(1024)).expect("sharded vector quota should encode"),
        )];
        assert!(
            !imported_quota_requires_fleet_proof(&skipped_vector)
                .expect("canonical vector storage buckets are skipped during S3 bucket-meta import")
        );
    }
}

#[cfg(test)]
mod backup_zip_compatibility_tests {
    use super::*;
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use http::{Extensions, Uri};
    use http_body_util::BodyExt as _;
    use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};
    use std::sync::Arc;

    const ROOT_ACCESS_KEY: &str = "BUCKETMETABACKUPROOT";
    const ROOT_SECRET_KEY: &str = "bucketMetaBackupRootSecret123";
    const BUCKET: &str = "backup-compatibility";
    const UNREADABLE_BUCKET: &str = "minio-origin-targets";
    /// The exact `BucketTargetsConfigJSON` payload carried by the MinIO
    /// `.metadata.bin` fixture in `crates/ecstore/src/bucket/metadata_test.rs`.
    const MINIO_ARRAY_TARGETS: &[u8] = br#"[{"endpoint":"http://target.example.com","targetBucket":"tb","region":"us-east-1"}]"#;
    const NOTIFICATION_XML: &[u8] = b"<NotificationConfiguration>\n</NotificationConfiguration>";
    const LIFECYCLE_XML: &[u8] = b"<LifecycleConfiguration>\n<Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter><Expiration><Days>30</Days></Expiration></Rule>\n</LifecycleConfiguration>";
    const SSE_XML: &[u8] = b"<ServerSideEncryptionConfiguration>\n<Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>AES256</SSEAlgorithm></ApplyServerSideEncryptionByDefault></Rule>\n</ServerSideEncryptionConfiguration>";
    const TAGGING_XML: &[u8] = b"<Tagging>\n<TagSet><Tag><Key>team</Key><Value>storage</Value></Tag></TagSet>\n</Tagging>";
    const OBJECT_LOCK_XML: &[u8] =
        b"<ObjectLockConfiguration>\n<ObjectLockEnabled>Enabled</ObjectLockEnabled>\n</ObjectLockConfiguration>";
    const VERSIONING_XML: &[u8] = b"<VersioningConfiguration>\n<Status>Enabled</Status>\n</VersioningConfiguration>";
    const OLD_REPLICATION_XML: &[u8] = b"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/replication</Role><FutureTopLevel>preserve-me</FutureTopLevel><Rule><Status>Enabled</Status><Priority>1</Priority><DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication><Filter><Prefix></Prefix></Filter><Destination><Bucket>arn:aws:s3:::backup</Bucket></Destination></Rule></ReplicationConfiguration>";
    const DIFFERENT_REPLICATION_XML: &[u8] = b"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/replication</Role><Rule><Status>Enabled</Status><Priority>2</Priority><DeleteMarkerReplication><Status>Disabled</Status></DeleteMarkerReplication><Filter><Prefix>changed/</Prefix></Filter><Destination><Bucket>arn:aws:s3:::replacement</Bucket></Destination></Rule></ReplicationConfiguration>";

    fn persisted_xml_fixtures() -> [(&'static str, &'static [u8]); 7] {
        [
            (BUCKET_NOTIFICATION_CONFIG, NOTIFICATION_XML),
            (BUCKET_LIFECYCLE_CONFIG, LIFECYCLE_XML),
            (BUCKET_SSECONFIG, SSE_XML),
            (BUCKET_TAGGING_CONFIG, TAGGING_XML),
            (OBJECT_LOCK_CONFIG, OBJECT_LOCK_XML),
            (BUCKET_VERSIONING_CONFIG, VERSIONING_XML),
            (BUCKET_REPLICATION_CONFIG, OLD_REPLICATION_XML),
        ]
    }

    /// An import is an edit of the expiry rules, and sites order these by the time in the document. So the document is the one
    /// of the archive except for that time.
    fn assert_imported_lifecycle(metadata: &BucketMetadata, payload: &[u8]) {
        let mut stored: PersistedLifecycleConfiguration = deserialize(&metadata.lifecycle_config_xml).expect("stored lifecycle");
        let mut archived: PersistedLifecycleConfiguration = deserialize(payload).expect("archived lifecycle");
        assert_eq!(expiry_time(&stored), metadata.lifecycle_config_updated_at);
        stored.expiry_updated_at = None;
        archived.expiry_updated_at = None;
        assert_eq!(stored, archived);
    }

    fn expiry_time(config: &PersistedLifecycleConfiguration) -> OffsetDateTime {
        let at = config.expiry_updated_at.as_deref().expect("time of the expiry rules");
        OffsetDateTime::parse(at, &time::format_description::well_known::Rfc3339).expect("valid time")
    }

    fn persisted_xml<'a>(metadata: &'a BucketMetadata, config_file: &str) -> &'a [u8] {
        match config_file {
            BUCKET_NOTIFICATION_CONFIG => &metadata.notification_config_xml,
            BUCKET_LIFECYCLE_CONFIG => &metadata.lifecycle_config_xml,
            BUCKET_SSECONFIG => &metadata.encryption_config_xml,
            BUCKET_TAGGING_CONFIG => &metadata.tagging_config_xml,
            OBJECT_LOCK_CONFIG => &metadata.object_lock_config_xml,
            BUCKET_VERSIONING_CONFIG => &metadata.versioning_config_xml,
            BUCKET_REPLICATION_CONFIG => &metadata.replication_config_xml,
            _ => panic!("unexpected persisted XML config {config_file}"),
        }
    }

    fn zip_with_entries(bucket: &str, entries: &[(&str, &[u8])]) -> Vec<u8> {
        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        for (config_file, payload) in entries {
            writer
                .start_file(format!("{bucket}/{config_file}"), SimpleFileOptions::default())
                .expect("start compatibility archive entry");
            writer.write_all(payload).expect("write compatibility archive entry");
        }
        writer.finish().expect("finish compatibility archive").into_inner()
    }

    fn admin_request(method: Method, uri: Uri, body: Vec<u8>) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(method, uri)
            .headers(HeaderMap::new())
            .extensions(Extensions::new())
            .body(Body::from(body))
            .credentials(ROOT_ACCESS_KEY, ROOT_SECRET_KEY, None)
            .build()
    }

    async fn import_archive(archive: Vec<u8>) {
        let response = ImportBucketMetadata {}
            .call(
                admin_request(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-bucket-metadata"), archive),
                Params::new(),
            )
            .await
            .expect("root admin must import the compatibility archive");
        let (status, _headers, _body) = response.into_parts();
        assert_eq!(status, StatusCode::OK);
    }

    async fn setup_backup_test_bucket() -> (tempfile::TempDir, rustfs_test_utils::TestECStoreEnv) {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some(ROOT_ACCESS_KEY.to_string()),
            Some(ROOT_SECRET_KEY.to_string()),
        );
        let temp = tempfile::tempdir().expect("create bucket metadata test root");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp.path())
            .disk_count(1)
            .build()
            .await;
        env.make_bucket(BUCKET, false).await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");
        publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        )));
        (temp, env)
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn import_rejects_invalid_bucket_policy_before_mutation() {
        let (_temp, env) = setup_backup_test_bucket().await;
        let valid = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::backup-compatibility/*","Condition":{"Null":{"aws:UserAgent":"false"}}}]}"#;
        let legacy = valid.replace("Null", "NullIfExists");
        let before = metadata_sys::get_config_from_disk(BUCKET).await.unwrap();
        for policy in [
            legacy.as_str(),
            "not json",
            r#"{"Statement":[]}"#,
            r#"{"Version":"invalid","Statement":[]}"#,
        ] {
            let archive = zip_with_entries(
                BUCKET,
                &[
                    (BUCKET_VERSIONING_CONFIG, VERSIONING_XML),
                    (BUCKET_POLICY_CONFIG, policy.as_bytes()),
                ],
            );
            let error = ImportBucketMetadata {}
                .call(
                    admin_request(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-bucket-metadata"), archive),
                    Params::new(),
                )
                .await
                .expect_err("reject invalid bucket policy");
            assert_eq!(*error.code(), rustfs_s3_types::S3ErrorCode::InvalidArgument);
            let after = metadata_sys::get_config_from_disk(BUCKET).await.unwrap();
            assert_eq!(after.versioning_config_xml, before.versioning_config_xml);
            assert_eq!(after.policy_config_json, before.policy_config_json);
        }

        let new_bucket = "policy-archive-target";
        let archive = zip_with_entries(new_bucket, &[(BUCKET_POLICY_CONFIG, legacy.as_bytes())]);
        let error = ImportBucketMetadata {}
            .call(
                admin_request(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-bucket-metadata"), archive),
                Params::new(),
            )
            .await
            .expect_err("reject the policy before bucket creation");
        assert_eq!(*error.code(), rustfs_s3_types::S3ErrorCode::InvalidArgument);
        assert!(
            env.ecstore
                .get_bucket_info(new_bucket, &BucketOptions::default())
                .await
                .is_err()
        );

        import_archive(zip_with_entries(BUCKET, &[(BUCKET_POLICY_CONFIG, valid.as_bytes())])).await;
        let restored = metadata_sys::get_config_from_disk(BUCKET).await.unwrap();
        assert_eq!(restored.policy_config_json, valid.as_bytes());
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ghsa_6r37_import_preserves_lock_and_requires_full_versioning() {
        const BROKEN_LOCK: &[u8] = b"<ObjectLockConfiguration/>";
        const SUSPENDED: &[u8] = b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>";
        const UNSET: &[u8] = b"<VersioningConfiguration/>";
        const EXCLUDED: &[u8] =
            b"<VersioningConfiguration><Status>Enabled</Status><ExcludeFolders>true</ExcludeFolders></VersioningConfiguration>";
        const PREFIX: &[u8] = b"<VersioningConfiguration><Status>Enabled</Status><ExcludedPrefixes><Prefix>tmp/</Prefix></ExcludedPrefixes></VersioningConfiguration>";
        const BAD_RETENTION: &[u8] = b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>COMPLIANCE</Mode><Days>0</Days></DefaultRetention></Rule></ObjectLockConfiguration>";

        let (_temp, _env) = setup_backup_test_bucket().await;
        let lock = (OBJECT_LOCK_CONFIG, OBJECT_LOCK_XML);
        let enabled = (BUCKET_VERSIONING_CONFIG, VERSIONING_XML);
        let suspended = (BUCKET_VERSIONING_CONFIG, SUSPENDED);
        import_archive(zip_with_entries(BUCKET, &[suspended])).await;
        let assert_rejected = async |entries: &[(&str, &[u8])]| {
            let before = metadata_sys::get_config_from_disk(BUCKET)
                .await
                .expect("read initial settings");
            let archive = zip_with_entries(BUCKET, entries);
            let error = ImportBucketMetadata {}
                .call(
                    admin_request(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-bucket-metadata"), archive),
                    Params::new(),
                )
                .await
                .expect_err("reject incompatible protection settings");
            assert_eq!(*error.code(), rustfs_s3_types::S3ErrorCode::InvalidRequest);
            let after = metadata_sys::get_config_from_disk(BUCKET)
                .await
                .expect("read preserved settings");
            assert_eq!(after.object_lock_config_xml, before.object_lock_config_xml);
            assert_eq!(after.versioning_config_xml, before.versioning_config_xml);
            assert_eq!(after.object_lock_config_updated_at, before.object_lock_config_updated_at);
            assert_eq!(after.versioning_config_updated_at, before.versioning_config_updated_at);
        };

        assert_rejected(&[lock]).await;
        assert_rejected(&[lock, suspended]).await;
        assert_rejected(&[suspended, lock]).await;
        import_archive(zip_with_entries(BUCKET, &[lock, enabled])).await;
        assert_rejected(&[suspended]).await;
        for config in [UNSET, EXCLUDED, PREFIX, b"not xml"] {
            assert_rejected(&[(BUCKET_VERSIONING_CONFIG, config)]).await;
        }
        assert_rejected(&[(OBJECT_LOCK_CONFIG, BROKEN_LOCK)]).await;
        assert_rejected(&[(OBJECT_LOCK_CONFIG, BAD_RETENTION)]).await;
        assert_rejected(&[(OBJECT_LOCK_CONFIG, BROKEN_LOCK), suspended]).await;
        let (_, lock_time) = metadata_sys::get_object_lock_config(BUCKET)
            .await
            .expect("lock remains readable");
        let (_, version_time) = metadata_sys::get_versioning_config(BUCKET)
            .await
            .expect("versioning remains readable");
        import_archive(zip_with_entries(BUCKET, &[(BUCKET_TAGGING_CONFIG, TAGGING_XML)])).await;
        let untouched = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("read unchanged protection");
        assert_eq!(untouched.object_lock_config_updated_at, lock_time);
        assert_eq!(untouched.versioning_config_updated_at, version_time);

        // A known-good archive can repair a legacy invalid pair without first disabling the lock.
        metadata_sys::update(BUCKET, OBJECT_LOCK_CONFIG, BROKEN_LOCK.to_vec())
            .await
            .expect("legacy lock");
        metadata_sys::update(BUCKET, BUCKET_VERSIONING_CONFIG, SUSPENDED.to_vec())
            .await
            .expect("legacy versioning");
        metadata_sys::get_object_lock_config(BUCKET)
            .await
            .expect_err("legacy lock is invalid");
        import_archive(zip_with_entries(BUCKET, &[enabled, lock])).await;
        metadata_sys::get_object_lock_config(BUCKET)
            .await
            .expect("restored lock is readable");
        let repaired = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("read repaired settings");
        assert_eq!(repaired.object_lock_config_xml, OBJECT_LOCK_XML);
        assert_eq!(repaired.versioning_config_xml, VERSIONING_XML);
    }

    async fn assert_unreadable_xml_export_is_explicit(config_file: &str) {
        const RAW_SECRET: &[u8] = b"unreadable-xml-with-private-config";
        let (_temp, env) = setup_backup_test_bucket().await;
        metadata_sys::update(BUCKET, BUCKET_VERSIONING_CONFIG, VERSIONING_XML.to_vec())
            .await
            .expect("persist readable companion config");
        assert!(
            exported_bucket_config(BUCKET, config_file)
                .await
                .expect("absent configuration")
                .is_none()
        );

        let mut metadata = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("load source metadata");
        match config_file {
            BUCKET_NOTIFICATION_CONFIG => metadata.notification_config_xml = RAW_SECRET.to_vec(),
            BUCKET_LIFECYCLE_CONFIG => metadata.lifecycle_config_xml = RAW_SECRET.to_vec(),
            BUCKET_TAGGING_CONFIG => metadata.tagging_config_xml = RAW_SECRET.to_vec(),
            _ => panic!("unexpected unreadable XML fixture"),
        }
        metadata
            .save_with_store(Arc::clone(&env.ecstore))
            .await
            .expect("persist raw configuration with a failed parse");
        crate::storage::storage_api::set_bucket_metadata(BUCKET.to_string(), metadata)
            .await
            .expect("publish unreadable XML fixture");

        let ordinary = ExportBucketMetadata {}
            .call(
                admin_request(Method::GET, Uri::from_static("/rustfs/admin/v3/export-bucket-metadata"), Vec::new()),
                Params::new(),
            )
            .await
            .expect_err("persisted invalid XML must not disappear from an ordinary backup");
        assert_eq!(ordinary.code(), &rustfs_s3_types::S3ErrorCode::InternalError);

        let diagnostic = ExportBucketMetadata {}
            .call(
                admin_request(
                    Method::GET,
                    Uri::from_static("/rustfs/admin/v3/export-bucket-metadata?diagnostic=true"),
                    Vec::new(),
                ),
                Params::new(),
            )
            .await
            .expect("diagnostic export must identify the omitted configuration");
        let (status, _headers, body) = diagnostic.into_parts();
        assert_eq!(status, StatusCode::OK);
        let bytes = body.collect().await.expect("read diagnostic archive").to_bytes();
        let mut archive = ZipArchive::new(Cursor::new(&bytes)).expect("open diagnostic archive");
        let mut files = HashMap::new();
        for index in 0..archive.len() {
            let mut file = archive.by_index(index).expect("read diagnostic entry");
            let mut content = Vec::new();
            file.read_to_end(&mut content).expect("read diagnostic config");
            assert!(!content.windows(RAW_SECRET.len()).any(|window| window == RAW_SECRET));
            files.insert(file.name().expect("diagnostic entry name").into_owned(), content);
        }
        assert!(!files.contains_key(&format!("_diagnostic/{BUCKET}/{config_file}")));
        assert_eq!(files[&format!("_diagnostic/{BUCKET}/{BUCKET_VERSIONING_CONFIG}")], VERSIONING_XML);
        let manifest: serde_json::Value =
            serde_json::from_slice(&files[DIAGNOSTIC_EXPORT_MANIFEST]).expect("decode diagnostic manifest");
        assert_eq!(
            manifest,
            serde_json::json!({
                "version": 1,
                "mode": "diagnostic",
                "complete": false,
                "errors": [{ "bucket": BUCKET, "config": config_file, "code": "configuration_unavailable" }],
            })
        );
        assert_eq!(
            persisted_xml(
                &metadata_sys::get_config_from_disk(BUCKET)
                    .await
                    .expect("read unchanged source"),
                config_file
            ),
            RAW_SECRET
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unreadable_notification_xml_fails_backup_and_is_named_in_diagnostics() {
        assert_unreadable_xml_export_is_explicit(BUCKET_NOTIFICATION_CONFIG).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unreadable_lifecycle_xml_fails_backup_and_is_named_in_diagnostics() {
        assert_unreadable_xml_export_is_explicit(BUCKET_LIFECYCLE_CONFIG).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn unreadable_tagging_xml_fails_backup_and_is_named_in_diagnostics() {
        assert_unreadable_xml_export_is_explicit(BUCKET_TAGGING_CONFIG).await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn diagnostic_export_isolated_errors_and_import_recovers_unreadable_targets() {
        const HEALTHY: &str = "diagnostic-healthy";
        const UNREADABLE: &str = "diagnostic-unreadable";
        const REPLACEMENT_TARGETS: &[u8] = br#"{"targets":[]}"#;
        const SECRET: &str = "diagnostic-must-not-expose-this-secret";

        let _ = rustfs_credentials::init_global_action_credentials(
            Some(ROOT_ACCESS_KEY.to_string()),
            Some(ROOT_SECRET_KEY.to_string()),
        );
        let temp = tempfile::tempdir().expect("create diagnostic export test root");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp.path())
            .disk_count(1)
            .build()
            .await;
        env.make_bucket(HEALTHY, false).await;
        env.make_bucket(UNREADABLE, false).await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");
        publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        )));
        metadata_sys::update(HEALTHY, BUCKET_VERSIONING_CONFIG, VERSIONING_XML.to_vec())
            .await
            .expect("seed healthy bucket config");

        let minio_blob = hex_simd::decode_to_vec(
            include_str!("../../../../crates/ecstore/tests/fixtures/minio/bucket_metadata.blob.hex").trim(),
        )
        .expect("decode real MinIO metadata fixture");
        let minio_metadata = BucketMetadata::unmarshal(&minio_blob[4..]).expect("read MinIO metadata fixture");
        let targets_array = format!(r#"[{{"credentials":{{"secretKey":"{SECRET}"}}}}]"#).into_bytes();
        for unreadable_targets in [targets_array, minio_metadata.bucket_targets_config_json] {
            let mut metadata = metadata_sys::get_config_from_disk(UNREADABLE)
                .await
                .expect("load bucket before simulating MinIO targets");
            let incarnation = metadata.bucket_incarnation_id;
            metadata.bucket_targets_config_json = unreadable_targets.clone();
            metadata
                .save_with_store(Arc::clone(&env.ecstore))
                .await
                .expect("persist unreadable targets fixture");
            crate::storage::storage_api::set_bucket_metadata(UNREADABLE.to_string(), metadata)
                .await
                .expect("publish unreadable targets fixture");
            assert!(metadata_sys::get_bucket_targets_config(UNREADABLE).await.is_err());

            let ordinary = ExportBucketMetadata {}
                .call(
                    admin_request(Method::GET, Uri::from_static("/rustfs/admin/v3/export-bucket-metadata"), Vec::new()),
                    Params::new(),
                )
                .await
                .expect_err("an ordinary backup must fail rather than omit an unreadable configuration");
            assert_eq!(*ordinary.code(), rustfs_s3_types::S3ErrorCode::InternalError);
            assert!(
                ordinary
                    .message()
                    .is_some_and(|message| message.contains(BUCKET_TARGETS_FILE))
            );

            let response = ExportBucketMetadata {}
                .call(
                    admin_request(
                        Method::GET,
                        Uri::from_static("/rustfs/admin/v3/export-bucket-metadata?diagnostic=true"),
                        Vec::new(),
                    ),
                    Params::new(),
                )
                .await
                .expect("one unreadable bucket must not abort diagnostic export");
            let (status, headers, body) = response.into_parts();
            assert_eq!(status, StatusCode::OK);
            assert_eq!(headers["x-rustfs-bucket-metadata-export"], "diagnostic");
            assert_eq!(headers[CONTENT_DISPOSITION], "attachment; filename=bucket-meta-diagnostic.zip");
            let bytes = body.collect().await.expect("read diagnostic archive").to_bytes();
            let mut archive = ZipArchive::new(Cursor::new(&bytes)).expect("open diagnostic archive");
            let mut files = HashMap::new();
            for index in 0..archive.len() {
                let mut file = archive.by_index(index).expect("read diagnostic entry");
                let mut content = Vec::new();
                file.read_to_end(&mut content).expect("read diagnostic config");
                assert!(!content.windows(SECRET.len()).any(|window| window == SECRET.as_bytes()));
                let file_path = file.name().expect("diagnostic entry name").into_owned();
                assert!(file_path == DIAGNOSTIC_EXPORT_MANIFEST || file_path.starts_with("_diagnostic/"));
                files.insert(file_path, content);
            }
            assert_eq!(files[&format!("_diagnostic/{HEALTHY}/{BUCKET_VERSIONING_CONFIG}")], VERSIONING_XML);
            assert!(files.contains_key(&format!("_diagnostic/{UNREADABLE}/{BUCKET_VERSIONING_CONFIG}")));
            assert!(!files.contains_key(&format!("_diagnostic/{UNREADABLE}/{BUCKET_TARGETS_FILE}")));
            let manifest: serde_json::Value =
                serde_json::from_slice(&files[DIAGNOSTIC_EXPORT_MANIFEST]).expect("decode diagnostic manifest");
            assert_eq!(
                manifest,
                serde_json::json!({
                    "version": 1,
                    "mode": "diagnostic",
                    "complete": false,
                    "errors": [{ "bucket": UNREADABLE, "config": BUCKET_TARGETS_FILE, "code": "configuration_unavailable" }],
                })
            );

            let error = ImportBucketMetadata {}
                .call(
                    admin_request(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-bucket-metadata"), bytes.to_vec()),
                    Params::new(),
                )
                .await
                .expect_err("diagnostic exports are never backups");
            assert_eq!(*error.code(), rustfs_s3_types::S3ErrorCode::InvalidRequest);
            assert_eq!(
                metadata_sys::get_config_from_disk(UNREADABLE)
                    .await
                    .expect("load rejected import state")
                    .bucket_targets_config_json,
                unreadable_targets
            );

            import_archive(zip_with_entries(UNREADABLE, &[(BUCKET_TARGETS_FILE, REPLACEMENT_TARGETS)])).await;
            let recovered = metadata_sys::get_config_from_disk(UNREADABLE)
                .await
                .expect("read recovered targets from disk");
            assert_eq!(recovered.bucket_incarnation_id, incarnation);
            assert_eq!(recovered.bucket_targets_config_json, REPLACEMENT_TARGETS);
            assert!(
                metadata_sys::get_bucket_targets_config(UNREADABLE)
                    .await
                    .expect("existing import API must recover targets readers")
                    .is_empty()
            );
        }

        // Diagnostic and historical partial-export markers may come last.
        // Neither may allow an earlier configuration write or bucket creation.
        for marker in [
            DIAGNOSTIC_EXPORT_MANIFEST.to_string(),
            DIAGNOSTIC_EXPORT_PREFIX.to_string(),
            format!("{DIAGNOSTIC_EXPORT_PREFIX}/bucket/config"),
            format!("diagnostic-never-created/{EXPORT_UNREADABLE_MANIFEST}"),
        ] {
            let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
            writer
                .start_file(format!("{HEALTHY}/{BUCKET_VERSIONING_CONFIG}"), SimpleFileOptions::default())
                .expect("start ordinary config before rejected marker");
            writer
                .write_all(b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>")
                .expect("write ordinary config before rejected marker");
            writer
                .start_file(
                    format!("diagnostic-never-created/{BUCKET_VERSIONING_CONFIG}"),
                    SimpleFileOptions::default(),
                )
                .expect("start a nonexistent bucket config before rejected marker");
            writer.write_all(VERSIONING_XML).expect("write nonexistent bucket config");
            let marker_content = if marker.ends_with(EXPORT_UNREADABLE_MANIFEST) {
                serde_json::to_vec(&serde_json::json!({
                    "bucket": "diagnostic-never-created",
                    "unreadable": [
                        { "config": BUCKET_TARGETS_FILE, "error": "targets could not be read" },
                        { "config": OBJECT_LOCK_CONFIG, "error": "object lock could not be read" },
                    ],
                }))
                .expect("encode historical partial-export marker")
            } else {
                b"not json".to_vec()
            };
            writer
                .start_file(marker, SimpleFileOptions::default())
                .expect("start rejected marker");
            writer.write_all(&marker_content).expect("write rejected marker");
            let error = ImportBucketMetadata {}
                .call(
                    admin_request(
                        Method::PUT,
                        Uri::from_static("/rustfs/admin/v3/import-bucket-metadata"),
                        writer.finish().expect("finish marked archive").into_inner(),
                    ),
                    Params::new(),
                )
                .await
                .expect_err("non-restorable archive preflight must reject before any config write");
            assert_eq!(*error.code(), rustfs_s3_types::S3ErrorCode::InvalidRequest);
            assert_eq!(
                metadata_sys::get_config_from_disk(HEALTHY)
                    .await
                    .expect("read healthy config after rejected import")
                    .versioning_config_xml,
                VERSIONING_XML
            );
            assert!(
                env.ecstore
                    .get_bucket_info("diagnostic-never-created", &BucketOptions::default())
                    .await
                    .is_err(),
                "non-restorable archive preflight must reject before bucket creation"
            );
        }

        let response = ExportBucketMetadata {}
            .call(
                admin_request(
                    Method::GET,
                    Uri::from_static("/rustfs/admin/v3/export-bucket-metadata?diagnostic=true"),
                    Vec::new(),
                ),
                Params::new(),
            )
            .await
            .expect("diagnostic export after recovery");
        let (_status, _headers, body) = response.into_parts();
        let bytes = body.collect().await.expect("read complete diagnostic archive").to_bytes();
        let mut archive = ZipArchive::new(Cursor::new(&bytes)).expect("open complete diagnostic archive");
        let manifest: serde_json::Value = serde_json::from_reader(
            archive
                .by_name(DIAGNOSTIC_EXPORT_MANIFEST)
                .expect("complete diagnostic manifest"),
        )
        .expect("parse complete diagnostic manifest");
        assert_eq!(manifest["complete"], true);
        let error = ImportBucketMetadata {}
            .call(
                admin_request(Method::PUT, Uri::from_static("/rustfs/admin/v3/import-bucket-metadata"), bytes.to_vec()),
                Params::new(),
            )
            .await
            .expect_err("complete diagnostics must still reject import");
        assert_eq!(*error.code(), rustfs_s3_types::S3ErrorCode::InvalidRequest);

        let response = ExportBucketMetadata {}
            .call(
                admin_request(Method::GET, Uri::from_static("/rustfs/admin/v3/export-bucket-metadata"), Vec::new()),
                Params::new(),
            )
            .await
            .expect("ordinary cluster export must work after API recovery");
        let (_status, headers, body) = response.into_parts();
        assert!(!headers.contains_key("x-rustfs-bucket-metadata-export"));
        assert_eq!(headers[CONTENT_DISPOSITION], "attachment; filename=bucket-meta.zip");
        let bytes = body.collect().await.expect("read ordinary archive").to_bytes();
        let mut archive = ZipArchive::new(Cursor::new(bytes)).expect("open ordinary archive");
        assert!(archive.by_name(DIAGNOSTIC_EXPORT_MANIFEST).is_err());
        assert!(archive.by_name(&format!("{HEALTHY}/{BUCKET_VERSIONING_CONFIG}")).is_ok());
        assert!(archive.by_name(&format!("{UNREADABLE}/{BUCKET_TARGETS_FILE}")).is_ok());
        assert!(
            archive
                .by_name(&format!("{UNREADABLE}/{EXPORT_UNREADABLE_MANIFEST}"))
                .is_err(),
            "ordinary backups must never contain partial-export markers"
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn g_zip_001_002_003_use_real_admin_archive_and_persistence_paths() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some(ROOT_ACCESS_KEY.to_string()),
            Some(ROOT_SECRET_KEY.to_string()),
        );
        let temp = tempfile::tempdir().expect("create bucket metadata backup test root");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp.path())
            .disk_count(1)
            .build()
            .await;
        env.make_bucket(BUCKET, false).await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");
        publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        )));

        let corrupt_error = ImportBucketMetadata {}
            .call(
                admin_request(
                    Method::PUT,
                    Uri::from_static("/rustfs/admin/v3/import-bucket-metadata"),
                    b"not a zip archive".to_vec(),
                ),
                Params::new(),
            )
            .await
            .expect_err("a corrupt compatibility archive must be rejected");
        assert_eq!(*corrupt_error.code(), rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert!(
            corrupt_error
                .message()
                .is_some_and(|message| message.contains("failed to read import archive")),
            "corrupt archive returned the wrong error: {corrupt_error:?}"
        );

        let fixtures = persisted_xml_fixtures();
        import_archive(zip_with_entries(BUCKET, &fixtures)).await;
        let imported = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("old archive must persist bucket metadata");
        for (config_file, payload) in fixtures {
            if config_file == BUCKET_LIFECYCLE_CONFIG {
                assert_imported_lifecycle(&imported, payload);
                continue;
            }
            assert_eq!(persisted_xml(&imported, config_file), payload, "g-zip-001 changed {config_file} bytes");
        }
        import_archive(zip_with_entries(BUCKET, &[(BUCKET_REPLICATION_CONFIG, b"not xml")])).await;
        let after_rejected_payload = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("rejected payload must leave persisted metadata readable");
        assert_eq!(
            after_rejected_payload.replication_config_xml, OLD_REPLICATION_XML,
            "a rejected archive payload must not replace persisted bytes"
        );

        let (validated_replication, _) = metadata_sys::get_replication_config(BUCKET)
            .await
            .expect("load the revision validated before export");
        checked_raw_xml(
            &validated_replication,
            DIFFERENT_REPLICATION_XML.to_vec(),
            deserialize::<PersistedReplicationConfiguration>,
        )
        .expect_err("a different valid revision must not be exported after validating the old revision");
        checked_raw_xml(
            &validated_replication,
            b"not xml".to_vec(),
            deserialize::<PersistedReplicationConfiguration>,
        )
        .expect_err("an invalid raw revision must not be exported after validating the old revision");
        let matching_raw = checked_raw_xml(
            &validated_replication,
            OLD_REPLICATION_XML.to_vec(),
            deserialize::<PersistedReplicationConfiguration>,
        )
        .expect("the exact validated raw revision must remain exportable");
        assert_eq!(matching_raw, OLD_REPLICATION_XML);
        let default_versioning = VersioningConfiguration::default();
        assert!(
            !checked_versioning_xml(&default_versioning, Vec::new())
                .expect("empty persisted versioning keeps the existing default fallback")
                .is_empty()
        );
        let enabled_versioning: VersioningConfiguration = deserialize(VERSIONING_XML).expect("parse enabled versioning fixture");
        checked_versioning_xml(&enabled_versioning, Vec::new())
            .expect_err("an empty raw revision must not export a previously validated enabled revision");

        let export_response = ExportBucketMetadata {}
            .call(
                admin_request(
                    Method::GET,
                    format!("/rustfs/admin/v3/export-bucket-metadata?bucket={BUCKET}")
                        .parse()
                        .expect("export URI"),
                    Vec::new(),
                ),
                Params::new(),
            )
            .await
            .expect("root admin must export persisted bucket metadata");
        let (status, _headers, body) = export_response.into_parts();
        assert_eq!(status, StatusCode::OK);
        let exported_archive = body.collect().await.expect("read exported archive body").to_bytes().to_vec();
        let mut archive = ZipArchive::new(Cursor::new(&exported_archive)).expect("open exported archive");
        for (config_file, _) in persisted_xml_fixtures() {
            let payload = persisted_xml(&imported, config_file);
            let mut exported_payload = Vec::new();
            archive
                .by_name(&format!("{BUCKET}/{config_file}"))
                .unwrap_or_else(|_| panic!("exported archive must contain {config_file}"))
                .read_to_end(&mut exported_payload)
                .unwrap_or_else(|_| panic!("read exported {config_file}"));
            assert_eq!(exported_payload, payload, "g-zip-003 export must preserve {config_file} byte-for-byte");
        }
        drop(archive);

        metadata_sys::update(BUCKET, BUCKET_REPLICATION_CONFIG, DIFFERENT_REPLICATION_XML.to_vec())
            .await
            .expect("replace persisted config before rollback import");
        import_archive(exported_archive).await;
        let restored = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("new archive must persist through old import");
        for (config_file, payload) in persisted_xml_fixtures() {
            if config_file == BUCKET_LIFECYCLE_CONFIG {
                assert_imported_lifecycle(&restored, payload);
                continue;
            }
            assert_eq!(
                persisted_xml(&restored, config_file),
                payload,
                "g-zip-002 rollback import did not restore {config_file}"
            );
        }
        let _: PersistedReplicationConfiguration =
            deserialize(&restored.replication_config_xml).expect("old parser must read the newly exported archive payload");

        // The array-shaped compatibility fixture is unreadable as targets.
        // A backup must not claim success after silently omitting that setting.
        env.make_bucket(UNREADABLE_BUCKET, false).await;
        metadata_sys::update(UNREADABLE_BUCKET, BUCKET_TARGETS_FILE, MINIO_ARRAY_TARGETS.to_vec())
            .await
            .expect("persist the array-shaped targets blob");
        metadata_sys::get_bucket_targets_config(UNREADABLE_BUCKET)
            .await
            .expect_err("an array-shaped targets blob must read as unreadable, not as an empty set");

        let cluster_export = ExportBucketMetadata {}
            .call(
                admin_request(Method::GET, Uri::from_static("/rustfs/admin/v3/export-bucket-metadata"), Vec::new()),
                Params::new(),
            )
            .await
            .expect_err("one unreadable configuration must fail the ordinary whole-cluster backup");
        assert_eq!(*cluster_export.code(), rustfs_s3_types::S3ErrorCode::InternalError);
        assert_eq!(
            metadata_sys::get_config_from_disk(UNREADABLE_BUCKET)
                .await
                .expect("failed export must leave targets untouched")
                .bucket_targets_config_json,
            MINIO_ARRAY_TARGETS
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn import_rejects_query_parameters_before_mutation() {
        const NEW_BUCKET: &str = "query-param-never-created";
        const SUSPENDED_VERSIONING_XML: &[u8] =
            b"<VersioningConfiguration>\n<Status>Suspended</Status>\n</VersioningConfiguration>";

        let _ = rustfs_credentials::init_global_action_credentials(
            Some(ROOT_ACCESS_KEY.to_string()),
            Some(ROOT_SECRET_KEY.to_string()),
        );
        let temp = tempfile::tempdir().expect("create query-parameter import test root");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp.path())
            .disk_count(1)
            .build()
            .await;
        env.make_bucket(BUCKET, false).await;
        rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
            .await
            .expect("build test IAM");
        publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        )));
        metadata_sys::update(BUCKET, BUCKET_VERSIONING_CONFIG, VERSIONING_XML.to_vec())
            .await
            .expect("seed existing bucket config");

        let mut writer = ZipWriter::new(Cursor::new(Vec::new()));
        for (bucket, payload) in [(BUCKET, SUSPENDED_VERSIONING_XML), (NEW_BUCKET, VERSIONING_XML)] {
            writer
                .start_file(format!("{bucket}/{BUCKET_VERSIONING_CONFIG}"), SimpleFileOptions::default())
                .expect("start query-parameter archive entry");
            writer.write_all(payload).expect("write query-parameter archive entry");
        }
        let archive = writer.finish().expect("finish query-parameter archive").into_inner();

        for query in [
            "bucket=query-param-never-created",
            "diagnostic=true",
            "bucket=&bucket=",
            "bucket=&diagnostic=true",
        ] {
            let uri: Uri = format!("/rustfs/admin/v3/import-bucket-metadata?{query}")
                .parse()
                .expect("query-parameter import URI");
            let error = ImportBucketMetadata {}
                .call(admin_request(Method::PUT, uri, archive.clone()), Params::new())
                .await
                .expect_err("bucket metadata import must reject query parameters");
            assert_eq!(
                *error.code(),
                rustfs_s3_types::S3ErrorCode::InvalidArgument,
                "unexpected error for ?{query}: {error:?}"
            );
            assert!(
                error
                    .message()
                    .is_some_and(|message| message.contains("does not accept query parameters")),
                "unexpected message for ?{query}: {error:?}"
            );
            assert_eq!(
                metadata_sys::get_config_from_disk(BUCKET)
                    .await
                    .expect("read existing bucket after rejected import")
                    .versioning_config_xml,
                VERSIONING_XML,
                "rejected query import must not mutate existing buckets"
            );
            assert!(
                env.ecstore
                    .get_bucket_info(NEW_BUCKET, &BucketOptions::default())
                    .await
                    .is_err(),
                "rejected query import must not create buckets"
            );
        }

        let mut existing_writer = ZipWriter::new(Cursor::new(Vec::new()));
        existing_writer
            .start_file(format!("{BUCKET}/{BUCKET_VERSIONING_CONFIG}"), SimpleFileOptions::default())
            .expect("start existing-bucket archive entry");
        existing_writer
            .write_all(SUSPENDED_VERSIONING_XML)
            .expect("write existing-bucket archive entry");
        let existing_archive = existing_writer.finish().expect("finish existing-bucket archive").into_inner();
        let empty_selector_uri: Uri = "/rustfs/admin/v3/import-bucket-metadata?bucket="
            .parse()
            .expect("empty bucket selector import URI");
        ImportBucketMetadata {}
            .call(admin_request(Method::PUT, empty_selector_uri, existing_archive), Params::new())
            .await
            .expect("an empty bucket query selector must allow whole-cluster import");
        assert_eq!(
            metadata_sys::get_config_from_disk(BUCKET)
                .await
                .expect("read imported bucket")
                .versioning_config_xml,
            SUSPENDED_VERSIONING_XML,
            "the accepted empty bucket selector must apply the archive"
        );
    }

    /// The stored expiry rules came from a site whose clock is ahead, and the archive carries an old time. What the import
    /// stores and sends is later than both, or that site keeps its rules.
    #[tokio::test]
    #[serial_test::serial]
    async fn imported_expiry_rules_are_later_than_the_ones_that_they_replace() {
        use crate::site_replication::hooks::BUCKET_META_HOOK_CALLS;

        let (_temp, _env) = setup_backup_test_bucket().await;
        let rules_of = |at: OffsetDateTime| {
            let mut config: PersistedLifecycleConfiguration = deserialize(LIFECYCLE_XML).expect("rules");
            config.expiry_updated_at = Some(at.format(&time::format_description::well_known::Rfc3339).expect("time"));
            serialize(&config).expect("rules")
        };
        let now = OffsetDateTime::now_utc();
        let ahead = now + time::Duration::minutes(5);
        metadata_sys::update(BUCKET, BUCKET_LIFECYCLE_CONFIG, rules_of(ahead))
            .await
            .expect("rules of the site whose clock is ahead");

        let archived = rules_of(now - time::Duration::days(30));
        let calls = BUCKET_META_HOOK_CALLS
            .scope(std::cell::RefCell::default(), async {
                import_archive(zip_with_entries(BUCKET, &[(BUCKET_LIFECYCLE_CONFIG, archived.as_slice())])).await;
                BUCKET_META_HOOK_CALLS.with(std::cell::RefCell::take)
            })
            .await;

        let metadata = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("read after the import");
        assert_imported_lifecycle(&metadata, LIFECYCLE_XML);
        let stored: PersistedLifecycleConfiguration = deserialize(&metadata.lifecycle_config_xml).expect("stored rules");
        assert!(expiry_time(&stored) > ahead);
        let [call] = calls.as_slice() else { panic!("expected one item for the other sites") };
        assert_eq!(call.item.expiry_updated_at, Some(expiry_time(&stored)));
        let sent = call.item.expiry_lc_config.as_deref().expect("sent rules");
        assert_eq!(sent.as_bytes(), metadata.lifecycle_config_xml);
    }

    /// The other settings can have changed here or on another site since they were read. An import that writes them again
    /// makes the old values the newest ones, and the peers take them.
    #[tokio::test]
    #[serial_test::serial]
    async fn an_import_writes_only_the_settings_that_it_contains() {
        let (_temp, _env) = setup_backup_test_bucket().await;
        let policy = format!(
            r#"{{"Version":"2012-10-17","Statement":[{{"Effect":"Allow","Principal":"*","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::{BUCKET}/*"]}}]}}"#
        );
        for (config_file, stored) in [
            (BUCKET_POLICY_CONFIG, policy.as_bytes()),
            (BUCKET_SSECONFIG, SSE_XML),
            (BUCKET_TAGGING_CONFIG, b"<Tagging><TagSet></TagSet></Tagging>".as_slice()),
        ] {
            metadata_sys::update(BUCKET, config_file, stored.to_vec())
                .await
                .expect("setting before the import");
        }
        let before = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("read before the import");

        // One of the settings in the archive is unreadable, and the stored one stays as it is too.
        let archive = zip_with_entries(
            BUCKET,
            &[
                (BUCKET_TAGGING_CONFIG, TAGGING_XML),
                (BUCKET_SSECONFIG, b"unreadable".as_slice()),
            ],
        );
        import_archive(archive).await;

        let after = metadata_sys::get_config_from_disk(BUCKET)
            .await
            .expect("read after the import");
        assert_eq!(after.tagging_config_xml, TAGGING_XML);
        assert!(after.tagging_config_updated_at > before.tagging_config_updated_at);
        assert_eq!(after.policy_config_json, before.policy_config_json);
        assert_eq!(after.policy_config_updated_at, before.policy_config_updated_at);
        assert_eq!(after.encryption_config_xml, before.encryption_config_xml);
        assert_eq!(after.encryption_config_updated_at, before.encryption_config_updated_at);
    }
}

#[cfg(test)]
mod shared_gate_tests {
    use super::*;
    use http::Uri;
    use rustfs_s3_types::S3ErrorCode;

    fn credential_less_request(method: Method, uri: &'static str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(method, Uri::from_static(uri))
            .headers(HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::empty())
            .build()
    }

    async fn assert_missing_credentials(operation: &dyn Operation, method: Method, uri: &'static str) {
        let err = operation
            .call(credential_less_request(method, uri), Params::new())
            .await
            .expect_err("a bucket metadata admin request without credentials must fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("authentication required"));
    }

    /// The shared gate reports "get cred failed"; the per-handler pre-check keeps
    /// the message each endpoint has always returned (rustfs/backlog#1829).
    #[tokio::test]
    async fn bucket_metadata_handlers_keep_their_missing_credentials_response() {
        assert_missing_credentials(&ExportBucketMetadata {}, Method::GET, "/rustfs/admin/v3/export-bucket-metadata").await;
        assert_missing_credentials(&ImportBucketMetadata {}, Method::PUT, "/rustfs/admin/v3/import-bucket-metadata").await;
    }

    fn source_block<'a>(production: &'a str, marker: &str) -> &'a str {
        let block = production
            .split_once(marker)
            .unwrap_or_else(|| panic!("{marker} should exist"))
            .1;
        let end = ["\npub struct ", "\nfn ", "\n#[derive(", "\n#[cfg(test)]"]
            .into_iter()
            .filter_map(|boundary| block.find(boundary))
            .min()
            .unwrap_or(block.len());
        &block[..end]
    }

    #[test]
    fn bucket_metadata_handlers_scope_their_actions_to_the_imported_bucket() {
        let production = include_str!("bucket_meta.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");

        let export = source_block(production, "impl Operation for ExportBucketMetadata");
        assert_eq!(export.matches("authenticate_envelope_credentials_with_context(").count(), 1);
        assert_eq!(
            export
                .matches("authorize_authenticated_admin_envelope_with_context_and_scope(")
                .count(),
            2
        );
        assert_eq!(export.matches("Action::AdminAction(").count(), 1);
        assert!(export.contains("AdminAction::ExportBucketMetadataAction"));
        assert!(export.contains("AdminResourceScope::bucket(&query.bucket)"));
        assert!(export.contains("AdminResourceScope::bucket(&bucket.name)"));

        let import = source_block(production, "impl Operation for ImportBucketMetadata");
        assert_eq!(import.matches("authenticate_envelope_credentials_with_context(").count(), 1);
        assert_eq!(
            import
                .matches("authorize_authenticated_admin_envelope_with_context_and_scope(")
                .count(),
            1
        );
        assert_eq!(import.matches("Action::AdminAction(").count(), 1);
        assert!(import.contains("AdminAction::ImportBucketMetadataAction"));
        assert!(import.contains("AdminResourceScope::bucket(bucket)"));

        assert!(!production.contains("check_key_valid(get_session_token"));
    }
}
