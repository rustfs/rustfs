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

use super::{BucketVersioningSys, ReplicationStatusType, Result, StorageError};
use crate::storage::storage_api::options_consumer::contract::{object::HTTPPreconditions, range::HTTPRangeSpec};
use http::header::{IF_MATCH, IF_NONE_MATCH};
use http::{HeaderMap, HeaderValue};
use rustfs_utils::http::{
    AMZ_BUCKET_REPLICATION_STATUS, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP,
    SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE, SUFFIX_REPLICATION_SSEC_CRC, SUFFIX_SOURCE_DELETEMARKER, SUFFIX_SOURCE_ETAG,
    SUFFIX_SOURCE_MTIME, SUFFIX_SOURCE_PROXY_REQUEST, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP,
    SUFFIX_SOURCE_REPLICATION_REQUEST, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP,
    SUFFIX_SOURCE_REPLICATION_TAGGING_TIMESTAMP, SUFFIX_SOURCE_VERSION_ID, SUFFIX_TAGGING_TIMESTAMP, get_header,
    insert_header_map, insert_str, metadata_compat::starts_with_ignore_ascii_case,
};
use rustfs_utils::http::{AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, AMZ_OBJECT_LOCK_MODE_LOWER, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER};

use crate::auth::UNSIGNED_PAYLOAD;
use crate::auth::UNSIGNED_PAYLOAD_TRAILER;
use rustfs_policy::service_type::ServiceType;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::hash::EMPTY_STRING_SHA256_HASH;
use rustfs_utils::http::AMZ_CONTENT_SHA256;
use rustfs_utils::obj::{LEGACY_INTERNAL_METADATA_PREFIX, USER_METADATA_PREFIXES, s3_user_metadata_key};
use rustfs_utils::path::is_dir_object;
use std::collections::HashMap;
use tracing::error;
use uuid::Uuid;

use crate::auth::AuthType;
use crate::auth::get_request_auth_type_with_query;
use crate::auth::is_request_presigned_signature_v4_with_query;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::BucketMetadataSys;
use crate::storage::storage_api::ecstore_bucket::versioning::VersioningApi as _;
use crate::storage::storage_api::options_consumer::StorageObjectOptions as ObjectOptions;
use rustfs_gateway_types::persistence::PersistedVersioningConfiguration as VersioningConfiguration;

/// Test-only counter of versioning-config fetches, used to pin that batch
/// handlers resolve the configuration once per request, not once per key
/// (same counting pattern as MUST_REPLICATE_OBJECT_CALLS).
///
/// Blind spot: only fetches routed through [`bucket_versioning_config`] are
/// counted — handler code that calls `BucketVersioningSys` directly bypasses
/// this seam and its regression pins.
#[cfg(test)]
pub(crate) static VERSIONING_CONFIG_LOOKUPS: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);

#[cfg(test)]
type VersioningConfigTestHook = (String, std::sync::Arc<tokio::sync::Barrier>, std::sync::Arc<tokio::sync::Barrier>);

#[cfg(test)]
static VERSIONING_CONFIG_TEST_HOOK: std::sync::OnceLock<std::sync::Mutex<Option<VersioningConfigTestHook>>> =
    std::sync::OnceLock::new();

#[cfg(test)]
pub(crate) fn install_versioning_config_test_hook(
    bucket: String,
    entered: std::sync::Arc<tokio::sync::Barrier>,
    resume: std::sync::Arc<tokio::sync::Barrier>,
) {
    *VERSIONING_CONFIG_TEST_HOOK
        .get_or_init(|| std::sync::Mutex::new(None))
        .lock()
        .expect("versioning config test hook lock should not be poisoned") = Some((bucket, entered, resume));
}

#[cfg(test)]
async fn wait_for_versioning_config_test_hook(bucket: &str) {
    let hook = {
        let mut slot = VERSIONING_CONFIG_TEST_HOOK
            .get_or_init(|| std::sync::Mutex::new(None))
            .lock()
            .expect("versioning config test hook lock should not be poisoned");
        if slot.as_ref().is_some_and(|(expected_bucket, _, _)| expected_bucket == bucket) {
            slot.take()
        } else {
            None
        }
    };
    if let Some((_bucket, entered, resume)) = hook {
        entered.wait().await;
        resume.wait().await;
    }
}

/// Fetch the bucket's versioning configuration once so callers can derive
/// enabled/suspended state without repeated metadata-sys lookups per request.
pub(crate) async fn bucket_versioning_config(bucket: &str) -> VersioningConfiguration {
    #[cfg(test)]
    VERSIONING_CONFIG_LOOKUPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    #[cfg(test)]
    wait_for_versioning_config_test_hook(bucket).await;
    match BucketVersioningSys::get(bucket).await {
        Ok(cfg) => cfg,
        Err(err) => {
            tracing::warn!(
                bucket = %bucket,
                error = ?err,
                "failed to load bucket versioning configuration; using default configuration"
            );
            VersioningConfiguration::default()
        }
    }
}

/// Whether GET should skip per-shard bitrot verification. Read once: the env
/// flag is consulted on every GET and `std::env::var` takes a process-global
/// lock. In tests the env is read directly so `temp_env` overrides apply.
fn get_skip_verify_bitrot() -> bool {
    #[cfg(test)]
    {
        rustfs_utils::get_env_bool(
            rustfs_config::ENV_OBJECT_GET_SKIP_BITROT_VERIFY,
            rustfs_config::DEFAULT_OBJECT_GET_SKIP_BITROT_VERIFY,
        )
    }
    #[cfg(not(test))]
    {
        static CACHED: std::sync::OnceLock<bool> = std::sync::OnceLock::new();
        *CACHED.get_or_init(|| {
            rustfs_utils::get_env_bool(
                rustfs_config::ENV_OBJECT_GET_SKIP_BITROT_VERIFY,
                rustfs_config::DEFAULT_OBJECT_GET_SKIP_BITROT_VERIFY,
            )
        })
    }
}

/// Like [`bucket_versioning_config`], for laying out an object write or
/// delete: an unreadable stored configuration is refused in strict mode
/// instead of being read as unversioned (rustfs/backlog#1734).
async fn bucket_versioning_config_for_write(
    bucket: &str,
    metadata: Option<&BucketMetadataSys>,
) -> Result<VersioningConfiguration> {
    #[cfg(test)]
    VERSIONING_CONFIG_LOOKUPS.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    #[cfg(test)]
    wait_for_versioning_config_test_hook(bucket).await;
    match metadata {
        Some(metadata) => BucketVersioningSys::get_for_write_with_metadata(bucket, metadata).await,
        None => BucketVersioningSys::get_for_write(bucket).await,
    }
}

/// Creates options for deleting an object in a bucket.
pub async fn del_opts(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
) -> Result<ObjectOptions> {
    let versioning_cfg = bucket_versioning_config_for_write(bucket, None).await?;
    del_opts_with_versioning(bucket, object, vid, headers, metadata, &versioning_cfg, false)
}

const NIL_UUID_STR: &str = "00000000-0000-0000-0000-000000000000";

fn normalize_trimmed_version_id(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    log_invalid_del: bool,
) -> Result<Option<String>> {
    let Some(raw) = vid else {
        return Ok(None);
    };
    let trimmed = raw.trim();
    if trimmed.eq_ignore_ascii_case("null") {
        return Ok(Some(NIL_UUID_STR.to_owned()));
    }
    if trimmed != NIL_UUID_STR && Uuid::parse_str(trimmed).is_err() {
        if log_invalid_del {
            error!("del_opts: invalid version id: {} error: invalid UUID format", trimmed);
        }
        return Err(StorageError::InvalidVersionID(bucket.to_owned(), object.to_owned(), trimmed.to_owned()));
    }
    if trimmed.len() == raw.len() {
        Ok(Some(raw))
    } else {
        Ok(Some(trimmed.to_owned()))
    }
}

/// A replica may supply the identity of a new marker in the source header.
/// A query version, null slot or recursive delete retains version-delete authorization.
pub(crate) fn replica_delete_marker_create(query_version: Option<&str>, headers: &HeaderMap) -> bool {
    query_version.is_none()
        && get_header(headers, SUFFIX_SOURCE_DELETEMARKER).as_deref() == Some("true")
        && get_header(headers, SUFFIX_SOURCE_VERSION_ID)
            .and_then(|id| Uuid::parse_str(id.trim()).ok())
            .is_some_and(|id| !id.is_nil())
        && matches!(rustfs_utils::http::force_delete_header(headers), Ok(None | Some(false)))
}

/// Like [`del_opts`], but derives versioning state from an already-fetched
/// configuration so batch callers (DeleteObjects) resolve the bucket's
/// versioning once per request instead of once per key.
pub fn del_opts_with_versioning(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
    versioning_cfg: &VersioningConfiguration,
    replication_request_authorized: bool,
) -> Result<ObjectOptions> {
    let (versioned, version_suspended) = versioning_cfg.delete_state(object);

    let source_header_version = if vid.is_none() && replication_request_authorized {
        get_header(headers, SUFFIX_SOURCE_VERSION_ID).map(|s| s.into_owned())
    } else {
        None
    };
    let creates_marker = replication_request_authorized && replica_delete_marker_create(vid.as_deref(), headers);
    let vid = source_header_version.or(vid);
    let synthetic_version_id = is_dir_object(object) && vid.is_none();

    // Handle AWS S3 special case: "null" string represents null version ID
    // When VersionId='null' is specified, it means delete the object with null version ID
    let vid = normalize_trimmed_version_id(bucket, object, vid, true)?;

    let mut opts = if replication_request_authorized {
        put_opts_from_headers_with_replication_authorization(headers, metadata, replication_request_authorized)
    } else {
        get_default_opts(headers, metadata, false)
    }
    .map_err(|err| {
        error!("del_opts: invalid argument: {} error: {}", object, err);
        StorageError::InvalidArgument(bucket.to_owned(), object.to_owned(), err.to_string())
    })?;

    opts.delete_prefix = match rustfs_utils::http::force_delete_header(headers) {
        Ok(Some(true)) => true,
        Ok(_) => false,
        Err(_) => {
            return Err(StorageError::InvalidArgument(
                bucket.to_owned(),
                object.to_owned(),
                "invalid force-delete header".to_owned(),
            ));
        }
    };

    opts.version_id = synthetic_version_id.then(|| NIL_UUID_STR.to_owned()).or(vid);
    opts.synthetic_version_id = synthetic_version_id;
    opts.version_suspended = version_suspended;
    opts.versioned = versioned;

    opts.delete_marker = replication_request_authorized
        && get_header(headers, SUFFIX_SOURCE_DELETEMARKER)
            .map(|v| v.as_ref() == "true")
            .unwrap_or_default();
    opts.replica_delete_marker_create = creates_marker;

    fill_conditional_writes_opts_from_header(headers, &mut opts)?;

    Ok(opts)
}

/// Creates options for getting an object from a bucket.
pub async fn get_opts(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    part_num: Option<usize>,
    headers: &HeaderMap<HeaderValue>,
) -> Result<ObjectOptions> {
    let versioning_cfg = bucket_versioning_config(bucket).await;
    get_opts_with_versioning(bucket, object, vid, part_num, headers, &versioning_cfg)
}

/// Build read options from the same bucket revision used to authorize the request.
pub(crate) fn get_opts_with_versioning(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    part_num: Option<usize>,
    headers: &HeaderMap<HeaderValue>,
    versioning_cfg: &VersioningConfiguration,
) -> Result<ObjectOptions> {
    let versioned = versioning_cfg.prefix_enabled(object);
    let version_suspended = versioning_cfg.prefix_suspended(object);

    let vid = normalize_trimmed_version_id(bucket, object, vid, false)?;

    let mut opts = get_default_opts(headers, HashMap::new(), false)
        .map_err(|err| StorageError::InvalidArgument(bucket.to_owned(), object.to_owned(), err.to_string()))?;

    opts.version_id = {
        if vid.is_none() && is_dir_object(object) {
            Some(NIL_UUID_STR.to_owned())
        } else {
            vid
        }
    };

    opts.part_number = part_num;

    opts.version_suspended = version_suspended;
    opts.versioned = versioned;

    // Optionally skip per-shard bitrot hash verification on reads to save CPU.
    // Background scanner still performs full integrity checks asynchronously.
    opts.skip_verify_bitrot = get_skip_verify_bitrot();

    // Anti-loop markers for the replication read proxy
    // (`{x-rustfs-,x-minio-}source-proxy-request` header family).
    // MinIO semantics: the header being PRESENT at all (`ProxyHeaderSet`)
    // disables proxying, whatever its value — a peer's replication worker
    // sends "false" on its convergence HEADs so the receiver answers locally
    // instead of proxying the miss back (a proxied echo would fake
    // convergence and the object would never replicate). Deliberately not
    // gated on replication authorization: the header only disables proxying
    // (it grants nothing).
    let proxy_header = get_header(headers, SUFFIX_SOURCE_PROXY_REQUEST);
    opts.proxy_header_set = proxy_header.is_some();
    opts.proxy_request = proxy_header.map(|v| v.as_ref() == "true").unwrap_or_default();

    fill_conditional_writes_opts_from_header(headers, &mut opts)?;

    Ok(opts)
}

fn fill_conditional_writes_opts_from_header(headers: &HeaderMap<HeaderValue>, opts: &mut ObjectOptions) -> std::io::Result<()> {
    let if_none_match = conditional_etag_header(headers, IF_NONE_MATCH, "If-None-Match")?;
    let if_match = conditional_etag_header(headers, IF_MATCH, "If-Match")?;

    if if_none_match.is_some() || if_match.is_some() {
        opts.http_preconditions = Some(HTTPPreconditions {
            if_match,
            if_none_match,
            ..Default::default()
        });
    }

    Ok(())
}

fn conditional_etag_header(
    headers: &HeaderMap<HeaderValue>,
    name: http::header::HeaderName,
    display_name: &str,
) -> std::io::Result<Option<String>> {
    let Some(value) = headers.get(name) else {
        return Ok(None);
    };

    let value = value
        .to_str()
        .map_err(|_| std::io::Error::other(format!("Invalid {display_name} header")))?
        .trim();

    if value.is_empty() {
        Ok(None)
    } else {
        Ok(Some(value.to_owned()))
    }
}

/// Creates options for putting an object in a bucket.
pub async fn put_opts(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
) -> Result<ObjectOptions> {
    put_opts_with_replication_authorization(bucket, object, vid, headers, metadata, false).await
}

/// Resolve the version addressed by a write before evaluating version-scoped policy.
/// Query parameters take precedence over compatible replication headers.
pub(crate) fn destination_version_id(vid: Option<&str>, headers: &HeaderMap<HeaderValue>) -> Option<String> {
    let header = get_header(headers, SUFFIX_SOURCE_VERSION_ID);
    let value = vid.or(header.as_deref())?.trim();
    if value.eq_ignore_ascii_case("null") {
        return Some("null".to_owned());
    }
    Some(match Uuid::parse_str(value) {
        Ok(id) if id.is_nil() => "null".to_owned(),
        Ok(id) => id.to_string(),
        Err(_) => value.to_owned(),
    })
}

pub async fn put_opts_with_replication_authorization(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
    replication_request_authorized: bool,
) -> Result<ObjectOptions> {
    put_opts_with_bucket_metadata(bucket, object, vid, headers, metadata, replication_request_authorized, None).await
}

pub(crate) async fn put_opts_with_bucket_metadata(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
    replication_request_authorized: bool,
    bucket_metadata: Option<&BucketMetadataSys>,
) -> Result<ObjectOptions> {
    if vid.is_some() && !replication_request_authorized {
        return Err(StorageError::InvalidArgument(
            bucket.to_owned(),
            object.to_owned(),
            "A destination versionId requires replication authorization".to_owned(),
        ));
    }
    let versioning_cfg = bucket_versioning_config_for_write(bucket, bucket_metadata).await?;
    let versioned = versioning_cfg.prefix_enabled(object);
    let version_suspended = versioning_cfg.prefix_suspended(object);

    let vid = if replication_request_authorized {
        destination_version_id(vid.as_deref(), headers)
    } else {
        vid
    };

    // The S3 API addresses the null version as the literal "null"
    // (MinIO-compatible replication senders, including RustFS itself, put it
    // in the versionId query); normalize it to the internal nil-UUID
    // representation exactly like get_opts / del_opts do.
    let vid = normalize_trimmed_version_id(bucket, object, vid, false)?;

    let mut opts = put_opts_from_headers_with_replication_authorization(headers, metadata, replication_request_authorized)
        .map_err(|err| StorageError::InvalidArgument(bucket.to_owned(), object.to_owned(), err.to_string()))?;

    opts.version_id = {
        if vid.is_none() && is_dir_object(object) {
            Some(NIL_UUID_STR.to_owned())
        } else {
            vid
        }
    };
    opts.version_suspended = version_suspended;
    opts.versioned = versioned;

    fill_conditional_writes_opts_from_header(headers, &mut opts)?;

    Ok(opts)
}

pub fn get_complete_multipart_upload_opts(headers: &HeaderMap<HeaderValue>) -> std::io::Result<ObjectOptions> {
    get_complete_multipart_upload_opts_with_replication_authorization(headers, false)
}

pub fn get_complete_multipart_upload_opts_with_replication_authorization(
    headers: &HeaderMap<HeaderValue>,
    replication_request_authorized: bool,
) -> std::io::Result<ObjectOptions> {
    let mut user_defined = HashMap::new();

    let mut replication_request = false;
    let mut mod_time = None;
    let mut preserve_etag = None;
    if replication_request_authorized && get_header(headers, SUFFIX_SOURCE_REPLICATION_REQUEST).as_deref() == Some("true") {
        replication_request = true;
        mod_time = replication_source_mtime(headers);
        preserve_etag = replication_source_etag(headers)?;
        if let Some(actual_size_str) = get_header(headers, SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE) {
            rustfs_utils::http::insert_str(
                &mut user_defined,
                rustfs_utils::http::SUFFIX_ACTUAL_OBJECT_SIZE_CAP,
                actual_size_str.into_owned(),
            );
        } else {
            tracing::warn!("Failed to get or parse replication actual object size header (x-rustfs-* or x-minio-*)");
        }
    }

    if replication_request_authorized && let Some(v) = get_header(headers, SUFFIX_REPLICATION_SSEC_CRC) {
        insert_header_map(&mut user_defined, SUFFIX_REPLICATION_SSEC_CRC, v.into_owned());
    }

    let mut opts = ObjectOptions {
        want_checksum: rustfs_rio::get_content_checksum(headers)?,
        user_defined,
        replication_request,
        mod_time,
        preserve_etag,
        ..Default::default()
    };
    if replication_request {
        apply_replication_timestamps_from_headers(headers, &mut opts);
    }
    apply_replica_status_from_headers(headers, &mut opts, replication_request_authorized);

    fill_conditional_writes_opts_from_header(headers, &mut opts)?;
    Ok(opts)
}

/// Creates options for copying an object in a bucket.
pub async fn copy_dst_opts(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
) -> Result<ObjectOptions> {
    copy_dst_opts_with_replication_authorization(bucket, object, vid, headers, metadata, false).await
}

pub async fn copy_dst_opts_with_replication_authorization(
    bucket: &str,
    object: &str,
    vid: Option<String>,
    headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
    replication_request_authorized: bool,
) -> Result<ObjectOptions> {
    put_opts_with_replication_authorization(bucket, object, vid, headers, metadata, replication_request_authorized).await
}

pub fn copy_src_opts(_bucket: &str, _object: &str, headers: &HeaderMap<HeaderValue>) -> Result<ObjectOptions> {
    get_default_opts(headers, HashMap::new(), false)
}

pub fn put_opts_from_headers(headers: &HeaderMap<HeaderValue>, metadata: HashMap<String, String>) -> Result<ObjectOptions> {
    put_opts_from_headers_with_replication_authorization(headers, metadata, false)
}

pub(crate) fn has_replication_retention_update(headers: &HeaderMap<HeaderValue>, replication_request_authorized: bool) -> bool {
    replication_request_authorized
        && get_header(headers, SUFFIX_SOURCE_REPLICATION_REQUEST).as_deref() == Some("true")
        && replication_timestamp_header(headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP).is_some()
}

fn has_valid_replicated_ssec_metadata(restored: &HashMap<String, String>) -> bool {
    restored
        .get(rustfs_utils::http::SSEC_ALGORITHM_HEADER)
        .is_some_and(|value| value == rustfs_utils::http::AMZ_ENCRYPTION_AES)
        && restored
            .get(rustfs_utils::http::SSEC_KEY_MD5_HEADER)
            .is_some_and(|value| !value.trim().is_empty())
}

pub fn put_opts_from_headers_with_replication_authorization(
    headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
    replication_request_authorized: bool,
) -> Result<ObjectOptions> {
    let mut opts = get_default_opts(headers, metadata, false)?;
    apply_replica_status_from_headers(headers, &mut opts, replication_request_authorized);
    if replication_request_authorized && get_header(headers, SUFFIX_SOURCE_REPLICATION_REQUEST).as_deref() == Some("true") {
        opts.replication_request = true;
        opts.mod_time = replication_source_mtime(headers);
        opts.preserve_etag = replication_source_etag(headers)?;
        // SSE-C ciphertext passthrough: restore the stored encryption metadata
        // from the transport headers and mark the body as already encrypted so
        // the write path stores it verbatim. Require valid SSE-C metadata
        // (algorithm + key MD5) so partial transport headers cannot mark an
        // unencrypted object as ciphertext passthrough or compressed.
        if let Some(restored) = rustfs_utils::http::ssec_transport_to_stored_metadata(headers) {
            if !has_valid_replicated_ssec_metadata(&restored) {
                return Err(StorageError::InvalidArgument(
                    String::new(),
                    String::new(),
                    "Incomplete replicated SSE-C metadata".to_string(),
                ));
            }
            if restored
                .get(rustfs_utils::http::object_encryption_keys::SSEC_ORIGINAL_SIZE_HEADER)
                .is_some_and(|value| !value.parse::<i64>().is_ok_and(|size| size >= 0))
            {
                return Err(StorageError::InvalidArgument(
                    String::new(),
                    String::new(),
                    "Invalid replicated SSE-C original size".to_string(),
                ));
            }
            opts.user_defined.extend(restored);
            opts.preserve_ciphertext = true;
            // A compressed passthrough object restores its compression
            // layout as well, so the replica decompresses after decrypting
            // (backlog#2363). Reject unreadable layouts before persisting them.
            if let Some(scheme) = get_header(headers, rustfs_utils::http::SUFFIX_REPLICATION_COMPRESSION) {
                super::storage_api::options_consumer::validate_compression_scheme(&scheme).map_err(|_| {
                    StorageError::InvalidArgument(
                        String::new(),
                        String::new(),
                        "Unsupported replicated compression scheme".to_string(),
                    )
                })?;
                rustfs_utils::http::insert_str(
                    &mut opts.user_defined,
                    rustfs_utils::http::SUFFIX_COMPRESSION,
                    scheme.into_owned(),
                );
                if let Some(actual_size) = get_header(headers, rustfs_utils::http::SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE) {
                    if !actual_size.parse::<i64>().is_ok_and(|size| size >= 0) {
                        return Err(StorageError::InvalidArgument(
                            String::new(),
                            String::new(),
                            "Invalid replicated compression size".to_string(),
                        ));
                    }
                    rustfs_utils::http::insert_str(
                        &mut opts.user_defined,
                        rustfs_utils::http::SUFFIX_ACTUAL_SIZE,
                        actual_size.into_owned(),
                    );
                }
            }
        }
        if let Some(crc) = get_header(headers, SUFFIX_REPLICATION_SSEC_CRC) {
            insert_header_map(&mut opts.user_defined, SUFFIX_REPLICATION_SSEC_CRC, crc.into_owned());
        }
        apply_replication_timestamps_from_headers(headers, &mut opts);
    }
    Ok(opts)
}

/// Replicas must keep the source object's ETag: managed-SSE replication
/// re-encrypts on the target, so a recomputed ETag would differ from the
/// source and every HEAD comparison would re-schedule the object forever.
fn replication_source_etag(headers: &HeaderMap<HeaderValue>) -> std::io::Result<Option<String>> {
    let Some(value) = get_header(headers, SUFFIX_SOURCE_ETAG) else {
        return Ok(None);
    };
    let value = value.trim();
    let value = value
        .strip_prefix('"')
        .and_then(|value| value.strip_suffix('"'))
        .unwrap_or(value);
    if value
        .bytes()
        .any(|byte| !byte.is_ascii_graphic() || matches!(byte, b'"' | b'<' | b'>' | b'&'))
    {
        return Err(std::io::Error::new(std::io::ErrorKind::InvalidInput, "Invalid replication source ETag"));
    }
    Ok((!value.is_empty()).then(|| value.to_string()))
}

fn replication_source_mtime(headers: &HeaderMap<HeaderValue>) -> Option<time::OffsetDateTime> {
    let value = get_header(headers, SUFFIX_SOURCE_MTIME)?;
    let value = value.trim();
    match time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339) {
        Ok(mtime) if mtime.unix_timestamp_nanos() != 0 && i64::try_from(mtime.unix_timestamp_nanos()).is_ok() => Some(mtime),
        Ok(_) => None,
        Err(err) => {
            tracing::warn!("Invalid source-mtime value '{}' (replication request=true): {}", value, err);
            None
        }
    }
}

/// Parses one replication LWW timestamp header. Invalid values are dropped
/// with a warning (same tolerance as [`replication_source_mtime`]) so a
/// malformed source header cannot wedge the replication queue.
fn replication_timestamp_header(headers: &HeaderMap<HeaderValue>, suffix: &str) -> Option<time::OffsetDateTime> {
    let value = get_header(headers, suffix)?;
    let value = value.trim();
    match time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339) {
        Ok(timestamp) => Some(timestamp),
        Err(err) => {
            tracing::warn!("Invalid {} value '{}' (replication request=true): {}", suffix, value, err);
            None
        }
    }
}

/// Callers must gate on an authorized replication request: these headers are
/// trusted source-cluster state, not client input.
fn apply_replication_timestamps_from_headers(headers: &HeaderMap<HeaderValue>, opts: &mut ObjectOptions) {
    opts.replication_tagging_timestamp = replication_timestamp_header(headers, SUFFIX_SOURCE_REPLICATION_TAGGING_TIMESTAMP);
    opts.replication_retention_timestamp = replication_timestamp_header(headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP);
    opts.replication_legalhold_timestamp = replication_timestamp_header(headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP);

    // Persist into the internal metadata keys so a later outbound replication
    // pass (replication_target_boundary) reads the source's modification
    // times instead of falling back to mod_time. Receiver-side LWW happens at
    // the set layer under the object write lock
    // (ecstore set_disk::ops::object::merge_replication_metadata_lww,
    // rustfs/backlog#1953): a category whose stored timestamp is newer than
    // the inbound one keeps the local values.
    for (timestamp, suffix) in [
        (opts.replication_tagging_timestamp, SUFFIX_TAGGING_TIMESTAMP),
        (opts.replication_retention_timestamp, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP),
        (opts.replication_legalhold_timestamp, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP),
    ] {
        if let Some(timestamp) = timestamp
            && let Ok(value) = timestamp.format(&time::format_description::well_known::Rfc3339)
        {
            insert_str(&mut opts.user_defined, suffix, value);
        }
    }
}

fn apply_replica_status_from_headers(headers: &HeaderMap<HeaderValue>, opts: &mut ObjectOptions, authorized: bool) {
    if !authorized {
        return;
    }

    if headers
        .get(AMZ_BUCKET_REPLICATION_STATUS)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|status| status.eq_ignore_ascii_case(ReplicationStatusType::Replica.as_str()))
    {
        opts.set_replica_status(ReplicationStatusType::Replica);
        // Persist REPLICA into the object metadata as well (mirrors the
        // Snowball inbound path). The read side derives
        // ObjectInfo::replication_status from this key, and must_replicate's
        // anti-loop guard consumes it — without it, HEAD/GET report no
        // status and the scanner's existing-object pass cascades the replica
        // onward. `opts.delete_replication` alone only reaches delete flows.
        opts.user_defined
            .retain(|key, _| !key.eq_ignore_ascii_case(AMZ_BUCKET_REPLICATION_STATUS));
        opts.user_defined.insert(
            AMZ_BUCKET_REPLICATION_STATUS.to_string(),
            ReplicationStatusType::Replica.as_str().to_string(),
        );
    }
}

/// Creates default options for getting an object from a bucket.
pub fn get_default_opts(
    _headers: &HeaderMap<HeaderValue>,
    metadata: HashMap<String, String>,
    _copy_source: bool,
) -> Result<ObjectOptions> {
    Ok(ObjectOptions {
        user_defined: metadata,
        ..Default::default()
    })
}

/// Extracts metadata from headers and returns it as a HashMap.
pub fn extract_metadata(headers: &HeaderMap<HeaderValue>) -> HashMap<String, String> {
    let mut metadata = HashMap::new();

    extract_metadata_from_mime(headers, &mut metadata);

    metadata
}

/// Extracts metadata from headers and returns it as a HashMap.
pub fn extract_metadata_from_mime(headers: &HeaderMap<HeaderValue>, metadata: &mut HashMap<String, String>) {
    extract_metadata_from_mime_with_object_name(headers, metadata, false, None);
}

/// Normalizes Content-Encoding for storage per AWS S3 behavior: "aws-chunked" is a
/// request-side transfer encoding for SigV4 streaming and must not be stored or returned.
/// If the only value is "aws-chunked", returns None (do not persist). Otherwise returns
/// the value with "aws-chunked" stripped, or None if nothing remains.
pub(crate) fn normalize_content_encoding_for_storage(value: &str) -> Option<String> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.eq_ignore_ascii_case("aws-chunked") {
        return None;
    }
    if !trimmed.contains(',') {
        return Some(trimmed.to_owned());
    }
    let mut normalized = String::with_capacity(trimmed.len());
    for part in trimmed
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty() && !s.eq_ignore_ascii_case("aws-chunked"))
    {
        if !normalized.is_empty() {
            normalized.push_str(", ");
        }
        normalized.push_str(part);
    }
    if normalized.is_empty() { None } else { Some(normalized) }
}

const ENV_REJECT_ARCHIVE_CONTENT_ENCODING: &str = "RUSTFS_REJECT_ARCHIVE_CONTENT_ENCODING";

const ARCHIVE_CONTENT_ENCODING_BLOCKED_SUFFIXES: &[&str] = &[
    ".zip",
    ".tar",
    ".tar.gz",
    ".tgz",
    ".tar.bz2",
    ".tbz",
    ".tbz2",
    ".tar.xz",
    ".txz",
    ".tar.zst",
    ".tar.zstd",
    ".tzst",
];

const ARCHIVE_CONTENT_ENCODING_BLOCKED_CONTENT_TYPES: &[&str] =
    &["application/zip", "application/x-zip-compressed", "application/x-tar"];

#[inline]
fn ends_with_ignore_ascii_case(haystack: &str, suffix: &str) -> bool {
    haystack.len() >= suffix.len() && haystack.as_bytes()[haystack.len() - suffix.len()..].eq_ignore_ascii_case(suffix.as_bytes())
}

fn is_archive_object_name_for_content_encoding(object_name: &str) -> bool {
    ARCHIVE_CONTENT_ENCODING_BLOCKED_SUFFIXES
        .iter()
        .any(|suffix| ends_with_ignore_ascii_case(object_name, suffix))
}

fn is_archive_content_type_for_content_encoding(content_type: &str) -> bool {
    let main_type = content_type.split(';').next().unwrap_or(content_type).trim();

    ARCHIVE_CONTENT_ENCODING_BLOCKED_CONTENT_TYPES
        .iter()
        .any(|candidate| main_type.eq_ignore_ascii_case(candidate))
}

pub(crate) fn validate_archive_content_encoding(
    object_name: &str,
    content_type: Option<&str>,
    content_encoding: Option<&str>,
) -> S3Result<()> {
    if !archive_content_encoding_strict_mode() {
        return Ok(());
    }

    let Some(content_encoding) = content_encoding.and_then(normalize_content_encoding_for_storage) else {
        return Ok(());
    };

    let is_archive_like = is_archive_object_name_for_content_encoding(object_name)
        || content_type.is_some_and(is_archive_content_type_for_content_encoding);
    if !is_archive_like {
        return Ok(());
    }

    Err(S3Error::with_message(
        S3ErrorCode::InvalidArgument,
        format!(
            "Content-Encoding '{content_encoding}' is not allowed for archive objects when {ENV_REJECT_ARCHIVE_CONTENT_ENCODING}=true; unset {ENV_REJECT_ARCHIVE_CONTENT_ENCODING} or set it to false to restore compatibility-first behavior"
        ),
    ))
}

fn archive_content_encoding_strict_mode() -> bool {
    rustfs_utils::get_env_bool(ENV_REJECT_ARCHIVE_CONTENT_ENCODING, false)
}

const CANONICAL_USER_METADATA_PREFIX: &str = "x-amz-meta-";

/// Keys a client must not be able to materialize as bare stored metadata.
///
/// Must stay symmetric with [`s3_user_metadata_key`]: every prefix the
/// read side strips as internal must be namespaced here on the write side, or a
/// client PUT of `x-amz-meta-<internal-key>` lands on disk as the internal key
/// itself (e.g. `x-rustfs-encryption-algorithm`, which the KMS
/// `headers_to_metadata` path treats as the cipher selector).
fn is_reserved_user_metadata_key(key: &str) -> bool {
    SUPPORTED_HEADERS.iter().any(|header| key.eq_ignore_ascii_case(header))
        || starts_with_ignore_ascii_case(key, "x-amz-")
        // Reserve the entire vendor namespaces rather than individual
        // sub-prefixes (internal, encryption, source, replication, ...): the
        // outbound replication header builder forwards bare stored `x-rustfs-*`
        // and `x-minio-*` keys verbatim on a server-authorized request, and
        // storage-layer helpers also inspect bare vendor keys in `user_defined`.
        || starts_with_ignore_ascii_case(key, "x-rustfs-")
        || starts_with_ignore_ascii_case(key, "x-minio-")
}

/// The key user metadata `key` (the header name behind `x-amz-meta-`) is stored under.
///
/// A default build stores the bare key and namespaces only the keys a client
/// must not be able to materialize bare. An `m-compatible` build keeps the
/// `x-amz-meta-` prefix, the shape MinIO stores: MinIO answers a stored key
/// without it as an ordinary response header named after the key, so user
/// metadata RustFS wrote disappears from `x-amz-meta-*` once MinIO serves the
/// drives. Readers strip the prefix in either build.
///
/// The one key family an `m-compatible` build still stores bare is `internal-*`:
/// namespaced, it would land under [`LEGACY_INTERNAL_METADATA_PREFIX`] and the
/// server could no longer read back what it just stored. Such a key stays
/// readable by RustFS and is not user metadata to MinIO.
fn stored_user_metadata_key(key: &str) -> String {
    let namespaced = format!("{CANONICAL_USER_METADATA_PREFIX}{key}");
    if is_reserved_user_metadata_key(key) {
        return namespaced;
    }
    if cfg!(feature = "m-compatible") && !starts_with_ignore_ascii_case(&namespaced, LEGACY_INTERNAL_METADATA_PREFIX) {
        return namespaced;
    }
    key.to_owned()
}

pub(crate) fn namespace_reserved_user_metadata(metadata: &mut HashMap<String, String>) {
    *metadata = std::mem::take(metadata)
        .into_iter()
        .map(|(key, value)| (stored_user_metadata_key(&key), store_metadata_text(value)))
        .collect();
}

pub(crate) fn preserve_unclassified_user_metadata(metadata: &mut HashMap<String, String>, key: &str, value: &str) {
    let classified_user_metadata = USER_METADATA_PREFIXES
        .iter()
        .any(|prefix| key.strip_prefix(prefix).is_some_and(|suffix| !suffix.is_empty()));
    if classified_user_metadata || SUPPORTED_HEADERS.iter().any(|header| key.eq_ignore_ascii_case(header)) {
        return;
    }

    metadata.insert(stored_user_metadata_key(key), store_metadata_text(value.to_owned()));
}

// The request codec also decodes words embedded in surrounding text. Old disk
// values have no format flag, so only interpret a whole sequence of words.
fn encoded_word_sequence(value: &str) -> bool {
    value.starts_with("=?")
        && value.ends_with("?=")
        && value.split_ascii_whitespace().all(|word| {
            word.strip_prefix("=?")
                .and_then(|word| word.strip_suffix("?="))
                .is_some_and(|body| body.split('?').count() == 3)
        })
}

// Form fields, typed inputs and noncanonical aliases already carry text.
// Escape only literals that legacy readback would otherwise decode.
fn store_metadata_text(value: String) -> String {
    if encoded_word_sequence(&value) && rustfs_gateway_http::decode_metadata_value(&value).is_ok() {
        return rustfs_gateway_http::encode_metadata_value(&value)
            .map(|encoded| encoded.into_owned())
            .unwrap_or(value);
    }
    value
}

fn stored_user_metadata_value(canonical: bool, raw: &str) -> String {
    if !canonical {
        return store_metadata_text(raw.to_owned());
    }
    if !raw.contains("=?") {
        return raw.to_owned();
    }
    let Ok(decoded) = rustfs_gateway_http::decode_metadata_value(raw) else {
        return raw.to_owned();
    };
    // Preserve the original outer word when the client sent a nested literal.
    if encoded_word_sequence(&decoded) && encoded_word_sequence(raw) {
        return raw.to_owned();
    }
    store_metadata_text(decoded.into_owned())
}

/// Extracts metadata from headers and returns it as a HashMap with object name for MIME type detection.
pub fn extract_metadata_from_mime_with_object_name(
    headers: &HeaderMap<HeaderValue>,
    metadata: &mut HashMap<String, String>,
    skip_content_type: bool,
    object_name: Option<&str>,
) {
    for (k, v) in headers.iter() {
        if k.as_str() == "content-type" && skip_content_type {
            continue;
        }

        if let Some(key) = USER_METADATA_PREFIXES
            .iter()
            .find_map(|prefix| k.as_str().strip_prefix(prefix))
        {
            if key.is_empty() {
                continue;
            }

            let raw = String::from_utf8_lossy(v.as_bytes());
            // Normalize the raw header even when it overlays the typed request or an archive entry.
            let value = stored_user_metadata_value(k.as_str().starts_with(CANONICAL_USER_METADATA_PREFIX), &raw);
            metadata.insert(stored_user_metadata_key(key), value);
            continue;
        }

        for hd in SUPPORTED_HEADERS.iter() {
            if k.as_str() == *hd {
                let raw = String::from_utf8_lossy(v.as_bytes());
                if *hd == "content-encoding" {
                    if let Some(normalized) = normalize_content_encoding_for_storage(&raw) {
                        metadata.insert(k.to_string(), normalized);
                    }
                } else {
                    metadata.insert(k.to_string(), raw.into_owned());
                }
                break;
            }
        }
    }

    if !metadata.contains_key("content-type") {
        let default_content_type = if let Some(obj_name) = object_name {
            detect_content_type_from_object_name(obj_name)
        } else {
            "binary/octet-stream".to_owned()
        };
        metadata.insert("content-type".to_owned(), default_content_type);
    }
}

#[cfg(test)]
pub(crate) fn filter_object_metadata(metadata: &HashMap<String, String>) -> Option<HashMap<String, String>> {
    let visible: HashMap<_, _> = metadata
        .iter()
        .filter_map(|(key, value)| Some((s3_user_metadata_key(key)?.to_owned(), value.clone())))
        .collect();
    (!visible.is_empty()).then_some(visible)
}

/// Collect semantic user metadata for reads and transfers. Older writers
/// persisted wire words; 1.1.0 literals with the same bytes cannot be
/// distinguished from them. Never normalize the shared snapshot in place.
pub(crate) fn collect_object_metadata_btree(
    metadata: std::sync::Arc<HashMap<String, String>>,
) -> std::collections::BTreeMap<String, String> {
    let mut visible = std::collections::BTreeMap::new();
    match std::sync::Arc::try_unwrap(metadata) {
        Ok(owned) => {
            for (mut key, value) in owned {
                if let Some(name) = s3_user_metadata_key(&key) {
                    // The visible name is either the full key or its unprefixed suffix.
                    let prefix = key.len() - name.len();
                    if prefix != 0 {
                        key.drain(..prefix);
                    }
                    visible.insert(key, response_user_metadata_value(value));
                }
            }
        }
        Err(shared) => {
            for (key, value) in shared.iter() {
                if let Some(name) = s3_user_metadata_key(key) {
                    visible.insert(name.to_owned(), response_user_metadata_value(value.clone()));
                }
            }
        }
    }
    visible
}

/// The text a client decodes from one stored user-metadata value.
pub(crate) fn response_user_metadata_value(value: String) -> String {
    if !encoded_word_sequence(&value) {
        return value;
    }
    match rustfs_gateway_http::decode_metadata_value(&value) {
        Ok(decoded) => decoded.into_owned(),
        Err(_) => value,
    }
}

/// Detects content type from object name based on file extension.
pub(crate) fn detect_content_type_from_object_name(object_name: &str) -> String {
    // Check for Parquet files specifically without allocating a lowercase String copy.
    if ends_with_ignore_ascii_case(object_name, ".parquet") {
        return "application/vnd.apache.parquet".to_owned();
    }

    // Special handling for other data formats that mime_guess doesn't know
    if ends_with_ignore_ascii_case(object_name, ".avro") {
        return "application/avro".to_owned();
    }
    if ends_with_ignore_ascii_case(object_name, ".orc") {
        return "application/orc".to_owned();
    }
    if ends_with_ignore_ascii_case(object_name, ".feather") {
        return "application/feather".to_owned();
    }
    if ends_with_ignore_ascii_case(object_name, ".arrow") {
        return "application/arrow".to_owned();
    }

    // Use mime_guess for standard file types
    mime_guess::from_path(object_name).first_or_octet_stream().to_string()
}

/// List of supported headers.
const SUPPORTED_HEADERS: &[&str] = &[
    "content-type",
    "cache-control",
    "content-language",
    "content-encoding",
    "content-disposition",
    "x-amz-storage-class",
    "x-amz-tagging",
    "expires",
    "x-amz-replication-status",
    // Object Lock headers - required for S3 Object Lock functionality
    AMZ_OBJECT_LOCK_MODE_LOWER,
    AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER,
    AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER,
];

/// Parse copy source range string in format "bytes=start-end"
pub fn parse_copy_source_range(range_str: &str) -> S3Result<HTTPRangeSpec> {
    if !range_str.starts_with("bytes=") {
        return Err(s3_error!(InvalidArgument, "Invalid range format"));
    }

    let range_part = &range_str[6..]; // Remove "bytes=" prefix

    if let Some(dash_pos) = range_part.find('-') {
        let start_str = &range_part[..dash_pos];
        let end_str = &range_part[dash_pos + 1..];

        if start_str.is_empty() && end_str.is_empty() {
            return Err(s3_error!(InvalidArgument, "Invalid range format"));
        }

        if start_str.is_empty() {
            // Suffix range: bytes=-500 (last 500 bytes)
            let length = end_str
                .parse::<i64>()
                .map_err(|_| s3_error!(InvalidArgument, "Invalid range format"))?;

            if length <= 0 {
                return Err(s3_error!(InvalidArgument, "Invalid range format"));
            }

            let start = length
                .checked_neg()
                .ok_or_else(|| s3_error!(InvalidArgument, "Invalid range format"))?;

            Ok(HTTPRangeSpec {
                is_suffix_length: true,
                start,
                end: -1,
            })
        } else {
            let start = start_str
                .parse::<i64>()
                .map_err(|_| s3_error!(InvalidArgument, "Invalid range format"))?;

            let end = if end_str.is_empty() {
                -1 // Open-ended range: bytes=500-
            } else {
                end_str
                    .parse::<i64>()
                    .map_err(|_| s3_error!(InvalidArgument, "Invalid range format"))?
            };

            if start < 0 || (end != -1 && end < start) {
                return Err(s3_error!(InvalidArgument, "Invalid range format"));
            }

            Ok(HTTPRangeSpec {
                is_suffix_length: false,
                start,
                end,
            })
        }
    } else {
        Err(s3_error!(InvalidArgument, "Invalid range format"))
    }
}
/// Returns the `x-amz-content-sha256` digest the storage layer still has to
/// verify itself, or `None` when the payload hash has already been enforced.
///
/// The s3s auth layer wraps a single-chunk body in a hash-checking
/// `UploadStream` whenever the `x-amz-content-sha256` *header* carries a real
/// digest, for both header-signed and presigned SigV4 requests, and rejects a
/// malformed header outright. Every request that reaches a handler with that
/// header has therefore already had its body verified (or is about to fail in
/// the body stream with `XAmzContentSHA256Mismatch`), so hashing it again in
/// `HashReader` would cost a second full SHA-256 pass per PUT for no extra
/// protection. Streaming payloads are verified chunk by chunk by s3s and never
/// produced a digest here.
///
/// s3s reads the header only. The one case it does not cover is a presigned
/// request whose digest arrives in the query string alone, which is why that
/// path still hands the digest to the storage layer. The query-hoist restores
/// only `x-amz-meta-*` user metadata (rustfs/backlog#3143), so it never
/// manufactures the header this checks for.
pub(crate) fn get_content_sha256_with_query(headers: &HeaderMap<HeaderValue>, query: Option<&str>) -> Option<String> {
    match get_request_auth_type_with_query(headers, query) {
        AuthType::Presigned | AuthType::PresignedV4a if !headers.contains_key(AMZ_CONTENT_SHA256) => {
            if skip_content_sha256_cksum_with_query(headers, query) {
                None
            } else {
                Some(get_content_sha256_cksum_with_query(headers, query, ServiceType::S3))
            }
        }
        _ => None,
    }
}
fn skip_content_sha256_cksum_with_query(headers: &HeaderMap<HeaderValue>, query: Option<&str>) -> bool {
    let include_query_values = matches!(
        get_request_auth_type_with_query(headers, query),
        AuthType::Presigned | AuthType::PresignedV4a
    );
    let content_sha256 = get_content_sha256_value(headers, query, include_query_values);

    // Skip if no checksum value was set in header/query for query-presigned requests.
    let Some(header_value) = content_sha256 else {
        return true;
    };

    let value = header_value.as_ref();

    // If x-amz-content-sha256 is set and the value is not
    // 'UNSIGNED-PAYLOAD' we should validate the content sha256.
    match value {
        v if v == UNSIGNED_PAYLOAD || v == UNSIGNED_PAYLOAD_TRAILER => true,
        v if v == EMPTY_STRING_SHA256_HASH => {
            // some broken clients set empty-sha256
            // with > 0 content-length in the body,
            // we should skip such clients and allow
            // blindly such insecure clients only if
            // S3 strict compatibility is disabled.

            // We return true only in situations when
            // deployment has asked RustFS to allow for
            // such broken clients and content-length > 0.
            // For now, we'll assume strict compatibility is disabled
            // In a real implementation, you would check a global config
            if let Some(content_length) = headers.get("content-length")
                && let Ok(length_str) = content_length.to_str()
                && let Ok(length) = length_str.parse::<i64>()
            {
                return length > 0; // && !global_server_ctxt.strict_s3_compat
            }
            false
        }
        _ => false,
    }
}

/// Returns SHA256 for calculating canonical-request.
fn get_content_sha256_cksum_with_query(
    headers: &HeaderMap<HeaderValue>,
    query: Option<&str>,
    service_type: ServiceType,
) -> String {
    if service_type == ServiceType::STS {
        // For STS requests, we would need to read the body and calculate SHA256
        // This is a simplified implementation - in practice you'd need access to the request body
        // For now, we'll return a placeholder
        return "sts-body-sha256-placeholder".to_string();
    }

    let (default_sha256_cksum, content_sha256) = if is_request_presigned_signature_v4_with_query(query) {
        // For a presigned request we look at the query param for sha256.
        // X-Amz-Content-Sha256, if not set in presigned requests, checksum
        // will default to 'UNSIGNED-PAYLOAD'.
        (UNSIGNED_PAYLOAD, get_content_sha256_value(headers, query, true))
    } else {
        // X-Amz-Content-Sha256, if not set in signed requests, checksum
        // will default to sha256([]byte("")).
        (
            EMPTY_STRING_SHA256_HASH,
            headers
                .get(AMZ_CONTENT_SHA256)
                .and_then(|v| v.to_str().ok().map(std::borrow::Cow::Borrowed)),
        )
    };

    // We found 'X-Amz-Content-Sha256' return the captured value.
    if let Some(header_value) = content_sha256 {
        return header_value.into_owned();
    }

    // We couldn't find 'X-Amz-Content-Sha256'.
    default_sha256_cksum.to_owned()
}

fn get_content_sha256_value<'a>(
    headers: &'a HeaderMap<HeaderValue>,
    query: Option<&'a str>,
    include_query_for_presigned: bool,
) -> Option<std::borrow::Cow<'a, str>> {
    if include_query_for_presigned && is_request_presigned_signature_v4_with_query(query) {
        return query
            .and_then(|q| {
                url::form_urlencoded::parse(q.as_bytes())
                    .find(|(name, _)| name.eq_ignore_ascii_case("x-amz-content-sha256"))
                    .map(|(_, value)| value)
            })
            .or_else(|| {
                headers
                    .get(AMZ_CONTENT_SHA256)
                    .and_then(|v| v.to_str().ok())
                    .map(std::borrow::Cow::Borrowed)
            });
    }

    headers
        .get(AMZ_CONTENT_SHA256)
        .and_then(|v| v.to_str().ok())
        .map(std::borrow::Cow::Borrowed)
}
#[cfg(test)]
#[allow(unused_imports)]
mod tests {
    use proptest::prelude::*;
    use temp_env;

    use super::super::StorageError;
    use super::VersioningConfiguration;
    use super::{
        ENV_REJECT_ARCHIVE_CONTENT_ENCODING, ReplicationStatusType, SUPPORTED_HEADERS, copy_dst_opts, copy_src_opts, del_opts,
        del_opts_with_versioning, detect_content_type_from_object_name, extract_metadata, extract_metadata_from_mime,
        extract_metadata_from_mime_with_object_name, filter_object_metadata, get_complete_multipart_upload_opts,
        get_complete_multipart_upload_opts_with_replication_authorization, get_default_opts, get_opts,
        has_replication_retention_update, is_reserved_user_metadata_key, namespace_reserved_user_metadata,
        parse_copy_source_range, preserve_unclassified_user_metadata, put_opts, put_opts_from_headers,
        put_opts_from_headers_with_replication_authorization, put_opts_with_replication_authorization, s3_user_metadata_key,
        validate_archive_content_encoding,
    };
    use http::{HeaderMap, HeaderValue};
    use rustfs_s3_types::S3ErrorCode;
    use rustfs_utils::http::{
        AMZ_BUCKET_REPLICATION_STATUS, AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, AMZ_OBJECT_LOCK_MODE_LOWER,
        AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER, SUFFIX_FORCE_DELETE, SUFFIX_SOURCE_DELETEMARKER, SUFFIX_SOURCE_ETAG,
        SUFFIX_SOURCE_MTIME, SUFFIX_SOURCE_REPLICATION_REQUEST, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP,
        SUFFIX_SOURCE_VERSION_ID, header_compat::RUSTFS_ENCRYPTION_PREFIX, insert_header,
    };
    use std::collections::HashMap;
    use uuid::Uuid;

    /// User metadata `key` as a client reads it back from stored `metadata`.
    ///
    /// The key user metadata is stored under differs between build variants
    /// (pinned by `user_metadata_is_stored_under_the_key_the_build_interoperates_with`);
    /// the value a client reads back does not.
    fn user_metadata(metadata: &HashMap<String, String>, key: &str) -> Option<String> {
        filter_object_metadata(metadata).and_then(|visible| visible.get(key).cloned())
    }

    #[test]
    fn replication_etags_reject_xml_and_header_delimiters_before_persistence() {
        for etag in ["</ETag><Contents><Key>victim</Key></Contents><ETag>", "a&b", "a\"b", "a\tb"] {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_ETAG, etag);
            assert!(
                put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true).is_err(),
                "{etag:?}"
            );
            assert!(
                get_complete_multipart_upload_opts_with_replication_authorization(&headers, true).is_err(),
                "{etag:?}"
            );
            assert!(
                put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), false)
                    .expect("untrusted header is inert")
                    .preserve_etag
                    .is_none()
            );
        }
        for etag in [
            "0123456789abcdef0123456789abcdef",
            "\"0123456789abcdef0123456789abcdef-3\"",
            "opaque-provider-etag",
        ] {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_ETAG, etag);
            assert_eq!(
                put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true)
                    .expect("valid replica ETag")
                    .preserve_etag
                    .as_deref(),
                Some(etag.trim_matches('"'))
            );
        }
    }

    fn create_test_headers() -> HeaderMap<HeaderValue> {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("application/json"));
        headers.insert("x-amz-meta-custom", HeaderValue::from_static("custom-value"));
        headers.insert("x-rustfs-meta-internal", HeaderValue::from_static("internal-value"));
        headers.insert("cache-control", HeaderValue::from_static("no-cache"));
        headers
    }

    fn create_test_metadata() -> HashMap<String, String> {
        let mut metadata = HashMap::new();
        metadata.insert("key1".to_string(), "value1".to_string());
        metadata.insert("key2".to_string(), "value2".to_string());
        metadata
    }

    #[tokio::test]
    async fn test_del_opts_basic() {
        let headers = create_test_headers();
        let metadata = create_test_metadata();

        let result = del_opts("test-bucket", "test-object", None, &headers, metadata).await;

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(!opts.user_defined.is_empty());
        assert_eq!(opts.version_id, None);
    }

    #[tokio::test]
    async fn test_del_opts_with_directory_object() {
        let headers = create_test_headers();

        let result = del_opts("test-bucket", "test-dir/", None, &headers, HashMap::new()).await;

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert_eq!(opts.version_id, Some(Uuid::nil().to_string()));
    }

    #[tokio::test]
    async fn test_del_opts_preserves_explicit_null_directory_version() {
        let headers = create_test_headers();

        let opts = del_opts("test-bucket", "test-dir/", Some("null".to_string()), &headers, HashMap::new())
            .await
            .expect("explicit null directory version should be accepted");

        assert_eq!(opts.version_id, Some(Uuid::nil().to_string()));
    }

    #[tokio::test]
    async fn test_del_opts_with_valid_version_id() {
        let headers = create_test_headers();
        let valid_uuid = Uuid::new_v4().to_string();

        let result = del_opts("test-bucket", "test-object", Some(valid_uuid.clone()), &headers, HashMap::new()).await;

        // This test may fail if versioning is not enabled for the bucket
        // In a real test environment, you would mock BucketVersioningSys
        match result {
            Ok(opts) => {
                assert_eq!(opts.version_id, Some(valid_uuid));
            }
            Err(_) => {
                // Expected if versioning is not enabled
            }
        }
    }

    #[test]
    fn test_del_opts_only_trusts_replication_headers_after_authorization() {
        let source_version_id = Uuid::new_v4().to_string();
        let source_mtime = "2024-05-20T10:30:00+08:00";
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_VERSION_ID, source_version_id.clone());
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(&mut headers, SUFFIX_SOURCE_MTIME, source_mtime);
        insert_header(&mut headers, SUFFIX_SOURCE_DELETEMARKER, "true");
        headers.insert(
            AMZ_BUCKET_REPLICATION_STATUS,
            HeaderValue::from_static(ReplicationStatusType::Replica.as_str()),
        );

        let untrusted = del_opts_with_versioning(
            "test-bucket",
            "test-object",
            None,
            &headers,
            HashMap::new(),
            &VersioningConfiguration::default(),
            false,
        )
        .expect("ordinary delete options should ignore internal replication headers");

        assert_eq!(untrusted.version_id, None);
        assert!(!untrusted.replication_request);
        assert!(untrusted.mod_time.is_none());
        assert!(!untrusted.delete_marker);
        assert!(untrusted.delete_replication.is_none());

        let trusted = del_opts_with_versioning(
            "test-bucket",
            "test-object",
            None,
            &headers,
            HashMap::new(),
            &VersioningConfiguration::default(),
            true,
        )
        .expect("authorized replication delete options should accept internal headers");

        assert_eq!(trusted.version_id.as_deref(), Some(source_version_id.as_str()));
        assert!(trusted.replication_request);
        assert!(trusted.mod_time.is_some());
        assert!(trusted.delete_marker);
        assert_eq!(trusted.delete_marker_replication_status(), ReplicationStatusType::Replica);
    }

    #[test]
    fn test_del_opts_marks_only_the_header_addressed_marker_creation() {
        let marker = Uuid::new_v4().to_string();
        let mut creation = HeaderMap::new();
        insert_header(&mut creation, SUFFIX_SOURCE_VERSION_ID, marker.clone());
        insert_header(&mut creation, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(&mut creation, SUFFIX_SOURCE_DELETEMARKER, "true");
        creation.insert(
            AMZ_BUCKET_REPLICATION_STATUS,
            HeaderValue::from_static(ReplicationStatusType::Replica.as_str()),
        );
        let derive = |query_version: Option<String>, headers: &HeaderMap, authorized: bool| {
            del_opts_with_versioning(
                "test-bucket",
                "test-object",
                query_version,
                headers,
                HashMap::new(),
                &VersioningConfiguration::default(),
                authorized,
            )
            .expect("delete options should be derived")
        };

        // No `versionId` query: the marker is named by the source-version
        // header, which only a marker creation does.
        let header_addressed = derive(None, &creation, true);
        assert_eq!(header_addressed.version_id.as_deref(), Some(marker.as_str()));
        assert!(header_addressed.delete_marker);
        assert!(header_addressed.replica_delete_marker_create);

        // The same headers with the version in the query are also sent for a
        // marker purge by a peer that always addresses the version there.
        let query_addressed = derive(Some(marker.clone()), &creation, true);
        assert!(query_addressed.delete_marker);
        assert!(!query_addressed.replica_delete_marker_create);

        // A version purge carries no delete-marker header.
        let mut purge = creation.clone();
        purge.remove("x-rustfs-source-deletemarker");
        purge.remove("x-minio-source-deletemarker");
        let purge = derive(Some(marker), &purge, true);
        assert!(!purge.delete_marker);
        assert!(!purge.replica_delete_marker_create);

        let mut force = creation.clone();
        insert_header(&mut force, SUFFIX_FORCE_DELETE, "true");
        assert!(!derive(None, &force, true).replica_delete_marker_create);

        // The headers grant nothing without replication authorization.
        assert!(!derive(None, &creation, false).replica_delete_marker_create);
    }

    #[test]
    fn test_del_opts_treats_excluded_prefix_as_unversioned() {
        let versioning = VersioningConfiguration {
            status: Some("Enabled".to_owned()),
            excluded_prefixes: Some(vec![Some("archive/".to_string())]),
            ..Default::default()
        };

        let excluded = del_opts_with_versioning(
            "test-bucket",
            "archive/object",
            None,
            &HeaderMap::new(),
            HashMap::new(),
            &versioning,
            false,
        )
        .expect("excluded-prefix delete options should be derived");
        assert!(!excluded.versioned);
        assert!(!excluded.version_suspended);

        let included =
            del_opts_with_versioning("test-bucket", "live/object", None, &HeaderMap::new(), HashMap::new(), &versioning, false)
                .expect("included-prefix delete options should be derived");
        assert!(included.versioned);
        assert!(!included.version_suspended);
    }

    #[tokio::test]
    async fn test_del_opts_with_invalid_version_id() {
        let headers = create_test_headers();
        let invalid_uuid = "invalid-uuid".to_string();

        let result = del_opts("test-bucket", "test-object", Some(invalid_uuid), &headers, HashMap::new()).await;

        assert!(result.is_err());
        if let Err(err) = result {
            match err {
                StorageError::InvalidVersionID(bucket, object, version) => {
                    assert_eq!(bucket, "test-bucket");
                    assert_eq!(object, "test-object");
                    assert_eq!(version, "invalid-uuid");
                }
                _ => panic!("Expected InvalidVersionID error"),
            }
        }
    }

    #[tokio::test]
    async fn test_del_opts_with_delete_prefix() {
        let mut headers = create_test_headers();
        let metadata = create_test_metadata();

        // Test without force-delete header - should default to false
        let result = del_opts("test-bucket", "test-object", None, &headers, metadata.clone()).await;
        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(!opts.delete_prefix);

        // Test with RUSTFS_FORCE_DELETE header set to "true"
        insert_header(&mut headers, SUFFIX_FORCE_DELETE, "true");
        let result = del_opts("test-bucket", "test-object", None, &headers, metadata.clone()).await;
        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(opts.delete_prefix);

        // Test with RUSTFS_FORCE_DELETE header set to "false"
        insert_header(&mut headers, SUFFIX_FORCE_DELETE, "false");
        let result = del_opts("test-bucket", "test-object", None, &headers, metadata.clone()).await;
        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(!opts.delete_prefix);

        // A non-boolean force-delete header is rejected rather than ignored.
        insert_header(&mut headers, SUFFIX_FORCE_DELETE, "maybe");
        let result = del_opts("test-bucket", "test-object", None, &headers, metadata).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_del_opts_with_null_version_id() {
        let headers = create_test_headers();
        let metadata = create_test_metadata();
        let result = del_opts("test-bucket", "test-object", Some("null".to_string()), &headers, metadata.clone()).await;
        assert!(result.is_ok());
        let result = del_opts("test-bucket", "test-object", Some("NULL".to_string()), &headers, metadata.clone()).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_get_ops_with_null_version_id() {
        let headers = create_test_headers();
        let result = get_opts("test-bucket", "test-object", Some("null".to_string()), None, &headers).await;
        assert!(result.is_ok());
        let opts = result.unwrap();
        assert_eq!(opts.version_id, Some(Uuid::nil().to_string()));
        let result = get_opts("test-bucket", "test-object", Some("NULL".to_string()), None, &headers).await;
        assert!(result.is_ok());
        let opts = result.unwrap();
        assert_eq!(opts.version_id, Some(Uuid::nil().to_string()));
    }

    #[tokio::test]
    async fn test_get_opts_basic() {
        let headers = create_test_headers();

        let result = get_opts("test-bucket", "test-object", None, None, &headers).await;

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert_eq!(opts.part_number, None);
        assert_eq!(opts.version_id, None);
    }

    #[tokio::test]
    async fn test_get_opts_ignores_empty_conditional_headers() {
        let mut headers = create_test_headers();
        headers.insert(http::header::IF_MATCH, HeaderValue::from_static(""));
        headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static(" "));

        let result = get_opts("test-bucket", "test-object", None, None, &headers).await;

        assert!(result.is_ok());
        assert!(result.unwrap().http_preconditions.is_none());
    }

    #[tokio::test]
    async fn test_get_opts_keeps_non_empty_conditional_headers() {
        let mut headers = create_test_headers();
        headers.insert(http::header::IF_MATCH, HeaderValue::from_static(" \"etag-a\" "));
        headers.insert(http::header::IF_NONE_MATCH, HeaderValue::from_static("\"etag-b\""));

        let result = get_opts("test-bucket", "test-object", None, None, &headers).await;

        assert!(result.is_ok());
        let preconditions = result.unwrap().http_preconditions.expect("conditional headers");
        assert_eq!(preconditions.if_match.as_deref(), Some("\"etag-a\""));
        assert_eq!(preconditions.if_none_match.as_deref(), Some("\"etag-b\""));
    }

    #[tokio::test]
    async fn test_get_opts_with_part_number() {
        let headers = create_test_headers();

        let result = get_opts("test-bucket", "test-object", None, Some(5), &headers).await;

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert_eq!(opts.part_number, Some(5));
    }

    #[tokio::test]
    async fn test_get_opts_with_directory_object() {
        let headers = create_test_headers();

        let result = get_opts("test-bucket", "test-dir/", None, None, &headers).await;

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert_eq!(opts.version_id, Some(Uuid::nil().to_string()));
    }

    #[tokio::test]
    async fn test_get_opts_with_invalid_version_id() {
        let headers = create_test_headers();
        let invalid_uuid = "invalid-uuid".to_string();

        let result = get_opts("test-bucket", "test-object", Some(invalid_uuid), None, &headers).await;

        assert!(result.is_err());
        if let Err(err) = result {
            match err {
                StorageError::InvalidVersionID(bucket, object, version) => {
                    assert_eq!(bucket, "test-bucket");
                    assert_eq!(object, "test-object");
                    assert_eq!(version, "invalid-uuid");
                }
                _ => panic!("Expected InvalidVersionID error"),
            }
        }
    }

    #[tokio::test]
    async fn test_put_opts_basic() {
        let headers = create_test_headers();
        let metadata = create_test_metadata();

        let result = put_opts("test-bucket", "test-object", None, &headers, metadata).await;

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(!opts.user_defined.is_empty());
        assert_eq!(opts.version_id, None);
    }

    #[tokio::test]
    async fn test_put_opts_with_directory_object() {
        let headers = create_test_headers();

        let result = put_opts("test-bucket", "test-dir/", None, &headers, HashMap::new()).await;

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert_eq!(opts.version_id, Some(Uuid::nil().to_string()));
    }

    #[tokio::test]
    async fn test_put_opts_with_invalid_version_id() {
        let headers = create_test_headers();
        let invalid_uuid = "invalid-uuid".to_string();

        let result = put_opts_with_replication_authorization(
            "test-bucket",
            "test-object",
            Some(invalid_uuid),
            &headers,
            HashMap::new(),
            true,
        )
        .await;

        assert!(result.is_err());
        if let Err(err) = result {
            match err {
                StorageError::InvalidVersionID(bucket, object, version) => {
                    assert_eq!(bucket, "test-bucket");
                    assert_eq!(object, "test-object");
                    assert_eq!(version, "invalid-uuid");
                }
                _ => panic!("Expected InvalidVersionID error"),
            }
        }
    }

    #[test]
    fn destination_version_resolution_preserves_query_precedence_and_normalizes_aliases() {
        for header in ["x-rustfs-source-version-id", "x-minio-source-version-id"] {
            let mut headers = HeaderMap::new();
            headers.insert(header, HeaderValue::from_static(" ABCDEF12-1234-1234-1234-123456789ABC "));
            assert_eq!(
                super::destination_version_id(None, &headers).as_deref(),
                Some("abcdef12-1234-1234-1234-123456789abc")
            );
            for query in ["null", "NULL", "  null  ", "00000000-0000-0000-0000-000000000000"] {
                assert_eq!(super::destination_version_id(Some(query), &headers).as_deref(), Some("null"));
            }
            headers.insert(header, HeaderValue::from_static("null"));
            assert_eq!(super::destination_version_id(None, &headers).as_deref(), Some("null"));
            assert_eq!(super::destination_version_id(Some("invalid"), &headers).as_deref(), Some("invalid"));
        }
        assert_eq!(super::destination_version_id(None, &HeaderMap::new()), None);
    }

    #[tokio::test]
    async fn test_put_opts_normalizes_null_version_id() {
        // MinIO-compatible replication senders (including RustFS itself since
        // the P0-5 fix) address the null version as the literal "null" in the
        // versionId query; the PUT / CreateMultipartUpload receive path must
        // normalize it to the internal nil-UUID representation, exactly like
        // get_opts / del_opts already do.
        let headers = create_test_headers();

        let opts = put_opts_with_replication_authorization(
            "test-bucket",
            "test-object",
            Some("null".to_string()),
            &headers,
            HashMap::new(),
            true,
        )
        .await
        .expect("PUT with versionId=null must be accepted as the null version");

        assert_eq!(opts.version_id, Some(Uuid::nil().to_string()));
    }

    #[tokio::test]
    async fn ordinary_writes_cannot_choose_a_destination_version() {
        let headers = create_test_headers();
        for version in ["null", "", "0194e0f1-0000-7000-8000-000000000000"] {
            let err = put_opts("test-bucket", "test-object", Some(version.to_owned()), &headers, HashMap::new())
                .await
                .expect_err("ordinary PUT must not overwrite a selected version");
            assert!(matches!(err, StorageError::InvalidArgument(_, _, _)));
            let err = copy_dst_opts("test-bucket", "test-object", Some(version.to_owned()), &headers, HashMap::new())
                .await
                .expect_err("ordinary COPY must not overwrite a selected version");
            assert!(matches!(err, StorageError::InvalidArgument(_, _, _)));
        }
    }

    #[tokio::test]
    async fn test_copy_dst_opts() {
        let headers = create_test_headers();
        let metadata = create_test_metadata();

        let result = copy_dst_opts("test-bucket", "test-object", None, &headers, metadata).await;

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(!opts.user_defined.is_empty());
    }

    #[test]
    fn test_copy_src_opts() {
        let headers = create_test_headers();

        let result = copy_src_opts("test-bucket", "test-object", &headers);

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(opts.user_defined.is_empty());
    }

    #[test]
    fn test_put_opts_from_headers() {
        let headers = create_test_headers();
        let metadata = create_test_metadata();

        let result = put_opts_from_headers(&headers, metadata);

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(!opts.user_defined.is_empty());
        let user_defined = opts.user_defined;
        assert_eq!(user_defined.get("key1"), Some(&"value1".to_string()));
        assert_eq!(user_defined.get("key2"), Some(&"value2".to_string()));
    }

    #[test]
    fn test_put_opts_from_headers_ignores_replication_request_without_authorization() {
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        let valid_mtime = "2024-05-20T10:30:00+08:00";
        insert_header(&mut headers, SUFFIX_SOURCE_MTIME, valid_mtime);
        insert_header(&mut headers, SUFFIX_SOURCE_ETAG, "0123456789abcdef0123456789abcdef");

        let metadata = HashMap::new();

        let result = put_opts_from_headers(&headers, metadata);

        assert!(result.is_ok());
        let opts = result.unwrap();

        assert!(!opts.replication_request);
        assert!(opts.mod_time.is_none());
        assert!(opts.preserve_etag.is_none());
    }

    #[test]
    fn test_replication_retention_update_requires_authorization() {
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, "2026-01-01T00:00:00Z");

        assert!(!has_replication_retention_update(&headers, false));
        assert!(has_replication_retention_update(&headers, true));

        let mut missing_request = HeaderMap::new();
        insert_header(
            &mut missing_request,
            SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP,
            "2026-01-01T00:00:00Z",
        );
        assert!(!has_replication_retention_update(&missing_request, true));
    }

    #[test]
    fn put_opts_from_headers_restores_the_compression_layout_only_for_ssec_passthrough() {
        use rustfs_utils::http::object_encryption_keys::{
            REPLICATION_SSEC_ALGORITHM_HEADER, REPLICATION_SSEC_KEY_MD5_HEADER, REPLICATION_SSEC_ORIGINAL_SIZE_HEADER,
        };
        use rustfs_utils::http::{
            SUFFIX_ACTUAL_SIZE, SUFFIX_COMPRESSION, SUFFIX_REPLICATION_COMPRESSION, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE,
            get_str,
        };

        let scheme = crate::storage::storage_api::compression_metadata_value(rustfs_utils::CompressionAlgorithm::Lz4);
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(&mut headers, SUFFIX_REPLICATION_COMPRESSION, &scheme);
        insert_header(&mut headers, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE, "6295552");

        // Without SSE-C transport headers the request is not a passthrough:
        // the target compresses (or not) by its own policy and must not adopt
        // a layout the body does not have.
        let plain = put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true)
            .expect("authorized replication request should parse");
        assert!(!plain.preserve_ciphertext);
        assert!(get_str(&plain.user_defined, SUFFIX_COMPRESSION).is_none());
        assert!(get_str(&plain.user_defined, SUFFIX_ACTUAL_SIZE).is_none());

        // Partial SSE-C transport headers (for example original size alone or
        // algorithm without key MD5) must not activate ciphertext passthrough
        // or compression metadata on an unencrypted object.
        let mut partial_size_only = headers.clone();
        partial_size_only.insert(
            REPLICATION_SSEC_ORIGINAL_SIZE_HEADER
                .parse::<http::HeaderName>()
                .expect("header name"),
            HeaderValue::from_static("6295552"),
        );
        assert!(
            matches!(
                put_opts_from_headers_with_replication_authorization(&partial_size_only, HashMap::new(), true),
                Err(StorageError::InvalidArgument(_, _, _))
            ),
            "original-size header alone must not activate SSE-C passthrough compression"
        );

        headers.insert(
            REPLICATION_SSEC_ALGORITHM_HEADER
                .parse::<http::HeaderName>()
                .expect("header name"),
            HeaderValue::from_static("AES256"),
        );
        assert!(
            matches!(
                put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true),
                Err(StorageError::InvalidArgument(_, _, _))
            ),
            "SSE-C algorithm without key MD5 must not activate passthrough"
        );

        headers.insert(
            REPLICATION_SSEC_KEY_MD5_HEADER
                .parse::<http::HeaderName>()
                .expect("header name"),
            HeaderValue::from_static("AAAAAAAAAAAAAAAAAAAAAA=="),
        );

        // Unauthorized: inert, like the SSE-C transport itself.
        let untrusted = put_opts_from_headers(&headers, HashMap::new()).expect("ordinary PUT options should be created");
        assert!(!untrusted.preserve_ciphertext);
        assert!(get_str(&untrusted.user_defined, SUFFIX_COMPRESSION).is_none());

        // Authorized passthrough: the stored bytes are compressed ciphertext,
        // so the replica records the scheme and the plaintext size
        // (backlog#2363).
        let trusted = put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true)
            .expect("authorized replication request should parse");
        assert!(trusted.preserve_ciphertext);
        assert_eq!(get_str(&trusted.user_defined, SUFFIX_COMPRESSION).as_deref(), Some(scheme.as_str()));
        assert_eq!(get_str(&trusted.user_defined, SUFFIX_ACTUAL_SIZE).as_deref(), Some("6295552"));

        insert_header(&mut headers, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE, "-5");
        assert!(
            put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true).is_err(),
            "invalid replicated sizes must not reach persisted metadata"
        );
    }

    #[test]
    fn replicated_encryption_metadata_rejects_invalid_sizes_and_compression() {
        use rustfs_utils::http::object_encryption_keys::{
            REPLICATION_SSEC_ALGORITHM_HEADER, REPLICATION_SSEC_KEY_MD5_HEADER, REPLICATION_SSEC_ORIGINAL_SIZE_HEADER,
        };
        use rustfs_utils::http::{SUFFIX_REPLICATION_COMPRESSION, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE};

        let with_valid_ssec = || {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            headers.insert(
                REPLICATION_SSEC_ALGORITHM_HEADER
                    .parse::<http::HeaderName>()
                    .expect("algorithm header"),
                HeaderValue::from_static("AES256"),
            );
            headers.insert(
                REPLICATION_SSEC_KEY_MD5_HEADER
                    .parse::<http::HeaderName>()
                    .expect("key md5 header"),
                HeaderValue::from_static("AAAAAAAAAAAAAAAAAAAAAA=="),
            );
            headers
        };

        for (header, value) in [
            (REPLICATION_SSEC_ORIGINAL_SIZE_HEADER, "abc"),
            (REPLICATION_SSEC_ORIGINAL_SIZE_HEADER, "-1"),
            (REPLICATION_SSEC_ORIGINAL_SIZE_HEADER, "9223372036854775808"),
        ] {
            let mut headers = with_valid_ssec();
            headers.insert(
                http::HeaderName::from_bytes(header.as_bytes()).expect("header name"),
                HeaderValue::from_static(value),
            );
            assert!(put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true).is_err());
            assert!(
                put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), false).is_ok(),
                "untrusted transport headers stay inert"
            );
        }
        for size in ["0", "5", "9223372036854775807"] {
            let mut headers = with_valid_ssec();
            headers.insert(
                http::HeaderName::from_bytes(REPLICATION_SSEC_ORIGINAL_SIZE_HEADER.as_bytes()).expect("size header"),
                HeaderValue::from_static(size),
            );
            assert!(put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true).is_ok());
            insert_header(&mut headers, SUFFIX_REPLICATION_COMPRESSION, "not-a-compression-format");
            insert_header(&mut headers, SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE, "5");
            assert!(put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true).is_err());
        }

        // Incomplete or malformed SSE-C identity headers must be rejected when authorized.
        for (algorithm, key_md5) in [
            (None, Some("AAAAAAAAAAAAAAAAAAAAAA==")),
            (Some("AES256"), None),
            (Some("AES256"), Some("   ")),
            (Some("AES128"), Some("AAAAAAAAAAAAAAAAAAAAAA==")),
            (Some("aes256"), Some("AAAAAAAAAAAAAAAAAAAAAA==")),
        ] {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            if let Some(algorithm) = algorithm {
                headers.insert(
                    REPLICATION_SSEC_ALGORITHM_HEADER
                        .parse::<http::HeaderName>()
                        .expect("algorithm header"),
                    HeaderValue::from_str(algorithm).expect("algorithm value"),
                );
            }
            if let Some(key_md5) = key_md5 {
                headers.insert(
                    REPLICATION_SSEC_KEY_MD5_HEADER
                        .parse::<http::HeaderName>()
                        .expect("key md5 header"),
                    HeaderValue::from_str(key_md5).expect("key md5 value"),
                );
            }
            assert!(
                matches!(
                    put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true),
                    Err(StorageError::InvalidArgument(_, _, _))
                ),
                "invalid SSE-C metadata ({algorithm:?}, {key_md5:?}) must fail closed"
            );
            assert!(
                put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), false).is_ok(),
                "untrusted transport headers stay inert"
            );
        }
    }

    #[test]
    fn test_put_opts_from_headers_gates_ssec_passthrough_on_authorization() {
        use rustfs_utils::http::object_encryption_keys::{
            INTERNAL_ENCRYPTION_IV_HEADER, REPLICATION_ENCRYPTION_IV_HEADER, REPLICATION_SSEC_ALGORITHM_HEADER,
            REPLICATION_SSEC_KEY_MD5_HEADER,
        };

        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        headers.insert(
            REPLICATION_SSEC_ALGORITHM_HEADER
                .parse::<http::HeaderName>()
                .expect("header name"),
            HeaderValue::from_static("AES256"),
        );
        headers.insert(
            REPLICATION_SSEC_KEY_MD5_HEADER
                .parse::<http::HeaderName>()
                .expect("header name"),
            HeaderValue::from_static("AAAAAAAAAAAAAAAAAAAAAA=="),
        );
        headers.insert(
            REPLICATION_ENCRYPTION_IV_HEADER
                .parse::<http::HeaderName>()
                .expect("header name"),
            HeaderValue::from_static("iv-value"),
        );

        // Unauthorized: the transport headers must be inert — no restored
        // encryption metadata, no ciphertext-passthrough flag.
        let untrusted = put_opts_from_headers(&headers, HashMap::new()).expect("ordinary PUT options should be created");
        assert!(!untrusted.preserve_ciphertext);
        assert!(!untrusted.user_defined.contains_key(INTERNAL_ENCRYPTION_IV_HEADER));
        assert!(
            !untrusted
                .user_defined
                .contains_key("x-amz-server-side-encryption-customer-algorithm")
        );

        // Authorized: the stored keys are restored and the write path is told
        // the body is already ciphertext.
        let trusted = put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true)
            .expect("authorized replication request should parse");
        assert!(trusted.preserve_ciphertext);
        assert_eq!(
            trusted.user_defined.get(INTERNAL_ENCRYPTION_IV_HEADER).map(String::as_str),
            Some("iv-value")
        );
        assert_eq!(
            trusted
                .user_defined
                .get("x-amz-server-side-encryption-customer-algorithm")
                .map(String::as_str),
            Some("AES256")
        );
        assert_eq!(
            trusted.user_defined.get("x-amz-server-side-encryption").map(String::as_str),
            Some("AES256")
        );
    }

    #[test]
    fn test_put_opts_from_headers_accepts_replication_request_after_authorization() {
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        let valid_mtime = "2024-05-20T10:30:00+08:00";
        insert_header(&mut headers, SUFFIX_SOURCE_MTIME, valid_mtime);
        insert_header(&mut headers, SUFFIX_SOURCE_ETAG, "\"0123456789abcdef0123456789abcdef-3\"");

        let opts = put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true)
            .expect("authorized replication request should parse");

        assert!(opts.replication_request);
        // The replica keeps the source ETag verbatim (quotes trimmed) so the
        // replication HEAD comparison converges after target-side re-encryption.
        assert_eq!(opts.preserve_etag.as_deref(), Some("0123456789abcdef0123456789abcdef-3"));

        let expected_mtime = time::OffsetDateTime::parse(valid_mtime, &time::format_description::well_known::Rfc3339).unwrap();
        assert_eq!(opts.mod_time, Some(expected_mtime));

        let mut headers_invalid_mtime = HeaderMap::new();
        insert_header(&mut headers_invalid_mtime, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(&mut headers_invalid_mtime, SUFFIX_SOURCE_MTIME, "invalid-time");
        let result_invalid = put_opts_from_headers_with_replication_authorization(&headers_invalid_mtime, HashMap::new(), true);
        assert!(result_invalid.is_ok());
        let opts_invalid = result_invalid.unwrap();
        assert!(opts_invalid.replication_request);
        assert!(opts_invalid.mod_time.is_none());
    }

    #[test]
    fn replication_source_time_must_survive_the_metadata_codec() {
        for timestamp in ["1970-01-01T00:00:00Z", "9999-12-31T23:59:59Z", "0001-01-01T00:00:00Z"] {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
            insert_header(&mut headers, SUFFIX_SOURCE_MTIME, timestamp);
            let opts = put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true)
                .expect("invalid source time falls back to server commit time");
            assert!(opts.mod_time.is_none(), "{timestamp}");
        }
        for timestamp in ["1969-12-31T23:59:59Z", "1970-01-01T00:00:00.000000001Z"] {
            let mut headers = HeaderMap::new();
            insert_header(&mut headers, SUFFIX_SOURCE_MTIME, timestamp);
            assert!(
                super::replication_source_mtime(&headers).is_some(),
                "representable time {timestamp} remains readable"
            );
        }
    }

    /// A client PUT must not materialize replication transport or storage
    /// vendor names as bare stored user-metadata keys: outbound replication
    /// forwards bare vendor keys verbatim on a server-authorized request, and
    /// storage-layer helpers inspect bare replication keys in `user_defined`.
    #[test]
    fn test_replication_transport_names_cannot_be_forged_via_user_metadata() {
        let mut headers = HeaderMap::new();
        for name in [
            "x-amz-meta-x-rustfs-source-replication-tagging-timestamp",
            "x-amz-meta-x-minio-source-replication-legalhold-timestamp",
            "x-rustfs-meta-x-rustfs-source-replication-retention-timestamp",
            "x-amz-meta-x-rustfs-source-mtime",
            "x-amz-meta-x-rustfs-replication-ssec-crc",
            "x-minio-meta-x-minio-replication-ssec-crc",
            "x-amz-meta-x-rustfs-replication-ssec-original-size",
            "x-amz-meta-x-rustfs-replication-compression",
            "x-amz-meta-x-minio-replication-compression-actual-size",
            "x-rustfs-meta-x-rustfs-multipart-checksum",
        ] {
            headers.insert(
                http::header::HeaderName::from_static(name),
                HeaderValue::from_static("2026-01-02T03:04:05Z"),
            );
        }

        let metadata = extract_metadata(&headers);

        for forged in [
            "x-rustfs-source-replication-tagging-timestamp",
            "x-minio-source-replication-legalhold-timestamp",
            "x-rustfs-source-replication-retention-timestamp",
            "x-rustfs-source-mtime",
            "x-rustfs-replication-ssec-crc",
            "x-minio-replication-ssec-crc",
            "x-rustfs-replication-ssec-original-size",
            "x-rustfs-replication-compression",
            "x-minio-replication-compression-actual-size",
            "x-rustfs-multipart-checksum",
        ] {
            assert!(
                !metadata.contains_key(forged),
                "{forged} must not be storable as a bare user-metadata key"
            );
            assert_eq!(
                metadata.get(&format!("x-amz-meta-{forged}")).map(String::as_str),
                Some("2026-01-02T03:04:05Z"),
                "{forged} must remain namespaced under x-amz-meta-"
            );
        }

        // Namespaced keys still round-trip back to the client under their original names.
        let filtered = filter_object_metadata(&metadata).expect("user metadata should round-trip");
        for original in [
            "x-rustfs-replication-ssec-crc",
            "x-rustfs-replication-ssec-original-size",
            "x-rustfs-replication-compression",
        ] {
            assert_eq!(
                filtered.get(original).map(String::as_str),
                Some("2026-01-02T03:04:05Z"),
                "{original} must round-trip in client-visible metadata"
            );
        }

        // CopyObject REPLACE / DTO metadata path applies the same case-insensitive namespacing.
        let mut copied = HashMap::from([
            ("X-Rustfs-Replication-Ssec-Crc".to_string(), "forged-crc".to_string()),
            ("X-Rustfs-Replication-Ssec-Original-Size".to_string(), "777".to_string()),
            ("X-Rustfs-Replication-Compression".to_string(), "zstd".to_string()),
            ("x-minio-replication-ssec-crc".to_string(), "forged-minio-crc".to_string()),
            ("department".to_string(), "finance".to_string()),
        ]);
        namespace_reserved_user_metadata(&mut copied);
        for bare in [
            "X-Rustfs-Replication-Ssec-Crc",
            "X-Rustfs-Replication-Ssec-Original-Size",
            "X-Rustfs-Replication-Compression",
            "x-minio-replication-ssec-crc",
        ] {
            assert!(!copied.contains_key(bare), "{bare} must not remain bare");
            assert!(
                copied.contains_key(&format!("x-amz-meta-{bare}")),
                "{bare} must be namespaced under x-amz-meta-"
            );
        }
        assert_eq!(user_metadata(&copied, "department").as_deref(), Some("finance"));
    }

    #[test]
    fn test_put_opts_from_headers_gates_replication_timestamp_persistence_on_authorization() {
        // Sender-side LWW state (replication_target_boundary.rs) is read back
        // from these internal metadata keys, so an authorized replication PUT
        // must persist the inbound timestamp headers; an unauthorized client
        // must not be able to forge them.
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(&mut headers, "source-replication-tagging-timestamp", "2026-01-02T03:04:05Z");
        insert_header(&mut headers, "source-replication-retention-timestamp", "2026-01-02T03:04:06Z");
        insert_header(&mut headers, "source-replication-legalhold-timestamp", "2026-01-02T03:04:07Z");

        let untrusted = put_opts_from_headers(&headers, HashMap::new()).expect("ordinary PUT options should be created");
        for suffix in [
            "tagging-timestamp",
            "objectlock-retention-timestamp",
            "objectlock-legalhold-timestamp",
        ] {
            assert!(
                rustfs_utils::http::get_str(&untrusted.user_defined, suffix).is_none(),
                "unauthorized clients must not persist the {suffix} internal key"
            );
        }
        assert!(untrusted.replication_tagging_timestamp.is_none());
        assert!(untrusted.replication_retention_timestamp.is_none());
        assert!(untrusted.replication_legalhold_timestamp.is_none());

        let trusted = put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true)
            .expect("authorized replication request should parse");
        let parse = |value: &str| {
            time::OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).expect("valid RFC3339")
        };
        assert_eq!(trusted.replication_tagging_timestamp, Some(parse("2026-01-02T03:04:05Z")));
        assert_eq!(trusted.replication_retention_timestamp, Some(parse("2026-01-02T03:04:06Z")));
        assert_eq!(trusted.replication_legalhold_timestamp, Some(parse("2026-01-02T03:04:07Z")));
        for (suffix, expected) in [
            ("tagging-timestamp", "2026-01-02T03:04:05Z"),
            ("objectlock-retention-timestamp", "2026-01-02T03:04:06Z"),
            ("objectlock-legalhold-timestamp", "2026-01-02T03:04:07Z"),
        ] {
            assert_eq!(
                rustfs_utils::http::get_str(&trusted.user_defined, suffix).as_deref(),
                Some(expected),
                "authorized replication must persist the {suffix} internal key"
            );
        }
    }

    #[test]
    fn test_complete_multipart_opts_persist_replication_timestamps_when_authorized() {
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(&mut headers, "replication-actual-object-size", "1");
        insert_header(&mut headers, "source-replication-tagging-timestamp", "2026-01-02T03:04:05Z");
        insert_header(&mut headers, "source-replication-retention-timestamp", "2026-01-02T03:04:06Z");
        insert_header(&mut headers, "source-replication-legalhold-timestamp", "2026-01-02T03:04:07Z");

        let untrusted = get_complete_multipart_upload_opts(&headers).expect("ordinary multipart options should be created");
        for suffix in [
            "tagging-timestamp",
            "objectlock-retention-timestamp",
            "objectlock-legalhold-timestamp",
        ] {
            assert!(
                rustfs_utils::http::get_str(&untrusted.user_defined, suffix).is_none(),
                "unauthorized multipart completes must not persist the {suffix} internal key"
            );
        }

        let trusted = get_complete_multipart_upload_opts_with_replication_authorization(&headers, true)
            .expect("authorized multipart complete should parse");
        for (suffix, expected) in [
            ("tagging-timestamp", "2026-01-02T03:04:05Z"),
            ("objectlock-retention-timestamp", "2026-01-02T03:04:06Z"),
            ("objectlock-legalhold-timestamp", "2026-01-02T03:04:07Z"),
        ] {
            assert_eq!(
                rustfs_utils::http::get_str(&trusted.user_defined, suffix).as_deref(),
                Some(expected),
                "authorized multipart completes must persist the {suffix} internal key"
            );
        }
        assert!(trusted.replication_tagging_timestamp.is_some());
        assert!(trusted.replication_retention_timestamp.is_some());
        assert!(trusted.replication_legalhold_timestamp.is_some());
    }

    #[test]
    fn test_put_opts_from_headers_with_replica_status() {
        let mut headers = HeaderMap::new();
        headers.insert(
            AMZ_BUCKET_REPLICATION_STATUS,
            HeaderValue::from_static(ReplicationStatusType::Replica.as_str()),
        );

        let opts = put_opts_from_headers(&headers, HashMap::new()).expect("replica status header should be ignored");

        assert_eq!(opts.delete_marker_replication_status(), ReplicationStatusType::Empty);
        assert!(
            !opts
                .user_defined
                .keys()
                .any(|key| key.eq_ignore_ascii_case(AMZ_BUCKET_REPLICATION_STATUS)),
            "an unauthorized client must not forge a persisted REPLICA status"
        );

        let authorized = put_opts_from_headers_with_replication_authorization(&headers, HashMap::new(), true)
            .expect("authorized replica status header should parse");
        assert_eq!(authorized.delete_marker_replication_status(), ReplicationStatusType::Replica);
        // The status must reach the object metadata: the read side derives
        // ObjectInfo::replication_status from this key and the scanner's
        // anti-cascade guard consumes it.
        assert_eq!(
            authorized.user_defined.get(AMZ_BUCKET_REPLICATION_STATUS).map(String::as_str),
            Some(ReplicationStatusType::Replica.as_str()),
            "authorized inbound replication must persist REPLICA into object metadata"
        );
    }

    #[tokio::test]
    async fn test_put_opts_only_accepts_replication_source_headers_after_authorization() {
        let source_version_id = Uuid::new_v4().to_string();
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_VERSION_ID, source_version_id.clone());
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        headers.insert(
            AMZ_BUCKET_REPLICATION_STATUS,
            HeaderValue::from_static(ReplicationStatusType::Replica.as_str()),
        );

        let untrusted = put_opts("test-bucket", "test-object", None, &headers, HashMap::new())
            .await
            .expect("ordinary PUT options should be created");
        assert_eq!(untrusted.version_id, None);
        assert!(!untrusted.replication_request);
        assert_eq!(untrusted.delete_marker_replication_status(), ReplicationStatusType::Empty);

        let trusted = put_opts_with_replication_authorization("test-bucket", "test-object", None, &headers, HashMap::new(), true)
            .await
            .expect("authorized replication PUT options should be created");
        assert_eq!(trusted.version_id.as_deref(), Some(source_version_id.as_str()));
        assert!(trusted.replication_request);
        assert_eq!(trusted.delete_marker_replication_status(), ReplicationStatusType::Replica);
    }

    #[test]
    fn test_complete_multipart_opts_with_replica_status() {
        let mut headers = HeaderMap::new();
        headers.insert(
            AMZ_BUCKET_REPLICATION_STATUS,
            HeaderValue::from_static(ReplicationStatusType::Replica.as_str()),
        );

        let opts = get_complete_multipart_upload_opts(&headers).expect("replica status header should be ignored");

        assert_eq!(opts.delete_marker_replication_status(), ReplicationStatusType::Empty);
        assert!(
            !opts
                .user_defined
                .keys()
                .any(|key| key.eq_ignore_ascii_case(AMZ_BUCKET_REPLICATION_STATUS)),
            "an unauthorized client must not forge a persisted REPLICA status"
        );

        let authorized = get_complete_multipart_upload_opts_with_replication_authorization(&headers, true)
            .expect("authorized replica status header should parse");
        assert!(
            !authorized.replication_request,
            "REPLICA-only compatibility requests intentionally omit the source-request marker"
        );
        assert_eq!(authorized.delete_marker_replication_status(), ReplicationStatusType::Replica);
        // For multipart the on-disk stamp actually comes from the SAME header
        // at initiate time (create-multipart builds its options through
        // put_opts_with_replication_authorization and persists user_defined
        // into the upload's metadata); the completion-time insert asserted
        // here feeds the anti-cascade must_replicate check on completion.
        assert_eq!(
            authorized.user_defined.get(AMZ_BUCKET_REPLICATION_STATUS).map(String::as_str),
            Some(ReplicationStatusType::Replica.as_str()),
            "authorized inbound multipart completion must carry REPLICA in its metadata"
        );
    }

    #[test]
    fn test_complete_multipart_opts_preserves_authorized_replication_mtime() {
        let source_mtime = "2024-05-20T10:30:00+08:00";
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_REQUEST, "true");
        insert_header(&mut headers, SUFFIX_SOURCE_MTIME, source_mtime);
        insert_header(&mut headers, SUFFIX_SOURCE_ETAG, "\"0123456789abcdef0123456789abcdef-3\"");

        let untrusted = get_complete_multipart_upload_opts(&headers)
            .expect("ordinary multipart completion options should ignore replication headers");
        assert!(!untrusted.replication_request);
        assert!(untrusted.mod_time.is_none());
        assert!(untrusted.preserve_etag.is_none());

        let authorized = get_complete_multipart_upload_opts_with_replication_authorization(&headers, true)
            .expect("authorized multipart replication options should parse");
        let expected = time::OffsetDateTime::parse(source_mtime, &time::format_description::well_known::Rfc3339)
            .expect("test source mtime should be valid");
        assert!(authorized.replication_request);
        assert_eq!(authorized.mod_time, Some(expected));
        assert_eq!(authorized.preserve_etag.as_deref(), Some("0123456789abcdef0123456789abcdef-3"));

        insert_header(&mut headers, SUFFIX_SOURCE_MTIME, "invalid-time");
        let invalid = get_complete_multipart_upload_opts_with_replication_authorization(&headers, true)
            .expect("invalid replication mtime should keep existing fallback behavior");
        assert!(invalid.replication_request);
        assert!(invalid.mod_time.is_none());
    }

    #[test]
    fn test_get_default_opts_with_metadata() {
        let headers = create_test_headers();
        let metadata = create_test_metadata();

        let result = get_default_opts(&headers, metadata, false);

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(!opts.user_defined.is_empty());
        let user_defined = opts.user_defined;
        assert_eq!(user_defined.get("key1"), Some(&"value1".to_string()));
        assert_eq!(user_defined.get("key2"), Some(&"value2".to_string()));
    }

    #[test]
    fn test_get_default_opts_without_metadata() {
        let headers = create_test_headers();

        let result = get_default_opts(&headers, HashMap::new(), false);

        assert!(result.is_ok());
        let opts = result.unwrap();
        assert!(opts.user_defined.is_empty());
    }

    #[test]
    fn test_extract_metadata_basic() {
        let headers = create_test_headers();

        let metadata = extract_metadata(&headers);

        assert!(metadata.contains_key("content-type"));
        assert_eq!(metadata.get("content-type"), Some(&"application/json".to_string()));
        assert!(metadata.contains_key("cache-control"));
        assert_eq!(metadata.get("cache-control"), Some(&"no-cache".to_string()));
        assert_eq!(user_metadata(&metadata, "custom").as_deref(), Some("custom-value"));
        assert_eq!(user_metadata(&metadata, "internal").as_deref(), Some("internal-value"));
    }

    #[test]
    fn test_extract_metadata_from_mime_amz_meta() {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-meta-user-id", HeaderValue::from_static("12345"));
        headers.insert("x-amz-meta-project", HeaderValue::from_static("test-project"));
        headers.insert("x-amz-meta-", HeaderValue::from_static("empty-key")); // Should be ignored

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(user_metadata(&metadata, "user-id").as_deref(), Some("12345"));
        assert_eq!(user_metadata(&metadata, "project").as_deref(), Some("test-project"));
        assert_eq!(metadata.len(), 3, "the empty key is not stored beside the two keys and the content type");
    }

    #[test]
    fn user_metadata_encoded_words_are_decoded_once_for_storage() {
        let mut headers = HeaderMap::new();
        let words = HeaderValue::from_static("=?UTF-8?B?5Lit?=   =?UTF-8?B?5paH?=");
        headers.insert("x-amz-meta-caption", words.clone());
        headers.insert("x-minio-meta-alias", words);
        headers.insert("x-amz-meta-literal", HeaderValue::from_static("=?UTF-8?Q?=3D=3FUTF-8=3FB=3F5Lit=3F=3D?="));
        headers.insert("x-amz-meta-plain", HeaderValue::from_static("ordinary text"));
        headers.insert("x-amz-meta-old", HeaderValue::from_static("=?malformed"));
        // The typed request metadata reaches storage through the same namespacing step.
        let mut metadata = HashMap::from([("caption".to_owned(), "中文".to_owned())]);
        namespace_reserved_user_metadata(&mut metadata);
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(user_metadata(&metadata, "caption").as_deref(), Some("中文"));
        // Its decoded text is itself an encoded-word; keeping the wire form lets readback decode once.
        assert_eq!(
            user_metadata(&metadata, "literal").as_deref(),
            Some("=?UTF-8?Q?=3D=3FUTF-8=3FB=3F5Lit=3F=3D?=")
        );
        let alias = user_metadata(&metadata, "alias").expect("stored literal");
        assert_eq!(
            rustfs_gateway_http::decode_metadata_value(&alias).expect("escaped literal"),
            "=?UTF-8?B?5Lit?=   =?UTF-8?B?5paH?="
        );
        assert_eq!(user_metadata(&metadata, "plain").as_deref(), Some("ordinary text"));
        assert_eq!(user_metadata(&metadata, "old").as_deref(), Some("=?malformed"));
        assert_eq!(
            metadata.len(),
            6,
            "the raw header overlays the typed caption instead of adding a second key"
        );
    }

    #[test]
    fn legacy_encoded_words_are_decoded_once_for_response_metadata() {
        let short_word = "=?UTF-8?B?w7xidW5nLnR4dA==?=";
        let long_name = "Überprüfung der Qualitätsdokumentation für 2026.pdf";
        let long_word = format!("=?UTF-8?B?{}?=", base64_simd::STANDARD.encode_to_string(long_name.as_bytes()));
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-meta-short", HeaderValue::from_static(short_word));
        headers.insert("x-amz-meta-long", HeaderValue::from_str(&long_word).expect("ASCII encoded word"));
        headers.insert("x-amz-meta-literal", HeaderValue::from_static("=?UTF-8?Q?=3D=3FUTF-8=3FB=3F5Lit=3F=3D?="));
        headers.insert("x-amz-meta-caption", HeaderValue::from_static("=?UTF-8?B?5Lit5paH?="));
        headers.insert("x-minio-meta-alias", HeaderValue::from_static("=?UTF-8?B?5Lit?=   =?UTF-8?B?5paH?="));
        headers.insert("x-rustfs-meta-alias2", HeaderValue::from_static("=?UTF-8?B?5Lit?="));
        let mut stored = HashMap::new();
        extract_metadata_from_mime(&headers, &mut stored);
        // RustFS 1.0.x stored the client's wire words without decoding them.
        stored.insert("legacy-short".to_owned(), short_word.to_owned());
        stored.insert("legacy-long".to_owned(), long_word);
        stored.insert("legacy-malformed".to_owned(), "=?malformed".to_owned());

        let visible = super::collect_object_metadata_btree(std::sync::Arc::new(stored));
        for (key, expected) in [
            ("short", "übung.txt"),
            ("long", long_name),
            ("caption", "中文"),
            ("alias", "=?UTF-8?B?5Lit?=   =?UTF-8?B?5paH?="),
            ("literal", "=?UTF-8?B?5Lit?="),
            ("alias2", "=?UTF-8?B?5Lit?="),
            ("legacy-short", "übung.txt"),
            ("legacy-long", long_name),
            ("legacy-malformed", "=?malformed"),
        ] {
            assert_eq!(visible.get(key).map(String::as_str), Some(expected), "{key}");
            let header = rustfs_gateway_http::encode_metadata_value(expected).expect("response metadata encodes");
            assert!(header.split(' ').all(|word| word.len() <= 75), "{key}: {header}");
            assert_eq!(
                rustfs_gateway_http::decode_metadata_value(&header)
                    .expect("response metadata decodes")
                    .as_ref(),
                expected,
                "{key}"
            );
        }
        let short_header = rustfs_gateway_http::encode_metadata_value(&visible["legacy-short"]).expect("encoded");
        assert_eq!(
            short_header.as_ref(),
            short_word,
            "1.0.x metadata reads back as the same single encoded word"
        );
    }

    #[test]
    fn previous_release_metadata_words_decode_once_without_changing_the_snapshot() {
        let stored = HashMap::from([
            ("name".to_owned(), "=?UTF-8?B?w7xidW5nLnR4dA==?=".to_owned()),
            ("x-amz-meta-split".to_owned(), "=?UTF-8?B?5Lit?=  =?UTF-8?B?5paH?=".to_owned()),
            ("literal".to_owned(), "=?UTF-8?Q?=3D=3FUTF-8=3FB=3F5Lit=3F=3D?=".to_owned()),
            ("malformed".to_owned(), "=?UTF-8?B?!?=".to_owned()),
            ("mixed".to_owned(), "=?UTF-8?B?5Lit?=+ordinary+ =?UTF-8?B?5paH?=".to_owned()),
        ]);
        let snapshot = std::sync::Arc::new(stored.clone());
        let shared = super::collect_object_metadata_btree(snapshot.clone());
        assert_eq!(*snapshot, stored);
        let owned = super::collect_object_metadata_btree(snapshot);
        assert_eq!(owned, shared);
        assert_eq!(owned["name"], "übung.txt");
        assert_eq!(owned["split"], "中文");
        assert_eq!(owned["literal"], "=?UTF-8?B?5Lit?=");
        assert_eq!(owned["malformed"], stored["malformed"]);
        assert_eq!(owned["mixed"], stored["mixed"]);
    }

    #[test]
    fn transferring_metadata_as_typed_fields_does_not_add_an_encoding_layer() {
        let legacy = "=?UTF-8?B?5Lit?=";
        let mut source = HashMap::from([
            ("legacy".to_owned(), legacy.to_owned()),
            ("nested".to_owned(), "=?UTF-8?Q?=3D=3FUTF-8=3FB=3F5Lit=3F=3D?=".to_owned()),
        ]);
        for _ in 0..3 {
            let visible = super::collect_object_metadata_btree(std::sync::Arc::new(source));
            assert_eq!(visible["legacy"], "中");
            assert_eq!(visible["nested"], legacy);
            source = visible.into_iter().collect();
            namespace_reserved_user_metadata(&mut source);
        }
    }

    #[test]
    fn readback_does_not_reinterpret_fragments_in_literal_metadata() {
        for value in [
            "before =?UTF-8?B?5Lit?= after",
            "=?UTF-8?B?5Lit?= after",
            "before =?UTF-8?B?5Lit?=",
            "=?UTF-8?B?5Lit?= text =?UTF-8?B?5paH?=",
            "=?UTF-8?B?5Lit?==?UTF-8?B?5paH?=",
            "=?UTF-8?B?5Lit?=  =?UTF-8?B?invalid?=",
            "=?UTF-8?B?Cg==?=",
        ] {
            assert_eq!(super::response_user_metadata_value(value.to_owned()), value);
        }
    }

    #[test]
    fn typed_and_archive_literal_words_survive_storage_and_readback() {
        let literal = "=?UTF-8?B?5Lit?=";
        let mut typed = HashMap::from([("name".to_owned(), literal.to_owned())]);
        namespace_reserved_user_metadata(&mut typed);
        let mut archive = HashMap::new();
        super::preserve_unclassified_user_metadata(&mut archive, "name", literal);
        for metadata in [typed, archive] {
            let visible = super::collect_object_metadata_btree(std::sync::Arc::new(metadata));
            assert_eq!(visible["name"], literal);
        }
    }

    #[test]
    fn test_extract_metadata_from_mime_rustfs_meta() {
        let mut headers = HeaderMap::new();
        headers.insert("x-rustfs-meta-internal-id", HeaderValue::from_static("67890"));
        headers.insert("x-rustfs-meta-category", HeaderValue::from_static("documents"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(user_metadata(&metadata, "internal-id").as_deref(), Some("67890"));
        assert_eq!(user_metadata(&metadata, "category").as_deref(), Some("documents"));
    }

    #[test]
    fn test_extract_metadata_from_mime_minio_meta() {
        let mut headers = HeaderMap::new();
        headers.insert("x-minio-meta-origin", HeaderValue::from_static("gateway"));
        headers.insert("x-minio-meta-source-id", HeaderValue::from_static("abc123"));
        headers.insert("x-minio-meta-", HeaderValue::from_static("empty-key"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(user_metadata(&metadata, "origin").as_deref(), Some("gateway"));
        assert_eq!(user_metadata(&metadata, "source-id").as_deref(), Some("abc123"));
        assert_eq!(metadata.len(), 3, "the empty key is not stored beside the two keys and the content type");
    }

    #[test]
    fn test_extract_metadata_from_mime_supported_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("text/plain"));
        headers.insert("cache-control", HeaderValue::from_static("max-age=3600"));
        headers.insert("content-language", HeaderValue::from_static("en-US"));
        headers.insert("content-encoding", HeaderValue::from_static("gzip"));
        headers.insert("content-disposition", HeaderValue::from_static("attachment"));
        headers.insert("x-amz-storage-class", HeaderValue::from_static("STANDARD"));
        headers.insert("x-amz-tagging", HeaderValue::from_static("key1=value1&key2=value2"));
        headers.insert("expires", HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"));
        headers.insert("x-amz-replication-status", HeaderValue::from_static("COMPLETED"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(metadata.get("content-type"), Some(&"text/plain".to_string()));
        assert_eq!(metadata.get("cache-control"), Some(&"max-age=3600".to_string()));
        assert_eq!(metadata.get("content-language"), Some(&"en-US".to_string()));
        assert_eq!(metadata.get("content-encoding"), Some(&"gzip".to_string()));
        assert_eq!(metadata.get("content-disposition"), Some(&"attachment".to_string()));
        assert_eq!(metadata.get("x-amz-storage-class"), Some(&"STANDARD".to_string()));
        assert_eq!(metadata.get("x-amz-tagging"), Some(&"key1=value1&key2=value2".to_string()));
        assert_eq!(metadata.get("expires"), Some(&"Wed, 21 Oct 2015 07:28:00 GMT".to_string()));
        assert_eq!(metadata.get("x-amz-replication-status"), Some(&"COMPLETED".to_string()));
    }

    /// Issue #1857: SigV4 streaming sends Content-Encoding: aws-chunked. Per AWS S3,
    /// this is a request-side transfer encoding and must not be stored or returned.
    /// This test verifies: (1) "aws-chunked" alone is not persisted;
    /// (2) when combined with real encoding (e.g. gzip), only the real encoding is stored;
    /// (3) case-insensitive stripping of aws-chunked.
    #[test]
    fn test_content_encoding_aws_chunked_not_persisted_issue_1857() {
        let cases: &[(&str, Option<&str>)] = &[
            ("aws-chunked", None),
            ("AWS-CHUNKED", None),
            ("aws-chunked ", None),
            ("gzip, aws-chunked", Some("gzip")),
            ("aws-chunked, gzip", Some("gzip")),
            ("gzip", Some("gzip")),
            ("zstd", Some("zstd")),
        ];

        for (header_value, expected) in cases {
            let mut headers = HeaderMap::new();
            headers.insert("content-encoding", HeaderValue::from_static(header_value));

            let mut metadata = HashMap::new();
            extract_metadata_from_mime(&headers, &mut metadata);

            match expected {
                None => assert!(
                    !metadata.contains_key("content-encoding"),
                    "content-encoding {:?} should not be persisted, got metadata keys: {:?}",
                    header_value,
                    metadata.keys().collect::<Vec<_>>()
                ),
                Some(exp) => assert_eq!(
                    metadata.get("content-encoding"),
                    Some(&exp.to_string()),
                    "content-encoding {:?} should be normalized to {:?}",
                    header_value,
                    exp
                ),
            }
        }
    }

    #[test]
    fn test_extract_metadata_from_mime_default_content_type() {
        let headers = HeaderMap::new();

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(metadata.get("content-type"), Some(&"binary/octet-stream".to_string()));
    }

    #[test]
    fn test_extract_metadata_from_mime_existing_content_type() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("application/json"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(metadata.get("content-type"), Some(&"application/json".to_string()));
    }

    #[test]
    fn test_extract_metadata_from_mime_unicode_values() {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-meta-chinese", HeaderValue::from_bytes("test-value".as_bytes()).unwrap());
        headers.insert("x-rustfs-meta-emoji", HeaderValue::from_bytes("🚀".as_bytes()).unwrap());

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(user_metadata(&metadata, "chinese").as_deref(), Some("test-value"));
        assert_eq!(user_metadata(&metadata, "emoji").as_deref(), Some("🚀"));
    }

    #[test]
    fn test_extract_metadata_from_mime_unsupported_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("authorization", HeaderValue::from_static("Bearer token"));
        headers.insert("host", HeaderValue::from_static("example.com"));
        headers.insert("user-agent", HeaderValue::from_static("test-agent"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        // These headers should not be included in metadata
        assert!(!metadata.contains_key("authorization"));
        assert!(!metadata.contains_key("host"));
        assert!(!metadata.contains_key("user-agent"));
        // But default content-type should be added
        assert_eq!(metadata.get("content-type"), Some(&"binary/octet-stream".to_string()));
    }

    #[test]
    fn test_supported_headers_constant() {
        let expected_headers = vec![
            "content-type",
            "cache-control",
            "content-language",
            "content-encoding",
            "content-disposition",
            "x-amz-storage-class",
            "x-amz-tagging",
            "expires",
            "x-amz-replication-status",
            AMZ_OBJECT_LOCK_MODE_LOWER,
            AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER,
            AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER,
        ];

        assert_eq!(*SUPPORTED_HEADERS, expected_headers);
        assert_eq!(SUPPORTED_HEADERS.len(), 12);
    }

    #[test]
    fn test_extract_metadata_empty_headers() {
        let headers = HeaderMap::new();

        let metadata = extract_metadata(&headers);

        // Should only contain default content-type
        assert_eq!(metadata.len(), 1);
        assert_eq!(metadata.get("content-type"), Some(&"binary/octet-stream".to_string()));
    }

    #[test]
    fn test_extract_metadata_mixed_headers() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("application/xml"));
        headers.insert("x-amz-meta-version", HeaderValue::from_static("1.0"));
        headers.insert("x-rustfs-meta-source", HeaderValue::from_static("upload"));
        headers.insert("x-minio-meta-origin", HeaderValue::from_static("replication"));
        headers.insert("cache-control", HeaderValue::from_static("public"));
        headers.insert("authorization", HeaderValue::from_static("Bearer xyz")); // Should be ignored

        let metadata = extract_metadata(&headers);

        assert_eq!(metadata.get("content-type"), Some(&"application/xml".to_string()));
        assert_eq!(user_metadata(&metadata, "version").as_deref(), Some("1.0"));
        assert_eq!(user_metadata(&metadata, "source").as_deref(), Some("upload"));
        assert_eq!(user_metadata(&metadata, "origin").as_deref(), Some("replication"));
        assert_eq!(metadata.get("cache-control"), Some(&"public".to_string()));
        assert!(!metadata.contains_key("authorization"));
    }

    #[test]
    fn test_extract_metadata_from_mime_with_parquet_object_name() {
        let headers = HeaderMap::new();
        let mut metadata = HashMap::new();

        extract_metadata_from_mime_with_object_name(&headers, &mut metadata, false, Some("data/test.parquet"));

        assert_eq!(metadata.get("content-type"), Some(&"application/vnd.apache.parquet".to_string()));
    }

    #[test]
    fn test_extract_metadata_from_mime_with_various_data_formats() {
        let test_cases = vec![
            ("data.parquet", "application/vnd.apache.parquet"),
            ("data.PARQUET", "application/vnd.apache.parquet"), // Test case insensitive
            ("file.avro", "application/avro"),
            ("file.orc", "application/orc"),
            ("file.feather", "application/feather"),
            ("file.arrow", "application/arrow"),
            ("file.json", "application/json"),
            ("file.csv", "text/csv"),
            ("file.txt", "text/plain"),
            ("file.unknownext", "application/octet-stream"), // Use truly unknown extension
        ];

        for (filename, expected_content_type) in test_cases {
            let headers = HeaderMap::new();
            let mut metadata = HashMap::new();

            extract_metadata_from_mime_with_object_name(&headers, &mut metadata, false, Some(filename));

            assert_eq!(
                metadata.get("content-type"),
                Some(&expected_content_type.to_string()),
                "Failed for filename: {filename}"
            );
        }
    }

    #[test]
    fn test_extract_metadata_from_mime_with_existing_content_type() {
        let mut headers = HeaderMap::new();
        headers.insert("content-type", HeaderValue::from_static("custom/type"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime_with_object_name(&headers, &mut metadata, false, Some("test.parquet"));

        // Should preserve existing content-type, not overwrite
        assert_eq!(metadata.get("content-type"), Some(&"custom/type".to_string()));
    }

    #[test]
    fn response_metadata_reuses_bare_and_prefixed_fields_without_exposing_internal_keys() {
        let metadata = HashMap::from([
            ("project".to_owned(), "test".to_owned()),
            ("X-Minio-Meta-Origin".to_owned(), "legacy".to_owned()),
            ("x-rustfs-meta-id".to_owned(), "native".to_owned()),
            ("x-amz-meta-db".to_owned(), "v1".to_owned()),
            ("x-amz-meta-internal-ignored".to_owned(), "hidden".to_owned()),
            ("content-type".to_owned(), "application/json".to_owned()),
            ("x-amz-meta-".to_owned(), "empty suffix".to_owned()),
        ]);
        let before = metadata
            .iter()
            .map(|(k, v)| (k.clone(), (k.as_ptr(), v.as_ptr())))
            .collect::<HashMap<_, _>>();
        let visible = super::collect_object_metadata_btree(std::sync::Arc::new(metadata));
        assert_eq!(visible.len(), 4);
        for (stored, name, value) in [
            ("project", "project", "test"),
            ("X-Minio-Meta-Origin", "Origin", "legacy"),
            ("x-rustfs-meta-id", "id", "native"),
            ("x-amz-meta-db", "db", "v1"),
        ] {
            let (key, field) = visible.get_key_value(name).expect("visible field");
            assert_eq!(field, value);
            assert_eq!((key.as_ptr(), field.as_ptr()), before[stored], "copied {stored}");
        }
    }

    #[test]
    fn response_metadata_keeps_the_same_winner_for_duplicate_user_names() {
        let metadata = HashMap::from([
            ("colour".to_owned(), "red".to_owned()),
            ("x-amz-meta-colour".to_owned(), "green".to_owned()),
            ("x-minio-meta-colour".to_owned(), "blue".to_owned()),
        ]);
        let old = filter_object_metadata(&metadata).expect("user metadata");
        let shared = std::sync::Arc::new(metadata.clone());
        let copy = super::collect_object_metadata_btree(std::sync::Arc::clone(&shared));
        assert_eq!(copy.get("colour"), old.get("colour"));
        assert_eq!(*shared, metadata);
        let visible = super::collect_object_metadata_btree(std::sync::Arc::new(metadata));
        assert_eq!(visible.len(), 1);
        assert_eq!(visible.get("colour"), old.get("colour"));
    }

    #[test]
    fn test_filter_object_metadata_excludes_standard_headers() {
        let mut metadata = HashMap::new();
        metadata.insert("content-type".to_string(), "application/octet-stream".to_string());
        metadata.insert("content-disposition".to_string(), "inline".to_string());
        metadata.insert("cache-control".to_string(), "no-cache".to_string());
        metadata.insert("x-amz-storage-class".to_string(), "STANDARD".to_string());
        metadata.insert("custom-key".to_string(), "custom-value".to_string());

        let filtered = filter_object_metadata(&metadata).unwrap();

        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered.get("custom-key"), Some(&"custom-value".to_string()));
        assert!(!filtered.contains_key("content-type"));
        assert!(!filtered.contains_key("content-disposition"));
        assert!(!filtered.contains_key("cache-control"));
        assert!(!filtered.contains_key("x-amz-storage-class"));
    }

    #[test]
    fn test_filter_object_metadata_returns_none_for_only_content_type() {
        let mut metadata = HashMap::new();
        metadata.insert("content-type".to_string(), "application/octet-stream".to_string());

        let filtered = filter_object_metadata(&metadata);
        assert!(filtered.is_none(), "content-type must not be exposed as user metadata");
    }

    #[test]
    fn test_filter_object_metadata_excludes_case_insensitive_system_headers() {
        let mut metadata = HashMap::new();
        metadata.insert("Content-Type".to_string(), "application/octet-stream".to_string());
        metadata.insert("X-Amz-Storage-Class".to_string(), "STANDARD".to_string());
        metadata.insert("X-RustFS-Internal-Healing".to_string(), "true".to_string());
        metadata.insert("X-Minio-Encryption-Iv".to_string(), "secret".to_string());
        metadata.insert("custom-key".to_string(), "custom-value".to_string());

        let filtered = filter_object_metadata(&metadata).expect("user metadata should remain");

        assert_eq!(filtered.len(), 1);
        assert_eq!(filtered.get("custom-key"), Some(&"custom-value".to_string()));
    }

    /// An empty Object Lock mode or retain-until date is never handed back as
    /// user metadata, whatever its casing; an empty user value is.
    #[test]
    fn empty_object_lock_values_are_not_user_metadata() {
        for key in [
            "x-amz-object-lock-mode",
            "X-Amz-Object-Lock-Mode",
            "x-amz-object-lock-retain-until-date",
            "X-AMZ-OBJECT-LOCK-RETAIN-UNTIL-DATE",
        ] {
            assert!(s3_user_metadata_key(key).is_none(), "{key:?} must be skipped");
        }
        assert_eq!(s3_user_metadata_key("object-lock-mode"), Some("object-lock-mode"));
    }

    /// Guards the switch to `rustfs_utils::http::starts_with_ignore_ascii_case`:
    /// a mixed-case internal key must still be classified as internal (never passed
    /// through as user metadata), and a key shorter than the prefix must still fall
    /// through to the user-metadata path instead of being swallowed as internal.
    #[test]
    fn test_internal_prefix_matching_is_case_insensitive_and_length_aware() {
        for key in [
            "X-RustFS-Internal-Healing",
            "x-rustfs-internal-healing",
            "X-MINIO-INTERNAL-compression",
            "X-RustFS-Encryption-Algorithm",
            "X-Minio-Encryption-Iv",
            "X-Amz-Storage-Class",
        ] {
            assert!(
                s3_user_metadata_key(key).is_none(),
                "{key} must be classified as internal/reserved regardless of casing"
            );
            assert!(is_reserved_user_metadata_key(key), "{key} must stay reserved on the write side");
        }

        // Shorter than every internal prefix, so nothing may match: these are plain
        // user metadata keys and must survive. The encryption-prefix case is sliced
        // from the real constant (rather than a hand-typed truncation) so it doesn't
        // spell out a dictionary word fragment that trips the typo checker.
        let short_encryption_prefix = &RUSTFS_ENCRYPTION_PREFIX[..RUSTFS_ENCRYPTION_PREFIX.len() - 2];
        for key in [
            "",
            "x",
            "x-rustfs-interna",
            "x-minio-interna",
            short_encryption_prefix,
            "x-am",
        ] {
            assert!(
                s3_user_metadata_key(key).is_some(),
                "{key:?} is shorter than any internal prefix and must not be skipped"
            );
        }
        // The write side reserves the full `x-rustfs-` / `x-minio-` vendor
        // namespaces, so truncated internal prefixes remain namespaced under
        // `x-amz-meta-`; only keys outside those namespaces stay bare.
        for key in ["x-rustfs-interna", "x-minio-interna", short_encryption_prefix] {
            assert!(
                is_reserved_user_metadata_key(key),
                "{key:?} is in a vendor namespace and must stay reserved"
            );
        }
        for key in ["", "x", "x-am", "x-rustfs", "x-minio"] {
            assert!(!is_reserved_user_metadata_key(key), "{key:?} must not be treated as reserved");
        }

        let metadata = HashMap::from([
            ("X-RustFS-Internal-Healing".to_string(), "true".to_string()),
            ("x-rustfs-interna".to_string(), "user-value".to_string()),
        ]);
        let filtered = filter_object_metadata(&metadata).expect("user metadata should remain");
        assert_eq!(filtered, HashMap::from([("x-rustfs-interna".to_string(), "user-value".to_string())]));
    }

    /// The stored key is the build's on-disk contract; the key a client reads
    /// back is the same in every build.
    #[test]
    fn user_metadata_is_stored_under_the_key_the_build_interoperates_with() {
        let stored_key = if cfg!(feature = "m-compatible") {
            // MinIO answers a stored key without the prefix as a plain header
            // named after it, never as `x-amz-meta-*`.
            "x-amz-meta-purpose"
        } else {
            "purpose"
        };

        let mut typed = HashMap::from([("purpose".to_owned(), "compat".to_owned())]);
        namespace_reserved_user_metadata(&mut typed);
        assert_eq!(typed, HashMap::from([(stored_key.to_owned(), "compat".to_owned())]));

        let mut headers = HeaderMap::new();
        headers.insert("x-amz-meta-purpose", HeaderValue::from_static("compat"));
        let mut from_headers = typed.clone();
        extract_metadata_from_mime(&headers, &mut from_headers);
        assert_eq!(from_headers.get(stored_key).map(String::as_str), Some("compat"));
        assert_eq!(
            from_headers.keys().filter(|key| key.ends_with("purpose")).count(),
            1,
            "the typed input and the raw header land on one stored key"
        );

        let mut unclassified = HashMap::new();
        preserve_unclassified_user_metadata(&mut unclassified, "purpose", "compat");
        assert_eq!(unclassified, HashMap::from([(stored_key.to_owned(), "compat".to_owned())]));

        assert_eq!(
            filter_object_metadata(&from_headers),
            Some(HashMap::from([("purpose".to_owned(), "compat".to_owned())]))
        );

        // Namespaced, an `internal-*` key would sit in the legacy internal
        // namespace the read side hides, so every build stores it bare: reading
        // back what was just written comes before being visible to MinIO.
        for key in ["internal-id", "Internal-Id"] {
            let mut internal = HashMap::from([(key.to_owned(), "67890".to_owned())]);
            namespace_reserved_user_metadata(&mut internal);
            assert_eq!(internal, HashMap::from([(key.to_owned(), "67890".to_owned())]));
            assert_eq!(user_metadata(&internal, key).as_deref(), Some("67890"));
        }
    }

    #[test]
    fn test_user_metadata_cannot_shadow_standard_or_internal_metadata() {
        let mut headers = HeaderMap::new();
        headers.insert("content-encoding", HeaderValue::from_static("br"));
        headers.insert("x-amz-meta-content-encoding", HeaderValue::from_static("user-encoding"));
        headers.insert("x-amz-meta-x-rustfs-internal-healing", HeaderValue::from_static("user-value"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert_eq!(metadata.get("content-encoding"), Some(&"br".to_string()));
        assert_eq!(metadata.get("x-amz-meta-content-encoding"), Some(&"user-encoding".to_string()));
        assert_eq!(metadata.get("x-amz-meta-x-rustfs-internal-healing"), Some(&"user-value".to_string()));
        let filtered = filter_object_metadata(&metadata).expect("user metadata should remain");
        assert_eq!(filtered.get("content-encoding"), Some(&"user-encoding".to_string()));
        assert_eq!(filtered.get("x-rustfs-internal-healing"), Some(&"user-value".to_string()));

        let mut copied_metadata = HashMap::from([
            ("content-type".to_string(), "user-type".to_string()),
            ("x-amz-meta-content-type".to_string(), "nested-user-type".to_string()),
            ("x-amz-storage-class".to_string(), "user-class".to_string()),
        ]);
        namespace_reserved_user_metadata(&mut copied_metadata);
        assert_eq!(copied_metadata.get("x-amz-meta-content-type"), Some(&"user-type".to_string()));
        assert_eq!(
            copied_metadata.get("x-amz-meta-x-amz-meta-content-type"),
            Some(&"nested-user-type".to_string())
        );
        assert_eq!(copied_metadata.get("x-amz-meta-x-amz-storage-class"), Some(&"user-class".to_string()));

        let legacy_metadata = HashMap::from([
            ("x-amz-meta-internal-secret".to_string(), "must-not-leak".to_string()),
            ("x-amz-meta-x-amz-unencrypted-content-md5".to_string(), "must-not-leak".to_string()),
            ("x-amz-meta-project".to_string(), "rustfs".to_string()),
        ]);
        let filtered_legacy = filter_object_metadata(&legacy_metadata).expect("safe user metadata should remain");
        assert_eq!(filtered_legacy, HashMap::from([("project".to_string(), "rustfs".to_string())]));
    }

    #[test]
    fn test_client_cannot_inject_internal_encryption_metadata_keys() {
        // Attack form: a client PUT smuggles internal encryption keys through the
        // x-amz-meta- user-metadata prefix. Stripping the prefix must NOT produce a
        // bare internal key (`x-rustfs-encryption-*` / `x-minio-encryption-*`) in
        // stored metadata, otherwise the KMS `headers_to_metadata` path would read
        // attacker-chosen values (e.g. the cipher algorithm) as trusted state.
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-meta-x-rustfs-encryption-algorithm", HeaderValue::from_static("ChaCha20Poly1305"));
        headers.insert("x-amz-meta-x-minio-encryption-key", HeaderValue::from_static("attacker-key"));
        headers.insert("x-amz-meta-X-Rustfs-Encryption-Iv", HeaderValue::from_static("attacker-iv"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        for injected in [
            "x-rustfs-encryption-algorithm",
            "x-minio-encryption-key",
            "X-Rustfs-Encryption-Iv",
        ] {
            assert!(
                !metadata.keys().any(|k| k.eq_ignore_ascii_case(injected)),
                "client-injected internal encryption key must not be stored bare: {injected}"
            );
        }
        // The values survive only inside the user-metadata namespace.
        assert_eq!(
            metadata.get("x-amz-meta-x-rustfs-encryption-algorithm"),
            Some(&"ChaCha20Poly1305".to_string())
        );
        assert_eq!(metadata.get("x-amz-meta-x-minio-encryption-key"), Some(&"attacker-key".to_string()));

        // CopyObject REPLACE path: DTO metadata keys take the same namespacing.
        let mut copied = HashMap::from([
            ("x-rustfs-encryption-algorithm".to_string(), "ChaCha20Poly1305".to_string()),
            ("X-Minio-Encryption-Key".to_string(), "attacker-key".to_string()),
        ]);
        namespace_reserved_user_metadata(&mut copied);
        assert_eq!(
            copied.get("x-amz-meta-x-rustfs-encryption-algorithm"),
            Some(&"ChaCha20Poly1305".to_string())
        );
        assert_eq!(copied.get("x-amz-meta-X-Minio-Encryption-Key"), Some(&"attacker-key".to_string()));
        assert!(!copied.contains_key("x-rustfs-encryption-algorithm"));
        assert!(!copied.contains_key("X-Minio-Encryption-Key"));
    }

    #[test]
    fn test_bare_encryption_headers_are_not_ingested_as_metadata() {
        // A client sending the internal header directly (no x-amz-meta- prefix) must
        // not have it ingested into stored metadata either: it matches neither the
        // user-metadata prefixes nor SUPPORTED_HEADERS.
        let mut headers = HeaderMap::new();
        headers.insert("x-rustfs-encryption-algorithm", HeaderValue::from_static("ChaCha20Poly1305"));
        headers.insert("x-minio-encryption-iv", HeaderValue::from_static("attacker-iv"));

        let mut metadata = HashMap::new();
        extract_metadata_from_mime(&headers, &mut metadata);

        assert!(!metadata.contains_key("x-rustfs-encryption-algorithm"));
        assert!(!metadata.contains_key("x-minio-encryption-iv"));
    }

    #[test]
    fn test_server_written_encryption_metadata_stays_internal() {
        // Legitimate SSE flow: the server inserts bare internal encryption keys into
        // stored metadata after user-metadata namespacing. They must remain hidden
        // from the client-visible Metadata map, while namespaced user metadata that
        // merely resembles them round-trips back to the client.
        let metadata = HashMap::from([
            ("x-rustfs-encryption-iv".to_string(), "server-iv".to_string()),
            ("x-rustfs-encryption-key".to_string(), "wrapped-key".to_string()),
            ("x-minio-encryption-original-size".to_string(), "1024".to_string()),
            ("x-amz-meta-x-rustfs-encryption-algorithm".to_string(), "user-value".to_string()),
            ("x-amz-meta-project".to_string(), "rustfs".to_string()),
        ]);

        let filtered = filter_object_metadata(&metadata).expect("user metadata should remain");
        assert_eq!(
            filtered,
            HashMap::from([
                ("x-rustfs-encryption-algorithm".to_string(), "user-value".to_string()),
                ("project".to_string(), "rustfs".to_string()),
            ])
        );
    }

    #[test]
    fn test_detect_content_type_from_object_name() {
        // Test Parquet files (our custom handling)
        assert_eq!(detect_content_type_from_object_name("test.parquet"), "application/vnd.apache.parquet");
        assert_eq!(detect_content_type_from_object_name("TEST.PARQUET"), "application/vnd.apache.parquet");

        // Test other custom data formats
        assert_eq!(detect_content_type_from_object_name("data.avro"), "application/avro");
        assert_eq!(detect_content_type_from_object_name("data.orc"), "application/orc");
        assert_eq!(detect_content_type_from_object_name("data.feather"), "application/feather");
        assert_eq!(detect_content_type_from_object_name("data.arrow"), "application/arrow");

        // Test standard formats (mime_guess handling)
        assert_eq!(detect_content_type_from_object_name("data.json"), "application/json");
        assert_eq!(detect_content_type_from_object_name("data.csv"), "text/csv");
        assert_eq!(detect_content_type_from_object_name("data.txt"), "text/plain");

        // Test truly unknown format (using extension mime_guess doesn't recognize)
        assert_eq!(detect_content_type_from_object_name("unknown.unknownext"), "application/octet-stream");

        // Test files without extension
        assert_eq!(detect_content_type_from_object_name("noextension"), "application/octet-stream");
    }

    #[test]
    fn test_validate_archive_content_encoding_allows_archive_suffix_by_default() {
        validate_archive_content_encoding("bundle.tar.gz", Some("application/gzip"), Some("gzip")).expect("default allow");
    }

    #[test]
    fn test_validate_archive_content_encoding_allows_archive_mime_by_default() {
        validate_archive_content_encoding("bundle", Some("application/zip"), Some("gzip")).expect("default allow");
    }

    #[test]
    fn test_validate_archive_content_encoding_allows_non_archive_precompressed_object() {
        validate_archive_content_encoding("logs/app.log.zst", Some("text/plain"), Some("zstd")).expect("non-archive");
    }

    #[test]
    fn test_validate_archive_content_encoding_allows_archive_sigv4_streaming_encoding_by_default() {
        validate_archive_content_encoding("bundle.tar.gz", Some("application/gzip"), Some("aws-chunked"))
            .expect("aws-chunked is request-side only");
    }

    #[test]
    fn test_validate_archive_content_encoding_allows_archive_sigv4_streaming_encoding_case_insensitive() {
        validate_archive_content_encoding("bundle.zip", Some("application/zip"), Some("AWS-CHUNKED"))
            .expect("aws-chunked stripping should be case-insensitive");
    }

    #[test]
    fn test_validate_archive_content_encoding_allows_effective_archive_encoding_after_aws_chunked_stripped_by_default() {
        validate_archive_content_encoding("bundle.zip", Some("application/zip"), Some("aws-chunked, gzip"))
            .expect("default allow after stripping aws-chunked");
    }

    #[test]
    fn test_validate_archive_content_encoding_rejects_archive_suffix_in_strict_mode() {
        temp_env::with_var(ENV_REJECT_ARCHIVE_CONTENT_ENCODING, Some("true"), || {
            let err = validate_archive_content_encoding("bundle.tar.gz", Some("application/gzip"), Some("gzip")).unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        });
    }

    #[test]
    fn test_validate_archive_content_encoding_rejects_archive_mime_in_strict_mode() {
        temp_env::with_var(ENV_REJECT_ARCHIVE_CONTENT_ENCODING, Some("true"), || {
            let err = validate_archive_content_encoding("bundle", Some("application/zip"), Some("gzip")).unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        });
    }

    #[test]
    fn test_validate_archive_content_encoding_rejects_effective_archive_encoding_after_aws_chunked_stripped_in_strict_mode() {
        temp_env::with_var(ENV_REJECT_ARCHIVE_CONTENT_ENCODING, Some("true"), || {
            let err =
                validate_archive_content_encoding("bundle.zip", Some("application/zip"), Some("aws-chunked, gzip")).unwrap_err();
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
            assert_eq!(
                err.message(),
                Some(
                    "Content-Encoding 'gzip' is not allowed for archive objects when RUSTFS_REJECT_ARCHIVE_CONTENT_ENCODING=true; unset RUSTFS_REJECT_ARCHIVE_CONTENT_ENCODING or set it to false to restore compatibility-first behavior"
                )
            );
        });
    }

    #[test]
    fn test_parse_copy_source_range() {
        // Test complete range: bytes=0-1023
        let result = parse_copy_source_range("bytes=0-1023").unwrap();
        assert!(!result.is_suffix_length);
        assert_eq!(result.start, 0);
        assert_eq!(result.end, 1023);

        // Test open-ended range: bytes=500-
        let result = parse_copy_source_range("bytes=500-").unwrap();
        assert!(!result.is_suffix_length);
        assert_eq!(result.start, 500);
        assert_eq!(result.end, -1);

        // Test suffix range: bytes=-500 (last 500 bytes)
        let result = parse_copy_source_range("bytes=-500").unwrap();
        assert!(result.is_suffix_length);
        assert_eq!(result.start, -500);
        assert_eq!(result.end, -1);

        // Test invalid format
        assert!(parse_copy_source_range("invalid").is_err());
        assert!(parse_copy_source_range("bytes=").is_err());
        assert!(parse_copy_source_range("bytes=abc-def").is_err());
        assert!(parse_copy_source_range("bytes=100-50").is_err()); // start > end
        assert!(parse_copy_source_range("bytes=-0").is_err());
        assert!(parse_copy_source_range("bytes=--9223372036854775808").is_err());
    }

    proptest! {
        #[test]
        fn parse_copy_source_range_never_panics_and_preserves_output_invariants(
            input in any::<String>(),
        ) {
            match std::panic::catch_unwind(|| parse_copy_source_range(&input)) {
                Ok(Ok(spec)) => {
                    if spec.is_suffix_length {
                        prop_assert_eq!(spec.end, -1);
                        prop_assert!(spec.start < 0);
                    } else {
                        prop_assert!(spec.start >= 0);
                        prop_assert!(spec.end == -1 || spec.end >= spec.start);
                    }
                }
                Ok(Err(_)) => {}
                Err(_) => prop_assert!(false, "parse_copy_source_range panicked for input {:?}", input),
            }
        }

        #[test]
        fn stored_metadata_only_interprets_whole_valid_words(payload in any::<String>()) {
            let word = format!("=?UTF-8?B?{payload}?=");
            let mixed = format!("text {word}");
            prop_assert_eq!(super::response_user_metadata_value(mixed.clone()), mixed);
            let stored = super::store_metadata_text(word.clone());
            prop_assert_eq!(super::response_user_metadata_value(stored), word);
        }

        #[test]
        fn request_encoded_user_metadata_reads_back_once(raw in "[ -~]{0,128}") {
            let mut headers = HeaderMap::new();
            headers.insert("x-amz-meta-caption", HeaderValue::from_str(&raw).expect("visible ASCII header value"));
            let mut stored = HashMap::new();
            extract_metadata_from_mime(&headers, &mut stored);
            let visible = super::collect_object_metadata_btree(std::sync::Arc::new(stored));
            let semantic = visible.get("caption").expect("caption is visible");
            let expected = rustfs_gateway_http::decode_metadata_value(&raw)
                .map(|text| text.into_owned())
                .unwrap_or_else(|_| raw.clone());
            prop_assert_eq!(semantic, &expected);
            let header = rustfs_gateway_http::encode_metadata_value(semantic).expect("response metadata encodes");
            if header.as_ref() != semantic.as_str() {
                prop_assert!(header.split(' ').all(|word| word.len() <= 75), "{header}");
            }
            let round_trip = rustfs_gateway_http::decode_metadata_value(&header).expect("response metadata decodes");
            prop_assert_eq!(round_trip.as_ref(), expected.as_str());
        }
    }

    /// The replication read-proxy anti-loop markers must be honored under
    /// both interop prefixes (a MinIO peer sends x-minio-, a RustFS peer
    /// sends both). `proxy_request` is set only for the literal value
    /// "true", while `proxy_header_set` (MinIO `ProxyHeaderSet`) is set by
    /// the header's mere presence — "false" (the replication worker's
    /// convergence-HEAD marker) and arbitrary values included — so the
    /// selector refuses to proxy either way.
    #[tokio::test]
    async fn test_get_opts_parses_source_proxy_request_under_both_prefixes() {
        for header_name in ["x-rustfs-source-proxy-request", "x-minio-source-proxy-request"] {
            let mut headers = HeaderMap::new();
            headers.insert(header_name, HeaderValue::from_static("true"));
            let opts = get_opts("test-bucket", "test-object", None, None, &headers)
                .await
                .expect("get_opts should succeed");
            assert!(opts.proxy_request, "{header_name} must set opts.proxy_request");
            assert!(opts.proxy_header_set, "{header_name} must set opts.proxy_header_set");
        }

        let opts = get_opts("test-bucket", "test-object", None, None, &HeaderMap::new())
            .await
            .expect("get_opts should succeed");
        assert!(!opts.proxy_request, "absent header must leave proxy_request off");
        assert!(!opts.proxy_header_set, "absent header must leave proxy_header_set off");

        for (header_name, value) in [
            ("x-minio-source-proxy-request", "false"),
            ("x-rustfs-source-proxy-request", "false"),
            ("x-minio-source-proxy-request", "anything-else"),
        ] {
            let mut headers = HeaderMap::new();
            headers.insert(header_name, HeaderValue::from_static(value));
            let opts = get_opts("test-bucket", "test-object", None, None, &headers)
                .await
                .expect("get_opts should succeed");
            assert!(!opts.proxy_request, "{header_name}: non-'true' value must leave proxy_request off");
            assert!(
                opts.proxy_header_set,
                "{header_name}: value {value:?} must still set proxy_header_set (presence disables proxying)"
            );
        }
    }

    /// Pin that the source-proxy-request transport family cannot be
    /// materialized as bare stored metadata via an `x-*-meta-` disguise: the
    /// reserved-key namespacing (`x-rustfs-` / `x-minio-` prefixes in
    /// `is_reserved_user_metadata_key`) must keep covering it.
    #[test]
    fn test_source_proxy_request_family_is_reserved_user_metadata() {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-meta-x-minio-source-proxy-request", HeaderValue::from_static("true"));
        headers.insert("x-rustfs-meta-x-rustfs-source-proxy-request", HeaderValue::from_static("true"));
        // The bare transport header itself is not a user-metadata prefix and
        // must never land in stored metadata at all.
        headers.insert("x-minio-source-proxy-request", HeaderValue::from_static("true"));

        let metadata = extract_metadata(&headers);

        assert!(
            !metadata.contains_key("x-minio-source-proxy-request"),
            "bare source-proxy-request key must not be storable: {metadata:?}"
        );
        assert!(
            !metadata.contains_key("x-rustfs-source-proxy-request"),
            "bare source-proxy-request key must not be storable: {metadata:?}"
        );
        assert!(
            metadata.contains_key("x-amz-meta-x-minio-source-proxy-request"),
            "disguised key must be namespaced back under x-amz-meta-: {metadata:?}"
        );
        assert!(
            metadata.contains_key("x-amz-meta-x-rustfs-source-proxy-request"),
            "disguised key must be namespaced back under x-amz-meta-: {metadata:?}"
        );
    }

    const PAYLOAD_SHA256: &str = "b94d27b9934d3e08a52e52d7da7dabfac484efe37a5380ee9088f7ace2efcde9";
    const PRESIGNED_QUERY: &str = "X-Amz-Algorithm=AWS4-HMAC-SHA256&X-Amz-Credential=ak%2F20260916%2Fus-east-1%2Fs3%2Faws4_request&X-Amz-Signature=deadbeef";

    fn signed_v4_headers(content_sha256: &'static str) -> HeaderMap<HeaderValue> {
        let mut headers = HeaderMap::new();
        headers.insert(
            "authorization",
            HeaderValue::from_static(
                "AWS4-HMAC-SHA256 Credential=ak/20260916/us-east-1/s3/aws4_request, SignedHeaders=host;x-amz-content-sha256;x-amz-date, Signature=deadbeef",
            ),
        );
        headers.insert("x-amz-content-sha256", HeaderValue::from_static(content_sha256));
        headers
    }

    /// The s3s auth layer already wraps a header-signed single-chunk body in a
    /// hash-checking stream, so the storage layer must not schedule a second
    /// SHA-256 pass over the same payload.
    #[test]
    fn signed_single_chunk_put_leaves_payload_sha256_to_the_auth_layer() {
        let headers = signed_v4_headers(PAYLOAD_SHA256);
        assert_eq!(super::get_content_sha256_with_query(&headers, None), None);
    }

    #[test]
    fn streaming_signed_put_never_hands_a_digest_to_the_storage_layer() {
        for value in [
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD",
            "STREAMING-AWS4-HMAC-SHA256-PAYLOAD-TRAILER",
            "STREAMING-UNSIGNED-PAYLOAD-TRAILER",
            "UNSIGNED-PAYLOAD",
        ] {
            let headers = signed_v4_headers(value);
            assert_eq!(super::get_content_sha256_with_query(&headers, None), None, "{value}");
        }
    }

    /// s3s verifies the header digest of a presigned request too, so a header
    /// digest is left to the auth layer exactly like the header-signed case.
    #[test]
    fn presigned_request_with_header_digest_leaves_payload_sha256_to_the_auth_layer() {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-content-sha256", HeaderValue::from_static(PAYLOAD_SHA256));
        assert_eq!(super::get_content_sha256_with_query(&headers, Some(PRESIGNED_QUERY)), None);
    }

    /// s3s only reads the header, so a digest that arrives in the query string
    /// alone is the one case the storage layer still verifies itself.
    #[test]
    fn presigned_request_with_query_only_digest_is_still_verified_by_the_storage_layer() {
        let headers = HeaderMap::new();

        let query = format!("{PRESIGNED_QUERY}&x-amz-content-sha256={PAYLOAD_SHA256}");
        assert_eq!(
            super::get_content_sha256_with_query(&headers, Some(&query)),
            Some(PAYLOAD_SHA256.to_string())
        );

        let query = format!("{PRESIGNED_QUERY}&x-amz-content-sha256=UNSIGNED-PAYLOAD");
        assert_eq!(super::get_content_sha256_with_query(&headers, Some(&query)), None);

        let presigned_v4a = "X-Amz-Algorithm=AWS4-ECDSA-P256-SHA256&X-Amz-Region-Set=*&X-Amz-Credential=ak%2F20260916%2Fs3%2Faws4_request&X-Amz-Signature=deadbeef";
        let v4a_query = format!("{presigned_v4a}&x-amz-content-sha256={PAYLOAD_SHA256}");
        assert_eq!(
            super::get_content_sha256_with_query(&headers, Some(&v4a_query)),
            Some(PAYLOAD_SHA256.to_string())
        );
        let v4a_unsigned = format!("{presigned_v4a}&x-amz-content-sha256=UNSIGNED-PAYLOAD");
        assert_eq!(super::get_content_sha256_with_query(&headers, Some(&v4a_unsigned)), None);
    }

    #[test]
    fn presigned_request_query_digest_survives_unsigned_headers_and_percent_encoded_param_name() {
        let sigv4 = "AWS4-HMAC-SHA256 Credential=x/20260916/us-east-1/s3/aws4_request, SignedHeaders=host, Signature=00";
        let queries = [
            format!("{PRESIGNED_QUERY}&X-Amz-Content-Sha256={PAYLOAD_SHA256}"),
            format!("{PRESIGNED_QUERY}&X-Amz-Content-Sh%61256={PAYLOAD_SHA256}"),
            format!("{PRESIGNED_QUERY}&%58-Amz-Content-Sha256={PAYLOAD_SHA256}"),
        ];
        let unsigned: [&[(&str, &str)]; 7] = [
            &[],
            &[("awsaccesskeyid", "x")],
            &[("x-amz-credential", "")],
            &[("authorization", "AWS x")],
            &[("authorization", "AWS ak:signature"), ("authorization", "AWS ak:signature")],
            &[("authorization", sigv4), ("authorization", sigv4)],
            &[("content-type", "multipart/form-data; boundary=boundary")],
        ];
        for query in &queries {
            for pairs in unsigned {
                let mut headers = HeaderMap::new();
                for (name, value) in pairs {
                    headers.append(*name, HeaderValue::from_static(value));
                }
                assert_eq!(
                    super::get_content_sha256_with_query(&headers, Some(query)),
                    Some(PAYLOAD_SHA256.to_string()),
                    "query={query} headers={pairs:?}"
                );
            }
        }
    }

    #[test]
    fn anonymous_request_hands_no_digest_to_the_storage_layer() {
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-content-sha256", HeaderValue::from_static(PAYLOAD_SHA256));
        assert_eq!(super::get_content_sha256_with_query(&headers, None), None);
    }

    #[test]
    fn test_normalize_trimmed_version_id_and_ascii_suffix_matching() {
        assert_eq!(super::normalize_trimmed_version_id("b", "k", None, false).unwrap(), None);
        assert_eq!(
            super::normalize_trimmed_version_id("b", "k", Some("  NuLl  ".to_owned()), false)
                .unwrap()
                .as_deref(),
            Some(super::NIL_UUID_STR)
        );
        let valid_uuid = Uuid::new_v4().to_string();
        assert_eq!(
            super::normalize_trimmed_version_id("b", "k", Some(valid_uuid.clone()), false)
                .unwrap()
                .as_deref(),
            Some(valid_uuid.as_str())
        );
        assert_eq!(
            super::normalize_trimmed_version_id("b", "k", Some(format!("  {valid_uuid} \t")), false)
                .unwrap()
                .as_deref(),
            Some(valid_uuid.as_str())
        );
        match super::normalize_trimmed_version_id("b", "k", Some("  bad-version  ".to_owned()), false) {
            Err(StorageError::InvalidVersionID(bucket, object, version)) => {
                assert_eq!(bucket, "b");
                assert_eq!(object, "k");
                assert_eq!(version, "bad-version");
            }
            other => panic!("expected InvalidVersionID, got {other:?}"),
        }
        assert!(super::normalize_trimmed_version_id("b", "k", Some(String::new()), false).is_err());

        assert!(!super::ends_with_ignore_ascii_case("a.par", ".parquet"));
        assert!(super::ends_with_ignore_ascii_case("données/table.PARQUET", ".parquet"));
        assert!(!super::ends_with_ignore_ascii_case("données/table.txt", ".parquet"));
    }
}
