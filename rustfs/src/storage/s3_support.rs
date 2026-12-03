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

use super::request_markers::{RequestedObjectLegalHold, RequestedObjectLockRetention};
use super::{StorageError, add_object_lock_years, get_bucket_cors_config};
use crate::config::{RustFSBufferConfig, WorkloadProfile, is_buffer_profile_enabled};
use crate::error::ApiError;
use crate::server::cors;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::{self, ObjectLockConfigState};
use crate::storage::storage_api::ecstore_bucket::object_lock::types::{LegalHoldStatus, RetentionMode};
use crate::storage::storage_api::s3_support_consumer::contract::bucket::{BucketOperations, BucketOptions};
use crate::storage::storage_api::s3_support_consumer::contract::multipart::MAX_MULTIPART_PART_NUMBER;
use http::header::{IF_MATCH, IF_MODIFIED_SINCE, IF_NONE_MATCH, IF_UNMODIFIED_SINCE};
use http::{HeaderMap, HeaderValue, StatusCode};
use metrics::counter;
use rustfs_gateway_types::persistence::PersistedObjectLockConfiguration as ObjectLockConfiguration;
use rustfs_gateway_types::persistence::{
    PersistedLambdaFunctionConfiguration, PersistedNotificationConfigurationFilter, PersistedQueueConfiguration,
    PersistedTopicConfiguration,
};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use rustfs_targets::EventName;
use rustfs_targets::arn::{TargetID, TargetIDError};
use rustfs_utils::http::{
    AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER, AMZ_OBJECT_LOCK_MODE_LOWER, AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER,
    SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, contains_key_str, insert_str, remove_str,
};
use serde_urlencoded::from_bytes;
use std::collections::HashMap;
use std::sync::{Arc, OnceLock, RwLock};
use std::time::{Duration, Instant};
use time::OffsetDateTime;
use time::format_description::well_known::Rfc3339;
use time::{format_description::FormatItem, macros::format_description};
use tracing::{debug, warn};

use crate::storage::storage_api::runtime_sources_consumer::runtime_sources;
use crate::storage::storage_api::s3_support_consumer::StorageObjectInfo as ObjectInfo;

const LOG_COMPONENT_STORAGE: &str = "storage";
const LOG_SUBSYSTEM_OBJECT_LOCK: &str = "object_lock";
const LOG_SUBSYSTEM_OBJECT_KEY: &str = "object_key";

/// Query-string view used to reject `allow-unordered=true` combined with a delimiter.
#[derive(Debug, Default, serde::Deserialize)]
pub(crate) struct ListObjectUnorderedQuery {
    #[serde(rename = "allow-unordered")]
    pub(crate) allow_unordered: Option<String>,
}

/// Parse an optional `versionId` selector: `None` selects the latest version and `"null"` the
/// stored null version (a nil UUID).
pub(crate) fn parse_object_version_id(version_id: Option<String>) -> S3Result<Option<uuid::Uuid>> {
    if let Some(vid) = version_id {
        if vid == "null" {
            // A nil UUID selects the stored null version; None selects latest.
            return Ok(Some(uuid::Uuid::nil()));
        }
        let uuid = uuid::Uuid::parse_str(&vid).map_err(|e| {
            tracing::error!("Invalid version ID: {}", e);
            S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid version ID".to_string())
        })?;
        Ok(Some(uuid))
    } else {
        Ok(None)
    }
}

pub const RFC1123: &[FormatItem<'_>] =
    format_description!("[weekday repr:short], [day] [month repr:short] [year] [hour]:[minute]:[second] GMT");

fn format_object_lock_timestamp(timestamp: OffsetDateTime) -> String {
    timestamp.format(&Rfc3339).unwrap_or_default()
}

fn has_object_lock_retention_metadata(metadata: &HashMap<String, String>) -> bool {
    matches!(
        metadata.get(AMZ_OBJECT_LOCK_MODE_LOWER).map(String::as_str),
        Some("GOVERNANCE" | "COMPLIANCE")
    ) && metadata
        .get(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER)
        .is_some_and(|value| OffsetDateTime::parse(value, &Rfc3339).is_ok())
}

pub(crate) fn remove_object_lock_retention_metadata(metadata: &mut HashMap<String, String>) -> bool {
    let removed_mode = metadata.remove(AMZ_OBJECT_LOCK_MODE_LOWER).is_some();
    let removed_retain_until_date = metadata.remove(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER).is_some();
    let removed_timestamp = contains_key_str(metadata, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP);
    remove_str(metadata, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP);

    removed_mode || removed_retain_until_date || removed_timestamp
}

fn remove_object_lock_legal_hold_metadata(metadata: &mut HashMap<String, String>) -> bool {
    let removed_legal_hold = metadata.remove(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER).is_some();
    let removed_timestamp = contains_key_str(metadata, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP);
    remove_str(metadata, SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP);

    removed_legal_hold || removed_timestamp
}

pub(crate) fn remove_object_lock_metadata_for_copy(metadata: &mut HashMap<String, String>) -> bool {
    let removed_retention = remove_object_lock_retention_metadata(metadata);
    let removed_legal_hold = remove_object_lock_legal_hold_metadata(metadata);

    removed_retention || removed_legal_hold
}

/// Apply bucket default Object Lock retention to object metadata if no explicit retention is set.
pub(crate) fn apply_lock_retention(object_lock_config: Option<&ObjectLockConfiguration>, metadata: &mut HashMap<String, String>) {
    if has_object_lock_retention_metadata(metadata) {
        return;
    }

    let Some(config) = object_lock_config else { return };

    if config.object_lock_enabled.as_deref() != Some("Enabled") {
        return;
    }

    let Some(default_retention) = config.rule.as_ref().and_then(|r| r.default_retention.as_ref()) else {
        return;
    };
    let Some(mode) = default_retention.mode.as_ref() else { return };

    let now = OffsetDateTime::now_utc();
    let retain_until = match (default_retention.days, default_retention.years) {
        (Some(days), _) => now.saturating_add(time::Duration::days(days as i64)),
        (None, Some(years)) => add_object_lock_years(now, years),
        _ => return,
    };

    if let Ok(date_str) = retain_until.format(&Rfc3339) {
        metadata.insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), mode.as_str().to_string());
        metadata.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_string(), date_str);
        insert_str(metadata, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, format_object_lock_timestamp(now));
    }
}

pub(crate) fn apply_default_lock_retention_metadata(
    object_lock_configuration: Option<&ObjectLockConfiguration>,
    metadata: &mut HashMap<String, String>,
) -> bool {
    if has_object_lock_retention_metadata(metadata) {
        return false;
    }

    let mut default_retention_metadata = HashMap::new();
    apply_lock_retention(object_lock_configuration, &mut default_retention_metadata);
    if default_retention_metadata.is_empty() {
        return false;
    }

    metadata.extend(default_retention_metadata);
    true
}

pub(crate) async fn load_bucket_object_lock_config_state(bucket: &str) -> S3Result<ObjectLockConfigState> {
    map_bucket_object_lock_config_state(bucket, metadata_sys::get_object_lock_config_state(bucket).await)
}

pub(crate) fn map_bucket_object_lock_config_state(
    bucket: &str,
    result: Result<ObjectLockConfigState, StorageError>,
) -> S3Result<ObjectLockConfigState> {
    match result {
        Ok(ObjectLockConfigState::Fabricated) => {
            warn!(
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_OBJECT_LOCK,
                event = "object_lock_config_not_authoritative",
                bucket = %bucket,
                "Bucket Object Lock configuration is not authoritative"
            );
            Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                "Failed to load Object Lock configuration".to_string(),
            ))
        }
        Ok(state) => Ok(state),
        Err(err) => {
            warn!(
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_OBJECT_LOCK,
                event = "object_lock_config_load_failed",
                bucket = %bucket,
                error = ?err,
                "Failed to load bucket object lock configuration"
            );
            Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                "Failed to load Object Lock configuration".to_string(),
            ))
        }
    }
}

pub(crate) fn apply_bucket_default_lock_retention(
    bucket: &str,
    state: &ObjectLockConfigState,
    metadata: &mut HashMap<String, String>,
    has_explicit_retention: bool,
) -> S3Result<()> {
    let object_lock_configuration = match state {
        ObjectLockConfigState::Configured { config, .. } => Some(config),
        ObjectLockConfigState::ConfirmedAbsent => None,
        ObjectLockConfigState::Fabricated => {
            warn!(
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_OBJECT_LOCK,
                event = "object_lock_config_not_authoritative",
                bucket = %bucket,
                "Bucket Object Lock configuration is not authoritative"
            );
            return Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                "Failed to load Object Lock configuration".to_string(),
            ));
        }
    };

    if has_explicit_retention || has_object_lock_retention_metadata(metadata) {
        return Ok(());
    }

    apply_default_lock_retention_metadata(object_lock_configuration, metadata);
    Ok(())
}

/// Calculate adaptive buffer size with workload profile support.
///
/// This enhanced version supports different workload profiles for optimal performance
/// across various use cases (AI/ML, web workloads, secure storage, etc.).
///
/// # Arguments
/// * `file_size` - The size of the file in bytes, or -1 if unknown
/// * `profile` - Optional workload profile. If None, uses auto-detection or GeneralPurpose
///
/// # Returns
/// Optimal buffer size in bytes based on the workload profile and file size
///
/// # Examples
/// ```ignore
/// // Use general purpose profile (default)
/// let buffer_size = get_adaptive_buffer_size_with_profile(1024 * 1024, None);
///
/// // Use AI training profile for large model files
/// let buffer_size = get_adaptive_buffer_size_with_profile(
///     500 * 1024 * 1024,
///     Some(WorkloadProfile::AiTraining)
/// );
///
/// // Use secure storage profile for compliance scenarios
/// let buffer_size = get_adaptive_buffer_size_with_profile(
///     10 * 1024 * 1024,
///     Some(WorkloadProfile::SecureStorage)
/// );
///
/// // Use custom profile for specialized requirements
/// let custom_profile = WorkloadProfile::custom(
///     32 * 1024,      // min_size: 32KB
///     2 * 1024 * 1024, // max_size: 2MB
///     256 * 1024,     // default_unknown: 256KB
///     vec![
///         (1024 * 1024, 64 * 1024),           // < 1MB: 64KB
///         (10 * 1024 * 1024, 128 * 1024),     // 1MB-10MB: 128KB
///         (i64::MAX, 512 * 1024),             // >= 10MB: 512KB
///     ],
/// );
/// let buffer_size = get_adaptive_buffer_size_with_profile(
///     5 * 1024 * 1024,
///     Some(custom_profile)
/// );
/// ```
///
#[allow(
    dead_code,
    reason = "exercised by ecfs_test; the lib target cannot see test-only consumers (backlog#1823)"
)]
pub(crate) fn get_adaptive_buffer_size_with_profile(file_size: i64, profile: Option<WorkloadProfile>) -> usize {
    let config = match profile {
        Some(p) => RustFSBufferConfig::new(p),
        None => {
            // Auto-detect OS environment or use general purpose
            RustFSBufferConfig::with_auto_detect()
        }
    };

    config.get_buffer_size(file_size)
}

/// Get adaptive buffer size using global workload profile configuration.
///
/// This is the primary buffer sizing function that uses the workload profile
/// system configured at startup to provide optimal buffer sizes for different scenarios.
///
/// The function automatically selects buffer sizes based on:
/// - Configured workload profile (default: GeneralPurpose)
/// - File size characteristics
/// - Optional performance metrics collection
///
/// # Arguments
/// * `file_size` - The size of the file in bytes, or -1 if unknown
///
/// # Returns
/// Optimal buffer size in bytes based on the configured workload profile
///
/// # Performance Metrics
/// When compiled with the `metrics` feature flag, this function tracks:
/// - Buffer size distribution
/// - Selection frequency
/// - Buffer-to-file size ratios
///
/// # Examples
/// ```ignore
/// // Uses configured profile (default: GeneralPurpose)
/// let buffer_size = get_buffer_size_opt_in(file_size);
/// ```
pub(crate) fn get_buffer_size_opt_in(file_size: i64) -> usize {
    let buffer_size = if is_buffer_profile_enabled() {
        // Use the AppContext-owned profile when available, with global fallback during migration.
        let config = runtime_sources::current_buffer_config();
        config.get_buffer_size(file_size)
    } else {
        // Opt-out mode: Use GeneralPurpose profile for consistent behavior
        let config = RustFSBufferConfig::new(WorkloadProfile::GeneralPurpose);
        config.get_buffer_size(file_size)
    };

    // Optional performance metrics collection for monitoring and optimization
    {
        use metrics::histogram;
        histogram!("rustfs_buffer_size_bytes").record(buffer_size as f64);
        counter!("rustfs_buffer_size_selections_total").increment(1);

        if file_size > 0 {
            let ratio = buffer_size as f64 / file_size as f64;
            histogram!("rustfs_buffer_to_file_ratio").record(ratio);
        }
    }

    buffer_size
}

/// Reject XML-incompatible and storage-sidecar keys at new object boundaries.
pub(crate) fn validate_new_object_key(key: &str, operation: &str) -> S3Result<()> {
    validate_object_key(key, operation)?;
    // These persistent sidecar filenames share directories with client objects.
    // Case-insensitive checks also protect case-insensitive disk deployments.
    if key.split('/').any(|segment| {
        ["xl.meta", "xl.meta.bkp", "delete-prepared", "delete-quorum-committed"]
            .iter()
            .any(|reserved| segment.eq_ignore_ascii_case(reserved))
    }) {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Object key contains a reserved storage filename",
        ));
    }
    if crate::storage::storage_api::ecstore_bucket::utils::has_xml_invalid_control_characters(key) {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Object key contains characters unsupported by XML listings",
        ));
    }
    Ok(())
}

/// Validate client object keys and log special characters
///
/// This function:
/// 1. Rejects keys containing control characters (null bytes, newlines, carriage returns)
/// 2. Rejects reserved directory markers and invalid path segments
/// 3. Logs debug information for keys containing spaces, plus signs, or percent signs
///
/// Request routing decodes the key before this validation.
/// This validation ensures that invalid characters that could cause issues are rejected early.
pub(crate) fn validate_object_key(key: &str, operation: &str) -> S3Result<()> {
    // Validate object key doesn't contain control characters
    if key.contains(['\0', '\n', '\r']) {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            format!("Object key contains invalid control characters: {key:?}"),
        ));
    }

    // Storage encodes directory objects as `<name>__XLDIR__` after this client-key
    // boundary, and `scan_dir` decodes every entry with that suffix back into a
    // marker. A client key carrying the suffix would be mistaken for a marker:
    // the bare key `__XLDIR__` makes the walk schedule the directory it is
    // scanning as its own child until the stack overflows, and keys below a
    // `*__XLDIR__/` segment vanish from listings and quota accounting.
    if key.contains(rustfs_utils::path::GLOBAL_DIR_SUFFIX) {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "Object key contains a reserved directory marker",
        ));
    }

    if key.is_empty() || !crate::storage::storage_api::ecstore_bucket::utils::is_valid_object_prefix(key) {
        return Err(S3Error::with_message(S3ErrorCode::InvalidArgument, "Invalid object key"));
    }

    // Log debug info for keys with special characters to help diagnose encoding issues
    if key.contains([' ', '+', '%']) {
        debug!(
            component = LOG_COMPONENT_STORAGE,
            subsystem = LOG_SUBSYSTEM_OBJECT_KEY,
            event = "object_key_special_characters",
            operation,
            key = ?key,
            "Object key contains special characters"
        );
    }

    Ok(())
}

/// Validate that 'allow-unordered' parameter is not used with a delimiter
///
/// This function:
/// 1. Checks if a delimiter is specified in the ListObjects request
/// 2. Parses the query string to check for the 'allow-unordered' parameter
/// 3. Rejects the request if both 'delimiter' and 'allow-unordered=true' are present
///
/// According to S3 compatibility requirements, unordered listing cannot be combined with
/// hierarchical directory traversal (delimited listing). This validation ensures
/// conflicting parameters are caught before processing the request.
pub(crate) fn validate_list_object_unordered_with_delimiter(delimiter: Option<&str>, query_string: Option<&str>) -> S3Result<()> {
    if delimiter.is_none() {
        return Ok(());
    }

    let Some(query) = query_string else {
        return Ok(());
    };

    if let Ok(params) = from_bytes::<ListObjectUnorderedQuery>(query.as_bytes())
        && params.allow_unordered.as_deref() == Some("true")
    {
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            "The allow-unordered parameter cannot be used when delimiter is specified.".to_string(),
        ));
    }

    Ok(())
}

pub(crate) fn parse_object_lock_retention_native(
    retention: Option<RequestedObjectLockRetention>,
) -> S3Result<HashMap<String, String>> {
    let mut eval_metadata = HashMap::new();

    if let Some(v) = retention {
        if v.mode.is_some() != v.retain_until.is_some() {
            return Err(S3Error::with_message(
                S3ErrorCode::MalformedXML,
                "Retention requires both Mode and RetainUntilDate".to_string(),
            ));
        }
        let mode = match v.mode {
            Some(mode) => match mode.as_str() {
                RetentionMode::COMPLIANCE | RetentionMode::GOVERNANCE => mode.as_str().to_string(),
                _ => {
                    return Err(S3Error::with_message(
                        S3ErrorCode::MalformedXML,
                        "The XML you provided was not well-formed or did not validate against our published schema".to_string(),
                    ));
                }
            },
            None => String::default(),
        };

        let now = OffsetDateTime::now_utc();
        // Validate retain_until_date is in the future (S3 requirement)
        // Only validate when both mode and date are provided (not clearing retention)
        let retain_until_date = if let Some(retain_until) = v.retain_until {
            // Only validate future date when mode is set (not clearing retention)
            if !mode.is_empty() && retain_until <= now {
                return Err(S3Error::with_message(
                    S3ErrorCode::InvalidArgument,
                    "The retain until date must be in the future".to_string(),
                ));
            }
            retain_until.format(&Rfc3339).map_err(|_| {
                S3Error::with_message(
                    S3ErrorCode::InvalidArgument,
                    "The retain until date is not a supported RFC3339 timestamp".to_string(),
                )
            })?
        } else {
            String::default()
        };

        // This is intentional behavior. Empty string represents "retention cleared" which is different from "retention never set". Consistent with minio
        eval_metadata.insert(AMZ_OBJECT_LOCK_MODE_LOWER.to_string(), mode);
        eval_metadata.insert(AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER.to_string(), retain_until_date);
        insert_str(
            &mut eval_metadata,
            SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP,
            format_object_lock_timestamp(now),
        );
    }
    Ok(eval_metadata)
}

pub(crate) fn parse_object_lock_legal_hold_native(
    legal_hold: Option<RequestedObjectLegalHold>,
) -> S3Result<HashMap<String, String>> {
    let mut eval_metadata = HashMap::new();
    if let Some(v) = legal_hold {
        let status = match v.0.as_deref() {
            Some(status @ (LegalHoldStatus::OFF | LegalHoldStatus::ON)) => status.to_owned(),
            _ => {
                return Err(S3Error::with_message(
                    S3ErrorCode::MalformedXML,
                    "The XML you provided was not well-formed or did not validate against our published schema",
                ));
            }
        };
        let now = OffsetDateTime::now_utc();
        eval_metadata.insert(AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER.to_string(), status);
        insert_str(
            &mut eval_metadata,
            SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP,
            format_object_lock_timestamp(now),
        );
    }
    Ok(eval_metadata)
}

pub(crate) async fn validate_bucket_object_lock_enabled(bucket: &str) -> S3Result<()> {
    let state = load_bucket_object_lock_config_state(bucket).await?;
    validate_bucket_object_lock_enabled_state(bucket, &state)
}

pub(crate) async fn validate_bucket_object_lock_enabled_for_read(bucket: &str) -> S3Result<()> {
    // Metadata authority already distinguishes a missing bucket from a missing
    // lock configuration. Warm reads need no separate namespace quorum probe.
    let Some(result) = metadata_sys::find_object_lock_config_state(bucket).await.transpose() else {
        return Err(ApiError::from(StorageError::BucketNotFound(bucket.to_owned())).into());
    };
    let state = map_bucket_object_lock_config_state(bucket, result)?;
    validate_bucket_object_lock_enabled_state(bucket, &state)
}

pub(crate) fn validate_bucket_object_lock_enabled_state(bucket: &str, state: &ObjectLockConfigState) -> S3Result<()> {
    match state {
        ObjectLockConfigState::Configured { config, .. } if config.object_lock_enabled.as_deref() == Some("Enabled") => Ok(()),
        ObjectLockConfigState::Configured { .. } => Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            "Object Lock is not enabled for this bucket".to_string(),
        )),
        ObjectLockConfigState::ConfirmedAbsent => Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            "Bucket is missing ObjectLockConfiguration".to_string(),
        )),
        ObjectLockConfigState::Fabricated => {
            warn!(
                component = LOG_COMPONENT_STORAGE,
                subsystem = LOG_SUBSYSTEM_OBJECT_LOCK,
                event = "object_lock_config_not_authoritative",
                bucket = %bucket,
                "Bucket Object Lock configuration is not authoritative"
            );
            Err(S3Error::with_message(
                S3ErrorCode::InternalError,
                "Failed to get bucket ObjectLockConfiguration".to_string(),
            ))
        }
    }
}

/// Validates HTTP conditional request headers for a single object according to
/// RFC 7232 (HTTP/1.1 conditional requests) and S3 API semantics.
///
/// This function evaluates the following headers, if present, in the standard
/// conditional request order:
/// - `If-Match`
/// - `If-None-Match`
/// - `If-Modified-Since`
/// - `If-Unmodified-Since`
///
/// The `headers` parameter provides the incoming HTTP request headers, and
/// `info` supplies the object's current metadata (ETag and modification time)
/// used to evaluate those preconditions.
///
/// The function returns `Ok(())` if either no relevant conditional headers are
/// set or all specified preconditions are satisfied. If any precondition fails,
/// it returns an `Err(S3Error)` with an appropriate S3 error code (for example,
/// `PreconditionFailed` for failed `If-Match` / `If-Unmodified-Since`, or
/// `NotModified` for `If-None-Match` / `If-Modified-Since` when the resource
/// has not changed), allowing the caller to translate this into the correct
/// HTTP response.
pub(crate) fn check_preconditions(headers: &HeaderMap, info: &ObjectInfo) -> S3Result<()> {
    check_preconditions_with_etag(headers, info, info.etag.as_deref())
}

/// [`check_preconditions`] for a read that answers with `response_etag`
/// instead of the stored ETag.
///
/// The ETag conditions are compared with `response_etag`, and a `304` carries
/// it: the client holds the ETag it was answered with, never the stored form
/// behind it.
pub(crate) fn check_preconditions_with_etag(headers: &HeaderMap, info: &ObjectInfo, response_etag: Option<&str>) -> S3Result<()> {
    match evaluate_read_preconditions(headers, response_etag, info.mod_time) {
        Ok(()) => Ok(()),
        Err(S3ErrorCode::NotModified) => Err(not_modified_error(info, response_etag)?),
        Err(code) => Err(S3Error::new(code)),
    }
}

pub(crate) fn evaluate_read_preconditions(
    headers: &HeaderMap,
    etag: Option<&str>,
    mod_time: Option<OffsetDateTime>,
) -> Result<(), S3ErrorCode> {
    let if_match = non_empty_header_value(headers, IF_MATCH);
    let if_none_match = non_empty_header_value(headers, IF_NONE_MATCH);
    let if_modified_since = non_empty_header_value(headers, IF_MODIFIED_SINCE);
    let if_unmodified_since = non_empty_header_value(headers, IF_UNMODIFIED_SINCE);

    // The caller has resolved an existing object, so '*' does not require an ETag.
    if let Some(if_match_val) = if_match {
        match etag {
            _ if if_match_val == "*" => {}
            Some(e) if read_etag_matches(e, if_match_val, false) => {}
            _ => return Err(S3ErrorCode::PreconditionFailed),
        }
    }

    // If-Unmodified-Since (only when If-Match is absent)
    if if_match.is_none()
        && let Some(t) = mod_time
        && let Some(if_unmodified_since) = if_unmodified_since
        && let Ok(given_time) = time::PrimitiveDateTime::parse(if_unmodified_since, &RFC1123).map(|dt| dt.assume_utc())
        && t.unix_timestamp() > given_time.unix_timestamp()
    {
        return Err(S3ErrorCode::PreconditionFailed);
    }

    // If-None-Match
    if let Some(if_none_match) = if_none_match
        && (if_none_match == "*" || etag.is_some_and(|e| read_etag_matches(e, if_none_match, true)))
    {
        return Err(S3ErrorCode::NotModified);
    }

    // If-Modified-Since (only when If-None-Match is absent — semantics per RFC 7232; dates use RFC 1123 format)
    if if_none_match.is_none()
        && let Some(t) = mod_time
        && let Some(if_modified_since) = if_modified_since
        && let Ok(given_time) = time::PrimitiveDateTime::parse(if_modified_since, &RFC1123).map(|dt| dt.assume_utc())
        && t.unix_timestamp() <= given_time.unix_timestamp()
    {
        return Err(S3ErrorCode::NotModified);
    }

    Ok(())
}

fn not_modified_error(info: &ObjectInfo, response_etag: Option<&str>) -> S3Result<S3Error> {
    let mut headers = HeaderMap::new();
    if let Some(etag) = response_etag {
        headers.insert(http::header::ETAG, parse_etag(etag).map_err(S3Error::internal_error)?);
    }
    if let Some(mod_time) = info.mod_time {
        let value = mod_time.format(&RFC1123).map_err(S3Error::internal_error)?;
        headers.insert(
            http::header::LAST_MODIFIED,
            HeaderValue::from_str(&value).map_err(S3Error::internal_error)?,
        );
    }
    for name in ["cache-control", "content-location", "vary", "expires"] {
        if let Some(value) = info.user_defined.get(name) {
            headers.insert(name, HeaderValue::from_str(value).map_err(S3Error::internal_error)?);
        }
    }
    if let Some(expires) = info.expires {
        let value = expires.format(&RFC1123).map_err(S3Error::internal_error)?;
        headers.insert(http::header::EXPIRES, HeaderValue::from_str(&value).map_err(S3Error::internal_error)?);
    }
    if let Some(version) = info.version_id {
        let value = if version.is_nil() {
            "null".to_owned()
        } else {
            version.to_string()
        };
        headers.insert("x-amz-version-id", HeaderValue::from_str(&value).map_err(S3Error::internal_error)?);
    }
    let mut error = S3Error::new(S3ErrorCode::NotModified);
    error.set_status_code(StatusCode::NOT_MODIFIED);
    error.set_message("Not Modified".to_owned());
    error.set_headers(headers);
    Ok(error)
}

/// GET/HEAD use weak comparison for If-None-Match and strong comparison for If-Match.
fn read_etag_matches(object_etag: &str, condition: &str, allow_weak: bool) -> bool {
    let object_etag = object_etag.trim();
    let object_weak = object_etag.starts_with("W/");
    let object_value = object_etag.strip_prefix("W/").unwrap_or(object_etag).trim_matches('"');
    let mut remaining = condition.trim();
    let mut matched = false;
    while !remaining.is_empty() {
        // Recipients ignore empty list members, but tags still need commas.
        if let Some(rest) = remaining.strip_prefix(',') {
            remaining = rest.trim();
            continue;
        }
        let weak = remaining.starts_with("W/");
        let value = remaining.strip_prefix("W/").unwrap_or(remaining);
        let (value, rest) = if let Some(quoted) = value.strip_prefix('"') {
            let Some(pair) = quoted.split_once('"') else { return false };
            pair
        } else {
            // Preserve bare tags used by legacy internal callers.
            if weak {
                return false;
            }
            let (value, rest) = value.split_at(value.find(',').unwrap_or(value.len()));
            let value = value.trim();
            if value.is_empty() || value == "*" {
                return false;
            }
            (value, rest)
        };
        if !value.bytes().all(|byte| byte == b'!' || (byte >= b'#' && byte != 0x7f)) {
            return false;
        }
        matched |= value == object_value && (allow_weak || (!weak && !object_weak));
        let rest = rest.trim();
        if rest.is_empty() {
            return matched;
        }
        let Some(rest) = rest.strip_prefix(',') else { return false };
        remaining = rest.trim();
    }
    matched
}

fn non_empty_header_value(headers: &HeaderMap, name: http::header::HeaderName) -> Option<&str> {
    headers
        .get(name)
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
}

pub(crate) fn has_read_preconditions(headers: &HeaderMap) -> bool {
    [IF_MATCH, IF_UNMODIFIED_SINCE, IF_NONE_MATCH, IF_MODIFIED_SINCE]
        .into_iter()
        .any(|name| non_empty_header_value(headers, name).is_some())
}

/// Converts an object ETag string into an HTTP `HeaderValue` for use in response headers.
///
/// This function normalizes ETag values by ensuring they are wrapped in double quotes,
/// which is the standard HTTP ETag format according to RFC 7232. If the input ETag
/// already contains quotes, they are removed before adding new quotes to avoid duplication.
///
/// # Parameters
/// - `object_etag`: The ETag string, which may or may not already be wrapped in quotes.
///   Must not be empty after removing quotes.
///
/// # Returns
/// - `Ok(HeaderValue)`: The normalized ETag value wrapped in double quotes, ready for use
///   in HTTP response headers.
/// - `Err(S3Error)`: Returns `InvalidArgument` if the ETag value is empty (after removing quotes)
///   or contains characters that cannot be represented in an HTTP header value.
///
/// # Note
/// When this function returns an error, callers should log the error but continue with
/// the operation (e.g., return NotModified without the ETag header) rather than propagating
/// the InvalidArgument error, as the original operation semantics should be preserved.
pub fn parse_etag(object_etag: &str) -> Result<HeaderValue, S3Error> {
    let etag_trimmed = object_etag.trim_matches('"');

    if etag_trimmed.trim().is_empty() {
        return Err(S3Error::with_message(S3ErrorCode::InvalidArgument, "ETag cannot be empty".to_string()));
    }

    let etag_quoted = format!("\"{}\"", etag_trimmed);

    HeaderValue::from_bytes(etag_quoted.as_bytes()).map_err(|e| {
        warn!(
            "Failed to convert ETag to HeaderValue (ETag: {}): {}. The ETag header will be omitted from the response.",
            etag_quoted, e
        );
        S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            format!("Invalid ETag header value (ETag: {}): {}", etag_quoted, e),
        )
    })
}

/// Auxiliary functions: extract prefixes and suffixes
pub(crate) fn extract_prefix_suffix(filter: Option<&PersistedNotificationConfigurationFilter>) -> (String, String) {
    if let Some(filter) = filter
        && let Some(filter_rules) = &filter.key
    {
        let mut prefix = String::new();
        let mut suffix = String::new();
        if let Some(rules) = &filter_rules.filter_rules {
            for rule in rules {
                if let (Some(name), Some(value)) = (rule.name.as_ref(), rule.value.as_ref()) {
                    if name.as_str().eq_ignore_ascii_case("prefix") {
                        prefix = value.clone();
                    } else if name.as_str().eq_ignore_ascii_case("suffix") {
                        suffix = value.clone();
                    }
                }
            }
        }
        return (prefix, suffix);
    }
    (String::new(), String::new())
}

/// Auxiliary functions: Handle configuration
pub(crate) fn process_queue_configurations<F>(
    event_rules: &mut Vec<(Vec<EventName>, String, String, Vec<TargetID>)>,
    configurations: Option<Vec<PersistedQueueConfiguration>>,
    target_id_parser: F,
) -> Result<(), TargetIDError>
where
    F: Fn(&str) -> Result<TargetID, TargetIDError>,
{
    if let Some(configs) = configurations {
        for cfg in configs {
            let events = cfg.events.iter().filter_map(|e| EventName::parse(e.as_ref()).ok()).collect();
            let (prefix, suffix) = extract_prefix_suffix(cfg.filter.as_ref());
            let target_id = target_id_parser(&cfg.queue_arn)?;
            event_rules.push((events, prefix, suffix, vec![target_id]));
        }
    }
    Ok(())
}

pub(crate) fn process_topic_configurations<F>(
    event_rules: &mut Vec<(Vec<EventName>, String, String, Vec<TargetID>)>,
    configurations: Option<Vec<PersistedTopicConfiguration>>,
    target_id_parser: F,
) -> Result<(), TargetIDError>
where
    F: Fn(&str) -> Result<TargetID, TargetIDError>,
{
    if let Some(configs) = configurations {
        for cfg in configs {
            let events = cfg.events.iter().filter_map(|e| EventName::parse(e.as_ref()).ok()).collect();
            let (prefix, suffix) = extract_prefix_suffix(cfg.filter.as_ref());
            let target_id = target_id_parser(&cfg.topic_arn)?;
            event_rules.push((events, prefix, suffix, vec![target_id]));
        }
    }
    Ok(())
}

pub(crate) fn process_lambda_configurations<F>(
    event_rules: &mut Vec<(Vec<EventName>, String, String, Vec<TargetID>)>,
    configurations: Option<Vec<PersistedLambdaFunctionConfiguration>>,
    target_id_parser: F,
) -> Result<(), TargetIDError>
where
    F: Fn(&str) -> Result<TargetID, TargetIDError>,
{
    if let Some(configs) = configurations {
        for cfg in configs {
            let events = cfg.events.iter().filter_map(|e| EventName::parse(e.as_ref()).ok()).collect();
            let (prefix, suffix) = extract_prefix_suffix(cfg.filter.as_ref());
            let target_id = target_id_parser(&cfg.lambda_function_arn)?;
            event_rules.push((events, prefix, suffix, vec![target_id]));
        }
    }
    Ok(())
}

/// Bucket validation cache to avoid repeated stat_volume() calls on every GET.
///
/// Backend: `RwLock<HashMap>`. A parallel opt-in starshard backend
/// (`RUSTFS_BUCKET_CACHE_STARSHARD`) used to double-write every operation
/// here; no deployment ever set the variable and the branch was removed in
/// backlog#1832.
///
/// Entries expire after `BUCKET_VALIDATION_TTL` (checked on read).
/// Write operations (delete/make bucket) invalidate the cache explicitly.
const BUCKET_VALIDATION_TTL: Duration = Duration::from_secs(5);

static BUCKET_CACHE_SMALL: OnceLock<RwLock<HashMap<String, Instant>>> = OnceLock::new();

fn small_cache() -> &'static RwLock<HashMap<String, Instant>> {
    BUCKET_CACHE_SMALL.get_or_init(|| RwLock::new(HashMap::new()))
}

/// Get a value from the cache.
fn cache_get(bucket: &str) -> Option<Instant> {
    small_cache().read().ok()?.get(bucket).copied()
}

/// Insert a value into the cache.
fn cache_insert(bucket: String, ts: Instant) {
    if let Ok(mut map) = small_cache().write() {
        map.insert(bucket, ts);
    }
}

/// Remove a value from the cache.
fn cache_remove(bucket: &str) {
    if let Ok(mut map) = small_cache().write() {
        map.remove(bucket);
    }
}
/// Invalidate the validation cache for a specific bucket.
pub fn invalidate_bucket_validation_cache(bucket: &str) {
    cache_remove(bucket);
}
/// Helper function to get store and validate bucket exists.
///
/// Uses adaptive cache with 5s TTL to avoid repeated stat_volume() calls.
/// Returns store directly on cache hit without calling get_bucket_info().
pub(crate) async fn get_validated_store(bucket: &str) -> S3Result<Arc<super::ECStore>> {
    let Some(store) = runtime_sources::current_object_store_handle() else {
        return Err(rustfs_s3_types::s3_error!(InternalError, "Not init"));
    };

    validate_bucket_exists(&store, bucket).await?;

    Ok(store)
}

/// Validate that `bucket` exists on `store`, using the same adaptive 5s-TTL
/// positive cache as [`get_validated_store`]. Handlers that resolve their
/// store through the request-bound server context (backlog#1052 S6) use this
/// to keep bucket validation on that store instead of the process-global one.
pub(crate) async fn validate_bucket_exists(store: &super::ECStore, bucket: &str) -> S3Result<()> {
    // Check cache — TTL is checked manually.
    if let Some(inserted_at) = cache_get(bucket)
        && inserted_at.elapsed() < BUCKET_VALIDATION_TTL
    {
        return Ok(()); // Cache hit, skip validation
    }

    // Cache miss or expired, perform validation
    store
        .get_bucket_info(bucket, &BucketOptions::default())
        .await
        .map_err(ApiError::from)?;

    // Update cache
    cache_insert(bucket.to_string(), Instant::now());

    Ok(())
}

/// Apply CORS headers to response based on bucket CORS configuration and request origin
///
/// This function:
/// 1. Reads the Origin header from the request
/// 2. Retrieves the bucket's CORS configuration
/// 3. Matches the origin against CORS rules
/// 4. Validates AllowedHeaders if request headers are present
/// 5. Returns one of:
///    - `None`: bucket has no CORS config (or request has no valid `Origin`)
///    - `Some(empty headers)`: bucket CORS exists but request is denied / no rule matched
///    - `Some(non-empty headers)`: bucket CORS exists and request matched
pub(crate) async fn apply_cors_headers(bucket: &str, method: &http::Method, request: &cors::CorsRequest) -> Option<HeaderMap> {
    use http::HeaderValue;

    // Invalid and absent origins do not require a bucket metadata lookup.
    let origin_header = request.origin.as_ref()?;
    let origin = origin_header.to_str().ok()?;

    // Get CORS configuration for the bucket
    let cors_config = match get_bucket_cors_config(bucket).await {
        Ok((config, _)) => config,
        Err(_) => return None, // No CORS config, no headers to add
    };

    // Early return if no CORS rules configured
    if cors_config.cors_rules.is_empty() {
        return Some(HeaderMap::new());
    }

    // Check if method is supported and get its string representation
    const SUPPORTED_METHODS: &[&str] = &["GET", "PUT", "POST", "DELETE", "HEAD", "OPTIONS"];
    let method_str = method.as_str();
    if !SUPPORTED_METHODS.contains(&method_str) {
        return Some(HeaderMap::new());
    }

    // Use Access-Control-Request-Method if present (for preflight and non-preflight requests),
    // otherwise fall back to the actual HTTP method.
    let is_preflight = method == http::Method::OPTIONS;
    let requested_method = request
        .requested_method
        .as_ref()
        .and_then(|v| v.to_str().ok())
        .unwrap_or(method_str);

    // Get requested headers from preflight request
    let requested_headers = if is_preflight {
        request
            .requested_headers
            .as_ref()
            .and_then(|v| v.to_str().ok())
            .map(|h| h.split(',').map(|s| s.trim().to_lowercase()).collect::<Vec<_>>())
    } else {
        None
    };

    // Find matching CORS rule
    for rule in cors_config.cors_rules.iter() {
        // Check if origin matches
        let origin_matches = rule.allowed_origins.iter().any(|allowed_origin| {
            if allowed_origin == "*" {
                true
            } else {
                // Exact match or pattern match (support wildcards like https://*.example.com)
                allowed_origin == origin || matches_origin_pattern(allowed_origin, origin)
            }
        });

        if !origin_matches {
            continue;
        }

        // Check if method is allowed
        let method_allowed = rule
            .allowed_methods
            .iter()
            .any(|allowed_method| allowed_method.as_str() == requested_method);

        if !method_allowed {
            continue;
        }

        // Validate AllowedHeaders if present in the request
        if let Some(ref req_headers) = requested_headers {
            if let Some(ref allowed_headers) = rule.allowed_headers {
                // Check if all requested headers are allowed
                let all_headers_allowed = req_headers.iter().all(|req_header| {
                    allowed_headers.iter().any(|allowed_header| {
                        let allowed_lower = allowed_header.to_lowercase();
                        // "*" allows all headers, or exact match
                        allowed_lower == "*" || allowed_lower == *req_header
                    })
                });

                if !all_headers_allowed {
                    // If not all headers are allowed, skip this rule
                    continue;
                }
            } else if !req_headers.is_empty() {
                // If no AllowedHeaders specified but headers were requested, skip this rule
                // Unless the rule explicitly allows all headers
                continue;
            }
        }

        // Found matching rule, build response headers
        let mut response_headers = HeaderMap::new();

        // Access-Control-Allow-Origin
        // Credentials mode + wildcard allow list requires echoing the request origin.
        // Browsers reject `Access-Control-Allow-Origin: *` with `credentials: include`.
        let has_wildcard_origin = rule.allowed_origins.iter().any(|o| o == "*");
        let credentialed_request = request.credentialed;

        if has_wildcard_origin {
            if credentialed_request {
                response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN, origin_header.clone());
            } else {
                response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN, HeaderValue::from_static("*"));
            }
        } else {
            response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_ORIGIN, origin_header.clone());
        }

        // Credentials mode requires explicit allow-credentials.
        if credentialed_request {
            response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_CREDENTIALS, HeaderValue::from_static("true"));
        }

        // Access-Control-Allow-Methods (required for preflight)
        if is_preflight || !rule.allowed_methods.is_empty() {
            let methods_str = rule.allowed_methods.iter().map(|m| m.as_str()).collect::<Vec<_>>().join(", ");
            if let Ok(methods_value) = HeaderValue::from_str(&methods_str) {
                response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_METHODS, methods_value);
            }
        }

        // Access-Control-Allow-Headers (required for preflight if headers were requested)
        if is_preflight && let Some(ref requested_headers) = requested_headers {
            // Every requested header matched this rule; do not expose its wildcard
            // or grant headers that the preflight did not request.
            let headers_str = requested_headers.join(",");
            if let Ok(headers_value) = HeaderValue::from_str(&headers_str) {
                response_headers.insert(cors::response::ACCESS_CONTROL_ALLOW_HEADERS, headers_value);
            }
        }
        // Access-Control-Expose-Headers (for actual requests)
        if !is_preflight && let Some(ref expose_headers) = rule.expose_headers {
            let expose_headers_str = expose_headers.iter().map(|h| h.as_str()).collect::<Vec<_>>().join(", ");
            if let Ok(expose_value) = HeaderValue::from_str(&expose_headers_str) {
                response_headers.insert(cors::response::ACCESS_CONTROL_EXPOSE_HEADERS, expose_value);
            }
        }

        // Access-Control-Max-Age (for preflight requests)
        if is_preflight
            && let Some(max_age) = rule.max_age_seconds
            && let Ok(max_age_value) = HeaderValue::from_str(&max_age.to_string())
        {
            response_headers.insert(cors::response::ACCESS_CONTROL_MAX_AGE, max_age_value);
        }

        return Some(response_headers);
    }

    Some(HeaderMap::new()) // No matching rule found
}
/// Check if an origin matches a pattern (supports wildcards like https://*.example.com)
pub(crate) fn matches_origin_pattern(pattern: &str, origin: &str) -> bool {
    // Simple wildcard matching: * matches any sequence
    if pattern.contains('*') {
        let pattern_parts: Vec<&str> = pattern.split('*').collect();
        if pattern_parts.len() == 2 {
            origin.starts_with(pattern_parts[0]) && origin.ends_with(pattern_parts[1])
        } else {
            false
        }
    } else {
        pattern == origin
    }
}

/// Parse part number from Option<i32> to Option<usize> with validation
/// This function checks that the part number is greater than 0 and
/// converts it to usize, returning an error if invalid
///
/// # Arguments
/// * `part_number` - The optional part number as i32
/// * `op` - The operation name for logging purposes
///
/// # Returns
/// * `Ok(Some(usize))` if part number is valid
/// * `Ok(None)` if part number is None
/// * `Err(S3Error)` if part number is invalid (0 or overflow)
#[inline]
pub(crate) fn parse_part_number_i32_to_usize(part_number: Option<i32>, op: &'static str) -> S3Result<Option<usize>> {
    match part_number {
        None => Ok(None),
        Some(n) if !(1..=MAX_MULTIPART_PART_NUMBER).contains(&n) => Err(S3Error::with_message(
            S3ErrorCode::InvalidArgument,
            format!("{op}: partNumber must be between 1 and {MAX_MULTIPART_PART_NUMBER}"),
        )),
        Some(n) => Ok(Some(n as usize)),
    }
}

#[cfg(test)]
mod object_key_admission_tests {
    use super::{validate_new_object_key, validate_object_key};

    #[test]
    fn storage_sidecar_keys_are_rejected_only_for_new_writes() {
        for reserved in ["xl.meta", "xl.meta.bkp", "delete-prepared", "delete-quorum-committed"] {
            for key in [
                reserved.to_string(),
                format!("parent/uuid/{reserved}"),
                format!("parent/{reserved}/child"),
                reserved.to_uppercase(),
            ] {
                for operation in ["PutObject", "COPY (dest)", "CreateMultipartUpload", "CompleteMultipartUpload"] {
                    assert!(validate_new_object_key(&key, operation).is_err(), "{operation}: {key}");
                }
                assert!(validate_object_key(&key, "GetObject").is_ok(), "legacy read: {key}");
                assert!(validate_object_key(&key, "DeleteObject").is_ok(), "legacy cleanup: {key}");
            }
            assert!(validate_new_object_key(&format!("ordinary/{reserved}-report"), "PutObject").is_ok());
        }
    }

    #[test]
    fn xml_invalid_keys_are_rejected_only_for_new_writes() {
        for byte in (1u8..32).filter(|byte| !matches!(byte, 9 | 10 | 13)) {
            let key = format!("legacy-{}", char::from(byte));
            assert!(validate_new_object_key(&key, "PutObject").is_err());
            assert!(validate_object_key(&key, "GetObject").is_ok());
            assert!(validate_object_key(&key, "DeleteObject").is_ok());
        }
        for key in ["ordinary/key", "tab\tkey", "unicode-中文", "directory/"] {
            assert!(validate_new_object_key(key, "PutObject").is_ok());
        }
    }

    #[test]
    fn reserved_directory_marker_keys_are_rejected() {
        for key in [
            "__XLDIR__",
            "__XLDIR__/",
            "prefix__XLDIR__/object",
            "object__XLDIR__",
            "a/__XLDIR__/b",
        ] {
            for operation in ["PutObject", "COPY (dest)", "CreateMultipartUpload", "CompleteMultipartUpload"] {
                assert!(validate_object_key(key, operation).is_err(), "{operation}: {key}");
            }
        }
        for key in ["ordinary/key", "xldir", "__xldir__", "directory/", "unicode-中文"] {
            assert!(validate_object_key(key, "PutObject").is_ok(), "{key}");
        }
    }
}
