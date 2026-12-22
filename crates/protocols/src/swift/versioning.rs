// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Object Versioning Support for Swift API
//!
//! Implements Swift object versioning where old versions are automatically
//! archived when objects are overwritten or deleted.
//!
//! # Architecture
//!
//! - **Version-enabled container**: Primary container holding current objects
//! - **Archive container**: Separate container storing old versions
//! - **Version naming**: `{inverted_timestamp}/{container}/{object}`
//!
//! # Version Naming Convention
//!
//! Versions are stored with inverted timestamps so newer versions sort first:
//! ```text
//! Original: /v1/AUTH_test/photos/cat.jpg
//! Version 1: /v1/AUTH_test/archive/9999999999.999999999/photos/cat.jpg
//! Version 2: /v1/AUTH_test/archive/9999999999.999999998/photos/cat.jpg
//! ```
//!
//! The timestamp is calculated as: `9999999999.999999999 - current_timestamp`
//!
//! Timestamps use 9 decimal places (nanosecond precision) to prevent collisions
//! in high-throughput scenarios where multiple versions are created rapidly.
//!
//! # Versioning Flow
//!
//! ## On PUT (overwrite):
//! 1. Check if container has versioning enabled
//! 2. If object exists, copy it to archive with versioned name
//! 3. Proceed with normal PUT operation
//!
//! ## On DELETE:
//! 1. Check if container has versioning enabled
//! 2. Delete current object
//! 3. List versions in archive (newest first)
//! 4. If versions exist, restore newest to current container
//! 5. Delete restored version from archive

use super::account::validate_account_access;
use super::container::ContainerMapper;
use super::object::{ObjectKeyMapper, head_object};
use super::resolve_swift_object_store_handle;
use super::storage_api::container::{BucketOperations as _, BucketOptions};
use super::storage_api::error::is_swift_bucket_not_found;
use super::storage_api::versioning::ListOperations as _;
use super::{SwiftError, SwiftResult};
use rustfs_credentials::Credentials;
use std::collections::HashSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use tracing::{debug, error, warn};

const LOG_COMPONENT_PROTOCOLS: &str = "protocols";
const LOG_SUBSYSTEM_SWIFT_VERSIONING: &str = "swift_versioning";
const EVENT_SWIFT_VERSIONING_ARCHIVE_STATE: &str = "swift_versioning_archive_state";
const EVENT_SWIFT_VERSIONING_RESTORE_STATE: &str = "swift_versioning_restore_state";
const EVENT_SWIFT_VERSIONING_LIST_STATE: &str = "swift_versioning_list_state";
const NANOS_PER_SECOND: u64 = 1_000_000_000;
const VERSION_TIMESTAMP_MAX_SECONDS: u64 = 9_999_999_999;
const VERSION_TIMESTAMP_MAX_NANOS: u64 = VERSION_TIMESTAMP_MAX_SECONDS * NANOS_PER_SECOND + (NANOS_PER_SECOND - 1);

static LAST_VERSION_UNIX_NANOS: AtomicU64 = AtomicU64::new(0);

/// Generate a version name for an archived object
///
/// Version names use inverted timestamps to sort newest-first:
/// Format: `{inverted_timestamp}/{container}/{object}`
///
/// # Example
/// ```text
/// Container: "photos"
/// Object: "cat.jpg"
/// Timestamp: 1709740800.123456789
/// Result: "9990259199.876543210/photos/cat.jpg"
/// ```
///
/// # Precision
/// Uses 9 decimal places (nanosecond precision) to prevent timestamp
/// collisions in high-throughput scenarios (up to 1 billion ops/sec).
///
/// # Arguments
/// * `container` - Original container name
/// * `object` - Original object name
///
/// # Returns
/// Versioned object name with inverted timestamp prefix
pub fn generate_version_name(container: &str, object: &str) -> String {
    let unix_nanos = next_version_unix_nanos();
    let inverted_nanos = VERSION_TIMESTAMP_MAX_NANOS.saturating_sub(unix_nanos);
    let inverted_seconds = inverted_nanos / NANOS_PER_SECOND;
    let inverted_subsec_nanos = inverted_nanos % NANOS_PER_SECOND;

    // Format: {inverted_timestamp}/{container}/{object}
    // 9 decimal places = nanosecond precision (prevents collisions up to 1B ops/sec)
    format!("{inverted_seconds:010}.{inverted_subsec_nanos:09}/{container}/{object}")
}

fn current_unix_nanos() -> u64 {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_else(|_| std::time::Duration::from_secs(0));

    now.as_secs()
        .saturating_mul(NANOS_PER_SECOND)
        .saturating_add(u64::from(now.subsec_nanos()))
}

fn next_version_unix_nanos() -> u64 {
    let now = current_unix_nanos();
    let mut observed = LAST_VERSION_UNIX_NANOS.load(Ordering::Acquire);

    loop {
        let candidate = now.max(observed.saturating_add(1)).min(VERSION_TIMESTAMP_MAX_NANOS);
        match LAST_VERSION_UNIX_NANOS.compare_exchange_weak(observed, candidate, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return candidate,
            Err(actual) => observed = actual,
        }
    }
}

/// Whether an archived Swift object name is a version of `container/object`.
///
/// Version names are `{timestamp}/{container}/{object}`; matching the whole
/// path after the timestamp avoids treating another object's version as this
/// object's when one name is a suffix of the other.
fn version_name_matches(swift_name: &str, container: &str, object: &str) -> bool {
    let Some((timestamp, path)) = swift_name.split_once('/') else {
        return false;
    };
    let Some((seconds, fraction)) = timestamp.split_once('.') else {
        return false;
    };
    !seconds.is_empty()
        && !fraction.is_empty()
        && seconds.bytes().all(|byte| byte.is_ascii_digit())
        && fraction.bytes().all(|byte| byte.is_ascii_digit())
        && path.strip_prefix(container).and_then(|rest| rest.strip_prefix('/')) == Some(object)
}

/// Archive the current version of an object before overwriting
///
/// This function is called before PUT operations on versioned containers.
/// It copies the current object to the archive container with a versioned name.
///
/// # Arguments
/// * `account` - Account identifier
/// * `container` - Container name (primary container)
/// * `object` - Object name to archive
/// * `archive_container` - Archive container name
/// * `credentials` - Keystone credentials
///
/// # Returns
/// - Ok(()) if archiving succeeded or object doesn't exist
/// - Err if archiving failed
///
/// # Notes
/// - If object doesn't exist, returns Ok(()) (nothing to archive)
/// - Preserves all metadata from original object
/// - Generates timestamp-based version name
pub async fn archive_current_version(
    account: &str,
    container: &str,
    object: &str,
    archive_container: &str,
    credentials: &Credentials,
) -> SwiftResult<()> {
    debug!(
        event = EVENT_SWIFT_VERSIONING_ARCHIVE_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
        state = "started",
        account = %account,
        container = %container,
        object = %object,
        archive_container = %archive_container,
        "swift versioning archive state changed"
    );

    // Check if object exists
    let _object_info = match head_object(account, container, object, credentials).await {
        Ok(info) => info,
        Err(SwiftError::NotFound(_)) => {
            // Object doesn't exist - nothing to archive
            debug!(
                event = EVENT_SWIFT_VERSIONING_ARCHIVE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
                result = "skipped",
                reason = "object_missing",
                account = %account,
                container = %container,
                object = %object,
                archive_container = %archive_container,
                "swift versioning archive state changed"
            );
            return Ok(());
        }
        Err(e) => return Err(e),
    };

    // Generate version name
    let version_name = generate_version_name(container, object);

    debug!(
        event = EVENT_SWIFT_VERSIONING_ARCHIVE_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
        state = "version_name_generated",
        container = %container,
        object = %object,
        version_name = %version_name,
        "swift versioning archive state changed"
    );

    // Copy through Swift's object copy path so the source snapshot is read with
    // its metadata/encryption state and written through the normal object writer.
    // Archived versions must not retain the live object's x-delete-at metadata,
    // which would otherwise expire version history (including after versioning
    // is disabled). Propagate typed errors; only a concurrent source deletion
    // is a no-op.
    match super::object::copy_object_without_expiration(
        account,
        container,
        object,
        account,
        archive_container,
        &version_name,
        credentials,
        &http::HeaderMap::new(),
    )
    .await
    {
        Ok(_) => {}
        Err(SwiftError::NotFound(message)) if message.starts_with("Source object") => {
            debug!(
                event = EVENT_SWIFT_VERSIONING_ARCHIVE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
                result = "skipped",
                reason = "source_missing_during_archive",
                account = %account,
                container = %container,
                object = %object,
                archive_container = %archive_container,
                version_name = %version_name,
                "swift versioning archive state changed"
            );
            return Ok(());
        }
        Err(e) => {
            error!(
                event = EVENT_SWIFT_VERSIONING_ARCHIVE_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
                result = "copy_failed",
                archive_container = %archive_container,
                version_name = %version_name,
                error = %e,
                "swift versioning archive state changed"
            );
            return Err(e);
        }
    }

    debug!(
        event = EVENT_SWIFT_VERSIONING_ARCHIVE_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
        result = "archived",
        account = %account,
        container = %container,
        object = %object,
        archive_container = %archive_container,
        version_name = %version_name,
        "swift versioning archive state changed"
    );

    Ok(())
}

/// Restore the previous version of an object after deletion
///
/// This function is called after DELETE operations on versioned containers.
/// It finds the newest archived version and restores it to the current container.
///
/// # Arguments
/// * `account` - Account identifier
/// * `container` - Container name (primary container)
/// * `object` - Object name to restore
/// * `archive_container` - Archive container name
/// * `credentials` - Keystone credentials
///
/// # Returns
/// - Ok(true) if a version was restored
/// - Ok(false) if no versions exist
/// - Err if restore failed
///
/// # Notes
/// - Lists versions sorted by timestamp (newest first)
/// - Restores only the newest version
/// - Deletes the restored version from archive
pub async fn restore_previous_version(
    account: &str,
    container: &str,
    object: &str,
    archive_container: &str,
    credentials: &Credentials,
) -> SwiftResult<bool> {
    debug!(
        event = EVENT_SWIFT_VERSIONING_RESTORE_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
        state = "started",
        account = %account,
        container = %container,
        object = %object,
        archive_container = %archive_container,
        "swift versioning restore state changed"
    );

    // List versions for this object
    let versions = list_object_versions(account, container, object, archive_container, credentials).await?;

    if versions.is_empty() {
        debug!(
            event = EVENT_SWIFT_VERSIONING_RESTORE_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
            result = "not_found",
            account = %account,
            container = %container,
            object = %object,
            archive_container = %archive_container,
            "swift versioning restore state changed"
        );
        return Ok(false);
    }

    // Get newest version (first in list, since they're sorted newest-first)
    let newest_version = &versions[0];

    debug!(
        event = EVENT_SWIFT_VERSIONING_RESTORE_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
        state = "selected",
        version_name = %newest_version,
        "swift versioning restore state changed"
    );

    // Restore through Swift's object copy path so the archived snapshot is read
    // with its metadata/encryption state and written through the normal object
    // writer, preserving typed Swift errors instead of flattening them to 500.
    // Pre-existing archives may still carry an x-delete-at value: stripping it
    // on restore prevents immediate expiration and deletion of the live object.
    super::object::copy_object_without_expiration(
        account,
        archive_container,
        newest_version,
        account,
        container,
        object,
        credentials,
        &http::HeaderMap::new(),
    )
    .await
    .map_err(|e| {
        error!(
            event = EVENT_SWIFT_VERSIONING_RESTORE_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
            result = "copy_failed",
            archive_container = %archive_container,
            version_name = %newest_version,
            error = %e,
            "swift versioning restore state changed"
        );
        e
    })?;

    // Delete the restored archive entry through the Swift object delete path so
    // archive usage overlay and expiration tracking are updated consistently.
    // The live object is already restored, so a cleanup failure is logged but
    // must not make the caller treat the restore as failed.
    if let Err(e) = super::object::delete_object(account, archive_container, newest_version, credentials).await {
        warn!(
            event = EVENT_SWIFT_VERSIONING_RESTORE_STATE,
            component = LOG_COMPONENT_PROTOCOLS,
            subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
            result = "archive_cleanup_failed",
            archive_container = %archive_container,
            version_name = %newest_version,
            error = %e,
            "swift versioning restore state changed"
        );
    }

    debug!(
        event = EVENT_SWIFT_VERSIONING_RESTORE_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
        result = "restored",
        account = %account,
        container = %container,
        object = %object,
        archive_container = %archive_container,
        version_name = %newest_version,
        "swift versioning restore state changed"
    );

    Ok(true)
}

/// List all versions of an object in the archive container
///
/// Returns versions sorted by timestamp (newest first).
///
/// # Arguments
/// * `account` - Account identifier
/// * `container` - Original container name
/// * `object` - Original object name
/// * `archive_container` - Archive container name
/// * `credentials` - Keystone credentials
///
/// # Returns
/// Vec of version names (full paths including timestamp prefix)
///
/// # Example
/// ```text
/// Input: account="AUTH_test", container="photos", object="cat.jpg"
/// Output: [
///     "9999999999.99999/photos/cat.jpg",
///     "9999999999.99998/photos/cat.jpg",
///     "9999999999.99997/photos/cat.jpg",
/// ]
/// ```
pub async fn list_object_versions(
    account: &str,
    container: &str,
    object: &str,
    archive_container: &str,
    credentials: &Credentials,
) -> SwiftResult<Vec<String>> {
    debug!(
        event = EVENT_SWIFT_VERSIONING_LIST_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
        state = "started",
        account = %account,
        container = %container,
        object = %object,
        archive_container = %archive_container,
        "swift versioning list state changed"
    );

    // Validate account and get project_id
    let project_id = validate_account_access(account, credentials)?;

    // Map archive container to S3 bucket
    let mapper = ContainerMapper::default();
    let archive_bucket = mapper.swift_to_s3_bucket(archive_container, &project_id);

    // Get storage layer
    let Some(store) = resolve_swift_object_store_handle() else {
        return Err(SwiftError::InternalServerError("Storage layer not initialized".to_string()));
    };

    // Verify the archive container exists before listing. List backends may
    // collapse an absent bucket into an empty page, which would make restore
    // report "no versions" and let versioned DELETE remove the live object.
    store
        .get_bucket_info(&archive_bucket, &BucketOptions::default())
        .await
        .map_err(|e| {
            error!(
                event = EVENT_SWIFT_VERSIONING_LIST_STATE,
                component = LOG_COMPONENT_PROTOCOLS,
                subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
                result = "archive_check_failed",
                archive_bucket = %archive_bucket,
                error = %e,
                "swift versioning list state changed"
            );
            if is_swift_bucket_not_found(&e) {
                SwiftError::NotFound("Archive container not found".to_string())
            } else {
                SwiftError::InternalServerError("Failed to list versions".to_string())
            }
        })?;

    // Versions are stored as {timestamp}/{container}/{object}, so the archive
    // cannot be listed with a prefix. Page through the archive and match the
    // stored path exactly after the timestamp component.
    let mut versions: Vec<String> = Vec::new();
    let mut continuation_token: Option<String> = None;
    let mut seen_tokens = HashSet::new();

    loop {
        let list_result = Arc::clone(&store)
            .list_objects_v2(&archive_bucket, "", continuation_token.clone(), None, 1000, false, None, false)
            .await
            .map_err(|e| {
                error!(
                    event = EVENT_SWIFT_VERSIONING_LIST_STATE,
                    component = LOG_COMPONENT_PROTOCOLS,
                    subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
                    result = "archive_list_failed",
                    archive_bucket = %archive_bucket,
                    error = %e,
                    "swift versioning list state changed"
                );
                if is_swift_bucket_not_found(&e) {
                    SwiftError::NotFound("Archive container not found".to_string())
                } else {
                    SwiftError::InternalServerError("Failed to list versions".to_string())
                }
            })?;

        for obj_info in list_result.objects {
            // Convert S3 key back to Swift object name
            let swift_name = ObjectKeyMapper::s3_to_swift_name(&obj_info.name);

            if version_name_matches(&swift_name, container, object) {
                versions.push(swift_name);
            }
        }

        if !list_result.is_truncated {
            break;
        }
        let Some(next_token) = list_result.next_continuation_token.filter(|token| !token.is_empty()) else {
            return Err(SwiftError::InternalServerError(
                "Archive listing was truncated without a continuation token".to_string(),
            ));
        };
        if !seen_tokens.insert(next_token.clone()) {
            return Err(SwiftError::InternalServerError(
                "Archive listing returned a repeated continuation token".to_string(),
            ));
        }
        continuation_token = Some(next_token);
    }

    // Sort by timestamp (newest first)
    // Since timestamps are inverted (newer = smaller number), ascending string sort
    // gives us newest first because smaller numbers sort first lexicographically
    versions.sort(); // Ascending sort for inverted timestamps

    debug!(
        event = EVENT_SWIFT_VERSIONING_LIST_STATE,
        component = LOG_COMPONENT_PROTOCOLS,
        subsystem = LOG_SUBSYSTEM_SWIFT_VERSIONING,
        result = "listed",
        account = %account,
        container = %container,
        object = %object,
        archive_container = %archive_container,
        version_count = versions.len(),
        "swift versioning list state changed"
    );

    Ok(versions)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_version_name() {
        let version = generate_version_name("photos", "cat.jpg");

        // Should have format: {timestamp}/photos/cat.jpg
        assert!(version.contains("/photos/cat.jpg"));

        // Timestamp part should be a float with 5 decimal places
        let parts: Vec<&str> = version.split('/').collect();
        assert_eq!(parts.len(), 3);
        assert_eq!(parts[1], "photos");
        assert_eq!(parts[2], "cat.jpg");

        // Timestamp should be parseable as f64
        let timestamp: f64 = parts[0].parse().expect("Timestamp should be a float");
        assert!(timestamp > 0.0);
        assert!(timestamp < 10000000000.0); // Reasonable range
    }

    #[test]
    fn test_version_name_timestamp_ordering() {
        // Generate two version names with a small delay
        let version1 = generate_version_name("photos", "test.jpg");
        std::thread::sleep(std::time::Duration::from_millis(10));
        let version2 = generate_version_name("photos", "test.jpg");

        // Extract timestamps
        let ts1: f64 = version1.split('/').next().unwrap().parse().unwrap();
        let ts2: f64 = version2.split('/').next().unwrap().parse().unwrap();

        // Newer version should have SMALLER timestamp (inverted)
        assert!(ts2 < ts1, "Newer version should have smaller inverted timestamp");

        // When sorted in ASCENDING order (a.cmp(b)), smaller timestamps come first
        // Since timestamps are inverted, this gives us newest first
        let mut versions = [version1.clone(), version2.clone()];
        versions.sort(); // Ascending sort

        // The newest version (version2, with smaller timestamp) should come first
        assert_eq!(
            versions[0], version2,
            "After ascending sort, newer version (smaller timestamp) should be first"
        );
        assert_eq!(versions[1], version1);
    }

    #[test]
    fn test_version_name_different_objects() {
        let version1 = generate_version_name("photos", "cat.jpg");
        let version2 = generate_version_name("photos", "dog.jpg");
        let version3 = generate_version_name("videos", "cat.jpg");

        // Different objects should have different paths
        assert!(version1.ends_with("/photos/cat.jpg"));
        assert!(version2.ends_with("/photos/dog.jpg"));
        assert!(version3.ends_with("/videos/cat.jpg"));
    }

    #[test]
    fn test_version_name_format() {
        let version = generate_version_name("my-container", "my-object.txt");

        // Should match pattern: {float}.{9digits}/{container}/{object}
        let pattern = regex::Regex::new(r"^\d+\.\d{9}/my-container/my-object\.txt$").unwrap();
        assert!(pattern.is_match(&version), "Version name format incorrect: {}", version);
    }

    #[test]
    fn test_version_timestamp_inversion() {
        // Test that timestamp inversion works correctly
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap().as_secs_f64();

        let inverted = 9999999999.99999 - now;

        // Inverted timestamp should be positive and reasonable
        assert!(inverted > 7000000000.0); // We're past year 2000
        assert!(inverted < 10000000000.0); // Before year 2286
    }

    #[test]
    fn test_version_name_special_characters() {
        // Test versioning with special characters in names
        let version = generate_version_name("my-container", "path/to/object.txt");

        // Should preserve the path structure
        assert!(version.ends_with("/my-container/path/to/object.txt"));
    }

    #[test]
    fn test_version_name_matching_requires_exact_path_and_timestamp() {
        let version = generate_version_name("photos", "cat.jpg");
        assert!(version_name_matches(&version, "photos", "cat.jpg"));
        assert!(!version_name_matches(&version, "photos", "dog.jpg"));
        assert!(!version_name_matches(&version, "videos", "cat.jpg"));

        let other_object = format!("{}/other/x/photos/cat.jpg", "9999999999.000000000");
        assert!(
            !version_name_matches(&other_object, "photos", "cat.jpg"),
            "a version of another object ending in /photos/cat.jpg must not match"
        );
        let nested_container = format!("{}/photos/2024/cat.jpg", "9999999999.000000000");
        assert!(version_name_matches(&nested_container, "photos/2024", "cat.jpg"));
        let non_version = "not-a-timestamp/photos/cat.jpg";
        assert!(!version_name_matches(non_version, "photos", "cat.jpg"));
    }

    #[test]
    fn test_list_versions_filtering() {
        // Simulate filtering logic for list_object_versions
        let archive_objects = vec![
            "9999999999.99999/photos/cat.jpg",
            "9999999999.99998/photos/cat.jpg",
            "9999999999.99997/photos/dog.jpg", // Different object
            "9999999999.99996/videos/cat.jpg", // Different container
        ];

        let target_suffix = "/photos/cat.jpg";
        let mut versions: Vec<String> = archive_objects
            .into_iter()
            .filter(|name| name.ends_with(target_suffix))
            .map(|s| s.to_string())
            .collect();

        versions.sort(); // Ascending sort for inverted timestamps

        // Should have 2 versions of photos/cat.jpg
        assert_eq!(versions.len(), 2);
        // With ascending sort and inverted timestamps, smaller timestamp comes first (newest)
        assert!(versions[0].starts_with("9999999999.99998")); // Newer version first
        assert!(versions[1].starts_with("9999999999.99999")); // Older version second
    }

    #[test]
    fn test_version_timestamp_uniqueness() {
        // Generate many versions quickly to test uniqueness
        let mut timestamps = std::collections::HashSet::new();

        for _ in 0..100 {
            let version = generate_version_name("test", "object");
            let ts = version.split('/').next().unwrap().to_string();
            timestamps.insert(ts);
        }

        assert_eq!(timestamps.len(), 100, "Version timestamps should be unique");
    }
}
