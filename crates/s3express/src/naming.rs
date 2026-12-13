// Copyright 2026 RustFS Team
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

//! AWS S3 Express One Zone naming, ARN, endpoint, and parameter validators.

use crate::ExpressError;

/// Suffix identifying AWS S3 Express One Zone directory buckets (`--<az-id>--x-s3`).
pub const DIRECTORY_BUCKET_SUFFIX: &str = "--x-s3";
/// Suffix identifying AWS S3 Express One Zone directory bucket access points (`--<az-id>--xa-s3`).
pub const DIRECTORY_ACCESS_POINT_SUFFIX: &str = "--xa-s3";
/// Standard storage class for S3 Express One Zone directory buckets.
pub const STORAGE_CLASS_EXPRESS_ONEZONE: &str = "EXPRESS_ONEZONE";
/// Internal physical bucket namespace prefix, never exposed on S3, madmin, or user policy surfaces.
pub const INTERNAL_PHYSICAL_NAMESPACE_PREFIX: &str = "__rustfs_dir_internal__";

const RESERVED_PREFIXES: &[&str] = &["xn--", "sthree-", "amzn-s3-demo-"];
const MIN_BUCKET_LEN: usize = 3;
const MAX_BUCKET_LEN: usize = 63;
const MAX_CLIENT_TOKEN_LEN: usize = 64;

/// Parsed components of a valid AWS S3 Express One Zone directory bucket name.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryBucketName {
    pub full_name: String,
    pub base_name: String,
    pub az_id: String,
}

/// Parsed components of a valid directory bucket access point name/alias.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DirectoryAccessPointName {
    pub full_name: String,
    pub base_name: String,
    pub az_id: String,
}

/// Validate a directory bucket name against AWS S3 Express One Zone naming rules.
///
/// Format: `<base-name>--<az-id>--x-s3`
/// - Total length 3..=63 characters
/// - Only lowercase ASCII letters (`a-z`), digits (`0-9`), and hyphens (`-`)
/// - Must start and end with lowercase alphanumeric character
/// - Must not begin with reserved prefixes (`xn--`, `sthree-`, `amzn-s3-demo-`)
/// - `<base-name>` must be non-empty, start/end alphanumeric, and not contain `--`
/// - `<az-id>` must be non-empty, start/end alphanumeric, and not contain `--`
pub fn validate_directory_bucket_name(name: &str) -> Result<DirectoryBucketName, ExpressError> {
    if name.len() < MIN_BUCKET_LEN || name.len() > MAX_BUCKET_LEN {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket name must be between 3 and 63 characters".into(),
        ));
    }
    if !is_lower_alnum_hyphen(name) {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket name must contain only lowercase letters, numbers, and hyphens".into(),
        ));
    }
    let bytes = name.as_bytes();
    if !bytes[0].is_ascii_lowercase() && !bytes[0].is_ascii_digit() {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket name must begin with a lowercase letter or number".into(),
        ));
    }
    if !bytes[bytes.len() - 1].is_ascii_lowercase() && !bytes[bytes.len() - 1].is_ascii_digit() {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket name must end with a lowercase letter or number".into(),
        ));
    }
    for prefix in RESERVED_PREFIXES {
        if name.starts_with(prefix) {
            return Err(ExpressError::InvalidBucketName(format!(
                "Directory bucket name must not start with reserved prefix '{prefix}'"
            )));
        }
    }
    let Some(without_suffix) = name.strip_suffix(DIRECTORY_BUCKET_SUFFIX) else {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket name must end with '--<az-id>--x-s3'".into(),
        ));
    };
    let Some((base_name, az_id)) = without_suffix.rsplit_once("--") else {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket name must follow '<base>--<az-id>--x-s3'".into(),
        ));
    };
    if base_name.is_empty() || az_id.is_empty() {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket base name and Availability Zone ID must be non-empty".into(),
        ));
    }
    if base_name.contains("--") || az_id.contains("--") {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket base name and Availability Zone ID must not contain '--'".into(),
        ));
    }
    if !starts_and_ends_alnum(base_name) || !starts_and_ends_alnum(az_id) {
        return Err(ExpressError::InvalidBucketName(
            "Directory bucket base name and Availability Zone ID must start and end with alphanumeric characters".into(),
        ));
    }
    // Availability Zone IDs have at least 3 chars (e.g. "use1-az4" or "az1")
    if az_id.len() < 3 {
        return Err(ExpressError::InvalidBucketName(
            "Availability Zone ID in directory bucket name is too short".into(),
        ));
    }
    Ok(DirectoryBucketName {
        full_name: name.to_owned(),
        base_name: base_name.to_owned(),
        az_id: az_id.to_owned(),
    })
}

/// Returns `true` if `name` is syntactically a valid S3 Express One Zone directory bucket name.
/// NOTE: Never use suffix alone to grant bucket type or authorization; always check the authoritative registry.
#[must_use]
pub fn is_directory_bucket_syntax(name: &str) -> bool {
    validate_directory_bucket_name(name).is_ok()
}

/// Extract the candidate Availability Zone ID from a syntactically valid directory bucket name.
#[must_use]
pub fn parse_directory_bucket_az(name: &str) -> Option<&str> {
    let without_suffix = name.strip_suffix(DIRECTORY_BUCKET_SUFFIX)?;
    let (base, az_id) = without_suffix.rsplit_once("--")?;
    if name.len() < MIN_BUCKET_LEN
        || name.len() > MAX_BUCKET_LEN
        || base.is_empty()
        || az_id.len() < 3
        || base.contains("--")
        || az_id.contains("--")
        || !is_lower_alnum_hyphen(name)
        || !starts_and_ends_alnum(base)
        || !starts_and_ends_alnum(az_id)
    {
        return None;
    }
    Some(az_id)
}

/// Returns `true` if `name` carries the reserved `--x-s3` suffix (used to block new general-purpose collisions).
#[must_use]
pub fn has_reserved_directory_suffix(name: &str) -> bool {
    name.ends_with(DIRECTORY_BUCKET_SUFFIX) || name.ends_with(DIRECTORY_ACCESS_POINT_SUFFIX)
}

/// Validate a directory bucket access point name/alias (`<base>--<az-id>--xa-s3`).
pub fn validate_directory_access_point_name(
    name: &str,
    expected_az_id: Option<&str>,
) -> Result<DirectoryAccessPointName, ExpressError> {
    if name.len() < MIN_BUCKET_LEN || name.len() > MAX_BUCKET_LEN {
        return Err(ExpressError::InvalidArgument(
            "Access point name must be between 3 and 63 characters".into(),
        ));
    }
    if !is_lower_alnum_hyphen(name) {
        return Err(ExpressError::InvalidArgument(
            "Access point name must contain only lowercase letters, numbers, and hyphens".into(),
        ));
    }
    let Some(without_suffix) = name.strip_suffix(DIRECTORY_ACCESS_POINT_SUFFIX) else {
        return Err(ExpressError::InvalidArgument(
            "Directory bucket access point name must end with '--<az-id>--xa-s3'".into(),
        ));
    };
    let Some((base_name, az_id)) = without_suffix.rsplit_once("--") else {
        return Err(ExpressError::InvalidArgument(
            "Directory bucket access point name must follow '<base>--<az-id>--xa-s3'".into(),
        ));
    };
    if base_name.is_empty()
        || az_id.len() < 3
        || base_name.contains("--")
        || az_id.contains("--")
        || !starts_and_ends_alnum(base_name)
        || !starts_and_ends_alnum(az_id)
    {
        return Err(ExpressError::InvalidArgument(
            "Invalid directory bucket access point name syntax".into(),
        ));
    }
    if let Some(expected) = expected_az_id
        && az_id != expected
    {
        return Err(ExpressError::InvalidArgument(format!(
            "Access point Availability Zone '{az_id}' does not match bucket Availability Zone '{expected}'"
        )));
    }
    Ok(DirectoryAccessPointName {
        full_name: name.to_owned(),
        base_name: base_name.to_owned(),
        az_id: az_id.to_owned(),
    })
}

/// Validate `x-amz-client-token` for `RenameObject`: 1..=64 visible ASCII characters (`33..=126`).
pub fn validate_client_token(token: &str) -> Result<(), ExpressError> {
    if token.is_empty() || token.len() > MAX_CLIENT_TOKEN_LEN {
        return Err(ExpressError::InvalidArgument(
            "x-amz-client-token must be between 1 and 64 visible ASCII characters".into(),
        ));
    }
    if !token.bytes().all(|b| (33..=126).contains(&b)) {
        return Err(ExpressError::InvalidArgument(
            "x-amz-client-token must contain only visible ASCII characters (33..=126)".into(),
        ));
    }
    Ok(())
}

/// Build the canonical AWS S3 Express directory bucket ARN.
#[must_use]
pub fn directory_bucket_arn(region: &str, account_id: &str, bucket_name: &str) -> String {
    format!("arn:aws:s3express:{region}:{account_id}:bucket/{bucket_name}")
}

/// Build the canonical AWS S3 Express access point ARN.
#[must_use]
pub fn directory_access_point_arn(region: &str, account_id: &str, access_point_name: &str) -> String {
    format!("arn:aws:s3express:{region}:{account_id}:accesspoint/{access_point_name}")
}

/// Build the internal physical storage key for a directory object segment.
/// Strictly internal; must never be exposed on S3, admin listing, or user policy APIs.
#[must_use]
pub fn internal_physical_key(
    bucket_instance_id: uuid::Uuid,
    object_id: uuid::Uuid,
    segment_id: u32,
    attempt_id: uuid::Uuid,
) -> String {
    format!("{INTERNAL_PHYSICAL_NAMESPACE_PREFIX}/{bucket_instance_id}/{object_id}/seg-{segment_id:05}/{attempt_id}")
}

/// Returns `true` if a physical key or bucket name belongs to the internal directory storage namespace.
#[must_use]
pub fn is_internal_physical_key(key: &str) -> bool {
    key.starts_with(INTERNAL_PHYSICAL_NAMESPACE_PREFIX)
}

/// Validate `ListObjectsV2` parameters for directory buckets per AWS S3 Express rules:
/// - `start-after` is not supported
/// - If `delimiter` is specified, it MUST be `"/"`
/// - If `prefix` is non-empty and `delimiter` is `"/"`, `prefix` MUST end with `"/"`
pub fn validate_directory_list_params(
    delimiter: Option<&str>,
    prefix: Option<&str>,
    start_after: Option<&str>,
) -> Result<(), ExpressError> {
    if let Some(sa) = start_after
        && !sa.is_empty()
    {
        return Err(ExpressError::InvalidArgument(
            "start-after is not supported for directory buckets".into(),
        ));
    }
    if let Some(d) = delimiter
        && !d.is_empty()
        && d != "/"
    {
        return Err(ExpressError::InvalidArgument(
            "Only '/' is supported as delimiter for directory buckets".into(),
        ));
    }
    if delimiter == Some("/")
        && let Some(p) = prefix
        && !p.is_empty()
        && !p.ends_with('/')
    {
        return Err(ExpressError::InvalidArgument(
            "Non-empty prefix must end with '/' when delimiter is '/' for directory buckets".into(),
        ));
    }
    Ok(())
}

/// Validate object key for `RenameObject`: must be non-empty and must not end with `/`.
pub fn validate_rename_key(key: &str, label: &str) -> Result<(), ExpressError> {
    if key.is_empty() {
        return Err(ExpressError::InvalidArgument(format!("{label} key must not be empty")));
    }
    if key.ends_with('/') {
        return Err(ExpressError::InvalidRequest(format!(
            "RenameObject does not support directory keys ending with '/': {label}"
        )));
    }
    if key.len() > 1024 {
        return Err(ExpressError::InvalidArgument(format!(
            "{label} key exceeds maximum length of 1024 bytes"
        )));
    }
    Ok(())
}

/// Parse `x-amz-rename-source` header into the raw logical key within the same directory bucket.
///
/// Per AWS `RenameObject` specification, `x-amz-rename-source` contains ONLY the percent-encoded
/// source key within the target directory bucket (with an optional leading `/`).
/// Preserves consecutive slashes, spaces, `+`, UTF-8 bytes, and keys that happen to begin with
/// `<current_bucket>/`.
pub fn parse_rename_source(raw_header: &str, _current_bucket: &str) -> Result<String, ExpressError> {
    if raw_header.is_empty() {
        return Err(ExpressError::InvalidArgument("x-amz-rename-source must not be empty".into()));
    }
    // Strip at most one leading protocol slash.
    let without_leading = raw_header.strip_prefix('/').unwrap_or(raw_header);
    // Reject query string / versionId parameters (directory buckets are unversioned).
    if without_leading.contains("?versionId=") {
        return Err(ExpressError::InvalidRequest(
            "versionId is not supported for directory bucket RenameObject".into(),
        ));
    }
    let key = percent_encoding::percent_decode_str(without_leading)
        .decode_utf8()
        .map_err(|_| ExpressError::InvalidArgument("x-amz-rename-source contains invalid UTF-8".into()))?
        .into_owned();
    validate_rename_key(&key, "source")?;
    Ok(key)
}

fn is_lower_alnum_hyphen(s: &str) -> bool {
    s.bytes()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn starts_and_ends_alnum(s: &str) -> bool {
    let b = s.as_bytes();
    if b.is_empty() {
        return false;
    }
    let first = b[0];
    let last = b[b.len() - 1];
    (first.is_ascii_lowercase() || first.is_ascii_digit())
        && (last.is_ascii_lowercase() || last.is_ascii_digit())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn valid_directory_bucket_names() {
        let parsed = validate_directory_bucket_name("my-app-data--use1-az4--x-s3").unwrap();
        assert_eq!(parsed.base_name, "my-app-data");
        assert_eq!(parsed.az_id, "use1-az4");
        assert_eq!(parse_directory_bucket_az("my-app-data--use1-az4--x-s3"), Some("use1-az4"));
    }

    #[test]
    fn rejects_invalid_directory_bucket_names() {
        assert!(validate_directory_bucket_name("normal-bucket").is_err());
        assert!(validate_directory_bucket_name("xn--foo--use1-az4--x-s3").is_err());
        assert!(validate_directory_bucket_name("BadCase--use1-az4--x-s3").is_err());
        assert!(validate_directory_bucket_name("a--b--use1-az4--x-s3").is_err());
        assert!(validate_directory_bucket_name(&format!("{}--use1-az4--x-s3", "a".repeat(55))).is_err());
        assert!(validate_directory_bucket_name("--use1-az4--x-s3").is_err());
    }

    #[test]
    fn validates_client_token_ascii_range() {
        assert!(validate_client_token("token-123_!~").is_ok());
        assert!(validate_client_token("").is_err());
        assert!(validate_client_token("has space").is_err());
        assert!(validate_client_token(&"a".repeat(65)).is_err());
        assert!(validate_client_token("bad\x1fctrl").is_err());
    }

    #[test]
    fn validates_list_params_and_rename_source() {
        assert!(validate_directory_list_params(Some("/"), Some("dir/"), None).is_ok());
        assert!(validate_directory_list_params(Some("/"), Some("dir"), None).is_err());
        assert!(validate_directory_list_params(Some("-"), None, None).is_err());
        assert!(validate_directory_list_params(None, None, Some("a")).is_err());

        let k = parse_rename_source("/a//b%20c+d%25e", "bkt--use1-az4--x-s3").unwrap();
        assert_eq!(k, "a//b c+d%e");
        // Key literally starting with `<current_bucket>/` must NOT be stripped!
        let k_same = parse_rename_source("/bkt--use1-az4--x-s3/report.parquet", "bkt--use1-az4--x-s3").unwrap();
        assert_eq!(k_same, "bkt--use1-az4--x-s3/report.parquet");
        assert!(parse_rename_source("folder/", "bkt--use1-az4--x-s3").is_err());
    }
}
