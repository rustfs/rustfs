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

use convert_case::{Case, Casing};
use std::collections::HashMap;
use std::sync::LazyLock;

pub const LAST_MODIFIED: &str = "Last-Modified";
pub const DATE: &str = "Date";
pub const ETAG: &str = "ETag";
pub const CONTENT_TYPE: &str = "Content-Type";
pub const CONTENT_MD5: &str = "Content-Md5";
pub const CONTENT_ENCODING: &str = "Content-Encoding";
pub const EXPIRES: &str = "Expires";
pub const CONTENT_LENGTH: &str = "Content-Length";
pub const CONTENT_LANGUAGE: &str = "Content-Language";
pub const CONTENT_RANGE: &str = "Content-Range";
pub const CONNECTION: &str = "Connection";
pub const ACCEPT_RANGES: &str = "Accept-Ranges";
pub const AMZ_BUCKET_REGION: &str = "X-Amz-Bucket-Region";
pub const SERVER_INFO: &str = "Server";
pub const RETRY_AFTER: &str = "Retry-After";
pub const LOCATION: &str = "Location";
pub const CACHE_CONTROL: &str = "Cache-Control";
pub const CONTENT_DISPOSITION: &str = "Content-Disposition";
pub const AUTHORIZATION: &str = "Authorization";
pub const ACTION: &str = "Action";
pub const RANGE: &str = "Range";

// S3 storage class
pub const AMZ_STORAGE_CLASS: &str = "x-amz-storage-class";

// S3 object version ID
pub const AMZ_VERSION_ID: &str = "x-amz-version-id";
pub const AMZ_DELETE_MARKER: &str = "x-amz-delete-marker";

// S3 object tagging
pub const AMZ_OBJECT_TAGGING: &str = "X-Amz-Tagging";
/// Lowercase wire form of [`AMZ_OBJECT_TAGGING`] for `HeaderMap` insertion.
pub const AMZ_OBJECT_TAGGING_LOWER: &str = "x-amz-tagging";
pub const AMZ_TAG_COUNT: &str = "x-amz-tagging-count";
pub const AMZ_TAG_DIRECTIVE: &str = "X-Amz-Tagging-Directive";

// S3 transition restore
pub const AMZ_RESTORE: &str = "x-amz-restore";
pub const AMZ_RESTORE_EXPIRY_DAYS: &str = "X-Amz-Restore-Expiry-Days";
pub const AMZ_RESTORE_REQUEST_DATE: &str = "X-Amz-Restore-Request-Date";

// S3 extensions
pub const AMZ_COPY_SOURCE_IF_MODIFIED_SINCE: &str = "x-amz-copy-source-if-modified-since";
pub const AMZ_COPY_SOURCE_IF_UNMODIFIED_SINCE: &str = "x-amz-copy-source-if-unmodified-since";

pub const AMZ_COPY_SOURCE_IF_NONE_MATCH: &str = "x-amz-copy-source-if-none-match";
pub const AMZ_COPY_SOURCE_IF_MATCH: &str = "x-amz-copy-source-if-match";

pub const AMZ_COPY_SOURCE: &str = "X-Amz-Copy-Source";
pub const AMZ_COPY_SOURCE_VERSION_ID: &str = "X-Amz-Copy-Source-Version-Id";
pub const AMZ_COPY_SOURCE_RANGE: &str = "X-Amz-Copy-Source-Range";
pub const AMZ_METADATA_DIRECTIVE: &str = "X-Amz-Metadata-Directive";
pub const AMZ_OBJECT_LOCK_MODE: &str = "X-Amz-Object-Lock-Mode";
pub const AMZ_OBJECT_LOCK_MODE_LOWER: &str = "x-amz-object-lock-mode";
pub const AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE: &str = "X-Amz-Object-Lock-Retain-Until-Date";
pub const AMZ_OBJECT_LOCK_RETAIN_UNTIL_DATE_LOWER: &str = "x-amz-object-lock-retain-until-date";
pub const AMZ_OBJECT_LOCK_LEGAL_HOLD: &str = "X-Amz-Object-Lock-Legal-Hold";
pub const AMZ_OBJECT_LOCK_LEGAL_HOLD_LOWER: &str = "x-amz-object-lock-legal-hold";
pub const AMZ_OBJECT_LOCK_BYPASS_GOVERNANCE: &str = "X-Amz-Bypass-Governance-Retention";
pub const AMZ_BUCKET_REPLICATION_STATUS: &str = "X-Amz-Replication-Status";

/// A successful bucket versioning response can advertise native replica version adoption.
pub const REPLICA_VERSION_ADOPTION_HEADER: &str = "x-rustfs-replica-version-adoption";
pub const REPLICA_VERSION_ADOPTION_VALUE: &str = "source-version-id";

// Snowball auto-extract compatibility headers.
//
// Supported external request headers:
// - X-Amz-Meta-Snowball-Auto-Extract
// - X-Amz-Snowball-Auto-Extract
// - X-Amz-Meta-Snowball-Prefix
// - X-Amz-Meta-Snowball-Ignore-Dirs
// - X-Amz-Meta-Snowball-Ignore-Errors
// - X-Amz-Meta-Minio-Snowball-Prefix
// - X-Amz-Meta-Minio-Snowball-Ignore-Dirs
// - X-Amz-Meta-Minio-Snowball-Ignore-Errors
//
// Internal compatibility headers:
// - X-Amz-Meta-Rustfs-Snowball-Prefix
// - X-Amz-Meta-Rustfs-Snowball-Ignore-Dirs
// - X-Amz-Meta-Rustfs-Snowball-Ignore-Errors
pub const AMZ_SNOWBALL_EXTRACT: &str = "X-Amz-Meta-Snowball-Auto-Extract";
pub const AMZ_SNOWBALL_EXTRACT_ALT: &str = "X-Amz-Snowball-Auto-Extract";
pub const AMZ_SNOWBALL_PREFIX: &str = "X-Amz-Meta-Snowball-Prefix";
pub const AMZ_SNOWBALL_IGNORE_DIRS: &str = "X-Amz-Meta-Snowball-Ignore-Dirs";
pub const AMZ_SNOWBALL_IGNORE_ERRORS: &str = "X-Amz-Meta-Snowball-Ignore-Errors";
pub const AMZ_MINIO_SNOWBALL_PREFIX: &str = "X-Amz-Meta-Minio-Snowball-Prefix";
pub const AMZ_MINIO_SNOWBALL_IGNORE_DIRS: &str = "X-Amz-Meta-Minio-Snowball-Ignore-Dirs";
pub const AMZ_MINIO_SNOWBALL_IGNORE_ERRORS: &str = "X-Amz-Meta-Minio-Snowball-Ignore-Errors";
pub const AMZ_RUSTFS_SNOWBALL_PREFIX: &str = "X-Amz-Meta-Rustfs-Snowball-Prefix";
pub const AMZ_RUSTFS_SNOWBALL_IGNORE_DIRS: &str = "X-Amz-Meta-Rustfs-Snowball-Ignore-Dirs";
pub const AMZ_RUSTFS_SNOWBALL_IGNORE_ERRORS: &str = "X-Amz-Meta-Rustfs-Snowball-Ignore-Errors";

/// Transport controls must not become commands when stored metadata is sent to a tier.
/// Accepts both persisted metadata names and their HTTP header spellings.
pub fn is_snowball_transport_key(key: &str) -> bool {
    let name = if key.len() >= "x-amz-meta-".len()
        && key
            .get(.."x-amz-meta-".len())
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case("x-amz-meta-"))
    {
        &key["x-amz-meta-".len()..]
    } else {
        key
    };
    name.eq_ignore_ascii_case("snowball-auto-extract")
        || key.eq_ignore_ascii_case("x-amz-snowball-auto-extract")
        || ["snowball-prefix", "snowball-ignore-dirs", "snowball-ignore-errors"]
            .iter()
            .any(|suffix| {
                name.len() >= suffix.len()
                    && name
                        .get(name.len() - suffix.len()..)
                        .is_some_and(|tail| tail.eq_ignore_ascii_case(suffix))
            })
}

// Object lock enabled
pub const AMZ_OBJECT_LOCK_ENABLED: &str = "x-amz-bucket-object-lock-enabled";

// Multipart parts count
pub const AMZ_MP_PARTS_COUNT: &str = "x-amz-mp-parts-count";

// Object date/time of expiration
pub const AMZ_EXPIRATION: &str = "x-amz-expiration";

// Dummy putBucketACL
pub const AMZ_ACL: &str = "x-amz-acl";

// Signature V4 related constants.
pub const AMZ_CONTENT_SHA256: &str = "X-Amz-Content-Sha256";
pub const AMZ_DATE: &str = "X-Amz-Date";
pub const AMZ_ALGORITHM: &str = "X-Amz-Algorithm";
pub const AMZ_EXPIRES: &str = "X-Amz-Expires";
pub const AMZ_SIGNED_HEADERS: &str = "X-Amz-SignedHeaders";
pub const AMZ_SIGNATURE: &str = "X-Amz-Signature";
pub const AMZ_CREDENTIAL: &str = "X-Amz-Credential";
pub const AMZ_SECURITY_TOKEN: &str = "X-Amz-Security-Token";
pub const AMZ_DECODED_CONTENT_LENGTH: &str = "X-Amz-Decoded-Content-Length";
pub const AMZ_TRAILER: &str = "X-Amz-Trailer";
pub const AMZ_MAX_PARTS: &str = "X-Amz-Max-Parts";
pub const AMZ_PART_NUMBER_MARKER: &str = "X-Amz-Part-Number-Marker";

// Constants used for GetObjectAttributes and GetObjectVersionAttributes
pub const AMZ_OBJECT_ATTRIBUTES: &str = "X-Amz-Object-Attributes";

// AWS server-side encryption headers for SSE-S3, SSE-KMS and SSE-C.
pub const AMZ_SERVER_SIDE_ENCRYPTION: &str = "X-Amz-Server-Side-Encryption";
pub const AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID: &str = "X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id";
pub const AMZ_SERVER_SIDE_ENCRYPTION_KMS_CONTEXT: &str = "X-Amz-Server-Side-Encryption-Context";
pub const AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED: &str = "X-Amz-Server-Side-Encryption-Bucket-Key-Enabled";
pub const AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM: &str = "X-Amz-Server-Side-Encryption-Customer-Algorithm";
pub const AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY: &str = "X-Amz-Server-Side-Encryption-Customer-Key";
pub const AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5: &str = "X-Amz-Server-Side-Encryption-Customer-Key-Md5";
pub const AMZ_SERVER_SIDE_ENCRYPTION_COPY_CUSTOMER_ALGORITHM: &str =
    "X-Amz-Copy-Source-Server-Side-Encryption-Customer-Algorithm";
pub const AMZ_SERVER_SIDE_ENCRYPTION_COPY_CUSTOMER_KEY: &str = "X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key";
pub const AMZ_SERVER_SIDE_ENCRYPTION_COPY_CUSTOMER_KEY_MD5: &str = "X-Amz-Copy-Source-Server-Side-Encryption-Customer-Key-Md5";

pub const AMZ_ENCRYPTION_AES: &str = "AES256";
pub const AMZ_ENCRYPTION_KMS: &str = "aws:kms";

// Signature v2 related constants
pub const AMZ_SIGNATURE_V2: &str = "Signature";
pub const AMZ_ACCESS_KEY_ID: &str = "AWSAccessKeyId";

// Request id headers.
pub const REQUEST_ID_HEADER: &str = "x-request-id";
pub const AMZ_REQUEST_ID: &str = "x-amz-request-id";
pub const AMZ_REQUEST_HOST_ID: &str = "x-amz-id-2";

// Content Checksums. The standard five x-amz-checksum-* names also exist in
// the zero-internal-dependency rustfs-checksums leaf crate
// (crates/checksums/src/http.rs, which additionally owns the RustFS
// extension names); values are pinned by the S3 wire protocol — keep both
// sides in sync (backlog#1833).
pub const AMZ_CHECKSUM_ALGO: &str = "x-amz-checksum-algorithm";
pub const AMZ_CHECKSUM_CRC32: &str = "x-amz-checksum-crc32";
pub const AMZ_CHECKSUM_CRC32C: &str = "x-amz-checksum-crc32c";
pub const AMZ_CHECKSUM_SHA1: &str = "x-amz-checksum-sha1";
pub const AMZ_CHECKSUM_SHA256: &str = "x-amz-checksum-sha256";
pub const AMZ_CHECKSUM_CRC64NVME: &str = "x-amz-checksum-crc64nvme";
pub const AMZ_CHECKSUM_MODE: &str = "x-amz-checksum-mode";
pub const AMZ_CHECKSUM_TYPE: &str = "x-amz-checksum-type";
pub const AMZ_CHECKSUM_TYPE_FULL_OBJECT: &str = "FULL_OBJECT";
pub const AMZ_CHECKSUM_TYPE_COMPOSITE: &str = "COMPOSITE";

// Post Policy related
pub const AMZ_META_UUID: &str = "X-Amz-Meta-Uuid";
pub const AMZ_META_NAME: &str = "X-Amz-Meta-Name";

pub const AMZ_META_UNENCRYPTED_CONTENT_LENGTH: &str = "X-Amz-Meta-X-Amz-Unencrypted-Content-Length";
pub const AMZ_META_UNENCRYPTED_CONTENT_MD5: &str = "X-Amz-Meta-X-Amz-Unencrypted-Content-Md5";

pub const AMZ_TAGGING_DIRECTIVE: &str = "X-Amz-Tagging-Directive";
/// Lowercase wire form of [`AMZ_TAGGING_DIRECTIVE`] for `HeaderMap` insertion.
pub const AMZ_TAGGING_DIRECTIVE_LOWER: &str = "x-amz-tagging-directive";

// SSEC encryption header constants
pub const SSEC_ALGORITHM_HEADER: &str = "x-amz-server-side-encryption-customer-algorithm";
pub const SSEC_KEY_HEADER: &str = "x-amz-server-side-encryption-customer-key";
pub const SSEC_KEY_MD5_HEADER: &str = "x-amz-server-side-encryption-customer-key-md5";

pub const AMZ_WEBSITE_REDIRECT_LOCATION: &str = "x-amz-website-redirect-location";

pub trait HeaderExt {
    fn lookup(&self, s: &str) -> Option<&str>;
}

impl HeaderExt for HashMap<String, String> {
    fn lookup(&self, s: &str) -> Option<&str> {
        if self.is_empty() {
            return None;
        }
        if let Some(v) = self.get(s) {
            return Some(v);
        }
        let lower = s.to_ascii_lowercase();
        if lower != s
            && let Some(v) = self.get(lower.as_str())
        {
            return Some(v);
        }
        let train = s.to_case(Case::Train);
        if train != s
            && train != lower
            && let Some(v) = self.get(train.as_str())
        {
            return Some(v);
        }

        None
    }
}

static SUPPORTED_QUERY_VALUES: LazyLock<HashMap<String, bool>> = LazyLock::new(|| {
    let mut m = HashMap::new();
    m.insert("attributes".to_string(), true);
    m.insert("partNumber".to_string(), true);
    m.insert("versionId".to_string(), true);
    m.insert("response-cache-control".to_string(), true);
    m.insert("response-content-disposition".to_string(), true);
    m.insert("response-content-encoding".to_string(), true);
    m.insert("response-content-language".to_string(), true);
    m.insert("response-content-type".to_string(), true);
    m.insert("response-expires".to_string(), true);
    m
});
static SUPPORTED_HEADERS: LazyLock<HashMap<String, bool>> = LazyLock::new(|| {
    let mut m = HashMap::new();
    m.insert("content-type".to_string(), true);
    m.insert("cache-control".to_string(), true);
    m.insert("content-encoding".to_string(), true);
    m.insert("content-disposition".to_string(), true);
    m.insert("content-language".to_string(), true);
    m.insert("x-amz-website-redirect-location".to_string(), true);
    m.insert("x-amz-object-lock-mode".to_string(), true);
    m.insert("x-amz-metadata-directive".to_string(), true);
    m.insert("x-amz-object-lock-retain-until-date".to_string(), true);
    m.insert("expires".to_string(), true);
    m.insert("x-amz-replication-status".to_string(), true);
    m
});
const SUPPORTED_HEADER_NAMES: &[&str] = &[
    "content-type",
    "cache-control",
    "content-encoding",
    "content-disposition",
    "content-language",
    "x-amz-website-redirect-location",
    "x-amz-object-lock-mode",
    "x-amz-metadata-directive",
    "x-amz-object-lock-retain-until-date",
    "expires",
    "x-amz-replication-status",
];
const SSE_HEADERS: &[&str] = &[
    AMZ_SERVER_SIDE_ENCRYPTION,
    AMZ_SERVER_SIDE_ENCRYPTION_KMS_ID,
    AMZ_SERVER_SIDE_ENCRYPTION_KMS_CONTEXT,
    AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED,
    AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_ALGORITHM,
    AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY,
    AMZ_SERVER_SIDE_ENCRYPTION_CUSTOMER_KEY_MD5,
];

#[inline]
fn starts_with_ignore_ascii_case(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && s.get(..prefix.len()).is_some_and(|head| head.eq_ignore_ascii_case(prefix))
}

pub fn is_standard_query_value(qs_key: &str) -> bool {
    *SUPPORTED_QUERY_VALUES.get(qs_key).unwrap_or(&false)
}

pub fn is_storageclass_header(header_key: &str) -> bool {
    header_key.eq_ignore_ascii_case(AMZ_STORAGE_CLASS)
        || (!header_key.is_ascii() && header_key.to_lowercase() == AMZ_STORAGE_CLASS)
}

pub fn is_standard_header(header_key: &str) -> bool {
    if header_key.is_ascii() {
        if !header_key.bytes().any(|b| b.is_ascii_uppercase()) {
            return SUPPORTED_HEADERS.contains_key(header_key);
        }
        return SUPPORTED_HEADER_NAMES
            .iter()
            .any(|header| header_key.eq_ignore_ascii_case(header));
    }
    *SUPPORTED_HEADERS.get(&header_key.to_lowercase()).unwrap_or(&false)
}

pub fn is_sse_header(header_key: &str) -> bool {
    let matches = |key: &str| SSE_HEADERS.iter().any(|header| key.eq_ignore_ascii_case(header));
    // Stored metadata retains the historical Unicode case-folding behavior.
    matches(header_key) || (!header_key.is_ascii() && matches(&header_key.to_lowercase()))
}

pub fn is_amz_header(header_key: &str) -> bool {
    if header_key.is_ascii() {
        return starts_with_ignore_ascii_case(header_key, "x-amz-meta-")
            || starts_with_ignore_ascii_case(header_key, "x-amz-grant-")
            || header_key.eq_ignore_ascii_case("x-amz-acl")
            || is_sse_header(header_key)
            || starts_with_ignore_ascii_case(header_key, "x-amz-checksum-");
    }
    let key = header_key.to_lowercase();
    key.starts_with("x-amz-meta-")
        || key.starts_with("x-amz-grant-")
        || key == "x-amz-acl"
        || is_sse_header(header_key)
        || key.starts_with("x-amz-checksum-")
}

pub fn is_rustfs_header(header_key: &str) -> bool {
    starts_with_ignore_ascii_case(header_key, "x-rustfs-")
        || (!header_key.is_ascii() && header_key.to_lowercase().starts_with("x-rustfs-"))
}

pub fn is_minio_header(header_key: &str) -> bool {
    starts_with_ignore_ascii_case(header_key, "x-minio-")
        || (!header_key.is_ascii() && header_key.to_lowercase().starts_with("x-minio-"))
}

#[cfg(test)]
mod tests {
    use super::{is_snowball_transport_key, is_sse_header};
    use proptest::prelude::*;

    #[test]
    fn snowball_transport_keys_cover_header_and_stored_aliases() {
        for key in [
            "snowball-auto-extract",
            "X-Amz-Meta-Snowball-Auto-Extract",
            "X-Amz-Snowball-Auto-Extract",
            "snowball-prefix",
            "minio-snowball-ignore-dirs",
            "rustfs-snowball-ignore-errors",
            "x-amz-meta-other-vendor-snowball-prefix",
            "other-vendor-snowball-ignore-errors",
        ] {
            assert!(is_snowball_transport_key(key), "{key}");
        }
        for key in [
            "owner",
            "snowball-auto-extract-extra",
            "snowball-prefix-extra",
            "content-type",
        ] {
            assert!(!is_snowball_transport_key(key), "{key}");
        }
    }

    const STORED_SSE_HEADERS: &[&str] = &[
        "x-amz-server-side-encryption",
        "x-amz-server-side-encryption-aws-kms-key-id",
        "x-amz-server-side-encryption-context",
        "x-amz-server-side-encryption-bucket-key-enabled",
        "x-amz-server-side-encryption-customer-algorithm",
        "x-amz-server-side-encryption-customer-key",
        "x-amz-server-side-encryption-customer-key-md5",
    ];

    #[test]
    fn sse_header_matching_preserves_stored_names_and_unicode_case_folding() {
        for header in STORED_SSE_HEADERS {
            assert!(is_sse_header(header), "stored SSE header: {header}");
            assert!(is_sse_header(&header.to_uppercase()), "uppercase SSE header: {header}");
            assert!(!is_sse_header(&format!("{header}-extra")), "unrecognized suffix: {header}");
        }
        assert!(is_sse_header("X-Amz-Server-Side-Encryption-Customer-Key"));
        assert!(is_sse_header("X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id"));
        for header in [
            "",
            "content-type",
            "x-amz-server-side-encryption-customer-original-size",
            "x-amz-copy-source-server-side-encryption-customer-key",
            "x-amz-server-side-encryptİon",
        ] {
            assert!(!is_sse_header(header), "non-SSE header: {header}");
        }
    }

    proptest! {
        #[test]
        fn sse_header_matching_agrees_with_unicode_lowercase_lookup(header in ".*") {
            let normalized = header.to_lowercase();
            prop_assert_eq!(is_sse_header(&header), STORED_SSE_HEADERS.contains(&normalized.as_str()));
        }
    }
}
