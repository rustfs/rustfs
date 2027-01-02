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

//! HTTP header compatibility: read both x-rustfs-* and x-minio-* headers for MinIO
//! interoperability. Write both when sending replication requests.
//!
//! Use suffix-based API: `get_header(headers, SUFFIX_FORCE_DELETE)` queries both
//! x-rustfs-force-delete and x-minio-force-delete.
//!
//! This module is the canonical owner of these interop values. One deliberate
//! copy exists: `crates/replication/src/http.rs` re-declares the subset it
//! needs because the wire-contract crate must stay free of internal
//! dependencies (arch guard in `scripts/check_architecture_migration_rules.sh`
//! bans replication -> rustfs-utils). When changing a value here, check the
//! pinned copy there; its tests pin the shared wire values byte-for-byte.

use http::{HeaderMap, HeaderValue};
use std::borrow::Cow;

const RUSTFS_PREFIX: &str = "x-rustfs-";
const MINIO_PREFIX: &str = "x-minio-";
pub const MINIO_ENCRYPTION_PREFIX: &str = "x-minio-encryption-";
pub const RUSTFS_ENCRYPTION_PREFIX: &str = "x-rustfs-encryption-";
const MINIO_INTERNAL_ENCRYPTION_PREFIX: &str = "x-minio-internal-server-side-encryption-";
const MINIO_INTERNAL_ENCRYPTED_MULTIPART: &str = "x-minio-internal-encrypted-multipart";
const RUSTFS_ENCRYPTION_ORIGINAL_SIZE: &str = super::object_encryption_keys::INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER;
const MINIO_ENCRYPTION_ORIGINAL_SIZE: &str = "x-minio-encryption-original-size";
const SSEC_ORIGINAL_SIZE: &str = super::object_encryption_keys::SSEC_ORIGINAL_SIZE_HEADER;

// Suffix constants (part after x-rustfs- or x-minio-). Use with get_header/insert_header.
pub const SUFFIX_FORCE_DELETE: &str = "force-delete";
pub const SUFFIX_INCLUDE_DELETED: &str = "include-deleted";
pub const SUFFIX_REPLICATION_RESET_STATUS: &str = "replication-reset-status";
pub const SUFFIX_REPLICATION_ACTUAL_OBJECT_SIZE: &str = "replication-actual-object-size";
/// SSE-C ciphertext passthrough of an object the source stored compressed:
/// the stored compression scheme travels under this name so the replica
/// decompresses after decrypting (backlog#2363).
pub const SUFFIX_REPLICATION_COMPRESSION: &str = "replication-compression";
/// Plaintext size of a compressed passthrough object (backlog#2363).
pub const SUFFIX_REPLICATION_COMPRESSION_ACTUAL_SIZE: &str = "replication-compression-actual-size";
/// Plaintext length of one passthrough multipart part, sent on UploadPart so
/// the replica records the logical part size and checks the 5 MiB minimum
/// against it rather than against the stored bytes (backlog#2363).
pub const SUFFIX_REPLICATION_PART_ACTUAL_SIZE: &str = "replication-part-actual-size";
pub const SUFFIX_SOURCE_VERSION_ID: &str = "source-version-id";
pub const SUFFIX_SOURCE_MTIME: &str = "source-mtime";
pub const SUFFIX_SOURCE_ETAG: &str = "source-etag";
pub const SUFFIX_SOURCE_DELETEMARKER: &str = "source-deletemarker";
pub const SUFFIX_SOURCE_PROXY_REQUEST: &str = "source-proxy-request";
pub const SUFFIX_SOURCE_REPLICATION_REQUEST: &str = "source-replication-request";
pub const SUFFIX_SOURCE_REPLICATION_CHECK: &str = "source-replication-check";
// LWW timestamps for replicated tag/retention/legal-hold modifications. MinIO
// declares these with mixed case (internal/http/headers.go:
// X-Minio-Source-Replication-Tagging-Timestamp / -Retention-Timestamp /
// -LegalHold-Timestamp); HTTP header names compare case-insensitively, so the
// lowercase suffix forms interoperate. Values are RFC3339 on the wire.
pub const SUFFIX_SOURCE_REPLICATION_TAGGING_TIMESTAMP: &str = "source-replication-tagging-timestamp";
pub const SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP: &str = "source-replication-retention-timestamp";
pub const SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP: &str = "source-replication-legalhold-timestamp";
pub const SUFFIX_REPLICATION_SSEC_CRC: &str = "replication-ssec-crc";

/// Returns true if the key is object-encryption metadata understood by RustFS or MinIO.
/// Case-insensitive for metadata filtering.
pub fn is_encryption_metadata_key(key: &str) -> bool {
    if key.is_ascii() {
        return super::starts_with_ignore_ascii_case(key, RUSTFS_ENCRYPTION_PREFIX)
            || super::starts_with_ignore_ascii_case(key, MINIO_ENCRYPTION_PREFIX)
            || super::starts_with_ignore_ascii_case(key, MINIO_INTERNAL_ENCRYPTION_PREFIX)
            || key.eq_ignore_ascii_case(MINIO_INTERNAL_ENCRYPTED_MULTIPART);
    }

    let lower = key.to_lowercase();
    lower.starts_with(RUSTFS_ENCRYPTION_PREFIX)
        || lower.starts_with(MINIO_ENCRYPTION_PREFIX)
        || lower.starts_with(MINIO_INTERNAL_ENCRYPTION_PREFIX)
        || lower == MINIO_INTERNAL_ENCRYPTED_MULTIPART
}

/// Returns true when a metadata key proves that object data is encrypted.
///
/// Original-size metadata alone is not proof: older plaintext objects can
/// retain that compatibility field after metadata migration.
pub fn is_object_encryption_marker(key: &str) -> bool {
    (is_encryption_metadata_key(key)
        && !key.eq_ignore_ascii_case(RUSTFS_ENCRYPTION_ORIGINAL_SIZE)
        && !key.eq_ignore_ascii_case(MINIO_ENCRYPTION_ORIGINAL_SIZE))
        || super::is_sse_header(key)
}

/// Reads the logical object size recorded by encryption metadata.
pub fn get_object_encryption_original_size(metadata: &std::collections::HashMap<String, String>) -> std::io::Result<Option<i64>> {
    let size = get_case_insensitive(metadata, RUSTFS_ENCRYPTION_ORIGINAL_SIZE)
        .or_else(|| get_case_insensitive(metadata, SSEC_ORIGINAL_SIZE))
        .or_else(|| super::get_str_ref(metadata, super::SUFFIX_ACTUAL_SIZE));

    let Some(size) = size.filter(|size| !size.is_empty()) else {
        return Ok(None);
    };
    size.parse::<i64>()
        .map(Some)
        .map_err(|error| std::io::Error::other(format!("Failed to parse encryption original size: {error}")))
}

fn get_case_insensitive<'a>(metadata: &'a std::collections::HashMap<String, String>, key: &str) -> Option<&'a str> {
    metadata.get(key).map(String::as_str).or_else(|| {
        metadata
            .iter()
            .find(|(candidate, _)| candidate.eq_ignore_ascii_case(key))
            .map(|(_, value)| value.as_str())
    })
}

fn rustfs_key(suffix: &str) -> String {
    format!("{RUSTFS_PREFIX}{suffix}")
}

fn minio_key(suffix: &str) -> String {
    format!("{MINIO_PREFIX}{suffix}")
}

/// Whether the request carries `suffix` under the prefix of this product.
pub fn has_rustfs_header(headers: &HeaderMap, suffix: &str) -> bool {
    headers.contains_key(rustfs_key(suffix))
}

/// Reads `x-rustfs-force-delete` / `x-minio-force-delete`.
///
/// `Ok(None)` means the header is absent. `Ok(Some(_))` is a boolean accepted
/// by [`crate::string::parse_bool`]. `Err` means the header is present but not
/// a boolean; callers must reject that request instead of treating the flag as
/// absent, which would turn a malformed force-delete into a normal delete.
pub fn force_delete_header(headers: &HeaderMap) -> std::io::Result<Option<bool>> {
    match get_header(headers, SUFFIX_FORCE_DELETE) {
        None => Ok(None),
        Some(value) => crate::string::parse_bool(value.as_ref()).map(Some),
    }
}

/// Look up `prefix + suffix` on a stack buffer when it fits (avoiding heap allocation on hot paths).
#[inline]
fn with_prefixed_key<R>(prefix: &str, suffix: &str, f: impl FnOnce(&str) -> R) -> R {
    let total = prefix.len() + suffix.len();
    if total <= 128 {
        let mut buf = [0u8; 128];
        buf[..prefix.len()].copy_from_slice(prefix.as_bytes());
        buf[prefix.len()..total].copy_from_slice(suffix.as_bytes());
        // Both `prefix` and `suffix` are valid UTF-8, so their concatenation is valid UTF-8.
        let key = std::str::from_utf8(&buf[..total]).unwrap_or("");
        f(key)
    } else {
        let mut s = String::with_capacity(total);
        s.push_str(prefix);
        s.push_str(suffix);
        f(&s)
    }
}

/// Get header value: tries x-rustfs-{suffix} first, then x-minio-{suffix}. Case-insensitive.
pub fn get_header<'a>(headers: &'a HeaderMap, suffix: &str) -> Option<Cow<'a, str>> {
    if headers.is_empty() {
        return None;
    }
    let val = if headers.len() <= 16 && suffix.is_ascii() {
        let rustfs_len = RUSTFS_PREFIX.len() + suffix.len();
        let minio_len = MINIO_PREFIX.len() + suffix.len();
        let suffix_bytes = suffix.as_bytes();
        let mut rustfs_val = None;
        let mut minio_val = None;
        for (name, value) in headers {
            let name_bytes = name.as_str().as_bytes();
            if name_bytes.len() == rustfs_len
                && name_bytes.starts_with(RUSTFS_PREFIX.as_bytes())
                && super::metadata_compat::eq_slice_ignore_ascii_case(&name_bytes[RUSTFS_PREFIX.len()..], suffix_bytes)
            {
                rustfs_val = Some(value);
                break;
            }
            if minio_val.is_none()
                && name_bytes.len() == minio_len
                && name_bytes.starts_with(MINIO_PREFIX.as_bytes())
                && super::metadata_compat::eq_slice_ignore_ascii_case(&name_bytes[MINIO_PREFIX.len()..], suffix_bytes)
            {
                minio_val = Some(value);
            }
        }
        rustfs_val.or(minio_val)
    } else {
        with_prefixed_key(RUSTFS_PREFIX, suffix, |k| headers.get(k))
            .or_else(|| with_prefixed_key(MINIO_PREFIX, suffix, |k| headers.get(k)))
    };
    val.and_then(|v| v.to_str().ok().map(Cow::Borrowed))
}

/// Insert header with both x-rustfs-{suffix} and x-minio-{suffix}.
pub fn insert_header(headers: &mut HeaderMap, suffix: &str, value: impl AsRef<[u8]>) {
    if let Ok(v) = HeaderValue::from_bytes(value.as_ref()) {
        if let Ok(k1) = rustfs_key(suffix).parse::<http::HeaderName>() {
            headers.insert(k1, v.clone());
        }
        if let Ok(k2) = minio_key(suffix).parse::<http::HeaderName>() {
            headers.insert(k2, v);
        }
    }
}

/// Get from HashMap: tries x-rustfs-{suffix} first, then x-minio-{suffix}.
pub fn get_header_map(map: &std::collections::HashMap<String, String>, suffix: &str) -> Option<String> {
    get_header_map_ref(map, suffix).map(str::to_owned)
}

/// Borrow the compatibility value, preferring the RustFS spelling.
pub fn get_header_map_ref<'a>(map: &'a std::collections::HashMap<String, String>, suffix: &str) -> Option<&'a str> {
    with_prefixed_key(RUSTFS_PREFIX, suffix, |k| map.get(k).map(String::as_str))
        .or_else(|| with_prefixed_key(MINIO_PREFIX, suffix, |k| map.get(k).map(String::as_str)))
}

/// Insert into HashMap with both x-rustfs-{suffix} and x-minio-{suffix}.
pub fn insert_header_map(map: &mut std::collections::HashMap<String, String>, suffix: &str, value: impl Into<String>) {
    let v = value.into();
    map.insert(rustfs_key(suffix), v.clone());
    map.insert(minio_key(suffix), v);
}

/// Remove from HashMap both x-rustfs-{suffix} and x-minio-{suffix}.
pub fn remove_header_map(map: &mut std::collections::HashMap<String, String>, suffix: &str) {
    map.remove(&rustfs_key(suffix));
    map.remove(&minio_key(suffix));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn header_map_ref_preserves_rustfs_precedence_and_minio_fallback() {
        let suffix = SUFFIX_REPLICATION_SSEC_CRC;
        let mut headers = std::collections::HashMap::from([(minio_key(suffix), "minio".to_owned())]);
        assert_eq!(get_header_map_ref(&headers, suffix), Some("minio"));
        headers.insert(rustfs_key(suffix), "rustfs".to_owned());
        let borrowed = get_header_map_ref(&headers, suffix).expect("find RustFS header");
        assert_eq!(borrowed, "rustfs");
        assert_eq!(borrowed.as_ptr(), headers[&rustfs_key(suffix)].as_ptr());
    }

    #[test]
    fn get_header_small_and_large_maps_preserve_precedence_and_non_utf8_semantics() {
        for pad_count in [0usize, 5, 20] {
            let mut headers = HeaderMap::new();
            for idx in 0..pad_count {
                let name: http::HeaderName = format!("x-pad-{idx}").parse().expect("header name");
                headers.insert(name, HeaderValue::from_static("pad"));
            }
            assert_eq!(get_header(&headers, "source-proxy-request"), None);

            headers.append("x-minio-source-proxy-request", HeaderValue::from_static("minio-first"));
            headers.append("x-minio-source-proxy-request", HeaderValue::from_static("minio-second"));
            assert_eq!(
                get_header(&headers, "source-proxy-request").as_deref(),
                Some("minio-first"),
                "pad={pad_count}"
            );
            assert_eq!(
                get_header(&headers, "Source-Proxy-Request").as_deref(),
                Some("minio-first"),
                "mixed-case suffix must match: pad={pad_count}"
            );

            // Adding RustFS header after MinIO still wins and selects the first RustFS value.
            headers.append("x-rustfs-source-proxy-request", HeaderValue::from_static("rustfs-first"));
            headers.append("x-rustfs-source-proxy-request", HeaderValue::from_static("rustfs-second"));
            assert_eq!(
                get_header(&headers, "source-proxy-request").as_deref(),
                Some("rustfs-first"),
                "pad={pad_count}"
            );

            // Non-UTF-8 RustFS value must return None rather than falling back to MinIO.
            headers.insert(
                "x-rustfs-source-proxy-request",
                HeaderValue::from_bytes(&[0xff]).expect("opaque header value"),
            );
            assert_eq!(
                get_header(&headers, "source-proxy-request"),
                None,
                "non-UTF8 RustFS header must not fall through to MinIO: pad={pad_count}"
            );
        }
    }

    #[test]
    fn test_is_encryption_metadata_key() {
        assert!(is_encryption_metadata_key("x-rustfs-encryption-iv"));
        assert!(is_encryption_metadata_key("X-Rustfs-Encryption-Key"));
        assert!(is_encryption_metadata_key("x-minio-encryption-iv"));
        assert!(is_encryption_metadata_key("X-Minio-Internal-Server-Side-Encryption-Sealed-Key"));
        assert!(is_encryption_metadata_key("X-Minio-Internal-Encrypted-Multipart"));
        assert!(is_encryption_metadata_key("X-RUSTFS-ENCRYPTION-\u{212A}EY"));
        assert!(!is_encryption_metadata_key("x-amz-meta-custom"));
        assert!(!is_encryption_metadata_key("x-minio-internal-encrypted-multipart-extra"));
        assert!(!is_encryption_metadata_key("x-rustfs-internal-healing"));
    }

    #[test]
    fn object_encryption_marker_excludes_size_only_metadata() {
        assert!(!is_object_encryption_marker(RUSTFS_ENCRYPTION_ORIGINAL_SIZE));
        assert!(is_object_encryption_marker("X-Minio-Internal-Server-Side-Encryption-Sealed-Key"));
        assert!(is_object_encryption_marker("x-amz-server-side-encryption"));
    }

    #[test]
    fn object_encryption_original_size_is_case_insensitive() {
        let metadata = std::collections::HashMap::from([(
            "X-Amz-Server-Side-Encryption-Customer-Original-Size".to_string(),
            "42".to_string(),
        )]);
        assert_eq!(get_object_encryption_original_size(&metadata).expect("valid size"), Some(42));
    }

    #[test]
    fn object_encryption_original_size_prefers_rustfs_metadata() {
        let metadata = std::collections::HashMap::from([
            (SSEC_ORIGINAL_SIZE.to_string(), "21".to_string()),
            (RUSTFS_ENCRYPTION_ORIGINAL_SIZE.to_string(), "42".to_string()),
        ]);
        assert_eq!(get_object_encryption_original_size(&metadata).expect("valid size"), Some(42));
    }

    #[test]
    fn object_encryption_original_size_uses_the_actual_size_alias_as_a_fallback() {
        let mut metadata = std::collections::HashMap::from([("X-Minio-Internal-Actual-Size".to_owned(), "42".to_owned())]);
        assert_eq!(get_object_encryption_original_size(&metadata).expect("valid alias"), Some(42));
        metadata.insert(RUSTFS_ENCRYPTION_ORIGINAL_SIZE.to_owned(), String::new());
        assert_eq!(get_object_encryption_original_size(&metadata).expect("empty primary"), None);
    }

    #[test]
    fn replication_timestamp_headers_match_minio_wire_names() {
        let mut headers = HeaderMap::new();
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_TAGGING_TIMESTAMP, "2026-01-02T03:04:05Z");
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_RETENTION_TIMESTAMP, "2026-01-02T03:04:06Z");
        insert_header(&mut headers, SUFFIX_SOURCE_REPLICATION_LEGALHOLD_TIMESTAMP, "2026-01-02T03:04:07Z");

        // The exact names MinIO's object-api-options.go reads (its Get()
        // canonicalizes case, so a case-insensitive match is wire-equivalent).
        for name in [
            "X-Minio-Source-Replication-Tagging-Timestamp",
            "X-Minio-Source-Replication-Retention-Timestamp",
            "X-Minio-Source-Replication-LegalHold-Timestamp",
            "x-rustfs-source-replication-tagging-timestamp",
            "x-rustfs-source-replication-retention-timestamp",
            "x-rustfs-source-replication-legalhold-timestamp",
        ] {
            assert!(headers.contains_key(name), "replication timestamp header {name} must be written");
        }
    }

    #[test]
    fn test_get_header() {
        let mut headers = HeaderMap::new();
        headers.insert("x-minio-force-delete", HeaderValue::from_static("true"));
        assert_eq!(get_header(&headers, SUFFIX_FORCE_DELETE).as_deref(), Some("true"));

        let mut headers2 = HeaderMap::new();
        headers2.insert("X-Rustfs-Force-Delete", HeaderValue::from_static("true"));
        assert_eq!(get_header(&headers2, SUFFIX_FORCE_DELETE).as_deref(), Some("true"));
    }

    #[test]
    fn force_delete_header_accepts_minio_bools_and_rejects_garbage() {
        let mut headers = HeaderMap::new();
        assert_eq!(force_delete_header(&headers).expect("absent header"), None);

        headers.insert("x-minio-force-delete", HeaderValue::from_static("TRUE"));
        assert_eq!(force_delete_header(&headers).expect("minio true"), Some(true));

        headers.insert("x-rustfs-force-delete", HeaderValue::from_static("false"));
        assert_eq!(force_delete_header(&headers).expect("rustfs header wins"), Some(false));

        headers.clear();
        headers.insert("x-rustfs-force-delete", HeaderValue::from_static("maybe"));
        assert!(force_delete_header(&headers).is_err());
    }
}
