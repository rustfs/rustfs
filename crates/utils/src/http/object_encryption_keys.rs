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

//! Canonical metadata keys persisted for encrypted objects and the replication
//! transport mapping that carries SSE-C material between sites.
//!
//! The stored-key constants are the single source of truth shared by the SSE
//! writer (`rustfs::storage::sse`), the replication boundary (`rustfs_ecstore`),
//! and log redaction (`rustfs_filemeta`). Keys listed in
//! [`SSEC_REPLICATION_TRANSPORT_HEADERS`] are renamed onto the wire for SSE-C
//! ciphertext passthrough; every other encryption key must be stripped from
//! outbound replication metadata via [`is_replication_stripped_encryption_key`].

// The lowercase stored forms, matching exactly what encryption_material_to_metadata
// persists. The read-path SSE-C check is case-sensitive, so restoring under any
// other casing would classify the replica as managed-SSE and reject SSE-C GETs.
use super::headers::{AMZ_ENCRYPTION_KMS, SSEC_ALGORITHM_HEADER, SSEC_KEY_HEADER, SSEC_KEY_MD5_HEADER};
use std::borrow::Cow;
use std::collections::HashMap;

pub const INTERNAL_ENCRYPTION_KEY_ID_HEADER: &str = "x-rustfs-encryption-key-id";
pub const INTERNAL_ENCRYPTION_KEY_HEADER: &str = "x-rustfs-encryption-key";
pub const INTERNAL_ENCRYPTION_IV_HEADER: &str = "x-rustfs-encryption-iv";
/// Carries the AEAD algorithm the object was sealed with.
///
/// The S3 `x-amz-server-side-encryption` header records the *SSE mode*
/// (`AES256` / `aws:kms`), not the cipher, so it cannot round-trip
/// `ChaCha20Poly1305`. Without this header a ChaCha-sealed object comes back
/// from the projection claiming `aws:kms` and is then opened with the wrong
/// cipher.
pub const INTERNAL_ENCRYPTION_ALGORITHM_HEADER: &str = "x-rustfs-encryption-algorithm";
pub const INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER: &str = "x-rustfs-encryption-original-size";
pub const INTERNAL_ENCRYPTION_CONTEXT_HEADER: &str = "x-rustfs-encryption-context";
pub const INTERNAL_ENCRYPTION_TAG_HEADER: &str = "x-rustfs-encryption-tag";
pub const SSEC_ORIGINAL_SIZE_HEADER: &str = "x-amz-server-side-encryption-customer-original-size";
pub const MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER: &str = "X-Minio-Internal-Encrypted-Multipart";
pub const MINIO_INTERNAL_ENCRYPTION_IV_HEADER: &str = "X-Minio-Internal-Server-Side-Encryption-Iv";
pub const MINIO_INTERNAL_ENCRYPTION_ALGORITHM_HEADER: &str = "X-Minio-Internal-Server-Side-Encryption-Seal-Algorithm";
/// Value of [`MINIO_INTERNAL_ENCRYPTION_ALGORITHM_HEADER`] on an object stored
/// under MinIO's sealed object key: the payload is a DARE 2.0 stream.
pub const MINIO_INTERNAL_ENCRYPTION_SEAL_ALGORITHM: &str = "DAREv2-HMAC-SHA256";
pub const MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER: &str = "X-Minio-Internal-Server-Side-Encryption-Sealed-Key";
pub const MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER: &str = "X-Minio-Internal-Server-Side-Encryption-S3-Sealed-Key";
pub const MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER: &str = "X-Minio-Internal-Server-Side-Encryption-Kms-Sealed-Key";
pub const MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER: &str = "X-Minio-Internal-Server-Side-Encryption-S3-Kms-Key-Id";
pub const MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER: &str = "X-Minio-Internal-Server-Side-Encryption-S3-Kms-Sealed-Key";
pub const MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER: &str = "X-Minio-Internal-Server-Side-Encryption-Context";

/// Reserved RustFS-branded twin of the MinIO-internal SSE key family.
///
/// The SSE writer persists sealed material under the MinIO-branded names for
/// interoperability. Redaction and replication stripping also cover this twin
/// family, including the encrypted ETag format marker.
pub const RUSTFS_INTERNAL_ENCRYPTION_PREFIX: &str = "x-rustfs-internal-server-side-encryption-";

pub const REPLICATION_SSEC_ALGORITHM_HEADER: &str = "X-Rustfs-Replication-Ssec-Algorithm";
pub const REPLICATION_SSEC_KEY_MD5_HEADER: &str = "X-Rustfs-Replication-Ssec-Key-Md5";
pub const REPLICATION_SSEC_ORIGINAL_SIZE_HEADER: &str = "X-Rustfs-Replication-Ssec-Original-Size";
pub const REPLICATION_ENCRYPTION_IV_HEADER: &str = "X-Rustfs-Replication-Encryption-Iv";
pub const REPLICATION_SSE_IV_HEADER: &str = "X-Rustfs-Replication-Server-Side-Encryption-Iv";
pub const REPLICATION_SSE_SEAL_ALGORITHM_HEADER: &str = "X-Rustfs-Replication-Server-Side-Encryption-Seal-Algorithm";
pub const REPLICATION_SSE_SEALED_KEY_HEADER: &str = "X-Rustfs-Replication-Server-Side-Encryption-Sealed-Key";
pub const REPLICATION_ENCRYPTED_MULTIPART_HEADER: &str = "X-Rustfs-Replication-Encrypted-Multipart";

pub const SUFFIX_OPAQUE_ENCRYPTED_ETAG: &str = "server-side-encryption-opaque-etag";
/// The writer selected SSE-S3's content ETag for this object or multipart session.
pub const SUFFIX_SSE_S3_ETAG: &str = "server-side-encryption-s3-etag";

/// Keyless listings require a writer marker for an opaque ETag or for the SSE-S3 content ETag.
/// Legacy multipart original-size fields alone do not establish encryption.
pub fn etag_can_be_listed(metadata: &HashMap<String, String>) -> bool {
    // A small map costs less to scan directly. Larger maps can skip user fields.
    if metadata.len() < 8 {
        listing_etag_policy::<false>(metadata)
    } else {
        listing_etag_policy::<true>(metadata)
    }
}

#[inline]
fn listing_etag_policy<const SKIP_USER_FIELDS: bool>(metadata: &HashMap<String, String>) -> bool {
    let mut requires_proof = false;
    let mut protected_format_seen = false;
    let mut s3_format_seen = false;
    for (key, value) in metadata {
        // User metadata cannot carry an encryption proof or a scheme marker.
        if SKIP_USER_FIELDS && key.starts_with("x-amz-meta-") {
            continue;
        }
        if super::metadata_compat::matches_either_internal_key_ignore_ascii_case(key, SUFFIX_OPAQUE_ENCRYPTED_ETAG) {
            // Every alias must attest the same protected format, even after a valid one.
            if value != "v1" {
                return false;
            }
            protected_format_seen = true;
        } else if super::metadata_compat::matches_either_internal_key_ignore_ascii_case(key, SUFFIX_SSE_S3_ETAG) {
            if value != "v1" {
                return false;
            }
            s3_format_seen = true;
            requires_proof = true;
        } else if !requires_proof && !protected_format_seen {
            requires_proof = super::is_object_encryption_marker(key)
                || key.eq_ignore_ascii_case(SSEC_ORIGINAL_SIZE_HEADER)
                || super::starts_with_ignore_ascii_case(key, RUSTFS_INTERNAL_ENCRYPTION_PREFIX);
        }
    }
    !requires_proof
        || protected_format_seen
        || (s3_format_seen
            // The reader attributes managed SSE using the canonical key in persisted metadata.
            && metadata
                .get("x-amz-server-side-encryption")
                .is_some_and(|value| value == "AES256")
            && contains_managed_encryption_metadata(metadata)
            && !metadata.keys().filter(|key| !SKIP_USER_FIELDS || !key.starts_with("x-amz-meta-")).any(|key| {
                super::starts_with_ignore_ascii_case(key, "x-amz-server-side-encryption-customer-")
                    || key.eq_ignore_ascii_case(MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER)
                    || key.eq_ignore_ascii_case("x-amz-server-side-encryption-aws-kms-key-id")
            }))
}

/// Stored SSE-C metadata keys and the wire names they replicate under.
///
/// Source keys must match what `encryption_material_to_metadata` persists; the
/// reconciliation test in `rustfs::storage::sse` pins that correspondence.
pub const SSEC_REPLICATION_TRANSPORT_HEADERS: &[(&str, &str)] = &[
    (SSEC_ALGORITHM_HEADER, REPLICATION_SSEC_ALGORITHM_HEADER),
    (SSEC_KEY_MD5_HEADER, REPLICATION_SSEC_KEY_MD5_HEADER),
    (SSEC_ORIGINAL_SIZE_HEADER, REPLICATION_SSEC_ORIGINAL_SIZE_HEADER),
    (INTERNAL_ENCRYPTION_IV_HEADER, REPLICATION_ENCRYPTION_IV_HEADER),
    (MINIO_INTERNAL_ENCRYPTION_IV_HEADER, REPLICATION_SSE_IV_HEADER),
    (MINIO_INTERNAL_ENCRYPTION_ALGORITHM_HEADER, REPLICATION_SSE_SEAL_ALGORITHM_HEADER),
    (MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER, REPLICATION_SSE_SEALED_KEY_HEADER),
    (MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER, REPLICATION_ENCRYPTED_MULTIPART_HEADER),
];

/// Retains only the SSE-C headers consumed by object readers and marks their
/// values sensitive so instrumented storage calls cannot expose key material.
pub fn project_ssec_transport_headers(headers: &http::HeaderMap) -> http::HeaderMap {
    let mut projected = http::HeaderMap::new();
    for name in [SSEC_ALGORITHM_HEADER, SSEC_KEY_HEADER, SSEC_KEY_MD5_HEADER] {
        if let Some(value) = headers.get(name) {
            let mut value = value.clone();
            value.set_sensitive(true);
            projected.insert(name, value);
        }
    }
    projected
}

/// Prefixes of replication SSE transport keys whose values carry encryption
/// material and must never reach logs. Consumed by `rustfs_filemeta` redaction.
pub const REPLICATION_SSE_TRANSPORT_PREFIXES: &[&str] = &[
    "x-rustfs-replication-server-side-encryption-",
    "x-rustfs-replication-encryption-",
    "x-rustfs-replication-ssec-",
];

/// Returns true when the request carries any SSE-C replication transport
/// header — the signal that an authorized replication PUT is a ciphertext
/// passthrough and the receiver must not re-encrypt or compress the body.
pub fn has_ssec_transport_headers(headers: &http::HeaderMap) -> bool {
    headers.keys().any(|name| {
        let name = name.as_str();
        REPLICATION_SSE_TRANSPORT_PREFIXES
            .iter()
            .any(|prefix| super::starts_with_ignore_ascii_case(name, prefix))
            || name.eq_ignore_ascii_case(REPLICATION_ENCRYPTED_MULTIPART_HEADER)
    })
}

/// Restores the stored SSE-C metadata keys from their replication transport
/// names. Returns None when the request carries no transport headers. When the
/// customer algorithm is present, the AES256 SSE marker is re-added so the
/// restored metadata matches the shape `encryption_material_to_metadata`
/// persists (SSE-C Direct writes both IV twins; each travels under its own
/// transport name, so the 1:1 reverse mapping restores the dual-key pair).
pub fn ssec_transport_to_stored_metadata(headers: &http::HeaderMap) -> Option<std::collections::HashMap<String, String>> {
    let mut restored = std::collections::HashMap::new();
    for (stored, transport) in SSEC_REPLICATION_TRANSPORT_HEADERS {
        if let Some(value) = headers.get(*transport).and_then(|value| value.to_str().ok()) {
            restored.insert((*stored).to_string(), value.to_string());
        }
    }
    if restored.is_empty() {
        return None;
    }
    if restored.contains_key(SSEC_ALGORITHM_HEADER) {
        restored.insert("x-amz-server-side-encryption".to_string(), "AES256".to_string());
    }
    Some(restored)
}

/// Maps a stored SSE-C metadata key to its replication transport name.
pub fn ssec_replication_transport_header(stored_key: &str) -> Option<&'static str> {
    SSEC_REPLICATION_TRANSPORT_HEADERS
        .iter()
        .find(|(stored, _)| stored.eq_ignore_ascii_case(stored_key))
        .map(|(_, transport)| *transport)
}

/// Returns true for metadata keys that must never leave the source site as
/// plain replication metadata: encryption envelopes, SSE intent headers
/// (including the Bucket Key marker), SSE-C material, and the internal
/// Bucket Key inheritance marker. SSE-C passthrough re-adds its keys through
/// the transport mapping instead.
pub fn is_replication_stripped_encryption_key(key: &str) -> bool {
    // The x-rustfs-internal- SSE prefix is a reserved name family with no
    // writer today (see RUSTFS_INTERNAL_ENCRYPTION_PREFIX); cover it here so
    // this predicate is safe to use standalone, without an is_internal_key
    // backstop. The same applies to the internal Bucket Key inheritance marker.
    super::is_encryption_metadata_key(key)
        || super::is_sse_header(key)
        || key.eq_ignore_ascii_case(SSEC_ORIGINAL_SIZE_HEADER)
        || super::metadata_compat::has_internal_suffix(key, super::metadata_compat::SUFFIX_BUCKET_KEY_INHERITED)
        || super::starts_with_ignore_ascii_case(key, RUSTFS_INTERNAL_ENCRYPTION_PREFIX)
}

// ============================================================================
// Managed-SSE attribution (shared classifier)
// ============================================================================
//
// Single source of truth for classifying stored managed-SSE (SSE-S3 / SSE-KMS)
// object metadata. These live here — rather than in the `rustfs` binary
// crate's SSE module — so lower-layer consumers such as the scanner can
// attribute encrypted objects without growing a second copy of the
// normalization/classification logic (backlog#1643 PR-B0). The binary crate
// re-exports them from `rustfs::storage::sse`, and a source-scan test there
// pins that no second definition reappears.
//
// Every metadata lookup below is a case-SENSITIVE exact match on the stored
// `HashMap<String, String>` keys, mirroring the SSE read path. Do not
// "harmonize" these with the lowercase-normalizing helpers in
// `header_compat.rs`: the lowercase `x-amz-*` stored forms and the TitleCase
// MinIO-internal names are load-bearing exactly as written.

/// Type of encryption used
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SSEType {
    /// SSE-S3 (AES256)
    SseS3,
    /// SSE-KMS (aws:kms)
    SseKms,
    /// SSE-C (customer-provided key)
    SseC,
}

impl SSEType {
    /// Stable scheme name for audit consumers.
    pub fn audit_label(self) -> &'static str {
        match self {
            SSEType::SseS3 => "SSE-S3",
            SSEType::SseKms => "SSE-KMS",
            SSEType::SseC => "SSE-C",
        }
    }
}

/// Recodes a stored MinIO KMS context value — base64-wrapped JSON under
/// [`MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER`] — into the plain-JSON form
/// RustFS stores under [`INTERNAL_ENCRYPTION_CONTEXT_HEADER`].
///
/// Injected by callers because this crate deliberately carries no JSON codec.
/// Returning `None` skips the context mapping, matching the historical
/// silent-skip on a value that fails to decode.
pub type KmsContextRecoder = fn(&str) -> Option<String>;

/// True when the stored metadata carries a managed-SSE (SSE-S3 / SSE-KMS)
/// encryption envelope, under either the RustFS-branded or the MinIO-branded
/// internal keys.
pub fn contains_managed_encryption_metadata(metadata: &HashMap<String, String>) -> bool {
    if metadata.is_empty() {
        return false;
    }
    if metadata.len() <= 8 {
        return metadata.keys().any(|key| {
            matches!(
                key.as_str(),
                INTERNAL_ENCRYPTION_KEY_HEADER
                    | MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER
                    | MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER
                    | MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER
                    | MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER
            )
        });
    }
    metadata.contains_key(INTERNAL_ENCRYPTION_KEY_HEADER)
        || metadata.contains_key(MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER)
        || metadata.contains_key(MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER)
        || metadata.contains_key(MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER)
        || metadata.contains_key(MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER)
}

/// Borrow a stored managed-SSE field using the canonical RustFS header and its
/// exact-case MinIO aliases. Context values requiring a recoder are resolved by
/// the metadata normalizer.
pub fn managed_encryption_metadata_value<'a>(metadata: &'a HashMap<String, String>, header: &str) -> Option<&'a str> {
    metadata
        .get(header)
        .map(String::as_str)
        .or_else(|| minio_managed_encryption_metadata_value(metadata, header))
}

fn minio_managed_encryption_metadata_value<'a>(metadata: &'a HashMap<String, String>, header: &str) -> Option<&'a str> {
    match header {
        INTERNAL_ENCRYPTION_KEY_HEADER => metadata
            .get(MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER)
            .or_else(|| metadata.get(MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER))
            .or_else(|| metadata.get(MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER))
            .or_else(|| metadata.get(MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER)),
        INTERNAL_ENCRYPTION_IV_HEADER => metadata.get(MINIO_INTERNAL_ENCRYPTION_IV_HEADER),
        INTERNAL_ENCRYPTION_ALGORITHM_HEADER => metadata.get(MINIO_INTERNAL_ENCRYPTION_ALGORITHM_HEADER),
        INTERNAL_ENCRYPTION_KEY_ID_HEADER => metadata.get(MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER),
        _ => None,
    }
    .map(String::as_str)
}

/// Borrow the object's recorded KMS key ID, preferring the internal headers
/// over the public S3 header.
pub fn recorded_managed_kms_key_id(metadata: &HashMap<String, String>) -> Option<&str> {
    managed_encryption_metadata_value(metadata, INTERNAL_ENCRYPTION_KEY_ID_HEADER).or_else(|| {
        metadata
            .get("x-amz-server-side-encryption-aws-kms-key-id")
            .map(String::as_str)
    })
}

/// Resolve the canonical stored JSON context or recode its exact-case MinIO alias.
pub fn managed_encryption_context<'a>(metadata: &'a HashMap<String, String>, recode: KmsContextRecoder) -> Option<Cow<'a, str>> {
    metadata
        .get(INTERNAL_ENCRYPTION_CONTEXT_HEADER)
        .map(|value| Cow::Borrowed(value.as_str()))
        .or_else(|| recode(metadata.get(MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER)?).map(Cow::Owned))
}

/// Maps the MinIO-branded internal SSE keys onto the RustFS-branded stored
/// keys (the dual internal metadata keys invariant). RustFS-branded keys
/// already present always win; every source lookup is a case-sensitive exact
/// match on the specific TitleCase MinIO names.
pub fn normalize_managed_metadata(
    metadata: &HashMap<String, String>,
    recode_kms_context: Option<KmsContextRecoder>,
) -> HashMap<String, String> {
    let mut normalized = metadata.clone();

    for header in [
        INTERNAL_ENCRYPTION_KEY_HEADER,
        INTERNAL_ENCRYPTION_IV_HEADER,
        INTERNAL_ENCRYPTION_ALGORITHM_HEADER,
        INTERNAL_ENCRYPTION_KEY_ID_HEADER,
    ] {
        if !metadata.contains_key(header)
            && let Some(value) = minio_managed_encryption_metadata_value(metadata, header)
        {
            normalized.insert(header.to_owned(), value.to_owned());
        }
    }

    if let Some(recode) = recode_kms_context
        && let Some(Cow::Owned(context)) = managed_encryption_context(metadata, recode)
    {
        normalized.insert(INTERNAL_ENCRYPTION_CONTEXT_HEADER.to_owned(), context);
    }

    normalized
}

/// Resolve the scheme and KMS key a stored managed-SSE object was wrapped with.
///
/// Mirrors the lookup `apply_managed_decryption_material` performs, so both agree on
/// which key a read is authorized against.
///
/// No [`KmsContextRecoder`] is taken: the context mapping only ever inserts
/// [`INTERNAL_ENCRYPTION_CONTEXT_HEADER`], which this lookup never reads, so
/// the result is identical with or without it.
pub fn stored_managed_encryption_key(metadata: &HashMap<String, String>) -> Option<(SSEType, String)> {
    if !contains_managed_encryption_metadata(metadata) {
        return None;
    }

    // Case-sensitive: the SSE writer stores the scheme under the lowercase
    // `x-amz-server-side-encryption` key; other casings are not stored forms.
    let sse_type = match metadata.get("x-amz-server-side-encryption")?.as_str() {
        AMZ_ENCRYPTION_KMS => SSEType::SseKms,
        _ => SSEType::SseS3,
    };
    let key_id = recorded_managed_kms_key_id(metadata).unwrap_or("default").to_owned();

    Some((sse_type, key_id))
}

#[cfg(test)]
mod tests {
    use super::super::headers::AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED;
    use super::*;

    #[test]
    fn keyless_listings_preserve_legacy_plaintext_multipart_etags() {
        // beta.1 CompleteMultipartUpload persisted this size field even without SSE.
        for key in [
            INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER,
            "X-Rustfs-Encryption-Original-Size",
            "x-minio-encryption-original-size",
            "X-MINIO-ENCRYPTION-ORIGINAL-SIZE",
        ] {
            for value in ["10485760", "", "invalid"] {
                let metadata = HashMap::from([
                    (key.to_owned(), value.to_owned()),
                    ("etag".to_owned(), "1b8a77dff5845270a8d81d86a28f38ea-2".to_owned()),
                    ("x-rustfs-internal-actual-size".to_owned(), "10485760".to_owned()),
                    ("x-minio-internal-actual-size".to_owned(), "10485760".to_owned()),
                ]);
                assert!(etag_can_be_listed(&metadata), "plaintext size field: {key}={value}");
                assert!(is_replication_stripped_encryption_key(key), "replication must still strip {key}");
            }
        }
        let both_sizes = HashMap::from([
            (INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER.to_owned(), "10485760".to_owned()),
            ("x-minio-encryption-original-size".to_owned(), "10485760".to_owned()),
        ]);
        assert!(etag_can_be_listed(&both_sizes));
    }

    #[test]
    fn keyless_listings_require_the_sse_s3_writer_marker_and_scheme() {
        let mut metadata = HashMap::from([
            ("x-amz-server-side-encryption".to_owned(), "AES256".to_owned()),
            (INTERNAL_ENCRYPTION_KEY_HEADER.to_owned(), "wrapped".to_owned()),
        ]);
        assert!(!etag_can_be_listed(&metadata));
        super::super::metadata_compat::insert_str(&mut metadata, SUFFIX_SSE_S3_ETAG, "v1".to_owned());
        assert!(etag_can_be_listed(&metadata));
        metadata.insert(SSEC_ALGORITHM_HEADER.to_owned(), "AES256".to_owned());
        assert!(!etag_can_be_listed(&metadata));
        metadata.remove(SSEC_ALGORITHM_HEADER);
        metadata.insert("x-amz-server-side-encryption".to_owned(), "aws:kms".to_owned());
        assert!(!etag_can_be_listed(&metadata));
        metadata.remove("x-amz-server-side-encryption");
        metadata.insert("X-Amz-Server-Side-Encryption".to_owned(), "AES256".to_owned());
        assert!(stored_managed_encryption_key(&metadata).is_none());
        assert!(!etag_can_be_listed(&metadata));
    }

    #[test]
    fn keyless_listings_hide_unproven_encrypted_etags() {
        assert!(etag_can_be_listed(&HashMap::from([("content-type".to_owned(), "text/plain".to_owned())])));
        for key in [
            SSEC_ALGORITHM_HEADER,
            SSEC_ORIGINAL_SIZE_HEADER,
            "X-Amz-Server-Side-Encryption-Customer-Original-Size",
            INTERNAL_ENCRYPTION_KEY_HEADER,
            INTERNAL_ENCRYPTION_IV_HEADER,
            "x-minio-encryption-iv",
            "x-rustfs-encryption-unknown",
            MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER,
            "X-AMZ-SERVER-SIDE-ENCRYPTION",
            "x-amz-server-side-encryption-aws-kms-key-id",
            "x-rustfs-internal-server-side-encryption-sealed-key",
            "X-RUSTFS-INTERNAL-SERVER-SIDE-ENCRYPTION-UNKNOWN",
        ] {
            let mut metadata = HashMap::from([
                (key.to_owned(), "encryption-metadata".to_owned()),
                (INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER.to_owned(), "10485760".to_owned()),
                ("x-minio-encryption-original-size".to_owned(), "10485760".to_owned()),
            ]);
            assert!(!etag_can_be_listed(&metadata), "legacy encrypted metadata: {key}");
            super::super::metadata_compat::insert_str(&mut metadata, SUFFIX_OPAQUE_ENCRYPTED_ETAG, String::new());
            assert!(!etag_can_be_listed(&metadata), "empty producer format: {key}");
            super::super::metadata_compat::insert_str(&mut metadata, SUFFIX_OPAQUE_ENCRYPTED_ETAG, "unknown".to_owned());
            assert!(!etag_can_be_listed(&metadata), "unknown producer format: {key}");
            super::super::metadata_compat::insert_str(&mut metadata, SUFFIX_OPAQUE_ENCRYPTED_ETAG, "v1".to_owned());
            assert!(etag_can_be_listed(&metadata), "protected encrypted metadata: {key}");
            metadata.insert("x-minio-internal-server-side-encryption-opaque-etag".to_owned(), "unknown".to_owned());
            assert!(!etag_can_be_listed(&metadata), "conflicting format markers: {key}");
        }
    }

    #[test]
    fn listing_proof_checks_conflicting_alias_after_valid_aliases() {
        let mut metadata = HashMap::from([
            ("x-rustfs-internal-server-side-encryption-opaque-etag".to_owned(), "v1".to_owned()),
            ("x-minio-internal-server-side-encryption-opaque-etag".to_owned(), "v1".to_owned()),
            ("X-RUSTFS-INTERNAL-SERVER-SIDE-ENCRYPTION-OPAQUE-ETAG".to_owned(), "v1".to_owned()),
        ]);
        // Updating a value preserves iteration order, so valid proofs precede this alias.
        let last_alias = metadata.keys().last().expect("three proof aliases").clone();
        for value in ["unknown", "", "v1"] {
            *metadata.get_mut(&last_alias).expect("last alias remains present") = value.to_owned();
            assert_eq!(etag_can_be_listed(&metadata), value == "v1", "last proof: {value}");
        }
    }

    #[test]
    fn reader_listing_and_replication_keep_distinct_encryption_contracts() {
        for (key, reader_encrypted, stripped, listable) in [
            ("content-type", false, false, true),
            (INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER, false, true, true),
            ("X-Minio-Encryption-Original-Size", false, true, true),
            (INTERNAL_ENCRYPTION_KEY_HEADER, true, true, false),
            ("x-rustfs-encryption-unknown", true, true, false),
            (SSEC_ALGORITHM_HEADER, true, true, false),
            (AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED, true, true, false),
            ("X-Amz-Server-Side-Encryption-Customer-Key", true, true, false),
            (SSEC_ORIGINAL_SIZE_HEADER, false, true, false),
            ("x-rustfs-internal-server-side-encryption-sealed-key", false, true, false),
            ("x-minio-internal-server-side-encryption-opaque-etag", true, true, false),
            ("x-rustfs-internal-server-side-encryption-opaque-etag", false, true, false),
            (MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER, true, true, false),
            ("x-minio-internal-encrypted-multipart-extra", false, false, true),
        ] {
            assert_eq!(super::super::is_object_encryption_marker(key), reader_encrypted, "reader: {key}");
            assert_eq!(is_replication_stripped_encryption_key(key), stripped, "replication: {key}");
            let metadata = HashMap::from([(key.to_owned(), "legacy-metadata".to_owned())]);
            assert_eq!(etag_can_be_listed(&metadata), listable, "listing: {key}");
        }
    }

    proptest::proptest! {
        #[test]
        fn fused_listing_guard_agrees_with_two_pass_policy(
            metadata in proptest::collection::hash_map(
                proptest::prop_oneof![
                    proptest::sample::select(vec![
                        INTERNAL_ENCRYPTION_ORIGINAL_SIZE_HEADER.to_owned(),
                        "X-Minio-Encryption-Original-Size".to_owned(),
                        SSEC_ORIGINAL_SIZE_HEADER.to_owned(),
                        INTERNAL_ENCRYPTION_KEY_HEADER.to_owned(),
                        "X-Amz-Server-Side-Encryption-Customer-Key".to_owned(),
                        "x-rustfs-internal-server-side-encryption-opaque-etag".to_owned(),
                        "x-minio-internal-server-side-encryption-opaque-etag".to_owned(),
                        "X-RUSTFS-INTERNAL-SERVER-SIDE-ENCRYPTION-OPAQUE-ETAG".to_owned(),
                        "x-rustfs-internal-server-side-encryption-s3-etag".to_owned(),
                        "X-MINIO-INTERNAL-SERVER-SIDE-ENCRYPTION-S3-ETAG".to_owned(),
                        "x-amz-server-side-encryption".to_owned(),
                        "X-Amz-Server-Side-Encryption-Aws-Kms-Key-Id".to_owned(),
                        MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER.to_owned(),
                        "x-amz-meta-server-side-encryption-customer-key".to_owned(),
                        "x-amz-meta-Key".to_owned(),
                    ]),
                    ".{0,80}",
                ],
                proptest::prop_oneof![proptest::sample::select(vec![
                    String::new(), "v1".to_owned(), "unknown".to_owned(), "AES256".to_owned(), "aws:kms".to_owned(),
                ]), ".{0,40}"],
                0..24,
            )
        ) {
            use super::super::metadata_compat::matches_either_internal_key_ignore_ascii_case;
            let has_proof = |suffix| metadata.keys().any(|key| matches_either_internal_key_ignore_ascii_case(key, suffix));
            let invalid_proof = metadata.iter().any(|(key, value)| {
                value != "v1"
                    && [SUFFIX_OPAQUE_ENCRYPTED_ETAG, SUFFIX_SSE_S3_ETAG]
                        .into_iter()
                        .any(|suffix| matches_either_internal_key_ignore_ascii_case(key, suffix))
            });
            let encrypted = metadata.keys().any(|key| {
                super::super::is_object_encryption_marker(key)
                    || key.eq_ignore_ascii_case(SSEC_ORIGINAL_SIZE_HEADER)
                    || super::super::starts_with_ignore_ascii_case(key, RUSTFS_INTERNAL_ENCRYPTION_PREFIX)
            }) || has_proof(SUFFIX_SSE_S3_ETAG);
            let content_etag = has_proof(SUFFIX_SSE_S3_ETAG)
                && metadata.get("x-amz-server-side-encryption").is_some_and(|value| value == "AES256")
                && contains_managed_encryption_metadata(&metadata)
                && !metadata.keys().any(|key| {
                    super::super::starts_with_ignore_ascii_case(key, "x-amz-server-side-encryption-customer-")
                        || key.eq_ignore_ascii_case(MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER)
                        || key.eq_ignore_ascii_case("x-amz-server-side-encryption-aws-kms-key-id")
                });
            let expected = !invalid_proof && (!encrypted || has_proof(SUFFIX_OPAQUE_ENCRYPTED_ETAG) || content_etag);
            proptest::prop_assert_eq!(etag_can_be_listed(&metadata), expected);
        }
    }

    #[test]
    fn ssec_transport_projection_retains_only_redacted_reader_headers() {
        let mut headers = http::HeaderMap::new();
        headers.insert(SSEC_ALGORITHM_HEADER, http::HeaderValue::from_static("AES256"));
        headers.insert(SSEC_KEY_HEADER, http::HeaderValue::from_static("secret-key"));
        headers.insert(SSEC_KEY_MD5_HEADER, http::HeaderValue::from_static("key-md5"));
        headers.insert(http::header::AUTHORIZATION, http::HeaderValue::from_static("credential"));

        let projected = project_ssec_transport_headers(&headers);

        assert_eq!(projected.len(), 3);
        assert!(projected.values().all(http::HeaderValue::is_sensitive));
        assert!(projected.get(http::header::AUTHORIZATION).is_none());
        assert!(!format!("{projected:?}").contains("secret-key"));
    }

    #[test]
    fn transport_metadata_roundtrip_restores_stored_keys() {
        let mut headers = http::HeaderMap::new();
        headers.insert(
            http::HeaderName::from_static("x-rustfs-replication-ssec-algorithm"),
            http::HeaderValue::from_static("AES256"),
        );
        headers.insert(
            http::HeaderName::from_static("x-rustfs-replication-encryption-iv"),
            http::HeaderValue::from_static("iv-direct"),
        );
        headers.insert(
            http::HeaderName::from_static("x-rustfs-replication-server-side-encryption-iv"),
            http::HeaderValue::from_static("iv-minio"),
        );

        assert!(has_ssec_transport_headers(&headers));
        let restored = ssec_transport_to_stored_metadata(&headers).expect("transport headers must restore");
        // Restore MUST use the exact lowercase stored key: the read-path SSE-C
        // check is case-sensitive, so a TitleCase key would classify the
        // replica as managed-SSE and reject SSE-C GETs.
        assert_eq!(
            restored
                .get("x-amz-server-side-encryption-customer-algorithm")
                .map(String::as_str),
            Some("AES256")
        );
        assert!(!restored.keys().any(|k| k != "x-amz-server-side-encryption-customer-algorithm"
            && k.eq_ignore_ascii_case("x-amz-server-side-encryption-customer-algorithm")));
        assert_eq!(restored.get(INTERNAL_ENCRYPTION_IV_HEADER).map(String::as_str), Some("iv-direct"));
        assert_eq!(restored.get(MINIO_INTERNAL_ENCRYPTION_IV_HEADER).map(String::as_str), Some("iv-minio"));
        // The SSE marker is re-added to match the stored SSE-C shape.
        assert_eq!(restored.get("x-amz-server-side-encryption").map(String::as_str), Some("AES256"));

        let plain = http::HeaderMap::new();
        assert!(!has_ssec_transport_headers(&plain));
        assert!(ssec_transport_to_stored_metadata(&plain).is_none());
    }

    #[test]
    fn transport_lookup_is_case_insensitive() {
        assert_eq!(
            ssec_replication_transport_header("X-AMZ-SERVER-SIDE-ENCRYPTION-CUSTOMER-ALGORITHM"),
            Some(REPLICATION_SSEC_ALGORITHM_HEADER)
        );
        assert_eq!(
            ssec_replication_transport_header("x-minio-internal-server-side-encryption-sealed-key"),
            Some(REPLICATION_SSE_SEALED_KEY_HEADER)
        );
        assert_eq!(ssec_replication_transport_header("x-rustfs-encryption-key"), None);
    }

    #[test]
    fn stripped_predicate_covers_envelopes_intents_and_ssec_material() {
        // Managed-SSE envelope material (x-rustfs-encryption-* prefix).
        assert!(is_replication_stripped_encryption_key(INTERNAL_ENCRYPTION_KEY_HEADER));
        assert!(is_replication_stripped_encryption_key(INTERNAL_ENCRYPTION_KEY_ID_HEADER));
        assert!(is_replication_stripped_encryption_key(INTERNAL_ENCRYPTION_CONTEXT_HEADER));
        // MinIO-internal sealed material, including the managed rio-v2 keys
        // that only a non-default feature build ever writes — pinning them
        // here keeps the default CI honest about the full key population.
        assert!(is_replication_stripped_encryption_key(MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER));
        assert!(is_replication_stripped_encryption_key(MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER));
        assert!(is_replication_stripped_encryption_key(MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER));
        assert!(is_replication_stripped_encryption_key(MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER));
        assert!(is_replication_stripped_encryption_key(MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER));
        assert!(is_replication_stripped_encryption_key(MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER));
        assert!(is_replication_stripped_encryption_key(MINIO_INTERNAL_ENCRYPTION_MULTIPART_HEADER));
        // The dual-key invariant's rustfs-internal twin must be covered
        // standalone, without relying on an is_internal_key backstop.
        assert!(is_replication_stripped_encryption_key(
            "x-rustfs-internal-server-side-encryption-sealed-key"
        ));
        // SSE intent headers, including the KMS key id and Bucket Key marker.
        assert!(is_replication_stripped_encryption_key("x-amz-server-side-encryption"));
        assert!(is_replication_stripped_encryption_key("x-amz-server-side-encryption-aws-kms-key-id"));
        assert!(is_replication_stripped_encryption_key(AMZ_SERVER_SIDE_ENCRYPTION_BUCKET_KEY_ENABLED));
        assert!(is_replication_stripped_encryption_key("X-Amz-Server-Side-Encryption-Bucket-Key-Enabled"));
        // Multipart Bucket Key inheritance markers must be stripped standalone,
        // without relying on the is_internal_key backstop.
        for key in [
            "x-rustfs-internal-bucket-key-inherited",
            "x-minio-internal-bucket-key-inherited",
            "X-RustFS-Internal-Bucket-Key-Inherited",
        ] {
            assert!(is_replication_stripped_encryption_key(key), "inherited marker: {key}");
        }
        assert!(is_replication_stripped_encryption_key(SSEC_ALGORITHM_HEADER));
        // is_sse_header does not cover the SSE-C original-size key; the
        // predicate must add it explicitly.
        assert!(is_replication_stripped_encryption_key(SSEC_ORIGINAL_SIZE_HEADER));
        assert!(is_replication_stripped_encryption_key(
            "X-Amz-Server-Side-Encryption-Customer-Original-Size"
        ));
        // Ordinary user metadata passes through, including metadata-only names
        // that merely contain an internal suffix string.
        assert!(!is_replication_stripped_encryption_key("x-amz-meta-app"));
        assert!(!is_replication_stripped_encryption_key("content-type"));
        assert!(!is_replication_stripped_encryption_key("x-amz-meta-bucket-key-inherited"));
    }

    #[test]
    fn managed_envelope_predicate_matches_both_key_families() {
        assert!(!contains_managed_encryption_metadata(&HashMap::new()));

        for key in [
            INTERNAL_ENCRYPTION_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER,
            MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER,
        ] {
            let single = HashMap::from([(key.to_string(), "value".to_string())]);
            assert!(contains_managed_encryption_metadata(&single), "{key} must classify as managed SSE");
        }

        // SSE-C material alone is not a managed envelope.
        let ssec_only = HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]);
        assert!(!contains_managed_encryption_metadata(&ssec_only));
    }

    #[test]
    fn normalize_maps_minio_keys_onto_missing_rustfs_keys_only() {
        let metadata = HashMap::from([
            (MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER.to_string(), "minio-dek".to_string()),
            (MINIO_INTERNAL_ENCRYPTION_IV_HEADER.to_string(), "minio-iv".to_string()),
            (MINIO_INTERNAL_ENCRYPTION_ALGORITHM_HEADER.to_string(), "DAREv2-HMAC-SHA256".to_string()),
            (MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER.to_string(), "minio-key".to_string()),
        ]);

        let normalized = normalize_managed_metadata(&metadata, None);
        assert_eq!(normalized.get(INTERNAL_ENCRYPTION_KEY_HEADER).map(String::as_str), Some("minio-dek"));
        assert_eq!(normalized.get(INTERNAL_ENCRYPTION_IV_HEADER).map(String::as_str), Some("minio-iv"));
        assert_eq!(
            normalized.get(INTERNAL_ENCRYPTION_ALGORITHM_HEADER).map(String::as_str),
            Some("DAREv2-HMAC-SHA256")
        );
        assert_eq!(normalized.get(INTERNAL_ENCRYPTION_KEY_ID_HEADER).map(String::as_str), Some("minio-key"));

        // Existing RustFS-branded keys always win over the MinIO twins.
        let mut both = metadata;
        both.insert(INTERNAL_ENCRYPTION_KEY_ID_HEADER.to_string(), "rustfs-key".to_string());
        assert_eq!(
            normalize_managed_metadata(&both, None)
                .get(INTERNAL_ENCRYPTION_KEY_ID_HEADER)
                .map(String::as_str),
            Some("rustfs-key")
        );

        // The mapping is a case-sensitive exact match on the TitleCase MinIO
        // names; a lowercased twin must not normalize.
        let lowercased = HashMap::from([(MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER.to_lowercase(), "minio-key".to_string())]);
        assert!(!normalize_managed_metadata(&lowercased, None).contains_key(INTERNAL_ENCRYPTION_KEY_ID_HEADER));
    }

    #[test]
    fn managed_dek_lookup_preserves_stored_header_precedence() {
        let headers = [
            (INTERNAL_ENCRYPTION_KEY_HEADER, "rustfs"),
            (MINIO_INTERNAL_ENCRYPTION_KMS_DATA_KEY_HEADER, "minio-dek"),
            (MINIO_INTERNAL_ENCRYPTION_KMS_SEALED_KEY_HEADER, "minio-kms"),
            (MINIO_INTERNAL_ENCRYPTION_S3_SEALED_KEY_HEADER, "minio-s3"),
            (MINIO_INTERNAL_ENCRYPTION_SSEC_SEALED_KEY_HEADER, "minio-customer"),
        ];
        let mut metadata = headers
            .iter()
            .map(|(header, value)| ((*header).to_owned(), (*value).to_owned()))
            .collect::<HashMap<_, _>>();
        for (header, value) in headers {
            assert_eq!(managed_encryption_metadata_value(&metadata, INTERNAL_ENCRYPTION_KEY_HEADER), Some(value));
            metadata.remove(header);
        }
        assert_eq!(managed_encryption_metadata_value(&metadata, INTERNAL_ENCRYPTION_KEY_HEADER), None);
    }

    #[test]
    fn normalize_recodes_kms_context_only_through_the_injected_codec() {
        let metadata = HashMap::from([(MINIO_INTERNAL_ENCRYPTION_KMS_CONTEXT_HEADER.to_string(), "encoded-context".to_string())]);

        // Without a codec the context stays unnormalized.
        assert!(!normalize_managed_metadata(&metadata, None).contains_key(INTERNAL_ENCRYPTION_CONTEXT_HEADER));

        // A codec that fails to decode also leaves it unnormalized.
        fn reject(_value: &str) -> Option<String> {
            None
        }
        assert!(!normalize_managed_metadata(&metadata, Some(reject)).contains_key(INTERNAL_ENCRYPTION_CONTEXT_HEADER));

        fn recode(value: &str) -> Option<String> {
            Some(format!("recoded:{value}"))
        }
        assert_eq!(
            normalize_managed_metadata(&metadata, Some(recode))
                .get(INTERNAL_ENCRYPTION_CONTEXT_HEADER)
                .map(String::as_str),
            Some("recoded:encoded-context")
        );

        assert!(matches!(
            managed_encryption_context(&metadata, recode),
            Some(Cow::Owned(value)) if value == "recoded:encoded-context"
        ));
        assert!(managed_encryption_context(&metadata, reject).is_none());

        // A stored RustFS context wins without invoking the codec.
        let mut both = metadata;
        both.insert(INTERNAL_ENCRYPTION_CONTEXT_HEADER.to_string(), "stored-context".to_string());
        assert!(matches!(managed_encryption_context(&both, reject), Some(Cow::Borrowed("stored-context"))));
        assert_eq!(
            normalize_managed_metadata(&both, Some(recode))
                .get(INTERNAL_ENCRYPTION_CONTEXT_HEADER)
                .map(String::as_str),
            Some("stored-context")
        );
    }

    #[test]
    fn stored_managed_encryption_key_attributes_scheme_and_key() {
        // Plaintext metadata carries no managed envelope.
        assert!(stored_managed_encryption_key(&HashMap::new()).is_none());

        // A managed envelope without the stored SSE marker cannot be attributed.
        let envelope_only = HashMap::from([(INTERNAL_ENCRYPTION_KEY_HEADER.to_string(), "dek".to_string())]);
        assert!(stored_managed_encryption_key(&envelope_only).is_none());

        // The stored SSE marker is the lowercase form; a TitleCase key is not
        // a stored form and must not be recognized.
        let mut titlecase = envelope_only.clone();
        titlecase.insert("X-Amz-Server-Side-Encryption".to_string(), "aws:kms".to_string());
        assert!(stored_managed_encryption_key(&titlecase).is_none());

        let mut sse_s3 = envelope_only.clone();
        sse_s3.insert("x-amz-server-side-encryption".to_string(), "AES256".to_string());
        assert_eq!(stored_managed_encryption_key(&sse_s3), Some((SSEType::SseS3, "default".to_string())));

        let mut sse_kms = envelope_only;
        sse_kms.insert("x-amz-server-side-encryption".to_string(), "aws:kms".to_string());
        assert_eq!(stored_managed_encryption_key(&sse_kms), Some((SSEType::SseKms, "default".to_string())));

        // Key-id precedence: RustFS stored key id, then the MinIO twin, then
        // the lowercase amz key id, then "default".
        sse_kms.insert("x-amz-server-side-encryption-aws-kms-key-id".to_string(), "amz-key".to_string());
        assert_eq!(stored_managed_encryption_key(&sse_kms), Some((SSEType::SseKms, "amz-key".to_string())));
        sse_kms.insert(MINIO_INTERNAL_ENCRYPTION_KMS_KEY_ID_HEADER.to_string(), "minio-key".to_string());
        assert_eq!(stored_managed_encryption_key(&sse_kms), Some((SSEType::SseKms, "minio-key".to_string())));
        sse_kms.insert(INTERNAL_ENCRYPTION_KEY_ID_HEADER.to_string(), "rustfs-key".to_string());
        assert_eq!(stored_managed_encryption_key(&sse_kms), Some((SSEType::SseKms, "rustfs-key".to_string())));
    }

    #[test]
    fn sse_type_audit_labels_are_stable() {
        assert_eq!(SSEType::SseS3.audit_label(), "SSE-S3");
        assert_eq!(SSEType::SseKms.audit_label(), "SSE-KMS");
        assert_eq!(SSEType::SseC.audit_label(), "SSE-C");
    }

    #[test]
    fn transport_prefixes_cover_every_transport_value_key() {
        // Every transport key that carries material must match a redaction
        // prefix; the multipart flag is a boolean marker and is exempt.
        for (_, transport) in SSEC_REPLICATION_TRANSPORT_HEADERS {
            if transport.eq_ignore_ascii_case(REPLICATION_ENCRYPTED_MULTIPART_HEADER) {
                continue;
            }
            let lower = transport.to_lowercase();
            assert!(
                REPLICATION_SSE_TRANSPORT_PREFIXES
                    .iter()
                    .any(|prefix| lower.starts_with(prefix)),
                "transport key {transport} is not covered by a redaction prefix"
            );
        }
    }
}
