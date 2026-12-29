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

//! System metadata compatibility: write both x-rustfs-internal-* and x-minio-internal-*
//! for MinIO interoperability. Read prefers RustFS, fallback to MinIO.
//!
//! This module is the canonical owner of these interop values. One deliberate
//! copy exists: `crates/replication/src/http.rs` re-declares the subset it
//! needs because the wire-contract crate must stay free of internal
//! dependencies (arch guard in `scripts/check_architecture_migration_rules.sh`
//! bans replication -> rustfs-utils). When changing a value here, check the
//! pinned copy there; its tests pin the shared wire values byte-for-byte.

use std::collections::{BTreeMap, HashMap};

pub const RUSTFS_INTERNAL_PREFIX: &str = "x-rustfs-internal-";
pub const MINIO_INTERNAL_PREFIX: &str = "x-minio-internal-";

// Key suffixes (lowercase, no prefix)
pub const SUFFIX_INLINE_DATA: &str = "inline-data";
pub const SUFFIX_DATA_MOVED: &str = "data-moved";
/// Tags snapshot bound to a data-movement-owned target.
pub const SUFFIX_DATA_MOVED_TAGS: &str = "data-moved-tags";
/// Internal ownership marker for a data-movement multipart upload.
pub const SUFFIX_DATA_MOVEMENT_UPLOAD: &str = "data-movement-upload";
/// Transient flag for data movement
pub const SUFFIX_DATA_MOV: &str = "data-mov";
/// Transient flag for healing
pub const SUFFIX_HEALING: &str = "healing";
pub const SUFFIX_COMPRESSION: &str = "compression";
/// Session marker for SSE-C replication passthrough multipart uploads: parts
/// arrive as ciphertext and must be stored without re-encryption.
pub const SUFFIX_REPLICATION_PRESERVE_CIPHERTEXT: &str = "replication-preserve-ciphertext";
pub const SUFFIX_COMPRESSION_SIZE: &str = "compression-size";
pub const SUFFIX_ACTUAL_SIZE: &str = "actual-size";
/// Maximum logical object size for a capability-bound multipart upload.
pub const SUFFIX_MAX_TOTAL_OBJECT_SIZE: &str = "max-total-object-size";
/// ETag algorithm pinned for a multipart upload at its creation (`xxh3`
/// when the bucket uses XXH3 ETags), so every part of one upload hashes the
/// same way even if the bucket setting changes mid-upload.
pub const SUFFIX_ETAG_ALGORITHM: &str = "etag-algorithm";
pub const SUFFIX_ACTUAL_OBJECT_SIZE: &str = "actual-object-size";
/// Used by replication; key stored with capital A
pub const SUFFIX_ACTUAL_OBJECT_SIZE_CAP: &str = "Actual-Object-Size";
pub const SUFFIX_CRC: &str = "crc";
/// Marks checksum bytes produced by RustFS as plaintext checksum metadata.
///
/// MinIO encrypts the same on-disk field for SSE objects, so readers must not
/// decode encrypted-object checksums unless this marker is present.
pub const SUFFIX_PLAINTEXT_CHECKSUM: &str = "plaintext-checksum";
/// Marks an SSE-KMS multipart upload whose Bucket Key came from the bucket
/// encryption default instead of an explicit request header. Later multipart
/// policy conditions keep the bucket-key condition absent to match initiation.
pub const SUFFIX_BUCKET_KEY_INHERITED: &str = "bucket-key-inherited";
/// JSON-encoded per-part S3 checksum maps retained across raw data movement.
pub const SUFFIX_PART_CHECKSUMS: &str = "part-checksums";
pub const SUFFIX_TRANSITION_STATUS: &str = "transition-status";
pub const SUFFIX_TRANSITIONED_OBJECTNAME: &str = "transitioned-object";
pub const SUFFIX_TRANSITIONED_VERSION_ID: &str = "transitioned-versionID";
pub const SUFFIX_TRANSITIONED_VERSION_STATE: &str = "transitioned-version-state";
pub const SUFFIX_TRANSITION_TIER: &str = "transition-tier";
pub const SUFFIX_TRANSITION_TIER_DESTINATION_ID: &str = "transition-tier-destination-id";
pub const SUFFIX_TRANSITION_TRANSACTION_ID: &str = "transition-transaction-id";
pub const SUFFIX_RESTORE_OPERATION_ID: &str = "restore-operation-id";
/// Marks restore generations whose worker owns the matching distributed
/// liveness lock for the duration of the asynchronous copy-back.
pub const SUFFIX_RESTORE_WORKER_LOCK: &str = "restore-worker-lock";
pub const RESTORE_WORKER_LOCK_PROTOCOL_V1: &str = "v1";
/// Marks a restore generation after its local copy-back payload has committed.
pub const SUFFIX_RESTORE_COPYBACK: &str = "restore-copyback";
pub const RESTORE_COPYBACK_PROTOCOL_V1: &str = "v1";
pub const SUFFIX_BUCKET_INCARNATION_ID: &str = "bucket-incarnation-id";
/// Upload ID of the multipart completion that published this object version.
/// A retried CompleteMultipartUpload matches it after the staging directory is gone.
pub const SUFFIX_MULTIPART_UPLOAD_ID: &str = "multipart-upload-id";
pub const SUFFIX_OBJECT_TRANSACTION_EPOCH: &str = "object-transaction-epoch";
/// Active rebalance run id mirrored onto `rebalance.bin` object metadata.
pub const SUFFIX_REBALANCE_RUN_ID: &str = "rebalance-run-id";
pub const SUFFIX_FREE_VERSION: &str = "free-version";
pub const SUFFIX_PURGESTATUS: &str = "purgestatus";
pub const SUFFIX_REPLICA_STATUS: &str = "replica-status";
pub const SUFFIX_REPLICA_TIMESTAMP: &str = "replica-timestamp";
pub const SUFFIX_REPLICATION_STATUS: &str = "replication-status";
pub const SUFFIX_REPLICATION_TIMESTAMP: &str = "replication-timestamp";
/// Source-local opaque mutation id fencing replication status write-back.
pub const SUFFIX_REPLICATION_GENERATION: &str = "replication-generation";
pub const SUFFIX_TAGGING_TIMESTAMP: &str = "tagging-timestamp";
pub const SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP: &str = "objectlock-retention-timestamp";
pub const SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP: &str = "objectlock-legalhold-timestamp";
pub const SUFFIX_REPLICATION_RESET: &str = "replication-reset";
/// Prefix for replication-reset-{arn} keys; use with internal_key_strip_suffix_prefix to extract arn.
pub const SUFFIX_REPLICATION_RESET_ARN_PREFIX: &str = "replication-reset-";
pub const SUFFIX_TIER_FV_ID: &str = "tier-free-versionID";
pub const SUFFIX_TIER_FV_MARKER: &str = "tier-free-marker";
pub const SUFFIX_TIER_SKIP_FV_ID: &str = "tier-skip-fvid";

/// Per-target delete-marker version ids are stored one key per target ARN.
pub const SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX: &str = "replication-delete-marker-version-";
/// Per-target record of the retention deadline a target rejected as expired.
pub const SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX: &str = "replication-expired-retention-";
/// Per-target data-version ids, one key per target ARN: the version a
/// replication target that mints its own ids assigned to this object version
/// (rustfs/backlog#2340). Absent on targets that adopt the source id.
pub const SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX: &str = "replication-target-version-";
/// Prefix for `{source version}-{arn}` keys: the target versions that existed
/// before this object version was first written there.
pub const SUFFIX_REPLICATION_TARGET_BEFORE_WRITE_PREFIX: &str = "replication-target-before-write-";

// On-demand migration provenance. Written by the migration write-back onto
// every pulled object so operators and later tooling can tell a migrated
// object from a client write and audit where it came from. Internal keys, so
// the existing internal-key filter keeps them out of client-visible metadata.
/// Source of a pulled object as `<provider>:<bucket>`.
pub const SUFFIX_ODM_SOURCE: &str = "odm-source";
/// ETag the source reported for the pulled object, verbatim.
pub const SUFFIX_ODM_SOURCE_ETAG: &str = "odm-source-etag";
/// Source `Last-Modified` of the pulled object, RFC 3339.
pub const SUFFIX_ODM_SOURCE_LAST_MODIFIED: &str = "odm-source-last-modified";
/// Source version id of the pulled object; empty for an unversioned source.
pub const SUFFIX_ODM_SOURCE_VERSION_ID: &str = "odm-source-version-id";
/// When the object was pulled from the source, RFC 3339.
pub const SUFFIX_ODM_PULLED_AT: &str = "odm-pulled-at";

#[derive(Clone, Copy)]
struct AsciiCaseMaskU64 {
    mask: u64,
    lower: u64,
}

impl AsciiCaseMaskU64 {
    const fn new(target: &[u8; 8]) -> Self {
        let mut mask = [0u8; 8];
        let mut lower = [0u8; 8];
        let mut i = 0;
        while i < 8 {
            if target[i].is_ascii_alphabetic() {
                mask[i] = 0x20;
                lower[i] = target[i] | 0x20;
            } else {
                lower[i] = target[i];
            }
            i += 1;
        }
        Self {
            mask: u64::from_ne_bytes(mask),
            lower: u64::from_ne_bytes(lower),
        }
    }

    #[inline(always)]
    const fn matches(self, word: u64) -> bool {
        (word | self.mask) == self.lower
    }
}

const RUSTFS_PREFIX_W0: AsciiCaseMaskU64 = AsciiCaseMaskU64::new(b"x-rustfs");
const RUSTFS_PREFIX_W1: AsciiCaseMaskU64 = AsciiCaseMaskU64::new(b"-interna");
const MINIO_PREFIX_W0: AsciiCaseMaskU64 = AsciiCaseMaskU64::new(b"x-minio-");
const MINIO_PREFIX_W1: AsciiCaseMaskU64 = AsciiCaseMaskU64::new(b"internal");

#[inline(always)]
fn read_u64_ne(bytes: &[u8], offset: usize) -> u64 {
    let mut buf = [0u8; 8];
    buf.copy_from_slice(&bytes[offset..offset + 8]);
    u64::from_ne_bytes(buf)
}

#[inline(always)]
fn read_u32_ne(bytes: &[u8], offset: usize) -> u32 {
    let mut buf = [0u8; 4];
    buf.copy_from_slice(&bytes[offset..offset + 4]);
    u32::from_ne_bytes(buf)
}

#[inline(always)]
fn starts_with_rustfs_internal_prefix(bytes: &[u8]) -> bool {
    bytes.len() >= RUSTFS_INTERNAL_PREFIX.len()
        && bytes[17] == b'-'
        && (bytes[16] | 0x20) == b'l'
        && RUSTFS_PREFIX_W0.matches(read_u64_ne(bytes, 0))
        && RUSTFS_PREFIX_W1.matches(read_u64_ne(bytes, 8))
}

#[inline(always)]
fn starts_with_minio_internal_prefix(bytes: &[u8]) -> bool {
    bytes.len() >= MINIO_INTERNAL_PREFIX.len()
        && bytes[16] == b'-'
        && MINIO_PREFIX_W0.matches(read_u64_ne(bytes, 0))
        && MINIO_PREFIX_W1.matches(read_u64_ne(bytes, 8))
}

#[inline(always)]
const fn eq_u64_ignore_ascii_case(wa: u64, wb: u64) -> bool {
    let diff = wa ^ wb;
    if diff == 0 {
        return true;
    }
    if (diff & !0x2020_2020_2020_2020) != 0 {
        return false;
    }
    let l = (wa | 0x2020_2020_2020_2020) & 0x7f7f_7f7f_7f7f_7f7f;
    let alpha_20 =
        (((l.wrapping_add(0x1f1f_1f1f_1f1f_1f1f)) ^ (l.wrapping_add(0x0505_0505_0505_0505))) & !wa & 0x8080_8080_8080_8080) >> 2;
    (diff & alpha_20) == diff
}

#[inline(always)]
const fn eq_u32_ignore_ascii_case(wa: u32, wb: u32) -> bool {
    let diff = wa ^ wb;
    if diff == 0 {
        return true;
    }
    if (diff & !0x2020_2020) != 0 {
        return false;
    }
    let l = (wa | 0x2020_2020) & 0x7f7f_7f7f;
    let alpha_20 = (((l.wrapping_add(0x1f1f_1f1f)) ^ (l.wrapping_add(0x0505_0505))) & !wa & 0x8080_8080) >> 2;
    (diff & alpha_20) == diff
}

/// SWAR-accelerated ASCII case-insensitive byte-slice equality.
/// Compares 8 bytes at a time using 64-bit word operations instead of scalar per-byte loops.
#[inline]
pub fn eq_slice_ignore_ascii_case(a: &[u8], b: &[u8]) -> bool {
    let len = a.len();
    if len != b.len() {
        return false;
    }
    if len >= 8 {
        if !eq_u64_ignore_ascii_case(read_u64_ne(a, 0), read_u64_ne(b, 0)) {
            return false;
        }
        let mut i = 8;
        while i + 8 < len {
            if !eq_u64_ignore_ascii_case(read_u64_ne(a, i), read_u64_ne(b, i)) {
                return false;
            }
            i += 8;
        }
        return len == 8 || eq_u64_ignore_ascii_case(read_u64_ne(a, len - 8), read_u64_ne(b, len - 8));
    }
    if len >= 4 {
        return eq_u32_ignore_ascii_case(read_u32_ne(a, 0), read_u32_ne(b, 0))
            && (len == 4 || eq_u32_ignore_ascii_case(read_u32_ne(a, len - 4), read_u32_ne(b, len - 4)));
    }
    match (a, b) {
        ([], []) => true,
        ([a0], [b0]) => a0.eq_ignore_ascii_case(b0),
        ([a0, a1], [b0, b1]) => a0.eq_ignore_ascii_case(b0) && a1.eq_ignore_ascii_case(b1),
        ([a0, a1, a2], [b0, b1, b2]) => a0.eq_ignore_ascii_case(b0) && a1.eq_ignore_ascii_case(b1) && a2.eq_ignore_ascii_case(b2),
        _ => false,
    }
}

/// Case-insensitive (ASCII) check that `s` begins with `prefix`. Equivalent to
/// `s.to_lowercase().starts_with(prefix)` when `prefix` is ASCII (as both internal prefixes are),
/// but without allocating.
#[inline]
pub fn starts_with_ignore_ascii_case(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len() && eq_slice_ignore_ascii_case(&s.as_bytes()[..prefix.len()], prefix.as_bytes())
}

/// Allocation-free equivalent of `key.to_lowercase() == format!("{prefix}{suffix}")`.
/// The common ASCII path matches the prefix case-insensitively and ASCII-lowercases the suffix
/// region byte-for-byte. Non-ASCII keys fall back to full Unicode lowercasing so the result is
/// identical to the original for every input (e.g. U+212A KELVIN SIGN lowercases to ASCII `k`).
fn internal_key_eq(key: &str, prefix: &str, suffix: &str) -> bool {
    if !key.is_ascii() {
        return key.to_lowercase() == format!("{prefix}{suffix}");
    }
    let key = key.as_bytes();
    if key.len() != prefix.len() + suffix.len() {
        return false;
    }
    let (key_prefix, key_suffix) = key.split_at(prefix.len());
    eq_slice_ignore_ascii_case(key_prefix, prefix.as_bytes())
        && eq_slice_ignore_ascii_case(key_suffix, suffix.as_bytes())
        && !suffix.as_bytes().iter().any(u8::is_ascii_uppercase)
}

/// Returns true if the key is an internal metadata key (x-rustfs-internal-* or x-minio-internal-*)
/// for xl.meta compatibility. Case-insensitive.
#[inline]
pub fn is_internal_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    starts_with_rustfs_internal_prefix(bytes) || starts_with_minio_internal_prefix(bytes)
}

/// Returns true if the key matches the given suffix for either x-rustfs-internal-* or x-minio-internal-*.
#[inline]
pub fn has_internal_suffix(key: &str, suffix: &str) -> bool {
    if !key.is_ascii() {
        return internal_key_eq(key, RUSTFS_INTERNAL_PREFIX, suffix) || internal_key_eq(key, MINIO_INTERNAL_PREFIX, suffix);
    }
    matches_either_internal_key_ignore_ascii_case(key, suffix) && !suffix.as_bytes().iter().any(u8::is_ascii_uppercase)
}

/// Strips x-rustfs-internal- or x-minio-internal- prefix from key. Returns the suffix part.
/// Case-insensitive. Returns None if key is not an internal key.
pub fn strip_internal_prefix(key: &str) -> Option<String> {
    strip_internal_prefix_preserving_case(key).map(str::to_lowercase)
}

/// Returns true if key is internal and its suffix part starts with the given suffix_prefix.
/// E.g. internal_key_starts_with("x-rustfs-internal-replication-reset-arn1", "replication-reset") == true.
pub fn internal_key_starts_with(key: &str, suffix_prefix: &str) -> bool {
    if key.is_ascii() && suffix_prefix.is_ascii() && !suffix_prefix.as_bytes().iter().any(u8::is_ascii_uppercase) {
        return strip_internal_prefix_preserving_case(key).is_some_and(|s| starts_with_ignore_ascii_case(s, suffix_prefix));
    }
    strip_internal_prefix(key).is_some_and(|s| s.starts_with(suffix_prefix))
}

/// For keys like x-rustfs-internal-replication-reset-{arn}, strips the internal prefix and suffix_prefix,
/// returning the remainder (e.g. "arn1"). Returns None if key does not match.
pub fn internal_key_strip_suffix_prefix(key: &str, suffix_prefix: &str) -> Option<String> {
    let rest = strip_internal_prefix_preserving_case(key)?;
    (rest.len() >= suffix_prefix.len()
        && eq_slice_ignore_ascii_case(&rest.as_bytes()[..suffix_prefix.len()], suffix_prefix.as_bytes()))
    .then(|| rest[suffix_prefix.len()..].to_string())
}

/// MinIO's reserved prefix in the casing MinIO itself persists for the keys
/// listed in [`writes_canonical_case_twin`].
const MINIO_INTERNAL_PREFIX_CANONICAL: &str = "X-Minio-Internal-";

/// Keys MinIO looks up as `ReservedMetadataPrefix + suffix`, an exact-case map
/// access (`cmd/object-api-utils.go`, `IsCompressed` / `GetActualSize`). The
/// lowercase twin is invisible to it: a compressed object is then served as its
/// raw stored stream and sized by its stored length.
///
/// Only an `m-compatible` build claims MinIO can read what it wrote, so only
/// it spells these twins that way. This is the one place in this module that
/// names the build.
fn writes_canonical_case_twin(suffix: &str) -> bool {
    cfg!(feature = "m-compatible") && matches!(suffix, SUFFIX_COMPRESSION | SUFFIX_ACTUAL_SIZE)
}

/// The MinIO-branded twin written for `suffix`.
///
/// Lowercase in every build except for the keys an `m-compatible` build must spell the
/// way MinIO reads them. RustFS readers match either casing.
fn minio_key(suffix: &str) -> String {
    let prefix = if writes_canonical_case_twin(suffix) {
        MINIO_INTERNAL_PREFIX_CANONICAL
    } else {
        MINIO_INTERNAL_PREFIX
    };
    let mut key = String::with_capacity(prefix.len() + suffix.len());
    key.push_str(prefix);
    key.push_str(suffix);
    key
}

fn both_keys(suffix: &str) -> (String, String) {
    let mut k1 = String::with_capacity(RUSTFS_INTERNAL_PREFIX.len() + suffix.len());
    k1.push_str(RUSTFS_INTERNAL_PREFIX);
    k1.push_str(suffix);
    (k1, minio_key(suffix))
}

/// Longest known suffix ("objectlock-retention-timestamp", 30 bytes) plus the 18-byte prefix fits
/// well under this; the cap leaves ample headroom so lookups never touch the heap in practice.
const INTERNAL_KEY_STACK_CAP: usize = 96;

/// Builds the internal key `{prefix}{suffix}` in a stack buffer and invokes `f` with it, avoiding
/// the per-lookup heap allocation that `format!` incurs. Falls back to an owned `String` only for
/// unusually long suffixes that do not fit the stack buffer.
fn with_internal_key<R>(prefix: &str, suffix: &str, f: impl FnOnce(&str) -> R) -> R {
    let total = prefix.len() + suffix.len();
    if total <= INTERNAL_KEY_STACK_CAP {
        let mut buf = [0u8; INTERNAL_KEY_STACK_CAP];
        buf[..prefix.len()].copy_from_slice(prefix.as_bytes());
        buf[prefix.len()..total].copy_from_slice(suffix.as_bytes());
        // `prefix` and `suffix` are both `&str`, so their concatenation is valid UTF-8.
        match std::str::from_utf8(&buf[..total]) {
            Ok(key) => f(key),
            Err(_) => f(&format!("{prefix}{suffix}")),
        }
    } else {
        f(&format!("{prefix}{suffix}"))
    }
}

/// Builds the RustFS internal key for the given suffix. Use when a single key is needed (e.g. for
/// backward compat). Prefer insert_str/get_str when both keys should be written/read.
pub fn internal_key_rustfs(suffix: &str) -> String {
    format!("{RUSTFS_INTERNAL_PREFIX}{suffix}")
}

// === String type (FileInfo.metadata, user_defined) ===

pub fn insert_str(map: &mut HashMap<String, String>, suffix: &str, value: String) {
    let (k1, k2) = both_keys(suffix);
    map.insert(k1, value.clone());
    map.insert(k2, value);
}

#[inline]
pub(super) fn matches_either_internal_key_ignore_ascii_case(key: &str, suffix: &str) -> bool {
    let key_bytes = key.as_bytes();
    let suffix_bytes = suffix.as_bytes();
    let prefix_matched = if key_bytes.len() == RUSTFS_INTERNAL_PREFIX.len() + suffix_bytes.len() {
        starts_with_rustfs_internal_prefix(key_bytes)
    } else if key_bytes.len() == MINIO_INTERNAL_PREFIX.len() + suffix_bytes.len() {
        starts_with_minio_internal_prefix(key_bytes)
    } else {
        return false;
    };
    prefix_matched && eq_slice_ignore_ascii_case(&key_bytes[key_bytes.len() - suffix_bytes.len()..], suffix_bytes)
}

pub fn get_str(map: &HashMap<String, String>, suffix: &str) -> Option<String> {
    get_str_ref(map, suffix).map(str::to_owned)
}

/// Borrow a compatibility value, preferring the canonical RustFS key, then MinIO.
pub fn get_str_ref<'a>(map: &'a HashMap<String, String>, suffix: &str) -> Option<&'a str> {
    if map.is_empty() {
        return None;
    }
    if map.len() <= 8 && suffix.is_ascii() {
        let rustfs_len = RUSTFS_INTERNAL_PREFIX.len() + suffix.len();
        let minio_len = MINIO_INTERNAL_PREFIX.len() + suffix.len();
        let mut exact_minio = None;
        let mut icase_fallback = None;
        for (key, value) in map {
            let key_len = key.len();
            if key_len != rustfs_len && key_len != minio_len {
                continue;
            }
            if key_len == rustfs_len && key.starts_with(RUSTFS_INTERNAL_PREFIX) && &key[RUSTFS_INTERNAL_PREFIX.len()..] == suffix
            {
                return Some(value.as_str());
            }
            if key_len == minio_len && key.starts_with(MINIO_INTERNAL_PREFIX) && &key[MINIO_INTERNAL_PREFIX.len()..] == suffix {
                exact_minio = Some(value.as_str());
                continue;
            }
            if icase_fallback.is_none() && matches_either_internal_key_ignore_ascii_case(key, suffix) {
                icase_fallback = Some(value.as_str());
            }
        }
        return exact_minio.or(icase_fallback);
    }
    if let Some(v) = with_internal_key(RUSTFS_INTERNAL_PREFIX, suffix, |k1| map.get(k1).map(String::as_str)) {
        return Some(v);
    }
    if let Some(v) = with_internal_key(MINIO_INTERNAL_PREFIX, suffix, |k2| map.get(k2).map(String::as_str)) {
        return Some(v);
    }
    // Rare fallback: case-insensitive scan for non-canonical key casing.
    map.iter()
        .find(|(key, _)| matches_either_internal_key_ignore_ascii_case(key, suffix))
        .map(|(_, value)| value.as_str())
}

/// One or more internal metadata aliases have empty or conflicting values.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct InconsistentMetadataAliases;

impl std::fmt::Display for InconsistentMetadataAliases {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("internal metadata aliases are empty or disagree")
    }
}

impl std::error::Error for InconsistentMetadataAliases {}

fn get_consistent_value<'a, V: AsRef<[u8]>>(
    map: &'a HashMap<String, V>,
    suffix: &str,
) -> Result<Option<&'a V>, InconsistentMetadataAliases> {
    if map.is_empty() {
        return Ok(None);
    }
    let mut value = None;
    for (key, candidate) in map {
        if !matches_either_internal_key_ignore_ascii_case(key, suffix) {
            continue;
        }
        if candidate.as_ref().is_empty() || value.is_some_and(|current: &V| current.as_ref() != candidate.as_ref()) {
            return Err(InconsistentMetadataAliases);
        }
        value = Some(candidate);
    }
    Ok(value)
}

/// Returns a non-empty value when every compatibility key present for `suffix` agrees.
/// A single RustFS or MinIO key is accepted for backward compatibility; conflicting or empty
/// values return `None` so callers at destructive boundaries can fail closed.
pub fn get_consistent_str<'a>(map: &'a HashMap<String, String>, suffix: &str) -> Option<&'a str> {
    try_get_consistent_str(map, suffix).ok().flatten()
}

/// Read matching non-empty alias values, returning `Ok(None)` for an absent suffix.
///
/// # Errors
/// Returns an error when any matching alias is empty or matching aliases disagree.
pub fn try_get_consistent_str<'a>(
    map: &'a HashMap<String, String>,
    suffix: &str,
) -> Result<Option<&'a str>, InconsistentMetadataAliases> {
    get_consistent_value(map, suffix).map(|value| value.map(String::as_str))
}

pub fn contains_key_str(map: &HashMap<String, String>, suffix: &str) -> bool {
    if map.is_empty() {
        return false;
    }
    if map.len() <= 8 && suffix.is_ascii() {
        return map
            .keys()
            .any(|key| matches_either_internal_key_ignore_ascii_case(key, suffix));
    }
    if with_internal_key(RUSTFS_INTERNAL_PREFIX, suffix, |k1| map.contains_key(k1)) {
        return true;
    }
    if with_internal_key(MINIO_INTERNAL_PREFIX, suffix, |k2| map.contains_key(k2)) {
        return true;
    }
    map.keys()
        .any(|key| matches_either_internal_key_ignore_ascii_case(key, suffix))
}

/// Remove all case-insensitive aliases and return their value if they agree and are non-empty.
pub fn take_consistent_str(map: &mut HashMap<String, String>, suffix: &str) -> Option<String> {
    let mut aliases = map.extract_if(|key, _| matches_either_internal_key_ignore_ascii_case(key, suffix));
    let (_, value) = aliases.next()?;
    let mut consistent = !value.is_empty();
    for (_, alias) in aliases {
        consistent &= alias == value;
    }
    consistent.then_some(value)
}

pub fn remove_str(map: &mut HashMap<String, String>, suffix: &str) {
    if map.is_empty() {
        return;
    }
    if !suffix.is_ascii() {
        with_internal_key(RUSTFS_INTERNAL_PREFIX, suffix, |k1| map.remove(k1));
        with_internal_key(MINIO_INTERNAL_PREFIX, suffix, |k2| map.remove(k2));
    }
    map.retain(|key, _| !matches_either_internal_key_ignore_ascii_case(key, suffix));
}

/// Remove the replication history of the version this metadata was read from.
///
/// A copy is a new version no target has seen. Carried over, the source's
/// status fakes a finished replication, and its per-target records address
/// the source's replica: the copy would be matched against that replica
/// instead of being uploaded, and deleting the copy would delete it.
pub fn remove_source_replication_bookkeeping(map: &mut HashMap<String, String>) {
    map.retain(|key, _| !key.eq_ignore_ascii_case(super::AMZ_BUCKET_REPLICATION_STATUS));
    for suffix in [
        SUFFIX_REPLICATION_GENERATION,
        SUFFIX_REPLICATION_STATUS,
        SUFFIX_REPLICATION_TIMESTAMP,
        SUFFIX_REPLICA_STATUS,
        SUFFIX_REPLICA_TIMESTAMP,
    ] {
        remove_str(map, suffix);
    }
    map.retain(|key, _| {
        ![
            SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX,
            SUFFIX_REPLICATION_TARGET_BEFORE_WRITE_PREFIX,
            SUFFIX_REPLICATION_RESET_ARN_PREFIX,
            SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX,
        ]
        .iter()
        .any(|prefix| internal_key_starts_with(key, prefix))
    });
}

// === Vec<u8> type (meta_sys) ===

pub fn insert_bytes(map: &mut HashMap<String, Vec<u8>>, suffix: &str, value: Vec<u8>) {
    let (k1, k2) = both_keys(suffix);
    let v = value.clone();
    map.insert(k1, value);
    map.insert(k2, v);
}

pub fn get_bytes(map: &HashMap<String, Vec<u8>>, suffix: &str) -> Option<Vec<u8>> {
    with_internal_key(RUSTFS_INTERNAL_PREFIX, suffix, |k1| map.get(k1).cloned())
        .or_else(|| with_internal_key(MINIO_INTERNAL_PREFIX, suffix, |k2| map.get(k2).cloned()))
}

/// Byte-valued counterpart of [`get_consistent_str`].
pub fn get_consistent_bytes<'a>(map: &'a HashMap<String, Vec<u8>>, suffix: &str) -> Option<&'a [u8]> {
    get_consistent_value(map, suffix).ok().flatten().map(Vec::as_slice)
}

pub fn contains_key_bytes(map: &HashMap<String, Vec<u8>>, suffix: &str) -> bool {
    with_internal_key(RUSTFS_INTERNAL_PREFIX, suffix, |k1| map.contains_key(k1))
        || with_internal_key(MINIO_INTERNAL_PREFIX, suffix, |k2| map.contains_key(k2))
}

pub fn remove_bytes(map: &mut HashMap<String, Vec<u8>>, suffix: &str) {
    with_internal_key(RUSTFS_INTERNAL_PREFIX, suffix, |k1| map.remove(k1));
    with_internal_key(MINIO_INTERNAL_PREFIX, suffix, |k2| map.remove(k2));
    if writes_canonical_case_twin(suffix) {
        map.remove(&minio_key(suffix));
    }
}

/// Strips an internal metadata prefix while preserving the suffix casing.
#[inline]
pub fn strip_internal_prefix_preserving_case(key: &str) -> Option<&str> {
    let bytes = key.as_bytes();
    if starts_with_rustfs_internal_prefix(bytes) {
        // The matched prefix is 18 ASCII bytes, so index 18 is always a UTF-8 char boundary.
        Some(&key[RUSTFS_INTERNAL_PREFIX.len()..])
    } else if starts_with_minio_internal_prefix(bytes) {
        // The matched prefix is 17 ASCII bytes, so index 17 is always a UTF-8 char boundary.
        Some(&key[MINIO_INTERNAL_PREFIX.len()..])
    } else {
        None
    }
}

/// Reads the bounded per-target delete-marker version map in one metadata scan.
/// The boolean is set when matching metadata is malformed or compatibility keys disagree.
pub fn target_delete_marker_versions(map: &HashMap<String, String>) -> (HashMap<String, String>, bool) {
    internal_versions_by_arn(map, SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX)
}

/// Reads the bounded per-target data-version ledger (the id each drifting
/// target assigned to this object version) in one metadata scan. Same
/// bounds and corruption reporting as [`target_delete_marker_versions`].
pub fn replication_target_versions(map: &HashMap<String, String>) -> (HashMap<String, String>, bool) {
    internal_versions_by_arn(map, SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX)
}

fn internal_versions_by_arn(map: &HashMap<String, String>, arn_prefix: &str) -> (HashMap<String, String>, bool) {
    const MAX_ENTRIES: usize = 1_000;
    const MAX_ARN_LEN: usize = 1_024;
    const MAX_VERSION_ID_LEN: usize = 1_024;

    let mut versions = BTreeMap::<String, Option<String>>::new();
    let mut corrupt = false;
    for (key, value) in map {
        let Some(suffix) = strip_internal_prefix_preserving_case(key) else {
            continue;
        };
        let Some(prefix) = suffix.get(..arn_prefix.len()) else {
            continue;
        };
        if !eq_slice_ignore_ascii_case(prefix.as_bytes(), arn_prefix.as_bytes()) {
            continue;
        }
        let arn = &suffix[arn_prefix.len()..];
        if !arn.starts_with("arn:") || arn.len() > MAX_ARN_LEN || value.is_empty() || value.len() > MAX_VERSION_ID_LEN {
            corrupt = true;
            continue;
        }
        match versions.entry(arn.to_string()) {
            std::collections::btree_map::Entry::Vacant(entry) => {
                entry.insert(Some(value.clone()));
            }
            std::collections::btree_map::Entry::Occupied(mut entry) => {
                if entry.get().as_deref() != Some(value.as_str()) {
                    entry.insert(None);
                    corrupt = true;
                }
            }
        }
    }

    // Apply the cap after collecting, never during. Capping mid-iteration made
    // the surviving subset depend on `HashMap` order, so two disks decoding the
    // same metadata could keep different entries and hash differently — turning
    // an over-cap object into a quorum failure instead of a reported corruption.
    // `BTreeMap` order is total, so truncating here is identical everywhere.
    if versions.len() > MAX_ENTRIES {
        corrupt = true;
        let retained = versions.keys().take(MAX_ENTRIES).cloned().collect::<Vec<_>>();
        versions.retain(|arn, _| retained.binary_search(arn).is_ok());
    }

    (
        versions
            .into_iter()
            .filter_map(|(arn, version_id)| version_id.map(|version_id| (arn, version_id)))
            .collect(),
        corrupt,
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn source_replication_bookkeeping_is_removed_under_every_key_spelling() {
        const ARN: &str = "arn:rustfs:replication::Target-1:bucket";
        let removed = [
            SUFFIX_REPLICATION_GENERATION.to_string(),
            SUFFIX_REPLICATION_STATUS.to_string(),
            SUFFIX_REPLICATION_TIMESTAMP.to_string(),
            SUFFIX_REPLICA_STATUS.to_string(),
            SUFFIX_REPLICA_TIMESTAMP.to_string(),
            format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{ARN}"),
            format!("{SUFFIX_REPLICATION_TARGET_BEFORE_WRITE_PREFIX}693a3d79-99d9-47ca-a8fa-b324da081ba7-{ARN}"),
            format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{ARN}"),
            format!("{SUFFIX_REPLICATION_EXPIRED_RETENTION_ARN_PREFIX}{ARN}"),
        ];
        let mut kept = HashMap::from([
            ("x-amz-meta-owner".to_string(), "source".to_string()),
            // A client may name its own metadata like an internal record.
            (
                format!("x-amz-meta-{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{ARN}"),
                "client".to_string(),
            ),
        ]);
        for suffix in [
            SUFFIX_COMPRESSION,
            SUFFIX_TAGGING_TIMESTAMP,
            SUFFIX_REPLICATION_PRESERVE_CIPHERTEXT,
        ] {
            insert_str(&mut kept, suffix, "kept".to_string());
        }

        let mut metadata = kept.clone();
        metadata.insert(crate::http::AMZ_BUCKET_REPLICATION_STATUS.to_string(), "COMPLETED".to_string());
        for suffix in &removed {
            insert_str(&mut metadata, suffix, "source".to_string());
            metadata.insert(format!("X-Minio-Internal-{suffix}"), "source".to_string());
            metadata.insert(format!("{RUSTFS_INTERNAL_PREFIX}{suffix}").to_ascii_uppercase(), "source".to_string());
        }
        assert!(metadata.len() >= kept.len() + 1 + removed.len() * 4);

        remove_source_replication_bookkeeping(&mut metadata);

        assert_eq!(metadata, kept);
    }

    #[test]
    fn test_is_internal_key() {
        assert!(is_internal_key("x-rustfs-internal-healing"));
        assert!(is_internal_key("x-rustfs-internal-purgestatus"));
        assert!(is_internal_key("X-RustFS-Internal-purgestatus"));
        assert!(is_internal_key("x-minio-internal-compression"));
        assert!(is_internal_key("x-minio-internal-replication-status"));
        assert!(is_internal_key("X-Minio-Internal-Compression"));
        assert!(!is_internal_key("x-amz-meta-custom"));
        assert!(!is_internal_key("content-type"));
        assert!(!is_internal_key("x-rustfs-meta-custom"));
    }

    #[test]
    fn small_and_large_map_lookup_preserves_exact_and_icase_precedence() {
        for pad_count in [0usize, 3, 12] {
            let mut map = HashMap::new();
            for idx in 0..pad_count {
                map.insert(format!("x-amz-meta-pad-{idx}"), "p".to_owned());
            }
            assert!(!contains_key_str(&map, SUFFIX_ACTUAL_SIZE));
            assert_eq!(get_str_ref(&map, SUFFIX_ACTUAL_SIZE), None);

            map.insert("X-Rustfs-Internal-Actual-Size".to_owned(), "icase".to_owned());
            assert!(contains_key_str(&map, SUFFIX_ACTUAL_SIZE));
            assert_eq!(get_str_ref(&map, SUFFIX_ACTUAL_SIZE), Some("icase"), "pad={pad_count}");

            map.insert("x-minio-internal-actual-size".to_owned(), "minio-exact".to_owned());
            assert_eq!(
                get_str_ref(&map, SUFFIX_ACTUAL_SIZE),
                Some("minio-exact"),
                "exact MinIO beats mixed-case alias: pad={pad_count}"
            );

            map.insert("x-rustfs-internal-actual-size".to_owned(), "rustfs-exact".to_owned());
            assert_eq!(
                get_str_ref(&map, SUFFIX_ACTUAL_SIZE),
                Some("rustfs-exact"),
                "exact RustFS beats MinIO and mixed-case alias: pad={pad_count}"
            );
        }
    }

    #[test]
    fn test_has_internal_suffix() {
        assert!(has_internal_suffix("x-rustfs-internal-purgestatus", SUFFIX_PURGESTATUS));
        assert!(has_internal_suffix("X-Minio-Internal-purgestatus", SUFFIX_PURGESTATUS));
        assert!(has_internal_suffix("x-minio-internal-compression", SUFFIX_COMPRESSION));
        assert!(has_internal_suffix("x-rustfs-internal-healing", SUFFIX_HEALING));
        assert!(has_internal_suffix("x-minio-internal-data-mov", SUFFIX_DATA_MOV));
        assert!(!has_internal_suffix("x-rustfs-internal-purgestatus", SUFFIX_HEALING));
        assert!(!has_internal_suffix("x-amz-meta-custom", SUFFIX_PURGESTATUS));
    }

    #[test]
    fn test_str_lookup_accepts_minio_metadata_case() {
        let mut metadata = HashMap::from([
            ("X-Minio-Internal-compression".to_string(), "klauspost/compress/s2".to_string()),
            ("X-Minio-Internal-actual-size".to_string(), "268435456".to_string()),
        ]);

        assert!(contains_key_str(&metadata, SUFFIX_COMPRESSION));
        assert_eq!(get_str(&metadata, SUFFIX_COMPRESSION).as_deref(), Some("klauspost/compress/s2"));
        assert_eq!(get_str(&metadata, SUFFIX_ACTUAL_SIZE).as_deref(), Some("268435456"));

        remove_str(&mut metadata, SUFFIX_COMPRESSION);
        assert!(!contains_key_str(&metadata, SUFFIX_COMPRESSION));
        assert!(!metadata.contains_key("X-Minio-Internal-compression"));
        assert!(contains_key_str(&metadata, SUFFIX_ACTUAL_SIZE));
    }

    #[test]
    fn insert_str_writes_both_internal_twins() {
        let mut metadata = HashMap::new();
        insert_str(&mut metadata, SUFFIX_COMPRESSION, "klauspost/compress/s2".to_string());
        insert_str(&mut metadata, SUFFIX_ACTUAL_SIZE, "307200".to_string());
        insert_str(&mut metadata, SUFFIX_TRANSITION_TIER, "tier-a".to_string());

        assert_eq!(metadata.len(), 6, "each suffix is written under both brands");
        assert_eq!(metadata["x-rustfs-internal-compression"], "klauspost/compress/s2");
        assert_eq!(metadata["x-rustfs-internal-actual-size"], "307200");
        assert_eq!(metadata["x-rustfs-internal-transition-tier"], "tier-a");
        assert_eq!(metadata["x-minio-internal-transition-tier"], "tier-a");

        // MinIO reads these two keys with an exact-case lookup; only an m-compatible
        // build claims MinIO can read what it wrote, so only it changes casing.
        let (compression, actual_size) = if cfg!(feature = "m-compatible") {
            ("X-Minio-Internal-compression", "X-Minio-Internal-actual-size")
        } else {
            ("x-minio-internal-compression", "x-minio-internal-actual-size")
        };
        assert_eq!(metadata.get(compression).map(String::as_str), Some("klauspost/compress/s2"));
        assert_eq!(metadata.get(actual_size).map(String::as_str), Some("307200"));

        assert_eq!(get_str(&metadata, SUFFIX_COMPRESSION).as_deref(), Some("klauspost/compress/s2"));
        assert_eq!(get_consistent_str(&metadata, SUFFIX_ACTUAL_SIZE), Some("307200"));
        remove_str(&mut metadata, SUFFIX_COMPRESSION);
        remove_str(&mut metadata, SUFFIX_ACTUAL_SIZE);
        assert_eq!(metadata.len(), 2, "removal clears both twins in either casing");
    }

    #[test]
    fn byte_valued_twins_follow_the_same_casing_and_are_removed_together() {
        let mut metadata = HashMap::new();
        insert_bytes(&mut metadata, SUFFIX_COMPRESSION, b"klauspost/compress/s2".to_vec());

        let minio_twin = if cfg!(feature = "m-compatible") {
            "X-Minio-Internal-compression"
        } else {
            "x-minio-internal-compression"
        };
        assert!(metadata.contains_key(minio_twin));
        assert_eq!(
            get_bytes(&metadata, SUFFIX_COMPRESSION).as_deref(),
            Some(b"klauspost/compress/s2".as_slice())
        );

        remove_bytes(&mut metadata, SUFFIX_COMPRESSION);
        assert!(metadata.is_empty());
    }

    #[test]
    fn test_str_prefers_rustfs_key_over_minio() {
        let metadata = HashMap::from([
            (internal_key_rustfs(SUFFIX_TRANSITION_TIER), "rustfs-tier".to_string()),
            (format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_TRANSITION_TIER}"), "minio-tier".to_string()),
        ]);

        assert_eq!(get_str(&metadata, SUFFIX_TRANSITION_TIER).as_deref(), Some("rustfs-tier"));
    }

    #[test]
    fn test_consistent_str_accepts_single_or_matching_values_and_rejects_conflicts() {
        let rustfs_key = internal_key_rustfs(SUFFIX_TRANSITION_TIER_DESTINATION_ID);
        let minio_key = format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_TRANSITION_TIER_DESTINATION_ID}");
        let mut metadata = HashMap::from([(rustfs_key, "identity-a".to_string())]);
        assert_eq!(get_consistent_str(&metadata, SUFFIX_TRANSITION_TIER_DESTINATION_ID), Some("identity-a"));

        metadata.insert(minio_key, "identity-a".to_string());
        assert_eq!(get_consistent_str(&metadata, SUFFIX_TRANSITION_TIER_DESTINATION_ID), Some("identity-a"));

        metadata.insert(
            format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_TRANSITION_TIER_DESTINATION_ID}"),
            "identity-b".to_string(),
        );
        assert_eq!(get_consistent_str(&metadata, SUFFIX_TRANSITION_TIER_DESTINATION_ID), None);
    }

    #[test]
    fn strict_consistent_str_distinguishes_absent_and_invalid_aliases() {
        let suffix = SUFFIX_TRANSITION_TIER_DESTINATION_ID;
        let mut metadata = HashMap::from([("x-amz-meta-transition-tier-destination-id".to_owned(), String::new())]);
        assert_eq!(try_get_consistent_str(&metadata, suffix), Ok(None));
        let minio_key = "X-Minio-Internal-Transition-Tier-Destination-Id".to_owned();
        metadata.insert(minio_key.clone(), String::new());
        assert_eq!(try_get_consistent_str(&metadata, suffix), Err(InconsistentMetadataAliases));
        metadata.insert(minio_key, "identity-a".to_owned());
        assert_eq!(try_get_consistent_str(&metadata, suffix), Ok(Some("identity-a")));
        metadata.insert(internal_key_rustfs(suffix), "identity-b".to_owned());
        assert_eq!(try_get_consistent_str(&metadata, suffix), Err(InconsistentMetadataAliases));
    }

    #[test]
    fn test_consistent_str_rejects_conflicting_mixed_case_aliases() {
        let metadata = HashMap::from([
            ("X-RustFS-Internal-transition-tier-destination-id".to_string(), "identity-a".to_string()),
            ("X-Minio-Internal-Transition-Tier-Destination-Id".to_string(), "identity-b".to_string()),
        ]);

        assert_eq!(get_consistent_str(&metadata, SUFFIX_TRANSITION_TIER_DESTINATION_ID), None);
    }

    #[test]
    fn test_consistent_bytes_accepts_single_or_matching_values_and_rejects_conflicts() {
        let rustfs_key = internal_key_rustfs(SUFFIX_TRANSITION_TIER_DESTINATION_ID);
        let minio_key = format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_TRANSITION_TIER_DESTINATION_ID}");
        let mut metadata = HashMap::from([(rustfs_key, b"identity-a".to_vec())]);
        assert_eq!(
            get_consistent_bytes(&metadata, SUFFIX_TRANSITION_TIER_DESTINATION_ID),
            Some(b"identity-a".as_slice())
        );

        metadata.insert(minio_key.clone(), b"identity-a".to_vec());
        assert_eq!(
            get_consistent_bytes(&metadata, SUFFIX_TRANSITION_TIER_DESTINATION_ID),
            Some(b"identity-a".as_slice())
        );

        metadata.insert(minio_key, b"identity-b".to_vec());
        assert_eq!(get_consistent_bytes(&metadata, SUFFIX_TRANSITION_TIER_DESTINATION_ID), None);
    }

    #[test]
    fn test_bytes_lookup_falls_back_to_minio_key() {
        let mut meta_sys =
            HashMap::from([(format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_TRANSITIONED_VERSION_ID}"), b"version-1".to_vec())]);

        assert!(contains_key_bytes(&meta_sys, SUFFIX_TRANSITIONED_VERSION_ID));
        assert_eq!(get_bytes(&meta_sys, SUFFIX_TRANSITIONED_VERSION_ID), Some(b"version-1".to_vec()));

        remove_bytes(&mut meta_sys, SUFFIX_TRANSITIONED_VERSION_ID);
        assert!(!contains_key_bytes(&meta_sys, SUFFIX_TRANSITIONED_VERSION_ID));
    }

    #[test]
    fn test_bytes_prefers_rustfs_key_over_minio() {
        let meta_sys = HashMap::from([
            (internal_key_rustfs(SUFFIX_TRANSITIONED_VERSION_ID), b"rustfs-version".to_vec()),
            (
                format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_TRANSITIONED_VERSION_ID}"),
                b"minio-version".to_vec(),
            ),
        ]);

        assert_eq!(get_bytes(&meta_sys, SUFFIX_TRANSITIONED_VERSION_ID), Some(b"rustfs-version".to_vec()));
    }

    // Reference implementations mirroring the original allocation-heavy logic, used to prove the
    // optimized helpers are behavior-preserving across a battery of inputs.
    fn is_internal_key_ref(key: &str) -> bool {
        let lower = key.to_lowercase();
        lower.starts_with(RUSTFS_INTERNAL_PREFIX) || lower.starts_with(MINIO_INTERNAL_PREFIX)
    }

    fn has_internal_suffix_ref(key: &str, suffix: &str) -> bool {
        let lower = key.to_lowercase();
        lower == format!("{RUSTFS_INTERNAL_PREFIX}{suffix}") || lower == format!("{MINIO_INTERNAL_PREFIX}{suffix}")
    }

    fn strip_internal_prefix_ref(key: &str) -> Option<String> {
        let lower = key.to_lowercase();
        lower
            .strip_prefix(RUSTFS_INTERNAL_PREFIX)
            .or_else(|| lower.strip_prefix(MINIO_INTERNAL_PREFIX))
            .map(|s| s.to_string())
    }

    #[test]
    fn test_classifiers_match_reference_impl() {
        let keys = [
            "x-rustfs-internal-inline-data",
            "X-RustFS-Internal-Inline-Data",
            "x-minio-internal-compression",
            "X-MINIO-INTERNAL-actual-size",
            "x-rustfs-internal-",
            "x-rustfs-internal-replication-reset-arn:aws:s3:::bucket",
            "x-rustfs-internal-Actual-Object-Size",
            "x-amz-meta-custom",
            "content-type",
            "not-internal",
            "",
            "X",
            "x-rustfs-interna",                          // one char short of the prefix
            "x-rustfs-internal-tier-free-mar\u{212A}er", // U+212A KELVIN SIGN lowercases to ASCII 'k'
        ];
        let suffixes = [
            SUFFIX_INLINE_DATA,
            SUFFIX_COMPRESSION,
            SUFFIX_ACTUAL_SIZE,
            SUFFIX_ACTUAL_OBJECT_SIZE_CAP,
            SUFFIX_PURGESTATUS,
            SUFFIX_TIER_FV_MARKER,
            "inline-data",
            "nonexistent",
            "",
        ];

        for key in keys {
            assert_eq!(is_internal_key(key), is_internal_key_ref(key), "is_internal_key mismatch for {key:?}");
            assert_eq!(
                strip_internal_prefix(key),
                strip_internal_prefix_ref(key),
                "strip_internal_prefix mismatch for {key:?}"
            );
            for suffix in suffixes {
                assert_eq!(
                    has_internal_suffix(key, suffix),
                    has_internal_suffix_ref(key, suffix),
                    "has_internal_suffix mismatch for key {key:?} suffix {suffix:?}"
                );
            }
        }
    }

    #[test]
    fn test_has_internal_suffix_kelvin_sign_equivalence() {
        // U+212A KELVIN SIGN Unicode-lowercases to ASCII 'k'. The optimized ASCII fast path must
        // fall back to full Unicode lowercasing for non-ASCII keys so it stays byte-for-byte
        // equivalent to the original `key.to_lowercase()` implementation.
        let key = "x-rustfs-internal-tier-free-mar\u{212A}er";
        assert!(has_internal_suffix(key, SUFFIX_TIER_FV_MARKER));
        assert_eq!(
            has_internal_suffix(key, SUFFIX_TIER_FV_MARKER),
            has_internal_suffix_ref(key, SUFFIX_TIER_FV_MARKER)
        );
        // A plain ASCII 'k' key still matches, and a non-matching suffix still fails.
        assert!(has_internal_suffix("x-rustfs-internal-tier-free-marker", SUFFIX_TIER_FV_MARKER));
        assert!(!has_internal_suffix(key, SUFFIX_COMPRESSION));
    }

    #[test]
    fn internal_suffix_prefix_preserves_dynamic_identifier_case() {
        assert_eq!(
            internal_key_strip_suffix_prefix(
                "X-Minio-Internal-Replication-Reset-arn:minio:replication::TenantA:bucket",
                SUFFIX_REPLICATION_RESET_ARN_PREFIX,
            )
            .as_deref(),
            Some("arn:minio:replication::TenantA:bucket")
        );
    }

    #[test]
    fn test_get_str_case_insensitive_fallback() {
        // Non-canonical mixed-case key must still be found via the case-insensitive scan.
        let metadata = HashMap::from([("X-RustFS-Internal-Compression".to_string(), "s2".to_string())]);
        assert_eq!(get_str(&metadata, SUFFIX_COMPRESSION).as_deref(), Some("s2"));
        assert!(contains_key_str(&metadata, SUFFIX_COMPRESSION));
    }

    #[test]
    fn test_get_bytes_no_case_insensitive_fallback() {
        // get_bytes only checks the two canonical keys (matching the original behavior): a
        // mixed-case key is not matched.
        let meta_sys = HashMap::from([("X-RustFS-Internal-Crc".to_string(), b"z".to_vec())]);
        assert_eq!(get_bytes(&meta_sys, SUFFIX_CRC), None);

        let meta_sys = HashMap::from([(internal_key_rustfs(SUFFIX_CRC), b"z".to_vec())]);
        assert_eq!(get_bytes(&meta_sys, SUFFIX_CRC), Some(b"z".to_vec()));
    }

    #[test]
    fn test_long_suffix_falls_back_to_heap_key() {
        // A suffix longer than the stack buffer must still round-trip via the heap fallback.
        let long_suffix = "x".repeat(INTERNAL_KEY_STACK_CAP);
        let mut meta_sys = HashMap::new();
        insert_bytes(&mut meta_sys, &long_suffix, b"payload".to_vec());

        assert!(contains_key_bytes(&meta_sys, &long_suffix));
        assert_eq!(get_bytes(&meta_sys, &long_suffix), Some(b"payload".to_vec()));
        remove_bytes(&mut meta_sys, &long_suffix);
        assert!(!contains_key_bytes(&meta_sys, &long_suffix));
    }

    const ODM_PROVENANCE_SUFFIXES: [&str; 5] = [
        SUFFIX_ODM_SOURCE,
        SUFFIX_ODM_SOURCE_ETAG,
        SUFFIX_ODM_SOURCE_LAST_MODIFIED,
        SUFFIX_ODM_SOURCE_VERSION_ID,
        SUFFIX_ODM_PULLED_AT,
    ];

    #[test]
    fn odm_provenance_suffixes_are_reserved_internal_keys_under_both_prefixes() {
        for suffix in ODM_PROVENANCE_SUFFIXES {
            for prefix in [RUSTFS_INTERNAL_PREFIX, MINIO_INTERNAL_PREFIX] {
                let key = format!("{prefix}{suffix}");
                assert!(is_internal_key(&key), "{key} must be an internal key");
                assert!(has_internal_suffix(&key, suffix), "{key} must match its own suffix");
                assert!(has_internal_suffix(&key.to_uppercase(), suffix), "{key} must match case-insensitively");
                assert_eq!(strip_internal_prefix(&key).as_deref(), Some(suffix));
            }
            assert!(
                !is_internal_key(&format!("x-amz-meta-{suffix}")),
                "{suffix} must not leak as user metadata"
            );
            assert!(suffix.starts_with("odm-"), "{suffix} must stay in the odm- namespace");
            assert!(
                suffix.bytes().all(|b| b.is_ascii_lowercase() || b == b'-'),
                "{suffix} must be lowercase-hyphenated"
            );
        }
        let distinct: std::collections::HashSet<&str> = ODM_PROVENANCE_SUFFIXES.into_iter().collect();
        assert_eq!(distinct.len(), ODM_PROVENANCE_SUFFIXES.len(), "provenance suffixes must be distinct");
    }

    #[test]
    fn odm_provenance_values_round_trip_under_both_prefixes() {
        let mut metadata = HashMap::new();
        insert_str(&mut metadata, SUFFIX_ODM_SOURCE, "s3:legacy-bucket".to_string());
        insert_str(&mut metadata, SUFFIX_ODM_SOURCE_ETAG, "0123456789abcdef0123456789abcdef-3".to_string());
        insert_str(&mut metadata, SUFFIX_ODM_SOURCE_LAST_MODIFIED, "2026-01-02T03:04:05Z".to_string());
        insert_str(&mut metadata, SUFFIX_ODM_SOURCE_VERSION_ID, String::new());
        insert_str(&mut metadata, SUFFIX_ODM_PULLED_AT, "2026-09-02T00:00:00Z".to_string());

        assert_eq!(
            metadata.len(),
            2 * ODM_PROVENANCE_SUFFIXES.len(),
            "every marker is written under both prefixes"
        );
        for suffix in ODM_PROVENANCE_SUFFIXES {
            assert!(metadata.contains_key(&internal_key_rustfs(suffix)), "missing RustFS key for {suffix}");
            assert!(
                metadata.contains_key(&format!("{MINIO_INTERNAL_PREFIX}{suffix}")),
                "missing MinIO key for {suffix}"
            );
            assert!(contains_key_str(&metadata, suffix));
        }
        assert_eq!(get_str(&metadata, SUFFIX_ODM_SOURCE).as_deref(), Some("s3:legacy-bucket"));
        assert_eq!(get_str(&metadata, SUFFIX_ODM_SOURCE_VERSION_ID).as_deref(), Some(""));
        assert_eq!(
            get_consistent_str(&metadata, SUFFIX_ODM_SOURCE_ETAG),
            Some("0123456789abcdef0123456789abcdef-3")
        );

        // A MinIO-only reader must still find the marker.
        let minio_only: HashMap<String, String> = metadata
            .iter()
            .filter(|(key, _)| starts_with_ignore_ascii_case(key, MINIO_INTERNAL_PREFIX))
            .map(|(key, value)| (key.clone(), value.clone()))
            .collect();
        assert_eq!(get_str(&minio_only, SUFFIX_ODM_PULLED_AT).as_deref(), Some("2026-09-02T00:00:00Z"));

        remove_str(&mut metadata, SUFFIX_ODM_SOURCE);
        assert!(!contains_key_str(&metadata, SUFFIX_ODM_SOURCE));
        assert!(contains_key_str(&metadata, SUFFIX_ODM_SOURCE_ETAG));
    }

    #[test]
    fn test_eq_slice_ignore_ascii_case_swar_exhaustive_and_boundaries() {
        for ab in 0u8..=u8::MAX {
            for bb in 0u8..=u8::MAX {
                let expected = ab.eq_ignore_ascii_case(&bb);
                let mut s8_a = [b'x'; 8];
                let mut s8_b = [b'X'; 8];
                s8_a[3] = ab;
                s8_b[3] = bb;
                assert_eq!(
                    eq_slice_ignore_ascii_case(&s8_a, &s8_b),
                    expected,
                    "u64 SWAR mismatch for ({ab:#04x}, {bb:#04x})"
                );

                let mut s4_a = [b'a'; 4];
                let mut s4_b = [b'A'; 4];
                s4_a[2] = ab;
                s4_b[2] = bb;
                assert_eq!(
                    eq_slice_ignore_ascii_case(&s4_a, &s4_b),
                    expected,
                    "u32 SWAR mismatch for ({ab:#04x}, {bb:#04x})"
                );
            }
        }

        for len in 0usize..=35 {
            let lower: Vec<u8> = (0..len)
                .map(|i| b'a' + u8::try_from(i % 26).expect("modulo fits in u8"))
                .collect();
            let upper: Vec<u8> = lower.iter().map(u8::to_ascii_uppercase).collect();
            assert!(eq_slice_ignore_ascii_case(&lower, &upper));
            for pos in 0..len {
                let mut mutated = upper.clone();
                mutated[pos] = b'@';
                let mut other = lower.clone();
                other[pos] = b'`';
                assert!(!eq_slice_ignore_ascii_case(&mutated, &other), "len={len} pos={pos}");
            }
        }
    }

    #[test]
    fn target_delete_marker_versions_preserve_arn_case_and_report_conflicts() {
        let arn = "arn:rustfs:replication::Target:Bucket";
        let suffix = format!("{SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX}{arn}");
        let mut metadata = HashMap::new();
        insert_str(&mut metadata, &suffix, "target-version".to_string());

        let (versions, corrupt) = target_delete_marker_versions(&metadata);
        assert_eq!(versions.get(arn).map(String::as_str), Some("target-version"));
        assert!(!corrupt);

        metadata.insert(format!("{MINIO_INTERNAL_PREFIX}{suffix}"), "other-version".to_string());
        let (versions, corrupt) = target_delete_marker_versions(&metadata);
        assert!(versions.is_empty());
        assert!(corrupt);
    }

    #[test]
    fn replication_target_versions_are_keyed_apart_from_delete_marker_versions() {
        let arn = "arn:rustfs:replication::target";
        let mut metadata = HashMap::new();
        insert_str(
            &mut metadata,
            &format!("{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{arn}"),
            "data-version".to_string(),
        );
        insert_str(
            &mut metadata,
            &format!("{SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX}{arn}"),
            "marker-version".to_string(),
        );

        let (data_versions, corrupt) = replication_target_versions(&metadata);
        assert!(!corrupt);
        assert_eq!(data_versions.get(arn).map(String::as_str), Some("data-version"));
        let (marker_versions, corrupt) = target_delete_marker_versions(&metadata);
        assert!(!corrupt);
        assert_eq!(marker_versions.get(arn).map(String::as_str), Some("marker-version"));

        metadata.insert(
            format!("{MINIO_INTERNAL_PREFIX}{SUFFIX_REPLICATION_TARGET_VERSION_ARN_PREFIX}{arn}"),
            "other-version".to_string(),
        );
        let (data_versions, corrupt) = replication_target_versions(&metadata);
        assert!(data_versions.is_empty());
        assert!(corrupt);
    }

    #[test]
    fn target_delete_marker_versions_bound_distinct_entries_during_scan() {
        let metadata = (0..=1_000)
            .map(|index| {
                (
                    format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX}arn:target:{index:04}"),
                    format!("version-{index}"),
                )
            })
            .collect();

        let (versions, corrupt) = target_delete_marker_versions(&metadata);

        assert_eq!(versions.len(), 1_000);
        assert!(corrupt);
    }
    #[test]
    fn target_delete_marker_versions_cap_is_deterministic_across_decodes() {
        // Two decodes of the same oversized metadata must agree, or the two disks
        // holding it hash differently and the object loses quorum instead of
        // reporting corruption.
        let mut metadata = HashMap::new();
        for index in 0..1_050 {
            metadata.insert(
                format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX}arn:target:{index:05}"),
                format!("version-{index}"),
            );
        }

        let (first, first_corrupt) = target_delete_marker_versions(&metadata);
        let (second, second_corrupt) = target_delete_marker_versions(&metadata);

        assert!(first_corrupt, "exceeding the cap must be reported as corrupt");
        assert_eq!(first_corrupt, second_corrupt);
        assert_eq!(first, second, "the retained subset must not depend on map iteration order");
        assert_eq!(first.len(), 1_000);
    }
}
