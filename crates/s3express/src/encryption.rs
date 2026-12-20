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

//! Directory bucket SSE-S3 / SSE-KMS lifetime key binding, immutable segment encryption identity,
//! unique per-attempt nonce/key derivation, and authorization-gated decrypt cache.

use crate::ExpressError;
use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use parking_lot::RwLock;
use rand::Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use uuid::Uuid;
use zeroize::Zeroize;

/// Supported server-side encryption algorithms on S3 Express One Zone directory buckets.
/// Note: SSE-C and DSSE-KMS are explicitly rejected per AWS S3 Express specification.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum DirectorySseAlgorithm {
    Aes256,
    AwsKms,
}

impl DirectorySseAlgorithm {
    pub fn parse_header(raw: &str) -> Result<Self, ExpressError> {
        match raw.trim() {
            "AES256" => Ok(Self::Aes256),
            "aws:kms" => Ok(Self::AwsKms),
            "aws:kms:dsse" => Err(ExpressError::InvalidRequest(
                "DSSE-KMS (aws:kms:dsse) is not supported for directory buckets".into(),
            )),
            other => Err(ExpressError::InvalidArgument(format!(
                "Unsupported x-amz-server-side-encryption '{other}' for directory buckets"
            ))),
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Aes256 => "AES256",
            Self::AwsKms => "aws:kms",
        }
    }
}

/// Bucket-level encryption configuration for a directory bucket instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryBucketEncryptionConfig {
    pub algorithm: DirectorySseAlgorithm,
    /// Canonical customer-managed symmetric KMS key ID or ARN (never an alias or `aws/s3`).
    pub kms_master_key_id: Option<String>,
    /// Always true for SSE-KMS on directory buckets.
    pub bucket_key_enabled: bool,
    /// Config version monotonic counter.
    pub version: u64,
}

impl Default for DirectoryBucketEncryptionConfig {
    fn default() -> Self {
        Self {
            algorithm: DirectorySseAlgorithm::Aes256,
            kms_master_key_id: None,
            bucket_key_enabled: false,
            version: 0,
        }
    }
}

/// Validate a customer-managed KMS key identifier for directory buckets:
/// - Rejects `aws/s3` managed key
/// - Rejects KMS aliases (`alias/...` or `:alias/...`)
/// - Normalizes whitespace and ensures non-empty canonical key ID or key ARN
pub fn validate_directory_kms_key_id(raw: &str) -> Result<String, ExpressError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(ExpressError::InvalidArgument(
            "KMSMasterKeyID must be specified for aws:kms on directory buckets".into(),
        ));
    }
    let lower = trimmed.to_ascii_lowercase();
    if lower == "aws/s3" || lower.ends_with(":alias/aws/s3") || lower.starts_with("alias/") || lower.contains(":alias/") {
        return Err(ExpressError::InvalidArgument(
            "Directory buckets require a customer-managed symmetric KMS key ID or ARN; aliases and aws/s3 are not supported"
                .into(),
        ));
    }
    Ok(trimmed.to_owned())
}

/// Validate a bucket encryption update against the bucket instance's lifetime-immutable KMS key binding.
///
/// Per AWS S3 Express rules:
/// - Once an instance binds to a KMS key `K`, that binding survives `DeleteBucketEncryption`.
/// - Re-enabling SSE-KMS later MUST use the exact same key `K`; attempting to bind `K2 != K` is rejected.
pub fn validate_bucket_encryption_update(
    bound_kms_key: Option<&str>,
    requested: &DirectoryBucketEncryptionConfig,
) -> Result<Option<String>, ExpressError> {
    match requested.algorithm {
        DirectorySseAlgorithm::Aes256 => {
            if requested.kms_master_key_id.is_some() {
                return Err(ExpressError::InvalidArgument(
                    "KMSMasterKeyID cannot be set when SSEAlgorithm is AES256".into(),
                ));
            }
            Ok(bound_kms_key.map(ToOwned::to_owned))
        }
        DirectorySseAlgorithm::AwsKms => {
            if !requested.bucket_key_enabled {
                return Err(ExpressError::InvalidArgument(
                    "BucketKeyEnabled must be true for aws:kms on directory buckets".into(),
                ));
            }
            let raw_key = requested.kms_master_key_id.as_deref().ok_or_else(|| {
                ExpressError::InvalidArgument("KMSMasterKeyID is required for aws:kms on directory buckets".into())
            })?;
            let canonical = validate_directory_kms_key_id(raw_key)?;
            if let Some(existing) = bound_kms_key
                && existing != canonical
            {
                return Err(ExpressError::InvalidRequest(format!(
                    "Directory bucket instance is permanently bound to KMS key '{existing}' and cannot be changed to '{canonical}'"
                )));
            }
            Ok(Some(canonical))
        }
    }
}

/// Validate per-object / per-MPU / CopyObject encryption headers against bucket encryption config,
/// lifetime-bound KMS key, and active session encryption parameters.
pub fn resolve_and_validate_write_encryption(
    bucket_encryption: &DirectoryBucketEncryptionConfig,
    lifetime_bound_kms_key: Option<&str>,
    session_encryption: Option<&crate::session::SessionEncryptionSpec>,
    requested_sse: Option<DirectorySseAlgorithm>,
    requested_kms_key_id: Option<&str>,
    requested_bucket_key: Option<bool>,
) -> Result<(DirectorySseAlgorithm, Option<String>, bool), ExpressError> {
    if requested_sse == Some(DirectorySseAlgorithm::Aes256) && requested_kms_key_id.is_some() {
        return Err(ExpressError::InvalidArgument(
            "x-amz-server-side-encryption-aws-kms-key-id cannot be specified with AES256".into(),
        ));
    }

    let eff_alg = requested_sse.unwrap_or(bucket_encryption.algorithm);
    let eff_kms = match eff_alg {
        DirectorySseAlgorithm::Aes256 => {
            if requested_kms_key_id.is_some() {
                return Err(ExpressError::InvalidArgument(
                    "x-amz-server-side-encryption-aws-kms-key-id cannot be specified with AES256".into(),
                ));
            }
            None
        }
        DirectorySseAlgorithm::AwsKms => {
            let validated_req = requested_kms_key_id.map(validate_directory_kms_key_id).transpose()?;
            let bound = lifetime_bound_kms_key.or(bucket_encryption.kms_master_key_id.as_deref());
            match (validated_req, bound) {
                (Some(req_k), Some(b_k)) if req_k != b_k => {
                    return Err(ExpressError::EncryptionTypeMismatch(format!(
                        "Requested KMS key '{req_k}' does not match directory bucket's bound KMS key '{b_k}'"
                    )));
                }
                (Some(req_k), Some(_)) => Some(req_k),
                (Some(_), None) => {
                    return Err(ExpressError::EncryptionTypeMismatch(
                        "Cannot specify aws:kms on a directory bucket without a configured KMS key".into(),
                    ));
                }
                (None, Some(b_k)) => Some(b_k.to_owned()),
                (None, None) => {
                    return Err(ExpressError::InvalidArgument(
                        "KMSMasterKeyID is required for aws:kms on directory buckets".into(),
                    ));
                }
            }
        }
    };

    if eff_alg == DirectorySseAlgorithm::AwsKms && requested_bucket_key == Some(false) {
        return Err(ExpressError::InvalidArgument(
            "BucketKeyEnabled cannot be false for aws:kms on directory buckets".into(),
        ));
    }
    let eff_bkey = match eff_alg {
        DirectorySseAlgorithm::AwsKms => true,
        DirectorySseAlgorithm::Aes256 => requested_bucket_key.unwrap_or(false),
    };

    // Enforce session-bound encryption consistency when request carries an Express session
    if let Some(sess_enc) = session_encryption {
        if let Some(ref sess_alg_str) = sess_enc.server_side_encryption
            && let Ok(sess_alg) = DirectorySseAlgorithm::parse_header(sess_alg_str)
            && eff_alg != sess_alg
        {
            return Err(ExpressError::EncryptionTypeMismatch(
                "Request encryption algorithm conflicts with S3 Express session encryption".into(),
            ));
        }
        if let (Some(req_k), Some(sess_k)) = (eff_kms.as_deref(), sess_enc.kms_key_id.as_deref())
            && req_k != sess_k
        {
            return Err(ExpressError::EncryptionTypeMismatch(
                "Request KMS key ID conflicts with S3 Express session KMS key ID".into(),
            ));
        }
    }

    Ok((eff_alg, eff_kms, eff_bkey))
}

/// Immutable per-segment encryption identity decoupled from public object key name so
/// zero-copy `RenameObject` and `AppendObject` never invalidate ciphertext or AAD!
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct DirectoryEncryptionIdentity {
    pub bucket_instance_id: Uuid,
    pub object_id: Uuid,
    pub segment_id: u32,
    pub attempt_id: Uuid,
    pub format_version: u8,
}

impl DirectoryEncryptionIdentity {
    pub const FORMAT_V1: u8 = 1;
    pub const FORMAT_WRAPPED: u8 = 2;

    #[must_use]
    pub fn aad_bytes(&self) -> Vec<u8> {
        format!(
            "rustfs-dir-enc-v{}:{}:{}:{}:{}",
            self.format_version, self.bucket_instance_id, self.object_id, self.segment_id, self.attempt_id
        )
        .into_bytes()
    }
}

/// The provider is part of the on-disk format. Never try a different provider on unwrap failure.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub enum WrappedSegmentKey {
    Local(Vec<u8>),
    Kms(Vec<u8>),
}

/// Stored metadata for an encrypted directory object/segment.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryObjectEncryptionMeta {
    pub algorithm: DirectorySseAlgorithm,
    pub kms_key_id: Option<String>,
    pub bucket_key_enabled: bool,
    pub format_version: u8,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub wrapped_key: Option<WrappedSegmentKey>,
    pub nonce: [u8; NONCE_LEN],
}

/// Cache key isolating decrypted bucket data keys by caller authorization scope.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub struct DecryptCacheKey {
    pub principal: String,
    pub bucket_instance_id: Uuid,
    pub kms_key_id: String,
    pub policy_epoch: u64,
    pub key_version: u64,
}

impl Drop for CachedKeyMaterial {
    fn drop(&mut self) {
        self.key.zeroize();
    }
}

#[derive(Clone)]
struct CachedKeyMaterial {
    key: [u8; 32],
    expires_at_unix: i64,
}

/// Maximum cached decrypted bucket keys before eviction.
const MAX_DECRYPT_CACHE_ENTRIES: usize = 4096;

/// Encryption & authorization-gated decrypt cache for directory buckets.
pub struct DirectoryEncryptionEngine {
    master_s3_key: [u8; 32],
    decrypt_cache: RwLock<HashMap<DecryptCacheKey, CachedKeyMaterial>>,
    disabled_kms_keys: RwLock<HashMap<String, bool>>,
    kms_key_versions: RwLock<HashMap<String, u64>>,
}

impl Drop for DirectoryEncryptionEngine {
    fn drop(&mut self) {
        self.master_s3_key.zeroize();
    }
}

impl DirectoryEncryptionEngine {
    #[must_use]
    pub fn new(master_s3_key: [u8; 32]) -> Self {
        Self {
            master_s3_key,
            decrypt_cache: RwLock::new(HashMap::new()),
            disabled_kms_keys: RwLock::new(HashMap::new()),
            kms_key_versions: RwLock::new(HashMap::new()),
        }
    }

    /// Mark a KMS key disabled/enabled (used for testing key disablement & revocation).
    pub fn set_kms_key_disabled(&self, kms_key_id: &str, disabled: bool) {
        self.disabled_kms_keys.write().insert(kms_key_id.to_owned(), disabled);
        if disabled {
            self.decrypt_cache.write().retain(|k, _| k.kms_key_id != kms_key_id);
        }
    }

    /// Rotate KMS key version and evict older decrypt cache entries.
    pub fn rotate_kms_key_version(&self, kms_key_id: &str) -> u64 {
        let mut versions = self.kms_key_versions.write();
        let next = versions.get(kms_key_id).copied().unwrap_or(1).saturating_add(1);
        versions.insert(kms_key_id.to_owned(), next);
        self.decrypt_cache
            .write()
            .retain(|k, _| k.kms_key_id != kms_key_id || k.key_version >= next);
        next
    }

    /// Invalidate all decrypt cache entries for a principal or bucket instance on policy/revocation change.
    pub fn invalidate_cache_for_principal(&self, principal: &str) {
        self.decrypt_cache.write().retain(|k, _| k.principal != principal);
    }

    pub fn invalidate_cache_for_bucket(&self, bucket_instance_id: Uuid) {
        self.decrypt_cache
            .write()
            .retain(|k, _| k.bucket_instance_id != bucket_instance_id);
    }

    /// Derive a bucket-scoped wrapping key for SSE-KMS (or SSE-S3 master-derived bucket key).
    fn derive_bucket_key(
        &self,
        bucket_instance_id: Uuid,
        algorithm: DirectorySseAlgorithm,
        kms_key_id: Option<&str>,
    ) -> Result<[u8; 32], ExpressError> {
        if let Some(kid) = kms_key_id
            && self.disabled_kms_keys.read().get(kid).copied().unwrap_or(false)
        {
            return Err(ExpressError::AccessDenied(format!("KMS key '{kid}' is disabled or unavailable")));
        }
        let mut hasher = Sha256::new();
        hasher.update(b"rustfs-dir-bkt-key-v1:");
        hasher.update(self.master_s3_key);
        hasher.update(algorithm.as_str().as_bytes());
        if let Some(kid) = kms_key_id {
            hasher.update(b":kms:");
            hasher.update(kid.as_bytes());
        }
        hasher.update(bucket_instance_id.as_bytes());
        Ok(hasher.finalize().into())
    }

    /// Derive a unique per-attempt 256-bit segment key from a bucket-scoped key material.
    fn derive_segment_key_from_bucket_key(bucket_key: &[u8; 32], identity: &DirectoryEncryptionIdentity) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rustfs-dir-seg-key-v2:");
        hasher.update(bucket_key);
        hasher.update(identity.bucket_instance_id.as_bytes());
        hasher.update(identity.object_id.as_bytes());
        hasher.update(identity.segment_id.to_be_bytes());
        hasher.update(identity.attempt_id.as_bytes());
        hasher.finalize().into()
    }

    /// Seal a segment payload with unique random nonce and immutable `DirectoryEncryptionIdentity` AAD.
    pub fn seal_segment(
        &self,
        identity: &DirectoryEncryptionIdentity,
        algorithm: DirectorySseAlgorithm,
        kms_key_id: Option<&str>,
        bucket_key_enabled: bool,
        plaintext: &[u8],
    ) -> Result<(Vec<u8>, DirectoryObjectEncryptionMeta), ExpressError> {
        self.seal_segment_owned(identity, algorithm, kms_key_id, bucket_key_enabled, plaintext.to_vec())
    }

    /// Physical length of one sealed segment. Its nonce is stored in the metadata.
    #[must_use]
    pub fn sealed_segment_len(plaintext_len: u64) -> Option<u64> {
        plaintext_len.checked_add(AES_256_GCM.tag_len() as u64)
    }

    /// Seal a request buffer in place when the writer no longer needs the plaintext.
    pub fn seal_segment_owned(
        &self,
        identity: &DirectoryEncryptionIdentity,
        algorithm: DirectorySseAlgorithm,
        kms_key_id: Option<&str>,
        bucket_key_enabled: bool,
        mut buf: Vec<u8>,
    ) -> Result<(Vec<u8>, DirectoryObjectEncryptionMeta), ExpressError> {
        let mut bucket_key = self.derive_bucket_key(identity.bucket_instance_id, algorithm, kms_key_id)?;
        let mut key_bytes = Self::derive_segment_key_from_bucket_key(&bucket_key, identity);
        bucket_key.zeroize();
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rand::rng().fill_bytes(&mut nonce_bytes);

        let unbound = UnboundKey::new(&AES_256_GCM, &key_bytes)
            .map_err(|_| ExpressError::InternalError("Failed to initialize AES-256-GCM key".into()))?;
        key_bytes.zeroize();
        let key = LessSafeKey::new(unbound);
        let aad_bytes = identity.aad_bytes();
        buf.try_reserve(AES_256_GCM.tag_len())
            .map_err(|_| ExpressError::ServiceUnavailable("Insufficient space for segment tag".into()))?;
        key.seal_in_place_append_tag(Nonce::assume_unique_for_key(nonce_bytes), Aad::from(&aad_bytes), &mut buf)
            .map_err(|_| ExpressError::InternalError("Segment encryption failed".into()))?;

        Ok((
            buf,
            DirectoryObjectEncryptionMeta {
                algorithm,
                kms_key_id: kms_key_id.map(ToOwned::to_owned),
                bucket_key_enabled,
                format_version: identity.format_version,
                wrapped_key: None,
                nonce: nonce_bytes,
            },
        ))
    }

    /// Open an encrypted segment AFTER verifying caller authorization scope and KMS key state.
    pub fn open_segment(
        &self,
        identity: &DirectoryEncryptionIdentity,
        meta: &DirectoryObjectEncryptionMeta,
        principal: &str,
        policy_epoch: u64,
        now_unix: i64,
        ciphertext: &[u8],
    ) -> Result<Vec<u8>, ExpressError> {
        self.open_segment_owned(identity, meta, principal, policy_epoch, now_unix, ciphertext.to_vec())
    }

    /// Consume the ciphertext allocation and return the authenticated plaintext in place.
    pub fn open_segment_owned(
        &self,
        identity: &DirectoryEncryptionIdentity,
        meta: &DirectoryObjectEncryptionMeta,
        principal: &str,
        policy_epoch: u64,
        now_unix: i64,
        mut buf: Vec<u8>,
    ) -> Result<Vec<u8>, ExpressError> {
        let mut bucket_key = if meta.algorithm == DirectorySseAlgorithm::AwsKms {
            let kid = meta
                .kms_key_id
                .as_deref()
                .ok_or_else(|| ExpressError::InternalError("Encrypted SSE-KMS segment missing kms_key_id".into()))?;
            if self.disabled_kms_keys.read().get(kid).copied().unwrap_or(false) {
                return Err(ExpressError::AccessDenied(format!("KMS key '{kid}' is disabled")));
            }
            let key_version = self.kms_key_versions.read().get(kid).copied().unwrap_or(1);
            let cache_key = DecryptCacheKey {
                principal: principal.to_owned(),
                bucket_instance_id: identity.bucket_instance_id,
                kms_key_id: kid.to_owned(),
                policy_epoch,
                key_version,
            };
            // Fast read-lock lookup before taking write lock on miss
            if let Some(cached) = self.decrypt_cache.read().get(&cache_key)
                && now_unix < cached.expires_at_unix
            {
                cached.key
            } else {
                let derived = self.derive_bucket_key(identity.bucket_instance_id, meta.algorithm, Some(kid))?;
                let mut cache = self.decrypt_cache.write();
                if cache.len() >= MAX_DECRYPT_CACHE_ENTRIES {
                    cache.retain(|_, v| now_unix < v.expires_at_unix);
                    if cache.len() >= MAX_DECRYPT_CACHE_ENTRIES {
                        cache.clear();
                    }
                }
                cache.insert(
                    cache_key,
                    CachedKeyMaterial {
                        key: derived,
                        expires_at_unix: now_unix.saturating_add(300),
                    },
                );
                derived
            }
        } else {
            self.derive_bucket_key(identity.bucket_instance_id, meta.algorithm, None)?
        };

        let mut key_bytes = Self::derive_segment_key_from_bucket_key(&bucket_key, identity);
        bucket_key.zeroize();
        let unbound = UnboundKey::new(&AES_256_GCM, &key_bytes)
            .map_err(|_| ExpressError::InternalError("Failed to init decrypt key".into()))?;
        key_bytes.zeroize();
        let key = LessSafeKey::new(unbound);
        let aad_bytes = identity.aad_bytes();
        let plain = key
            .open_in_place(Nonce::assume_unique_for_key(meta.nonce), Aad::from(&aad_bytes), &mut buf)
            .map_err(|_| ExpressError::InternalError("Segment decryption integrity check failed".into()))?;
        let len = plain.len();
        buf.truncate(len);
        Ok(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kms_binding_survives_delete_and_blocks_rebind() {
        let cfg1 = DirectoryBucketEncryptionConfig {
            algorithm: DirectorySseAlgorithm::AwsKms,
            kms_master_key_id: Some("arn:aws:kms:us-east-1:123456789012:key/11111111-1111-1111-1111-111111111111".into()),
            bucket_key_enabled: true,
            version: 1,
        };
        let bound = validate_bucket_encryption_update(None, &cfg1).unwrap();
        assert!(bound.is_some());

        // Switching back to AES256 (DeleteBucketEncryption) preserves bound key
        let aes = DirectoryBucketEncryptionConfig::default();
        let still_bound = validate_bucket_encryption_update(bound.as_deref(), &aes).unwrap();
        assert_eq!(still_bound, bound);

        // Attempting to bind a different KMS key is rejected
        let cfg2 = DirectoryBucketEncryptionConfig {
            algorithm: DirectorySseAlgorithm::AwsKms,
            kms_master_key_id: Some("arn:aws:kms:us-east-1:123456789012:key/22222222-2222-2222-2222-222222222222".into()),
            bucket_key_enabled: true,
            version: 2,
        };
        assert!(validate_bucket_encryption_update(still_bound.as_deref(), &cfg2).is_err());

        // Aliases & aws/s3 rejected
        assert!(validate_directory_kms_key_id("alias/my-key").is_err());
        assert!(validate_directory_kms_key_id("aws/s3").is_err());
    }

    #[test]
    fn segment_encryption_survives_rename_and_rejects_disabled_kms_key() {
        let eng = DirectoryEncryptionEngine::new([7u8; 32]);
        let id = DirectoryEncryptionIdentity {
            bucket_instance_id: Uuid::new_v4(),
            object_id: Uuid::new_v4(),
            segment_id: 0,
            attempt_id: Uuid::new_v4(),
            format_version: DirectoryEncryptionIdentity::FORMAT_V1,
        };
        let kid = "11111111-1111-1111-1111-111111111111";
        let (ct, meta) = eng
            .seal_segment(&id, DirectorySseAlgorithm::AwsKms, Some(kid), true, b"secret-payload")
            .unwrap();
        let pt = eng.open_segment(&id, &meta, "alice", 1, 1000, &ct).unwrap();
        assert_eq!(pt, b"secret-payload");

        // Disabling the KMS key immediately blocks decryption (even if previously cached)
        eng.set_kms_key_disabled(kid, true);
        assert!(eng.open_segment(&id, &meta, "alice", 1, 1001, &ct).is_err());
    }

    #[test]
    fn omitted_request_sse_header_still_enforces_session_bound_encryption_algorithm() {
        let aes_bucket = DirectoryBucketEncryptionConfig::default();
        let kms_session = crate::session::SessionEncryptionSpec {
            server_side_encryption: Some("aws:kms".into()),
            kms_key_id: Some("arn:aws:kms:us-east-1:123456789012:key/11111111-1111-1111-1111-111111111111".into()),
            kms_context: None,
            bucket_key_enabled: Some(true),
        };
        assert!(matches!(
            resolve_and_validate_write_encryption(&aes_bucket, None, Some(&kms_session), None, None, None),
            Err(ExpressError::EncryptionTypeMismatch(_))
        ));
    }
}
