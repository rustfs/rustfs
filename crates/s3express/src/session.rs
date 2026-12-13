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

//! Versioned AES-256-GCM sealed S3 Express One Zone session credentials (`CreateSession`),
//! rotating signing key ring, hot in-memory verification cache, and cluster-wide monotonic
//! revocation watermark with fail-closed freshness admission.

use crate::{
    ExpressError,
    ops_matrix::{TARGET_ZONAL_OPS, is_allowed_in_read_only_session},
};
use aws_lc_rs::aead::{AES_256_GCM, Aad, LessSafeKey, NONCE_LEN, Nonce, UnboundKey};
use base64_simd::URL_SAFE_NO_PAD;
use parking_lot::RwLock;
use rand::Rng;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::fmt;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};
use uuid::Uuid;
use zeroize::Zeroize;

/// Sealed token format version 1. Unknown versions fail closed.
pub const SEALED_TOKEN_VERSION_V1: u8 = 1;
/// Default S3 Express session TTL: 5 minutes (300 seconds).
pub const DEFAULT_SESSION_TTL_SECS: i64 = 300;
/// Maximum allowed raw sealed token byte length to prevent unbounded allocations.
pub const MAX_SEALED_TOKEN_BYTES: usize = 8192;
/// Maximum cached verified tokens before eviction.
const MAX_VERIFY_CACHE_ENTRIES: usize = 16_384;

/// Session permission mode issued by `CreateSession`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum SessionMode {
    ReadOnly,
    ReadWrite,
}

impl SessionMode {
    pub fn parse_header(raw: &str) -> Result<Self, ExpressError> {
        match raw.trim() {
            "ReadOnly" => Ok(Self::ReadOnly),
            "ReadWrite" => Ok(Self::ReadWrite),
            other => Err(ExpressError::InvalidArgument(format!(
                "Invalid x-amz-create-session-mode '{other}'; expected ReadOnly or ReadWrite"
            ))),
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "ReadOnly",
            Self::ReadWrite => "ReadWrite",
        }
    }

    /// Verify that `op_name` is permitted under this session mode.
    /// Session tokens are STRICTLY restricted to zonal data-plane operations (never regional control-plane ops
    /// and never `CreateSession`).
    pub fn check_operation(self, op_name: &str) -> Result<(), ExpressError> {
        if !TARGET_ZONAL_OPS.contains(&op_name) || op_name == "CreateSession" {
            return Err(ExpressError::AccessDenied(format!(
                "Operation '{op_name}' cannot be authenticated with an S3 Express session token"
            )));
        }
        match self {
            Self::ReadWrite => Ok(()),
            Self::ReadOnly => {
                if is_allowed_in_read_only_session(op_name) {
                    Ok(())
                } else {
                    Err(ExpressError::AccessDenied(format!(
                        "Operation '{op_name}' is not allowed with a ReadOnly S3 Express session"
                    )))
                }
            }
        }
    }
}

/// Session-level encryption parameters bound into the sealed token.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct SessionEncryptionSpec {
    pub server_side_encryption: Option<String>,
    pub kms_key_id: Option<String>,
    pub kms_context: Option<String>,
    pub bucket_key_enabled: Option<bool>,
}

/// Authenticated Associated Data scope binding the sealed token cryptographically to the cluster,
/// account, region, bucket instance, AZ, and access point alias (or direct bucket).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SealedTokenAad {
    pub cluster_id: Uuid,
    pub account_id: String,
    pub region: String,
    pub bucket_instance_id: Uuid,
    pub zone_id: String,
    pub access_point_alias: Option<String>,
}

impl SealedTokenAad {
    fn to_bytes(&self) -> Vec<u8> {
        format!(
            "rustfs-s3express-v{}:{}:{}:{}:{}:{}:{}",
            SEALED_TOKEN_VERSION_V1,
            self.cluster_id,
            self.account_id,
            self.region,
            self.bucket_instance_id,
            self.zone_id,
            self.access_point_alias.as_deref().unwrap_or("")
        )
        .into_bytes()
    }
}

/// Internal plaintext payload encrypted inside the AES-256-GCM sealed session token.
#[derive(Clone, Serialize, Deserialize)]
pub struct SealedSessionPayload {
    pub version: u8,
    pub key_id: u32,
    pub temp_access_key_id: String,
    pub temp_secret_access_key: String,
    pub parent_principal: String,
    /// Optional parent IAM username when issued for a service account or STS session,
    /// so revoking the parent IAM user also immediately revokes child sessions.
    #[serde(default)]
    pub parent_user: Option<String>,
    pub parent_is_root: bool,
    pub account_id: String,
    pub region: String,
    pub bucket_instance_id: Uuid,
    pub bucket_name: String,
    pub zone_id: String,
    pub access_point_alias: Option<String>,
    pub scope_version: u64,
    pub mode: SessionMode,
    pub encryption: SessionEncryptionSpec,
    pub policy_epoch: u64,
    pub revocation_epoch: u64,
    pub issued_at_unix: i64,
    pub expires_at_unix: i64,
}

impl fmt::Debug for SealedSessionPayload {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("SealedSessionPayload")
            .field("version", &self.version)
            .field("key_id", &self.key_id)
            .field("temp_access_key_id", &self.temp_access_key_id)
            .field("temp_secret_access_key", &"<REDACTED>")
            .field("parent_principal", &self.parent_principal)
            .field("bucket_name", &self.bucket_name)
            .field("bucket_instance_id", &self.bucket_instance_id)
            .field("zone_id", &self.zone_id)
            .field("access_point_alias", &self.access_point_alias)
            .field("mode", &self.mode)
            .field("policy_epoch", &self.policy_epoch)
            .field("revocation_epoch", &self.revocation_epoch)
            .field("expires_at_unix", &self.expires_at_unix)
            .finish()
    }
}

impl Drop for SealedSessionPayload {
    fn drop(&mut self) {
        self.temp_secret_access_key.zeroize();
    }
}

/// Public response returned by `CreateSession`. Secret fields are redacted in `Debug`.
#[derive(Clone)]
pub struct IssuedSession {
    pub access_key_id: String,
    pub secret_access_key: String,
    pub session_token: String,
    pub expiration_unix: i64,
    pub mode: SessionMode,
    pub encryption: SessionEncryptionSpec,
}

impl fmt::Debug for IssuedSession {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("IssuedSession")
            .field("access_key_id", &self.access_key_id)
            .field("secret_access_key", &"<REDACTED>")
            .field("session_token", &"<REDACTED>")
            .field("expiration_unix", &self.expiration_unix)
            .field("mode", &self.mode)
            .finish()
    }
}

/// Parameters required to issue a new sealed S3 Express session.
#[derive(Debug, Clone)]
pub struct IssueSessionRequest {
    pub parent_principal: String,
    pub parent_user: Option<String>,
    pub parent_is_root: bool,
    pub parent_expiration_unix: Option<i64>,
    pub account_id: String,
    pub region: String,
    pub bucket_name: String,
    pub bucket_instance_id: Uuid,
    pub zone_id: String,
    pub access_point_alias: Option<String>,
    pub scope_version: u64,
    pub mode: SessionMode,
    pub encryption: SessionEncryptionSpec,
    pub policy_epoch: u64,
    pub now_unix: i64,
    pub ttl_secs: Option<i64>,
}

/// Rotating symmetric sealing key entry.
#[derive(Clone)]
struct SealingKeyEntry {
    key_id: u32,
    raw_key: [u8; 32],
    /// Grace window expiration after rotation; `None` while active.
    verify_until_unix: Option<i64>,
}

impl Drop for SealingKeyEntry {
    fn drop(&mut self) {
        self.raw_key.zeroize();
    }
}

/// Cluster-wide monotonic revocation watermark state.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RevocationWatermark {
    /// Global monotonically increasing revocation epoch.
    pub global_epoch: u64,
    /// Per-principal minimum valid revocation epoch (user disabled, key rotated, explicit Deny added).
    pub principal_min_epoch: BTreeMap<String, u64>,
    /// Per-bucket-instance revocation (bucket deleted).
    pub revoked_bucket_instances: BTreeMap<Uuid, u64>,
    /// Per-bucket-instance minimum valid policy epoch (bumped on PutBucketPolicy / DeleteBucketPolicy).
    #[serde(default)]
    pub bucket_min_policy_epoch: BTreeMap<Uuid, u64>,
    /// Cluster-wide IAM policy minimum valid revocation epoch (bumped when canned IAM policies change).
    #[serde(default)]
    pub iam_min_epoch: u64,
    /// Per-access-point minimum valid scope version (scope narrowed or AP deleted).
    pub access_point_min_scope: BTreeMap<String, u64>,
    /// Minimum valid signing key ID (old rotated-out keys rejected).
    pub min_valid_key_id: u32,
    /// Unix timestamp of the last verified freshness lease from cluster authority.
    /// `None` in single-node mode; in distributed mode, if expired, node fails closed!
    pub freshness_lease_until_unix: Option<i64>,
}

/// Thread-safe sealed session issuer, verifier, key ring, hot cache, and revocation gate.
pub struct SessionManager {
    cluster_id: Uuid,
    keys: RwLock<BTreeMap<u32, SealingKeyEntry>>,
    active_key_id: AtomicU64,
    revocation: RwLock<RevocationWatermark>,
    /// Hot in-memory verification cache keyed by SHA-256 digest of raw token bytes.
    verify_cache: RwLock<HashMap<[u8; 32], Arc<SealedSessionPayload>>>,
    /// Monotonic floor to guard against OS clock rollback extending session lifetime.
    high_water_clock_unix: AtomicU64,
    /// Metric counters.
    pub issued_count: AtomicU64,
    pub cache_hit_count: AtomicU64,
    pub cache_miss_count: AtomicU64,
    pub rejected_count: AtomicU64,
}

impl SessionManager {
    /// Create a new `SessionManager` seeded with a deterministic or random 32-byte master key.
    #[must_use]
    pub fn new(cluster_id: Uuid, master_key: [u8; 32]) -> Self {
        let mut keys = BTreeMap::new();
        keys.insert(
            1,
            SealingKeyEntry {
                key_id: 1,
                raw_key: master_key,
                verify_until_unix: None,
            },
        );
        Self {
            cluster_id,
            keys: RwLock::new(keys),
            active_key_id: AtomicU64::new(1),
            revocation: RwLock::new(RevocationWatermark::default()),
            verify_cache: RwLock::new(HashMap::with_capacity(256)),
            high_water_clock_unix: AtomicU64::new(0),
            issued_count: AtomicU64::new(0),
            cache_hit_count: AtomicU64::new(0),
            cache_miss_count: AtomicU64::new(0),
            rejected_count: AtomicU64::new(0),
        }
    }

    /// Derive a deterministic initial master key from cluster ID + secret seed so all nodes
    /// in a cluster share the same sealing key ring across restarts without storing plaintext tokens.
    #[must_use]
    pub fn derive_key(cluster_id: Uuid, secret_seed: &[u8], key_id: u32) -> [u8; 32] {
        let mut hasher = Sha256::new();
        hasher.update(b"rustfs-s3express-sealing-key-v1:");
        hasher.update(cluster_id.as_bytes());
        hasher.update(b":");
        hasher.update(key_id.to_be_bytes());
        hasher.update(b":");
        hasher.update(secret_seed);
        hasher.finalize().into()
    }

    /// Current effective server clock (monotonically clamped against rollback).
    pub fn effective_now_unix(&self, observed_unix: Option<i64>) -> i64 {
        let raw = observed_unix.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0)
        });
        let raw_u64 = u64::try_from(raw.max(0)).unwrap_or(0);
        let prev = self.high_water_clock_unix.fetch_max(raw_u64, Ordering::AcqRel);
        i64::try_from(prev.max(raw_u64)).unwrap_or(i64::MAX)
    }

    /// Rotate sealing key to a new `key_id`, setting an optional grace window on the previous key.
    pub fn rotate_key(&self, new_key: [u8; 32], grace_window_secs: i64, now_unix: i64) -> u32 {
        let mut keys = self.keys.write();
        let next_id = keys.keys().next_back().copied().unwrap_or(0).saturating_add(1);
        for entry in keys.values_mut() {
            if entry.verify_until_unix.is_none() {
                entry.verify_until_unix = Some(now_unix.saturating_add(grace_window_secs));
            }
        }
        keys.insert(
            next_id,
            SealingKeyEntry {
                key_id: next_id,
                raw_key: new_key,
                verify_until_unix: None,
            },
        );
        self.active_key_id.store(u64::from(next_id), Ordering::Release);
        self.verify_cache.write().clear();
        next_id
    }

    /// Immediately invalidate all tokens sealed with keys older than `min_key_id`.
    pub fn revoke_keys_below(&self, min_key_id: u32) -> u64 {
        let mut rev = self.revocation.write();
        rev.min_valid_key_id = rev.min_valid_key_id.max(min_key_id);
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        self.verify_cache.write().clear();
        rev.global_epoch
    }

    /// Revoke all existing sessions for a principal (disabled user, policy change, explicit Deny).
    pub fn revoke_principal(&self, principal: &str) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let epoch = rev.global_epoch;
        rev.principal_min_epoch.insert(principal.to_owned(), epoch);
        self.verify_cache.write().clear();
        epoch
    }

    /// Revoke all sessions bound to a deleted or recreated bucket instance.
    pub fn revoke_bucket_instance(&self, bucket_instance_id: Uuid) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let epoch = rev.global_epoch;
        rev.revoked_bucket_instances.insert(bucket_instance_id, epoch);
        self.verify_cache.write().clear();
        epoch
    }

    /// Invalidate all existing sessions for `bucket_instance_id` issued prior to `min_policy_epoch`
    /// (invoked on `PutBucketPolicy` / `DeleteBucketPolicy`).
    pub fn bump_bucket_policy_epoch(&self, bucket_instance_id: Uuid, min_policy_epoch: u64) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let cur = rev.bucket_min_policy_epoch.entry(bucket_instance_id).or_insert(0);
        *cur = (*cur).max(min_policy_epoch);
        self.verify_cache.write().clear();
        rev.global_epoch
    }

    /// Invalidate all existing non-root sessions cluster-wide after a canned IAM policy mutation.
    pub fn bump_iam_policy_epoch(&self) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let epoch = rev.global_epoch;
        rev.iam_min_epoch = rev.iam_min_epoch.max(epoch);
        self.verify_cache.write().clear();
        epoch
    }

    /// Revoke all sessions bound to an access point with `scope_version < min_scope_version`.
    pub fn bump_access_point_scope(&self, ap_alias: &str, min_scope_version: u64) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let cur = rev.access_point_min_scope.entry(ap_alias.to_owned()).or_insert(0);
        *cur = (*cur).max(min_scope_version);
        self.verify_cache.write().clear();
        rev.global_epoch
    }

    /// Advance global policy epoch (invalidating sessions issued under older policy epochs if checked).
    pub fn current_revocation_epoch(&self) -> u64 {
        self.revocation.read().global_epoch
    }

    /// Export a snapshot of the current revocation watermark for peer propagation.
    pub fn export_revocation_watermark(&self) -> RevocationWatermark {
        self.revocation.read().clone()
    }

    /// Merge a revocation watermark received from a peer (monotonic union; never moves backward!).
    pub fn merge_revocation_watermark(&self, incoming: &RevocationWatermark) {
        let mut rev = self.revocation.write();
        let mut changed = false;
        if incoming.global_epoch > rev.global_epoch {
            rev.global_epoch = incoming.global_epoch;
            changed = true;
        }
        if incoming.min_valid_key_id > rev.min_valid_key_id {
            rev.min_valid_key_id = incoming.min_valid_key_id;
            changed = true;
        }
        if incoming.iam_min_epoch > rev.iam_min_epoch {
            rev.iam_min_epoch = incoming.iam_min_epoch;
            changed = true;
        }
        for (p, &ep) in &incoming.principal_min_epoch {
            let entry = rev.principal_min_epoch.entry(p.clone()).or_insert(0);
            if ep > *entry {
                *entry = ep;
                changed = true;
            }
        }
        for (&inst, &ep) in &incoming.revoked_bucket_instances {
            let entry = rev.revoked_bucket_instances.entry(inst).or_insert(0);
            if ep > *entry {
                *entry = ep;
                changed = true;
            }
        }
        for (&inst, &pe) in &incoming.bucket_min_policy_epoch {
            let entry = rev.bucket_min_policy_epoch.entry(inst).or_insert(0);
            if pe > *entry {
                *entry = pe;
                changed = true;
            }
        }
        for (ap, &ver) in &incoming.access_point_min_scope {
            let entry = rev.access_point_min_scope.entry(ap.clone()).or_insert(0);
            if ver > *entry {
                *entry = ver;
                changed = true;
            }
        }
        if let Some(lease) = incoming.freshness_lease_until_unix {
            rev.freshness_lease_until_unix = Some(rev.freshness_lease_until_unix.map_or(lease, |c| c.max(lease)));
        }
        if changed {
            self.verify_cache.write().clear();
        }
    }

    /// Set distributed freshness lease expiration (when `Some(ts)` and `now > ts`, node fails closed).
    pub fn set_freshness_lease(&self, until_unix: Option<i64>) {
        self.revocation.write().freshness_lease_until_unix = until_unix;
    }

    /// Issue a new AES-256-GCM sealed S3 Express session.
    pub fn issue(&self, req: IssueSessionRequest) -> Result<IssuedSession, ExpressError> {
        let now = self.effective_now_unix(Some(req.now_unix));
        // Enforce distributed freshness lease before issuing
        if let Some(lease_until) = self.revocation.read().freshness_lease_until_unix
            && now > lease_until
        {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::ServiceUnavailable(
                "Unable to verify authorization freshness watermark; refusing CreateSession".into(),
            ));
        }

        let requested_ttl = req.ttl_secs.unwrap_or(DEFAULT_SESSION_TTL_SECS).clamp(1, DEFAULT_SESSION_TTL_SECS);
        let mut expires_at = now.saturating_add(requested_ttl);
        // Never extend past parent STS credential expiration!
        if let Some(parent_exp) = req.parent_expiration_unix {
            if parent_exp <= now {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                return Err(ExpressError::ExpiredToken(
                    "Parent credentials have expired".into(),
                ));
            }
            expires_at = expires_at.min(parent_exp);
        }

        let (key_id, raw_key) = {
            let keys = self.keys.read();
            let active_id = u32::try_from(self.active_key_id.load(Ordering::Acquire)).unwrap_or(1);
            let entry = keys
                .get(&active_id)
                .ok_or_else(|| ExpressError::InternalError("Active session sealing key missing".into()))?;
            (entry.key_id, entry.raw_key)
        };

        let mut rng = rand::rng();
        let mut ak_rand = [0u8; 10];
        let mut sk_rand = [0u8; 30];
        let mut nonce_bytes = [0u8; NONCE_LEN];
        rng.fill_bytes(&mut ak_rand);
        rng.fill_bytes(&mut sk_rand);
        rng.fill_bytes(&mut nonce_bytes);

        let temp_access_key_id = format!("ASIAX{}", faster_hex::hex_string(&ak_rand).to_ascii_uppercase());
        let temp_secret_access_key = URL_SAFE_NO_PAD.encode_to_string(sk_rand);
        let rev_epoch = self.revocation.read().global_epoch;

        let payload = SealedSessionPayload {
            version: SEALED_TOKEN_VERSION_V1,
            key_id,
            temp_access_key_id: temp_access_key_id.clone(),
            temp_secret_access_key: temp_secret_access_key.clone(),
            parent_principal: req.parent_principal,
            parent_user: req.parent_user,
            parent_is_root: req.parent_is_root,
            account_id: req.account_id.clone(),
            region: req.region.clone(),
            bucket_instance_id: req.bucket_instance_id,
            bucket_name: req.bucket_name,
            zone_id: req.zone_id.clone(),
            access_point_alias: req.access_point_alias.clone(),
            scope_version: req.scope_version,
            mode: req.mode,
            encryption: req.encryption.clone(),
            policy_epoch: req.policy_epoch,
            revocation_epoch: rev_epoch,
            issued_at_unix: now,
            expires_at_unix: expires_at,
        };

        let mut plaintext = serde_json::to_vec(&payload)
            .map_err(|e| ExpressError::InternalError(format!("Failed to serialize session payload: {e}")))?;

        let aad = SealedTokenAad {
            cluster_id: self.cluster_id,
            account_id: req.account_id,
            region: req.region,
            bucket_instance_id: req.bucket_instance_id,
            zone_id: req.zone_id,
            access_point_alias: req.access_point_alias,
        };
        let aad_bytes = aad.to_bytes();

        let unbound = UnboundKey::new(&AES_256_GCM, &raw_key)
            .map_err(|_| ExpressError::InternalError("Invalid AES-256-GCM sealing key".into()))?;
        let sealing_key = LessSafeKey::new(unbound);
        let nonce = Nonce::assume_unique_for_key(nonce_bytes);
        sealing_key
            .seal_in_place_append_tag(nonce, Aad::from(&aad_bytes), &mut plaintext)
            .map_err(|_| ExpressError::InternalError("Failed to seal S3 Express session token".into()))?;

        // Wire envelope: [version: 1B] [key_id: 4B BE] [nonce: 12B] [ciphertext+tag]
        let mut envelope = Vec::with_capacity(1 + 4 + NONCE_LEN + plaintext.len());
        envelope.push(SEALED_TOKEN_VERSION_V1);
        envelope.extend_from_slice(&key_id.to_be_bytes());
        envelope.extend_from_slice(&nonce_bytes);
        envelope.extend_from_slice(&plaintext);

        let token_str = URL_SAFE_NO_PAD.encode_to_string(&envelope);
        self.issued_count.fetch_add(1, Ordering::Relaxed);

        Ok(IssuedSession {
            access_key_id: temp_access_key_id,
            secret_access_key: temp_secret_access_key,
            session_token: token_str,
            expiration_unix: expires_at,
            mode: req.mode,
            encryption: req.encryption,
        })
    }

    /// Unseal and validate a session token against the expected bucket/zone/account/region scope,
    /// current server time, key ring, and monotonic revocation watermark.
    ///
    /// Hot-path cache hit performs zero disk I/O and zero AES decryption (`p50 < 2 us`).
    pub fn verify(
        &self,
        session_token: &str,
        expected_access_key_id: Option<&str>,
        expected_aad: &SealedTokenAad,
        now_unix: Option<i64>,
    ) -> Result<Arc<SealedSessionPayload>, ExpressError> {
        let now = self.effective_now_unix(now_unix);

        if session_token.is_empty() || session_token.len() > MAX_SEALED_TOKEN_BYTES {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken(
                "Malformed or oversized S3 Express session token".into(),
            ));
        }

        // Check freshness lease BEFORE consulting cache (fail closed when partitioned/stale!)
        {
            let rev = self.revocation.read();
            if let Some(lease_until) = rev.freshness_lease_until_unix
                && now > lease_until
            {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                return Err(ExpressError::ServiceUnavailable(
                    "Authorization freshness lease expired; refusing S3 Express request".into(),
                ));
            }
        }

        let token_hash: [u8; 32] = Sha256::digest(session_token.as_bytes()).into();

        // Fast hot-cache lookup
        if let Some(cached) = self.verify_cache.read().get(&token_hash).cloned() {
            if cached.bucket_instance_id == expected_aad.bucket_instance_id
                && cached.zone_id == expected_aad.zone_id
                && cached.account_id == expected_aad.account_id
                && cached.region == expected_aad.region
                && cached.access_point_alias == expected_aad.access_point_alias
            {
                self.validate_payload_live(&cached, expected_access_key_id, now)?;
                self.cache_hit_count.fetch_add(1, Ordering::Relaxed);
                return Ok(cached);
            }
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken(
                "S3 Express session token scope does not match target bucket, access point, or Availability Zone".into(),
            ));
        }

        self.cache_miss_count.fetch_add(1, Ordering::Relaxed);
        let raw = URL_SAFE_NO_PAD
            .decode_to_vec(session_token.as_bytes())
            .map_err(|_| {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                ExpressError::InvalidToken("Invalid base64 encoding in S3 Express session token".into())
            })?;

        if raw.len() < 1 + 4 + NONCE_LEN + 16 {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken("Truncated S3 Express session token".into()));
        }

        let version = raw[0];
        if version != SEALED_TOKEN_VERSION_V1 {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken(format!(
                "Unsupported S3 Express session token version {version}"
            )));
        }

        let key_id = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]);
        let nonce_arr: [u8; NONCE_LEN] = raw[5..5 + NONCE_LEN]
            .try_into()
            .map_err(|_| ExpressError::InvalidToken("Invalid token nonce".into()))?;
        let mut ciphertext = raw[5 + NONCE_LEN..].to_vec();

        let raw_key = {
            let keys = self.keys.read();
            let entry = keys.get(&key_id).ok_or_else(|| {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                ExpressError::InvalidToken("Unknown or retired session sealing key".into())
            })?;
            if let Some(until) = entry.verify_until_unix
                && now > until
            {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                return Err(ExpressError::InvalidToken("Session sealing key grace window expired".into()));
            }
            entry.raw_key
        };

        let aad_bytes = expected_aad.to_bytes();
        let unbound = UnboundKey::new(&AES_256_GCM, &raw_key)
            .map_err(|_| ExpressError::InternalError("Invalid sealing key".into()))?;
        let opening_key = LessSafeKey::new(unbound);
        let plaintext = opening_key
            .open_in_place(Nonce::assume_unique_for_key(nonce_arr), Aad::from(&aad_bytes), &mut ciphertext)
            .map_err(|_| {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                ExpressError::InvalidToken(
                    "S3 Express session token authentication failed (tampered or wrong bucket/AZ)".into(),
                )
            })?;

        let payload: SealedSessionPayload = serde_json::from_slice(plaintext).map_err(|_| {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            ExpressError::InvalidToken("Corrupt S3 Express session payload".into())
        })?;

        if payload.version != SEALED_TOKEN_VERSION_V1 || payload.key_id != key_id {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken("Session token header/payload mismatch".into()));
        }

        self.validate_payload_live(&payload, expected_access_key_id, now)?;

        let arc = Arc::new(payload);
        {
            let mut cache = self.verify_cache.write();
            if cache.len() >= MAX_VERIFY_CACHE_ENTRIES {
                cache.clear();
            }
            cache.insert(token_hash, Arc::clone(&arc));
        }
        Ok(arc)
    }

    /// Unseal and verify a session token for the gateway authenticator:
    /// checks freshness lease, cryptographic AES-GCM integrity, bucket/AZ AAD binding, key ring,
    /// access key match, and revocation watermarks, while allowing an expired-only token through
    /// so the gateway verifies its SigV4 signature first and answers `400 ExpiredToken` (triggering SDK refresh).
    pub fn verify_for_gateway_auth(
        &self,
        session_token: &str,
        expected_access_key_id: Option<&str>,
        expected_aad: &SealedTokenAad,
        now_unix: Option<i64>,
    ) -> Result<Arc<SealedSessionPayload>, ExpressError> {
        let now = self.effective_now_unix(now_unix);
        if session_token.is_empty() || session_token.len() > MAX_SEALED_TOKEN_BYTES {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken("Malformed or oversized S3 Express session token".into()));
        }
        {
            let rev = self.revocation.read();
            if let Some(lease_until) = rev.freshness_lease_until_unix
                && now > lease_until
            {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                return Err(ExpressError::ServiceUnavailable(
                    "Authorization freshness lease expired; refusing S3 Express request".into(),
                ));
            }
        }
        // Fast path: full live verification (covers cache hits & unexpired tokens)
        match self.verify(session_token, expected_access_key_id, expected_aad, Some(now)) {
            Ok(p) => Ok(p),
            Err(ExpressError::ExpiredToken(_)) => {
                // Re-unseal checking every invariant EXCEPT wall-clock expiry so gateway returns 400 ExpiredToken
                let raw = URL_SAFE_NO_PAD
                    .decode_to_vec(session_token.as_bytes())
                    .map_err(|_| ExpressError::InvalidToken("Invalid token encoding".into()))?;
                if raw.len() < 1 + 4 + NONCE_LEN + 16 || raw[0] != SEALED_TOKEN_VERSION_V1 {
                    return Err(ExpressError::InvalidToken("Invalid token framing".into()));
                }
                let key_id = u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]);
                let nonce_arr: [u8; NONCE_LEN] = raw[5..5 + NONCE_LEN]
                    .try_into()
                    .map_err(|_| ExpressError::InvalidToken("Invalid nonce".into()))?;
                let mut ciphertext = raw[5 + NONCE_LEN..].to_vec();
                let raw_key = {
                    let keys = self.keys.read();
                    let entry = keys
                        .get(&key_id)
                        .ok_or_else(|| ExpressError::InvalidToken("Unknown signing key".into()))?;
                    if let Some(until) = entry.verify_until_unix
                        && now > until
                    {
                        return Err(ExpressError::InvalidToken("Session sealing key grace window expired".into()));
                    }
                    entry.raw_key
                };
                let aad_bytes = expected_aad.to_bytes();
                let unbound = UnboundKey::new(&AES_256_GCM, &raw_key)
                    .map_err(|_| ExpressError::InternalError("Invalid sealing key".into()))?;
                let opening_key = LessSafeKey::new(unbound);
                let plaintext = opening_key
                    .open_in_place(Nonce::assume_unique_for_key(nonce_arr), Aad::from(&aad_bytes), &mut ciphertext)
                    .map_err(|_| ExpressError::InvalidToken("Session authentication failed".into()))?;
                let payload: SealedSessionPayload = serde_json::from_slice(plaintext)
                    .map_err(|_| ExpressError::InvalidToken("Corrupt session payload".into()))?;
                if payload.version != SEALED_TOKEN_VERSION_V1 || payload.key_id != key_id {
                    return Err(ExpressError::InvalidToken("Session token header/payload mismatch".into()));
                }
                if let Some(ak) = expected_access_key_id
                    && payload.temp_access_key_id != ak
                {
                    return Err(ExpressError::InvalidToken("AccessKeyId mismatch".into()));
                }
                let rev = self.revocation.read();
                let parent_revoked = payload.parent_user.as_deref().is_some_and(|pu| {
                    rev.principal_min_epoch
                        .get(pu)
                        .is_some_and(|&min_ep| payload.revocation_epoch < min_ep)
                });
                let policy_revoked = rev
                    .bucket_min_policy_epoch
                    .get(&payload.bucket_instance_id)
                    .is_some_and(|&min_pe| payload.policy_epoch < min_pe);
                let iam_revoked = !payload.parent_is_root && payload.revocation_epoch < rev.iam_min_epoch;
                if payload.key_id < rev.min_valid_key_id
                    || rev.revoked_bucket_instances.contains_key(&payload.bucket_instance_id)
                    || rev
                        .principal_min_epoch
                        .get(&payload.parent_principal)
                        .is_some_and(|&min_ep| payload.revocation_epoch < min_ep)
                    || parent_revoked
                    || policy_revoked
                    || iam_revoked
                {
                    return Err(ExpressError::AccessDenied("Session revoked".into()));
                }
                if let Some(ref ap) = payload.access_point_alias
                    && rev
                        .access_point_min_scope
                        .get(ap)
                        .is_some_and(|&min_scope| payload.scope_version < min_scope)
                {
                    return Err(ExpressError::AccessDenied("Access point scope revoked".into()));
                }
                Ok(Arc::new(payload))
            }
            Err(e) => Err(e),
        }
    }

    fn validate_payload_live(
        &self,
        payload: &SealedSessionPayload,
        expected_access_key_id: Option<&str>,
        now: i64,
    ) -> Result<(), ExpressError> {
        if let Some(ak) = expected_access_key_id
            && payload.temp_access_key_id != ak
        {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken(
                "AccessKeyId does not match S3 Express session token".into(),
            ));
        }
        if now >= payload.expires_at_unix {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::ExpiredToken("The provided S3 Express session token has expired".into()));
        }
        let rev = self.revocation.read();
        if payload.key_id < rev.min_valid_key_id {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken("Session key has been revoked".into()));
        }
        if rev.revoked_bucket_instances.contains_key(&payload.bucket_instance_id) {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::AccessDenied("Directory bucket instance has been revoked".into()));
        }
        if let Some(&min_pe) = rev.bucket_min_policy_epoch.get(&payload.bucket_instance_id)
            && payload.policy_epoch < min_pe
        {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::AccessDenied(
                "Session has been revoked due to directory bucket policy update".into(),
            ));
        }
        if !payload.parent_is_root && payload.revocation_epoch < rev.iam_min_epoch {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::AccessDenied(
                "Session has been revoked due to IAM policy update".into(),
            ));
        }
        if let Some(&min_epoch) = rev.principal_min_epoch.get(&payload.parent_principal)
            && payload.revocation_epoch < min_epoch
        {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::AccessDenied(
                "Session has been revoked due to principal or policy update".into(),
            ));
        }
        if let Some(ref parent_user) = payload.parent_user
            && let Some(&min_epoch) = rev.principal_min_epoch.get(parent_user)
            && payload.revocation_epoch < min_epoch
        {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::AccessDenied(
                "Session has been revoked due to parent user revocation".into(),
            ));
        }
        if let Some(ref ap) = payload.access_point_alias
            && let Some(&min_scope) = rev.access_point_min_scope.get(ap)
            && payload.scope_version < min_scope
        {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::AccessDenied(
                "Access point scope was narrowed or deleted; session revoked".into(),
            ));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sealed_session_roundtrip_scope_binding_expiry_and_revocation() {
        let cluster_id = Uuid::new_v4();
        let bucket_instance_id = Uuid::new_v4();
        let master = SessionManager::derive_key(cluster_id, b"test-secret", 1);
        let mgr = SessionManager::new(cluster_id, master);

        let now = 1_800_000_000i64;
        let issued = mgr
            .issue(IssueSessionRequest {
                parent_principal: "alice".into(),
                parent_user: None,
                parent_is_root: false,
                parent_expiration_unix: Some(now + 120), // caps 300s to 120s
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                bucket_name: "app--use1-az4--x-s3".into(),
                bucket_instance_id,
                zone_id: "use1-az4".into(),
                access_point_alias: None,
                scope_version: 0,
                mode: SessionMode::ReadOnly,
                encryption: SessionEncryptionSpec::default(),
                policy_epoch: 1,
                now_unix: now,
                ttl_secs: None,
            })
            .unwrap();

        assert_eq!(issued.expiration_unix, now + 120);
        // Debug formatting must never leak secret or token
        let dbg = format!("{issued:?}");
        assert!(!dbg.contains(&issued.secret_access_key));
        assert!(!dbg.contains(&issued.session_token));

        let aad = SealedTokenAad {
            cluster_id,
            account_id: "123456789012".into(),
            region: "us-east-1".into(),
            bucket_instance_id,
            zone_id: "use1-az4".into(),
            access_point_alias: None,
        };

        // Valid verification + cache hit
        let p1 = mgr
            .verify(&issued.session_token, Some(&issued.access_key_id), &aad, Some(now + 10))
            .unwrap();
        let p2 = mgr
            .verify(&issued.session_token, Some(&issued.access_key_id), &aad, Some(now + 10))
            .unwrap();
        assert_eq!(p1.temp_access_key_id, p2.temp_access_key_id);
        assert_eq!(mgr.cache_hit_count.load(Ordering::Relaxed), 1);

        // ReadOnly allows GetObject, denies PutObject
        assert!(p1.mode.check_operation("GetObject").is_ok());
        assert!(p1.mode.check_operation("PutObject").is_err());

        // Wrong bucket instance fails closed!
        let wrong_aad = SealedTokenAad {
            bucket_instance_id: Uuid::new_v4(),
            ..aad.clone()
        };
        assert!(mgr.verify(&issued.session_token, Some(&issued.access_key_id), &wrong_aad, Some(now + 10)).is_err());

        // Clock rollback cannot extend expired token
        assert!(mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad, Some(now + 120)).is_err());
        assert!(mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad, Some(now + 50)).is_err());

        // Principal revocation invalidates active tokens immediately
        let issued2 = mgr
            .issue(IssueSessionRequest {
                parent_principal: "alice".into(),
                parent_user: None,
                parent_is_root: false,
                parent_expiration_unix: None,
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                bucket_name: "app--use1-az4--x-s3".into(),
                bucket_instance_id,
                zone_id: "use1-az4".into(),
                access_point_alias: None,
                scope_version: 0,
                mode: SessionMode::ReadWrite,
                encryption: SessionEncryptionSpec::default(),
                policy_epoch: 1,
                now_unix: now + 125,
                ttl_secs: None,
            })
            .unwrap();
        assert!(mgr.verify(&issued2.session_token, None, &aad, Some(now + 130)).is_ok());
        mgr.revoke_principal("alice");
        assert!(mgr.verify(&issued2.session_token, None, &aad, Some(now + 131)).is_err());
    }

    #[test]
    fn session_mode_rejects_non_zonal_and_create_session() {
        for forbidden in [
            "CreateSession",
            "CreateBucket",
            "DeleteBucket",
            "ListDirectoryBuckets",
            "PutBucketPolicy",
            "GetBucketPolicy",
            "PutBucketEncryption",
            "CreateAccessPoint",
        ] {
            assert!(
                SessionMode::ReadWrite.check_operation(forbidden).is_err(),
                "ReadWrite session must refuse non-zonal op {forbidden}"
            );
            assert!(
                SessionMode::ReadOnly.check_operation(forbidden).is_err(),
                "ReadOnly session must refuse non-zonal op {forbidden}"
            );
        }
        assert!(SessionMode::ReadWrite.check_operation("PutObject").is_ok());
        assert!(SessionMode::ReadOnly.check_operation("GetObject").is_ok());
        assert!(SessionMode::ReadOnly.check_operation("PutObject").is_err());
    }
}
