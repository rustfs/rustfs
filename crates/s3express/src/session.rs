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
use parking_lot::{Mutex, RwLock};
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
/// Maximum allowed raw sealed token byte length to prevent unbounded allocations while allowing
/// sealed STS/service-account session policy boundaries and OIDC claims.
pub const MAX_SEALED_TOKEN_BYTES: usize = 16_384;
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
    /// Preserved IAM/federated group memberships of the caller that invoked `CreateSession`.
    #[serde(default)]
    pub parent_groups: Option<Vec<String>>,
    /// Preserved STS/service-account/OIDC claims (including inline session policies and federated
    /// boundaries) so downstream KMS checks never escalate scoped sessions or drop claim grants.
    #[serde(default)]
    pub parent_claims: Option<HashMap<String, serde_json::Value>>,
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
    pub parent_groups: Option<Vec<String>>,
    pub parent_claims: Option<HashMap<String, serde_json::Value>>,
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
    /// Process-local deadline derived from a successful authoritative read. A timestamp
    /// recorded by a different node must never renew this node's lease.
    #[serde(skip)]
    pub freshness_lease_until_unix: Option<i64>,
}

/// Time allowed between a successful metadata read and local session admission.
const WATERMARK_LEASE_SECS: i64 = 30;

type TokenDigest = [u8; 32];

/// Keep one recency record per digest, including when concurrent misses insert the same token.
#[derive(Default)]
struct VerificationCache {
    entries: HashMap<TokenDigest, (u128, Arc<SealedSessionPayload>)>,
    recency: BTreeMap<u128, TokenDigest>,
    tick: u128,
}

impl VerificationCache {
    fn get(&mut self, digest: &TokenDigest) -> Option<Arc<SealedSessionPayload>> {
        let (last, payload) = self.entries.get_mut(digest)?;
        self.recency.remove(last);
        self.tick += 1;
        *last = self.tick;
        self.recency.insert(*last, *digest);
        Some(Arc::clone(payload))
    }

    fn insert(&mut self, digest: TokenDigest, payload: Arc<SealedSessionPayload>) {
        self.tick += 1;
        if let Some((last, _)) = self.entries.insert(digest, (self.tick, payload)) {
            self.recency.remove(&last);
        }
        self.recency.insert(self.tick, digest);
        if self.entries.len() > MAX_VERIFY_CACHE_ENTRIES
            && let Some((_, oldest)) = self.recency.pop_first()
        {
            self.entries.remove(&oldest);
        }
    }

    fn clear(&mut self) {
        self.entries.clear();
        self.recency.clear();
    }
}

/// Maximum forward wall-clock jump (seconds) treated as plausible drift before immediate reset on step-back.
const MAX_PLAUSIBLE_CLOCK_JUMP_SECS: u64 = 600;

#[derive(Debug)]
struct ClockGuard {
    floor_unix: u64,
    floor_set_at: std::time::Instant,
}

impl Default for ClockGuard {
    fn default() -> Self {
        Self {
            floor_unix: 0,
            floor_set_at: std::time::Instant::now(),
        }
    }
}

/// Thread-safe sealed session issuer, verifier, key ring, hot cache, and revocation gate.
pub struct SessionManager {
    cluster_id: Uuid,
    keys: RwLock<BTreeMap<u32, SealingKeyEntry>>,
    fallback_verify_keys: RwLock<Vec<[u8; 32]>>,
    active_key_id: AtomicU64,
    revocation: RwLock<RevocationWatermark>,
    /// The persisted floor is distinct from local revocations awaiting publication.
    confirmed_epoch: Mutex<Option<u64>>,
    /// Hot in-memory verification cache keyed by SHA-256 digest of raw token bytes.
    verify_cache: Mutex<VerificationCache>,
    /// Monotonic-anchored floor guarding against OS clock rollback without bricking on NTP forward spikes.
    clock_guard: Mutex<ClockGuard>,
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
            fallback_verify_keys: RwLock::new(Vec::new()),
            active_key_id: AtomicU64::new(1),
            revocation: RwLock::new(RevocationWatermark::default()),
            confirmed_epoch: Mutex::new(None),
            verify_cache: Mutex::new(VerificationCache::default()),
            clock_guard: Mutex::new(ClockGuard::default()),
            issued_count: AtomicU64::new(0),
            cache_hit_count: AtomicU64::new(0),
            cache_miss_count: AtomicU64::new(0),
            rejected_count: AtomicU64::new(0),
        }
    }

    /// Register a secondary verification key for `key_id == 1` tokens across zero-downtime seed transitions.
    pub fn add_fallback_verify_key(&self, raw_key: [u8; 32]) {
        let mut fallbacks = self.fallback_verify_keys.write();
        if !fallbacks.contains(&raw_key) {
            fallbacks.push(raw_key);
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

    /// Current effective server clock (clamped against rollback within session TTL, self-healing after NTP forward spikes).
    pub fn effective_now_unix(&self, observed_unix: Option<i64>) -> i64 {
        let raw = observed_unix.unwrap_or_else(|| {
            SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .map(|d| d.as_secs() as i64)
                .unwrap_or(0)
        });
        let raw_u64 = u64::try_from(raw.max(0)).unwrap_or(0);
        let mut clear_cache = false;
        let effective = {
            let mut guard = self.clock_guard.lock();
            if raw_u64 >= guard.floor_unix {
                guard.floor_unix = raw_u64;
                guard.floor_set_at = std::time::Instant::now();
                raw_u64
            } else if guard.floor_unix - raw_u64 > MAX_PLAUSIBLE_CLOCK_JUMP_SECS
                || guard.floor_set_at.elapsed() >= std::time::Duration::from_secs(DEFAULT_SESSION_TTL_SECS as u64)
            {
                guard.floor_unix = raw_u64;
                guard.floor_set_at = std::time::Instant::now();
                clear_cache = true;
                raw_u64
            } else {
                guard.floor_unix
            }
        };
        if clear_cache {
            self.verify_cache.lock().clear();
        }
        i64::try_from(effective).unwrap_or(i64::MAX)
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
        self.verify_cache.lock().clear();
        next_id
    }

    /// Immediately invalidate all tokens sealed with keys older than `min_key_id`.
    pub fn revoke_keys_below(&self, min_key_id: u32) -> u64 {
        let mut rev = self.revocation.write();
        rev.min_valid_key_id = rev.min_valid_key_id.max(min_key_id);
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        self.verify_cache.lock().clear();
        rev.global_epoch
    }

    /// Revoke all existing sessions for a principal (disabled user, policy change, explicit Deny).
    pub fn revoke_principal(&self, principal: &str) -> u64 {
        self.revoke_principals(&[principal])
    }

    /// Apply a single group change atomically and clear the cache only once.
    pub fn revoke_principals(&self, principals: &[&str]) -> u64 {
        let mut rev = self.revocation.write();
        if principals.is_empty() {
            return rev.global_epoch;
        }
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let epoch = rev.global_epoch;
        for &principal in principals {
            rev.principal_min_epoch.insert(principal.to_owned(), epoch);
        }
        self.verify_cache.lock().clear();
        epoch
    }

    /// Revoke all sessions bound to a deleted or recreated bucket instance.
    pub fn revoke_bucket_instance(&self, bucket_instance_id: Uuid) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let epoch = rev.global_epoch;
        rev.revoked_bucket_instances.insert(bucket_instance_id, epoch);
        self.verify_cache.lock().clear();
        epoch
    }

    /// Invalidate all existing sessions for `bucket_instance_id` issued prior to `min_policy_epoch`
    /// (invoked on `PutBucketPolicy` / `DeleteBucketPolicy`).
    pub fn bump_bucket_policy_epoch(&self, bucket_instance_id: Uuid, min_policy_epoch: u64) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let cur = rev.bucket_min_policy_epoch.entry(bucket_instance_id).or_insert(0);
        *cur = (*cur).max(min_policy_epoch);
        self.verify_cache.lock().clear();
        rev.global_epoch
    }

    /// Invalidate all existing non-root sessions cluster-wide after a canned IAM policy mutation.
    pub fn bump_iam_policy_epoch(&self) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let epoch = rev.global_epoch;
        rev.iam_min_epoch = rev.iam_min_epoch.max(epoch);
        self.verify_cache.lock().clear();
        epoch
    }

    /// Revoke all sessions bound to an access point with `scope_version < min_scope_version`.
    pub fn bump_access_point_scope(&self, ap_alias: &str, min_scope_version: u64) -> u64 {
        let mut rev = self.revocation.write();
        rev.global_epoch = rev.global_epoch.saturating_add(1);
        let cur = rev.access_point_min_scope.entry(ap_alias.to_owned()).or_insert(0);
        *cur = (*cur).max(min_scope_version);
        self.verify_cache.lock().clear();
        rev.global_epoch
    }

    /// Return the current monotonic minimum valid scope version recorded for `ap_alias`.
    pub fn access_point_min_scope(&self, ap_alias: &str) -> u64 {
        self.revocation
            .read()
            .access_point_min_scope
            .get(ap_alias)
            .copied()
            .unwrap_or(0)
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
        if changed {
            self.verify_cache.lock().clear();
        }
    }

    /// Confirm a quorum read or write, rejecting metadata loss and known rollbacks.
    /// A new cluster legitimately has no watermark until its first revocation.
    /// Standalone in-memory engines do not acquire a lease until attached to storage.
    pub fn confirm_revocation_watermark(
        &self,
        incoming: Option<&RevocationWatermark>,
        started_at_unix: i64,
    ) -> Result<(), ExpressError> {
        let mut confirmed = self.confirmed_epoch.lock();
        let observed = incoming.map(|wm| wm.global_epoch);
        if observed < *confirmed {
            return Err(ExpressError::ServiceUnavailable(
                "Express revocation watermark missing or regressed".into(),
            ));
        }
        if let Some(wm) = incoming {
            self.merge_revocation_watermark(wm);
        }
        *confirmed = observed;
        let effective_start = self.effective_now_unix(Some(started_at_unix));
        let mut rev = self.revocation.write();
        let until = effective_start.saturating_add(WATERMARK_LEASE_SECS);
        let prev = rev.freshness_lease_until_unix.unwrap_or_default();
        rev.freshness_lease_until_unix = if prev > until.saturating_add(MAX_PLAUSIBLE_CLOCK_JUMP_SECS as i64) {
            Some(until)
        } else {
            Some(until.max(prev))
        };
        Ok(())
    }

    fn open_token_ciphertext(
        &self,
        key_id: u32,
        primary_key: [u8; 32],
        nonce_arr: [u8; NONCE_LEN],
        aad_bytes: &[u8],
        ciphertext: &[u8],
    ) -> Option<Vec<u8>> {
        let try_open = |raw_key: &[u8; 32]| -> Option<Vec<u8>> {
            let mut buf = ciphertext.to_vec();
            let unbound = UnboundKey::new(&AES_256_GCM, raw_key).ok()?;
            let opening_key = LessSafeKey::new(unbound);
            let len = opening_key
                .open_in_place(Nonce::assume_unique_for_key(nonce_arr), Aad::from(aad_bytes), &mut buf)
                .ok()?
                .len();
            buf.truncate(len);
            Some(buf)
        };
        if let Some(plain) = try_open(&primary_key) {
            return Some(plain);
        }
        if key_id == 1 {
            for fallback in self.fallback_verify_keys.read().iter() {
                if let Some(plain) = try_open(fallback) {
                    return Some(plain);
                }
            }
        }
        None
    }

    fn ensure_freshness(&self, now: i64) -> Result<(), ExpressError> {
        if self
            .revocation
            .read()
            .freshness_lease_until_unix
            .is_some_and(|until| now >= until)
        {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::ServiceUnavailable("Express revocation watermark lease expired".into()));
        }
        Ok(())
    }

    /// Issue a new AES-256-GCM sealed S3 Express session.
    pub fn issue(&self, req: IssueSessionRequest) -> Result<IssuedSession, ExpressError> {
        let now = self.effective_now_unix(Some(req.now_unix));
        self.ensure_freshness(now)?;

        let requested_ttl = req
            .ttl_secs
            .unwrap_or(DEFAULT_SESSION_TTL_SECS)
            .clamp(1, DEFAULT_SESSION_TTL_SECS);
        let mut expires_at = now.saturating_add(requested_ttl);
        // Never extend past parent STS credential expiration!
        if let Some(parent_exp) = req.parent_expiration_unix {
            if parent_exp <= now {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                return Err(ExpressError::ExpiredToken("Parent credentials have expired".into()));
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
            parent_groups: req.parent_groups,
            parent_claims: req.parent_claims,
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
        if token_str.len() > MAX_SEALED_TOKEN_BYTES {
            return Err(ExpressError::InvalidRequest(
                "Sealed S3 Express session token exceeds maximum allowed size".into(),
            ));
        }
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

    /// Lightweight pure-CPU wire-envelope check for pre-authentication fast-rejection.
    ///
    /// Rejects empty, oversized, non-base64url, truncated, unsupported-version, or zero-key-id
    /// tokens without touching disk, ECStore, or initializing the Express engine.
    #[must_use]
    pub fn has_valid_wire_envelope(session_token: &str) -> bool {
        if session_token.is_empty() || session_token.len() > MAX_SEALED_TOKEN_BYTES {
            return false;
        }
        let Ok(raw) = URL_SAFE_NO_PAD.decode_to_vec(session_token.as_bytes()) else {
            return false;
        };
        if raw.len() < 1 + 4 + NONCE_LEN + 16 || raw[0] != SEALED_TOKEN_VERSION_V1 {
            return false;
        }
        u32::from_be_bytes([raw[1], raw[2], raw[3], raw[4]]) != 0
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
        if session_token.is_empty() || session_token.len() > MAX_SEALED_TOKEN_BYTES {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken("Malformed or oversized S3 Express session token".into()));
        }

        let now = self.effective_now_unix(now_unix);
        self.ensure_freshness(now)?;

        let token_hash: [u8; 32] = Sha256::digest(session_token.as_bytes()).into();

        // Release the cache mutex before taking the revocation lock in validate_payload_live.
        let cached = self.verify_cache.lock().get(&token_hash);
        if let Some(cached) = cached {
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
        let raw = URL_SAFE_NO_PAD.decode_to_vec(session_token.as_bytes()).map_err(|_| {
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
        let ciphertext = &raw[5 + NONCE_LEN..];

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
        let plaintext = self
            .open_token_ciphertext(key_id, raw_key, nonce_arr, &aad_bytes, ciphertext)
            .ok_or_else(|| {
                self.rejected_count.fetch_add(1, Ordering::Relaxed);
                ExpressError::InvalidToken("S3 Express session token authentication failed (tampered or wrong bucket/AZ)".into())
            })?;

        let payload: SealedSessionPayload = serde_json::from_slice(&plaintext).map_err(|_| {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            ExpressError::InvalidToken("Corrupt S3 Express session payload".into())
        })?;

        if payload.version != SEALED_TOKEN_VERSION_V1 || payload.key_id != key_id {
            self.rejected_count.fetch_add(1, Ordering::Relaxed);
            return Err(ExpressError::InvalidToken("Session token header/payload mismatch".into()));
        }

        self.validate_payload_live(&payload, expected_access_key_id, now)?;

        let arc = Arc::new(payload);
        self.verify_cache.lock().insert(token_hash, Arc::clone(&arc));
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
                let ciphertext = &raw[5 + NONCE_LEN..];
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
                let plaintext = self
                    .open_token_ciphertext(key_id, raw_key, nonce_arr, &aad_bytes, ciphertext)
                    .ok_or_else(|| ExpressError::InvalidToken("Session authentication failed".into()))?;
                let payload: SealedSessionPayload = serde_json::from_slice(&plaintext)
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
            return Err(ExpressError::InvalidToken("AccessKeyId does not match S3 Express session token".into()));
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
            return Err(ExpressError::AccessDenied("Session has been revoked due to IAM policy update".into()));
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

    fn issue_request(bucket_instance_id: Uuid, now: i64) -> IssueSessionRequest {
        IssueSessionRequest {
            parent_principal: "alice".into(),
            parent_user: None,
            parent_is_root: false,
            parent_groups: None,
            parent_claims: None,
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
        }
    }

    fn session_aad(cluster_id: Uuid, bucket_instance_id: Uuid) -> SealedTokenAad {
        SealedTokenAad {
            cluster_id,
            account_id: "123456789012".into(),
            region: "us-east-1".into(),
            bucket_instance_id,
            zone_id: "use1-az4".into(),
            access_point_alias: None,
        }
    }

    #[test]
    fn only_confirmed_watermarks_renew_admission_after_idle() {
        let cluster = Uuid::new_v4();
        let bucket = Uuid::new_v4();
        let manager = SessionManager::new(cluster, [9; 32]);
        let now = 1_800_000_000;
        let deadline = now + WATERMARK_LEASE_SECS;
        let aad = session_aad(cluster, bucket);
        manager.confirm_revocation_watermark(None, now).expect("no prior watermark");
        let issued = manager.issue(issue_request(bucket, now)).expect("fresh lease");
        manager
            .verify(&issued.session_token, None, &aad, Some(now))
            .expect("warm cache");

        let remote = RevocationWatermark {
            freshness_lease_until_unix: Some(i64::MAX),
            ..Default::default()
        };
        manager.merge_revocation_watermark(&remote);
        let encoded = serde_json::to_value(&remote).expect("serialize watermark");
        assert!(encoded.get("freshness_lease_until_unix").is_none());
        assert!(matches!(
            manager.issue(issue_request(bucket, deadline)),
            Err(ExpressError::ServiceUnavailable(_))
        ));
        assert!(matches!(
            manager.verify(&issued.session_token, None, &aad, Some(deadline)),
            Err(ExpressError::ServiceUnavailable(_))
        ));
        assert!(matches!(
            manager.verify_for_gateway_auth(&issued.session_token, None, &aad, Some(deadline)),
            Err(ExpressError::ServiceUnavailable(_))
        ));
        manager
            .confirm_revocation_watermark(None, deadline)
            .expect("successful read after idle");
        manager
            .verify_for_gateway_auth(&issued.session_token, None, &aad, Some(deadline))
            .expect("admission restored");
        manager.issue(issue_request(bucket, deadline)).expect("can issue again");
    }

    #[test]
    fn confirmed_floor_survives_missing_and_stale_reads_but_allows_unpublished_changes() {
        let manager = SessionManager::new(Uuid::new_v4(), [7; 32]);
        let observed = RevocationWatermark {
            global_epoch: 10,
            ..Default::default()
        };
        manager
            .confirm_revocation_watermark(Some(&observed), 1)
            .expect("initial sync");
        let epoch = manager.revoke_principals(&["one", "two"]);
        assert_eq!(epoch, 11);
        manager
            .confirm_revocation_watermark(Some(&observed), 2)
            .expect("pending local change");
        let older = RevocationWatermark {
            global_epoch: 9,
            ..Default::default()
        };
        for input in [None, Some(&older)] {
            assert!(matches!(
                manager.confirm_revocation_watermark(input, 3),
                Err(ExpressError::ServiceUnavailable(_))
            ));
        }
        let snapshot = manager.export_revocation_watermark();
        assert_eq!(snapshot.global_epoch, epoch);
        assert_eq!(snapshot.principal_min_epoch.get("one"), Some(&epoch));
        assert_eq!(snapshot.principal_min_epoch.get("two"), Some(&epoch));
        assert_eq!(snapshot.freshness_lease_until_unix, Some(2 + WATERMARK_LEASE_SECS));
    }

    #[test]
    fn cache_capacity_evicts_only_the_least_recently_used_digest() {
        let cluster = Uuid::new_v4();
        let bucket = Uuid::new_v4();
        let manager = SessionManager::new(cluster, [3; 32]);
        let now = 1_800_000_000;
        let issued = manager.issue(issue_request(bucket, now)).expect("standalone engine");
        let aad = session_aad(cluster, bucket);
        let payload = manager
            .verify(&issued.session_token, None, &aad, Some(now))
            .expect("obtain payload");
        let mut cache = VerificationCache::default();
        let digest = |idx: usize| -> TokenDigest { Sha256::digest(idx.to_le_bytes()).into() };
        for idx in 0..MAX_VERIFY_CACHE_ENTRIES {
            cache.insert(digest(idx), Arc::clone(&payload));
        }
        assert!(cache.get(&digest(0)).is_some());
        cache.insert(digest(2), Arc::clone(&payload));
        cache.insert(digest(MAX_VERIFY_CACHE_ENTRIES), payload);
        assert!(cache.get(&digest(0)).is_some());
        assert!(cache.get(&digest(1)).is_none());
        assert!(cache.get(&digest(2)).is_some());
        assert!(cache.get(&digest(MAX_VERIFY_CACHE_ENTRIES)).is_some());
        assert_eq!(cache.entries.len(), MAX_VERIFY_CACHE_ENTRIES);
        assert_eq!(cache.recency.len(), MAX_VERIFY_CACHE_ENTRIES);
    }

    #[test]
    fn sealed_session_roundtrip_scope_binding_expiry_and_revocation() {
        let cluster_id = Uuid::new_v4();
        let bucket_instance_id = Uuid::new_v4();
        let master = SessionManager::derive_key(cluster_id, b"test-secret", 1);
        let mgr = SessionManager::new(cluster_id, master);

        let now = 1_800_000_000i64;
        let issued = mgr.issue(issue_request(bucket_instance_id, now)).unwrap();

        assert_eq!(issued.expiration_unix, now + 120);
        // Debug formatting must never leak secret or token
        let dbg = format!("{issued:?}");
        assert!(!dbg.contains(&issued.secret_access_key));
        assert!(!dbg.contains(&issued.session_token));

        let aad = session_aad(cluster_id, bucket_instance_id);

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
        assert!(
            mgr.verify(&issued.session_token, Some(&issued.access_key_id), &wrong_aad, Some(now + 10))
                .is_err()
        );

        // Clock rollback cannot extend expired token
        assert!(
            mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad, Some(now + 120))
                .is_err()
        );
        assert!(
            mgr.verify(&issued.session_token, Some(&issued.access_key_id), &aad, Some(now + 50))
                .is_err()
        );

        // Principal revocation invalidates active tokens immediately
        let mut scoped_claims = HashMap::new();
        scoped_claims.insert("parent".to_owned(), serde_json::json!("alice"));
        scoped_claims.insert("sessionPolicy".to_owned(), serde_json::json!("secret-inline-session-policy"));
        let issued2 = mgr
            .issue(IssueSessionRequest {
                parent_principal: "sa-alice-1".into(),
                parent_user: Some("alice".into()),
                parent_is_root: false,
                parent_groups: Some(vec!["kms-readers".into()]),
                parent_claims: Some(scoped_claims),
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
        let verified2 = mgr.verify(&issued2.session_token, None, &aad, Some(now + 130)).unwrap();
        assert_eq!(verified2.parent_principal, "sa-alice-1");
        assert_eq!(verified2.parent_user.as_deref(), Some("alice"));
        assert_eq!(verified2.parent_groups.as_deref(), Some(&["kms-readers".to_owned()][..]));
        assert_eq!(
            verified2
                .parent_claims
                .as_ref()
                .and_then(|c| c.get("sessionPolicy"))
                .and_then(serde_json::Value::as_str),
            Some("secret-inline-session-policy")
        );
        // Debug representation of SealedSessionPayload must not leak raw parent claims.
        assert!(!format!("{verified2:?}").contains("secret-inline-session-policy"));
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

    #[test]
    fn ntp_forward_clock_jump_and_correction_never_bricks_session_freshness_or_peers() {
        let cluster = Uuid::new_v4();
        let bucket = Uuid::new_v4();
        let aad = session_aad(cluster, bucket);
        let mgr = SessionManager::new(cluster, [5; 32]);
        let peer = SessionManager::new(cluster, [5; 32]);
        let base = 1_800_000_000i64;

        mgr.confirm_revocation_watermark(None, base).expect("initial watermark");
        let peer_token = peer.issue(issue_request(bucket, base)).expect("peer token");

        // Case 1: Moderate +45s forward jump followed by NTP step-back to base + 2
        let _ = mgr.verify(&peer_token.session_token, None, &aad, Some(base + 45));
        mgr.confirm_revocation_watermark(None, base + 2)
            .expect("watermark refresh after step-back");
        mgr.issue(issue_request(bucket, base + 2))
            .expect("freshness lease must not brick after +45s forward jump and step-back");
        assert!(mgr.verify(&peer_token.session_token, None, &aad, Some(base + 2)).is_ok());

        // Case 2: Large +3600s anomalous forward jump followed by NTP step-back to base + 5
        mgr.confirm_revocation_watermark(None, base + 3600)
            .expect("watermark during jump");
        let _ = mgr.verify(&peer_token.session_token, None, &aad, Some(base + 3600));
        mgr.confirm_revocation_watermark(None, base + 5)
            .expect("watermark after large jump correction");
        assert_eq!(mgr.effective_now_unix(Some(base + 5)), base + 5);
        assert!(
            mgr.verify(&peer_token.session_token, None, &aad, Some(base + 5)).is_ok(),
            "valid peer token must be accepted immediately once implausible clock jump is corrected"
        );
        mgr.issue(issue_request(bucket, base + 5))
            .expect("issuance works after large jump correction");
    }

    #[test]
    fn fallback_verify_key_accepts_peer_tokens_across_seed_rotation() {
        let cluster = Uuid::new_v4();
        let bucket = Uuid::new_v4();
        let aad = session_aad(cluster, bucket);
        let old_key = SessionManager::derive_key(cluster, b"legacy-root-seed", 1);
        let new_key = SessionManager::derive_key(cluster, b"master-key-seed", 1);

        let old_node = SessionManager::new(cluster, old_key);
        let new_node = SessionManager::new(cluster, new_key);
        new_node.add_fallback_verify_key(old_key);

        let now = 1_800_000_000i64;
        let tok = old_node.issue(issue_request(bucket, now)).expect("issue on old node");
        assert!(
            new_node
                .verify(&tok.session_token, Some(&tok.access_key_id), &aad, Some(now + 1))
                .is_ok()
        );
        assert!(
            new_node
                .verify_for_gateway_auth(&tok.session_token, Some(&tok.access_key_id), &aad, Some(now + 125))
                .is_ok()
        );
    }

    #[test]
    fn wire_envelope_check_rejects_malformed_tokens_without_io() {
        assert!(!SessionManager::has_valid_wire_envelope(""));
        assert!(!SessionManager::has_valid_wire_envelope("not-base64!!!"));
        assert!(!SessionManager::has_valid_wire_envelope("AAAA"));
        let mut wrong_ver = vec![0u8; 40];
        wrong_ver[0] = 99;
        wrong_ver[4] = 1;
        assert!(!SessionManager::has_valid_wire_envelope(&URL_SAFE_NO_PAD.encode_to_string(&wrong_ver)));
        let mut zero_key = vec![0u8; 40];
        zero_key[0] = SEALED_TOKEN_VERSION_V1;
        assert!(!SessionManager::has_valid_wire_envelope(&URL_SAFE_NO_PAD.encode_to_string(&zero_key)));
        let mut valid_shape = vec![0u8; 40];
        valid_shape[0] = SEALED_TOKEN_VERSION_V1;
        valid_shape[4] = 1;
        assert!(SessionManager::has_valid_wire_envelope(&URL_SAFE_NO_PAD.encode_to_string(&valid_shape)));
    }
}
