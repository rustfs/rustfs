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

//! Core RustFS AWS S3 Express One Zone (Directory Buckets) engine.

pub mod checksum;
pub mod consensus;
pub mod control;
pub mod encryption;
pub mod naming;
pub mod ops_matrix;
pub mod session;
pub mod state;
pub mod zones;

use consensus::{LocalOnlyReplicator, PeerReplicator, RecoveryReport, ZonalCommitLog, ZonalConsensusMode};
use encryption::DirectoryEncryptionEngine;
use parking_lot::RwLock;
use session::{IssueSessionRequest, IssuedSession, SealedSessionPayload, SealedTokenAad, SessionManager};
use state::{ActiveReadLease, CommandResult, DirectoryBucketRecord, DirectoryListPage, ZonalCommand, ZonalStateMachine};
use std::collections::HashMap;
use std::path::Path;
use std::sync::{Arc, OnceLock};
use thiserror::Error;
use uuid::Uuid;
use zones::ZoneTopologyRegistry;

/// Compute HMAC-SHA256 using FIPS-ready `aws-lc-rs`.
#[must_use]
pub fn hmac_sha256(key: &[u8], msg: &[u8]) -> [u8; 32] {
    let k = aws_lc_rs::hmac::Key::new(aws_lc_rs::hmac::HMAC_SHA256, key);
    let tag = aws_lc_rs::hmac::sign(&k, msg);
    let mut out = [0u8; 32];
    out.copy_from_slice(tag.as_ref());
    out
}

/// Unified error type mapping cleanly to AWS S3 Express / S3 Control HTTP statuses & error codes.
#[derive(Debug, Error, Clone, PartialEq, Eq)]
pub enum ExpressError {
    #[error("InvalidBucketName: {0}")]
    InvalidBucketName(String),
    #[error("BucketAlreadyOwnedByYou: {0}")]
    BucketAlreadyOwnedByYou(String),
    #[error("BucketAlreadyExists: {0}")]
    BucketAlreadyExists(String),
    #[error("BucketNotEmpty: {0}")]
    BucketNotEmpty(String),
    #[error("NoSuchBucket: {0}")]
    NoSuchBucket(String),
    #[error("NoSuchKey: {0}")]
    NoSuchKey(String),
    #[error("NoSuchUpload: {0}")]
    NoSuchUpload(String),
    #[error("NoSuchConfiguration: {0}")]
    NoSuchConfiguration(String),
    #[error("InvalidWriteOffset: {0}")]
    InvalidWriteOffset(String),
    #[error("TooManyParts: {0}")]
    TooManyParts(String),
    #[error("EncryptionTypeMismatch: {0}")]
    EncryptionTypeMismatch(String),
    #[error("PreconditionFailed: {0}")]
    PreconditionFailed(String),
    #[error("NotModified: {0}")]
    NotModified(String),
    #[error("IdempotentParameterMismatch: {0}")]
    IdempotentParameterMismatch(String),
    #[error("InvalidRequest: {0}")]
    InvalidRequest(String),
    #[error("InvalidArgument: {0}")]
    InvalidArgument(String),
    #[error("MalformedXML: {0}")]
    MalformedXml(String),
    #[error("InvalidDigest: {0}")]
    InvalidDigest(String),
    #[error("BadDigest: {0}")]
    BadDigest(String),
    #[error("EntityTooLarge: {0}")]
    EntityTooLarge(String),
    #[error("InvalidPart: {0}")]
    InvalidPart(String),
    #[error("InvalidPartOrder: {0}")]
    InvalidPartOrder(String),
    #[error("AccessDenied: {0}")]
    AccessDenied(String),
    #[error("ExpiredToken: {0}")]
    ExpiredToken(String),
    #[error("InvalidToken: {0}")]
    InvalidToken(String),
    #[error("NotImplemented: {0}")]
    NotImplemented(String),
    #[error("MethodNotAllowed: {0}")]
    MethodNotAllowed(String),
    #[error("ServiceUnavailable: {0}")]
    ServiceUnavailable(String),
    #[error("InternalError: {0}")]
    InternalError(String),
    #[error("{code}: {message}")]
    Custom { status: u16, code: String, message: String },
}

impl ExpressError {
    /// AWS HTTP status code for this error.
    #[must_use]
    pub fn http_status(&self) -> u16 {
        match self {
            Self::InvalidBucketName(_)
            | Self::InvalidWriteOffset(_)
            | Self::TooManyParts(_)
            | Self::EncryptionTypeMismatch(_)
            | Self::IdempotentParameterMismatch(_)
            | Self::InvalidRequest(_)
            | Self::InvalidArgument(_)
            | Self::MalformedXml(_)
            | Self::InvalidDigest(_)
            | Self::BadDigest(_)
            | Self::EntityTooLarge(_)
            | Self::InvalidPart(_)
            | Self::InvalidPartOrder(_)
            | Self::ExpiredToken(_)
            | Self::InvalidToken(_) => 400,
            Self::AccessDenied(_) => 403,
            Self::NoSuchBucket(_) | Self::NoSuchKey(_) | Self::NoSuchUpload(_) | Self::NoSuchConfiguration(_) => 404,
            Self::MethodNotAllowed(_) => 405,
            Self::BucketAlreadyOwnedByYou(_) | Self::BucketAlreadyExists(_) | Self::BucketNotEmpty(_) => 409,
            Self::PreconditionFailed(_) => 412,
            Self::NotModified(_) => 304,
            Self::NotImplemented(_) => 501,
            Self::ServiceUnavailable(_) => 503,
            Self::InternalError(_) => 500,
            Self::Custom { status, .. } => *status,
        }
    }

    /// Canonical AWS S3 / S3 Control XML error code string.
    #[must_use]
    pub fn aws_code(&self) -> &str {
        match self {
            Self::InvalidBucketName(_) => "InvalidBucketName",
            Self::BucketAlreadyOwnedByYou(_) => "BucketAlreadyOwnedByYou",
            Self::BucketAlreadyExists(_) => "BucketAlreadyExists",
            Self::BucketNotEmpty(_) => "BucketNotEmpty",
            Self::NoSuchBucket(_) => "NoSuchBucket",
            Self::NoSuchKey(_) => "NoSuchKey",
            Self::NoSuchUpload(_) => "NoSuchUpload",
            Self::NoSuchConfiguration(_) => "NoSuchConfiguration",
            Self::InvalidWriteOffset(_) => "InvalidWriteOffset",
            Self::TooManyParts(_) => "TooManyParts",
            Self::EncryptionTypeMismatch(_) => "EncryptionTypeMismatch",
            Self::PreconditionFailed(_) => "PreconditionFailed",
            Self::NotModified(_) => "NotModified",
            Self::IdempotentParameterMismatch(_) => "IdempotentParameterMismatch",
            Self::InvalidRequest(_) => "InvalidRequest",
            Self::InvalidArgument(_) => "InvalidArgument",
            Self::MalformedXml(_) => "MalformedXML",
            Self::InvalidDigest(_) => "InvalidDigest",
            Self::BadDigest(_) => "BadDigest",
            Self::EntityTooLarge(_) => "EntityTooLarge",
            Self::InvalidPart(_) => "InvalidPart",
            Self::InvalidPartOrder(_) => "InvalidPartOrder",
            Self::AccessDenied(_) => "AccessDenied",
            Self::ExpiredToken(_) => "ExpiredToken",
            Self::InvalidToken(_) => "InvalidToken",
            Self::NotImplemented(_) => "NotImplemented",
            Self::MethodNotAllowed(_) => "MethodNotAllowed",
            Self::ServiceUnavailable(_) => "ServiceUnavailable",
            Self::InternalError(_) => "InternalError",
            Self::Custom { code, .. } => code.as_str(),
        }
    }

    /// Render a standard AWS S3 / S3 Control XML error body (never embedding secrets).
    #[must_use]
    pub fn to_xml(&self, request_id: &str) -> String {
        let code = self.aws_code();
        let msg = self
            .to_string()
            .replace('&', "&amp;")
            .replace('<', "&lt;")
            .replace('>', "&gt;");
        format!(
            r#"<?xml version="1.0" encoding="UTF-8"?><Error><Code>{code}</Code><Message>{msg}</Message><RequestId>{request_id}</RequestId></Error>"#
        )
    }
}

/// Top-level runtime S3 Express One Zone engine combining zonal consensus WAL,
/// replicated directory state machine, sealed sessions, encryption, and zone fencing.
pub struct ExpressEngine {
    pub cluster_id: Uuid,
    pub region: String,
    pub account_id: String,
    pub commit_log: ZonalCommitLog,
    pub state: RwLock<ZonalStateMachine>,
    /// Node-local in-flight read leases kept outside `ZonalStateMachine` so `sync_from_ecstore`
    /// never overwrites active local read protection while segments are being read (I-09).
    pub local_read_leases: RwLock<HashMap<Uuid, ActiveReadLease>>,
    pub sessions: SessionManager,
    pub encryption: DirectoryEncryptionEngine,
    pub zones: RwLock<ZoneTopologyRegistry>,
    cursor_mac_key: [u8; 32],
    fallback_cursor_mac_key: RwLock<Option<[u8; 32]>>,
}

static GLOBAL_EXPRESS_ENGINE: OnceLock<RwLock<Option<Arc<ExpressEngine>>>> = OnceLock::new();

/// Async hook allowing `gateway-adapter` to initialize or synchronize the global `ExpressEngine`
/// from distributed storage (ECStore) on cross-node cache misses without cyclic crate dependencies.
/// The optional bucket/alias argument allows per-bucket refresh throttling so forged probes against
/// one bucket name cannot suppress refreshes for another bucket.
pub type ExpressSyncFuture = std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), ExpressError>> + Send + 'static>>;
pub type ExpressSyncFn = Arc<dyn Fn(Option<String>) -> ExpressSyncFuture + Send + Sync>;

static GLOBAL_EXPRESS_SYNC_HOOK: OnceLock<RwLock<Option<ExpressSyncFn>>> = OnceLock::new();

/// Install or replace the global `ExpressEngine` instance for the running RustFS server.
pub fn install_global_express_engine(engine: Arc<ExpressEngine>) {
    let slot = GLOBAL_EXPRESS_ENGINE.get_or_init(|| RwLock::new(None));
    *slot.write() = Some(engine);
}

/// Get the currently installed global `ExpressEngine`, if initialized.
#[must_use]
pub fn global_express_engine() -> Option<Arc<ExpressEngine>> {
    GLOBAL_EXPRESS_ENGINE.get().and_then(|slot| slot.read().clone())
}

/// Register the cluster sync callback invoked on cross-node session/bucket cache misses.
pub fn install_global_express_sync_hook(hook: ExpressSyncFn) {
    let slot = GLOBAL_EXPRESS_SYNC_HOOK.get_or_init(|| RwLock::new(None));
    *slot.write() = Some(hook);
}

/// Refresh global S3 Express state for `bucket` (when known). An unavailable authority must not
/// become a cacheable miss.
pub async fn sync_global_express_state(bucket: Option<&str>) -> Result<(), ExpressError> {
    let hook = GLOBAL_EXPRESS_SYNC_HOOK
        .get()
        .and_then(|slot| slot.read().clone())
        .ok_or_else(|| ExpressError::ServiceUnavailable("Express sync service not initialized".into()))?;
    hook(bucket.map(str::to_owned)).await
}

impl ExpressEngine {
    /// Open a persistent `ExpressEngine` backed by `wal_dir` (replaying snapshot + WAL).
    pub fn open(
        cluster_id: Uuid,
        region: String,
        account_id: String,
        secret_seed: &[u8],
        wal_dir: impl AsRef<Path>,
        mode: ZonalConsensusMode,
        replicator: Arc<dyn PeerReplicator>,
    ) -> Result<(Self, RecoveryReport), ExpressError> {
        let (commit_log, snap, replayed, report) = ZonalCommitLog::open(wal_dir, mode, replicator)?;
        let mut sm = if let Some(s) = snap {
            serde_json::from_slice::<ZonalStateMachine>(&s.state_bytes)
                .map_err(|e| ExpressError::InternalError(format!("Snapshot state decode failed: {e}")))?
        } else {
            ZonalStateMachine::default()
        };
        for rec in replayed {
            let cmd: ZonalCommand = serde_json::from_slice(&rec.payload)
                .map_err(|e| ExpressError::InternalError(format!("WAL command decode failed: {e}")))?;
            let _ = sm.apply(rec.index, cmd);
        }

        let sealing_key = SessionManager::derive_key(cluster_id, secret_seed, 1);
        let enc_key = SessionManager::derive_key(cluster_id, secret_seed, 2);
        let cursor_mac_key = SessionManager::derive_key(cluster_id, secret_seed, 3);

        Ok((
            Self {
                cluster_id,
                region,
                account_id,
                commit_log,
                state: RwLock::new(sm),
                local_read_leases: RwLock::new(HashMap::new()),
                sessions: SessionManager::new(cluster_id, sealing_key),
                encryption: DirectoryEncryptionEngine::new(enc_key),
                zones: RwLock::new(ZoneTopologyRegistry {
                    cluster_id,
                    ..Default::default()
                }),
                cursor_mac_key,
                fallback_cursor_mac_key: RwLock::new(None),
            },
            report,
        ))
    }

    /// Create an ephemeral in-memory `ExpressEngine` (for unit tests).
    #[must_use]
    pub fn in_memory(cluster_id: Uuid, region: String, account_id: String, secret_seed: &[u8]) -> Self {
        Self::in_memory_with_legacy_enc_seed(cluster_id, region, account_id, secret_seed, secret_seed)
    }

    /// Create an in-memory `ExpressEngine` with an independent session/cursor seed and legacy v1 segment encryption seed.
    #[must_use]
    pub fn in_memory_with_legacy_enc_seed(
        cluster_id: Uuid,
        region: String,
        account_id: String,
        session_seed: &[u8],
        legacy_enc_seed: &[u8],
    ) -> Self {
        let sealing_key = SessionManager::derive_key(cluster_id, session_seed, 1);
        let enc_key = SessionManager::derive_key(cluster_id, legacy_enc_seed, 2);
        let cursor_mac_key = SessionManager::derive_key(cluster_id, session_seed, 3);
        Self {
            cluster_id,
            region,
            account_id,
            commit_log: ZonalCommitLog::in_memory(ZonalConsensusMode::SingleNodeFunctional, Arc::new(LocalOnlyReplicator)),
            state: RwLock::new(ZonalStateMachine::default()),
            local_read_leases: RwLock::new(HashMap::new()),
            sessions: SessionManager::new(cluster_id, sealing_key),
            encryption: DirectoryEncryptionEngine::new(enc_key),
            zones: RwLock::new(ZoneTopologyRegistry {
                cluster_id,
                ..Default::default()
            }),
            cursor_mac_key,
            fallback_cursor_mac_key: RwLock::new(None),
        }
    }

    /// Register a secondary seed so tokens, list cursors, and legacy v1 segments continue
    /// verifying cleanly across root credential rotation when a dedicated master key is configured.
    pub fn register_fallback_seed(&self, fallback_seed: &[u8]) {
        let fallback_sealing = SessionManager::derive_key(self.cluster_id, fallback_seed, 1);
        let fallback_cursor = SessionManager::derive_key(self.cluster_id, fallback_seed, 3);
        self.sessions.add_fallback_verify_key(fallback_sealing);
        *self.fallback_cursor_mac_key.write() = Some(fallback_cursor);
    }

    /// Propose, durably commit to the zonal WAL (+ quorum in multi-node mode), and apply `cmd` atomically.
    pub fn commit(&self, cmd: ZonalCommand) -> Result<CommandResult, ExpressError> {
        let payload = serde_json::to_vec(&cmd)
            .map_err(|e| ExpressError::InternalError(format!("Failed to serialize ZonalCommand: {e}")))?;

        // Serialize state mutation + WAL proposal under write lock so validation & commit are linearizable!
        let mut sm = self.state.write();
        self.commit_log.sync_index(sm.applied_index);
        let rec = self.commit_log.propose(payload)?;
        let res = sm.apply(rec.index, cmd)?;

        // Trigger automatic compaction snapshot every 1024 commits
        if rec.index.is_multiple_of(1024)
            && let Ok(snap_bytes) = serde_json::to_vec(&*sm)
        {
            let _ = self.commit_log.write_snapshot(snap_bytes);
        }
        Ok(res)
    }

    /// Execute a linearizable read-index barrier and return a cloned snapshot of a directory bucket record.
    pub fn get_active_bucket(&self, bucket_name: &str) -> Result<DirectoryBucketRecord, ExpressError> {
        let _commit_idx = self.commit_log.read_barrier()?;
        self.state
            .read()
            .buckets
            .get(bucket_name)
            .filter(|b| b.state == state::DirectoryBucketState::Active)
            .cloned()
            .ok_or_else(|| ExpressError::NoSuchBucket(bucket_name.to_owned()))
    }

    /// Returns `true` if `bucket_name` is an active directory bucket (never inferring solely from suffix!).
    #[must_use]
    pub fn is_active_directory_bucket(&self, bucket_name: &str) -> bool {
        self.state
            .read()
            .buckets
            .get(bucket_name)
            .is_some_and(|b| b.state == state::DirectoryBucketState::Active)
    }

    /// Issue a sealed S3 Express session bound to an active directory bucket.
    pub fn issue_session(&self, req: IssueSessionRequest) -> Result<IssuedSession, ExpressError> {
        self.sessions.issue(req)
    }

    /// Acquire a node-local read lease protecting `(bucket_instance_id, object_id, content_gen)`
    /// against concurrent GC reclamation even across `sync_from_ecstore` state refreshes.
    pub fn acquire_local_read_lease(
        &self,
        bucket_instance_id: Uuid,
        object_id: Uuid,
        content_gen: u64,
        ttl_secs: i64,
        now_unix: i64,
    ) -> Uuid {
        let lease_id = Uuid::new_v4();
        let mut leases = self.local_read_leases.write();
        leases.retain(|_, l| l.expires_at_unix > now_unix);
        leases.insert(
            lease_id,
            ActiveReadLease {
                lease_id,
                bucket_instance_id,
                object_id,
                content_gen,
                expires_at_unix: now_unix.saturating_add(ttl_secs.max(1)),
            },
        );
        lease_id
    }

    pub fn release_local_read_lease(&self, lease_id: Uuid) {
        self.local_read_leases.write().remove(&lease_id);
    }

    /// Appends reuse immutable segments. Any live generation of this object can
    /// still reference a segment retired with a later generation.
    #[must_use]
    pub fn has_active_local_read_lease(
        &self,
        bucket_instance_id: Uuid,
        object_id: Uuid,
        _content_gen: u64,
        now_unix: i64,
    ) -> bool {
        self.local_read_leases
            .read()
            .values()
            .any(|l| l.expires_at_unix > now_unix && l.bucket_instance_id == bucket_instance_id && l.object_id == object_id)
    }

    /// Encode an HMAC-authenticated cursor for `ListDirectoryBuckets` pagination.
    #[must_use]
    pub fn encode_directory_buckets_cursor(&self, account_id: &str, last_bucket: &str) -> String {
        let payload = format!("{account_id}:{last_bucket}");
        let mac = hmac_sha256(&self.cursor_mac_key, payload.as_bytes());
        let mut raw = Vec::with_capacity(32 + last_bucket.len());
        raw.extend_from_slice(&mac);
        raw.extend_from_slice(last_bucket.as_bytes());
        base64_simd::URL_SAFE_NO_PAD.encode_to_string(&raw)
    }

    /// Verify and decode an HMAC-authenticated cursor for `ListDirectoryBuckets` pagination.
    pub fn decode_directory_buckets_cursor(&self, account_id: &str, token: &str) -> Result<String, ExpressError> {
        let raw = base64_simd::URL_SAFE_NO_PAD
            .decode_to_vec(token.as_bytes())
            .map_err(|_| ExpressError::InvalidArgument("Invalid ListDirectoryBuckets continuation-token".into()))?;
        if raw.len() <= 32 {
            return Err(ExpressError::InvalidArgument("Malformed ListDirectoryBuckets continuation-token".into()));
        }
        let (mac_bytes, name_bytes) = raw.split_at(32);
        let last_bucket = std::str::from_utf8(name_bytes)
            .map_err(|_| ExpressError::InvalidArgument("Invalid UTF-8 in continuation-token".into()))?;
        let verify_mac = |key: &[u8; 32]| -> bool {
            let expected = hmac_sha256(key, format!("{account_id}:{last_bucket}").as_bytes());
            let mut diff = 0u8;
            for (a, b) in mac_bytes.iter().zip(expected.iter()) {
                diff |= a ^ b;
            }
            diff == 0
        };
        let valid = verify_mac(&self.cursor_mac_key) || self.fallback_cursor_mac_key.read().as_ref().is_some_and(verify_mac);
        if !valid {
            return Err(ExpressError::InvalidArgument(
                "Invalid or tampered ListDirectoryBuckets continuation-token".into(),
            ));
        }
        Ok(last_bucket.to_owned())
    }

    /// Resolve AAD scope plus durable `state.json` policy/scope floors for an active directory bucket or access point.
    fn resolve_active_token_aad(&self, bucket_or_ap: &str) -> Result<(SealedTokenAad, u64, Option<u64>), ExpressError> {
        let sm = self.state.read();
        if let Some(ap_key) = sm.access_point_aliases.get(bucket_or_ap)
            && let Some(ap) = sm.access_points.get(ap_key)
        {
            let Some(backing) = sm
                .buckets
                .get(&ap.bucket_name)
                .filter(|b| b.state == state::DirectoryBucketState::Active && b.bucket_instance_id == ap.bucket_instance_id)
            else {
                return Err(ExpressError::NoSuchBucket(bucket_or_ap.to_owned()));
            };
            return Ok((
                SealedTokenAad {
                    cluster_id: self.cluster_id,
                    account_id: ap.account_id.clone(),
                    region: ap.region.clone(),
                    bucket_instance_id: ap.bucket_instance_id,
                    zone_id: ap.zone_id.clone(),
                    access_point_alias: Some(ap.alias.clone()),
                },
                backing.min_policy_epoch,
                Some(ap.scope_version),
            ));
        }
        if let Some(b) = sm.buckets.get(bucket_or_ap)
            && b.state == state::DirectoryBucketState::Active
        {
            return Ok((
                SealedTokenAad {
                    cluster_id: self.cluster_id,
                    account_id: b.account_id.clone(),
                    region: b.region.clone(),
                    bucket_instance_id: b.bucket_instance_id,
                    zone_id: b.zone_id.clone(),
                    access_point_alias: None,
                },
                b.min_policy_epoch,
                None,
            ));
        }
        Err(ExpressError::NoSuchBucket(bucket_or_ap.to_owned()))
    }

    fn enforce_state_policy_and_scope_floor(
        payload: &SealedSessionPayload,
        min_policy_epoch: u64,
        min_ap_scope: Option<u64>,
    ) -> Result<(), ExpressError> {
        if payload.policy_epoch < min_policy_epoch {
            return Err(ExpressError::AccessDenied(
                "Session has been revoked due to directory bucket policy update".into(),
            ));
        }
        if let Some(min_scope) = min_ap_scope
            && payload.scope_version < min_scope
        {
            return Err(ExpressError::AccessDenied(
                "Access point scope or policy was updated; session revoked".into(),
            ));
        }
        Ok(())
    }

    /// Verify a sealed S3 Express session token for a bucket (or access point alias).
    pub fn verify_session(
        &self,
        session_token: &str,
        expected_access_key_id: Option<&str>,
        bucket_or_ap: &str,
        now_unix: Option<i64>,
    ) -> Result<Arc<SealedSessionPayload>, ExpressError> {
        let (aad, min_policy_epoch, min_ap_scope) = self.resolve_active_token_aad(bucket_or_ap)?;
        let payload = self.sessions.verify(session_token, expected_access_key_id, &aad, now_unix)?;
        Self::enforce_state_policy_and_scope_floor(&payload, min_policy_epoch, min_ap_scope)?;
        Ok(payload)
    }

    /// Verify a sealed S3 Express session token for gateway authentication (passes expired-only
    /// valid tokens to gateway `SessionBinding` so the gateway checks SigV4 first and answers `400 ExpiredToken`).
    pub fn verify_session_for_gateway(
        &self,
        session_token: &str,
        expected_access_key_id: Option<&str>,
        bucket_or_ap: &str,
        now_unix: Option<i64>,
    ) -> Result<Arc<SealedSessionPayload>, ExpressError> {
        let (aad, min_policy_epoch, min_ap_scope) = self.resolve_active_token_aad(bucket_or_ap)?;
        let payload = self
            .sessions
            .verify_for_gateway_auth(session_token, expected_access_key_id, &aad, now_unix)?;
        Self::enforce_state_policy_and_scope_floor(&payload, min_policy_epoch, min_ap_scope)?;
        Ok(payload)
    }

    /// Snapshot-isolated `ListObjectsV2` with linearizable read barrier and optional Access Point scope filtering.
    #[allow(clippy::too_many_arguments)]
    pub fn list_objects_v2(
        &self,
        bucket_name: &str,
        delimiter: Option<&str>,
        prefix: Option<&str>,
        start_after: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: usize,
        ap_scope: Option<&state::AccessPointScope>,
        now_unix: i64,
    ) -> Result<DirectoryListPage, ExpressError> {
        let _ = self.commit_log.read_barrier()?;
        let fallback_mac = *self.fallback_cursor_mac_key.read();
        self.state.read().list_objects_v2_with_fallback_mac(
            bucket_name,
            delimiter,
            prefix,
            start_after,
            continuation_token,
            max_keys,
            ap_scope,
            &self.cursor_mac_key,
            fallback_mac.as_ref(),
            now_unix,
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::encryption::{DirectoryEncryptionIdentity, DirectorySseAlgorithm};
    use crate::state::{ObjectConditions, PhysicalSegmentRef, ZonalCommand};
    use std::collections::BTreeMap;

    #[test]
    fn a_reader_of_an_earlier_generation_pins_shared_segments_until_release_or_expiry() {
        let engine = ExpressEngine::in_memory(Uuid::new_v4(), "us-east-1".into(), "123456789012".into(), &[42; 32]);
        let (bucket, object) = (Uuid::new_v4(), Uuid::new_v4());
        let lease = engine.acquire_local_read_lease(bucket, object, 1, 60, 1000);
        assert!(engine.has_active_local_read_lease(bucket, object, 2, 1008));
        assert!(!engine.has_active_local_read_lease(Uuid::new_v4(), object, 2, 1008));
        assert!(!engine.has_active_local_read_lease(bucket, Uuid::new_v4(), 2, 1008));
        assert!(!engine.has_active_local_read_lease(bucket, object, 2, 1060));
        engine.release_local_read_lease(lease);
        assert!(!engine.has_active_local_read_lease(bucket, object, 2, 1009));
    }

    #[test]
    fn multi_node_replica_sync_is_strictly_monotonic_and_replay_preserves_etag_and_aad() {
        let cluster_id = Uuid::new_v4();
        let seed = [0x42u8; 32];
        let pool_0 = Uuid::new_v4();
        let bucket_inst = Uuid::new_v4();
        let bkt = "multi--use1-az1--x-s3".to_owned();

        // Replica A and Replica B start independently (simulating two cluster nodes)
        let dir_a = tempfile::tempdir().unwrap();
        let (eng_a, _) = ExpressEngine::open(
            cluster_id,
            "us-east-1".into(),
            "123456789012".into(),
            &seed,
            dir_a.path(),
            ZonalConsensusMode::SingleNodeFunctional,
            Arc::new(LocalOnlyReplicator),
        )
        .unwrap();
        let eng_b = ExpressEngine::in_memory(cluster_id, "us-east-1".into(), "123456789012".into(), &seed);

        // Node A creates directory bucket (applied_index = 1)
        eng_a
            .commit(ZonalCommand::CreateDirectoryBucket {
                bucket_name: bkt.clone(),
                bucket_instance_id: bucket_inst,
                account_id: "123456789012".into(),
                region: "us-east-1".into(),
                zone_id: "use1-az1".into(),
                primary_pool_uuid: pool_0,
                allowed_pool_uuids: vec![pool_0],
                topology_epoch: 1,
                tags: BTreeMap::new(),
                now_unix: 1000,
            })
            .unwrap();
        assert_eq!(eng_a.state.read().applied_index, 1);

        // Node B syncs state from ECStore JSON and commits a non-inline (>16 KiB) object
        let bytes_1 = serde_json::to_vec(&*eng_a.state.read()).unwrap();
        let remote_1: ZonalStateMachine = serde_json::from_slice(&bytes_1).unwrap();
        eng_b.commit_log.sync_index(remote_1.applied_index);
        *eng_b.state.write() = remote_1;

        let obj_id = Uuid::new_v4();
        let attempt_id = Uuid::new_v4();
        let large_plain = vec![0xABu8; 32 * 1024];
        let enc_id = DirectoryEncryptionIdentity {
            bucket_instance_id: bucket_inst,
            object_id: obj_id,
            segment_id: 0,
            attempt_id,
            format_version: DirectoryEncryptionIdentity::FORMAT_V1,
        };
        let (ct, enc_meta) = eng_b
            .encryption
            .seal_segment(&enc_id, DirectorySseAlgorithm::Aes256, None, true, &large_plain)
            .unwrap();

        let put_cmd = ZonalCommand::PutObjectOrAppend {
            bucket_name: bkt.clone(),
            bucket_instance_id: bucket_inst,
            object_id: obj_id,
            key: "large.bin".into(),
            write_offset_bytes: Some(0),
            expected_conditions: ObjectConditions::default(),
            new_segment: PhysicalSegmentRef {
                segment_id: 0,
                attempt_id,
                pool_uuid: pool_0,
                set_idx: 0,
                physical_key: "seg-0".into(),
                layout_gen: 1,
                offset_in_object: 0,
                plain_len: large_plain.len() as u64,
                sha256_hex: "00".repeat(32),
                encryption: Some(enc_meta),
                inline_bytes: None,
            },
            content_type: "application/octet-stream".into(),
            user_metadata: BTreeMap::new(),
            encryption_algorithm: DirectorySseAlgorithm::Aes256,
            kms_key_id: None,
            bucket_key_enabled: true,
            checksum_algorithm: None,
            checksum_type: None,
            segment_checksum_raw: None,
            segment_precomputed_crcs: None,
            promoted_base_segment: None,
            now_unix: 1001,
        };
        let CommandResult::ObjectCommitted {
            object_id: committed_oid,
            etag: etag_b,
            ..
        } = eng_b.commit(put_cmd.clone()).unwrap()
        else {
            panic!("expected ObjectCommitted");
        };
        assert_eq!(committed_oid, obj_id, "committed object_id must match encryption AAD object_id");
        assert_eq!(eng_b.state.read().applied_index, 2, "Node B commit MUST advance applied_index to 2");

        // Node A adopts Node B's state (2 > 1) and opens the non-inline encrypted segment cleanly
        let bytes_2 = serde_json::to_vec(&*eng_b.state.read()).unwrap();
        let remote_2: ZonalStateMachine = serde_json::from_slice(&bytes_2).unwrap();
        assert!(remote_2.applied_index > eng_a.state.read().applied_index);
        let obj = remote_2.buckets[&bkt].objects["large.bin"].clone();
        let seg = &obj.segments[0];
        let verify_id = DirectoryEncryptionIdentity {
            bucket_instance_id: bucket_inst,
            object_id: obj.object_id,
            segment_id: seg.segment_id,
            attempt_id: seg.attempt_id,
            format_version: seg.encryption.as_ref().unwrap().format_version,
        };
        let opened = eng_a
            .encryption
            .open_segment(&verify_id, seg.encryption.as_ref().unwrap(), "root", 1, 1001, &ct)
            .unwrap();
        assert_eq!(opened, large_plain);

        // Deterministic WAL replay on Node A preserves exact object_id & ETag across restart
        let CommandResult::ObjectCommitted { etag: etag_a1, .. } = eng_a.commit(put_cmd).unwrap() else {
            panic!("expected ObjectCommitted");
        };
        assert_eq!(etag_a1, etag_b);
        drop(eng_a);
        let (reopened, _) = ExpressEngine::open(
            cluster_id,
            "us-east-1".into(),
            "123456789012".into(),
            &seed,
            dir_a.path(),
            ZonalConsensusMode::SingleNodeFunctional,
            Arc::new(LocalOnlyReplicator),
        )
        .unwrap();
        assert_eq!(reopened.state.read().buckets[&bkt].objects["large.bin"].etag, etag_a1);
    }
}
