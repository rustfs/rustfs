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

//! Distributed S3 Express One Zone (Directory Buckets) application service bridging
//! [`rustfs_s3express::ExpressEngine`] with ECStore quorum storage, distributed namespace locks,
//! cluster-wide session revocation watermarks, and IAM/policy authorization.

use crate::runtime_sources::{
    AppContext, ServerContextSlot, current_action_credentials_shared, current_object_store_handle_for_context, current_region,
};
use http::HeaderMap;
use rustfs_ecstore::api::disk::RUSTFS_META_BUCKET;
use rustfs_ecstore::api::object::{ObjectOptions, PutObjReader};
use rustfs_ecstore::api::storage::ECStore;
use rustfs_storage_api::bucket::{BucketOperations, BucketOptions};
use rustfs_storage_api::object::{HTTPRangeSpec, NamespaceLocking, ObjectIO, ObjectOperations};
use rustfs_s3_types::{S3Error, S3ErrorCode};
use rustfs_s3express::checksum::{ExpressChecksumAlgorithm, ExpressChecksumType};
use rustfs_s3express::encryption::{
    DirectoryBucketEncryptionConfig, DirectoryEncryptionIdentity, DirectorySseAlgorithm, resolve_and_validate_write_encryption,
};
use rustfs_s3express::naming::{
    directory_access_point_arn, internal_physical_key, parse_directory_bucket_az, validate_directory_access_point_name,
    validate_directory_bucket_name,
};
use rustfs_s3express::session::{
    IssueSessionRequest, IssuedSession, RevocationWatermark, SealedSessionPayload, SessionEncryptionSpec, SessionMode,
};
use rustfs_s3express::state::{
    AccessPointRecord, AccessPointScope, CommandResult, DirectoryBucketRecord, DirectoryLifecycleConfig, DirectoryListPage,
    DirectoryObjectEntry, InventoryConfiguration, MAX_SINGLE_APPEND_BYTES, MetricsConfiguration, MultipartPartRecord,
    MultipartUploadRecord, ObjectConditions, PhysicalSegmentRef, PrecomputedSegmentCrcs, ZonalCommand, ZonalStateMachine,
};
use rustfs_s3express::zones::{ENV_RUSTFS_ZONE_ID, ENV_RUSTFS_ZONES, PoolIdentityRecord, ZoneTopologyRegistry};
use rustfs_s3express::{
    ExpressEngine, ExpressError, global_express_engine, install_global_express_engine, install_global_express_sync_hook,
};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::sync::{Arc, OnceLock};
use std::time::{Duration, SystemTime, UNIX_EPOCH};
use tokio::io::AsyncReadExt;
use tracing::warn;
use uuid::Uuid;

static LOCAL_EXPRESS_COMMIT_LOCK: OnceLock<tokio::sync::Mutex<()>> = OnceLock::new();

const EXPRESS_STATE_META_KEY: &str = "s3express/state.json";
const EXPRESS_REVOCATION_META_KEY: &str = "s3express/revocation.json";
const EXPRESS_LOCK_OBJECT: &str = "s3express/zonal-log.lock";
const DEFAULT_ACCOUNT_ID: &str = "123456789012";

pub(crate) fn configured_account_id() -> String {
    std::env::var("RUSTFS_ACCOUNT_ID")
        .ok()
        .filter(|s| !s.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_ACCOUNT_ID.to_owned())
}

/// Resolved directory bucket target (either addressed directly or via a `--<az>--xa-s3` access point alias).
#[derive(Debug, Clone)]
pub(crate) struct DirectoryTarget {
    pub(crate) bucket_name: String,
    pub(crate) via_access_point: bool,
    pub(crate) ap_record: Option<AccessPointRecord>,
}

/// Register the global cluster sync callback used by `rustfs-gateway-adapter` on cross-node session misses.
pub(crate) fn install_express_sync_hook(server_ctx: Arc<ServerContextSlot>) {
    install_global_express_sync_hook(Arc::new(move || {
        let slot = Arc::clone(&server_ctx);
        Box::pin(async move {
            let app_ctx = slot.app_context();
            if let Ok(engine) = get_or_init_express_engine(app_ctx.as_deref()).await
                && let Some(store) = current_object_store_handle_for_context(app_ctx.as_deref())
            {
                let _ = sync_from_ecstore(&store, &engine).await;
            }
        })
    }));
}

/// Revoke all S3 Express sessions for `principal` across the cluster (e.g., on IAM user disable or policy mutation).
pub(crate) async fn revoke_express_principal_cluster_wide(context: Option<&AppContext>, principal: &str) {
    if let Ok(engine) = get_or_init_express_engine(context).await {
        engine.sessions.revoke_principal(principal);
        engine.encryption.invalidate_cache_for_principal(principal);
        if let Some(store) = current_object_store_handle_for_context(context)
            && let Err(err) = publish_revocation_watermark(&store, &engine).await
        {
            warn!(principal = %principal, error = %err, "Failed to persist Express principal revocation watermark");
        }
    }
}

/// Revoke all non-root S3 Express sessions cluster-wide after a canned IAM policy mutation.
pub(crate) async fn revoke_express_iam_policy_cluster_wide(context: Option<&AppContext>) {
    if let Ok(engine) = get_or_init_express_engine(context).await {
        engine.sessions.bump_iam_policy_epoch();
        if let Some(store) = current_object_store_handle_for_context(context)
            && let Err(err) = publish_revocation_watermark(&store, &engine).await
        {
            warn!(error = %err, "Failed to persist Express IAM policy revocation watermark");
        }
    }
}

/// Current wall-clock Unix seconds.
#[must_use]
pub(crate) fn now_unix_secs() -> i64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs() as i64)
        .unwrap_or(0)
}

/// Convert [`ExpressError`] into an AWS-accurate [`S3Error`].
#[must_use]
pub(crate) fn express_err_to_s3_error(err: ExpressError) -> S3Error {
    let msg = err.to_string();
    let code = match &err {
        ExpressError::InvalidBucketName(_) => S3ErrorCode::InvalidBucketName,
        ExpressError::BucketAlreadyOwnedByYou(_) => S3ErrorCode::BucketAlreadyOwnedByYou,
        ExpressError::BucketAlreadyExists(_) => S3ErrorCode::BucketAlreadyExists,
        ExpressError::BucketNotEmpty(_) => S3ErrorCode::BucketNotEmpty,
        ExpressError::NoSuchBucket(_) => S3ErrorCode::NoSuchBucket,
        ExpressError::NoSuchKey(_) => S3ErrorCode::NoSuchKey,
        ExpressError::NoSuchUpload(_) => S3ErrorCode::NoSuchUpload,
        ExpressError::NoSuchConfiguration(_) => S3ErrorCode::Custom("NoSuchConfiguration".into()),
        ExpressError::InvalidWriteOffset(_) => S3ErrorCode::Custom("InvalidWriteOffset".into()),
        ExpressError::TooManyParts(_) => S3ErrorCode::Custom("TooManyParts".into()),
        ExpressError::EncryptionTypeMismatch(_) => S3ErrorCode::Custom("EncryptionTypeMismatch".into()),
        ExpressError::PreconditionFailed(_) => S3ErrorCode::PreconditionFailed,
        ExpressError::NotModified(_) => S3ErrorCode::NotModified,
        ExpressError::IdempotentParameterMismatch(_) => S3ErrorCode::Custom("IdempotentParameterMismatch".into()),
        ExpressError::InvalidRequest(_) => S3ErrorCode::InvalidRequest,
        ExpressError::InvalidArgument(_) => S3ErrorCode::InvalidArgument,
        ExpressError::MalformedXml(_) => S3ErrorCode::MalformedXML,
        ExpressError::InvalidDigest(_) => S3ErrorCode::InvalidDigest,
        ExpressError::BadDigest(_) => S3ErrorCode::BadDigest,
        ExpressError::EntityTooLarge(_) => S3ErrorCode::EntityTooLarge,
        ExpressError::InvalidPart(_) => S3ErrorCode::InvalidPart,
        ExpressError::InvalidPartOrder(_) => S3ErrorCode::InvalidPartOrder,
        ExpressError::AccessDenied(_) => S3ErrorCode::AccessDenied,
        ExpressError::ExpiredToken(_) => S3ErrorCode::ExpiredToken,
        ExpressError::InvalidToken(_) => S3ErrorCode::Custom("InvalidToken".into()),
        ExpressError::NotImplemented(_) => S3ErrorCode::NotImplemented,
        ExpressError::MethodNotAllowed(_) => S3ErrorCode::MethodNotAllowed,
        ExpressError::ServiceUnavailable(_) => S3ErrorCode::ServiceUnavailable,
        ExpressError::InternalError(_) => S3ErrorCode::InternalError,
        ExpressError::Custom { code, .. } => S3ErrorCode::Custom(code.clone().into()),
    };
    let status = err.http_status();
    let mut s3_err = S3Error::with_message(code, msg);
    if let Ok(sc) = http::StatusCode::from_u16(status) {
        s3_err.set_status_code(sc);
    }
    s3_err
}

/// Resolve or initialize the cluster's global [`ExpressEngine`], populating pool/AZ mappings
/// from `RUSTFS_ZONES` / `RUSTFS_ZONE_ID` and synchronizing initial state from ECStore.
pub(crate) async fn get_or_init_express_engine(context: Option<&AppContext>) -> Result<Arc<ExpressEngine>, ExpressError> {
    if let Some(existing) = global_express_engine() {
        if let Some(store) = current_object_store_handle_for_context(context) {
            refresh_pools_into_registry(&store, &existing)?;
        }
        return Ok(existing);
    }

    let store = current_object_store_handle_for_context(context)
        .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
    let region = current_region()
        .map(|r| r.as_str().to_owned())
        .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned());
    let cluster_id = store.id;

    // Derive deterministic cluster-wide sealing & segment encryption seed strictly from
    // live initialized root credentials (works uniformly across `--secret-key`,
    // `RUSTFS_SECRET_KEY_FILE`, env vars, and embedded `AppContext`) and fail closed if unavailable!
    let root_cred = context
        .and_then(|c| c.action_credentials_ref().get_shared())
        .or_else(current_action_credentials_shared)
        .ok_or_else(|| {
            ExpressError::ServiceUnavailable(
                "Root credentials unavailable; refusing to initialize S3 Express sealing keys".into(),
            )
        })?;
    if root_cred.secret_key.len() < 8 {
        return Err(ExpressError::ServiceUnavailable(
            "Root secret key is shorter than minimum entropy requirement for S3 Express".into(),
        ));
    }

    let mut seed_hasher = Sha256::new();
    seed_hasher.update(b"rustfs-s3express-cluster-seed-v2:");
    seed_hasher.update(cluster_id.as_bytes());
    seed_hasher.update(b":");
    seed_hasher.update(root_cred.access_key.as_bytes());
    seed_hasher.update(b":");
    seed_hasher.update(root_cred.secret_key.as_bytes());
    let seed = seed_hasher.finalize();

    // Back the in-memory replica directly by the cluster-replicated erasure-coded ECStore
    // `.rustfs.sys/s3express/` state so every node (including newly hot-expanded pools and
    // restarted nodes) always converges on the single authoritative cluster state without
    // stale node-local WAL divergence.
    let account_id = configured_account_id();
    let engine = Arc::new(ExpressEngine::in_memory(cluster_id, region, account_id, &seed));

    refresh_pools_into_registry(&store, &engine)?;
    let _ = sync_from_ecstore(&store, &engine).await;
    install_global_express_engine(Arc::clone(&engine));
    Ok(engine)
}

/// Synchronize live ECStore pools into `ZoneTopologyRegistry` without mutating Pool 0 `format.json`.
/// - Fails closed on malformed `RUSTFS_ZONES`.
/// - Leaves unconfigured legacy pools with `zone_id = None` (never auto-claiming them as directory pools).
pub(crate) fn refresh_pools_into_registry(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<(), ExpressError> {
    let pool_count = store.pools.len().max(1);
    let zones_env = std::env::var(ENV_RUSTFS_ZONES).ok().unwrap_or_default();
    let single_zone = std::env::var(ENV_RUSTFS_ZONE_ID)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    let parsed_map = if !zones_env.trim().is_empty() {
        ZoneTopologyRegistry::parse_zones_env(&zones_env, pool_count)?
    } else if let Some(zone) = single_zone {
        ZoneTopologyRegistry::parse_zones_env(&zone, pool_count)?
    } else {
        BTreeMap::new()
    };

    let mut reg = engine.zones.write();
    reg.cluster_id = store.id;
    for idx in 0..pool_count {
        let zone_id = parsed_map.get(&idx).cloned();
        let pool_uuid = deterministic_pool_uuid(store.id, idx);
        let member_digest = format!("pool-{}-idx-{idx}", store.id);
        let rec = PoolIdentityRecord {
            cluster_id: store.id,
            pool_uuid,
            pool_index: idx,
            zone_id,
            member_digest,
            topology_epoch: (pool_count as u64).max(1),
            format_version: 1,
            decommissioned: false,
            available_bytes: None,
        };
        reg.register_pool(rec)?;
    }
    Ok(())
}

fn deterministic_pool_uuid(cluster_id: Uuid, pool_idx: usize) -> Uuid {
    let mut h = Sha256::new();
    h.update(b"rustfs-pool-uuid-v1:");
    h.update(cluster_id.as_bytes());
    h.update((pool_idx as u64).to_be_bytes());
    let digest = h.finalize();
    let mut bytes = [0u8; 16];
    bytes.copy_from_slice(&digest[..16]);
    Uuid::from_bytes(bytes)
}

/// Pull latest committed zonal state & revocation watermark from ECStore `.rustfs.sys`
/// so cross-node reads and post-expansion/post-restart lookups are 100% consistent.
/// Propagates ECStore quorum/backend failures as `503 ServiceUnavailable` (fail closed!).
pub(crate) async fn sync_from_ecstore(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<(), ExpressError> {
    if let Some(bytes) = read_meta_bytes_optional(store, EXPRESS_STATE_META_KEY).await? {
        let remote_sm = serde_json::from_slice::<ZonalStateMachine>(&bytes)
            .map_err(|e| ExpressError::InternalError(format!("Failed to decode zonal state: {e}")))?;
        let mut local = engine.state.write();
        if remote_sm.applied_index > local.applied_index {
            let idx = remote_sm.applied_index;
            *local = remote_sm;
            engine.commit_log.sync_index(idx);
        }
    }
    if let Some(rev_bytes) = read_meta_bytes_optional(store, EXPRESS_REVOCATION_META_KEY).await? {
        let remote_rev = serde_json::from_slice::<RevocationWatermark>(&rev_bytes)
            .map_err(|e| ExpressError::InternalError(format!("Failed to decode revocation watermark: {e}")))?;
        engine.sessions.merge_revocation_watermark(&remote_rev);
    }
    Ok(())
}

/// Authoritative ECStore synchronization invoked strictly under the cluster-wide write lock.
async fn sync_from_ecstore_authoritative(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<(), ExpressError> {
    if let Some(bytes) = read_meta_bytes_optional(store, EXPRESS_STATE_META_KEY).await? {
        let remote_sm = serde_json::from_slice::<ZonalStateMachine>(&bytes)
            .map_err(|e| ExpressError::InternalError(format!("Failed to decode zonal state: {e}")))?;
        let idx = remote_sm.applied_index;
        *engine.state.write() = remote_sm;
        engine.commit_log.sync_index(idx);
    }
    if let Some(rev_bytes) = read_meta_bytes_optional(store, EXPRESS_REVOCATION_META_KEY).await? {
        let remote_rev = serde_json::from_slice::<RevocationWatermark>(&rev_bytes)
            .map_err(|e| ExpressError::InternalError(format!("Failed to decode revocation watermark: {e}")))?;
        engine.sessions.merge_revocation_watermark(&remote_rev);
    }
    Ok(())
}

/// Extend active directory buckets' `allowed_pool_uuids` with any newly hot-expanded pools
/// belonging to the bucket's exact Availability Zone (cross-AZ pools remain strictly excluded).
fn sync_same_az_expanded_pools(store: &Arc<ECStore>, engine: &ExpressEngine) {
    let _ = refresh_pools_into_registry(store, engine);
    let zones = engine.zones.read();
    let mut sm = engine.state.write();
    for b in sm.buckets.values_mut() {
        if b.state == rustfs_s3express::state::DirectoryBucketState::Active {
            let zone_pools = zones.active_pools_in_zone(&b.zone_id);
            if !zone_pools.is_empty() {
                for pool_uuid in zone_pools {
                    if !b.allowed_pool_uuids.contains(&pool_uuid) {
                        b.allowed_pool_uuids.push(pool_uuid);
                    }
                }
                if zones.topology_epoch > b.topology_epoch {
                    b.topology_epoch = zones.topology_epoch;
                }
            }
        }
    }
}

/// Persist current zonal state & revocation watermark to ECStore `.rustfs.sys`.
async fn persist_state_to_ecstore(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<(), ExpressError> {
    let state_bytes = {
        let sm = engine.state.read();
        serde_json::to_vec(&*sm)
            .map_err(|e| ExpressError::InternalError(format!("Failed to encode zonal state: {e}")))?
    };
    write_meta_bytes(store, EXPRESS_STATE_META_KEY, state_bytes).await?;

    let rev_bytes = serde_json::to_vec(&engine.sessions.export_revocation_watermark())
        .map_err(|e| ExpressError::InternalError(format!("Failed to encode revocation watermark: {e}")))?;
    write_meta_bytes(store, EXPRESS_REVOCATION_META_KEY, rev_bytes).await?;
    Ok(())
}

/// Acquire node-local + cluster-wide distributed lock, sync authoritative ECStore state,
/// refresh same-AZ expanded pools, stage snapshot for clean rollback on persistence failure,
/// commit `cmd` at a strictly monotonic index, and persist.
pub(crate) async fn distributed_commit(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    cmd: ZonalCommand,
) -> Result<CommandResult, ExpressError> {
    let _local_guard = LOCAL_EXPRESS_COMMIT_LOCK
        .get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await;

    let ns_lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, EXPRESS_LOCK_OBJECT)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Failed to create Express commit lock: {e}")))?;
    let _dist_guard = ns_lock
        .get_write_lock_with_contended_hint(Duration::from_secs(30), true)
        .await
        .map_err(|e| {
            warn!(error = %e, "Failed to acquire cluster-wide S3 Express commit lock");
            ExpressError::ServiceUnavailable(format!("S3 Express commit lock contention timeout: {e}"))
        })?;

    sync_from_ecstore_authoritative(store, engine).await?;
    sync_same_az_expanded_pools(store, engine);

    let prev_state = engine.state.read().clone();
    let prev_idx = prev_state.applied_index;

    let result = engine.commit(cmd);
    if result.is_ok()
        && let Err(err) = persist_state_to_ecstore(store, engine).await
    {
        // Roll back local in-memory state cleanly so unpersisted commits can never leak phantom state!
        *engine.state.write() = prev_state;
        engine.commit_log.sync_index(prev_idx);
        return Err(err);
    }

    // Reclaim any matured, unreferenced GC segments asynchronously after releasing commit state
    let gc_candidates = if result.is_ok() {
        let now = now_unix_secs();
        let candidates = engine.state.write().collect_safe_gc_candidates(now);
        candidates
            .into_iter()
            .filter(|c| !engine.has_active_local_read_lease(c.bucket_instance_id, c.object_id, c.content_gen, now))
            .collect::<Vec<_>>()
    } else {
        Vec::new()
    };

    if !gc_candidates.is_empty() {
        let mut reclaimed_ids = Vec::with_capacity(gc_candidates.len());
        for cand in gc_candidates {
            for seg in &cand.segments {
                delete_segment_best_effort(store, engine, seg.pool_uuid, &seg.physical_key).await;
            }
            reclaimed_ids.push(cand.tx_id);
        }
        if !reclaimed_ids.is_empty()
            && engine
                .commit(ZonalCommand::GcReclaimCompleted { tx_ids: reclaimed_ids })
                .is_ok()
        {
            let _ = persist_state_to_ecstore(store, engine).await;
        }
    }

    result
}

/// Persist a cluster-wide revocation watermark update with lock-serialized read-merge-write
/// so concurrent revocations across cluster nodes never overwrite each other.
pub(crate) async fn publish_revocation_watermark(store: &Arc<ECStore>, engine: &ExpressEngine) -> Result<(), ExpressError> {
    let _local_guard = LOCAL_EXPRESS_COMMIT_LOCK
        .get_or_init(|| tokio::sync::Mutex::new(()))
        .lock()
        .await;

    let ns_lock = store
        .new_ns_lock(RUSTFS_META_BUCKET, EXPRESS_LOCK_OBJECT)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Failed to create revocation lock: {e}")))?;
    let _dist_guard = ns_lock
        .get_write_lock_with_contended_hint(Duration::from_secs(30), true)
        .await
        .map_err(|e| ExpressError::ServiceUnavailable(format!("Revocation lock timeout: {e}")))?;

    if let Some(remote_bytes) = read_meta_bytes_optional(store, EXPRESS_REVOCATION_META_KEY).await?
        && let Ok(remote_rev) = serde_json::from_slice::<RevocationWatermark>(&remote_bytes)
    {
        engine.sessions.merge_revocation_watermark(&remote_rev);
    }

    let rev_bytes = serde_json::to_vec(&engine.sessions.export_revocation_watermark())
        .map_err(|e| ExpressError::InternalError(format!("Failed to encode revocation watermark: {e}")))?;
    write_meta_bytes(store, EXPRESS_REVOCATION_META_KEY, rev_bytes).await
}

/// Write an immutable physical object segment directly to the target AZ pool in ECStore
/// (encrypted with immutable `DirectoryEncryptionIdentity` — NEVER persisting cleartext in `state.json`).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_physical_segment(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket_instance_id: Uuid,
    zone_id: &str,
    object_id: Uuid,
    segment_id: u32,
    plaintext: &[u8],
    encryption_alg: DirectorySseAlgorithm,
    kms_key_id: Option<&str>,
    bucket_key_enabled: bool,
) -> Result<PhysicalSegmentRef, ExpressError> {
    let pool_uuid = engine
        .zones
        .write()
        .select_write_pool_in_zone(zone_id, plaintext.len() as u64)?;
    let pool_idx = engine.zones.read().pool_index_for_uuid(pool_uuid).ok_or_else(|| {
        ExpressError::ServiceUnavailable(format!(
            "Selected AZ pool {pool_uuid} has no live ECStore pool index"
        ))
    })?;
    let attempt_id = Uuid::new_v4();
    let physical_key = internal_physical_key(bucket_instance_id, object_id, segment_id, attempt_id);
    let sha256_hex = faster_hex::hex_string(&Sha256::digest(plaintext));

    let enc_identity = DirectoryEncryptionIdentity {
        bucket_instance_id,
        object_id,
        segment_id,
        attempt_id,
        format_version: DirectoryEncryptionIdentity::FORMAT_V1,
    };
    let (ciphertext, enc_meta) = engine.encryption.seal_segment(
        &enc_identity,
        encryption_alg,
        kms_key_id,
        bucket_key_enabled,
        plaintext,
    )?;

    // Route encrypted immutable segment STRICTLY to the selected AZ pool in ECStore (I-03)!
    write_segment_to_pool(store, pool_idx, &physical_key, ciphertext).await?;

    Ok(PhysicalSegmentRef {
        segment_id,
        attempt_id,
        pool_uuid,
        set_idx: pool_idx,
        physical_key,
        layout_gen: 1,
        offset_in_object: 0,
        plain_len: plaintext.len() as u64,
        sha256_hex,
        encryption: Some(enc_meta),
        // Never persist plaintext bytes in state.json (all segments live encrypted in ECStore!)
        inline_bytes: None,
    })
}

/// Read an entire directory object or an arbitrary cross-segment inclusive byte range `[start, end]`
/// while holding a node-local read lease against GC (I-09) and verifying immutable segment decryption (I-08).
pub(crate) async fn read_directory_object_bytes(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket_instance_id: Uuid,
    entry: &DirectoryObjectEntry,
    byte_range: Option<(u64, u64)>,
    principal: &str,
    policy_epoch: u64,
) -> Result<Vec<u8>, ExpressError> {
    let now = now_unix_secs();
    let lease_id = engine.acquire_local_read_lease(bucket_instance_id, entry.object_id, entry.content_gen, 60, now);

    let read_result = async {
        if entry.logical_size == 0 {
            return Ok(Vec::new());
        }
        let (req_start, req_end_inclusive) = match byte_range {
            Some((s, e)) => {
                if s >= entry.logical_size || s > e {
                    return Err(ExpressError::Custom {
                        status: 416,
                        code: "InvalidRange".into(),
                        message: "The requested range is not satisfiable".into(),
                    });
                }
                (s, e.min(entry.logical_size - 1))
            }
            None => (0, entry.logical_size - 1),
        };

        let range_len = req_end_inclusive - req_start + 1;
        if range_len > MAX_SINGLE_APPEND_BYTES {
            return Err(ExpressError::EntityTooLarge(
                "Requested object read range exceeds single-buffer limit".into(),
            ));
        }
        let out_len = usize::try_from(range_len).unwrap_or(0);
        let mut out = Vec::new();
        out.try_reserve(out_len)
            .map_err(|_| ExpressError::ServiceUnavailable("Insufficient memory for requested object range".into()))?;

        for seg in &entry.segments {
            let seg_start = seg.offset_in_object;
            let seg_end = seg_start.saturating_add(seg.plain_len);
            if seg_end <= req_start || seg_start > req_end_inclusive {
                continue;
            }
            let seg_plain = if let Some(ref inline) = seg.inline_bytes
                && seg.encryption.as_ref().is_none_or(|m| m.algorithm == DirectorySseAlgorithm::Aes256)
            {
                inline.clone()
            } else {
                let pool_idx = engine
                    .zones
                    .read()
                    .pool_index_for_uuid(seg.pool_uuid)
                    .or(Some(seg.set_idx));
                let ct = read_segment_from_pool(store, pool_idx, &seg.physical_key).await?;
                if let Some(ref enc_meta) = seg.encryption {
                    let enc_id = DirectoryEncryptionIdentity {
                        bucket_instance_id,
                        object_id: entry.object_id,
                        segment_id: seg.segment_id,
                        attempt_id: seg.attempt_id,
                        format_version: enc_meta.format_version,
                    };
                    engine.encryption.open_segment(&enc_id, enc_meta, principal, policy_epoch, now, &ct)?
                } else {
                    ct
                }
            };

            let slice_start = usize::try_from(req_start.saturating_sub(seg_start)).unwrap_or(0);
            let slice_end = usize::try_from((req_end_inclusive + 1).min(seg_end).saturating_sub(seg_start))
                .unwrap_or(seg_plain.len())
                .min(seg_plain.len());
            if slice_start < slice_end {
                out.extend_from_slice(&seg_plain[slice_start..slice_end]);
            }
        }
        Ok(out)
    }
    .await;

    engine.release_local_read_lease(lease_id);
    read_result
}

/// High-level Directory Bucket operations facade invoked by gateway handlers & S3 Control dispatch.
pub(crate) struct ExpressUsecase;

impl ExpressUsecase {
    /// Resolve a bucket name or `--<az>--xa-s3` access point alias to a [`DirectoryTarget`].
    /// Zero overhead for ordinary general-purpose buckets that do not carry Express suffixes.
    pub(crate) async fn resolve_directory_target(
        context: Option<&AppContext>,
        bucket_or_ap: &str,
    ) -> Option<DirectoryTarget> {
        let candidate_dir = parse_directory_bucket_az(bucket_or_ap).is_some();
        let candidate_ap = validate_directory_access_point_name(bucket_or_ap, None).is_ok();
        if !candidate_dir && !candidate_ap {
            return None;
        }
        let engine = get_or_init_express_engine(context).await.ok()?;
        if candidate_ap {
            if let Some(ap) = Self::resolve_access_point_by_alias(context, bucket_or_ap).await {
                if engine.is_active_directory_bucket(&ap.bucket_name) {
                    return Some(DirectoryTarget {
                        bucket_name: ap.bucket_name.clone(),
                        via_access_point: true,
                        ap_record: Some(ap),
                    });
                }
            }
            return None;
        }
        if engine.is_active_directory_bucket(bucket_or_ap) {
            return Some(DirectoryTarget {
                bucket_name: bucket_or_ap.to_owned(),
                via_access_point: false,
                ap_record: None,
            });
        }
        if let Some(store) = current_object_store_handle_for_context(context) {
            let _ = sync_from_ecstore(&store, &engine).await;
            if engine.is_active_directory_bucket(bucket_or_ap) {
                return Some(DirectoryTarget {
                    bucket_name: bucket_or_ap.to_owned(),
                    via_access_point: false,
                    ap_record: None,
                });
            }
        }
        None
    }

    /// Fetch an active directory bucket record with linearizable read-index barrier.
    pub(crate) async fn get_active_bucket(
        context: Option<&AppContext>,
        bucket_name: &str,
    ) -> Result<DirectoryBucketRecord, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        engine.get_active_bucket(bucket_name)
    }

    /// Returns `true` if `bucket_name` is an active directory bucket (synchronizing from ECStore if needed).
    pub(crate) async fn is_directory_bucket(context: Option<&AppContext>, bucket_name: &str) -> bool {
        let Ok(engine) = get_or_init_express_engine(context).await else {
            return false;
        };
        if engine.is_active_directory_bucket(bucket_name) {
            return true;
        }
        // Only perform ECStore refresh for candidate `--x-s3` names so ordinary buckets pay ZERO overhead!
        if parse_directory_bucket_az(bucket_name).is_some()
            && let Some(store) = current_object_store_handle_for_context(context)
        {
            let _ = sync_from_ecstore(&store, &engine).await;
            return engine.is_active_directory_bucket(bucket_name);
        }
        false
    }

    /// Resolve an access point alias (`--<zone>--xa-s3`) to its backing `AccessPointRecord`.
    pub(crate) async fn resolve_access_point_by_alias(
        context: Option<&AppContext>,
        alias: &str,
    ) -> Option<AccessPointRecord> {
        let engine = get_or_init_express_engine(context).await.ok()?;
        if let Some(store) = current_object_store_handle_for_context(context) {
            let _ = sync_from_ecstore(&store, &engine).await;
        }
        let sm = engine.state.read();
        let key = sm.access_point_aliases.get(alias)?;
        sm.access_points.get(key).cloned()
    }

    /// Create an S3 Express One Zone directory bucket, checking legacy general-purpose collisions first.
    pub(crate) async fn create_directory_bucket(
        context: Option<&AppContext>,
        bucket_name: &str,
        location_name: &str,
        tags: BTreeMap<String, String>,
    ) -> Result<(Uuid, String), ExpressError> {
        let parsed = validate_directory_bucket_name(bucket_name)?;
        if parsed.az_id != location_name {
            return Err(ExpressError::InvalidBucketName(format!(
                "Bucket name AZ '{}' does not match Location.Name '{location_name}'",
                parsed.az_id
            )));
        }
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;

        // Protect legacy general-purpose buckets with `--x-s3` suffix (Invariant I-01)
        if store.get_bucket_info(bucket_name, &BucketOptions::default()).await.is_ok() {
            let _ = distributed_commit(
                &store,
                &engine,
                ZonalCommand::ReserveLegacyGeneralBucket {
                    bucket_name: bucket_name.to_owned(),
                },
            )
            .await;
            return Err(ExpressError::BucketAlreadyExists(format!(
                "Bucket '{bucket_name}' already exists as a legacy general-purpose bucket"
            )));
        }

        let (allowed_pools, topology_epoch) = {
            let reg = engine.zones.read();
            let pools = reg.active_pools_in_zone(location_name);
            (pools, reg.topology_epoch)
        };
        if allowed_pools.is_empty() {
            return Err(ExpressError::InvalidRequest(format!(
                "Availability Zone '{location_name}' is not configured on any active storage pool"
            )));
        }
        let primary_pool = allowed_pools[0];
        let instance_id = Uuid::new_v4();
        let res = distributed_commit(
            &store,
            &engine,
            ZonalCommand::CreateDirectoryBucket {
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: instance_id,
                account_id: engine.account_id.clone(),
                region: engine.region.clone(),
                zone_id: location_name.to_owned(),
                primary_pool_uuid: primary_pool,
                allowed_pool_uuids: allowed_pools,
                topology_epoch,
                tags,
                now_unix: now_unix_secs(),
            },
        )
        .await?;

        match res {
            CommandResult::BucketCreated {
                bucket_instance_id,
                arn,
            } => Ok((bucket_instance_id, arn)),
            _ => Err(ExpressError::InternalError("Unexpected CreateDirectoryBucket result".into())),
        }
    }

    /// Delete an empty directory bucket and revoke all sessions bound to its instance ID.
    pub(crate) async fn delete_directory_bucket(
        context: Option<&AppContext>,
        bucket_name: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        let _ = sync_from_ecstore(&store, &engine).await;
        let bucket = engine.get_active_bucket(bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteDirectoryBucket {
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
            },
        )
        .await?;
        engine.sessions.revoke_bucket_instance(bucket.bucket_instance_id);
        engine.encryption.invalidate_cache_for_bucket(bucket.bucket_instance_id);
        publish_revocation_watermark(&store, &engine).await?;
        Ok(())
    }

    /// List all active directory buckets in this region/account with HMAC-authenticated pagination.
    pub(crate) async fn list_directory_buckets(
        context: Option<&AppContext>,
        continuation_token: Option<&str>,
        max_directory_buckets: Option<usize>,
        region_filter: Option<&str>,
    ) -> Result<(Vec<DirectoryBucketRecord>, Option<String>), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let limit = max_directory_buckets.unwrap_or(1000).clamp(1, 1000);
        let account_id = &engine.account_id;
        let resume_after = continuation_token
            .map(|tok| engine.decode_directory_buckets_cursor(account_id, tok))
            .transpose()?;
        let sm = engine.state.read();
        let mut all: Vec<DirectoryBucketRecord> = sm
            .buckets
            .values()
            .filter(|b| {
                b.state == rustfs_s3express::state::DirectoryBucketState::Active
                    && b.account_id == *account_id
                    && region_filter.is_none_or(|reg| b.region.eq_ignore_ascii_case(reg))
            })
            .cloned()
            .collect();
        all.sort_by(|a, b| a.name.cmp(&b.name));

        let filtered: Vec<DirectoryBucketRecord> = if let Some(ref after) = resume_after {
            all.into_iter().filter(|b| b.name.as_str() > after.as_str()).collect()
        } else {
            all
        };
        if filtered.len() > limit {
            let page = filtered[..limit].to_vec();
            let next = page
                .last()
                .map(|b| engine.encode_directory_buckets_cursor(account_id, &b.name));
            Ok((page, next))
        } else {
            Ok((filtered, None))
        }
    }

    /// Issue a sealed AES-256-GCM S3 Express session (`CreateSession`).
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_session(
        context: Option<&AppContext>,
        bucket_or_ap: &str,
        principal: &str,
        parent_user: Option<String>,
        is_root: bool,
        parent_expiration_unix: Option<i64>,
        requested_mode: Option<SessionMode>,
        caller_can_write: bool,
        caller_can_read: bool,
        requested_encryption: SessionEncryptionSpec,
    ) -> Result<IssuedSession, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;

        let (bucket, ap_alias, scope_version) = if let Some(ap) = Self::resolve_access_point_by_alias(context, bucket_or_ap).await {
            let b = engine.get_active_bucket(&ap.bucket_name)?;
            (b, Some(ap.alias), ap.scope_version)
        } else {
            let b = engine.get_active_bucket(bucket_or_ap)?;
            (b, None, 0)
        };

        let mode = match requested_mode {
            Some(SessionMode::ReadWrite) => {
                if !caller_can_write && !is_root {
                    return Err(ExpressError::AccessDenied(
                        "Caller lacks ReadWrite permission for CreateSession".into(),
                    ));
                }
                SessionMode::ReadWrite
            }
            Some(SessionMode::ReadOnly) => {
                if !caller_can_read && !is_root {
                    return Err(ExpressError::AccessDenied(
                        "Caller lacks ReadOnly permission for CreateSession".into(),
                    ));
                }
                SessionMode::ReadOnly
            }
            None => {
                // AWS spec: when omitted, try ReadWrite first, fall back to ReadOnly!
                if caller_can_write || is_root {
                    SessionMode::ReadWrite
                } else if caller_can_read {
                    SessionMode::ReadOnly
                } else {
                    return Err(ExpressError::AccessDenied(
                        "Caller lacks s3express:CreateSession permission".into(),
                    ));
                }
            }
        };

        // Validate & resolve effective session encryption against bucket default & lifetime-bound KMS key
        let req_alg = requested_encryption
            .server_side_encryption
            .as_deref()
            .map(DirectorySseAlgorithm::parse_header)
            .transpose()?;
        let (eff_alg, eff_kms, eff_bkey) = resolve_and_validate_write_encryption(
            &bucket.encryption,
            bucket.lifetime_bound_kms_key.as_deref(),
            None,
            req_alg,
            requested_encryption.kms_key_id.as_deref(),
            requested_encryption.bucket_key_enabled,
        )?;
        let effective_enc = SessionEncryptionSpec {
            server_side_encryption: Some(eff_alg.as_str().to_owned()),
            kms_key_id: eff_kms,
            kms_context: requested_encryption.kms_context,
            bucket_key_enabled: Some(eff_bkey),
        };

        engine.issue_session(IssueSessionRequest {
            parent_principal: principal.to_owned(),
            parent_user,
            parent_is_root: is_root,
            parent_expiration_unix,
            account_id: bucket.account_id,
            region: bucket.region,
            bucket_name: bucket.name,
            bucket_instance_id: bucket.bucket_instance_id,
            zone_id: bucket.zone_id,
            access_point_alias: ap_alias,
            scope_version,
            mode,
            encryption: effective_enc,
            policy_epoch: bucket.config_generation,
            now_unix: now_unix_secs(),
            ttl_secs: None,
        })
    }

    /// Verify an incoming S3 Express session token for gateway authentication.
    /// Fails closed (`503 ServiceUnavailable`) if cluster revocation watermark cannot be read from ECStore.
    pub(crate) async fn verify_session_token(
        context: Option<&AppContext>,
        session_token: &str,
        expected_access_key_id: Option<&str>,
        bucket_or_ap: &str,
    ) -> Result<Arc<SealedSessionPayload>, ExpressError> {
        let engine = get_or_init_express_engine(context).await?;
        if let Some(store) = current_object_store_handle_for_context(context) {
            // Pull latest revocation watermark (fail closed on ECStore quorum loss!)
            if let Some(rev_bytes) = read_meta_bytes_optional(&store, EXPRESS_REVOCATION_META_KEY).await?
                && let Ok(remote_rev) = serde_json::from_slice::<RevocationWatermark>(&rev_bytes)
            {
                engine.sessions.merge_revocation_watermark(&remote_rev);
            }
            if !engine.is_active_directory_bucket(bucket_or_ap) {
                sync_from_ecstore(&store, &engine).await?;
            }
        }
        engine.verify_session(session_token, expected_access_key_id, bucket_or_ap, Some(now_unix_secs()))
    }

    /// Put or Append an object in a directory bucket.
    /// - Validates encryption headers against bucket config, lifetime KMS binding, and session encryption.
    /// - Precomputes CRC digests before discarding plaintext so `> 64 KiB` non-inline appends never corrupt CRCs.
    /// - Retries segment sealing cleanly if a concurrent append mutated the object's encryption identity.
    /// - Deletes pre-commit physical segment blobs on any failed `distributed_commit`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn put_or_append_object(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
        write_offset_bytes: Option<u64>,
        conditions: ObjectConditions,
        body: Vec<u8>,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        requested_sse: Option<DirectorySseAlgorithm>,
        requested_kms_key_id: Option<String>,
        requested_bucket_key: Option<bool>,
        session_encryption: Option<&SessionEncryptionSpec>,
        checksum_algorithm: Option<ExpressChecksumAlgorithm>,
        checksum_type: Option<ExpressChecksumType>,
        expected_checksum_b64: Option<&str>,
    ) -> Result<(CommandResult, DirectorySseAlgorithm, Option<String>, bool), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = engine.get_active_bucket(bucket_name)?;

        let (eff_alg, eff_kms, eff_bkey) = resolve_and_validate_write_encryption(
            &bucket.encryption,
            bucket.lifetime_bound_kms_key.as_deref(),
            session_encryption,
            requested_sse,
            requested_kms_key_id.as_deref(),
            requested_bucket_key,
        )?;

        let seg_checksum_raw = match (checksum_algorithm, expected_checksum_b64) {
            (Some(alg), Some(exp)) => Some(alg.verify_base64(&body, exp)?),
            (Some(alg), None) => Some(alg.compute_raw(&body)),
            (None, _) => None,
        };
        // Precompute CRCs over plaintext so non-inline appends (`inline_bytes == None`) can combine accurately
        let precomputed_crcs = if write_offset_bytes.is_some() && checksum_algorithm.is_none() && !body.is_empty() {
            Some(PrecomputedSegmentCrcs::compute(&body))
        } else {
            None
        };

        for attempt in 0..3u8 {
            if attempt > 0 {
                sync_from_ecstore(&store, &engine).await?;
            }
            let (target_object_id, next_seg_id) = {
                let sm = engine.state.read();
                if write_offset_bytes.is_some()
                    && let Some(b) = sm.buckets.get(bucket_name)
                    && let Some(obj) = b.objects.get(key)
                {
                    (obj.object_id, u32::try_from(obj.segments.len()).unwrap_or(0))
                } else {
                    (Uuid::new_v4(), 0)
                }
            };

            let new_segment = write_physical_segment(
                &store,
                &engine,
                bucket.bucket_instance_id,
                &bucket.zone_id,
                target_object_id,
                next_seg_id,
                &body,
                eff_alg,
                eff_kms.as_deref(),
                eff_bkey,
            )
            .await?;
            let seg_pool_uuid = new_segment.pool_uuid;
            let seg_phys_key = new_segment.physical_key.clone();

            let commit_res = distributed_commit(
                &store,
                &engine,
                ZonalCommand::PutObjectOrAppend {
                    bucket_name: bucket_name.to_owned(),
                    bucket_instance_id: bucket.bucket_instance_id,
                    object_id: target_object_id,
                    key: key.to_owned(),
                    write_offset_bytes,
                    expected_conditions: conditions.clone(),
                    new_segment,
                    content_type: content_type.clone(),
                    user_metadata: user_metadata.clone(),
                    encryption_algorithm: eff_alg,
                    kms_key_id: eff_kms.clone(),
                    bucket_key_enabled: eff_bkey,
                    checksum_algorithm,
                    checksum_type,
                    segment_checksum_raw: seg_checksum_raw.clone(),
                    segment_precomputed_crcs: precomputed_crcs.clone(),
                    promoted_base_segment: None,
                    now_unix: now_unix_secs(),
                },
            )
            .await;

            match commit_res {
                Ok(res) => return Ok((res, eff_alg, eff_kms, eff_bkey)),
                Err(ExpressError::Custom { ref code, .. }) if code == "RetryAppendSeal" && attempt < 2 => {
                    delete_segment_best_effort(&store, &engine, seg_pool_uuid, &seg_phys_key).await;
                    continue;
                }
                Err(err) => {
                    // Immediately delete orphaned pre-commit segment so failed writes leak 0 bytes!
                    delete_segment_best_effort(&store, &engine, seg_pool_uuid, &seg_phys_key).await;
                    return Err(err);
                }
            }
        }
        Err(ExpressError::ServiceUnavailable(
            "Concurrent append contention exceeded retry limit".into(),
        ))
    }

    /// Zero-copy atomic `RenameObject`.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn rename_object(
        context: Option<&AppContext>,
        bucket_name: &str,
        principal: &str,
        client_token: Option<String>,
        source_key: String,
        dest_key: String,
        source_conditions: ObjectConditions,
        dest_conditions: ObjectConditions,
    ) -> Result<CommandResult, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        let _ = sync_from_ecstore(&store, &engine).await;
        let bucket = engine.get_active_bucket(bucket_name)?;

        distributed_commit(
            &store,
            &engine,
            ZonalCommand::RenameObject {
                tx_id: Uuid::new_v4(),
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                principal: principal.to_owned(),
                client_token,
                source_key,
                dest_key,
                source_conditions,
                dest_conditions,
                now_unix: now_unix_secs(),
            },
        )
        .await
    }

    /// Get directory object metadata + bytes (optional inclusive byte range).
    pub(crate) async fn get_object(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
        byte_range: Option<(u64, u64)>,
        principal: &str,
    ) -> Result<(DirectoryObjectEntry, Vec<u8>), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = engine.get_active_bucket(bucket_name)?;
        let entry = bucket
            .objects
            .get(key)
            .cloned()
            .ok_or_else(|| ExpressError::NoSuchKey(key.to_owned()))?;
        let data = read_directory_object_bytes(
            &store,
            &engine,
            bucket.bucket_instance_id,
            &entry,
            byte_range,
            principal,
            bucket.config_generation,
        )
        .await?;
        Ok((entry, data))
    }

    /// Head directory object metadata (linearizable read).
    pub(crate) async fn head_object(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
    ) -> Result<DirectoryObjectEntry, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = engine.get_active_bucket(bucket_name)?;
        bucket
            .objects
            .get(key)
            .cloned()
            .ok_or_else(|| ExpressError::NoSuchKey(key.to_owned()))
    }

    /// Conditional `DeleteObject` (missing + Size/Mtime only -> 204; mismatch -> 412).
    pub(crate) async fn delete_object(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
        conditions: ObjectConditions,
    ) -> Result<bool, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        let _ = sync_from_ecstore(&store, &engine).await;
        let bucket = engine.get_active_bucket(bucket_name)?;
        let res = distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteObject {
                tx_id: Uuid::new_v4(),
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                key: key.to_owned(),
                conditions,
                now_unix: now_unix_secs(),
            },
        )
        .await?;
        Ok(matches!(res, CommandResult::Deleted { existed: true }))
    }

    /// Snapshot-isolated `ListObjectsV2` on a directory bucket with AP scope enforcement before pagination.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn list_objects_v2(
        context: Option<&AppContext>,
        bucket_name: &str,
        delimiter: Option<&str>,
        prefix: Option<&str>,
        start_after: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: usize,
        ap_scope: Option<&AccessPointScope>,
    ) -> Result<DirectoryListPage, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        engine.list_objects_v2(
            bucket_name,
            delimiter,
            prefix,
            start_after,
            continuation_token,
            max_keys,
            ap_scope,
            now_unix_secs(),
        )
    }

    /// CreateMultipartUpload on a directory bucket.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn create_multipart_upload(
        context: Option<&AppContext>,
        bucket_name: &str,
        key: &str,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        requested_sse: Option<DirectorySseAlgorithm>,
        requested_kms_key_id: Option<String>,
        requested_bucket_key: Option<bool>,
        session_encryption: Option<&SessionEncryptionSpec>,
        checksum_algorithm: Option<ExpressChecksumAlgorithm>,
        checksum_type: Option<ExpressChecksumType>,
    ) -> Result<(String, DirectorySseAlgorithm, Option<String>, bool), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = engine.get_active_bucket(bucket_name)?;

        let (eff_alg, eff_kms, eff_bkey) = resolve_and_validate_write_encryption(
            &bucket.encryption,
            bucket.lifetime_bound_kms_key.as_deref(),
            session_encryption,
            requested_sse,
            requested_kms_key_id.as_deref(),
            requested_bucket_key,
        )?;
        let upload_id = format!("exp-{}", Uuid::new_v4());
        let record = MultipartUploadRecord {
            upload_id: upload_id.clone(),
            bucket_instance_id: bucket.bucket_instance_id,
            key: key.to_owned(),
            object_id: Uuid::new_v4(),
            initiated_at_unix: now_unix_secs(),
            content_type,
            user_metadata,
            encryption_algorithm: eff_alg,
            kms_key_id: eff_kms.clone(),
            bucket_key_enabled: eff_bkey,
            checksum_algorithm,
            checksum_type,
            parts: BTreeMap::new(),
        };
        distributed_commit(&store, &engine, ZonalCommand::CreateMultipartUpload { record }).await?;
        Ok((upload_id, eff_alg, eff_kms, eff_bkey))
    }

    /// UploadPart on a directory bucket (returns `(etag, checksum_algorithm, checksum_raw)` and cleans up on commit error).
    pub(crate) async fn upload_part(
        context: Option<&AppContext>,
        bucket_name: &str,
        upload_id: &str,
        part_number: u32,
        body: Vec<u8>,
        expected_checksum_b64: Option<&str>,
    ) -> Result<(String, Option<ExpressChecksumAlgorithm>, Option<Vec<u8>>), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = engine.get_active_bucket(bucket_name)?;
        let upload = bucket
            .uploads
            .get(upload_id)
            .cloned()
            .ok_or_else(|| ExpressError::NoSuchUpload(upload_id.to_owned()))?;

        let checksum_raw = match (upload.checksum_algorithm, expected_checksum_b64) {
            (Some(alg), Some(exp)) => Some(alg.verify_base64(&body, exp)?),
            (Some(alg), None) => Some(alg.compute_raw(&body)),
            (None, _) => None,
        };

        let seg = write_physical_segment(
            &store,
            &engine,
            bucket.bucket_instance_id,
            &bucket.zone_id,
            upload.object_id,
            part_number,
            &body,
            upload.encryption_algorithm,
            upload.kms_key_id.as_deref(),
            upload.bucket_key_enabled,
        )
        .await?;
        let seg_pool = seg.pool_uuid;
        let seg_key = seg.physical_key.clone();
        let etag = format!("\"{}\"", &seg.sha256_hex[..32]);
        let part = MultipartPartRecord {
            part_number,
            etag: etag.clone(),
            size: body.len() as u64,
            last_modified_unix: now_unix_secs(),
            checksum_raw: checksum_raw.clone(),
            segment: seg,
        };
        if let Err(err) = distributed_commit(
            &store,
            &engine,
            ZonalCommand::UploadPart {
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                upload_id: upload_id.to_owned(),
                part,
            },
        )
        .await
        {
            delete_segment_best_effort(&store, &engine, seg_pool, &seg_key).await;
            return Err(err);
        }
        Ok((etag, upload.checksum_algorithm, checksum_raw))
    }

    /// CompleteMultipartUpload on a directory bucket.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn complete_multipart_upload(
        context: Option<&AppContext>,
        bucket_name: &str,
        upload_id: &str,
        requested_parts: Vec<(u32, String)>,
        requested_part_checksums: BTreeMap<u32, (ExpressChecksumAlgorithm, String)>,
        expected_mpu_object_size: Option<u64>,
        conditions: ObjectConditions,
    ) -> Result<CommandResult, ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = engine.get_active_bucket(bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::CompleteMultipartUpload {
                tx_id: Uuid::new_v4(),
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                upload_id: upload_id.to_owned(),
                requested_parts,
                requested_part_checksums,
                expected_mpu_object_size,
                conditions,
                now_unix: now_unix_secs(),
            },
        )
        .await
    }

    /// AbortMultipartUpload on a directory bucket.
    pub(crate) async fn abort_multipart_upload(
        context: Option<&AppContext>,
        bucket_name: &str,
        upload_id: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        let _ = sync_from_ecstore(&store, &engine).await;
        let bucket = engine.get_active_bucket(bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::AbortMultipartUpload {
                tx_id: Uuid::new_v4(),
                bucket_name: bucket_name.to_owned(),
                bucket_instance_id: bucket.bucket_instance_id,
                upload_id: upload_id.to_owned(),
                now_unix: now_unix_secs(),
            },
        )
        .await?;
        Ok(())
    }

    /// Put/Get/Delete Inventory & Metrics & Policy & Encryption configs cleanly.
    pub(crate) async fn put_bucket_inventory(
        context: Option<&AppContext>,
        bucket_name: &str,
        config: InventoryConfiguration,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        let id = config.id.clone();
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketInventory {
                bucket_name: bucket_name.to_owned(),
                config,
            },
        )
        .await?;
        // Generate an immediate consistent manifest snapshot so Inventory delivery is verifiable end-to-end
        let generated = { engine.state.read().generate_inventory_manifest(bucket_name, &id, now_unix_secs()) };
        if let Ok((manifest, csv_body)) = generated {
            let delivery_key = format!("s3express/inventory/{bucket_name}/{id}/{}.csv", manifest.job_id);
            let _ = write_meta_bytes(&store, &delivery_key, csv_body.into_bytes()).await;
            let _ = distributed_commit(
                &store,
                &engine,
                ZonalCommand::RecordInventoryManifest {
                    bucket_name: bucket_name.to_owned(),
                    manifest,
                },
            )
            .await;
        }
        Ok(())
    }

    pub(crate) async fn put_bucket_metrics(
        context: Option<&AppContext>,
        bucket_name: &str,
        config: MetricsConfiguration,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketMetrics {
                bucket_name: bucket_name.to_owned(),
                config,
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn put_bucket_encryption(
        context: Option<&AppContext>,
        bucket_name: &str,
        config: DirectoryBucketEncryptionConfig,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketEncryption {
                bucket_name: bucket_name.to_owned(),
                config,
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_encryption(
        context: Option<&AppContext>,
        bucket_name: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketEncryption {
                bucket_name: bucket_name.to_owned(),
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn put_bucket_policy(
        context: Option<&AppContext>,
        bucket_name: &str,
        policy_json: String,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = engine.get_active_bucket(bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketPolicy {
                bucket_name: bucket_name.to_owned(),
                policy_json,
            },
        )
        .await?;
        let new_gen = engine
            .state
            .read()
            .buckets
            .get(bucket_name)
            .map(|b| b.config_generation)
            .unwrap_or_else(|| bucket.config_generation.saturating_add(1));
        // Policy hardening immediately invalidates prior sessions & cached decryption keys across the cluster!
        engine.sessions.bump_bucket_policy_epoch(bucket.bucket_instance_id, new_gen);
        engine.encryption.invalidate_cache_for_bucket(bucket.bucket_instance_id);
        publish_revocation_watermark(&store, &engine).await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_policy(
        context: Option<&AppContext>,
        bucket_name: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        sync_from_ecstore(&store, &engine).await?;
        let bucket = engine.get_active_bucket(bucket_name)?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketPolicy {
                bucket_name: bucket_name.to_owned(),
            },
        )
        .await?;
        let new_gen = engine
            .state
            .read()
            .buckets
            .get(bucket_name)
            .map(|b| b.config_generation)
            .unwrap_or_else(|| bucket.config_generation.saturating_add(1));
        engine.sessions.bump_bucket_policy_epoch(bucket.bucket_instance_id, new_gen);
        engine.encryption.invalidate_cache_for_bucket(bucket.bucket_instance_id);
        publish_revocation_watermark(&store, &engine).await?;
        Ok(())
    }

    pub(crate) async fn put_bucket_lifecycle(
        context: Option<&AppContext>,
        bucket_name: &str,
        config: DirectoryLifecycleConfig,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::PutBucketLifecycle {
                bucket_name: bucket_name.to_owned(),
                config,
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_lifecycle(
        context: Option<&AppContext>,
        bucket_name: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketLifecycle {
                bucket_name: bucket_name.to_owned(),
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_inventory(
        context: Option<&AppContext>,
        bucket_name: &str,
        id: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketInventory {
                bucket_name: bucket_name.to_owned(),
                id: id.to_owned(),
            },
        )
        .await?;
        Ok(())
    }

    pub(crate) async fn delete_bucket_metrics(
        context: Option<&AppContext>,
        bucket_name: &str,
        id: &str,
    ) -> Result<(), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        distributed_commit(
            &store,
            &engine,
            ZonalCommand::DeleteBucketMetrics {
                bucket_name: bucket_name.to_owned(),
                id: id.to_owned(),
            },
        )
        .await?;
        Ok(())
    }

    /// Read raw bytes from either an active directory bucket OR a general-purpose ECStore bucket
    /// (used for `CopyObject` and `UploadPartCopy` across general<->directory boundaries).
    pub(crate) async fn read_copy_source_bytes(
        context: Option<&AppContext>,
        source_bucket: &str,
        source_key: &str,
        byte_range: Option<(u64, u64)>,
        principal: &str,
    ) -> Result<(Vec<u8>, String, String, BTreeMap<String, String>, i64), ExpressError> {
        if let Some(target) = Self::resolve_directory_target(context, source_bucket).await {
            let (entry, bytes) = Self::get_object(context, &target.bucket_name, source_key, byte_range, principal).await?;
            return Ok((
                bytes,
                entry.etag,
                entry.content_type,
                entry.user_metadata,
                entry.last_modified_unix,
            ));
        }
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let range = byte_range.map(|(s, e)| HTTPRangeSpec {
            is_suffix_length: false,
            start: s as i64,
            end: e as i64,
        });
        let mut reader = store
            .get_object_reader(source_bucket, source_key, range, HeaderMap::new(), &ObjectOptions::default())
            .await
            .map_err(|e| ExpressError::NoSuchKey(format!("{source_bucket}/{source_key}: {e}")))?;
        let info = reader.object_info.clone();
        // Enforce 5 GiB single-copy limit BEFORE buffering source bytes in memory (prevents OOM DoS!)
        let expected_len: u64 = match byte_range {
            Some((s, e)) => e.saturating_sub(s).saturating_add(1),
            None => u64::try_from(info.size.max(0)).unwrap_or(u64::MAX),
        };
        if expected_len > MAX_SINGLE_APPEND_BYTES {
            return Err(ExpressError::EntityTooLarge(format!(
                "Copy source exceeds maximum single-copy limit of {MAX_SINGLE_APPEND_BYTES} bytes"
            )));
        }
        let mut bytes = Vec::new();
        reader
            .stream
            .read_to_end(&mut bytes)
            .await
            .map_err(|e| ExpressError::InternalError(format!("Failed reading copy source: {e}")))?;
        let etag = info.etag.unwrap_or_default();
        let content_type = info
            .content_type
            .unwrap_or_else(|| "application/octet-stream".to_owned());
        let last_mod = info.mod_time.map(|t| t.unix_timestamp()).unwrap_or_else(now_unix_secs);
        let mut meta = BTreeMap::new();
        for (k, v) in info.user_defined.iter() {
            if let Some(stripped) = k.to_ascii_lowercase().strip_prefix("x-amz-meta-") {
                meta.insert(stripped.to_owned(), v.clone());
            }
        }
        Ok((bytes, etag, content_type, meta, last_mod))
    }

    pub(crate) async fn create_access_point(
        context: Option<&AppContext>,
        account_id: &str,
        name: &str,
        bucket_name: &str,
        scope: Option<AccessPointScope>,
        tags: BTreeMap<String, String>,
    ) -> Result<(String, String), ExpressError> {
        let store = current_object_store_handle_for_context(context)
            .ok_or_else(|| ExpressError::ServiceUnavailable("Object store not initialized".into()))?;
        let engine = get_or_init_express_engine(context).await?;
        let _ = sync_from_ecstore(&store, &engine).await;
        let bucket = engine.get_active_bucket(bucket_name)?;
        let arn = directory_access_point_arn(&bucket.region, account_id, name);
        let record = AccessPointRecord {
            name: name.to_owned(),
            alias: name.to_owned(),
            arn: arn.clone(),
            account_id: account_id.to_owned(),
            region: bucket.region,
            bucket_name: bucket.name,
            bucket_instance_id: bucket.bucket_instance_id,
            zone_id: bucket.zone_id,
            created_at_unix: now_unix_secs(),
            policy_json: None,
            scope,
            scope_version: 1,
            tags,
        };
        let res = distributed_commit(&store, &engine, ZonalCommand::CreateAccessPoint { record }).await?;
        match res {
            CommandResult::AccessPointCreated { arn, alias } => Ok((arn, alias)),
            _ => Err(ExpressError::InternalError("Unexpected CreateAccessPoint result".into())),
        }
    }
    /// Record per-bucket S3 Express request metrics for configured `MetricsConfiguration` rules
    /// and trigger opportunistic lifecycle expiration evaluation when due.
    pub(crate) fn record_bucket_metric(
        bucket_name: &str,
        key: Option<&str>,
        is_get: bool,
        is_put: bool,
        is_error: bool,
        bytes_uploaded: u64,
        bytes_downloaded: u64,
        latency_us: u64,
    ) {
        if let Some(engine) = global_express_engine() {
            let _ = (is_get, is_put);
            engine.state.write().record_metrics(
                bucket_name,
                key,
                None,
                if is_error { 400 } else { 200 },
                bytes_uploaded,
                bytes_downloaded,
                latency_us,
            );
        }
    }
}

async fn write_segment_to_pool(
    store: &Arc<ECStore>,
    pool_idx: usize,
    key: &str,
    bytes: Vec<u8>,
) -> Result<(), ExpressError> {
    let pool = store.pools.get(pool_idx).ok_or_else(|| {
        ExpressError::ServiceUnavailable(format!("Target AZ pool index {pool_idx} out of bounds"))
    })?;
    let mut reader = PutObjReader::from_vec(bytes);
    pool.put_object(RUSTFS_META_BUCKET, key, &mut reader, &ObjectOptions::default())
        .await
        .map_err(|e| ExpressError::InternalError(format!("AZ pool {pool_idx} segment write '{key}' failed: {e}")))?;
    Ok(())
}

async fn read_segment_from_pool(
    store: &Arc<ECStore>,
    pool_idx: Option<usize>,
    key: &str,
) -> Result<Vec<u8>, ExpressError> {
    if let Some(idx) = pool_idx
        && let Some(pool) = store.pools.get(idx)
    {
        match pool
            .get_object_reader(RUSTFS_META_BUCKET, key, None, HeaderMap::new(), &ObjectOptions::default())
            .await
        {
            Ok(mut reader) => {
                let mut out = Vec::new();
                reader
                    .stream
                    .read_to_end(&mut out)
                    .await
                    .map_err(|e| ExpressError::InternalError(format!("AZ pool {idx} segment stream '{key}' failed: {e}")))?;
                return Ok(out);
            }
            Err(pool_err) => {
                // Backward-compatible fallback for segments written via global metadata routing before pool pinning
                if let Ok(fallback) = read_meta_bytes(store, key).await {
                    return Ok(fallback);
                }
                return Err(ExpressError::NoSuchKey(format!(
                    "AZ pool {idx} segment read '{key}' failed: {pool_err}"
                )));
            }
        }
    }
    read_meta_bytes(store, key).await
}

async fn delete_segment_best_effort(store: &Arc<ECStore>, engine: &ExpressEngine, pool_uuid: Uuid, key: &str) {
    let pool_idx = engine.zones.read().pool_index_for_uuid(pool_uuid);
    if let Some(idx) = pool_idx
        && let Some(pool) = store.pools.get(idx)
    {
        if pool
            .delete_object(RUSTFS_META_BUCKET, key, ObjectOptions::default())
            .await
            .is_ok()
        {
            return;
        }
    }
    let _ = store.delete_object(RUSTFS_META_BUCKET, key, ObjectOptions::default()).await;
}

async fn write_meta_bytes(store: &Arc<ECStore>, key: &str, bytes: Vec<u8>) -> Result<(), ExpressError> {
    let mut reader = PutObjReader::from_vec(bytes);
    store
        .put_object(RUSTFS_META_BUCKET, key, &mut reader, &ObjectOptions::default())
        .await
        .map_err(|e| ExpressError::InternalError(format!("ECStore meta write '{key}' failed: {e}")))?;
    Ok(())
}

async fn read_meta_bytes(store: &Arc<ECStore>, key: &str) -> Result<Vec<u8>, ExpressError> {
    let mut reader = store
        .get_object_reader(RUSTFS_META_BUCKET, key, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .map_err(|e| ExpressError::NoSuchKey(format!("ECStore meta read '{key}' failed: {e}")))?;
    let mut out = Vec::new();
    reader
        .stream
        .read_to_end(&mut out)
        .await
        .map_err(|e| ExpressError::InternalError(format!("ECStore meta stream '{key}' failed: {e}")))?;
    Ok(out)
}

async fn read_meta_bytes_optional(store: &Arc<ECStore>, key: &str) -> Result<Option<Vec<u8>>, ExpressError> {
    match store
        .get_object_reader(RUSTFS_META_BUCKET, key, None, HeaderMap::new(), &ObjectOptions::default())
        .await
    {
        Ok(mut reader) => {
            let mut out = Vec::new();
            reader
                .stream
                .read_to_end(&mut out)
                .await
                .map_err(|e| ExpressError::InternalError(format!("ECStore meta stream '{key}' failed: {e}")))?;
            Ok(Some(out))
        }
        Err(err) => {
            let msg = err.to_string().to_ascii_lowercase();
            if msg.contains("not found")
                || msg.contains("no such")
                || msg.contains("does not exist")
                || msg.contains("volume not found")
            {
                Ok(None)
            } else {
                Err(ExpressError::ServiceUnavailable(format!(
                    "ECStore authoritative meta read '{key}' failed: {err}"
                )))
            }
        }
    }
}
