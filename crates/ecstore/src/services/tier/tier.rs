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
#![allow(unused_imports)]
#![allow(unused_variables)]
#![allow(unused_mut)]
#![allow(unused_assignments)]

use byteorder::{ByteOrder, LittleEndian};
use bytes::Bytes;
use futures::{FutureExt, StreamExt, stream::FuturesUnordered};
use http::HeaderMap;
use http::status::StatusCode;
use lazy_static::lazy_static;
use rand::{Rng, RngExt};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap, HashSet, hash_map::Entry},
    io::{self, Cursor},
    ops::Deref,
    panic::AssertUnwindSafe,
    sync::{
        Arc, LazyLock, Mutex, MutexGuard, RwLock as StdRwLock, Weak,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};
use time::OffsetDateTime;
use tokio::{
    select,
    sync::{Notify, RwLock},
    time::{Instant, interval, interval_at, timeout_at},
};
use tracing::{debug, error, info, warn};

pub use super::tier_proof::TierProofStatus;
use super::tier_proof::{CleanupTarget, ProofControl, ProofState, TierProofProgress};
use crate::error::{Error, Result, StorageError, stable_io_error};
use crate::services::tier::{
    tier_admin::TierCreds,
    tier_config::{TIER_CREDENTIAL_REDACTED, TierConfig, TierType, TierWasabi},
    tier_handlers::{ERR_TIER_ALREADY_EXISTS, ERR_TIER_NAME_NOT_UPPERCASE, ERR_TIER_NOT_FOUND, ERR_TIER_RESERVED_NAME},
    warm_backend::{
        TransitionCandidateProbe, ValidationProbe, WARM_BACKEND_PROBE_TIMEOUT, WarmBackend, check_warm_backend,
        check_warm_backend_until, new_warm_backend,
    },
};
use crate::storage_api_contracts::{
    bucket::BucketOperations,
    list::{ListOperations, StorageListObjectVersionsInfo, StorageListObjectsV2Info, StorageObjectInfoOrErr, StorageWalkOptions},
    namespace::NamespaceLocking,
    object::{
        DeletedObject, EcstoreObjectIO, EcstoreObjectOperations, HTTPPreconditions, ObjectIO, ObjectOperations, ObjectToDelete,
    },
    range::HTTPRangeSpec,
};
use crate::{
    bucket::lifecycle::{
        get_lifecycle_config,
        tier_delete_journal::{TIER_DELETE_JOURNAL_PREFIX, decode_tier_delete_journal_entry},
        transition_transaction::{TRANSITION_TRANSACTION_RECORD_PREFIX, decode_transition_transaction_record},
    },
    cluster::rpc::peer_rest_client::{PeerRestClient, PeerTierMutationState, tier_mutation_error_is_definitely_rejected},
    config::com::{CONFIG_PREFIX, read_config, read_config_with_metadata},
    disk::{MIGRATING_META_BUCKET, RUSTFS_META_BUCKET},
    layout::endpoints::EndpointServerPools,
    object_api::{GetObjectReader, ObjectInfo, ObjectOptions, PutObjReader},
    runtime::sources as runtime_sources,
    set_disk::get_lock_acquire_timeout,
    store::ECStore,
};
use rustfs_filemeta::FileInfo;
use rustfs_gateway_types::persistence::PersistedLifecycleConfiguration;
use rustfs_rio::HashReader;
use rustfs_s3_client::{admin_handler_utils::AdminError, provider_versions::ProviderVersionCapabilities};
use rustfs_s3_types::S3ErrorCode;
use rustfs_utils::path::{SLASH_SEPARATOR, path_join};

use super::{
    tier_handlers::{ERR_TIER_BUCKET_NOT_FOUND, ERR_TIER_CONNECT_ERR, ERR_TIER_INVALID_CREDENTIALS, ERR_TIER_PERM_ERR},
    tier_mutation_intent::{
        TierMutationDigest, TierMutationIntent, TierMutationIntentKind, TierMutationIntentState, TierMutationIntentTarget,
        acquire_tier_mutation_mutex, advance_tier_coordinator_mutation_intent_record_idempotent,
        advance_tier_mutation_intent_record_idempotent, delete_tier_coordinator_mutation_intent_record_if_current,
        delete_tier_mutation_intent_record_if_current, list_tier_coordinator_mutation_intent_records,
        list_tier_mutation_intent_records, load_tier_coordinator_mutation_intent_record_with_etag,
        load_tier_mutation_intent_record_with_etag, save_tier_coordinator_mutation_intent_record_if_absent,
        save_tier_mutation_intent_record_if_current,
    },
    warm_backend::WarmBackendImpl,
};

const TIER_CFG_REFRESH: Duration = Duration::from_secs(15 * 60);
const TIER_PROOF_GC_INTERVAL: Duration = Duration::from_secs(60);
const TIER_PROOF_GC_PAGE_DELAY: Duration = Duration::from_secs(5);
const TIER_OPERATION_DRAIN_TIMEOUT: Duration = Duration::from_secs(30);
const TIER_REMOTE_VALIDATION_TIMEOUT: Duration = Duration::from_secs(30);
pub(crate) const TIER_MUTATION_PEER_RPC_TIMEOUT: Duration = Duration::from_secs(30);
const TIER_MUTATION_PEER_FANOUT_TIMEOUT: Duration = Duration::from_secs(30);
const TIER_MUTATION_PEER_FANOUT_CONCURRENCY: usize = 4;
const TIER_DELETION_CHECK_TIMEOUT: Duration = Duration::from_secs(10);
const TIER_DELETION_CHECK_SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(5);
const TIER_REFERENCE_PROOF_LIST_LIMIT: i32 = 1000;
const TIER_REFERENCE_PROOF_PHYSICAL_WALK_CONCURRENCY: usize = 4;
const TIER_MUTATION_INTENT_RECOVERY_SCAN_LIMIT: usize = 1000;
const TIER_MUTATION_INTENT_TTL: Duration = Duration::from_secs(15 * 60);
const TIER_MUTATION_TOMBSTONE_CLOCK_SKEW: Duration = Duration::from_secs(5 * 60);
const TIER_MUTATION_BLOCK_MESSAGE: &str = "Remote tier configuration is being replaced";
const TIER_MUTATION_REFRESH_RETRY_BASE: Duration = Duration::from_secs(1);
const TIER_MUTATION_REFRESH_RETRY_CAP: Duration = Duration::from_secs(30);
const EVENT_TIER_CONFIG_REFRESH: &str = "tier_config_refresh";
pub(super) const LOG_COMPONENT_ECSTORE: &str = "ecstore";
pub(super) const LOG_SUBSYSTEM_TIER: &str = "tier";

/// Advisory local evidence only; DELETE always reruns its authoritative proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct TierDeletionCheck {
    pub tier_name: String,
    pub proof_complete: bool,
    pub scan_status: TierDeletionScanStatus,
    pub reasons: Vec<TierDeletionReason>,
    pub remote: TierDeletionRemote,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TierDeletionScanStatus {
    Complete,
    StoppedAfterBlocker,
    Incomplete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TierDeletionReason {
    pub kind: TierDeletionReasonKind,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum TierDeletionReasonKind {
    LifecycleReference,
    LiveTransitionedVersion,
    CleanupPending,
    TransitionPending,
    ProofIncomplete,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct TierDeletionRemote {
    pub state: TierDeletionRemoteState,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum TierDeletionRemoteState {
    NotChecked,
}

impl TierDeletionCheck {
    fn from_evidence(tier_name: &str, evidence: Result<Option<TierDeletionReasonKind>>) -> Self {
        let (scan_status, reason) = match evidence {
            Ok(None) => (TierDeletionScanStatus::Complete, None),
            Ok(Some(reason)) => (TierDeletionScanStatus::StoppedAfterBlocker, Some(reason)),
            Err(_) => (TierDeletionScanStatus::Incomplete, Some(TierDeletionReasonKind::ProofIncomplete)),
        };
        Self {
            tier_name: tier_name.to_string(),
            proof_complete: scan_status == TierDeletionScanStatus::Complete,
            scan_status,
            reasons: reason.into_iter().map(|kind| TierDeletionReason { kind }).collect(),
            remote: TierDeletionRemote {
                state: TierDeletionRemoteState::NotChecked,
            },
        }
    }
}

type TierReferenceProofWalkOptions = StorageWalkOptions<fn(&rustfs_filemeta::FileInfo) -> bool>;

fn delayed_tier_refresh_interval(period: Duration) -> tokio::time::Interval {
    interval_at(Instant::now() + period, period)
}

fn tier_mutation_refresh_retry_delay(retry_attempt: u32) -> Duration {
    let multiplier = 1_u32 << retry_attempt.min(5);
    TIER_MUTATION_REFRESH_RETRY_BASE
        .checked_mul(multiplier)
        .unwrap_or(TIER_MUTATION_REFRESH_RETRY_CAP)
        .min(TIER_MUTATION_REFRESH_RETRY_CAP)
}

#[cfg(test)]
struct TierDriverBuildBarrier {
    tier_name: String,
    arrived: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

#[cfg(test)]
static TIER_DRIVER_BUILD_BARRIER: LazyLock<Mutex<Option<Arc<TierDriverBuildBarrier>>>> = LazyLock::new(|| Mutex::new(None));

#[cfg(test)]
pub(crate) type TierDriverTestFactory =
    Arc<dyn Fn(&TierConfig) -> std::result::Result<WarmBackendImpl, AdminError> + Send + Sync + 'static>;

#[cfg(test)]
tokio::task_local! {
    pub(crate) static TIER_DRIVER_TEST_FACTORY: TierDriverTestFactory;
}

#[cfg(test)]
tokio::task_local! {
    static TIER_REFERENCE_PROOF_TEST_BARRIER: Arc<TierDriverBuildBarrier>;
}

#[cfg(test)]
struct TierDriverBuildBarrierGuard;

#[cfg(test)]
impl Drop for TierDriverBuildBarrierGuard {
    fn drop(&mut self) {
        *lock_unpoisoned(&TIER_DRIVER_BUILD_BARRIER) = None;
    }
}

#[cfg(test)]
fn install_tier_driver_build_barrier(tier_name: &str) -> (Arc<TierDriverBuildBarrier>, TierDriverBuildBarrierGuard) {
    let barrier = Arc::new(TierDriverBuildBarrier {
        tier_name: tier_name.to_string(),
        arrived: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    });
    *lock_unpoisoned(&TIER_DRIVER_BUILD_BARRIER) = Some(barrier.clone());
    (barrier, TierDriverBuildBarrierGuard)
}

#[cfg(test)]
fn tier_reference_proof_test_barrier() -> Arc<TierDriverBuildBarrier> {
    Arc::new(TierDriverBuildBarrier {
        tier_name: String::new(),
        arrived: tokio::sync::Notify::new(),
        release: tokio::sync::Semaphore::new(0),
    })
}

fn tier_validation_timeout(message: impl Into<String>) -> AdminError {
    let mut err = ERR_TIER_BACKEND_IN_USE.clone();
    err.message = message.into();
    err
}

#[cfg(test)]
async fn wait_for_tier_driver_build_barrier(tier_name: &str) {
    #[cfg(test)]
    let test_barrier = { lock_unpoisoned(&TIER_DRIVER_BUILD_BARRIER).clone() };
    if let Some(barrier) = test_barrier
        && barrier.tier_name == tier_name
    {
        barrier.arrived.notify_one();
        barrier
            .release
            .acquire()
            .await
            .expect("tier driver build test barrier should stay open")
            .forget();
    }
}

async fn construct_warm_backend(tier: &TierConfig) -> std::result::Result<WarmBackendImpl, AdminError> {
    #[cfg(test)]
    if let Ok(result) = TIER_DRIVER_TEST_FACTORY.try_with(|factory| factory(tier)) {
        return result;
    }
    new_warm_backend(tier, false).await
}

async fn build_warm_backend(tier: &TierConfig, probe: bool) -> std::result::Result<WarmBackendImpl, AdminError> {
    build_warm_backend_with_deadline(tier, probe, None).await
}

async fn build_warm_backend_with_deadline(
    tier: &TierConfig,
    probe: bool,
    deadline: Option<Instant>,
) -> std::result::Result<WarmBackendImpl, AdminError> {
    async move {
        #[cfg(test)]
        {
            let wait = wait_for_tier_driver_build_barrier(&tier.name);
            if let Some(deadline) = deadline {
                timeout_at(deadline, wait)
                    .await
                    .map_err(|_| tier_validation_timeout("Timed out preparing the remote tier backend"))?;
            } else {
                wait.await;
            }
        }

        let driver = if let Some(deadline) = deadline {
            timeout_at(deadline, construct_warm_backend(tier))
                .await
                .map_err(|_| tier_validation_timeout("Timed out preparing the remote tier backend"))??
        } else {
            construct_warm_backend(tier).await?
        };
        if probe {
            if let Some(deadline) = deadline {
                check_warm_backend_until(Some(&driver), deadline).await?;
            } else {
                check_warm_backend(Some(&driver)).await?;
            }
        }
        Ok(driver)
    }
    .boxed()
    .await
}

const TIER_CONFIG_LEGACY_FILE: &str = "tier-config.json";
pub const TIER_CONFIG_FILE: &str = "tier-config.bin";
pub const TIER_CONFIG_FORMAT: u16 = 1;
pub const TIER_CONFIG_V1: u16 = 1;
pub const TIER_CONFIG_VERSION: u16 = 2;

const EXTERNAL_TIER_TYPE_UNSUPPORTED: i32 = 0;
const EXTERNAL_TIER_TYPE_S3: i32 = 1;
const EXTERNAL_TIER_TYPE_AZURE: i32 = 2;
const EXTERNAL_TIER_AZURE_BLOB_ENDPOINT_SENTINEL: &str = "rustfs-azure-blob-v1:";
const EXTERNAL_TIER_TYPE_GCS: i32 = 3;
const EXTERNAL_TIER_TYPE_MINIO: i32 = 4;
const EXTERNAL_TIER_VERSION_WASABI_V1: &str = "rustfs-wasabi-v1";
const EXTERNAL_TIER_WASABI_ENDPOINT_SENTINEL: &str = "rustfs-wasabi-v1:";
const TIER_BACKEND_IDENTITY_VERSION: u8 = 2;
const _TIER_CFG_REFRESH_AT_HDR: &str = "X-RustFS-TierCfg-RefreshedAt";

lazy_static! {
    pub static ref ERR_TIER_MISSING_CREDENTIALS: AdminError = AdminError {
        code: "XRustFSAdminTierMissingCredentials".to_string(),
        message: "Specified remote credentials are empty".to_string(),
        status_code: StatusCode::FORBIDDEN,
    };
    pub static ref ERR_TIER_BACKEND_IN_USE: AdminError = AdminError {
        code: "XRustFSAdminTierBackendInUse".to_string(),
        message: "Specified remote tier is already in use".to_string(),
        status_code: StatusCode::CONFLICT,
    };
    pub static ref ERR_TIER_TYPE_UNSUPPORTED: AdminError = AdminError {
        code: "XRustFSAdminTierTypeUnsupported".to_string(),
        message: "Specified tier type is unsupported".to_string(),
        status_code: StatusCode::BAD_REQUEST,
    };
    pub static ref ERR_TIER_BACKEND_NOT_EMPTY: AdminError = AdminError {
        code: "XRustFSAdminTierBackendNotEmpty".to_string(),
        message: "Specified remote backend is not empty".to_string(),
        status_code: StatusCode::BAD_REQUEST,
    };
    pub static ref ERR_TIER_INVALID_CONFIG: AdminError = AdminError {
        code: "XRustFSAdminTierInvalidConfig".to_string(),
        message: "Unable to setup remote tier, check tier configuration".to_string(),
        status_code: StatusCode::BAD_REQUEST,
    };
}

fn tier_invalid_config(message: impl Into<String>) -> AdminError {
    let mut err = ERR_TIER_INVALID_CONFIG.clone();
    err.message = message.into();
    err
}

fn normalize_add_tier_name_fields(
    canonical_name: &mut String,
    nested_name: &mut String,
    provider: &str,
) -> std::result::Result<(), AdminError> {
    if !canonical_name.is_empty() && !nested_name.is_empty() && canonical_name.as_str() != nested_name.as_str() {
        return Err(tier_invalid_config(format!(
            "TierConfig.Name conflicts with the legacy {provider}.name field"
        )));
    }
    let resolved_name = if canonical_name.is_empty() {
        nested_name.clone()
    } else {
        canonical_name.clone()
    };
    if resolved_name.is_empty() {
        return Err(tier_invalid_config("Remote tier name is empty"));
    }
    canonical_name.clone_from(&resolved_name);
    nested_name.clone_from(&resolved_name);
    Ok(())
}

fn normalize_s3_gcs_add_tier_name(config: &mut TierConfig) -> std::result::Result<(), AdminError> {
    match config.tier_type {
        TierType::S3 => {
            if let Some(s3) = config.s3.as_mut() {
                normalize_add_tier_name_fields(&mut config.name, &mut s3.name, "S3")?;
            }
        }
        TierType::GCS => {
            if let Some(gcs) = config.gcs.as_mut() {
                normalize_add_tier_name_fields(&mut config.name, &mut gcs.name, "GCS")?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn credential_is_redacted(value: &str) -> bool {
    value.trim() == TIER_CREDENTIAL_REDACTED
}

fn validate_static_tier_credentials(access_key: &str, secret_key: &str) -> std::result::Result<(), AdminError> {
    if access_key.is_empty() || secret_key.is_empty() || credential_is_redacted(access_key) || credential_is_redacted(secret_key)
    {
        return Err(ERR_TIER_MISSING_CREDENTIALS.clone());
    }
    Ok(())
}

fn tier_creds_request_aws_role(creds: &TierCreds) -> bool {
    creds.aws_role || !creds.aws_role_web_identity_token_file.is_empty() || !creds.aws_role_arn.is_empty()
}

fn s3_config_requests_aws_role(config: &crate::services::tier::tier_config::TierS3) -> bool {
    config.aws_role
        || !config.aws_role_web_identity_token_file.is_empty()
        || !config.aws_role_arn.is_empty()
        || !config.aws_role_session_name.is_empty()
        || config.aws_role_duration_seconds != 0
}

fn reject_unsupported_aws_role() -> AdminError {
    tier_invalid_config("AWS role and web identity credentials are not supported for remote tiers")
}

fn validate_gcs_credentials_json(credentials: &str) -> std::result::Result<(), AdminError> {
    if credentials.is_empty() || credential_is_redacted(credentials) {
        return Err(ERR_TIER_MISSING_CREDENTIALS.clone());
    }
    let value: serde_json::Value = serde_json::from_str(credentials)
        .map_err(|_| tier_invalid_config("GCS credentials must be valid service account JSON"))?;
    if value.get("type").and_then(serde_json::Value::as_str) != Some("service_account") {
        return Err(tier_invalid_config("GCS credentials must describe a service account"));
    }
    Ok(())
}

fn validate_azure_supported_options(
    azure: &crate::services::tier::tier_config::TierAzure,
) -> std::result::Result<(), AdminError> {
    let sp_auth_set =
        !azure.sp_auth.tenant_id.is_empty() || !azure.sp_auth.client_id.is_empty() || !azure.sp_auth.client_secret.is_empty();
    if !azure.storage_class.is_empty() || sp_auth_set {
        return Err(tier_invalid_config(
            "Azure remote tiers do not support storageClass or spAuth yet; leave both unset",
        ));
    }
    Ok(())
}

fn validate_tier_config_credentials(config: &TierConfig) -> std::result::Result<(), AdminError> {
    match config.tier_type {
        TierType::S3 => {
            if let Some(s3) = config.s3.as_ref() {
                if s3_config_requests_aws_role(s3) {
                    return Err(reject_unsupported_aws_role());
                }
                validate_static_tier_credentials(&s3.access_key, &s3.secret_key)?;
            }
        }
        TierType::Wasabi => {
            if let Some(backend) = config.wasabi.as_ref() {
                validate_static_tier_credentials(&backend.access_key, &backend.secret_key)?;
            }
        }
        TierType::RustFS => {
            if let Some(backend) = config.rustfs.as_ref() {
                validate_static_tier_credentials(&backend.access_key, &backend.secret_key)?;
            }
        }
        TierType::MinIO => {
            if let Some(backend) = config.minio.as_ref() {
                validate_static_tier_credentials(&backend.access_key, &backend.secret_key)?;
            }
        }
        TierType::Aliyun => {
            if let Some(backend) = config.aliyun.as_ref() {
                validate_static_tier_credentials(&backend.access_key, &backend.secret_key)?;
            }
        }
        TierType::Tencent => {
            if let Some(backend) = config.tencent.as_ref() {
                validate_static_tier_credentials(&backend.access_key, &backend.secret_key)?;
            }
        }
        TierType::Huaweicloud => {
            if let Some(backend) = config.huaweicloud.as_ref() {
                validate_static_tier_credentials(&backend.access_key, &backend.secret_key)?;
            }
        }
        TierType::Azure => {
            if let Some(backend) = config.azure.as_ref() {
                validate_azure_supported_options(backend)?;
                validate_static_tier_credentials(&backend.access_key, &backend.secret_key)?;
            }
        }
        TierType::GCS => {
            if let Some(gcs) = config.gcs.as_ref() {
                validate_gcs_credentials_json(&gcs.creds)?;
            }
        }
        TierType::R2 => {
            if let Some(backend) = config.r2.as_ref() {
                validate_static_tier_credentials(&backend.access_key, &backend.secret_key)?;
            }
        }
        TierType::Unsupported => {}
    }
    Ok(())
}

fn merge_static_tier_credentials(
    access_key: &mut String,
    secret_key: &mut String,
    creds: &TierCreds,
) -> std::result::Result<(), AdminError> {
    if tier_creds_request_aws_role(creds) {
        return Err(reject_unsupported_aws_role());
    }
    if !creds.creds_json.is_empty() {
        return Err(tier_invalid_config("GCS credentials cannot be used with this remote tier type"));
    }
    match (creds.access_key.is_empty(), creds.secret_key.is_empty()) {
        (true, true) => {}
        (false, false) => {
            validate_static_tier_credentials(&creds.access_key, &creds.secret_key)?;
            access_key.clone_from(&creds.access_key);
            secret_key.clone_from(&creds.secret_key);
        }
        _ => return Err(ERR_TIER_MISSING_CREDENTIALS.clone()),
    }
    validate_static_tier_credentials(access_key, secret_key)
}

/// Redacted configurations and their revisions from one durable read.
pub struct TierDirectorySnapshot {
    pub configs: Vec<TierConfig>,
    pub revision: Option<[u8; 32]>,
    pub credential_etags: BTreeMap<String, String>,
}

// The full configuration must stay inside ecstore. The public revision must
// not permit testing guesses about low-entropy credentials offline.
fn tier_credential_etag(tier: &TierConfig, deployment: uuid::Uuid, key: &[u8]) -> io::Result<String> {
    let scope = ("rustfs.admin.v5.tier-credentials.v1", deployment, &tier.name, tier);
    let bytes = serde_json::to_vec(&scope).map_err(io::Error::other)?;
    let revision = rustfs_utils::crypto::hmac_sha256(key, bytes);
    Ok(format!("\"{}\"", faster_hex::hex_string(&revision)))
}

#[derive(Serialize, Deserialize)]
pub struct TierConfigMgr {
    #[serde(skip)]
    pub driver_cache: HashMap<String, WarmBackendImpl>,
    pub tiers: HashMap<String, TierConfig>,
    pub last_refreshed_at: OffsetDateTime,
}

type SharedWarmBackend = Arc<dyn WarmBackend + Send + Sync + 'static>;

#[derive(Default)]
struct TierDriverRuntime {
    generations: HashMap<String, Arc<TierDriverGeneration>>,
    draining: HashMap<String, u64>,
    prepared_mutation_blocks: HashMap<String, uuid::Uuid>,
    committed_mutation_blocks: HashMap<String, HashSet<uuid::Uuid>>,
    /// Committed mutation IDs that this node has already published and fully
    /// settled (mapped to `expires_at_unix_nanos` for bounded pruning after
    /// tombstone GC). Retained unexpired peer tombstones whose IDs are in this
    /// map must not re-fence this node or re-trigger peer Commit replay storms
    /// after subsequent mutations advance `tier-config.bin` (including A->B->A
    /// credential restores that reuse content-derived ETags).
    settled_committed_mutations: HashMap<uuid::Uuid, i64>,
    last_published_config_etag: Option<String>,
    mutation_blocks_revision: u64,
    next_generation: u64,
    next_drain_epoch: u64,
    admin_updates: Arc<tokio::sync::Mutex<()>>,
    mutation_refresh: Arc<Notify>,
}

struct TierDriverRegistryEntry {
    manager: Weak<RwLock<TierConfigMgr>>,
    runtime: Arc<Mutex<TierDriverRuntime>>,
}

struct TierPublishTransition {
    runtime: Arc<Mutex<TierDriverRuntime>>,
    tokens: Vec<(String, u64)>,
    revoked: HashMap<String, Arc<TierDriverGeneration>>,
    replaced_destinations: HashMap<String, TierConfig>,
    mutation_block_allowance: Option<MutationBlockAllowance>,
    published: bool,
}

#[derive(Clone)]
struct MutationBlockAllowance {
    mutation_ids: HashSet<uuid::Uuid>,
    revision: u64,
}

#[derive(Debug, Clone)]
struct RecoveredTierMutationIntent {
    intent: TierMutationIntent,
    has_peer_record: bool,
    has_coordinator_record: bool,
    peer_state: Option<TierMutationIntentState>,
    coordinator_state: Option<TierMutationIntentState>,
}

impl RecoveredTierMutationIntent {
    fn is_peer_only_terminal(&self) -> bool {
        self.has_peer_record && !self.has_coordinator_record && self.intent.state != TierMutationIntentState::Prepared
    }
}

struct TierMutationRecoverySnapshot {
    coordinator_intents: Vec<TierMutationIntent>,
    intents: Vec<RecoveredTierMutationIntent>,
    allowance: MutationBlockAllowance,
    has_committed_mutation_blocks: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TierReloadOutcome {
    Converged,
    RecoveryDeferred,
}

#[derive(Debug)]
struct CommittedMutationRecoveryPlan {
    replay_order: Vec<uuid::Uuid>,
    coordinator_cleanup_order: Vec<uuid::Uuid>,
    peer_cleanup_order: Vec<uuid::Uuid>,
}

impl TierMutationRecoverySnapshot {
    fn requires_config_lock(&self) -> bool {
        self.has_committed_mutation_blocks
            || self.intents.iter().any(|recovered| {
                recovered.has_coordinator_record
                    || (recovered.has_peer_record && recovered.intent.state == TierMutationIntentState::Prepared)
            })
    }

    fn allowance(&self) -> MutationBlockAllowance {
        self.allowance.clone()
    }

    fn committed_intents(&self) -> impl Iterator<Item = &RecoveredTierMutationIntent> {
        self.intents.iter().filter(|recovered| {
            recovered.intent.state == TierMutationIntentState::Committed
                && (!recovered.is_peer_only_terminal() || self.allowance.mutation_ids.contains(&recovered.intent.mutation_id))
        })
    }

    fn is_quiescent(&self) -> bool {
        self.allowance.mutation_ids.is_empty() && self.intents.iter().all(RecoveredTierMutationIntent::is_peer_only_terminal)
    }
}

struct PreparedTierDriver {
    tier_name: String,
    tier_config: TierConfig,
    config_fingerprint: TierDriverFingerprint,
    backend_identity: TierDestinationId,
    exact_get_delete: bool,
    driver: SharedWarmBackend,
}

impl TierPublishTransition {
    async fn wait_for_active_leases(&self) -> std::result::Result<(), AdminError> {
        self.wait_for_active_leases_until(Instant::now() + TIER_OPERATION_DRAIN_TIMEOUT)
            .await
    }

    async fn wait_for_active_leases_until(&self, deadline: Instant) -> std::result::Result<(), AdminError> {
        for generation in self.revoked.values() {
            if timeout_at(deadline, generation.wait_for_no_active_leases()).await.is_err() {
                let mut err = ERR_TIER_BACKEND_IN_USE.clone();
                err.message = "Timed out waiting for active remote tier operations to finish".to_string();
                return Err(err);
            }
        }
        Ok(())
    }

    async fn ensure_replaced_destinations_are_empty(&self) -> std::result::Result<(), AdminError> {
        ensure_replaced_destinations_are_empty(&self.replaced_destinations, &self.revoked).await
    }
}

async fn ensure_replaced_destinations_are_empty(
    replaced_destinations: &HashMap<String, TierConfig>,
    revoked: &HashMap<String, Arc<TierDriverGeneration>>,
) -> std::result::Result<(), AdminError> {
    let deadline = Instant::now() + TIER_REMOTE_VALIDATION_TIMEOUT;
    for (tier_name, old_config) in replaced_destinations {
        let prepared;
        let driver = match revoked.get(tier_name) {
            Some(generation) => generation.driver.as_ref(),
            None => {
                prepared = match timeout_at(deadline, build_warm_backend(old_config, false)).await {
                    Ok(result) => result?,
                    Err(_) => {
                        let mut err = ERR_TIER_BACKEND_IN_USE.clone();
                        err.message = "Timed out preparing the replaced remote tier backend".to_string();
                        return Err(err);
                    }
                };
                prepared.as_ref()
            }
        };
        match timeout_at(deadline, driver.in_use()).await {
            Ok(Ok(false)) => {}
            Ok(Ok(true)) => return Err(ERR_TIER_BACKEND_NOT_EMPTY.clone()),
            Ok(Err(err)) => {
                let mut admin_err = ERR_TIER_PERM_ERR.clone();
                admin_err.message.push('.');
                admin_err.message.push_str(&err.to_string());
                return Err(admin_err);
            }
            Err(_) => {
                let mut err = ERR_TIER_BACKEND_IN_USE.clone();
                err.message = "Timed out checking whether the replaced remote tier backend is empty".to_string();
                return Err(err);
            }
        }
    }
    Ok(())
}

impl Drop for TierPublishTransition {
    fn drop(&mut self) {
        let mut runtime = lock_unpoisoned(&self.runtime);
        for (tier_name, epoch) in &self.tokens {
            if runtime.draining.get(tier_name) == Some(epoch) {
                if !self.published
                    && !runtime.generations.contains_key(tier_name)
                    && let Some(generation) = self.revoked.get(tier_name)
                {
                    generation.accepting.store(true, Ordering::Release);
                    runtime.generations.insert(tier_name.clone(), generation.clone());
                }
                runtime.draining.remove(tier_name);
            }
        }
    }
}

static TIER_DRIVER_REGISTRY: LazyLock<StdRwLock<HashMap<usize, TierDriverRegistryEntry>>> =
    LazyLock::new(|| StdRwLock::new(HashMap::new()));

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
}

fn tier_manager_key(manager: &TierConfigMgr) -> usize {
    std::ptr::from_ref(manager).addr()
}

fn tier_driver_runtime(handle: &Arc<RwLock<TierConfigMgr>>, manager: &TierConfigMgr) -> Arc<Mutex<TierDriverRuntime>> {
    let key = tier_manager_key(manager);
    {
        let registry = TIER_DRIVER_REGISTRY.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        if let Some(entry) = registry.get(&key)
            && entry
                .manager
                .upgrade()
                .is_some_and(|registered| Arc::ptr_eq(&registered, handle))
        {
            return entry.runtime.clone();
        }
    }
    #[cfg(test)]
    let _ = TIER_REGISTRY_MISS_SCAN_COUNT.try_with(|count| count.set(count.get() + 1));
    let mut registry = TIER_DRIVER_REGISTRY
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if let Some(entry) = registry.get(&key)
        && entry
            .manager
            .upgrade()
            .is_some_and(|registered| Arc::ptr_eq(&registered, handle))
    {
        return entry.runtime.clone();
    }
    registry.retain(|_, entry| entry.manager.strong_count() > 0);
    let runtime = Arc::new(Mutex::new(TierDriverRuntime::default()));
    registry.insert(
        key,
        TierDriverRegistryEntry {
            manager: Arc::downgrade(handle),
            runtime: runtime.clone(),
        },
    );
    runtime
}

#[cfg(test)]
tokio::task_local! {
    static TIER_REGISTRY_MISS_SCAN_COUNT: std::cell::Cell<usize>;
}

fn registered_tier_driver_runtime(manager: &TierConfigMgr) -> Option<Arc<Mutex<TierDriverRuntime>>> {
    let key = tier_manager_key(manager);
    {
        let registry = TIER_DRIVER_REGISTRY.read().unwrap_or_else(std::sync::PoisonError::into_inner);
        let entry = registry.get(&key)?;
        if entry.manager.strong_count() > 0 {
            return Some(entry.runtime.clone());
        }
    }
    let mut registry = TIER_DRIVER_REGISTRY
        .write()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    if registry.get(&key).is_some_and(|entry| entry.manager.strong_count() == 0) {
        registry.remove(&key);
    }
    None
}

fn runtime_blocks_tier(runtime: &TierDriverRuntime, tier_name: &str) -> bool {
    runtime.draining.contains_key(tier_name)
        || runtime.prepared_mutation_blocks.contains_key(tier_name)
        || runtime.committed_mutation_blocks.contains_key(tier_name)
}

fn runtime_mutation_blocks_tier_transition(
    runtime: &TierDriverRuntime,
    tier_name: &str,
    allowance: Option<&MutationBlockAllowance>,
) -> bool {
    if runtime
        .prepared_mutation_blocks
        .get(tier_name)
        .is_some_and(|mutation_id| !allowance.is_some_and(|allowance| allowance.mutation_ids.contains(mutation_id)))
    {
        return true;
    }
    runtime
        .committed_mutation_blocks
        .get(tier_name)
        .is_some_and(|mutation_ids| !allowance.is_some_and(|allowance| mutation_ids.is_subset(&allowance.mutation_ids)))
}

fn runtime_blocks_tier_transition(
    runtime: &TierDriverRuntime,
    tier_name: &str,
    allowance: Option<&MutationBlockAllowance>,
) -> bool {
    runtime.draining.contains_key(tier_name) || runtime_mutation_blocks_tier_transition(runtime, tier_name, allowance)
}

fn runtime_has_mutation_block(runtime: &TierDriverRuntime) -> bool {
    !runtime.draining.is_empty() || !runtime.prepared_mutation_blocks.is_empty() || !runtime.committed_mutation_blocks.is_empty()
}

type TierDriverFingerprint = [u8; 32];
pub(crate) type TierDestinationId = [u8; 32];
pub(crate) type DriverRevision = u64;

fn tier_config_fingerprint(tier_name: &str, config: &TierConfig) -> io::Result<TierDriverFingerprint> {
    let external = to_external_tier_config(tier_name, config)?;
    let encoded = rmp_serde::to_vec_named(&external)
        .map_err(|err| io::Error::other(format!("serialize tier driver identity failed: {err}")))?;
    Ok(Sha256::digest(encoded).into())
}

fn tier_configs_match(tier_name: &str, current: &TierConfig, replacement: &TierConfig) -> bool {
    match (
        tier_config_fingerprint(tier_name, current),
        tier_config_fingerprint(tier_name, replacement),
    ) {
        (Ok(current), Ok(replacement)) => current == replacement,
        _ => false,
    }
}

#[derive(Debug)]
pub enum TierConfigUpdateError {
    StaleRevision,
    Load(io::Error),
    Mutation(AdminError),
    Save(io::Error),
    Publish(AdminError),
}

enum TierCandidateMutation {
    Add(Box<TierConfig>, bool),
    Edit(String, TierCreds),
    Remove(String, bool),
    Clear(bool),
    RemoveSelected(Vec<String>),
    Prevalidated(Box<PrevalidatedTierCandidateMutation>),
}

struct PrevalidatedTierCandidateMutation {
    candidate: TierConfigMgr,
    current: TierConfigMgr,
    version: Option<String>,
    kind: TierMutationIntentKind,
    explicit_tier_name: Option<String>,
    force: bool,
    driver_tier: Option<String>,
    candidate_digest: TierMutationDigest,
}

impl TierCandidateMutation {
    fn add(mut config: TierConfig, force: bool) -> std::result::Result<Self, AdminError> {
        normalize_s3_gcs_add_tier_name(&mut config)?;
        Ok(Self::Add(Box::new(config), force))
    }

    fn normalize_add_tier_name(&mut self) -> std::result::Result<(), AdminError> {
        if let Self::Add(config, _) = self {
            normalize_s3_gcs_add_tier_name(config)?;
        }
        Ok(())
    }

    fn intent_kind(&self) -> TierMutationIntentKind {
        match self {
            Self::Add(_, _) => TierMutationIntentKind::Add,
            Self::Edit(_, _) => TierMutationIntentKind::Edit,
            Self::Remove(_, _) => TierMutationIntentKind::Remove,
            Self::Clear(_) | Self::RemoveSelected(_) => TierMutationIntentKind::Clear,
            Self::Prevalidated(prepared) => prepared.kind,
        }
    }

    /// `force` as supplied by the caller, or `false` for `Edit` (credential rebind never
    /// accepts a force override). Used to gate the lifecycle-config reference check, which
    /// unlike the persisted/physical-object reference checks is meant to be force-bypassable.
    fn force(&self) -> bool {
        match self {
            Self::Add(_, force) | Self::Remove(_, force) | Self::Clear(force) => *force,
            Self::Edit(_, _) | Self::RemoveSelected(_) => false,
            Self::Prevalidated(prepared) => prepared.force,
        }
    }

    fn explicit_tier_name(&self) -> Option<&str> {
        match self {
            Self::Add(config, _) => Some(&config.name),
            Self::Edit(tier_name, _) | Self::Remove(tier_name, _) => Some(tier_name),
            Self::Clear(_) | Self::RemoveSelected(_) => None,
            Self::Prevalidated(prepared) => prepared.explicit_tier_name.as_deref(),
        }
    }

    fn target_tiers(&self, manager: &TierConfigMgr, candidate: &TierConfigMgr) -> HashSet<String> {
        let mut targets = changed_tier_names(manager, candidate);
        match self {
            Self::Add(config, _) => {
                targets.insert(config.name.clone());
            }
            Self::Edit(tier_name, _) => {
                targets.insert(tier_name.clone());
            }
            Self::Remove(tier_name, _) => {
                if manager.tiers.contains_key(tier_name) || candidate.tiers.contains_key(tier_name) {
                    targets.insert(tier_name.clone());
                }
            }
            Self::Clear(_) => {
                targets.extend(manager.tiers.keys().chain(candidate.tiers.keys()).cloned());
            }
            Self::RemoveSelected(names) => targets.extend(names.iter().cloned()),
            Self::Prevalidated(_) => {
                targets.extend(changed_tier_names(manager, candidate));
            }
        }
        targets
    }

    #[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
    fn affected_targets(
        &self,
        manager: &TierConfigMgr,
        candidate: &TierConfigMgr,
    ) -> std::result::Result<Vec<TierMutationIntentTarget>, AdminError> {
        let explicit_tier_name = self.explicit_tier_name();
        build_tier_mutation_affected_targets(
            self.intent_kind(),
            tier_mutation_proof_targets(self.intent_kind(), explicit_tier_name, manager, candidate),
            manager,
            candidate,
        )
    }

    async fn apply(
        self,
        candidate: &mut TierConfigMgr,
        deadline: Option<Instant>,
    ) -> std::result::Result<Option<String>, AdminError> {
        match self {
            Self::Add(config, force) => {
                let tier_name = config.name.clone();
                candidate.add_with_deadline(*config, force, deadline).await?;
                Ok(Some(tier_name))
            }
            Self::Edit(tier_name, credentials) => {
                candidate.edit_with_deadline(&tier_name, credentials, deadline).await?;
                Ok(Some(tier_name))
            }
            Self::Remove(tier_name, force) => {
                candidate.remove(&tier_name, force).await?;
                Ok(None)
            }
            Self::Clear(force) => {
                candidate.clear_tier(force).await?;
                Ok(None)
            }
            Self::RemoveSelected(names) => {
                if names.is_empty() {
                    return Err(tier_invalid_config("Expected at least one remote tier"));
                }
                for name in names {
                    candidate.remove(&name, false).await?;
                }
                Ok(None)
            }
            Self::Prevalidated(_) => unreachable!("prevalidated tier mutation must bypass backend validation"),
        }
    }
}

fn tier_mutation_proof_targets(
    kind: TierMutationIntentKind,
    explicit_tier_name: Option<&str>,
    current: &TierConfigMgr,
    candidate: &TierConfigMgr,
) -> HashSet<String> {
    let mut targets = HashSet::new();
    match kind {
        TierMutationIntentKind::Add | TierMutationIntentKind::Edit | TierMutationIntentKind::Remove => {
            if let Some(tier_name) = explicit_tier_name
                && (current.tiers.contains_key(tier_name) || candidate.tiers.contains_key(tier_name))
            {
                targets.insert(tier_name.to_string());
            }
        }
        TierMutationIntentKind::Clear => {
            // A selected clear keeps all unselected backends. Any unexpected
            // addition or edit still fails the removal-only shape check.
            targets.extend(changed_tier_names(current, candidate));
        }
    }
    targets
}

fn build_tier_mutation_affected_targets(
    kind: TierMutationIntentKind,
    target_tiers: HashSet<String>,
    current: &TierConfigMgr,
    candidate: &TierConfigMgr,
) -> std::result::Result<Vec<TierMutationIntentTarget>, AdminError> {
    let mut targets = target_tiers.into_iter().collect::<Vec<_>>();
    targets.sort();
    let mut out = Vec::with_capacity(targets.len());
    for tier_name in targets {
        let old_backend_identity = current
            .tiers
            .get(&tier_name)
            .map(tier_backend_identity)
            .transpose()
            .map_err(tier_backend_identity_admin_error)?;
        let new_backend_identity = candidate
            .tiers
            .get(&tier_name)
            .map(tier_backend_identity)
            .transpose()
            .map_err(tier_backend_identity_admin_error)?;
        if old_backend_identity.is_none() && new_backend_identity.is_none() {
            continue;
        }
        let target = TierMutationIntentTarget {
            tier_name,
            old_backend_identity,
            new_backend_identity,
        };
        validate_tier_mutation_target_shape(kind, &target)?;
        out.push(target);
    }
    Ok(out)
}

fn validate_tier_mutation_target_shape(
    kind: TierMutationIntentKind,
    target: &TierMutationIntentTarget,
) -> std::result::Result<(), AdminError> {
    let valid = match kind {
        TierMutationIntentKind::Add => target.old_backend_identity.is_none() && target.new_backend_identity.is_some(),
        TierMutationIntentKind::Edit => target.old_backend_identity.is_some() && target.new_backend_identity.is_some(),
        TierMutationIntentKind::Remove | TierMutationIntentKind::Clear => {
            target.old_backend_identity.is_some() && target.new_backend_identity.is_none()
        }
    };
    if valid {
        return Ok(());
    }
    let mut err = ERR_TIER_INVALID_CONFIG.clone();
    err.message = "Remote tier mutation target identity proof does not match mutation kind".to_string();
    Err(err)
}

fn tier_backend_identity_admin_error(err: io::Error) -> AdminError {
    let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
    admin_err.message = err.to_string();
    admin_err
}

pub(crate) trait TierMutationTopology: Sync {
    fn tier_mutation_topology(&self) -> EndpointServerPools;
}

impl TierMutationTopology for ECStore {
    fn tier_mutation_topology(&self) -> EndpointServerPools {
        EndpointServerPools(self.pools.iter().map(|pool| pool.endpoints.clone()).collect())
    }
}

#[async_trait::async_trait]
trait TierReferenceProofStore:
    EcstoreObjectIO
    + EcstoreObjectOperations
    + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
    + BucketOperations<Error = Error>
    + TierMutationTopology
    + ListOperations<
        Error = Error,
        ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>,
        ListObjectVersionsInfo = StorageListObjectVersionsInfo<ObjectInfo>,
        ObjectInfoOrErr = StorageObjectInfoOrErr<ObjectInfo, Error>,
        WalkOptions = TierReferenceProofWalkOptions,
        WalkCancellation = tokio_util::sync::CancellationToken,
        WalkResultSender = tokio::sync::mpsc::Sender<StorageObjectInfoOrErr<ObjectInfo, Error>>,
    > + Send
    + Sync
{
    async fn authoritative_buckets_for_reference_proof(&self) -> Result<Vec<crate::storage_api_contracts::bucket::BucketInfo>> {
        self.list_bucket(&crate::storage_api_contracts::bucket::BucketOptions {
            deleted: true,
            no_metadata: true,
            ..Default::default()
        })
        .await
    }

    async fn lifecycle_config_for_reference_proof(&self, bucket: &str) -> Result<Option<PersistedLifecycleConfiguration>>;

    async fn walk_bucket_for_deletion_check(
        self: Arc<Self>,
        cancellation: tokio_util::sync::CancellationToken,
        bucket: &str,
        result: tokio::sync::mpsc::Sender<StorageObjectInfoOrErr<ObjectInfo, Error>>,
        opts: TierReferenceProofWalkOptions,
    ) -> Result<()>
    where
        Self: Sized,
    {
        self.walk(cancellation, bucket, "", result, opts).await
    }

    async fn authoritative_bucket_tier_reference(
        self: Arc<Self>,
        bucket: &str,
        targets: &[TierMutationIntentTarget],
        progress: Option<&Arc<TierProofProgress>>,
    ) -> std::result::Result<Option<ObjectInfo>, AdminError>
    where
        Self: Sized,
    {
        find_authoritative_bucket_tier_reference_by_walk(self, bucket, targets, progress.map(Arc::as_ref)).await
    }
}

#[async_trait::async_trait]
impl TierReferenceProofStore for ECStore {
    async fn authoritative_buckets_for_reference_proof(&self) -> Result<Vec<crate::storage_api_contracts::bucket::BucketInfo>> {
        let opts = crate::storage_api_contracts::bucket::BucketOptions {
            deleted: true,
            no_metadata: true,
            ..Default::default()
        };
        let (logical, physical) = tokio::join!(
            <ECStore as BucketOperations>::list_bucket(self, &opts),
            self.list_bucket_for_scanner(&opts),
        );
        let logical = logical?;
        let physical = physical?;
        if !physical.topology_complete {
            return Err(Error::other(
                "tier reference proof cannot enumerate every physical bucket with complete set quorum",
            ));
        }
        let mut buckets = BTreeMap::new();
        for bucket in logical.into_iter().chain(physical.buckets) {
            buckets.entry(bucket.name.clone()).or_insert(bucket);
        }
        Ok(buckets.into_values().collect())
    }

    async fn lifecycle_config_for_reference_proof(&self, bucket: &str) -> Result<Option<PersistedLifecycleConfiguration>> {
        match get_lifecycle_config(bucket).await {
            Ok((config, _updated_at)) => Ok(Some(config)),
            Err(Error::ConfigNotFound) => Ok(None),
            Err(err) => Err(err),
        }
    }

    async fn walk_bucket_for_deletion_check(
        self: Arc<Self>,
        cancellation: tokio_util::sync::CancellationToken,
        bucket: &str,
        result: tokio::sync::mpsc::Sender<StorageObjectInfoOrErr<ObjectInfo, Error>>,
        opts: TierReferenceProofWalkOptions,
    ) -> Result<()> {
        // Keep the same physical-set completeness boundary as the DELETE proof.
        let mut walks = Vec::new();
        for pool in &self.pools {
            for set in &pool.disk_set {
                let set = set.clone();
                let cancellation = cancellation.clone();
                let result = result.clone();
                let opts = opts.clone();
                walks.push(async move {
                    if cancellation.is_cancelled() {
                        return Err(Error::other("tier deletion check cancelled"));
                    }
                    let outcome = set.walk(cancellation.clone(), bucket, "", result, opts).await;
                    if outcome.is_err() {
                        cancellation.cancel();
                    }
                    outcome
                });
            }
        }
        let outcomes = futures::stream::iter(walks)
            .buffer_unordered(TIER_REFERENCE_PROOF_PHYSICAL_WALK_CONCURRENCY)
            .collect::<Vec<_>>()
            .await;
        // Await every started walk even after an error or cancellation.
        outcomes.into_iter().collect::<Result<Vec<_>>>().map(|_| ())
    }

    async fn authoritative_bucket_tier_reference(
        self: Arc<Self>,
        bucket: &str,
        targets: &[TierMutationIntentTarget],
        progress: Option<&Arc<TierProofProgress>>,
    ) -> std::result::Result<Option<ObjectInfo>, AdminError> {
        find_authoritative_bucket_tier_reference_on_physical_sets(self, bucket, targets, progress).await
    }
}

async fn tier_deletion_check_references<S>(
    api: Arc<S>,
    tier_name: &str,
    cancellation: &tokio_util::sync::CancellationToken,
    deadline: Instant,
) -> Result<Option<TierDeletionReasonKind>>
where
    S: TierReferenceProofStore + 'static,
{
    let target = TierMutationIntentTarget {
        tier_name: tier_name.to_string(),
        old_backend_identity: None,
        new_backend_identity: None,
    };
    let buckets = timeout_at(deadline, api.authoritative_buckets_for_reference_proof())
        .await
        .map_err(Error::other)??;
    for bucket in buckets {
        let config = timeout_at(deadline, api.lifecycle_config_for_reference_proof(&bucket.name))
            .await
            .map_err(Error::other)??;
        if config
            .as_ref()
            .is_some_and(|config| lifecycle_config_target_reference(config, std::slice::from_ref(&target)).is_some())
        {
            return Ok(Some(TierDeletionReasonKind::LifecycleReference));
        }
        if let Some(reason) = tier_deletion_check_bucket(api.clone(), &bucket.name, &target, cancellation, deadline).await? {
            return Ok(Some(reason));
        }
    }
    if tier_deletion_check_persisted(api.clone(), TIER_DELETE_JOURNAL_PREFIX, deadline, |_object, data| {
        let journal = decode_tier_delete_journal_entry(data).map_err(Error::other)?;
        Ok(journal.tier_name == tier_name)
    })
    .await?
    {
        return Ok(Some(TierDeletionReasonKind::CleanupPending));
    }
    if tier_deletion_check_persisted(api, TRANSITION_TRANSACTION_RECORD_PREFIX, deadline, |object, data| {
        let transaction = decode_transition_transaction_record(object, data).map_err(Error::other)?;
        Ok(transaction.tier_name == tier_name)
    })
    .await?
    {
        return Ok(Some(TierDeletionReasonKind::TransitionPending));
    }
    Ok(None)
}

async fn tier_deletion_check_bucket<S>(
    api: Arc<S>,
    bucket: &str,
    target: &TierMutationIntentTarget,
    cancellation: &tokio_util::sync::CancellationToken,
    deadline: Instant,
) -> Result<Option<TierDeletionReasonKind>>
where
    S: TierReferenceProofStore + 'static,
{
    let (tx, mut rx) = tokio::sync::mpsc::channel(100);
    // Own the walk task so cancellation can be followed by a bounded, awaited
    // shutdown even when a metadata reader does not respond to cancellation.
    let mut walks = tokio::task::JoinSet::new();
    let walk_cancellation = cancellation.clone();
    let bucket = bucket.to_string();
    walks.spawn(async move {
        api.walk_bucket_for_deletion_check(
            walk_cancellation,
            &bucket,
            tx,
            TierReferenceProofWalkOptions {
                include_free_versions: true,
                walkdir_timeout: Some(deadline.saturating_duration_since(Instant::now())),
                ..Default::default()
            },
        )
        .await
    });
    let collect = async {
        let evidence = async {
            loop {
                let entry = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return Err(Error::other("tier deletion check cancelled")),
                    entry = timeout_at(deadline, rx.recv()) => entry.map_err(Error::other)?,
                };
                let Some(entry) = entry else { return Ok(None) };
                if let Some(err) = entry.err {
                    return Err(err);
                }
                let object = entry.item.ok_or(Error::CorruptedFormat)?;
                if tier_object_blocks_any_target_rebind(&object, std::slice::from_ref(target))? {
                    return Ok(Some(if object.transitioned_object.free_version {
                        TierDeletionReasonKind::CleanupPending
                    } else {
                        TierDeletionReasonKind::LiveTransitionedVersion
                    }));
                }
                if object.transitioned_object.tier == target.tier_name {
                    // Pending metadata can precede a completed transition. Unknown status
                    // or a corrupt identity cannot establish absence of a reference.
                    tier_destination_id_from_metadata(&object.user_defined)?;
                    if object.transitioned_object.status == rustfs_filemeta::TRANSITION_PENDING {
                        return Ok(Some(TierDeletionReasonKind::TransitionPending));
                    }
                    return Err(Error::CorruptedFormat);
                }
            }
        }
        .await;
        rx.close();
        drop(rx);
        if !matches!(evidence, Ok(None)) {
            cancellation.cancel();
        }
        evidence
    };
    let evidence = collect.await;
    let walk_result = match timeout_at(Instant::now() + TIER_DELETION_CHECK_SHUTDOWN_TIMEOUT, walks.join_next()).await {
        Ok(Some(result)) => result.map_err(|_| Error::other("tier deletion check walk task failed"))?,
        Ok(None) => return Err(Error::other("tier deletion check walk task missing")),
        Err(_) => {
            cancellation.cancel();
            walks.abort_all();
            while walks.join_next().await.is_some() {}
            return Err(Error::other("tier deletion check walk shutdown timed out"));
        }
    };
    if Instant::now() >= deadline {
        return Err(Error::other("tier deletion check deadline elapsed"));
    }
    match evidence? {
        Some(reason) => Ok(Some(reason)),
        None => {
            walk_result?;
            Ok(None)
        }
    }
}

async fn tier_deletion_check_persisted<S, F>(api: Arc<S>, prefix: &str, deadline: Instant, references_tier: F) -> Result<bool>
where
    S: TierReferenceProofStore,
    F: Fn(&str, &[u8]) -> Result<bool>,
{
    let mut marker: Option<String> = None;
    loop {
        let page = timeout_at(
            deadline,
            api.clone().list_objects_v2(
                RUSTFS_META_BUCKET,
                prefix,
                marker.clone(),
                None,
                TIER_REFERENCE_PROOF_LIST_LIMIT,
                false,
                None,
                false,
            ),
        )
        .await
        .map_err(Error::other)??;
        for object in &page.objects {
            let data = timeout_at(deadline, read_config(api.clone(), &object.name))
                .await
                .map_err(Error::other)??;
            if references_tier(&object.name, &data)? {
                return Ok(true);
            }
        }
        if !page.is_truncated {
            return Ok(false);
        }
        let next = page.next_continuation_token.ok_or(Error::CorruptedFormat)?;
        if next.is_empty() || marker.as_ref().is_some_and(|previous| next <= *previous) {
            return Err(Error::CorruptedFormat);
        }
        marker = Some(next);
    }
}

async fn ensure_no_authoritative_tier_object_references<S>(
    api: Arc<S>,
    affected_targets: &[TierMutationIntentTarget],
    force: bool,
) -> std::result::Result<(), AdminError>
where
    S: TierReferenceProofStore,
{
    ensure_no_authoritative_tier_object_references_inner(api, affected_targets, force, None).await
}

async fn ensure_no_authoritative_tier_object_references_with_progress<S>(
    api: Arc<S>,
    affected_targets: &[TierMutationIntentTarget],
    force: bool,
    progress: &Arc<TierProofProgress>,
) -> std::result::Result<(), AdminError>
where
    S: TierReferenceProofStore,
{
    ensure_no_authoritative_tier_object_references_inner(api, affected_targets, force, Some(progress)).await
}

async fn ensure_no_authoritative_tier_object_references_inner<S>(
    api: Arc<S>,
    affected_targets: &[TierMutationIntentTarget],
    force: bool,
    progress: Option<&Arc<TierProofProgress>>,
) -> std::result::Result<(), AdminError>
where
    S: TierReferenceProofStore,
{
    let targets = affected_targets
        .iter()
        .filter(|target| target.old_backend_identity.is_some() && target.old_backend_identity != target.new_backend_identity)
        .cloned()
        .collect::<Vec<_>>();
    if targets.is_empty() {
        return Ok(());
    }
    #[cfg(test)]
    let test_barrier = TIER_REFERENCE_PROOF_TEST_BARRIER.try_with(Arc::clone).ok();
    #[cfg(test)]
    if let Some(barrier) = test_barrier {
        barrier.arrived.notify_one();
        barrier
            .release
            .acquire()
            .await
            .expect("tier reference proof test semaphore should stay open")
            .forget();
    }
    ensure_no_authoritative_target_references(api, &targets, force, progress).await
}

async fn ensure_no_authoritative_target_references<S>(
    api: Arc<S>,
    targets: &[TierMutationIntentTarget],
    force: bool,
    progress: Option<&Arc<TierProofProgress>>,
) -> std::result::Result<(), AdminError>
where
    S: TierReferenceProofStore,
{
    #[cfg(all(feature = "e2e-test-hooks", debug_assertions))]
    let mut test_barrier = match (progress, targets) {
        (Some(progress), [target]) if progress.kind() == TierMutationIntentKind::Remove => {
            super::tier_proof_barrier::TierProofBarrier::consume(&target.tier_name)
                .await
                .map_err(tier_reference_proof_admin_error)?
        }
        _ => None,
    };

    let buckets = api
        .authoritative_buckets_for_reference_proof()
        .await
        .map_err(tier_reference_proof_admin_error)?;
    for bucket in buckets {
        // The lifecycle-config check only warns about a *future* transition attempt against
        // this tier name, not an existing object/journal/transaction reference — unlike those,
        // it is meant to be bypassable with `force`, mirroring `TierConfigMgr::remove()`'s
        // `!force` gate on its own `driver.in_use()` probe (rustfs/backlog#2077).
        if !force {
            ensure_no_authoritative_lifecycle_references(api.as_ref(), &bucket.name, targets).await?;
        }
        if let Some(object) = api
            .clone()
            .authoritative_bucket_tier_reference(&bucket.name, targets, progress)
            .await?
        {
            return Err(tier_reference_proof_in_use_error(&object.transitioned_object.tier, &object));
        }
        if let Some(progress) = progress {
            progress.advance();
            #[cfg(all(feature = "e2e-test-hooks", debug_assertions))]
            if let Some(barrier) = test_barrier.as_mut() {
                barrier
                    .pause_after_bucket(&bucket.name, progress.mutation_id(), progress.sequence())
                    .await
                    .map_err(tier_reference_proof_admin_error)?;
            }
        }
    }
    ensure_no_authoritative_persisted_references(api, targets, progress.map(Arc::as_ref)).await
}

#[cfg(all(test, feature = "test-util"))]
pub(crate) async fn ensure_no_authoritative_tier_references_for_test(
    api: Arc<ECStore>,
    tier_name: &str,
    old_backend_identity: TierDestinationId,
    force: bool,
) -> std::result::Result<(), AdminError> {
    ensure_no_authoritative_tier_object_references(
        api,
        &[TierMutationIntentTarget {
            tier_name: tier_name.to_string(),
            old_backend_identity: Some(old_backend_identity),
            new_backend_identity: None,
        }],
        force,
    )
    .await
}

fn tier_reference_proof_walk_options() -> TierReferenceProofWalkOptions {
    TierReferenceProofWalkOptions {
        include_free_versions: true,
        // Namespace size determines total proof time. Drive-level progress
        // stalls remain bounded by the walk implementation.
        walkdir_timeout: Some(Duration::ZERO),
        ..Default::default()
    }
}

async fn find_authoritative_bucket_tier_reference_by_walk<S>(
    api: Arc<S>,
    bucket: &str,
    targets: &[TierMutationIntentTarget],
    progress: Option<&TierProofProgress>,
) -> std::result::Result<Option<ObjectInfo>, AdminError>
where
    S: TierReferenceProofStore,
{
    let (tx, rx) = tokio::sync::mpsc::channel(100);
    let cancellation = tokio_util::sync::CancellationToken::new();
    let _cancel_on_drop = cancellation.clone().drop_guard();
    let walk = api.walk(cancellation.clone(), bucket, "", tx, tier_reference_proof_walk_options());
    check_tier_reference_walk(walk, rx, &cancellation, targets, progress)
        .await
        .map_err(tier_reference_proof_admin_error)
}

async fn find_authoritative_bucket_tier_reference_on_physical_sets(
    api: Arc<ECStore>,
    bucket: &str,
    targets: &[TierMutationIntentTarget],
    progress: Option<&Arc<TierProofProgress>>,
) -> std::result::Result<Option<ObjectInfo>, AdminError> {
    let cancellation = tokio_util::sync::CancellationToken::new();
    // Set walks can spawn a metadata forwarder. Signal those workers even if
    // the supervisor drops the bucket proof before the walk returns.
    let _cancel_on_drop = cancellation.clone().drop_guard();
    // Own the set handles before constructing async walks so they do not
    // borrow the pool iterator across awaits.
    let mut physical_sets = Vec::new();
    for pool in &api.pools {
        physical_sets.extend(pool.disk_set.iter().cloned());
    }
    let walks = physical_sets.into_iter().map(|set| {
        let cancellation = &cancellation;
        async move {
            if cancellation.is_cancelled() {
                return Ok(None);
            }
            // An ordered cursor belongs to just one physical stream. Other
            // sets may emit smaller keys or hold another copy of the same key.
            let (tx, rx) = tokio::sync::mpsc::channel(100 / TIER_REFERENCE_PROOF_PHYSICAL_WALK_CONCURRENCY);
            let report_directory_progress: Option<crate::cache_value::metacache_set::DirectoryWalkProgress> =
                progress.cloned().map(|progress| Arc::new(move || progress.advance()) as _);
            let walk = async {
                let result = set
                    .walk_internal_with_directory_progress(
                        cancellation.clone(),
                        bucket,
                        "",
                        tx,
                        tier_reference_proof_walk_options(),
                        report_directory_progress,
                    )
                    .await;
                if result.is_err() {
                    cancellation.cancel();
                }
                result
            };
            check_tier_reference_walk(walk, rx, cancellation, targets, progress.map(Arc::as_ref)).await
        }
    });

    let walks = futures::stream::iter(walks).buffer_unordered(TIER_REFERENCE_PROOF_PHYSICAL_WALK_CONCURRENCY);
    futures::pin_mut!(walks);
    let mut blocker = None;
    let mut first_error = None;
    while let Some(result) = walks.next().await {
        match result {
            Ok(Some(object)) if blocker.is_none() => blocker = Some(object),
            Err(err) if first_error.is_none() => first_error = Some(err),
            _ => {}
        }
    }

    match (blocker, first_error) {
        (None, Some(err)) => Err(tier_reference_proof_admin_error(err)),
        (blocker, _) => Ok(blocker),
    }
}

#[derive(Default)]
struct TierReferenceWalkCursor {
    object: Option<String>,
    versions: HashSet<(Option<uuid::Uuid>, bool)>,
}

impl TierReferenceWalkCursor {
    fn record(&mut self, object: String, version_id: Option<uuid::Uuid>, free_version: bool) -> bool {
        // The walk emits logical names, including a directory marker before its children.
        match self.object.as_ref().map(|current| object.cmp(current)) {
            Some(std::cmp::Ordering::Less) => return false,
            Some(std::cmp::Ordering::Equal) => {}
            None | Some(std::cmp::Ordering::Greater) => {
                self.object = Some(object);
                self.versions.clear();
            }
        }
        self.versions.insert((version_id, free_version))
    }
}

async fn check_tier_reference_walk(
    walk: impl std::future::Future<Output = Result<()>>,
    mut rx: tokio::sync::mpsc::Receiver<StorageObjectInfoOrErr<ObjectInfo, Error>>,
    cancellation: &tokio_util::sync::CancellationToken,
    targets: &[TierMutationIntentTarget],
    progress: Option<&TierProofProgress>,
) -> Result<Option<ObjectInfo>> {
    let collect = async move {
        let evidence = async {
            let mut cursor = TierReferenceWalkCursor::default();
            while let Some(result) = rx.recv().await {
                if let Some(err) = result.err {
                    return Err(err);
                }
                let Some(object) = result.item else {
                    continue;
                };
                if tier_object_blocks_any_target_rebind(&object, targets)? {
                    return Ok(Some(object));
                }
                if let Some(progress) = progress
                    && cursor.record(object.name, object.version_id, object.transitioned_object.free_version)
                {
                    progress.advance();
                }
            }
            Ok(None)
        }
        .await;
        if !matches!(evidence, Ok(None)) {
            cancellation.cancel();
        }
        evidence
    };
    let (walk_result, evidence) = tokio::join!(walk, collect);
    match evidence? {
        Some(blocker) => Ok(Some(blocker)),
        None => {
            walk_result?;
            Ok(None)
        }
    }
}

async fn ensure_no_authoritative_lifecycle_references(
    api: &impl TierReferenceProofStore,
    bucket: &str,
    targets: &[TierMutationIntentTarget],
) -> std::result::Result<(), AdminError> {
    match api.lifecycle_config_for_reference_proof(bucket).await {
        Ok(Some(config)) => {
            if let Some(reference) = lifecycle_config_target_reference(&config, targets) {
                return Err(tier_reference_proof_lifecycle_in_use_error(
                    reference.tier_name,
                    bucket,
                    reference.rule_id,
                ));
            }
        }
        Ok(None) => {}
        Err(err) => {
            return Err(tier_reference_proof_admin_error(format!("bucket {bucket} lifecycle config: {err}")));
        }
    }
    Ok(())
}

struct TierLifecycleReference<'a> {
    tier_name: &'a str,
    rule_id: Option<&'a str>,
}

fn lifecycle_config_target_reference<'a>(
    config: &'a PersistedLifecycleConfiguration,
    targets: &[TierMutationIntentTarget],
) -> Option<TierLifecycleReference<'a>> {
    for rule in &config.rules {
        let rule_id = rule.id.as_deref();
        if let Some(transitions) = &rule.transitions {
            for transition in transitions {
                let Some(storage_class) = &transition.storage_class else {
                    continue;
                };
                let tier_name = storage_class.as_str();
                if !tier_name.is_empty() && targets.iter().any(|target| target.tier_name == tier_name) {
                    return Some(TierLifecycleReference { tier_name, rule_id });
                }
            }
        }
        if let Some(noncurrent_version_transitions) = &rule.noncurrent_version_transitions {
            for transition in noncurrent_version_transitions {
                let Some(storage_class) = &transition.storage_class else {
                    continue;
                };
                let tier_name = storage_class.as_str();
                if !tier_name.is_empty() && targets.iter().any(|target| target.tier_name == tier_name) {
                    return Some(TierLifecycleReference { tier_name, rule_id });
                }
            }
        }
    }
    None
}

async fn ensure_no_authoritative_persisted_references<S>(
    api: Arc<S>,
    targets: &[TierMutationIntentTarget],
    progress: Option<&TierProofProgress>,
) -> std::result::Result<(), AdminError>
where
    S: TierReferenceProofStore,
{
    ensure_no_authoritative_persisted_references_with(
        api.clone(),
        TIER_DELETE_JOURNAL_PREFIX,
        "tier-delete journal",
        progress,
        |_object, data| {
            let journal = decode_tier_delete_journal_entry(data).map_err(io::Error::other)?;
            Ok((
                journal.tier_name.clone(),
                tier_persisted_reference_blocks_any_target(&journal.tier_name, journal.backend_identity, targets),
            ))
        },
    )
    .await?;
    ensure_no_authoritative_persisted_references_with(
        api,
        TRANSITION_TRANSACTION_RECORD_PREFIX,
        "transition transaction",
        progress,
        |object, data| {
            let transaction = decode_transition_transaction_record(object, data).map_err(io::Error::other)?;
            Ok((
                transaction.tier_name.clone(),
                tier_persisted_reference_blocks_any_target(
                    &transaction.tier_name,
                    Some(transaction.backend_fingerprint),
                    targets,
                ),
            ))
        },
    )
    .await
}

async fn ensure_no_authoritative_persisted_references_with<S, F>(
    api: Arc<S>,
    prefix: &str,
    reference_kind: &str,
    progress: Option<&TierProofProgress>,
    blocks_target: F,
) -> std::result::Result<(), AdminError>
where
    S: TierReferenceProofStore,
    F: Fn(&str, &[u8]) -> io::Result<(String, bool)>,
{
    let mut marker: Option<String> = None;
    let mut last_object: Option<String> = None;
    loop {
        let page = api
            .clone()
            .list_objects_v2(
                RUSTFS_META_BUCKET,
                prefix,
                marker.clone(),
                None,
                TIER_REFERENCE_PROOF_LIST_LIMIT,
                false,
                None,
                false,
            )
            .await
            .map_err(tier_reference_proof_admin_error)?;
        for object in page.objects {
            let data = read_config(api.clone(), &object.name)
                .await
                .map_err(tier_reference_proof_admin_error)?;
            let (tier_name, blocks) = blocks_target(&object.name, &data).map_err(tier_reference_proof_admin_error)?;
            if blocks {
                return Err(tier_reference_proof_persisted_in_use_error(&tier_name, reference_kind, &object.name));
            }
            if let Some(progress) = progress
                && last_object.as_ref().is_none_or(|previous| object.name > *previous)
            {
                last_object = Some(object.name);
                progress.advance();
            }
        }
        if !page.is_truncated {
            return Ok(());
        }
        let Some(next) = page.next_continuation_token else {
            return Err(tier_reference_proof_admin_error(
                "tier persisted reference proof listing is truncated without a next marker",
            ));
        };
        if next.is_empty() || marker.as_ref().is_some_and(|previous| next <= *previous) {
            return Err(tier_reference_proof_admin_error(
                "tier persisted reference proof listing marker did not advance",
            ));
        }
        marker = Some(next);
        if let Some(progress) = progress {
            progress.advance();
        }
    }
}

fn tier_object_blocks_any_target_rebind(object: &ObjectInfo, targets: &[TierMutationIntentTarget]) -> io::Result<bool> {
    if object.transitioned_object.status != rustfs_filemeta::TRANSITION_COMPLETE && !object.transitioned_object.free_version {
        return Ok(false);
    }
    if !targets
        .iter()
        .any(|target| target.tier_name == object.transitioned_object.tier)
    {
        return Ok(false);
    }
    let current_identity = tier_destination_id_from_metadata(&object.user_defined)?;
    Ok(tier_persisted_reference_blocks_any_target(
        &object.transitioned_object.tier,
        current_identity,
        targets,
    ))
}

fn tier_persisted_reference_blocks_any_target(
    tier_name: &str,
    backend_identity: Option<TierDestinationId>,
    targets: &[TierMutationIntentTarget],
) -> bool {
    targets
        .iter()
        .any(|target| tier_persisted_reference_blocks_target(tier_name, backend_identity, target))
}

#[allow(dead_code, reason = "asserted by this file's tests (backlog#1823)")]
fn tier_object_blocks_target_rebind(object: &ObjectInfo, target: &TierMutationIntentTarget) -> io::Result<bool> {
    tier_object_blocks_any_target_rebind(object, std::slice::from_ref(target))
}

fn tier_persisted_reference_blocks_target(
    tier_name: &str,
    backend_identity: Option<TierDestinationId>,
    target: &TierMutationIntentTarget,
) -> bool {
    tier_name == target.tier_name
        && match target.new_backend_identity {
            None => true,
            Some(new_backend_identity) => backend_identity != Some(new_backend_identity),
        }
}

fn tier_reference_proof_in_use_error(tier_name: &str, object: &ObjectInfo) -> AdminError {
    let mut err = ERR_TIER_BACKEND_IN_USE.clone();
    let reference_kind = if object.transitioned_object.free_version {
        "free-version ownership"
    } else {
        "transitioned-object"
    };
    err.message = format!(
        "Remote tier {tier_name} still has a {reference_kind} reference, for example {}/{}",
        object.bucket, object.name
    );
    err
}

fn tier_reference_proof_persisted_in_use_error(tier_name: &str, reference_kind: &str, object: &str) -> AdminError {
    let mut err = ERR_TIER_BACKEND_IN_USE.clone();
    err.message = format!("Remote tier {tier_name} still has a {reference_kind} reference, for example {object}");
    err
}

fn tier_reference_proof_lifecycle_in_use_error(tier_name: &str, bucket: &str, rule_id: Option<&str>) -> AdminError {
    let mut err = ERR_TIER_BACKEND_IN_USE.clone();
    err.message = match rule_id {
        Some(rule_id) => format!("Remote tier {tier_name} is still referenced by lifecycle rule {rule_id} in bucket {bucket}"),
        None => format!("Remote tier {tier_name} is still referenced by a lifecycle rule in bucket {bucket}"),
    };
    err
}

fn tier_reference_proof_admin_error(err: impl std::fmt::Display) -> AdminError {
    let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
    admin_err.message = format!("Remote tier reference proof failed: {err}");
    admin_err
}

fn tier_mutation_replay_error(err: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("Remote tier mutation committed replay failed: {err}"))
}

fn tier_mutation_fanout_admin_error(action: &str, err: impl std::fmt::Display) -> AdminError {
    let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
    admin_err.message = format!("Remote tier mutation {action} failed: {err}");
    admin_err
}

fn ensure_complete_tier_mutation_commit_peer_set(peer_count: usize, remote_host_count: usize) -> io::Result<()> {
    if peer_count != remote_host_count {
        return Err(tier_mutation_replay_error(
            "cluster endpoint topology has remote hosts without peer commit clients",
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
trait TierMutationPeer: Send + Sync {
    fn peer_label(&self) -> String;
    async fn prepare_tier_mutation(&self, mutation_id: uuid::Uuid, canonical_payload: Bytes) -> Result<PeerTierMutationState>;
    async fn tier_mutation_owner_epoch(&self, _id: uuid::Uuid, _payload: Bytes) -> Option<uuid::Uuid> {
        None
    }
    async fn commit_tier_mutation(&self, mutation_id: uuid::Uuid, canonical_payload: Bytes) -> Result<PeerTierMutationState>;
    async fn abort_tier_mutation(
        &self,
        mutation_id: uuid::Uuid,
        canonical_prepare_payload: Bytes,
    ) -> Result<PeerTierMutationState>;
}

#[async_trait::async_trait]
impl TierMutationPeer for PeerRestClient {
    fn peer_label(&self) -> String {
        self.grid_host.clone()
    }

    async fn prepare_tier_mutation(&self, mutation_id: uuid::Uuid, canonical_payload: Bytes) -> Result<PeerTierMutationState> {
        Ok(PeerRestClient::prepare_tier_mutation(self, mutation_id, canonical_payload)
            .await?
            .state)
    }

    async fn tier_mutation_owner_epoch(&self, id: uuid::Uuid, payload: Bytes) -> Option<uuid::Uuid> {
        let outcome = PeerRestClient::prepare_tier_mutation(self, id, payload).await.ok()?;
        if outcome.state == PeerTierMutationState::Prepared {
            outcome.owner_lock_epoch
        } else {
            None
        }
    }

    async fn commit_tier_mutation(&self, mutation_id: uuid::Uuid, canonical_payload: Bytes) -> Result<PeerTierMutationState> {
        Ok(PeerRestClient::commit_tier_mutation(self, mutation_id, canonical_payload)
            .await?
            .state)
    }

    async fn abort_tier_mutation(
        &self,
        mutation_id: uuid::Uuid,
        canonical_prepare_payload: Bytes,
    ) -> Result<PeerTierMutationState> {
        Ok(PeerRestClient::abort_tier_mutation(self, mutation_id, canonical_prepare_payload)
            .await?
            .state)
    }
}

#[cfg(test)]
tokio::task_local! {
    static TIER_MUTATION_TEST_PEERS: Vec<Arc<dyn TierMutationPeer>>;
    static TIER_MUTATION_TEST_REVALIDATE_AT: i64;
}

async fn remote_tier_mutation_peers(api: &impl TierMutationTopology) -> io::Result<Vec<Arc<dyn TierMutationPeer>>> {
    #[cfg(test)]
    if let Ok(peers) = TIER_MUTATION_TEST_PEERS.try_with(|peers| peers.clone()) {
        return Ok(peers);
    }
    let slots = api.tier_mutation_topology().peer_grid_host_slots_sorted();
    let (peers, _, remote_topology_hosts) = PeerRestClient::build_clients_from_slots(slots);
    let peers = peers
        .into_iter()
        .flatten()
        .map(|peer| Arc::new(peer) as Arc<dyn TierMutationPeer>)
        .collect::<Vec<_>>();
    ensure_complete_tier_mutation_commit_peer_set(peers.len(), remote_topology_hosts.len())?;
    Ok(peers)
}

fn tier_mutation_owner_epochs<'a>(
    peers: &'a [Arc<dyn TierMutationPeer>],
    intent: &'a TierMutationIntent,
) -> futures::future::BoxFuture<'a, Option<BTreeMap<String, uuid::Uuid>>> {
    async move {
        let payload = Bytes::from(intent.encode().ok()?);
        let deadline = Instant::now() + TIER_MUTATION_PEER_RPC_TIMEOUT;
        let mut epochs = BTreeMap::new();
        for group in peers.chunks(8) {
            let mut pending = FuturesUnordered::new();
            for peer in group {
                let peer = peer.clone();
                let payload = payload.clone();
                let mutation_id = intent.mutation_id;
                pending.push(
                    async move {
                        let epoch = peer.tier_mutation_owner_epoch(mutation_id, payload).await?;
                        Some((peer.peer_label(), epoch))
                    }
                    .boxed(),
                );
            }
            while let Some(outcome) = timeout_at(deadline, pending.next()).await.ok()? {
                let (label, epoch) = outcome?;
                if epochs.insert(label, epoch).is_some() {
                    return None;
                }
            }
        }
        Some(epochs)
    }
    .boxed()
}

fn can_commit_expired_tier_proof<'a, S: TierReferenceProofStore>(
    api: &'a S,
    ownership: Option<&'a TierMutationOwnership>,
    intent: Option<&'a TierMutationIntent>,
    original_epochs: Option<&'a BTreeMap<String, uuid::Uuid>>,
) -> futures::future::BoxFuture<'a, bool> {
    async move {
        let (Some(owner), Some(intent), Some(epochs)) = (ownership, intent, original_epochs) else {
            return false;
        };
        if !owner.is_current() {
            return false;
        }
        let Ok(peers) = remote_tier_mutation_peers(api).await else {
            return false;
        };
        let topology_unchanged = if epochs.is_empty() {
            !owner.namespace.is_multi_voter_distributed() && peers.is_empty()
        } else {
            owner.namespace.is_multi_voter_distributed()
                && tier_mutation_owner_epochs(&peers, intent).await.as_ref() == Some(epochs)
        };
        topology_unchanged && owner.is_current()
    }
    .boxed()
}

async fn prepare_tier_mutation_peers(
    mutation_id: uuid::Uuid,
    peers: Vec<Arc<dyn TierMutationPeer>>,
    intent: &TierMutationIntent,
) -> std::result::Result<Vec<Arc<dyn TierMutationPeer>>, TierMutationPrepareFailure> {
    let payload = Bytes::from(intent.encode().map_err(|err| TierMutationPrepareFailure {
        error: tier_mutation_fanout_admin_error("prepare", err),
        prepared_peers: Vec::new(),
    })?);
    let peers = peers.into_iter().map(|peer| (peer.peer_label(), peer)).collect::<Vec<_>>();
    let fanout_deadline = tier_mutation_peer_fanout_deadline(Some(intent.expires_at_unix_nanos));
    let (started, mut outcomes) = run_bounded_tier_mutation_peer_calls(&peers, fanout_deadline, |index, peer| {
        let payload = payload.clone();
        async move {
            let deadline = Instant::now() + TIER_MUTATION_PEER_RPC_TIMEOUT;
            let result = timeout_at(deadline, peer.prepare_tier_mutation(mutation_id, payload)).await;
            (index, result)
        }
        .boxed()
    })
    .await;

    let mut prepared = Vec::with_capacity(peers.len());
    let mut failures = Vec::new();
    for (index, (label, peer)) in peers.into_iter().enumerate() {
        match outcomes[index].take() {
            Some(result) => match result {
                Ok(Ok(PeerTierMutationState::Prepared)) => prepared.push(peer),
                Ok(Ok(PeerTierMutationState::Committed)) => {}
                Ok(Ok(state)) => failures.push(format!("peer {label} returned unexpected state {state:?}")),
                Ok(Err(err)) => {
                    if tier_mutation_prepare_was_definitely_rejected(&err) {
                        failures.push(format!("peer {label}: {err}"));
                        continue;
                    }
                    // The request may have reached the peer and installed its
                    // durable Prepared block before the response failed (for
                    // example while draining an in-flight lease). Include it in
                    // abort fanout so ambiguous prepare outcomes fail closed
                    // without stranding a runtime block.
                    prepared.push(peer);
                    failures.push(format!("peer {label}: {err}"));
                }
                Err(_) => {
                    prepared.push(peer);
                    failures.push(format!("peer {label}: request timed out"));
                }
            },
            None if started[index] => {
                // The fanout-wide deadline cancelled an in-flight request.
                // Its durable result is unknown, so compensating Abort must
                // include this peer.
                prepared.push(peer);
                failures.push(format!("peer {label}: fanout deadline expired with request in flight"));
            }
            None => failures.push(format!("peer {label}: fanout deadline expired before request start")),
        }
    }
    if failures.is_empty() {
        Ok(prepared)
    } else {
        Err(TierMutationPrepareFailure {
            error: tier_mutation_fanout_admin_error("prepare", failures.join("; ")),
            prepared_peers: prepared,
        })
    }
}

fn tier_mutation_prepare_was_definitely_rejected(err: &Error) -> bool {
    tier_mutation_error_is_definitely_rejected(err)
}

struct TierMutationPrepareFailure {
    error: AdminError,
    prepared_peers: Vec<Arc<dyn TierMutationPeer>>,
}

type TierMutationPeerCallOutcome = std::result::Result<Result<PeerTierMutationState>, tokio::time::error::Elapsed>;

fn tier_mutation_peer_fanout_deadline(intent_expiry_unix_nanos: Option<i64>) -> Instant {
    let mut budget = TIER_MUTATION_PEER_FANOUT_TIMEOUT;
    if let Some(expires_at) = intent_expiry_unix_nanos {
        let now = OffsetDateTime::now_utc().unix_timestamp_nanos();
        let remaining = i128::from(expires_at).saturating_sub(now);
        let remaining = if remaining <= 0 {
            Duration::ZERO
        } else {
            Duration::from_nanos(u64::try_from(remaining).unwrap_or(u64::MAX))
        };
        budget = budget.min(remaining);
    }
    Instant::now() + budget
}

async fn run_bounded_tier_mutation_peer_calls<F>(
    peers: &[(String, Arc<dyn TierMutationPeer>)],
    fanout_deadline: Instant,
    make_call: F,
) -> (Vec<bool>, Vec<Option<TierMutationPeerCallOutcome>>)
where
    F: Fn(usize, Arc<dyn TierMutationPeer>) -> futures::future::BoxFuture<'static, (usize, TierMutationPeerCallOutcome)>,
{
    let mut started = vec![false; peers.len()];
    let mut outcomes = std::iter::repeat_with(|| None).take(peers.len()).collect::<Vec<_>>();
    let mut pending = FuturesUnordered::new();
    let mut next = 0;
    while next < peers.len() && pending.len() < TIER_MUTATION_PEER_FANOUT_CONCURRENCY && Instant::now() < fanout_deadline {
        started[next] = true;
        pending.push(make_call(next, peers[next].1.clone()));
        next += 1;
    }
    while !pending.is_empty() {
        let completed = match timeout_at(fanout_deadline, pending.next()).await {
            Ok(Some(completed)) => completed,
            Ok(None) | Err(_) => break,
        };
        outcomes[completed.0] = Some(completed.1);
        if next < peers.len() && Instant::now() < fanout_deadline {
            started[next] = true;
            pending.push(make_call(next, peers[next].1.clone()));
            next += 1;
        }
    }
    (started, outcomes)
}

async fn abort_tier_mutation_peers(intent: &TierMutationIntent, peers: Vec<Arc<dyn TierMutationPeer>>) -> io::Result<()> {
    let prepared = intent.original_prepared().map_err(io::Error::other)?;
    let payload = Bytes::from(prepared.encode().map_err(io::Error::other)?);
    let mutation_id = intent.mutation_id;
    let peers = peers.into_iter().map(|peer| (peer.peer_label(), peer)).collect::<Vec<_>>();
    let fanout_deadline = tier_mutation_peer_fanout_deadline(None);
    let (started, mut outcomes) = run_bounded_tier_mutation_peer_calls(&peers, fanout_deadline, |index, peer| {
        let payload = payload.clone();
        async move {
            let deadline = Instant::now() + TIER_MUTATION_PEER_RPC_TIMEOUT;
            let result = timeout_at(deadline, peer.abort_tier_mutation(mutation_id, payload)).await;
            (index, result)
        }
        .boxed()
    })
    .await;
    let mut failures = Vec::new();
    for (index, (label, _)) in peers.iter().enumerate() {
        match outcomes[index].take() {
            Some(result) => match result {
                Ok(Ok(PeerTierMutationState::Aborted)) => {}
                Ok(Ok(state)) => {
                    failures.push(format!("peer {label} returned unexpected abort state {state:?}"));
                }
                Ok(Err(err)) => failures.push(format!("peer {label}: {err}")),
                Err(_) => failures.push(format!("peer {label}: request timed out")),
            },
            None if started[index] => failures.push(format!("peer {label}: fanout deadline expired with request in flight")),
            None => failures.push(format!("peer {label}: fanout deadline expired before request start")),
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(tier_mutation_replay_error(failures.join("; ")))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum TierCommitMode {
    Live,
    Replay,
}

async fn commit_tier_mutation_peers(
    mutation_id: uuid::Uuid,
    peers: Vec<Arc<dyn TierMutationPeer>>,
    committed_config_etag: &str,
    mode: TierCommitMode,
) -> io::Result<()> {
    let payload = Bytes::copy_from_slice(committed_config_etag.as_bytes());
    let peers = peers.into_iter().map(|peer| (peer.peer_label(), peer)).collect::<Vec<_>>();
    let fanout_deadline = tier_mutation_peer_fanout_deadline(None);
    let call = |budget: Duration| {
        let payload = payload.clone();
        move |index, peer: Arc<dyn TierMutationPeer>| {
            let payload = payload.clone();
            async move {
                let result = timeout_at(Instant::now() + budget, peer.commit_tier_mutation(mutation_id, payload)).await;
                (index, result)
            }
            .boxed()
        }
    };
    // Starting peers can spend the entire RPC budget waiting for their store.
    // Give every wave a turn, then replay only local timeouts with the same
    // mutation ID and ETag. Never extend the deadline or retry a peer rejection.
    let waves = peers.len().div_ceil(TIER_MUTATION_PEER_FANOUT_CONCURRENCY);
    let share_budget = mode == TierCommitMode::Replay && waves > 1;
    let budget = if share_budget {
        TIER_MUTATION_PEER_FANOUT_TIMEOUT / u32::try_from(waves + 1).unwrap_or(u32::MAX)
    } else {
        TIER_MUTATION_PEER_RPC_TIMEOUT
    };
    let (started, mut outcomes) = run_bounded_tier_mutation_peer_calls(&peers, fanout_deadline, call(budget)).await;
    if share_budget {
        let timed_out = outcomes
            .iter()
            .enumerate()
            .filter_map(|(i, outcome)| matches!(outcome, Some(Err(_))).then_some(i))
            .collect::<Vec<_>>();
        let retry = timed_out.iter().map(|&index| peers[index].clone()).collect::<Vec<_>>();
        let (_, retried) =
            run_bounded_tier_mutation_peer_calls(&retry, fanout_deadline, call(TIER_MUTATION_PEER_RPC_TIMEOUT)).await;
        for (index, outcome) in timed_out.into_iter().zip(retried) {
            outcomes[index] = outcome;
        }
    }
    let mut failures = Vec::new();
    for (index, (label, _)) in peers.iter().enumerate() {
        match outcomes[index].take() {
            Some(result) => match result {
                Ok(Ok(PeerTierMutationState::Committed)) => {}
                Ok(Ok(state)) => failures.push(format!("peer {label} returned unexpected state {state:?}")),
                Ok(Err(err)) => failures.push(format!("peer {label}: {err}")),
                Err(_) => failures.push(format!("peer {label}: request timed out")),
            },
            None if started[index] => failures.push(format!("peer {label}: fanout deadline expired with request in flight")),
            None => failures.push(format!("peer {label}: fanout deadline expired before request start")),
        }
    }
    if failures.is_empty() {
        Ok(())
    } else {
        Err(tier_mutation_replay_error(failures.join("; ")))
    }
}

fn tier_config_digest(bytes: &[u8]) -> TierMutationDigest {
    Sha256::digest(bytes).into()
}

pub(crate) fn tier_config_candidate_digest(candidate: &TierConfigMgr) -> io::Result<TierMutationDigest> {
    let bytes = encode_external_tiering_config_blob(candidate)?;
    Ok(tier_config_digest(&bytes))
}

fn tier_mutation_intent_expiry_unix_nanos() -> i64 {
    let now = OffsetDateTime::now_utc().unix_timestamp_nanos();
    let ttl = i128::try_from(TIER_MUTATION_INTENT_TTL.as_nanos()).unwrap_or(i128::MAX);
    i64::try_from(now.saturating_add(ttl)).unwrap_or(i64::MAX)
}

fn build_coordinator_tier_mutation_intent(
    kind: TierMutationIntentKind,
    old_config_etag: Option<String>,
    candidate: &TierConfigMgr,
    affected_targets: Vec<TierMutationIntentTarget>,
) -> io::Result<Option<TierMutationIntent>> {
    if affected_targets.is_empty() || (old_config_etag.is_none() && kind != TierMutationIntentKind::Add) {
        return Ok(None);
    }
    Ok(Some(TierMutationIntent {
        requires_native_azure: candidate.tiers.values().any(TierConfig::is_native_azure),
        mutation_id: uuid::Uuid::new_v4(),
        revision: 1,
        kind,
        state: TierMutationIntentState::Prepared,
        old_config_etag,
        committed_config_etag: None,
        candidate_digest: tier_config_candidate_digest(candidate)?,
        affected_targets,
        expires_at_unix_nanos: tier_mutation_intent_expiry_unix_nanos(),
    }))
}

async fn save_coordinator_tier_mutation_intent<S>(api: Arc<S>, intent: Option<&TierMutationIntent>) -> io::Result<()>
where
    S: TierReferenceProofStore,
{
    if let Some(intent) = intent {
        let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
        save_tier_coordinator_mutation_intent_record_if_absent(api, intent)
            .await
            .map_err(io::Error::other)?;
    }
    Ok(())
}

async fn commit_coordinator_tier_mutation_intent<S>(
    api: Arc<S>,
    intent: Option<&TierMutationIntent>,
    committed_config_etag: &str,
) -> io::Result<()>
where
    S: TierReferenceProofStore,
{
    if let Some(intent) = intent {
        let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
        advance_tier_coordinator_mutation_intent_record_idempotent(
            api,
            intent.mutation_id,
            TierMutationIntentState::Committed,
            Some(committed_config_etag.to_string()),
        )
        .await
        .map_err(io::Error::other)?;
    }
    Ok(())
}

async fn abort_coordinator_tier_mutation_intent<S>(api: Arc<S>, intent: Option<&TierMutationIntent>) -> bool
where
    S: TierReferenceProofStore,
{
    let Some(intent) = intent else {
        return true;
    };
    let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
    match advance_tier_coordinator_mutation_intent_record_idempotent(
        api,
        intent.mutation_id,
        TierMutationIntentState::Aborted,
        None,
    )
    .await
    {
        Ok(_) => true,
        Err(err) => {
            warn!(
                event = "tier_mutation_abort",
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_TIER,
                result = "coordinator_abort_failed",
                mutation_id = %intent.mutation_id,
                error = ?err,
                "tier mutation abort incomplete"
            );
            false
        }
    }
}

async fn abort_prepared_tier_mutation<S>(
    handle: &Arc<RwLock<TierConfigMgr>>,
    api: Arc<S>,
    intent: Option<&TierMutationIntent>,
    prepared_peers: Vec<Arc<dyn TierMutationPeer>>,
) -> bool
where
    S: TierReferenceProofStore,
{
    let Some(intent) = intent else {
        return true;
    };
    if let Err(err) = abort_tier_mutation_peers(intent, prepared_peers).await {
        warn!(
            event = "tier_mutation_abort",
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_TIER,
            result = "peer_abort_failed",
            mutation_id = %intent.mutation_id,
            error = ?err,
            "tier mutation abort incomplete"
        );
        // The coordinator record remains Prepared so recovery can retry the
        // genuinely ambiguous peer cleanup. The local data path must not stay
        // fenced merely because a remote Abort response was lost.
        if let Err(clear_err) = TierConfigMgr::clear_prepared_mutation_intent_block(handle, intent.mutation_id).await {
            warn!(
                event = "tier_mutation_abort",
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_TIER,
                result = "runtime_fence_clear_failed",
                mutation_id = %intent.mutation_id,
                error = ?clear_err,
                "tier mutation abort incomplete"
            );
        }
        return false;
    }
    let coordinator_aborted = abort_coordinator_tier_mutation_intent(api, Some(intent)).await;
    let runtime_cleared = if let Err(err) = TierConfigMgr::clear_prepared_mutation_intent_block(handle, intent.mutation_id).await
    {
        warn!(
            event = "tier_mutation_abort",
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_TIER,
            result = "runtime_fence_clear_failed",
            mutation_id = %intent.mutation_id,
            error = ?err,
            "tier mutation abort incomplete"
        );
        false
    } else {
        true
    };
    coordinator_aborted && runtime_cleared
}

const TIER_PROOF_CONTROL_POLL_INTERVAL: Duration = Duration::from_millis(200);

fn is_transient_proof_control_read(error: &Error) -> bool {
    error.is_quorum_error()
        || matches!(
            error,
            Error::Timeout | Error::DiskNotFound | Error::Lock(rustfs_lock::LockError::Timeout { .. })
        )
        || matches!(error, Error::Io(error) if matches!(error.kind(), io::ErrorKind::TimedOut | io::ErrorKind::Interrupted |
            io::ErrorKind::WouldBlock | io::ErrorKind::ConnectionReset | io::ErrorKind::ConnectionAborted))
}

async fn read_proof_control_for_watch<S: EcstoreObjectIO>(api: Arc<S>, id: uuid::Uuid) -> Result<Option<(ProofControl, String)>> {
    let deadline = Instant::now() + get_lock_acquire_timeout();
    loop {
        match timeout_at(deadline, ProofControl::read(api.clone(), id)).await {
            Ok(Err(error)) if is_transient_proof_control_read(&error) => {
                tokio::time::sleep_until((Instant::now() + TIER_PROOF_CONTROL_POLL_INTERVAL).min(deadline)).await;
                if Instant::now() >= deadline {
                    return Err(error);
                }
            }
            Ok(result) => return result,
            Err(_) => return Err(Error::Timeout),
        }
    }
}

type TierProofRun = (Option<Arc<TierProofProgress>>, std::result::Result<(), AdminError>);

fn supervise_tier_reference_proof<'a, S: TierReferenceProofStore>(
    api: Arc<S>,
    intent: &'a TierMutationIntent,
    config_revision: Option<[u8; 32]>,
    force: bool,
    owner: &'a TierMutationOwnership,
) -> futures::future::BoxFuture<'a, TierProofRun> {
    async move {
        let mut control = ProofControl::new(intent);
        control.config_revision = config_revision;
        if let Err(error) = control.save(api.clone(), None).await {
            return (None, Err(AdminError::msg(&error.to_string())));
        }
        let progress = TierProofProgress::start(intent);
        let watch_control = async {
            let mut next_snapshot = Instant::now() + Duration::from_secs(5);
            loop {
                tokio::time::sleep(TIER_PROOF_CONTROL_POLL_INTERVAL).await;
                if !owner.is_current() {
                    return Err(tier_validation_timeout("Lost tier mutation ownership during reference proof"));
                }
                match read_proof_control_for_watch(api.clone(), intent.mutation_id).await {
                    Ok(Some((mut record, etag))) if record.matches(intent) && record.state == ProofState::Scanning => {
                        if owner.namespace.is_multi_voter_distributed() && Instant::now() >= next_snapshot {
                            next_snapshot = Instant::now() + Duration::from_secs(5);
                            record.set_snapshot(progress.snapshot());
                            // The durable decision uses CAS at commit. Unavailable
                            // status telemetry must not invalidate the proof.
                            let _ = tokio::time::timeout(get_lock_acquire_timeout(), record.save(api.clone(), Some(etag))).await;
                        }
                    }
                    Ok(Some((record, _))) if record.matches(intent) && record.state.abort_requested() => {
                        return Err(record.state.exit_error(intent.mutation_id));
                    }
                    _ => return Err(AdminError::msg("Cannot verify the tier proof control record")),
                }
            }
        };
        let mut result = tokio::select! {
            biased;
            () = progress.stalled() => Ok(()),
            result = watch_control => result,
            result = ensure_no_authoritative_tier_object_references_with_progress(
                api.clone(),
                &intent.affected_targets,
                force,
                &progress,
            ) => result,
        };
        if progress.seal() {
            match ProofControl::change(
                api,
                intent.mutation_id,
                |record| (record.matches(intent) && record.state == ProofState::Scanning).then_some(ProofState::TimingOut),
                Some(progress.snapshot()),
            )
            .await
            {
                Ok(Some(record)) if record.matches(intent) => result = Err(record.state.exit_error(intent.mutation_id)),
                _ => result = Err(ProofState::TimingOut.exit_error(intent.mutation_id)),
            }
        }
        (Some(progress), result)
    }
    .boxed()
}

struct TierUncommittedMutation<'a> {
    handle: &'a Arc<RwLock<TierConfigMgr>>,
    intent: Option<&'a TierMutationIntent>,
    owner: Option<&'a TierMutationOwnership>,
    progress: Option<&'a TierProofProgress>,
}

impl<'a> TierUncommittedMutation<'a> {
    /// Abort a mutation before writing its config, or after read-back proves
    /// that the previous config still owns the same ETag.
    fn abort<S: TierReferenceProofStore>(
        self,
        api: Arc<S>,
        peers: Vec<Arc<dyn TierMutationPeer>>,
        cause: TierConfigUpdateError,
    ) -> futures::future::BoxFuture<'a, TierConfigUpdateError> {
        async move {
            let Some(intent) = self.intent else {
                return cause;
            };
            let id = intent.mutation_id;
            let snapshot = self.progress.map(TierProofProgress::snapshot);
            let pending = || TierConfigUpdateError::Publish(ProofState::Aborting.exit_error(id));
            let owner_can_recover = || self.owner.is_none_or(TierMutationOwnership::may_recover);
            let decision = if self.owner.is_some() {
                ProofControl::change(
                    api.clone(),
                    id,
                    |record| {
                        (record.matches(intent) && matches!(record.state, ProofState::Scanning | ProofState::Committing))
                            .then_some(ProofState::Aborting)
                    },
                    snapshot,
                )
                .await
            } else {
                Ok(None)
            };
            let control = match decision {
                Ok(Some(decision)) if decision.matches(intent) && decision.state.abort_requested() => decision,
                Ok(None) if self.progress.is_none() && owner_can_recover() => {
                    if !abort_prepared_tier_mutation(self.handle, api, Some(intent), peers).await {
                        TierConfigMgr::request_committed_mutation_refresh(self.handle).await;
                    }
                    return cause;
                }
                _ => {
                    TierConfigMgr::request_committed_mutation_refresh(self.handle).await;
                    return pending();
                }
            };
            // A revoked coordinator can still fence its own proof with CAS.
            // Only the current namespace owner may alter peer/admission state.
            if !owner_can_recover() {
                TierConfigMgr::request_committed_mutation_refresh(self.handle).await;
                return pending();
            }
            let cleanup = abort_prepared_tier_mutation(self.handle, api.clone(), Some(intent), peers);
            if !matches!(tokio::time::timeout(Duration::from_secs(30), cleanup).await, Ok(true)) {
                if let Some(state) = control.state.cleanup_pending() {
                    let _ = ProofControl::change(
                        api,
                        id,
                        |record| (record.matches(intent) && record.state == control.state).then_some(state),
                        snapshot,
                    )
                    .await;
                }
                TierConfigMgr::request_committed_mutation_refresh(self.handle).await;
                return pending();
            }

            let terminal = control.state.abort_terminal();
            let finalized = ProofControl::change(
                api.clone(),
                id,
                |record| (record.matches(intent) && record.state == control.state).then_some(terminal),
                snapshot,
            )
            .await;
            if !matches!(finalized, Ok(Some(record)) if record.matches(intent) && record.state == terminal) {
                TierConfigMgr::request_committed_mutation_refresh(self.handle).await;
                return pending();
            }
            let _guard = acquire_tier_mutation_mutex(id).await;
            let mut aborted = intent.clone();
            if aborted.advance(TierMutationIntentState::Aborted, None).is_err()
                || !matches!(
                    TierConfigMgr::delete_exact_coordinator_terminal_mutation_intent(api, &aborted).await,
                    Ok(true)
                )
            {
                TierConfigMgr::request_committed_mutation_refresh(self.handle).await;
                return pending();
            }
            match terminal {
                ProofState::Cancelled | ProofState::TimedOut => TierConfigUpdateError::Publish(terminal.exit_error(id)),
                _ => cause,
            }
        }
        .boxed()
    }
}

fn committed_tier_mutation_intent(
    intent: Option<&TierMutationIntent>,
    committed_config_etag: &str,
) -> io::Result<Option<TierMutationIntent>> {
    let Some(intent) = intent else {
        return Ok(None);
    };
    let mut committed = intent.clone();
    committed
        .advance(TierMutationIntentState::Committed, Some(committed_config_etag.to_string()))
        .map_err(io::Error::other)?;
    Ok(Some(committed))
}

async fn apply_tier_candidate_mutation(
    mutation: TierCandidateMutation,
    candidate: &mut TierConfigMgr,
    deadline: Instant,
) -> std::result::Result<Option<String>, AdminError> {
    if matches!(&mutation, TierCandidateMutation::Add(_, _) | TierCandidateMutation::Edit(_, _)) {
        // Add/Edit validation performs its own deadline-aware cleanup. Do not
        // wrap it in an outer timeout that would cancel an uncertain probe.
        return mutation.apply(candidate, Some(deadline)).await;
    }
    match timeout_at(deadline, mutation.apply(candidate, None)).await {
        Ok(result) => result,
        Err(_) => {
            let mut err = ERR_TIER_BACKEND_IN_USE.clone();
            err.message = "Timed out validating the remote tier mutation".to_string();
            Err(err)
        }
    }
}

async fn prevalidate_tier_candidate_mutation(
    mut candidate: TierConfigMgr,
    version: Option<String>,
    mutation: TierCandidateMutation,
) -> std::result::Result<PrevalidatedTierCandidateMutation, TierConfigUpdateError> {
    let kind = mutation.intent_kind();
    if version.is_none() && !candidate.tiers.is_empty() && kind != TierMutationIntentKind::Add {
        return Err(TierConfigUpdateError::Load(io::Error::other(
            "tier configuration mutation requires an existing config ETag",
        )));
    }
    let explicit_tier_name = mutation.explicit_tier_name().map(str::to_string);
    let force = mutation.force();
    let current = TierConfigMgr {
        driver_cache: HashMap::new(),
        tiers: candidate
            .tiers
            .iter()
            .map(|(tier_name, config)| (tier_name.clone(), config.clone_with_credentials()))
            .collect(),
        last_refreshed_at: candidate.last_refreshed_at,
    };
    let validation_deadline = Instant::now() + TIER_REMOTE_VALIDATION_TIMEOUT;
    let driver_tier = apply_tier_candidate_mutation(mutation, &mut candidate, validation_deadline)
        .await
        .map_err(TierConfigUpdateError::Mutation)?;
    let candidate_digest = tier_config_candidate_digest(&candidate).map_err(TierConfigUpdateError::Save)?;
    Ok(PrevalidatedTierCandidateMutation {
        candidate,
        current,
        version,
        kind,
        explicit_tier_name,
        force,
        driver_tier,
        candidate_digest,
    })
}

fn changed_tier_names(current: &TierConfigMgr, replacement: &TierConfigMgr) -> HashSet<String> {
    let mut changed = HashSet::new();
    for (tier_name, current_config) in &current.tiers {
        if replacement
            .tiers
            .get(tier_name)
            .is_none_or(|replacement_config| !tier_configs_match(tier_name, current_config, replacement_config))
        {
            changed.insert(tier_name.clone());
        }
    }
    changed.extend(
        replacement
            .tiers
            .keys()
            .filter(|tier_name| !current.tiers.contains_key(*tier_name))
            .cloned(),
    );
    changed
}

fn replaced_tier_destinations(
    current: &TierConfigMgr,
    replacement: &TierConfigMgr,
) -> std::result::Result<HashMap<String, TierConfig>, AdminError> {
    let mut replaced = HashMap::new();
    for (tier_name, current_config) in &current.tiers {
        let changed = match replacement.tiers.get(tier_name) {
            Some(replacement_config) => {
                if matches!(current_config.tier_type, TierType::Wasabi)
                    != matches!(replacement_config.tier_type, TierType::Wasabi)
                {
                    let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                    admin_err.message =
                        "Changing an existing remote tier to or from Wasabi is not supported; add a new tier instead".to_string();
                    return Err(admin_err);
                }
                let current_identity = tier_backend_identity(current_config).map_err(|err| {
                    let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                    admin_err.message = err.to_string();
                    admin_err
                })?;
                let replacement_identity = tier_backend_identity(replacement_config).map_err(|err| {
                    let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                    admin_err.message = err.to_string();
                    admin_err
                })?;
                current_identity != replacement_identity
            }
            None => true,
        };
        if changed {
            replaced.insert(tier_name.clone(), current_config.clone_with_credentials());
        }
    }
    Ok(replaced)
}

fn encode_tier_backend_identity(
    tier_type: &str,
    endpoint: &str,
    bucket: &str,
    prefix: &str,
    region: &str,
    routing_account: &str,
) -> io::Result<TierDestinationId> {
    let encoded = rmp_serde::to_vec(&(
        TIER_BACKEND_IDENTITY_VERSION,
        tier_type,
        endpoint,
        bucket,
        prefix,
        region,
        routing_account,
    ))
    .map_err(|err| io::Error::other(format!("serialize tier backend identity failed: {err}")))?;
    Ok(Sha256::digest(encoded).into())
}

fn tier_backend_identity(config: &TierConfig) -> io::Result<TierDestinationId> {
    if matches!(config.tier_type, TierType::Wasabi) {
        let wasabi = config
            .wasabi
            .as_ref()
            .ok_or_else(|| io::Error::other("tier backend identity payload is missing"))?;
        return encode_tier_backend_identity(
            "s3",
            &wasabi.canonical_endpoint()?,
            &wasabi.bucket,
            normalized_tier_prefix(&config.tier_type, &wasabi.prefix),
            &wasabi.region,
            "",
        );
    }

    let (tier_type, endpoint, bucket, prefix, region, routing_account) = match config.tier_type {
        TierType::S3 => config.s3.as_ref().map(|value| {
            (
                "s3",
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                value.region.as_str(),
                "",
            )
        }),
        TierType::Wasabi => None,
        TierType::RustFS => config.rustfs.as_ref().map(|value| {
            (
                "rustfs",
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                value.region.as_str(),
                "",
            )
        }),
        TierType::MinIO => config.minio.as_ref().map(|value| {
            (
                "minio",
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                value.region.as_str(),
                "",
            )
        }),
        TierType::Aliyun => config.aliyun.as_ref().map(|value| {
            (
                "aliyun",
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                value.region.as_str(),
                "",
            )
        }),
        TierType::Tencent => config.tencent.as_ref().map(|value| {
            (
                "tencent",
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                value.region.as_str(),
                "",
            )
        }),
        TierType::Huaweicloud => config.huaweicloud.as_ref().map(|value| {
            (
                "huaweicloud",
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                value.region.as_str(),
                "",
            )
        }),
        TierType::Azure => config.azure.as_ref().map(|value| {
            (
                if config.is_native_azure() { "azure-blob-v1" } else { "azure" },
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                if config.is_native_azure() { "" } else { value.region.as_str() },
                value.access_key.as_str(),
            )
        }),
        TierType::GCS => config.gcs.as_ref().map(|value| {
            (
                "gcs",
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                value.region.as_str(),
                "",
            )
        }),
        TierType::R2 => config.r2.as_ref().map(|value| {
            (
                "r2",
                value.endpoint.as_str(),
                value.bucket.as_str(),
                value.prefix.as_str(),
                value.region.as_str(),
                "",
            )
        }),
        TierType::Unsupported => None,
    }
    .ok_or_else(|| io::Error::other("tier backend identity payload is missing"))?;
    let prefix = normalized_tier_prefix(&config.tier_type, prefix);
    encode_tier_backend_identity(tier_type, endpoint, bucket, prefix, region, routing_account)
}

pub(crate) fn tier_destination_id_from_metadata(metadata: &HashMap<String, String>) -> io::Result<Option<TierDestinationId>> {
    let Some(encoded) = rustfs_utils::http::metadata_compat::get_consistent_str(
        metadata,
        rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
    ) else {
        if rustfs_utils::http::metadata_compat::contains_key_str(
            metadata,
            rustfs_utils::http::metadata_compat::SUFFIX_TRANSITION_TIER_DESTINATION_ID,
        ) {
            return Err(io::Error::other(
                "transition tier backend identity compatibility keys conflict or are empty",
            ));
        }
        return Ok(None);
    };
    if encoded.len() != 64 || !encoded.is_ascii() {
        return Err(io::Error::other("transition tier backend identity has an invalid length"));
    }
    let mut identity = [0_u8; 32];
    for (index, byte) in identity.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&encoded[index * 2..index * 2 + 2], 16)
            .map_err(|_| io::Error::other("transition tier backend identity is not valid hexadecimal"))?;
    }
    Ok(Some(identity))
}

fn normalized_tier_prefix<'a>(tier_type: &TierType, prefix: &'a str) -> &'a str {
    match tier_type {
        TierType::S3 | TierType::Wasabi => prefix.trim_matches('/'),
        TierType::RustFS
        | TierType::MinIO
        | TierType::Aliyun
        | TierType::Tencent
        | TierType::Huaweicloud
        | TierType::Azure
        | TierType::GCS
        | TierType::R2 => prefix.strip_suffix('/').unwrap_or(prefix),
        TierType::Unsupported => prefix,
    }
}

fn tier_exact_get_delete(config: &TierConfig) -> bool {
    config.is_native_azure() || ProviderVersionCapabilities::for_tier_type(&config.tier_type.as_lowercase()).exact_get_delete
}

struct TierDriverGeneration {
    tier_name: Arc<str>,
    tier_config: TierConfig,
    generation: DriverRevision,
    // Process-local only: this may reflect credential changes and must never be persisted or logged.
    config_fingerprint: TierDriverFingerprint,
    // Durable cleanup identity: routing fields only, with all credentials excluded.
    backend_identity: TierDestinationId,
    exact_get_delete: bool,
    driver: SharedWarmBackend,
    reconciler: tokio::sync::OnceCell<
        Option<Arc<dyn crate::services::tier::warm_backend::TransitionCandidateReconciler + Send + Sync + 'static>>,
    >,
    accepting: AtomicBool,
    active_leases: AtomicUsize,
    drained: tokio::sync::Notify,
}

struct SharedWarmBackendProxy(SharedWarmBackend);

pub(super) fn shared_backend_proxy(driver: SharedWarmBackend) -> WarmBackendImpl {
    Box::new(SharedWarmBackendProxy(driver))
}

#[async_trait::async_trait]
impl WarmBackend for SharedWarmBackendProxy {
    async fn probe_legacy_metadata(
        &self,
        object: &str,
        remote_version: Option<&str>,
    ) -> io::Result<crate::services::tier::warm_backend::LegacyTransitionStateProbe> {
        self.0.probe_legacy_metadata(object, remote_version).await
    }

    async fn validate(&self) -> io::Result<()> {
        self.0.validate().await
    }

    fn validate_remote_version_id(&self, remote_version_id: &str) -> io::Result<()> {
        self.0.validate_remote_version_id(remote_version_id)
    }

    fn has_guarded_validation_probe(&self) -> bool {
        self.0.has_guarded_validation_probe()
    }

    async fn recover_probe_target(&self, object: &str) -> std::io::Result<TransitionCandidateProbe> {
        self.0.recover_probe_target(object).await
    }

    async fn put_validation_probe(&self, object: &str, nonce: uuid::Uuid) -> io::Result<ValidationProbe> {
        self.0.put_validation_probe(object, nonce).await
    }

    async fn remove_discovered_probe(&self, object: &str, version: &str, nonce: uuid::Uuid) -> io::Result<()> {
        self.0.remove_discovered_probe(object, version, nonce).await
    }

    async fn remove_probe_if_match(&self, object: &str, version: &str, etag: &str) -> io::Result<()> {
        self.0.remove_probe_if_match(object, version, etag).await
    }

    async fn put(&self, object: &str, r: rustfs_s3_client::transition_api::ReaderImpl, length: i64) -> io::Result<String> {
        self.0.put(object, r, length).await
    }

    async fn put_with_meta(
        &self,
        object: &str,
        r: rustfs_s3_client::transition_api::ReaderImpl,
        length: i64,
        meta: HashMap<String, String>,
    ) -> io::Result<String> {
        self.0.put_with_meta(object, r, length, meta).await
    }

    async fn get(
        &self,
        object: &str,
        rv: &str,
        opts: crate::services::tier::warm_backend::WarmBackendGetOpts,
    ) -> io::Result<rustfs_s3_client::transition_api::ReadCloser> {
        self.0.get(object, rv, opts).await
    }

    async fn remove(&self, object: &str, rv: &str) -> io::Result<()> {
        self.0.remove(object, rv).await
    }

    async fn remove_exact(&self, object: &str, rv: &str) -> io::Result<()> {
        self.0.remove_exact(object, rv).await
    }

    async fn probe_transition_candidate(&self, object: &str) -> io::Result<TransitionCandidateProbe> {
        self.0.probe_transition_candidate(object).await
    }

    async fn probe_transition_version(&self, object: &str, remote_version_id: &str) -> io::Result<TransitionCandidateProbe> {
        self.0.probe_transition_version(object, remote_version_id).await
    }

    async fn in_use(&self) -> io::Result<bool> {
        self.0.in_use().await
    }
}

pub(crate) struct TierOperationLease {
    inner: Arc<TierDriverGeneration>,
    runtime: Arc<Mutex<TierDriverRuntime>>,
}

impl TierOperationLease {
    fn try_new(
        inner: Arc<TierDriverGeneration>,
        runtime: Arc<Mutex<TierDriverRuntime>>,
    ) -> std::result::Result<Self, AdminError> {
        inner
            .active_leases
            .try_update(Ordering::AcqRel, Ordering::Acquire, |active| active.checked_add(1))
            .map_err(|_| {
                let mut err = ERR_TIER_INVALID_CONFIG.clone();
                err.message = "Remote tier operation lease capacity exhausted".to_string();
                err
            })?;
        Ok(Self { inner, runtime })
    }

    pub(crate) fn try_clone(&self) -> std::result::Result<Self, AdminError> {
        Self::try_new(self.inner.clone(), self.runtime.clone())
    }
}

impl Drop for TierOperationLease {
    fn drop(&mut self) {
        let result = self
            .inner
            .active_leases
            .try_update(Ordering::AcqRel, Ordering::Acquire, |active| active.checked_sub(1));
        match result {
            Ok(1) => self.inner.drained.notify_one(),
            Ok(_) => {}
            Err(_) => {
                error!(
                    tier = self.tier_name(),
                    tier_generation = self.generation(),
                    "tier operation lease counter underflow"
                );
            }
        }
    }
}

impl Deref for TierOperationLease {
    type Target = dyn WarmBackend + Send + Sync + 'static;

    fn deref(&self) -> &Self::Target {
        self.inner.driver.as_ref()
    }
}

impl TierOperationLease {
    pub(crate) fn tier_name(&self) -> &str {
        &self.inner.tier_name
    }

    pub(crate) fn generation(&self) -> DriverRevision {
        self.inner.generation
    }

    pub(crate) fn backend_identity(&self) -> TierDestinationId {
        self.inner.backend_identity
    }

    pub(crate) async fn probe_transition_candidate_for(
        &self,
        object: &str,
        transaction_id: uuid::Uuid,
    ) -> io::Result<TransitionCandidateProbe> {
        let Some(reconciler) = self
            .inner
            .reconciler
            .get_or_try_init(|| async {
                crate::services::tier::warm_backend::new_transition_candidate_reconciler(&self.inner.tier_config)
                    .await
                    .map(|reconciler| reconciler.map(Arc::from))
            })
            .await
            .map_err(|err| io::Error::other(err.message))?
        else {
            return self.inner.driver.probe_transition_candidate(object).await;
        };
        reconciler
            .probe_transition_candidate_for(
                object,
                crate::services::tier::warm_backend::TransitionCandidateIdentity {
                    transaction_id,
                    destination_id: self.backend_identity(),
                },
            )
            .await
    }

    pub(crate) fn validate_remote_version_id(&self, remote_version_id: &str) -> io::Result<()> {
        self.inner.driver.validate_remote_version_id(remote_version_id)?;
        if !remote_version_id.is_empty() && !self.inner.exact_get_delete {
            return Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "remote tier does not support exact versioned GET and DELETE",
            ));
        }
        Ok(())
    }

    pub(crate) async fn probe_transition_version(
        &self,
        object: &str,
        remote_version_id: &str,
    ) -> io::Result<TransitionCandidateProbe> {
        self.validate_remote_version_id(remote_version_id)?;
        self.inner.driver.probe_transition_version(object, remote_version_id).await
    }

    pub(crate) async fn probe_legacy_transition_state(
        &self,
        object: &str,
        remote_version: Option<&str>,
    ) -> io::Result<crate::services::tier::warm_backend::LegacyTransitionStateProbe> {
        let Some(reconciler) = self
            .inner
            .reconciler
            .get_or_try_init(|| async {
                crate::services::tier::warm_backend::new_transition_candidate_reconciler(&self.inner.tier_config)
                    .await
                    .map(|reconciler| reconciler.map(Arc::from))
            })
            .await
            .map_err(|err| io::Error::other(err.message))?
        else {
            return self.inner.driver.probe_legacy_metadata(object, remote_version).await;
        };
        reconciler.probe_legacy_transition_state(object, remote_version).await
    }

    pub(crate) fn is_current_generation(&self) -> bool {
        lock_unpoisoned(&self.runtime)
            .generations
            .get(self.tier_name())
            .is_some_and(|current| {
                current.generation == self.generation()
                    && current.accepting.load(Ordering::Acquire)
                    && Arc::ptr_eq(current, &self.inner)
            })
    }

    #[cfg(test)]
    async fn is_current(&self, handle: &Arc<RwLock<TierConfigMgr>>) -> bool {
        let manager = handle.read().await;
        let Some(runtime) = registered_tier_driver_runtime(&manager) else {
            return false;
        };
        if !Arc::ptr_eq(&runtime, &self.runtime) {
            return false;
        }
        self.is_current_generation()
    }
}

impl TierDriverGeneration {
    async fn wait_for_no_active_leases(&self) {
        loop {
            let notified = self.drained.notified();
            if self.active_leases.load(Ordering::Acquire) == 0 {
                return;
            }
            notified.await;
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct ExternalTierConfigMgr {
    #[serde(rename = "Tiers")]
    tiers: BTreeMap<String, ExternalTierConfig>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct ExternalTierConfig {
    #[serde(rename = "Version")]
    version: String,
    #[serde(rename = "Type")]
    tier_type: i32,
    #[serde(rename = "Name")]
    name: String,
    #[serde(rename = "S3")]
    s3: Option<ExternalTierS3>,
    #[serde(rename = "Azure")]
    azure: Option<ExternalTierAzure>,
    #[serde(rename = "GCS")]
    gcs: Option<ExternalTierGcs>,
    #[serde(rename = "MinIO", alias = "Compatible")]
    compatible_backend: Option<ExternalTierCompatible>,
    #[serde(rename = "XTierType", skip_serializing_if = "Option::is_none")]
    tier_type_hint: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct ExternalTierS3 {
    #[serde(rename = "Endpoint")]
    endpoint: String,
    #[serde(rename = "AccessKey")]
    access_key: String,
    #[serde(rename = "SecretKey")]
    secret_key: String,
    #[serde(rename = "Bucket")]
    bucket: String,
    #[serde(rename = "Prefix")]
    prefix: String,
    #[serde(rename = "Region")]
    region: String,
    #[serde(rename = "StorageClass")]
    storage_class: String,
    #[serde(rename = "AWSRole")]
    aws_role: bool,
    #[serde(rename = "AWSRoleWebIdentityTokenFile")]
    aws_role_web_identity_token_file: String,
    #[serde(rename = "AWSRoleARN")]
    aws_role_arn: String,
    #[serde(rename = "AWSRoleSessionName")]
    aws_role_session_name: String,
    #[serde(rename = "AWSRoleDurationSeconds")]
    aws_role_duration_seconds: i32,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct ExternalServicePrincipalAuth {
    #[serde(rename = "TenantID")]
    tenant_id: String,
    #[serde(rename = "ClientID")]
    client_id: String,
    #[serde(rename = "ClientSecret")]
    client_secret: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct ExternalTierAzure {
    #[serde(rename = "Endpoint")]
    endpoint: String,
    #[serde(rename = "AccountName")]
    account_name: String,
    #[serde(rename = "AccountKey")]
    account_key: String,
    #[serde(rename = "Bucket")]
    bucket: String,
    #[serde(rename = "Prefix")]
    prefix: String,
    #[serde(rename = "Region")]
    region: String,
    #[serde(rename = "StorageClass")]
    storage_class: String,
    #[serde(rename = "SPAuth")]
    sp_auth: ExternalServicePrincipalAuth,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct ExternalTierGcs {
    #[serde(rename = "Endpoint")]
    endpoint: String,
    #[serde(rename = "Creds")]
    creds: String,
    #[serde(rename = "Bucket")]
    bucket: String,
    #[serde(rename = "Prefix")]
    prefix: String,
    #[serde(rename = "Region")]
    region: String,
    #[serde(rename = "StorageClass")]
    storage_class: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
#[serde(default)]
struct ExternalTierCompatible {
    #[serde(rename = "Endpoint")]
    endpoint: String,
    #[serde(rename = "AccessKey")]
    access_key: String,
    #[serde(rename = "SecretKey")]
    secret_key: String,
    #[serde(rename = "Bucket")]
    bucket: String,
    #[serde(rename = "Prefix")]
    prefix: String,
    #[serde(rename = "Region")]
    region: String,
}

fn decode_external_gcs_credentials(credentials: &str) -> io::Result<String> {
    if serde_json::from_str::<serde_json::Value>(credentials).is_ok() {
        return Ok(credentials.to_string());
    }
    // MinIO config and madmin AddTier payloads carry URL-safe-base64 credentials,
    // while the existing RustFS v2 disk format stores raw JSON for rolling upgrades.
    let decoded = base64_simd::STANDARD
        .decode_to_vec(credentials.as_bytes())
        .or_else(|_| base64_simd::STANDARD_NO_PAD.decode_to_vec(credentials.as_bytes()))
        .or_else(|_| base64_simd::URL_SAFE.decode_to_vec(credentials.as_bytes()))
        .or_else(|_| base64_simd::URL_SAFE_NO_PAD.decode_to_vec(credentials.as_bytes()))
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "tier config contains invalid GCS credentials encoding"))?;
    String::from_utf8(decoded)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidData, "tier config contains non-UTF-8 GCS credentials JSON"))
}

fn tier_config_path(file: &str) -> String {
    format!("{}{}{}", CONFIG_PREFIX, SLASH_SEPARATOR, file)
}

fn tier_config_lock_path() -> String {
    format!("{}.lock", tier_config_path(TIER_CONFIG_FILE))
}

fn tier_hint_for_type(tier_type: TierType) -> Option<&'static str> {
    match tier_type {
        TierType::RustFS => Some("rustfs"),
        TierType::Wasabi => Some("wasabi"),
        TierType::Aliyun => Some("aliyun"),
        TierType::Tencent => Some("tencent"),
        TierType::Huaweicloud => Some("huaweicloud"),
        TierType::R2 => Some("r2"),
        _ => None,
    }
}

fn tier_type_from_hint(hint: Option<&str>) -> Option<TierType> {
    match hint {
        Some("rustfs") => Some(TierType::RustFS),
        Some("aliyun") => Some(TierType::Aliyun),
        Some("tencent") => Some(TierType::Tencent),
        Some("huaweicloud") => Some(TierType::Huaweicloud),
        Some("r2") => Some(TierType::R2),
        _ => None,
    }
}

fn external_tier_s3_from_internal(s3: &crate::services::tier::tier_config::TierS3) -> ExternalTierS3 {
    ExternalTierS3 {
        endpoint: s3.endpoint.clone(),
        access_key: s3.access_key.clone(),
        secret_key: s3.secret_key.clone(),
        bucket: s3.bucket.clone(),
        prefix: s3.prefix.clone(),
        region: s3.region.clone(),
        storage_class: s3.storage_class.clone(),
        aws_role: s3.aws_role,
        aws_role_web_identity_token_file: s3.aws_role_web_identity_token_file.clone(),
        aws_role_arn: s3.aws_role_arn.clone(),
        aws_role_session_name: s3.aws_role_session_name.clone(),
        aws_role_duration_seconds: s3.aws_role_duration_seconds,
    }
}

fn external_tier_s3_from_compatible_payload(
    endpoint: String,
    access_key: String,
    secret_key: String,
    bucket: String,
    prefix: String,
    region: String,
) -> ExternalTierS3 {
    ExternalTierS3 {
        endpoint,
        access_key,
        secret_key,
        bucket,
        prefix,
        region,
        storage_class: String::new(),
        aws_role: false,
        aws_role_web_identity_token_file: String::new(),
        aws_role_arn: String::new(),
        aws_role_session_name: String::new(),
        aws_role_duration_seconds: 0,
    }
}

fn external_tier_alias_from_compatible_payload(
    endpoint: String,
    access_key: String,
    secret_key: String,
    bucket: String,
    prefix: String,
    region: String,
) -> ExternalTierCompatible {
    ExternalTierCompatible {
        endpoint,
        access_key,
        secret_key,
        bucket,
        prefix,
        region,
    }
}

fn to_external_tier_config(name: &str, tier: &TierConfig) -> io::Result<ExternalTierConfig> {
    let mut out = ExternalTierConfig {
        version: if tier.version.is_empty() {
            "v1".to_string()
        } else {
            tier.version.clone()
        },
        name: if tier.name.is_empty() {
            name.to_string()
        } else {
            tier.name.clone()
        },
        ..Default::default()
    };

    match tier.tier_type {
        TierType::S3 => {
            let s3 = tier
                .s3
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing s3 backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_S3;
            out.s3 = Some(external_tier_s3_from_internal(s3));
        }
        TierType::Wasabi => {
            let backend = tier
                .wasabi
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing Wasabi backend payload"))?;
            out.version = EXTERNAL_TIER_VERSION_WASABI_V1.to_string();
            out.tier_type = EXTERNAL_TIER_TYPE_S3;
            out.tier_type_hint = tier_hint_for_type(tier.tier_type.clone()).map(ToString::to_string);
            out.s3 = Some(external_tier_s3_from_compatible_payload(
                {
                    backend.canonical_endpoint()?;
                    EXTERNAL_TIER_WASABI_ENDPOINT_SENTINEL.to_string()
                },
                backend.access_key.clone(),
                backend.secret_key.clone(),
                backend.bucket.clone(),
                backend.prefix.clone(),
                backend.region.clone(),
            ));
        }
        TierType::Azure => {
            let az = tier
                .azure
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing azure backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_AZURE;
            out.azure = Some(ExternalTierAzure {
                // Keep the v2 Azure payload readable and rewriteable by older
                // servers, but make their S3 constructor reject its endpoint.
                // An unknown numeric type would discard the Azure payload on
                // an unrelated configuration rewrite by an older server.
                endpoint: if tier.is_native_azure() {
                    format!("{EXTERNAL_TIER_AZURE_BLOB_ENDPOINT_SENTINEL}{}", az.endpoint)
                } else {
                    az.endpoint.clone()
                },
                account_name: az.access_key.clone(),
                account_key: az.secret_key.clone(),
                bucket: az.bucket.clone(),
                prefix: az.prefix.clone(),
                region: az.region.clone(),
                storage_class: az.storage_class.clone(),
                sp_auth: ExternalServicePrincipalAuth {
                    tenant_id: az.sp_auth.tenant_id.clone(),
                    client_id: az.sp_auth.client_id.clone(),
                    client_secret: az.sp_auth.client_secret.clone(),
                },
            });
        }
        TierType::GCS => {
            let gcs = tier
                .gcs
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing gcs backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_GCS;
            out.gcs = Some(ExternalTierGcs {
                endpoint: gcs.endpoint.clone(),
                creds: gcs.creds.clone(),
                bucket: gcs.bucket.clone(),
                prefix: gcs.prefix.clone(),
                region: gcs.region.clone(),
                storage_class: gcs.storage_class.clone(),
            });
        }
        TierType::MinIO => {
            let backend = tier
                .minio
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing compatible backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_MINIO;
            out.compatible_backend = Some(external_tier_alias_from_compatible_payload(
                backend.endpoint.clone(),
                backend.access_key.clone(),
                backend.secret_key.clone(),
                backend.bucket.clone(),
                backend.prefix.clone(),
                backend.region.clone(),
            ));
        }
        TierType::RustFS => {
            let backend = tier
                .rustfs
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing compatible backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_S3;
            out.tier_type_hint = tier_hint_for_type(tier.tier_type.clone()).map(ToString::to_string);
            out.s3 = Some(external_tier_s3_from_compatible_payload(
                backend.endpoint.clone(),
                backend.access_key.clone(),
                backend.secret_key.clone(),
                backend.bucket.clone(),
                backend.prefix.clone(),
                backend.region.clone(),
            ));
        }
        TierType::Aliyun => {
            let backend = tier
                .aliyun
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing compatible backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_S3;
            out.tier_type_hint = tier_hint_for_type(tier.tier_type.clone()).map(ToString::to_string);
            out.s3 = Some(external_tier_s3_from_compatible_payload(
                backend.endpoint.clone(),
                backend.access_key.clone(),
                backend.secret_key.clone(),
                backend.bucket.clone(),
                backend.prefix.clone(),
                backend.region.clone(),
            ));
        }
        TierType::Tencent => {
            let backend = tier
                .tencent
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing compatible backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_S3;
            out.tier_type_hint = tier_hint_for_type(tier.tier_type.clone()).map(ToString::to_string);
            out.s3 = Some(external_tier_s3_from_compatible_payload(
                backend.endpoint.clone(),
                backend.access_key.clone(),
                backend.secret_key.clone(),
                backend.bucket.clone(),
                backend.prefix.clone(),
                backend.region.clone(),
            ));
        }
        TierType::Huaweicloud => {
            let backend = tier
                .huaweicloud
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing compatible backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_S3;
            out.tier_type_hint = tier_hint_for_type(tier.tier_type.clone()).map(ToString::to_string);
            out.s3 = Some(external_tier_s3_from_compatible_payload(
                backend.endpoint.clone(),
                backend.access_key.clone(),
                backend.secret_key.clone(),
                backend.bucket.clone(),
                backend.prefix.clone(),
                backend.region.clone(),
            ));
        }
        TierType::R2 => {
            let backend = tier
                .r2
                .as_ref()
                .ok_or_else(|| io::Error::other("tier config missing compatible backend payload"))?;
            out.tier_type = EXTERNAL_TIER_TYPE_S3;
            out.tier_type_hint = tier_hint_for_type(tier.tier_type.clone()).map(ToString::to_string);
            out.s3 = Some(external_tier_s3_from_compatible_payload(
                backend.endpoint.clone(),
                backend.access_key.clone(),
                backend.secret_key.clone(),
                backend.bucket.clone(),
                backend.prefix.clone(),
                backend.region.clone(),
            ));
        }
        TierType::Unsupported => {
            out.tier_type = EXTERNAL_TIER_TYPE_UNSUPPORTED;
        }
    }
    Ok(out)
}

fn decode_legacy_s3_like(name: &str, ext: &ExternalTierConfig) -> io::Result<ExternalTierS3> {
    if let Some(s3) = ext.s3.as_ref() {
        return Ok(s3.clone());
    }
    if let Some(m) = ext.compatible_backend.as_ref() {
        return Ok(external_tier_s3_from_compatible_payload(
            m.endpoint.clone(),
            m.access_key.clone(),
            m.secret_key.clone(),
            m.bucket.clone(),
            m.prefix.clone(),
            m.region.clone(),
        ));
    }
    Err(io::Error::other(format!("tier config '{name}' missing compatible backend payload")))
}

fn from_external_tier_config(name: String, ext: ExternalTierConfig) -> io::Result<TierConfig> {
    let mut cfg = TierConfig {
        version: if ext.version.is_empty() {
            "v1".to_string()
        } else {
            ext.version.clone()
        },
        name: if ext.name.is_empty() { name } else { ext.name.clone() },
        ..Default::default()
    };

    let azure_blob = ext.version == super::tier_config::AZURE_BLOB_TIER_VERSION;
    let native_endpoint = ext
        .azure
        .as_ref()
        .is_some_and(|azure| azure.endpoint.starts_with(EXTERNAL_TIER_AZURE_BLOB_ENDPOINT_SENTINEL));
    if azure_blob != native_endpoint || azure_blob && (ext.tier_type != EXTERNAL_TIER_TYPE_AZURE || ext.tier_type_hint.is_some())
    {
        return Err(io::Error::other("native Azure Blob tier has inconsistent protocol discriminators"));
    }
    let wasabi_hint = ext.tier_type_hint.as_deref() == Some("wasabi");
    let wasabi_version = ext.version == EXTERNAL_TIER_VERSION_WASABI_V1;
    if wasabi_hint && !wasabi_version {
        return Err(io::Error::other(format!(
            "tier config '{}' has inconsistent Wasabi type discriminators",
            cfg.name
        )));
    }
    if (wasabi_hint || wasabi_version) && ext.tier_type != EXTERNAL_TIER_TYPE_S3 {
        return Err(io::Error::other(format!(
            "tier config '{}' has inconsistent Wasabi type discriminators",
            cfg.name
        )));
    }
    if wasabi_version && ext.tier_type_hint.as_deref().is_some_and(|hint| hint != "wasabi") {
        return Err(io::Error::other(format!(
            "tier config '{}' has inconsistent Wasabi type discriminators",
            cfg.name
        )));
    }
    let tier_type = if azure_blob {
        TierType::Azure
    } else if wasabi_version {
        TierType::Wasabi
    } else {
        tier_type_from_hint(ext.tier_type_hint.as_deref()).unwrap_or(match ext.tier_type {
            EXTERNAL_TIER_TYPE_S3 => TierType::S3,
            EXTERNAL_TIER_TYPE_AZURE => TierType::Azure,
            EXTERNAL_TIER_TYPE_GCS => TierType::GCS,
            EXTERNAL_TIER_TYPE_MINIO => TierType::MinIO,
            _ => TierType::Unsupported,
        })
    };

    cfg.tier_type = tier_type.clone();

    match tier_type {
        TierType::S3 => {
            let s3 = ext
                .s3
                .as_ref()
                .ok_or_else(|| io::Error::other(format!("tier config '{}' missing s3 backend payload", cfg.name)))?;
            cfg.s3 = Some(crate::services::tier::tier_config::TierS3 {
                name: cfg.name.clone(),
                endpoint: s3.endpoint.clone(),
                access_key: s3.access_key.clone(),
                secret_key: s3.secret_key.clone(),
                bucket: s3.bucket.clone(),
                prefix: s3.prefix.clone(),
                region: s3.region.clone(),
                storage_class: s3.storage_class.clone(),
                aws_role: s3.aws_role,
                aws_role_web_identity_token_file: s3.aws_role_web_identity_token_file.clone(),
                aws_role_arn: s3.aws_role_arn.clone(),
                aws_role_session_name: s3.aws_role_session_name.clone(),
                aws_role_duration_seconds: s3.aws_role_duration_seconds,
            });
        }
        TierType::Wasabi => {
            let s3 = ext
                .s3
                .as_ref()
                .ok_or_else(|| io::Error::other(format!("tier config '{}' missing Wasabi S3 payload", cfg.name)))?;
            if !s3.storage_class.is_empty()
                || s3.aws_role
                || !s3.aws_role_web_identity_token_file.is_empty()
                || !s3.aws_role_arn.is_empty()
                || !s3.aws_role_session_name.is_empty()
                || s3.aws_role_duration_seconds != 0
            {
                return Err(io::Error::other(format!(
                    "tier config '{}' has unsupported Wasabi S3 credential fields",
                    cfg.name
                )));
            }
            if s3.endpoint != EXTERNAL_TIER_WASABI_ENDPOINT_SENTINEL {
                return Err(io::Error::other(format!(
                    "tier config '{}' has an invalid Wasabi compatibility endpoint",
                    cfg.name
                )));
            }
            let mut wasabi = TierWasabi {
                name: cfg.name.clone(),
                endpoint: String::new(),
                access_key: s3.access_key.clone(),
                secret_key: s3.secret_key.clone(),
                bucket: s3.bucket.clone(),
                prefix: s3.prefix.clone(),
                region: s3.region.clone(),
            };
            wasabi.normalize_endpoint()?;
            cfg.wasabi = Some(wasabi);
        }
        TierType::Azure => {
            let az = ext
                .azure
                .as_ref()
                .ok_or_else(|| io::Error::other(format!("tier config '{}' missing azure backend payload", cfg.name)))?;
            cfg.azure = Some(crate::services::tier::tier_config::TierAzure {
                name: cfg.name.clone(),
                endpoint: if azure_blob {
                    az.endpoint
                        .strip_prefix(EXTERNAL_TIER_AZURE_BLOB_ENDPOINT_SENTINEL)
                        .filter(|endpoint| !endpoint.is_empty())
                        .ok_or_else(|| io::Error::other("native Azure Blob endpoint marker is missing"))?
                        .to_string()
                } else {
                    az.endpoint.clone()
                },
                access_key: az.account_name.clone(),
                secret_key: az.account_key.clone(),
                bucket: az.bucket.clone(),
                prefix: az.prefix.clone(),
                region: az.region.clone(),
                storage_class: az.storage_class.clone(),
                sp_auth: crate::services::tier::tier_config::ServicePrincipalAuth {
                    tenant_id: az.sp_auth.tenant_id.clone(),
                    client_id: az.sp_auth.client_id.clone(),
                    client_secret: az.sp_auth.client_secret.clone(),
                },
            });
        }
        TierType::GCS => {
            let gcs = ext
                .gcs
                .as_ref()
                .ok_or_else(|| io::Error::other(format!("tier config '{}' missing gcs backend payload", cfg.name)))?;
            cfg.gcs = Some(crate::services::tier::tier_config::TierGCS {
                name: cfg.name.clone(),
                endpoint: gcs.endpoint.clone(),
                creds: decode_external_gcs_credentials(&gcs.creds)?,
                bucket: gcs.bucket.clone(),
                prefix: gcs.prefix.clone(),
                region: gcs.region.clone(),
                storage_class: gcs.storage_class.clone(),
            });
        }
        TierType::MinIO => {
            let m = ext
                .compatible_backend
                .as_ref()
                .ok_or_else(|| io::Error::other(format!("tier config '{}' missing compatible backend payload", cfg.name)))?;
            cfg.minio = Some(crate::services::tier::tier_config::TierMinIO {
                name: cfg.name.clone(),
                endpoint: m.endpoint.clone(),
                access_key: m.access_key.clone(),
                secret_key: m.secret_key.clone(),
                bucket: m.bucket.clone(),
                prefix: m.prefix.clone(),
                region: m.region.clone(),
            });
        }
        TierType::RustFS => {
            let m = decode_legacy_s3_like(&cfg.name, &ext)?;
            cfg.rustfs = Some(crate::services::tier::tier_config::TierRustFS {
                name: cfg.name.clone(),
                endpoint: m.endpoint,
                access_key: m.access_key,
                secret_key: m.secret_key,
                bucket: m.bucket,
                prefix: m.prefix,
                region: m.region,
                storage_class: m.storage_class,
            });
        }
        TierType::Aliyun => {
            let m = decode_legacy_s3_like(&cfg.name, &ext)?;
            cfg.aliyun = Some(crate::services::tier::tier_config::TierAliyun {
                name: cfg.name.clone(),
                endpoint: m.endpoint,
                access_key: m.access_key,
                secret_key: m.secret_key,
                bucket: m.bucket,
                prefix: m.prefix,
                region: m.region,
            });
        }
        TierType::Tencent => {
            let m = decode_legacy_s3_like(&cfg.name, &ext)?;
            cfg.tencent = Some(crate::services::tier::tier_config::TierTencent {
                name: cfg.name.clone(),
                endpoint: m.endpoint,
                access_key: m.access_key,
                secret_key: m.secret_key,
                bucket: m.bucket,
                prefix: m.prefix,
                region: m.region,
            });
        }
        TierType::Huaweicloud => {
            let m = decode_legacy_s3_like(&cfg.name, &ext)?;
            cfg.huaweicloud = Some(crate::services::tier::tier_config::TierHuaweicloud {
                name: cfg.name.clone(),
                endpoint: m.endpoint,
                access_key: m.access_key,
                secret_key: m.secret_key,
                bucket: m.bucket,
                prefix: m.prefix,
                region: m.region,
            });
        }
        TierType::R2 => {
            let m = decode_legacy_s3_like(&cfg.name, &ext)?;
            cfg.r2 = Some(crate::services::tier::tier_config::TierR2 {
                name: cfg.name.clone(),
                endpoint: m.endpoint,
                access_key: m.access_key,
                secret_key: m.secret_key,
                bucket: m.bucket,
                prefix: m.prefix,
                region: m.region,
            });
        }
        TierType::Unsupported => {}
    }
    Ok(cfg)
}

fn encode_external_tiering_config_blob(cfg: &TierConfigMgr) -> io::Result<Bytes> {
    let mut tiers = BTreeMap::new();
    for (name, tier_cfg) in &cfg.tiers {
        tiers.insert(name.clone(), to_external_tier_config(name, tier_cfg)?);
    }
    let payload = rmp_serde::to_vec(&ExternalTierConfigMgr { tiers })
        .map_err(|err| io::Error::other(format!("serialize tier config payload failed: {err}")))?;
    let mut data = Vec::with_capacity(4 + payload.len());
    let mut format = [0u8; 2];
    LittleEndian::write_u16(&mut format, TIER_CONFIG_FORMAT);
    data.extend_from_slice(&format);
    let mut version = [0u8; 2];
    LittleEndian::write_u16(&mut version, TIER_CONFIG_VERSION);
    data.extend_from_slice(&version);
    data.extend_from_slice(&payload);
    Ok(Bytes::from(data))
}

fn decode_external_tiering_config_blob(data: &[u8]) -> io::Result<TierConfigMgr> {
    if data.len() <= 4 {
        return Err(io::Error::other("tierConfigInit: no data"));
    }
    let format = LittleEndian::read_u16(&data[0..2]);
    if format != TIER_CONFIG_FORMAT {
        return Err(io::Error::other(format!("tierConfigInit: unknown format: {format}")));
    }
    let version = LittleEndian::read_u16(&data[2..4]);
    if version != TIER_CONFIG_V1 && version != TIER_CONFIG_VERSION {
        return Err(io::Error::other(format!("tierConfigInit: unknown version: {version}")));
    }

    let external: ExternalTierConfigMgr =
        rmp_serde::from_slice(&data[4..]).map_err(|err| io::Error::other(format!("decode tier config payload failed: {err}")))?;
    let mut tiers = HashMap::with_capacity(external.tiers.len());
    for (name, ext_cfg) in external.tiers {
        tiers.insert(name.clone(), from_external_tier_config(name, ext_cfg)?);
    }
    Ok(TierConfigMgr {
        driver_cache: HashMap::new(),
        tiers,
        last_refreshed_at: OffsetDateTime::now_utc(),
    })
}

fn decode_tiering_config_blob(data: &[u8]) -> io::Result<TierConfigMgr> {
    if let Ok(cfg) = TierConfigMgr::unmarshal(data) {
        return Ok(cfg);
    }
    decode_external_tiering_config_blob(data)
}

#[derive(Debug)]
struct TierMutationOwnership {
    namespace: rustfs_lock::NamespaceLockWrapper,
    guard: rustfs_lock::NamespaceLockGuard,
}

impl TierMutationOwnership {
    fn is_current(&self) -> bool {
        self.namespace.still_holds_write_guard(&self.guard)
    }

    fn may_recover(&self) -> bool {
        self.is_current() || matches!(&self.guard, rustfs_lock::NamespaceLockGuard::Fast(guard) if guard.is_disabled())
    }
}

struct TierConfigLocks {
    config: rustfs_lock::NamespaceLockGuard,
    ownership: TierMutationOwnership,
    revision: Option<[u8; 32]>,
}

async fn acquire_tier_mutation_ownership<S>(api: &S, timeout: Duration) -> Result<TierMutationOwnership>
where
    S: NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>,
{
    let namespace = api.new_ns_lock(RUSTFS_META_BUCKET, "config/tier-mutation-owner").await?;
    let guard = namespace.get_write_lock_quiet(timeout).await?;
    Ok(TierMutationOwnership { namespace, guard })
}

fn tier_mutation_ownership_busy(error: Error) -> TierConfigUpdateError {
    match error {
        Error::Lock(rustfs_lock::LockError::Timeout { .. } | rustfs_lock::LockError::AlreadyLocked { .. }) => {
            TierConfigUpdateError::Publish(tier_validation_timeout("Remote tier mutation ownership is held by another operation"))
        }
        error => TierConfigUpdateError::Load(io::Error::other(error)),
    }
}

impl TierConfigMgr {
    pub fn new() -> Arc<RwLock<Self>> {
        Arc::new(RwLock::new(Self {
            driver_cache: HashMap::new(),
            tiers: HashMap::new(),
            last_refreshed_at: OffsetDateTime::now_utc(),
        }))
    }

    pub fn unmarshal(data: &[u8]) -> std::result::Result<TierConfigMgr, std::io::Error> {
        if data.starts_with(&TIER_CONFIG_FORMAT.to_le_bytes()) {
            return decode_external_tiering_config_blob(data);
        }
        let mut cfg: TierConfigMgr = serde_json::from_slice(data)?;
        for (name, tier) in &mut cfg.tiers {
            if matches!(&tier.tier_type, TierType::Wasabi) {
                let wasabi = tier
                    .wasabi
                    .as_mut()
                    .ok_or_else(|| io::Error::other(format!("tier config '{name}' missing Wasabi backend payload")))?;
                if wasabi.endpoint.is_empty() {
                    return Err(io::Error::other(format!("tier config '{name}' missing Wasabi endpoint")));
                }
                wasabi.normalize_endpoint()?;
            }
        }
        Ok(cfg)
    }

    pub fn marshal(&self) -> std::result::Result<Bytes, std::io::Error> {
        // The legacy JSON shape omits the driver protocol version. Native
        // Azure must retain the binary discriminator even through this helper.
        if self.tiers.values().any(TierConfig::is_native_azure) {
            return encode_external_tiering_config_blob(self);
        }
        let data = serde_json::to_vec(&self)?;
        let mut data = Bytes::from(data);

        Ok(data)
    }

    pub fn refreshed_at(&self) -> OffsetDateTime {
        self.last_refreshed_at
    }

    pub fn is_tier_valid(&self, tier_name: &str) -> bool {
        let (_, valid) = self.is_tier_name_in_use(tier_name);
        valid
    }

    pub fn is_tier_name_in_use(&self, tier_name: &str) -> (TierType, bool) {
        if let Some(t) = self.tiers.get(tier_name) {
            return (t.tier_type.clone(), true);
        }
        (TierType::Unsupported, false)
    }

    pub async fn add(&mut self, tier_config: TierConfig, force: bool) -> std::result::Result<(), AdminError> {
        self.add_with_deadline(tier_config, force, None).await
    }

    async fn add_with_deadline(
        &mut self,
        mut tier_config: TierConfig,
        force: bool,
        deadline: Option<Instant>,
    ) -> std::result::Result<(), AdminError> {
        normalize_s3_gcs_add_tier_name(&mut tier_config)?;
        if tier_config.tier_type == TierType::Azure {
            tier_config.version = super::tier_config::AZURE_BLOB_TIER_VERSION.to_string();
            if let Some(azure) = tier_config.azure.as_mut() {
                if azure.storage_class.eq_ignore_ascii_case("STANDARD") {
                    azure.storage_class.clear();
                }
                if azure.endpoint.is_empty() {
                    azure.endpoint = format!("https://{}.blob.core.windows.net", azure.access_key);
                }
            }
        }
        if !rustfs_data_usage::is_scannable_tier_name(&tier_config.name) {
            return Err(tier_invalid_config("Remote tier name cannot be represented in lifecycle accounting"));
        }
        self.ensure_generation_is_idle(&tier_config.name)?;
        let tier_name = tier_config.name.clone();
        if tier_name != tier_name.to_uppercase() {
            return Err(ERR_TIER_NAME_NOT_UPPERCASE.clone());
        }

        // Reject AWS/MinIO reserved storage-class names as remote-tier names.
        // MinIO reserves STANDARD and REDUCED_REDUNDANCY (RRS); a tier must not
        // shadow them. The comparison is case-insensitive to match MinIO parity
        // and to stay robust regardless of the uppercase gate above.
        if tier_name.eq_ignore_ascii_case(crate::config::storageclass::STANDARD)
            || tier_name.eq_ignore_ascii_case(crate::config::storageclass::RRS)
        {
            return Err(ERR_TIER_RESERVED_NAME.clone());
        }

        let (_, b) = self.is_tier_name_in_use(&tier_name);
        if b {
            return Err(ERR_TIER_ALREADY_EXISTS.clone());
        }

        if matches!(&tier_config.tier_type, TierType::Wasabi)
            && let Some(wasabi) = tier_config.wasabi.as_mut()
        {
            wasabi.normalize_endpoint().map_err(|source| {
                let mut err = ERR_TIER_INVALID_CONFIG.clone();
                err.message = source.to_string();
                err
            })?;
        }

        if matches!(&tier_config.tier_type, TierType::GCS)
            && let Some(gcs) = tier_config.gcs.as_mut()
        {
            gcs.creds = decode_external_gcs_credentials(&gcs.creds).map_err(|source| tier_invalid_config(source.to_string()))?;
        }

        validate_tier_config_credentials(&tier_config)?;
        let d = match deadline {
            Some(deadline) => build_warm_backend_with_deadline(&tier_config, true, Some(deadline)).await?,
            None => build_warm_backend(&tier_config, true).await?,
        };

        if !force {
            let in_use = match deadline {
                Some(deadline) => timeout_at(deadline, d.in_use()).await,
                None => tokio::time::timeout(WARM_BACKEND_PROBE_TIMEOUT, d.in_use()).await,
            }
            .map_err(|_| {
                let mut err = ERR_TIER_BACKEND_IN_USE.clone();
                err.message = "Timed out checking whether the remote tier is in use".to_string();
                err
            })?;
            match in_use {
                Ok(b) => {
                    if b {
                        return Err(ERR_TIER_BACKEND_IN_USE.clone());
                    }
                }
                Err(err) => {
                    warn!("tier add failed, err: {:?}", err);
                    if err.to_string().contains("connect") {
                        return Err(ERR_TIER_CONNECT_ERR.clone());
                    } else if err.to_string().contains("authorization") {
                        return Err(ERR_TIER_INVALID_CREDENTIALS.clone());
                    } else if err.to_string().contains("bucket") {
                        return Err(ERR_TIER_BUCKET_NOT_FOUND.clone());
                    }
                    let mut e = ERR_TIER_PERM_ERR.clone();
                    e.message.push('.');
                    e.message.push_str(&err.to_string());
                    return Err(e);
                }
            }
        }

        self.tiers.insert(tier_name.clone(), tier_config);
        if let Err(err) = self.replace_driver(&tier_name, d) {
            self.tiers.remove(&tier_name);
            return Err(err);
        }
        Ok(())
    }

    pub async fn remove(&mut self, tier_name: &str, force: bool) -> std::result::Result<(), AdminError> {
        self.ensure_generation_is_idle(tier_name)?;
        if force && !self.tiers.contains_key(tier_name) {
            return Ok(());
        }
        if !force {
            let driver = match self.get_driver(tier_name).await {
                Ok(driver) => driver,
                Err(err) if err.code == ERR_TIER_NOT_FOUND.code => return Ok(()),
                Err(err) => return Err(err),
            };
            match driver.in_use().await {
                Err(err) => {
                    let mut e = ERR_TIER_PERM_ERR.clone();
                    e.message.push('.');
                    e.message.push_str(&err.to_string());
                    return Err(e);
                }
                Ok(in_use) if in_use => {
                    return Err(ERR_TIER_BACKEND_NOT_EMPTY.clone());
                }
                _ => {}
            }
        }
        self.tiers.remove(tier_name);
        self.revoke_driver(tier_name);
        Ok(())
    }

    pub async fn verify(&mut self, tier_name: &str) -> std::result::Result<(), std::io::Error> {
        let driver = self.get_driver(tier_name).await.map_err(std::io::Error::other)?;
        check_warm_backend(Some(driver)).await.map_err(std::io::Error::other)
    }

    pub fn empty(&self) -> bool {
        self.tiers.is_empty()
    }

    pub fn tier_type(&self, tier_name: &str) -> String {
        if let Some(cfg) = self.tiers.get(tier_name) {
            cfg.tier_type.as_lowercase()
        } else {
            "internal".to_string()
        }
    }

    pub fn list_tiers(&self) -> Vec<TierConfig> {
        let mut tier_cfgs = Vec::<TierConfig>::new();
        for tier in self.tiers.values() {
            let tier = tier.redacted();
            tier_cfgs.push(tier);
        }
        tier_cfgs
    }

    pub fn get(&self, tier_name: &str) -> Option<TierConfig> {
        for (tier_name2, tier) in self.tiers.iter() {
            if tier_name == tier_name2 {
                return Some(tier.redacted());
            }
        }
        None
    }

    pub async fn edit(&mut self, tier_name: &str, creds: TierCreds) -> std::result::Result<(), AdminError> {
        self.edit_with_deadline(tier_name, creds, None).await
    }

    async fn edit_with_deadline(
        &mut self,
        tier_name: &str,
        creds: TierCreds,
        deadline: Option<Instant>,
    ) -> std::result::Result<(), AdminError> {
        self.ensure_generation_is_idle(tier_name)?;
        let (tier_type, exists) = self.is_tier_name_in_use(tier_name);
        if !exists {
            return Err(ERR_TIER_NOT_FOUND.clone());
        }
        if !creds.azure_service_principal.is_empty() {
            return Err(tier_invalid_config(
                "Azure service principal credentials are not supported for remote tier edits",
            ));
        }

        let mut tier_config = self.tiers[tier_name].clone_with_credentials();
        match tier_type {
            TierType::S3 => {
                if let Some(s3) = tier_config.s3.as_mut() {
                    merge_static_tier_credentials(&mut s3.access_key, &mut s3.secret_key, &creds)?;
                }
            }
            TierType::Wasabi => {
                if let Some(wasabi) = tier_config.wasabi.as_mut() {
                    merge_static_tier_credentials(&mut wasabi.access_key, &mut wasabi.secret_key, &creds)?;
                }
            }
            TierType::RustFS => {
                if let Some(rustfs) = tier_config.rustfs.as_mut() {
                    merge_static_tier_credentials(&mut rustfs.access_key, &mut rustfs.secret_key, &creds)?;
                }
            }
            TierType::MinIO => {
                if let Some(compatible_backend) = tier_config.minio.as_mut() {
                    merge_static_tier_credentials(
                        &mut compatible_backend.access_key,
                        &mut compatible_backend.secret_key,
                        &creds,
                    )?;
                }
            }
            TierType::Aliyun => {
                if let Some(aliyun) = tier_config.aliyun.as_mut() {
                    merge_static_tier_credentials(&mut aliyun.access_key, &mut aliyun.secret_key, &creds)?;
                }
            }
            TierType::Tencent => {
                if let Some(tencent) = tier_config.tencent.as_mut() {
                    merge_static_tier_credentials(&mut tencent.access_key, &mut tencent.secret_key, &creds)?;
                }
            }
            TierType::Huaweicloud => {
                if let Some(huaweicloud) = tier_config.huaweicloud.as_mut() {
                    merge_static_tier_credentials(&mut huaweicloud.access_key, &mut huaweicloud.secret_key, &creds)?;
                }
            }
            TierType::Azure => {
                if let Some(azure) = tier_config.azure.as_mut() {
                    merge_static_tier_credentials(&mut azure.access_key, &mut azure.secret_key, &creds)?;
                }
            }
            TierType::GCS => {
                if let Some(gcs) = tier_config.gcs.as_mut() {
                    if tier_creds_request_aws_role(&creds) {
                        return Err(reject_unsupported_aws_role());
                    }
                    if !creds.access_key.is_empty() || !creds.secret_key.is_empty() {
                        return Err(tier_invalid_config("Static access and secret keys cannot be used with a GCS tier"));
                    }
                    if !creds.creds_json.is_empty() {
                        let credentials = std::str::from_utf8(&creds.creds_json)
                            .map_err(|_| tier_invalid_config("GCS credentials must be UTF-8 service account JSON"))?;
                        validate_gcs_credentials_json(credentials)?;
                        gcs.creds = credentials.to_string();
                    }
                }
            }
            TierType::R2 => {
                if let Some(r2) = tier_config.r2.as_mut() {
                    merge_static_tier_credentials(&mut r2.access_key, &mut r2.secret_key, &creds)?;
                }
            }
            _ => (),
        }

        validate_tier_config_credentials(&tier_config)?;
        let d = match deadline {
            Some(deadline) => build_warm_backend_with_deadline(&tier_config, true, Some(deadline)).await?,
            None => build_warm_backend(&tier_config, true).await?,
        };
        self.revoke_driver(tier_name);
        self.tiers.insert(tier_name.to_string(), tier_config);
        self.replace_driver(tier_name, d)?;
        Ok(())
    }

    pub async fn get_driver<'a>(&'a mut self, tier_name: &str) -> std::result::Result<&'a WarmBackendImpl, AdminError> {
        if registered_tier_driver_runtime(self).is_some_and(|runtime| runtime_blocks_tier(&lock_unpoisoned(&runtime), tier_name))
        {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = TIER_MUTATION_BLOCK_MESSAGE.to_string();
            return Err(err);
        }
        // Return cached driver if present
        if self.driver_cache.contains_key(tier_name) {
            return Ok(self.driver_cache.get(tier_name).expect("Driver not found in cache"));
        }

        // Get tier configuration and create new driver
        let tier_config = self.tiers.get(tier_name).ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?;

        let driver = construct_warm_backend(tier_config).await?;

        self.replace_driver(tier_name, driver)?;
        Ok(self
            .driver_cache
            .get(tier_name)
            .expect("Driver not found in cache after insertion"))
    }

    pub(crate) async fn acquire_operation_lease(
        handle: &Arc<RwLock<Self>>,
        tier_name: &str,
    ) -> std::result::Result<TierOperationLease, AdminError> {
        {
            let manager = handle.read().await;
            let runtime = tier_driver_runtime(handle, &manager);
            let runtime_guard = lock_unpoisoned(&runtime);
            if runtime_blocks_tier(&runtime_guard, tier_name) {
                let mut err = ERR_TIER_INVALID_CONFIG.clone();
                err.message = TIER_MUTATION_BLOCK_MESSAGE.to_string();
                return Err(err);
            }
            if let Some(generation) = runtime_guard
                .generations
                .get(tier_name)
                .filter(|generation| generation.accepting.load(Ordering::Acquire))
                .cloned()
            {
                let lease = TierOperationLease::try_new(generation, runtime.clone());
                drop(runtime_guard);
                return lease;
            }
        }

        let (config, config_fingerprint) = {
            let mut manager = handle.write().await;
            let runtime = tier_driver_runtime(handle, &manager);
            if runtime_blocks_tier(&lock_unpoisoned(&runtime), tier_name) {
                let mut err = ERR_TIER_INVALID_CONFIG.clone();
                err.message = TIER_MUTATION_BLOCK_MESSAGE.to_string();
                return Err(err);
            }
            if let Some(driver) = manager.driver_cache.remove(tier_name) {
                manager.replace_driver(tier_name, driver)?;
                let runtime_guard = lock_unpoisoned(&runtime);
                let generation = runtime_guard
                    .generations
                    .get(tier_name)
                    .filter(|generation| generation.accepting.load(Ordering::Acquire))
                    .ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?
                    .clone();
                let lease = TierOperationLease::try_new(generation, runtime.clone());
                drop(runtime_guard);
                return lease;
            }
            let config = manager
                .tiers
                .get(tier_name)
                .ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?
                .clone_with_credentials();
            let fingerprint = tier_config_fingerprint(tier_name, &config).map_err(|err| {
                let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                admin_err.message = err.to_string();
                admin_err
            })?;
            (config, fingerprint)
        };

        let driver = build_warm_backend(&config, false).await?;
        let mut manager = handle.write().await;
        let runtime = tier_driver_runtime(handle, &manager);
        let runtime_guard = lock_unpoisoned(&runtime);
        if runtime_blocks_tier(&runtime_guard, tier_name) {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = TIER_MUTATION_BLOCK_MESSAGE.to_string();
            return Err(err);
        }
        if let Some(generation) = runtime_guard
            .generations
            .get(tier_name)
            .filter(|generation| {
                generation.config_fingerprint == config_fingerprint && generation.accepting.load(Ordering::Acquire)
            })
            .cloned()
        {
            let lease = TierOperationLease::try_new(generation, runtime.clone());
            drop(runtime_guard);
            return lease;
        }
        drop(runtime_guard);
        let current = manager.tiers.get(tier_name).ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?;
        if tier_config_fingerprint(tier_name, current).map_err(|err| {
            let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
            admin_err.message = err.to_string();
            admin_err
        })? != config_fingerprint
        {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier configuration changed while its driver was being prepared".to_string();
            return Err(err);
        }
        manager.replace_driver(tier_name, driver)?;
        let runtime_guard = lock_unpoisoned(&runtime);
        let generation = runtime_guard
            .generations
            .get(tier_name)
            .filter(|generation| generation.accepting.load(Ordering::Acquire))
            .ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?
            .clone();
        let lease = TierOperationLease::try_new(generation, runtime.clone());
        drop(runtime_guard);
        lease
    }

    pub(crate) fn operation_lease_blocked_by_mutation(err: &AdminError) -> bool {
        err.message == TIER_MUTATION_BLOCK_MESSAGE
    }

    async fn admin_update_lock(handle: &Arc<RwLock<Self>>) -> tokio::sync::OwnedMutexGuard<()> {
        let update_lock = {
            let manager = handle.read().await;
            let runtime = tier_driver_runtime(handle, &manager);
            lock_unpoisoned(&runtime).admin_updates.clone()
        };
        update_lock.lock_owned().await
    }

    async fn mutation_refresh_notifier(handle: &Arc<RwLock<Self>>) -> Arc<Notify> {
        let manager = handle.read().await;
        let runtime = tier_driver_runtime(handle, &manager);
        lock_unpoisoned(&runtime).mutation_refresh.clone()
    }

    pub(crate) async fn request_committed_mutation_refresh(handle: &Arc<RwLock<Self>>) {
        Self::mutation_refresh_notifier(handle).await.notify_one();
    }

    async fn mutation_block_allowance_for(
        handle: &Arc<RwLock<Self>>,
        mutation_id: uuid::Uuid,
    ) -> std::result::Result<MutationBlockAllowance, AdminError> {
        let manager = handle.read().await;
        let runtime = tier_driver_runtime(handle, &manager);
        let runtime = lock_unpoisoned(&runtime);
        let prepared = runtime
            .prepared_mutation_blocks
            .values()
            .any(|blocked_mutation_id| *blocked_mutation_id == mutation_id);
        let committed = runtime
            .committed_mutation_blocks
            .values()
            .any(|mutation_ids| mutation_ids.contains(&mutation_id));
        if !prepared && !committed {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier mutation fence was not installed".to_string();
            return Err(err);
        }
        Ok(MutationBlockAllowance {
            mutation_ids: HashSet::from([mutation_id]),
            revision: runtime.mutation_blocks_revision,
        })
    }

    async fn has_committed_mutation_block(handle: &Arc<RwLock<Self>>) -> bool {
        let manager = handle.read().await;
        registered_tier_driver_runtime(&manager)
            .is_some_and(|runtime| !lock_unpoisoned(&runtime).committed_mutation_blocks.is_empty())
    }

    async fn has_retryable_terminal_mutation_cleanup<S>(api: Arc<S>) -> io::Result<bool>
    where
        S: EcstoreObjectIO + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        let now = i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(i64::MAX);
        let peer_cleanup = Self::load_tier_mutation_intents(api.clone())
            .await?
            .into_iter()
            .any(|intent| {
                intent.state != TierMutationIntentState::Prepared && Self::tier_mutation_tombstone_retention_elapsed(&intent, now)
            });
        if peer_cleanup {
            return Ok(true);
        }
        for intent in Self::load_coordinator_mutation_intents(api.clone()).await? {
            if intent.state != TierMutationIntentState::Prepared {
                return Ok(true);
            }
            if let Some((control, _)) = ProofControl::read(api.clone(), intent.mutation_id)
                .await
                .map_err(io::Error::other)?
                && control.matches(&intent)
                && control.state.abort_requested()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    fn terminal_mutation_cleanup_requires_retry(result: io::Result<bool>) -> bool {
        // A failed durable-state read is Unknown, not proof that no terminal
        // cleanup remains. Keep the bounded-backoff retry loop alive until a
        // later authoritative read can classify the state.
        result.unwrap_or(true)
    }

    async fn acquire_tier_config_write_lock<S>(
        api: Arc<S>,
    ) -> std::result::Result<rustfs_lock::NamespaceLockGuard, TierConfigUpdateError>
    where
        S: NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper> + 'static,
    {
        let config_file = tier_config_lock_path();
        let ns_lock = api
            .new_ns_lock(RUSTFS_META_BUCKET, &config_file)
            .await
            .map_err(|err| TierConfigUpdateError::Load(io::Error::other(err)))?;
        ns_lock
            .get_write_lock(get_lock_acquire_timeout())
            .await
            .map_err(|err| TierConfigUpdateError::Load(io::Error::other(err)))
    }

    async fn update_candidate_with_config_lock<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
        mutation: TierCandidateMutation,
    ) -> std::result::Result<(), TierConfigUpdateError>
    where
        S: TierReferenceProofStore + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper> + 'static,
    {
        Self::update_candidate_if_current(handle, api, mutation, None).await
    }

    async fn update_candidate_if_current<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
        mut mutation: TierCandidateMutation,
        expected: Option<[u8; 32]>,
    ) -> std::result::Result<(), TierConfigUpdateError>
    where
        S: TierReferenceProofStore + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper> + 'static,
    {
        async move {
            mutation.normalize_add_tier_name().map_err(TierConfigUpdateError::Mutation)?;
            // Always acquire mutation ownership before the config and admin locks.
            let initial_ownership = acquire_tier_mutation_ownership(api.as_ref(), get_lock_acquire_timeout())
                .await
                .map_err(tier_mutation_ownership_busy)?;
            let initial_config_lock = Self::acquire_tier_config_write_lock(api.clone()).await?;
            if !initial_ownership.may_recover() {
                return Err(TierConfigUpdateError::Load(io::Error::other(
                    "Tier mutation ownership lost during preflight",
                )));
            }
            Self::reject_pending_mutation_recovery_before_update(handle, api.clone()).await?;
            let initial = load_matching_tier_config(api.clone(), expected).await?;
            drop(initial_config_lock);
            drop(initial_ownership);

            let prepared = Self::prevalidate_candidate_owned(initial.config, initial.etag, mutation).await?;

            let ownership = acquire_tier_mutation_ownership(api.as_ref(), get_lock_acquire_timeout())
                .await
                .map_err(tier_mutation_ownership_busy)?;
            let config_lock = Self::acquire_tier_config_write_lock(api.clone()).await?;
            if !ownership.may_recover() {
                return Err(TierConfigUpdateError::Load(io::Error::other(
                    "Tier mutation ownership lost before prepare",
                )));
            }
            Self::reject_pending_mutation_recovery_before_update(handle, api.clone()).await?;
            let update = Self::admin_update_lock(handle).await;
            let current = load_matching_tier_config(api.clone(), expected).await?;
            if current.etag != prepared.version {
                return Err(TierConfigUpdateError::Load(io::Error::other(
                    "tier configuration changed while the remote backend mutation was being validated",
                )));
            }
            Self::update_candidate_owned(
                handle,
                api,
                current.config,
                current.etag,
                TierCandidateMutation::Prevalidated(Box::new(prepared)),
                update,
                Some(TierConfigLocks {
                    config: config_lock,
                    ownership,
                    revision: current.revision,
                }),
            )
            .await
        }
        .boxed()
        .await
    }

    async fn prevalidate_candidate_owned(
        candidate: TierConfigMgr,
        version: Option<String>,
        mutation: TierCandidateMutation,
    ) -> std::result::Result<PrevalidatedTierCandidateMutation, TierConfigUpdateError> {
        #[cfg(test)]
        let test_driver_factory = TIER_DRIVER_TEST_FACTORY.try_with(|factory| factory.clone()).ok();
        tokio::spawn(async move {
            let validation = prevalidate_tier_candidate_mutation(candidate, version, mutation);
            #[cfg(test)]
            if let Some(factory) = test_driver_factory {
                return TIER_DRIVER_TEST_FACTORY.scope(factory, validation).await;
            }
            validation.await
        })
        .await
        .map_err(|err| {
            let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
            admin_err.message = format!("Remote tier backend validation task failed: {err}");
            TierConfigUpdateError::Mutation(admin_err)
        })?
    }

    async fn revalidate_prepared_candidate_before_commit<S>(
        api: Arc<S>,
        version: Option<&str>,
        candidate_digest: TierMutationDigest,
        coordinator_intent: Option<&TierMutationIntent>,
        allow_expired: impl Future<Output = bool> + Send,
    ) -> io::Result<()>
    where
        S: TierReferenceProofStore,
    {
        let (_, current_version) = load_tier_config_for_update(api.clone()).await?;
        if current_version.as_deref() != version {
            return Err(io::Error::other(
                "tier configuration changed while the prepared mutation reference proof was running",
            ));
        }
        let Some(expected) = coordinator_intent else {
            return Ok(());
        };
        if expected.candidate_digest != candidate_digest {
            return Err(io::Error::other("prepared tier mutation candidate digest changed before commit"));
        }
        let (persisted, _) = load_tier_coordinator_mutation_intent_record_with_etag(api, expected.mutation_id)
            .await
            .map_err(io::Error::other)?;
        if persisted.state != TierMutationIntentState::Prepared || !persisted.same_identity_as(expected) {
            return Err(io::Error::other(
                "prepared tier mutation intent changed while the reference proof was running",
            ));
        }
        let now = i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(i64::MAX);
        #[cfg(test)]
        let now = TIER_MUTATION_TEST_REVALIDATE_AT.try_with(|instant| *instant).unwrap_or(now);
        if persisted.expires_at_unix_nanos <= now && !allow_expired.await {
            return Err(io::Error::other("prepared tier mutation intent expired before config commit"));
        }
        Ok(())
    }

    async fn reject_pending_mutation_recovery_before_update<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
    ) -> std::result::Result<(), TierConfigUpdateError>
    where
        S: TierReferenceProofStore + 'static,
    {
        let mut snapshot = Self::load_and_reconcile_mutation_recovery_snapshot(handle, api.clone(), true)
            .await
            .map_err(TierConfigUpdateError::Load)?;
        Self::recover_prepared_coordinator_mutation_intents(api.clone(), &mut snapshot.coordinator_intents)
            .await
            .map_err(TierConfigUpdateError::Load)?;

        let snapshot = Self::load_and_reconcile_mutation_recovery_snapshot(handle, api, true)
            .await
            .map_err(TierConfigUpdateError::Load)?;
        if snapshot.is_quiescent() {
            return Ok(());
        }

        Self::request_committed_mutation_refresh(handle).await;
        let mut err = ERR_TIER_BACKEND_IN_USE.clone();
        err.message = "Remote tier mutation recovery must finish before applying a new tier configuration update".to_string();
        Err(TierConfigUpdateError::Publish(err))
    }

    #[cfg(test)]
    pub(crate) async fn publish_candidate(
        handle: &Arc<RwLock<Self>>,
        candidate: Self,
        driver_tier: Option<&str>,
    ) -> std::result::Result<(), AdminError> {
        let update = Self::admin_update_lock(handle).await;
        Self::publish_candidate_owned(handle, candidate, driver_tier.map(str::to_string), update).await
    }

    fn begin_publish_transition_with_allowed_mutation_blocks(
        handle: &Arc<RwLock<Self>>,
        manager: &mut Self,
        candidate: &Self,
        mutation_block_allowance: Option<&MutationBlockAllowance>,
        verify_replaced_destinations: bool,
    ) -> std::result::Result<TierPublishTransition, AdminError> {
        let changed = changed_tier_names(manager, candidate);
        let replaced_destinations = if verify_replaced_destinations {
            replaced_tier_destinations(manager, candidate)?
        } else {
            HashMap::new()
        };
        Self::begin_tier_transition_with_destinations(handle, manager, changed, replaced_destinations, mutation_block_allowance)
    }

    fn begin_tier_transition_with_destinations(
        handle: &Arc<RwLock<Self>>,
        manager: &mut Self,
        changed: HashSet<String>,
        replaced_destinations: HashMap<String, TierConfig>,
        mutation_block_allowance: Option<&MutationBlockAllowance>,
    ) -> std::result::Result<TierPublishTransition, AdminError> {
        let runtime = tier_driver_runtime(handle, manager);
        for tier_name in replaced_destinations.keys() {
            if !lock_unpoisoned(&runtime).generations.contains_key(tier_name)
                && let Some(driver) = manager.driver_cache.remove(tier_name)
            {
                manager.replace_driver(tier_name, driver)?;
            }
        }
        Self::begin_tier_transition_in_runtime(runtime, changed, replaced_destinations, mutation_block_allowance)
    }

    fn begin_tier_transition_in_runtime(
        runtime: Arc<Mutex<TierDriverRuntime>>,
        changed: HashSet<String>,
        replaced_destinations: HashMap<String, TierConfig>,
        mutation_block_allowance: Option<&MutationBlockAllowance>,
    ) -> std::result::Result<TierPublishTransition, AdminError> {
        let count = u64::try_from(changed.len()).map_err(|_| {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier replacement count exceeds the supported limit".to_string();
            err
        })?;
        let mut runtime_guard = lock_unpoisoned(&runtime);
        if mutation_block_allowance.is_some_and(|allowance| runtime_guard.mutation_blocks_revision != allowance.revision) {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier mutation recovery changed before replacement".to_string();
            return Err(err);
        }
        if changed
            .iter()
            .any(|tier_name| runtime_blocks_tier_transition(&runtime_guard, tier_name, mutation_block_allowance))
        {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier configuration is already being replaced".to_string();
            return Err(err);
        }
        let final_epoch = runtime_guard.next_drain_epoch.checked_add(count).ok_or_else(|| {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier replacement epoch exhausted".to_string();
            err
        })?;
        let mut next_epoch = runtime_guard.next_drain_epoch;
        let mut tokens = Vec::with_capacity(changed.len());
        let mut revoked = HashMap::with_capacity(changed.len());
        for tier_name in changed {
            next_epoch += 1;
            runtime_guard.draining.insert(tier_name.clone(), next_epoch);
            tokens.push((tier_name.clone(), next_epoch));
            if let Some(generation) = runtime_guard.generations.remove(&tier_name) {
                generation.accepting.store(false, Ordering::Release);
                revoked.insert(tier_name, generation);
            }
        }
        runtime_guard.next_drain_epoch = final_epoch;
        drop(runtime_guard);
        Ok(TierPublishTransition {
            runtime,
            tokens,
            revoked,
            replaced_destinations,
            mutation_block_allowance: mutation_block_allowance.cloned(),
            published: false,
        })
    }

    async fn publish_candidate_inner_with_allowed_mutation_blocks(
        handle: &Arc<RwLock<Self>>,
        candidate: Self,
        driver_tier: Option<&str>,
        published_config_etag: Option<&str>,
        mutation_block_allowance: Option<&MutationBlockAllowance>,
        verify_replaced_destinations: bool,
    ) -> std::result::Result<(), AdminError> {
        let transition = {
            let mut manager = handle.write().await;
            Self::begin_publish_transition_with_allowed_mutation_blocks(
                handle,
                &mut manager,
                &candidate,
                mutation_block_allowance,
                verify_replaced_destinations,
            )?
        };

        transition.wait_for_active_leases().await?;
        if verify_replaced_destinations {
            transition.ensure_replaced_destinations_are_empty().await?;
        }
        Self::publish_candidate_after_drain(handle, candidate, driver_tier, published_config_etag, transition).await
    }

    async fn publish_candidate_after_drain(
        handle: &Arc<RwLock<Self>>,
        mut candidate: Self,
        driver_tier: Option<&str>,
        published_config_etag: Option<&str>,
        mut transition: TierPublishTransition,
    ) -> std::result::Result<(), AdminError> {
        let prepared_driver =
            match driver_tier.and_then(|tier_name| candidate.driver_cache.remove(tier_name).map(|driver| (tier_name, driver))) {
                Some((tier_name, driver)) => {
                    let config = candidate.tiers.get(tier_name).ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?;
                    let config_fingerprint = tier_config_fingerprint(tier_name, config).map_err(|err| {
                        let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                        admin_err.message = err.to_string();
                        admin_err
                    })?;
                    let backend_identity = tier_backend_identity(config).map_err(|err| {
                        let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                        admin_err.message = err.to_string();
                        admin_err
                    })?;
                    let exact_get_delete = tier_exact_get_delete(config);
                    Some(PreparedTierDriver {
                        tier_name: tier_name.to_string(),
                        tier_config: config.clone_with_credentials(),
                        config_fingerprint,
                        backend_identity,
                        exact_get_delete,
                        driver: Arc::from(driver),
                    })
                }
                None => None,
            };
        // Lock order invariant: manager state before the per-manager driver runtime.
        let mut manager = handle.write().await;
        let mut runtime = lock_unpoisoned(&transition.runtime);
        if !transition
            .tokens
            .iter()
            .all(|(tier_name, epoch)| runtime.draining.get(tier_name) == Some(epoch))
        {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier replacement ownership was lost before publish".to_string();
            return Err(err);
        }
        let mutation_blocks_changed = transition
            .mutation_block_allowance
            .as_ref()
            .is_some_and(|allowance| runtime.mutation_blocks_revision != allowance.revision)
            || transition.tokens.iter().any(|(tier_name, _)| {
                runtime_mutation_blocks_tier_transition(&runtime, tier_name, transition.mutation_block_allowance.as_ref())
            });
        if mutation_blocks_changed {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier mutation recovery changed before publish".to_string();
            return Err(err);
        }
        let prepared_generation = if let Some(prepared) = prepared_driver {
            let generation = runtime.next_generation.checked_add(1).ok_or_else(|| {
                let mut err = ERR_TIER_INVALID_CONFIG.clone();
                err.message = "Remote tier driver generation exhausted".to_string();
                err
            })?;
            let entry = Arc::new(TierDriverGeneration {
                tier_name: Arc::from(prepared.tier_name.as_str()),
                tier_config: prepared.tier_config.clone_with_credentials(),
                generation,
                config_fingerprint: prepared.config_fingerprint,
                backend_identity: prepared.backend_identity,
                exact_get_delete: prepared.exact_get_delete,
                driver: prepared.driver.clone(),
                reconciler: tokio::sync::OnceCell::new(),
                accepting: AtomicBool::new(true),
                active_leases: AtomicUsize::new(0),
                drained: tokio::sync::Notify::new(),
            });
            Some((prepared, generation, entry))
        } else {
            None
        };
        for (tier_name, _) in &transition.tokens {
            manager.driver_cache.remove(tier_name);
        }
        manager.tiers = candidate.tiers;
        manager.last_refreshed_at = OffsetDateTime::now_utc();
        runtime.last_published_config_etag = published_config_etag
            .filter(|etag| !etag.trim().is_empty())
            .map(str::to_string);
        if let Some((prepared, generation, entry)) = prepared_generation {
            runtime.generations.insert(prepared.tier_name.clone(), entry);
            runtime.next_generation = generation;
            manager
                .driver_cache
                .insert(prepared.tier_name, shared_backend_proxy(prepared.driver));
        }
        drop(runtime);
        transition.published = true;
        Ok(())
    }

    fn publish_task_error(err: tokio::task::JoinError) -> AdminError {
        error!(error = ?err, "remote tier configuration publish task failed");
        let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
        admin_err.message = format!("Remote tier configuration publish task failed: {err}");
        admin_err
    }

    #[allow(dead_code, reason = "reached only through #[cfg(test)] helpers in this file (backlog#1823)")]
    async fn publish_candidate_owned(
        handle: &Arc<RwLock<Self>>,
        candidate: Self,
        driver_tier: Option<String>,
        update: tokio::sync::OwnedMutexGuard<()>,
    ) -> std::result::Result<(), AdminError> {
        Self::publish_candidate_owned_with_allowed_mutation_blocks(handle, candidate, driver_tier, update, None).await
    }

    #[allow(dead_code, reason = "reached only through #[cfg(test)] helpers in this file (backlog#1823)")]
    async fn publish_candidate_owned_with_allowed_mutation_blocks(
        handle: &Arc<RwLock<Self>>,
        candidate: Self,
        driver_tier: Option<String>,
        update: tokio::sync::OwnedMutexGuard<()>,
        mutation_block_allowance: Option<MutationBlockAllowance>,
    ) -> std::result::Result<(), AdminError> {
        Self::publish_candidate_owned_inner(handle, candidate, driver_tier, None, update, mutation_block_allowance, true).await
    }

    async fn publish_reloaded_candidate_owned_with_allowed_mutation_blocks(
        handle: &Arc<RwLock<Self>>,
        candidate: Self,
        published_config_etag: Option<String>,
        update: tokio::sync::OwnedMutexGuard<()>,
        mutation_block_allowance: Option<MutationBlockAllowance>,
    ) -> std::result::Result<(), AdminError> {
        Self::publish_candidate_owned_inner(
            handle,
            candidate,
            None,
            published_config_etag,
            update,
            mutation_block_allowance,
            false,
        )
        .await
    }

    async fn publish_candidate_owned_inner(
        handle: &Arc<RwLock<Self>>,
        candidate: Self,
        driver_tier: Option<String>,
        published_config_etag: Option<String>,
        update: tokio::sync::OwnedMutexGuard<()>,
        mutation_block_allowance: Option<MutationBlockAllowance>,
        verify_replaced_destinations: bool,
    ) -> std::result::Result<(), AdminError> {
        let handle = handle.clone();
        tokio::spawn(async move {
            match AssertUnwindSafe(async move {
                let _update = update;
                Self::publish_candidate_inner_with_allowed_mutation_blocks(
                    &handle,
                    candidate,
                    driver_tier.as_deref(),
                    published_config_etag.as_deref(),
                    mutation_block_allowance.as_ref(),
                    verify_replaced_destinations,
                )
                .await
            })
            .catch_unwind()
            .await
            {
                Ok(Ok(())) => Ok(()),
                Ok(Err(err)) => {
                    error!(error = ?err, "remote tier configuration publish failed");
                    Err(err)
                }
                Err(_) => {
                    error!("remote tier configuration publish panicked");
                    let mut err = ERR_TIER_INVALID_CONFIG.clone();
                    err.message = "Remote tier configuration publish panicked".to_string();
                    Err(err)
                }
            }
        })
        .await
        .map_err(Self::publish_task_error)?
    }

    async fn update_candidate_owned<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
        mut candidate: Self,
        version: Option<String>,
        mutation: TierCandidateMutation,
        update: tokio::sync::OwnedMutexGuard<()>,
        locks: Option<TierConfigLocks>,
    ) -> std::result::Result<(), TierConfigUpdateError>
    where
        S: TierReferenceProofStore + 'static,
    {
        let handle = handle.clone();
        #[cfg(test)]
        let test_peers = TIER_MUTATION_TEST_PEERS.try_with(|peers| peers.clone()).ok();
        #[cfg(test)]
        let test_driver_factory = TIER_DRIVER_TEST_FACTORY.try_with(|factory| factory.clone()).ok();
        #[cfg(test)]
        let test_reference_proof_barrier = TIER_REFERENCE_PROOF_TEST_BARRIER.try_with(Arc::clone).ok();
        #[cfg(test)]
        let test_revalidate_at = TIER_MUTATION_TEST_REVALIDATE_AT.try_with(|instant| *instant).ok();
        tokio::spawn(async move {
            let update_task = async move {
                match AssertUnwindSafe(async move {
                    let (mut config_lock, ownership, config_revision) = match locks {
                        Some(locks) => (Some(locks.config), Some(locks.ownership), locks.revision),
                        None => (None, None, None),
                    };
                    let coordinated_config_update = config_lock.is_some();
                    let mut update = Some(update);
                    let (mutation_kind, explicit_tier_name, mutation_force, current_for_targets, driver_tier, target_tiers) =
                        match mutation {
                            TierCandidateMutation::Prevalidated(prepared) => {
                                if version != prepared.version {
                                    return Err(TierConfigUpdateError::Load(io::Error::other(
                                        "tier configuration changed after remote backend validation",
                                    )));
                                }
                                if tier_config_candidate_digest(&prepared.candidate).map_err(TierConfigUpdateError::Save)?
                                    != prepared.candidate_digest
                                {
                                    return Err(TierConfigUpdateError::Save(io::Error::other(
                                        "prevalidated tier mutation candidate digest changed",
                                    )));
                                }
                                candidate = prepared.candidate;
                                let target_tiers = {
                                    let manager = handle.read().await;
                                    let mut target_tiers = changed_tier_names(&manager, &candidate);
                                    if let Some(tier_name) = prepared.explicit_tier_name.as_ref()
                                        && (manager.tiers.contains_key(tier_name)
                                            || prepared.current.tiers.contains_key(tier_name)
                                            || candidate.tiers.contains_key(tier_name))
                                    {
                                        target_tiers.insert(tier_name.clone());
                                    }
                                    target_tiers
                                };
                                (
                                    prepared.kind,
                                    prepared.explicit_tier_name,
                                    prepared.force,
                                    prepared.current,
                                    prepared.driver_tier,
                                    target_tiers,
                                )
                            }
                            mutation => {
                                let mutation_kind = mutation.intent_kind();
                                if version.is_none()
                                    && !candidate.tiers.is_empty()
                                    && mutation_kind != TierMutationIntentKind::Add
                                {
                                    return Err(TierConfigUpdateError::Load(io::Error::other(
                                        "tier configuration mutation requires an existing config ETag",
                                    )));
                                }
                                let explicit_tier_name = mutation.explicit_tier_name().map(str::to_string);
                                let mutation_force = mutation.force();
                                let current_for_targets = TierConfigMgr {
                                    driver_cache: HashMap::new(),
                                    tiers: candidate
                                        .tiers
                                        .iter()
                                        .map(|(tier_name, config)| (tier_name.clone(), config.clone_with_credentials()))
                                        .collect(),
                                    last_refreshed_at: candidate.last_refreshed_at,
                                };
                                let validation_deadline = Instant::now() + TIER_REMOTE_VALIDATION_TIMEOUT;
                                let target_tiers = {
                                    let manager = handle.read().await;
                                    mutation.target_tiers(&manager, &candidate)
                                };
                                let driver_tier = apply_tier_candidate_mutation(mutation, &mut candidate, validation_deadline)
                                    .await
                                    .map_err(TierConfigUpdateError::Mutation)?;
                                (
                                    mutation_kind,
                                    explicit_tier_name,
                                    mutation_force,
                                    current_for_targets,
                                    driver_tier,
                                    target_tiers,
                                )
                            }
                        };
                    let proof_targets = tier_mutation_proof_targets(
                        mutation_kind,
                        explicit_tier_name.as_deref(),
                        &current_for_targets,
                        &candidate,
                    );
                    let affected_targets =
                        build_tier_mutation_affected_targets(mutation_kind, proof_targets, &current_for_targets, &candidate)
                            .map_err(TierConfigUpdateError::Publish)?;
                    let coordinator_intent = build_coordinator_tier_mutation_intent(
                        mutation_kind,
                        version.clone(),
                        &candidate,
                        affected_targets.clone(),
                    )
                    .map_err(TierConfigUpdateError::Save)?;
                    save_coordinator_tier_mutation_intent(api.clone(), coordinator_intent.as_ref())
                        .await
                        .map_err(TierConfigUpdateError::Save)?;
                    let mut blocked_target_tiers = target_tiers.clone();
                    if let Some(intent) = coordinator_intent.as_ref() {
                        blocked_target_tiers.extend(intent.affected_targets.iter().map(|target| target.tier_name.clone()));
                    }
                    if let Some(intent) = coordinator_intent.as_ref() {
                        // `target_tiers` may include a stale local-only manager
                        // entry that is absent from the persisted proof
                        // snapshot. Fence that local transition under the same
                        // mutation ID as well; recovery may discard this
                        // process-local superset, which advances the revision
                        // and makes the deferred transition fail closed.
                        TierConfigMgr::apply_prepared_mutation_intent_block_for_tiers(&handle, intent, &blocked_target_tiers)
                            .await
                            .map_err(TierConfigUpdateError::Publish)?;
                    }
                    let prepared_mutation_block_allowance = match coordinator_intent.as_ref() {
                        Some(intent) => Some(
                            TierConfigMgr::mutation_block_allowance_for(&handle, intent.mutation_id)
                                .await
                                .map_err(TierConfigUpdateError::Publish)?,
                        ),
                        None => None,
                    };
                    // A durable coordinator intent supplies the admission
                    // fence that lets us defer generation revocation. Keep the
                    // original early transition for no-intent paths (for
                    // example, reconciling a stale local manager to an
                    // idempotently removed persisted tier), where there is no
                    // Prepared record capable of blocking a new lease.
                    let (mut transition, deferred_target_tiers) = if coordinator_intent.is_some() {
                        (None, Some(target_tiers))
                    } else {
                        let transition = {
                            let mut manager = handle.write().await;
                            Self::begin_tier_transition_with_destinations(
                                &handle,
                                &mut manager,
                                target_tiers,
                                HashMap::new(),
                                None,
                            )
                            .map_err(TierConfigUpdateError::Publish)?
                        };
                        (Some(transition), None)
                    };
                    if coordinated_config_update {
                        drop(update.take());
                        drop(config_lock.take());
                    }
                    // The durable Prepared block closes admission before the
                    // zero-reference proof, but deliberately leaves already
                    // issued generations current. In particular, an exact
                    // free-version cleanup that has completed remote DELETE
                    // must still be able to remove its local ownership marker;
                    // revoking its generation here would strand that marker
                    // and make this mutation reject its own interrupted work.
                    if let Some(intent) = coordinator_intent.as_ref()
                        && let Err(drain_error) =
                            TierConfigMgr::wait_for_blocked_tier_operation_leases_for_tiers(&handle, &blocked_target_tiers).await
                    {
                        if !abort_prepared_tier_mutation(&handle, api.clone(), Some(intent), Vec::new()).await {
                            warn!(
                                event = "tier_mutation_abort",
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_TIER,
                                result = "prepared_intent_retained",
                                mutation_id = %intent.mutation_id,
                                "tier mutation lease drain failed and abort was incomplete"
                            );
                        }
                        return Err(TierConfigUpdateError::Publish(drain_error));
                    } else if let Some(transition) = transition.as_ref() {
                        let drain_deadline = Instant::now() + TIER_REMOTE_VALIDATION_TIMEOUT;
                        transition
                            .wait_for_active_leases_until(drain_deadline)
                            .await
                            .map_err(TierConfigUpdateError::Publish)?;
                    }
                    let mut original_epochs = None;
                    let prepared_peers = if let Some(intent) = coordinator_intent.as_ref() {
                        let resolved = remote_tier_mutation_peers(api.as_ref()).await.and_then(|peers| {
                            if peers.is_empty() && ownership.as_ref().is_some_and(|owner| owner.namespace.is_multi_voter_distributed()) {
                                return Err(io::Error::other("distributed tier mutation owner has no Prepare peers"));
                            }
                            Ok(peers)
                        });
                        let peers = match resolved {
                            Ok(peers) => peers,
                            Err(err) => {
                                if !abort_prepared_tier_mutation(&handle, api.clone(), coordinator_intent.as_ref(), Vec::new())
                                    .await
                                {
                                    warn!(
                                        event = "tier_mutation_abort",
                                        component = LOG_COMPONENT_ECSTORE,
                                        subsystem = LOG_SUBSYSTEM_TIER,
                                        result = "prepared_intent_retained",
                                        mutation_id = %intent.mutation_id,
                                        "tier mutation peer discovery failed and local abort was incomplete"
                                    );
                                }
                                return Err(TierConfigUpdateError::Publish(tier_mutation_fanout_admin_error("prepare", err)));
                            }
                        };
                        if peers.is_empty() {
                            original_epochs = Some(BTreeMap::new());
                            Vec::new()
                        } else {
                            let peer_count = peers.len();
                            match prepare_tier_mutation_peers(intent.mutation_id, peers, intent).await {
                                Ok(prepared) => {
                                    if ownership.as_ref().is_some_and(TierMutationOwnership::is_current) && prepared.len() == peer_count {
                                        original_epochs = tier_mutation_owner_epochs(&prepared, intent).await;
                                    }
                                    prepared
                                },
                                Err(failure) => {
                                    if !abort_prepared_tier_mutation(
                                        &handle,
                                        api.clone(),
                                        coordinator_intent.as_ref(),
                                        failure.prepared_peers,
                                    )
                                    .await
                                    {
                                        warn!(
                                            event = "tier_mutation_abort",
                                            component = LOG_COMPONENT_ECSTORE,
                                            subsystem = LOG_SUBSYSTEM_TIER,
                                            result = "prepared_intent_retained",
                                            mutation_id = %intent.mutation_id,
                                            "tier mutation abort incomplete"
                                        );
                                    }
                                    return Err(TierConfigUpdateError::Publish(failure.error));
                                }
                            }
                        }
                    } else {
                        Vec::new()
                    };
                    let (proof_progress, proof_result) = match (&coordinator_intent, &ownership) {
                        (_, Some(owner)) if !owner.may_recover() => (
                            None,
                            Err(tier_validation_timeout("Lost tier mutation ownership before reference proof")),
                        ),
                        (Some(intent), Some(owner)) if owner.is_current() && intent.kind != TierMutationIntentKind::Add => {
                            supervise_tier_reference_proof(api.clone(), intent, config_revision, mutation_force, owner).await
                        }
                        _ => (None, ensure_no_authoritative_tier_object_references(api.clone(), &affected_targets, mutation_force).await),
                    };
                    let uncommitted = || TierUncommittedMutation {
                        handle: &handle,
                        intent: coordinator_intent.as_ref(),
                        owner: ownership.as_ref(),
                        progress: proof_progress.as_deref(),
                    };
                    let prepare_write = async {
                        proof_result.map_err(TierConfigUpdateError::Publish)?;
                        if ownership.as_ref().is_some_and(|owner| !owner.may_recover()) {
                            return Err(TierConfigUpdateError::Save(io::Error::other("Tier mutation lost ownership after reference proof")));
                        }
                        // Prepared has drained existing affected-tier leases.
                        // Only now may a publish transition revoke their generation.
                        if transition.is_none() {
                            let target_tiers = deferred_target_tiers.ok_or_else(|| {
                                TierConfigUpdateError::Publish(AdminError::msg("Remote tier mutation lost its deferred transition targets"))
                            })?;
                            let mut manager = handle.write().await;
                            transition = Some(Self::begin_tier_transition_with_destinations(
                                &handle,
                                &mut manager,
                                target_tiers,
                                HashMap::new(),
                                prepared_mutation_block_allowance.as_ref(),
                            ).map_err(TierConfigUpdateError::Publish)?);
                        }
                        let pending_transition = transition.as_ref().ok_or_else(|| {
                            TierConfigUpdateError::Publish(AdminError::msg("Remote tier mutation lost its publish transition"))
                        })?;
                        pending_transition.wait_for_active_leases_until(Instant::now() + TIER_REMOTE_VALIDATION_TIMEOUT)
                            .await
                            .map_err(TierConfigUpdateError::Publish)?;
                        let candidate_digest = tier_config_candidate_digest(&candidate).map_err(TierConfigUpdateError::Save)?;
                        if coordinated_config_update {
                            config_lock = Some(Self::acquire_tier_config_write_lock(api.clone()).await?);
                            update = Some(Self::admin_update_lock(&handle).await);
                            Self::revalidate_prepared_candidate_before_commit(
                                api.clone(), version.as_deref(), candidate_digest, coordinator_intent.as_ref(),
                                can_commit_expired_tier_proof(
                                    api.as_ref(), ownership.as_ref(), coordinator_intent.as_ref(), original_epochs.as_ref(),
                                ),
                            ).await.map_err(TierConfigUpdateError::Save)?;
                        }
                        if update.is_none() {
                            return Err(TierConfigUpdateError::Save(io::Error::other(
                                "tier mutation lost local serialization before config commit",
                            )));
                        }
                        if let (Some(intent), Some(progress)) = (&coordinator_intent, &proof_progress) {
                            if !ownership.as_ref().is_some_and(TierMutationOwnership::is_current) {
                                return Err(TierConfigUpdateError::Save(io::Error::other("Tier mutation lost ownership before commit")));
                            }
                            let decision = ProofControl::change(api.clone(), intent.mutation_id, |record| {
                                (record.matches(intent) && record.state == ProofState::Scanning).then_some(ProofState::Committing)
                            }, Some(progress.snapshot())).await;
                            if !matches!(&decision, Ok(Some(record)) if record.matches(intent) && record.state == ProofState::Committing) {
                                return Err(TierConfigUpdateError::Publish(ProofState::Aborting.exit_error(intent.mutation_id)));
                            }
                        }
                        let mut config_options = ObjectOptions::default();
                        for guard in ownership.iter().map(|owner| &owner.guard).chain(config_lock.iter()) {
                            let signal = match guard {
                                rustfs_lock::NamespaceLockGuard::Fast(guard) => guard.lock_lost_signal(),
                                rustfs_lock::NamespaceLockGuard::Standard(_) => guard.lock_lost_signal(),
                            };
                            if let Some(signal) = signal {
                                config_options.add_namespace_lock_lost_signal(signal);
                            }
                        }
                        if ownership.as_ref().is_some_and(|owner| !owner.may_recover()) {
                            return Err(TierConfigUpdateError::Save(io::Error::other("Tier mutation lost ownership before writing configuration")));
                        }
                        let transition = transition.take().ok_or_else(|| {
                            TierConfigUpdateError::Publish(AdminError::msg("Remote tier mutation lost its publish transition"))
                        })?;
                        Ok((candidate_digest, config_options, transition))
                    }.await;
                    let (candidate_digest, config_options, mut transition) = match prepare_write {
                        Ok(prepared) => prepared,
                        Err(error) => {
                            drop(transition.take());
                            drop(update.take());
                            drop(config_lock.take());
                            return Err(uncommitted().abort(api.clone(), prepared_peers, error).await);
                        }
                    };
                    let saved = match candidate
                        .save_tiering_config_if_current_with_info(api.clone(), version.as_deref(), config_options)
                        .await
                    {
                        Ok(saved) => saved,
                        Err(save_err) => match load_tier_config_for_recovery(api.clone()).await {
                            Ok(loaded) => match loaded_tier_config_matches_candidate_digest(&loaded, candidate_digest) {
                                Ok(true) => ObjectInfo {
                                    etag: loaded.etag,
                                    ..Default::default()
                                },
                                Ok(false) if loaded.etag.as_deref() == version.as_deref() => {
                                    drop(transition);
                                    drop(update.take());
                                    drop(config_lock.take());
                                    let error = TierConfigUpdateError::Save(save_err);
                                    return Err(uncommitted().abort(api.clone(), prepared_peers, error).await);
                                }
                                Ok(false) => {
                                    Self::request_committed_mutation_refresh(&handle).await;
                                    return Err(TierConfigUpdateError::Save(io::Error::other(
                                        "tier configuration save outcome is unknown; observed neither the original nor the candidate config",
                                    )));
                                }
                                Err(read_err) => {
                                    TierConfigMgr::request_committed_mutation_refresh(&handle).await;
                                    let err = io::Error::other(format!(
                                        "tier configuration save outcome is unknown; read-back validation failed: {read_err}"
                                    ));
                                    return Err(TierConfigUpdateError::Save(err));
                                }
                            },
                            Err(read_err) => {
                                TierConfigMgr::request_committed_mutation_refresh(&handle).await;
                                let err = io::Error::other(format!(
                                    "tier configuration save outcome is unknown; read-back failed: {read_err}"
                                ));
                                return Err(TierConfigUpdateError::Save(err));
                            }
                        },
                    };
                    let committed_config_etag = match saved.etag.filter(|etag| !etag.trim().is_empty()) {
                        Some(etag) => etag,
                        None => {
                            TierConfigMgr::request_committed_mutation_refresh(&handle).await;
                            return Err(TierConfigUpdateError::Save(io::Error::other(
                                "tier configuration object is missing an ETag after save",
                            )));
                        }
                    };
                    let committed_coordinator_intent =
                        committed_tier_mutation_intent(coordinator_intent.as_ref(), &committed_config_etag)
                            .map_err(TierConfigUpdateError::Save)?;
                    // Persist Committed before notifying refresh; a Prepared disk record
                    // would restore the prepared block and invalidate our publish allowance.
                    let coordinator_commit =
                        commit_coordinator_tier_mutation_intent(api.clone(), coordinator_intent.as_ref(), &committed_config_etag)
                            .await;
                    if let Some(intent) = committed_coordinator_intent.as_ref() {
                        TierConfigMgr::apply_committed_mutation_intent_block(&handle, intent)
                            .await
                            .map_err(TierConfigUpdateError::Publish)?;
                        transition.mutation_block_allowance = Some(
                            TierConfigMgr::mutation_block_allowance_for(&handle, intent.mutation_id)
                                .await
                                .map_err(TierConfigUpdateError::Publish)?,
                        );
                    }
                    // Config is already saved: retain the committed fence and wake recovery
                    // even when the coordinator commit failed or its outcome is unknown.
                    if let Err(error) = coordinator_commit {
                        Self::request_committed_mutation_refresh(&handle).await;
                        return Err(TierConfigUpdateError::Save(error));
                    }
                    if coordinated_config_update {
                        drop(update.take());
                        drop(config_lock.take());
                    }
                    if let Some(intent) = committed_coordinator_intent.as_ref()
                        && !prepared_peers.is_empty()
                    {
                        commit_tier_mutation_peers(
                            intent.mutation_id,
                            prepared_peers,
                            &committed_config_etag,
                            TierCommitMode::Live,
                        )
                        .await
                        .map_err(|err| TierConfigUpdateError::Publish(tier_mutation_fanout_admin_error("commit", err)))?;
                    }
                    Self::publish_candidate_after_drain(
                        &handle,
                        candidate,
                        driver_tier.as_deref(),
                        Some(committed_config_etag.as_str()),
                        transition,
                    )
                    .await
                    .map_err(TierConfigUpdateError::Publish)?;
                    if let Some(intent) = committed_coordinator_intent.as_ref() {
                        Self::clear_committed_mutation_intent_block(&handle, intent.mutation_id)
                            .await
                            .map_err(TierConfigUpdateError::Publish)?;
                        Self::record_settled_committed_mutation(&handle, intent.mutation_id, intent.expires_at_unix_nanos).await;
                        if let Err(err) = Self::finish_recovered_proof(api.clone(), intent).await {
                            warn!(
                                event = "tier_mutation_cleanup",
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_TIER,
                                result = "proof_cleanup_deferred",
                                mutation_id = %intent.mutation_id,
                                error = ?err,
                                "committed tier proof cleanup deferred to refresh"
                            );
                            Self::request_committed_mutation_refresh(&handle).await;
                            return Ok(());
                        }
                        let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
                        match Self::delete_exact_coordinator_terminal_mutation_intent(api.clone(), intent).await {
                            Ok(true) => {}
                            Ok(false) => {
                                Self::request_committed_mutation_refresh(&handle).await;
                            }
                            Err(err) => {
                                warn!(
                                    event = "tier_mutation_cleanup",
                                    component = LOG_COMPONENT_ECSTORE,
                                    subsystem = LOG_SUBSYSTEM_TIER,
                                    result = "coordinator_cleanup_deferred",
                                    mutation_id = %intent.mutation_id,
                                    error = ?err,
                                    "tier mutation coordinator cleanup deferred to refresh"
                                );
                                Self::request_committed_mutation_refresh(&handle).await;
                            }
                        }
                    }
                    Ok(())
                })
                .catch_unwind()
                .await
                {
                    Ok(Ok(())) => Ok(()),
                    Ok(Err(err)) => {
                        error!(error = ?err, "remote tier configuration update failed");
                        Err(err)
                    }
                    Err(_) => {
                        error!("remote tier configuration update panicked");
                        let mut err = ERR_TIER_INVALID_CONFIG.clone();
                        err.message = "Remote tier configuration update panicked".to_string();
                        Err(TierConfigUpdateError::Publish(err))
                    }
                }
            };
            #[cfg(test)]
            {
                let mut update_task = update_task.boxed();
                if let Some(barrier) = test_reference_proof_barrier {
                    update_task = TIER_REFERENCE_PROOF_TEST_BARRIER.scope(barrier, update_task).boxed();
                }
                if let Some(peers) = test_peers {
                    update_task = TIER_MUTATION_TEST_PEERS.scope(peers, update_task).boxed();
                }
                if let Some(instant) = test_revalidate_at {
                    update_task = TIER_MUTATION_TEST_REVALIDATE_AT.scope(instant, update_task).boxed();
                }
                if let Some(factory) = test_driver_factory {
                    update_task = TIER_DRIVER_TEST_FACTORY.scope(factory, update_task).boxed();
                }
                update_task.await
            }
            #[cfg(not(test))]
            {
                update_task.boxed().await
            }
        })
        .await
        .map_err(|err| TierConfigUpdateError::Publish(Self::publish_task_error(err)))?
    }

    pub async fn reload_handle(handle: &Arc<RwLock<Self>>, api: Arc<ECStore>) -> io::Result<()> {
        Self::reload_handle_with(handle, api).await
    }

    async fn reload_handle_with<S>(handle: &Arc<RwLock<Self>>, api: Arc<S>) -> io::Result<()>
    where
        S: EcstoreObjectIO
            + EcstoreObjectOperations
            + TierMutationTopology
            + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
            + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        if Self::reload_handle_outcome(handle, api).await? == TierReloadOutcome::RecoveryDeferred {
            Self::request_committed_mutation_refresh(handle).await;
        }
        Ok(())
    }

    async fn reload_handle_outcome<S>(handle: &Arc<RwLock<Self>>, api: Arc<S>) -> io::Result<TierReloadOutcome>
    where
        S: EcstoreObjectIO
            + EcstoreObjectOperations
            + TierMutationTopology
            + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
            + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        let reload = Self::reload_handle_inner(handle, api);
        #[cfg(feature = "diagnostic-read-version-caller")]
        let reload = crate::cluster::rpc::runtime_sources::with_read_version_entry(
            rustfs_io_metrics::internode_metrics::ReadVersionEntrySource::TierConfigReload,
            reload,
        );
        reload.await
    }

    async fn reload_handle_inner<S>(handle: &Arc<RwLock<Self>>, api: Arc<S>) -> io::Result<TierReloadOutcome>
    where
        S: EcstoreObjectIO
            + EcstoreObjectOperations
            + TierMutationTopology
            + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
            + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        async move {
            // Recover under ownership, then the config lock, then admin_updates.
            // A reader can take the config lock alone when another node owns
            // recovery. It must not attempt to acquire ownership after that.
            let mut ownership = None;
            let mut config_lock = None;
            let (snapshot, candidate, current_config_etag, recovery_plan, update) = loop {
                let mut snapshot = Self::load_and_reconcile_mutation_recovery_snapshot(handle, api.clone(), true).await?;
                if snapshot.requires_config_lock() && config_lock.is_none() {
                    ownership = match acquire_tier_mutation_ownership(api.as_ref(), Duration::from_millis(150)).await {
                        Ok(owner) => Some(owner),
                        Err(Error::Lock(
                            rustfs_lock::LockError::Timeout { .. } | rustfs_lock::LockError::AlreadyLocked { .. },
                        )) => None,
                        Err(error) => return Err(io::Error::other(error)),
                    };
                    config_lock = Some(
                        Self::acquire_tier_config_write_lock(api.clone())
                            .await
                            .map_err(|err| match err {
                                TierConfigUpdateError::Load(err) => err,
                                other => io::Error::other(format!("{other:?}")),
                            })?,
                    );
                    continue;
                }

                if ownership.as_ref().is_some_and(TierMutationOwnership::may_recover) {
                    Self::reconcile_terminal_dual_prefix_mutation_intents(api.clone(), &mut snapshot).await?;
                    Self::recover_prepared_coordinator_mutation_intents(api.clone(), &mut snapshot.coordinator_intents).await?;
                    Self::recover_expired_peer_only_prepares(api.clone(), &snapshot).await?;
                }

                snapshot = Self::load_and_reconcile_mutation_recovery_snapshot(handle, api.clone(), true).await?;
                if snapshot.requires_config_lock() && config_lock.is_none() {
                    continue;
                }
                let preloaded = if config_lock.is_some() {
                    let (candidate, etag) = load_tier_config_for_update(api.clone()).await?;
                    let plan = if ownership.as_ref().is_some_and(TierMutationOwnership::may_recover) {
                        let plan = Self::plan_committed_mutation_recovery(&snapshot, etag.as_deref())?;
                        Self::replay_recovered_committed_mutation_intents(api.as_ref(), &snapshot, &plan).await?;
                        Some(plan)
                    } else {
                        None
                    };
                    Some((candidate, etag, plan))
                } else {
                    None
                };

                let update = Self::admin_update_lock(handle).await;
                if Self::mutation_blocks_revision(handle).await != snapshot.allowance.revision {
                    drop(update);
                    continue;
                }
                let (candidate, current_config_etag, recovery_plan) = match preloaded {
                    Some(recovery) => recovery,
                    None => {
                        let (candidate, etag) = load_tier_config_for_update(api.clone()).await?;
                        let plan = Self::plan_committed_mutation_recovery(&snapshot, etag.as_deref())?;
                        Self::replay_recovered_committed_mutation_intents(api.as_ref(), &snapshot, &plan).await?;
                        (candidate, etag, Some(plan))
                    }
                };
                break (snapshot, candidate, current_config_etag, recovery_plan, update);
            };
            let allowance = snapshot.allowance();
            Self::publish_reloaded_candidate_owned_with_allowed_mutation_blocks(
                handle,
                candidate,
                current_config_etag,
                update,
                Some(allowance),
            )
            .await
            .map_err(io::Error::other)?;
            let Some(recovery_plan) = recovery_plan else {
                // Publish the persisted config with the mutation fences intact.
                // The ownership holder or a retry will converge durable state.
                return Ok(TierReloadOutcome::RecoveryDeferred);
            };
            if ownership.as_ref().is_some_and(|owner| !owner.may_recover()) {
                return Ok(TierReloadOutcome::RecoveryDeferred);
            }
            Self::delete_finished_coordinator_mutation_intents(api.clone(), &snapshot, &recovery_plan.coordinator_cleanup_order)
                .await?;
            Self::delete_finished_peer_mutation_intents(api.clone(), &snapshot, &recovery_plan.peer_cleanup_order).await?;
            let settled_snapshot = if !snapshot.is_quiescent() {
                let settled_snapshot = Self::load_and_reconcile_mutation_recovery_snapshot(handle, api.clone(), false).await?;
                Self::delete_finished_peer_mutation_intents(api, &settled_snapshot, &[]).await?;
                Some(settled_snapshot)
            } else {
                None
            };
            let final_intents = settled_snapshot
                .as_ref()
                .map_or(snapshot.intents.as_slice(), |settled| settled.intents.as_slice());
            Self::record_settled_committed_mutations(handle, &snapshot.intents, final_intents).await;
            drop(config_lock);
            Ok(TierReloadOutcome::Converged)
        }
        .boxed()
        .await
    }

    async fn record_settled_committed_mutation(handle: &Arc<RwLock<Self>>, mutation_id: uuid::Uuid, expires_at_unix_nanos: i64) {
        let manager = handle.read().await;
        let runtime = tier_driver_runtime(handle, &manager);
        lock_unpoisoned(&runtime)
            .settled_committed_mutations
            .insert(mutation_id, expires_at_unix_nanos);
    }

    async fn record_settled_committed_mutations(
        handle: &Arc<RwLock<Self>>,
        published_intents: &[RecoveredTierMutationIntent],
        final_intents: &[RecoveredTierMutationIntent],
    ) {
        let now = i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(i64::MAX);
        let clock_skew_nanos = i64::try_from(TIER_MUTATION_TOMBSTONE_CLOCK_SKEW.as_nanos()).unwrap_or(i64::MAX);
        let active_disk_ids: HashSet<uuid::Uuid> = final_intents.iter().map(|recovered| recovered.intent.mutation_id).collect();
        let manager = handle.read().await;
        let runtime = tier_driver_runtime(handle, &manager);
        let mut runtime = lock_unpoisoned(&runtime);
        for recovered in published_intents {
            if recovered.intent.state == TierMutationIntentState::Committed {
                runtime
                    .settled_committed_mutations
                    .insert(recovered.intent.mutation_id, recovered.intent.expires_at_unix_nanos);
            }
        }
        runtime
            .settled_committed_mutations
            .retain(|mutation_id, expires_at_unix_nanos| {
                active_disk_ids.contains(mutation_id) || expires_at_unix_nanos.saturating_add(clock_skew_nanos) > now
            });
    }

    async fn load_and_reconcile_mutation_recovery_snapshot<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
        retain_missing_mutation_blocks: bool,
    ) -> io::Result<TierMutationRecoverySnapshot>
    where
        S: EcstoreObjectIO + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        for _ in 0..3 {
            let base_revision = Self::mutation_blocks_revision(handle).await;
            let peer_intents = Self::load_tier_mutation_intents(api.clone()).await?;
            let coordinator_intents = Self::load_coordinator_mutation_intents(api.clone()).await?;
            let intents = Self::merge_mutation_recovery_intents(&peer_intents, &coordinator_intents)?;
            if let Some((allowance, has_committed_mutation_blocks)) = Self::reconcile_mutation_intent_blocks_with_revision(
                handle,
                &intents,
                base_revision,
                retain_missing_mutation_blocks,
            )
            .await
            .map_err(io::Error::other)?
            {
                return Ok(TierMutationRecoverySnapshot {
                    coordinator_intents,
                    intents,
                    allowance,
                    has_committed_mutation_blocks,
                });
            }
        }
        Err(io::Error::other("tier mutation block recovery changed repeatedly during reload"))
    }

    fn merge_mutation_recovery_intents(
        peer_intents: &[TierMutationIntent],
        coordinator_intents: &[TierMutationIntent],
    ) -> io::Result<Vec<RecoveredTierMutationIntent>> {
        let peers = Self::mutation_intents_by_id(peer_intents, "peer")?;
        let coordinators = Self::mutation_intents_by_id(coordinator_intents, "coordinator")?;
        let mut mutation_ids = peers.keys().chain(coordinators.keys()).copied().collect::<Vec<_>>();
        mutation_ids.sort_unstable();
        mutation_ids.dedup();

        let mut recovered = Vec::with_capacity(mutation_ids.len());
        for mutation_id in mutation_ids {
            let peer = peers.get(&mutation_id);
            let coordinator = coordinators.get(&mutation_id);
            let intent = match (peer, coordinator) {
                (Some(peer), Some(coordinator)) => Self::merge_dual_prefix_mutation_intent(peer, coordinator)?,
                (Some(peer), None) => (*peer).clone(),
                (None, Some(coordinator)) => (*coordinator).clone(),
                (None, None) => continue,
            };
            recovered.push(RecoveredTierMutationIntent {
                intent,
                has_peer_record: peer.is_some(),
                has_coordinator_record: coordinator.is_some(),
                peer_state: peer.map(|intent| intent.state),
                coordinator_state: coordinator.map(|intent| intent.state),
            });
        }
        Ok(recovered)
    }

    fn mutation_intents_by_id<'a>(
        intents: &'a [TierMutationIntent],
        source: &str,
    ) -> io::Result<HashMap<uuid::Uuid, &'a TierMutationIntent>> {
        let mut by_id = HashMap::with_capacity(intents.len());
        for intent in intents {
            if let Some(existing) = by_id.insert(intent.mutation_id, intent)
                && existing != intent
            {
                return Err(io::Error::other(format!(
                    "conflicting {source} tier mutation intent records share mutation_id {}",
                    intent.mutation_id
                )));
            }
        }
        Ok(by_id)
    }

    fn merge_dual_prefix_mutation_intent(
        peer: &TierMutationIntent,
        coordinator: &TierMutationIntent,
    ) -> io::Result<TierMutationIntent> {
        if !peer.same_identity_as(coordinator) {
            return Err(io::Error::other(format!(
                "peer and coordinator tier mutation intent {} have conflicting identities",
                peer.mutation_id
            )));
        }
        if peer == coordinator {
            return Ok(peer.clone());
        }
        let (prepared, terminal) = match (peer.state, coordinator.state) {
            (TierMutationIntentState::Prepared, TierMutationIntentState::Committed | TierMutationIntentState::Aborted) => {
                (peer, coordinator)
            }
            (TierMutationIntentState::Aborted, TierMutationIntentState::Prepared) => (coordinator, peer),
            (TierMutationIntentState::Aborted, TierMutationIntentState::Committed) => return Ok(coordinator.clone()),
            _ => {
                return Err(io::Error::other(format!(
                    "peer and coordinator tier mutation intent {} have conflicting states",
                    peer.mutation_id
                )));
            }
        };
        let mut advanced = prepared.clone();
        advanced
            .advance(terminal.state, terminal.committed_config_etag.clone())
            .map_err(io::Error::other)?;
        if advanced == *terminal {
            return Ok(terminal.clone());
        }
        Err(io::Error::other(format!(
            "peer and coordinator tier mutation intent {} have conflicting states",
            peer.mutation_id
        )))
    }

    fn tier_mutation_tombstone_retention_elapsed(intent: &TierMutationIntent, now_unix_nanos: i64) -> bool {
        let clock_skew_nanos = i64::try_from(TIER_MUTATION_TOMBSTONE_CLOCK_SKEW.as_nanos()).unwrap_or(i64::MAX);
        intent.expires_at_unix_nanos.saturating_add(clock_skew_nanos) <= now_unix_nanos
    }

    async fn delete_exact_peer_terminal_mutation_intent<S>(api: Arc<S>, expected: &TierMutationIntent) -> io::Result<bool>
    where
        S: EcstoreObjectIO + EcstoreObjectOperations,
    {
        if expected.state == TierMutationIntentState::Prepared {
            return Err(io::Error::other("refusing to delete a non-terminal peer tier mutation intent"));
        }
        let (current, etag) = match load_tier_mutation_intent_record_with_etag(api.clone(), expected.mutation_id).await {
            Ok(current) => current,
            Err(Error::ConfigNotFound) => return Ok(true),
            Err(err) => return Err(tier_mutation_replay_error(err)),
        };
        if current != *expected {
            return Err(stable_io_error(
                "peer tier mutation intent changed before terminal cleanup",
                expected.mutation_id.to_string(),
            ));
        }
        match delete_tier_mutation_intent_record_if_current(api, expected.mutation_id, &etag).await {
            Ok(()) | Err(Error::ConfigNotFound) => Ok(true),
            Err(Error::PreconditionFailed) => Ok(false),
            Err(err) => Err(tier_mutation_replay_error(err)),
        }
    }

    async fn delete_exact_coordinator_terminal_mutation_intent<S>(api: Arc<S>, expected: &TierMutationIntent) -> io::Result<bool>
    where
        S: EcstoreObjectIO + EcstoreObjectOperations,
    {
        if expected.state == TierMutationIntentState::Prepared {
            return Err(io::Error::other("refusing to delete a non-terminal coordinator tier mutation intent"));
        }
        match load_tier_coordinator_mutation_intent_record_with_etag(api.clone(), expected.mutation_id).await {
            Ok((current, etag)) => {
                if current != *expected {
                    return Err(stable_io_error(
                        "coordinator tier mutation intent changed before terminal cleanup",
                        expected.mutation_id.to_string(),
                    ));
                }
                match delete_tier_coordinator_mutation_intent_record_if_current(api.clone(), expected.mutation_id, &etag).await {
                    Ok(()) | Err(Error::ConfigNotFound) => {}
                    Err(Error::PreconditionFailed) => return Ok(false),
                    Err(err) => return Err(tier_mutation_replay_error(err)),
                }
            }
            Err(Error::ConfigNotFound) => {}
            Err(err) => return Err(tier_mutation_replay_error(err)),
        }
        if ProofControl::record_coordinator_cleanup(api, expected).await.is_err() {
            warn!(
                event = "tier_mutation_cleanup",
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_TIER,
                result = "proof_retention_deferred",
                mutation_id = %expected.mutation_id,
                "tier proof retention marker deferred"
            );
        }
        Ok(true)
    }

    async fn gc_peer_terminal_mutation_intent<S>(api: Arc<S>, mutation_id: uuid::Uuid, now_unix_nanos: i64) -> io::Result<()>
    where
        S: EcstoreObjectIO + EcstoreObjectOperations,
    {
        let (current, etag) = match load_tier_mutation_intent_record_with_etag(api.clone(), mutation_id).await {
            Ok(current) => current,
            Err(Error::ConfigNotFound) => return Ok(()),
            Err(err) => return Err(tier_mutation_replay_error(err)),
        };
        if current.state == TierMutationIntentState::Prepared
            || !Self::tier_mutation_tombstone_retention_elapsed(&current, now_unix_nanos)
        {
            return Ok(());
        }
        match load_tier_coordinator_mutation_intent_record_with_etag(api.clone(), mutation_id).await {
            Ok(_) => return Ok(()),
            Err(Error::ConfigNotFound) => {}
            Err(err) => return Err(tier_mutation_replay_error(err)),
        }
        match delete_tier_mutation_intent_record_if_current(api, mutation_id, &etag).await {
            Ok(()) | Err(Error::ConfigNotFound | Error::PreconditionFailed) => Ok(()),
            Err(err) => Err(tier_mutation_replay_error(err)),
        }
    }

    async fn reconcile_terminal_dual_prefix_mutation_intents<S>(
        api: Arc<S>,
        snapshot: &mut TierMutationRecoverySnapshot,
    ) -> io::Result<()>
    where
        S: EcstoreObjectIO + TierMutationTopology + EcstoreObjectOperations,
    {
        let terminal = snapshot
            .intents
            .iter()
            .filter(|recovered| {
                recovered.has_peer_record
                    && recovered.has_coordinator_record
                    && recovered.intent.state != TierMutationIntentState::Prepared
            })
            .map(|recovered| recovered.intent.clone())
            .collect::<Vec<_>>();
        let mut peers: Option<Vec<Arc<dyn TierMutationPeer>>> = None;
        for intent in terminal {
            let recovered = snapshot
                .intents
                .iter()
                .find(|recovered| recovered.intent.mutation_id == intent.mutation_id)
                .ok_or_else(|| io::Error::other("terminal tier mutation recovery lost its source record"))?;
            let stale_aborted_peer = recovered.peer_state == Some(TierMutationIntentState::Aborted)
                && recovered.coordinator_state == Some(TierMutationIntentState::Committed);
            {
                let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
                if stale_aborted_peer {
                    let mut peer = intent.original_prepared().map_err(io::Error::other)?;
                    peer.advance(TierMutationIntentState::Aborted, None)
                        .map_err(io::Error::other)?;
                    if !Self::delete_exact_peer_terminal_mutation_intent(api.clone(), &peer).await? {
                        return Err(io::Error::other("stale aborted peer intent changed during conditional cleanup"));
                    }
                    continue;
                }
                advance_tier_mutation_intent_record_idempotent(
                    api.clone(),
                    intent.mutation_id,
                    intent.state,
                    intent.committed_config_etag.clone(),
                )
                .await
                .map_err(io::Error::other)?;
            }

            if intent.state == TierMutationIntentState::Aborted {
                let resolved = match &peers {
                    Some(peers) => peers.clone(),
                    None => {
                        let resolved = remote_tier_mutation_peers(api.as_ref()).await?;
                        peers = Some(resolved.clone());
                        resolved
                    }
                };
                abort_tier_mutation_peers(&intent, resolved).await?;
                if let Some(coordinator) = snapshot
                    .coordinator_intents
                    .iter_mut()
                    .find(|coordinator| coordinator.mutation_id == intent.mutation_id)
                    && coordinator.state == TierMutationIntentState::Prepared
                {
                    let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
                    let (advanced, _) = advance_tier_coordinator_mutation_intent_record_idempotent(
                        api.clone(),
                        intent.mutation_id,
                        TierMutationIntentState::Aborted,
                        None,
                    )
                    .await
                    .map_err(io::Error::other)?;
                    *coordinator = advanced;
                }
            }
        }
        Ok(())
    }

    async fn load_tier_mutation_intents<S>(api: Arc<S>) -> io::Result<Vec<TierMutationIntent>>
    where
        S: EcstoreObjectIO + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        let mut marker = None;
        let mut intents = Vec::new();
        loop {
            let scan = list_tier_mutation_intent_records(api.clone(), TIER_MUTATION_INTENT_RECOVERY_SCAN_LIMIT, marker)
                .await
                .map_err(io::Error::other)?;
            if scan.failed != 0 {
                return Err(io::Error::other(format!(
                    "failed to scan {} tier mutation intent record(s) during recovery",
                    scan.failed
                )));
            }
            intents.extend(scan.intents);
            if !scan.truncated {
                return Ok(intents);
            }
            let next_marker = scan.next_marker.ok_or_else(|| {
                io::Error::other("tier mutation intent recovery scan was truncated without a continuation marker")
            })?;
            marker = Some(next_marker);
        }
    }

    #[cfg(test)]
    async fn load_prepared_coordinator_mutation_intents<S>(api: Arc<S>) -> io::Result<Vec<TierMutationIntent>>
    where
        S: EcstoreObjectIO + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        let mut intents = Self::load_coordinator_mutation_intents(api).await?;
        intents.retain(|intent| intent.state == TierMutationIntentState::Prepared);
        Ok(intents)
    }

    async fn load_coordinator_mutation_intents<S>(api: Arc<S>) -> io::Result<Vec<TierMutationIntent>>
    where
        S: EcstoreObjectIO + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        let mut marker = None;
        let mut intents = Vec::new();
        loop {
            let scan =
                list_tier_coordinator_mutation_intent_records(api.clone(), TIER_MUTATION_INTENT_RECOVERY_SCAN_LIMIT, marker)
                    .await
                    .map_err(io::Error::other)?;
            if scan.failed != 0 {
                return Err(io::Error::other(format!(
                    "failed to scan {} coordinator tier mutation intent record(s) during recovery",
                    scan.failed
                )));
            }
            intents.extend(scan.intents);
            if !scan.truncated {
                return Ok(intents);
            }
            let next_marker = scan.next_marker.ok_or_else(|| {
                io::Error::other("coordinator tier mutation intent recovery scan was truncated without a continuation marker")
            })?;
            marker = Some(next_marker);
        }
    }

    async fn recover_expired_peer_only_prepares<S>(api: Arc<S>, snapshot: &TierMutationRecoverySnapshot) -> io::Result<()>
    where
        S: EcstoreObjectIO,
    {
        let now = i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(i64::MAX);
        let orphaned = snapshot
            .intents
            .iter()
            .filter(|recovered| {
                recovered.has_peer_record
                    && !recovered.has_coordinator_record
                    && recovered.intent.state == TierMutationIntentState::Prepared
                    && Self::tier_mutation_tombstone_retention_elapsed(&recovered.intent, now)
            })
            .map(|recovered| recovered.intent.clone())
            .collect::<Vec<_>>();
        if orphaned.is_empty() {
            return Ok(());
        }

        // The caller holds the tier-config namespace lock. Only the exact
        // persisted candidate proves a commit; an old or different config
        // leaves the peer fence intact.
        let loaded = load_tier_config_for_recovery(api.clone()).await?;
        let Some(config_etag) = loaded.etag else {
            return Ok(());
        };
        for intent in orphaned {
            if loaded.persisted_digest != Some(intent.candidate_digest) {
                continue;
            }
            let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
            let (mut current, record_etag) =
                match load_tier_mutation_intent_record_with_etag(api.clone(), intent.mutation_id).await {
                    Ok(record) => record,
                    Err(Error::ConfigNotFound) => continue,
                    Err(err) => return Err(tier_mutation_replay_error(err)),
                };
            if current != intent {
                continue;
            }
            current
                .advance(TierMutationIntentState::Committed, Some(config_etag.clone()))
                .map_err(io::Error::other)?;
            match save_tier_mutation_intent_record_if_current(api.clone(), &current, &record_etag).await {
                Ok(()) | Err(Error::PreconditionFailed) => {}
                Err(err) => return Err(tier_mutation_replay_error(err)),
            }
        }
        Ok(())
    }

    /// Gets an active proof, reads an exact mutation ID, or requests cancellation.
    ///
    /// # Errors
    ///
    /// Returns a typed administrative error for unknown IDs, decisions that
    /// cannot be cancelled, or persistent state errors.
    pub async fn proof_mutation(
        api: Arc<ECStore>,
        tier: &str,
        id: Option<uuid::Uuid>,
        cancel: bool,
    ) -> std::result::Result<TierProofStatus, AdminError> {
        let missing = || AdminError::new("TierMutationNotFound", "No matching tier mutation", StatusCode::NOT_FOUND);
        let storage_error = || AdminError::msg("Unable to read or update tier mutation state");
        if let Some(id) = id {
            let record = if cancel {
                ProofControl::change(
                    api,
                    id,
                    |record| (record.has_tier(tier) && record.state == ProofState::Scanning).then_some(ProofState::Cancelling),
                    None,
                )
                .await
                .map_err(|_| storage_error())?
            } else {
                ProofControl::read(api, id)
                    .await
                    .map_err(|_| storage_error())?
                    .map(|(record, _)| record)
            };
            let record = record.filter(|record| record.has_tier(tier)).ok_or_else(missing)?;
            if cancel
                && !matches!(
                    record.status_state(),
                    ProofState::Cancelling | ProofState::CancelCleanupPending | ProofState::Cancelled
                )
            {
                return Err(AdminError::new(
                    "TierMutationNotCancelable",
                    "Tier mutation has already made its decision",
                    StatusCode::CONFLICT,
                ));
            }
            return Ok(record.status(tier));
        }
        if cancel {
            return Err(AdminError::new("InvalidArgument", "A mutation ID is required", StatusCode::BAD_REQUEST));
        }
        for intent in Self::load_coordinator_mutation_intents(api.clone())
            .await
            .map_err(|_| storage_error())?
        {
            if intent.affected_targets.iter().any(|target| target.tier_name == tier)
                && let Some((record, _)) = ProofControl::read(api.clone(), intent.mutation_id)
                    .await
                    .map_err(|_| storage_error())?
                && record.matches(&intent)
                && record.status_state().active()
            {
                return Ok(record.status(tier));
            }
        }
        Err(missing())
    }

    async fn finish_recovered_proof<S: EcstoreObjectIO>(api: Arc<S>, intent: &TierMutationIntent) -> io::Result<()> {
        ProofControl::change(
            api,
            intent.mutation_id,
            |record| {
                if !record.matches(intent) || !record.state.active() {
                    return None;
                }
                match intent.state {
                    TierMutationIntentState::Committed => Some(ProofState::Committed),
                    TierMutationIntentState::Aborted => Some(record.state.abort_terminal()),
                    TierMutationIntentState::Prepared => None,
                }
            },
            None,
        )
        .await
        .map_err(io::Error::other)?;
        Ok(())
    }

    async fn recover_prepared_coordinator_mutation_intents<S>(api: Arc<S>, intents: &mut [TierMutationIntent]) -> io::Result<()>
    where
        S: EcstoreObjectIO + TierMutationTopology,
    {
        if !intents.iter().any(|intent| intent.state == TierMutationIntentState::Prepared) {
            return Ok(());
        }
        let loaded = load_tier_config_for_recovery(api.clone()).await?;
        let persisted_digest = loaded.persisted_digest;
        let current_digest = if intents
            .iter()
            .any(|intent| intent.state == TierMutationIntentState::Prepared && persisted_digest != Some(intent.candidate_digest))
        {
            Some(tier_config_candidate_digest(&loaded.config)?)
        } else {
            None
        };
        let now = i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(i64::MAX);
        let mut peers: Option<Vec<Arc<dyn TierMutationPeer>>> = None;
        for intent in intents
            .iter_mut()
            .filter(|intent| intent.state == TierMutationIntentState::Prepared)
        {
            let control = ProofControl::read(api.clone(), intent.mutation_id)
                .await
                .map_err(io::Error::other)?;
            if control.as_ref().is_some_and(|(record, _)| !record.matches(intent)) {
                return Err(io::Error::other("tier recovery control does not match the prepared intent"));
            }
            let commit_decided = control
                .as_ref()
                .is_none_or(|(record, _)| matches!(record.state, ProofState::Committing | ProofState::Committed));
            // Identical config bytes alone are ambiguous for no-op edits.
            // An opted-in mutation must also have won its durable decision.
            if commit_decided
                && (persisted_digest == Some(intent.candidate_digest) || current_digest == Some(intent.candidate_digest))
            {
                let config_etag = loaded
                    .etag
                    .as_ref()
                    .ok_or_else(|| io::Error::other("matching coordinator intent has no tier config ETag"))?;
                let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
                let (advanced, _) = advance_tier_coordinator_mutation_intent_record_idempotent(
                    api.clone(),
                    intent.mutation_id,
                    TierMutationIntentState::Committed,
                    Some(config_etag.clone()),
                )
                .await
                .map_err(io::Error::other)?;
                *intent = advanced;
                continue;
            }

            let abort_proof_matches = match intent.old_config_etag.as_deref() {
                Some(old_config_etag) => loaded.etag.as_deref() == Some(old_config_etag),
                None => intent.kind == TierMutationIntentKind::Add,
            };
            if !abort_proof_matches {
                // A third configuration is neither the candidate nor the old
                // configuration. Its history is uncertain, so retain the
                // Prepared record and runtime block for a later proof.
                continue;
            }

            if let Some((record, _)) = control {
                // Owning both namespace locks and observing the previous
                // config proves any write from this mutation did not publish.
                let decision = ProofControl::change(
                    api.clone(),
                    intent.mutation_id,
                    |current| {
                        (current.matches(intent)
                            && current.state == record.state
                            && matches!(record.state, ProofState::Scanning | ProofState::Committing))
                        .then_some(ProofState::Aborting)
                    },
                    None,
                )
                .await
                .map_err(io::Error::other)?;
                if !decision.is_some_and(|current| current.matches(intent) && current.state.abort_requested()) {
                    return Err(io::Error::other("tier recovery could not confirm the abort decision"));
                }
            } else if intent.expires_at_unix_nanos > now {
                // Legacy coordinators may still be scanning outside the
                // config lock. Preserve their unexpired Prepared fences.
                continue;
            }

            let peers = match &peers {
                Some(peers) => peers.clone(),
                None => {
                    let resolved = remote_tier_mutation_peers(api.as_ref()).await?;
                    peers = Some(resolved.clone());
                    resolved
                }
            };
            abort_tier_mutation_peers(intent, peers)
                .await
                .map_err(|err| io::Error::other(format!("expired coordinator tier mutation recovery abort failed: {err}")))?;
            let _mutation_guard = acquire_tier_mutation_mutex(intent.mutation_id).await;
            let (advanced, _) = advance_tier_coordinator_mutation_intent_record_idempotent(
                api.clone(),
                intent.mutation_id,
                TierMutationIntentState::Aborted,
                None,
            )
            .await
            .map_err(io::Error::other)?;
            *intent = advanced;
        }
        Ok(())
    }

    fn plan_committed_mutation_recovery(
        snapshot: &TierMutationRecoverySnapshot,
        current_config_etag: Option<&str>,
    ) -> io::Result<CommittedMutationRecoveryPlan> {
        let current_config_etag = current_config_etag.filter(|etag| !etag.is_empty());
        if snapshot.has_committed_mutation_blocks && current_config_etag.is_none() {
            return Err(io::Error::other("committed tier mutation recovery requires the current config ETag"));
        }
        let mut current_coordinator_only = Vec::new();
        let mut peer_backed = Vec::new();
        let mut stale_coordinator_only = Vec::new();
        let mut current_or_dual_coordinator = Vec::new();
        let mut peer_cleanup_order = Vec::new();
        for recovered in snapshot.committed_intents() {
            let intent = &recovered.intent;
            let destination = recovered
                .intent
                .committed_config_etag
                .as_ref()
                .ok_or_else(|| io::Error::other("committed tier mutation intent is missing committed config etag"))?;
            if recovered.has_peer_record {
                peer_cleanup_order.push(intent.mutation_id);
                peer_backed.push(intent.mutation_id);
                if recovered.has_coordinator_record {
                    current_or_dual_coordinator.push(intent.mutation_id);
                }
            } else if recovered.has_coordinator_record && Some(destination.as_str()) == current_config_etag {
                current_coordinator_only.push(intent.mutation_id);
                current_or_dual_coordinator.push(intent.mutation_id);
            } else if recovered.has_coordinator_record {
                stale_coordinator_only.push(intent.mutation_id);
            }
        }
        current_coordinator_only.sort_unstable();
        peer_backed.sort_unstable();
        let mut replay_order = current_coordinator_only;
        replay_order.extend(peer_backed);

        stale_coordinator_only.sort_unstable();
        current_or_dual_coordinator.sort_unstable();
        let mut coordinator_cleanup_order = stale_coordinator_only;
        coordinator_cleanup_order.extend(current_or_dual_coordinator);
        peer_cleanup_order.sort_unstable();
        Ok(CommittedMutationRecoveryPlan {
            replay_order,
            coordinator_cleanup_order,
            peer_cleanup_order,
        })
    }

    async fn replay_recovered_committed_mutation_intents(
        api: &impl TierMutationTopology,
        snapshot: &TierMutationRecoverySnapshot,
        recovery_plan: &CommittedMutationRecoveryPlan,
    ) -> io::Result<()> {
        let intents_by_id = snapshot
            .committed_intents()
            .map(|recovered| (recovered.intent.mutation_id, recovered))
            .collect::<HashMap<_, _>>();
        let mut intents = Vec::with_capacity(recovery_plan.replay_order.len());
        for mutation_id in &recovery_plan.replay_order {
            let recovered = intents_by_id
                .get(mutation_id)
                .ok_or_else(|| io::Error::other("committed tier mutation replay plan references a missing intent"))?;
            intents.push(&recovered.intent);
        }
        Self::replay_committed_mutation_intent_refs(api, &intents).await
    }

    #[cfg(test)]
    async fn replay_committed_mutation_intents(
        api: &impl TierMutationTopology,
        intents: &[TierMutationIntent],
    ) -> io::Result<()> {
        let intents = intents
            .iter()
            .filter(|intent| intent.state == TierMutationIntentState::Committed)
            .collect::<Vec<_>>();
        Self::replay_committed_mutation_intent_refs(api, &intents).await
    }

    async fn replay_committed_mutation_intent_refs(
        api: &impl TierMutationTopology,
        intents: &[&TierMutationIntent],
    ) -> io::Result<()> {
        if intents.is_empty() {
            return Ok(());
        }
        let peers = remote_tier_mutation_peers(api).await?;
        if peers.is_empty() {
            return Ok(());
        }
        for intent in intents {
            let committed_config_etag = intent
                .committed_config_etag
                .as_deref()
                .ok_or_else(|| io::Error::other("committed tier mutation intent is missing committed config etag"))?;
            commit_tier_mutation_peers(intent.mutation_id, peers.clone(), committed_config_etag, TierCommitMode::Replay).await?;
        }
        Ok(())
    }

    async fn delete_finished_peer_mutation_intents<S>(
        api: Arc<S>,
        snapshot: &TierMutationRecoverySnapshot,
        _peer_cleanup_order: &[uuid::Uuid],
    ) -> io::Result<()>
    where
        S: EcstoreObjectIO + EcstoreObjectOperations,
    {
        let now = i64::try_from(OffsetDateTime::now_utc().unix_timestamp_nanos()).unwrap_or(i64::MAX);
        let mut mutation_ids = snapshot
            .intents
            .iter()
            .filter(|recovered| {
                recovered.has_peer_record
                    && recovered.intent.state != TierMutationIntentState::Prepared
                    && !snapshot.allowance.mutation_ids.contains(&recovered.intent.mutation_id)
            })
            .map(|recovered| recovered.intent.mutation_id)
            .collect::<Vec<_>>();
        mutation_ids.sort_unstable();
        mutation_ids.dedup();
        for mutation_id in mutation_ids {
            let _mutation_guard = acquire_tier_mutation_mutex(mutation_id).await;
            Self::gc_peer_terminal_mutation_intent(api.clone(), mutation_id, now).await?;
        }
        Ok(())
    }

    async fn delete_finished_coordinator_mutation_intents<S>(
        api: Arc<S>,
        snapshot: &TierMutationRecoverySnapshot,
        committed_cleanup_order: &[uuid::Uuid],
    ) -> io::Result<()>
    where
        S: EcstoreObjectIO + EcstoreObjectOperations,
    {
        for mutation_id in committed_cleanup_order {
            let _mutation_guard = acquire_tier_mutation_mutex(*mutation_id).await;
            let expected = snapshot
                .coordinator_intents
                .iter()
                .find(|intent| intent.mutation_id == *mutation_id)
                .ok_or_else(|| io::Error::other("coordinator cleanup plan references a missing intent"))?;
            Self::finish_recovered_proof(api.clone(), expected).await?;
            if !Self::delete_exact_coordinator_terminal_mutation_intent(api.clone(), expected).await? {
                return Err(stable_io_error(
                    "coordinator tier mutation intent changed during conditional cleanup",
                    mutation_id.to_string(),
                ));
            }
        }
        let mut aborted = snapshot
            .coordinator_intents
            .iter()
            .filter(|intent| intent.state == TierMutationIntentState::Aborted)
            .map(|intent| intent.mutation_id)
            .collect::<Vec<_>>();
        aborted.sort_unstable();
        for mutation_id in aborted {
            let _mutation_guard = acquire_tier_mutation_mutex(mutation_id).await;
            let expected = snapshot
                .coordinator_intents
                .iter()
                .find(|intent| intent.mutation_id == mutation_id)
                .ok_or_else(|| io::Error::other("aborted coordinator cleanup lost its source intent"))?;
            Self::finish_recovered_proof(api.clone(), expected).await?;
            if !Self::delete_exact_coordinator_terminal_mutation_intent(api.clone(), expected).await? {
                return Err(stable_io_error(
                    "aborted coordinator tier mutation intent changed during conditional cleanup",
                    mutation_id.to_string(),
                ));
            }
        }
        Ok(())
    }

    #[cfg(test)]
    async fn reconcile_prepared_mutation_intents(
        handle: &Arc<RwLock<Self>>,
        intents: &[TierMutationIntent],
    ) -> std::result::Result<(), AdminError> {
        if Self::reconcile_prepared_mutation_intents_with_revision(handle, intents, None).await? {
            return Ok(());
        }
        let mut err = ERR_TIER_INVALID_CONFIG.clone();
        err.message = "Remote tier mutation block recovery changed repeatedly".to_string();
        Err(err)
    }

    #[cfg(test)]
    async fn reconcile_prepared_mutation_intents_from_store<S>(handle: &Arc<RwLock<Self>>, api: Arc<S>) -> io::Result<()>
    where
        S: EcstoreObjectIO + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        Self::load_and_reconcile_mutation_recovery_snapshot(handle, api, true)
            .await
            .map(|_| ())
    }

    #[cfg(test)]
    async fn prepared_mutation_blocks_revision(handle: &Arc<RwLock<Self>>) -> u64 {
        Self::mutation_blocks_revision(handle).await
    }

    async fn mutation_blocks_revision(handle: &Arc<RwLock<Self>>) -> u64 {
        let manager = handle.read().await;
        let runtime = tier_driver_runtime(handle, &manager);
        lock_unpoisoned(&runtime).mutation_blocks_revision
    }

    #[cfg(test)]
    async fn reconcile_prepared_mutation_intents_with_revision(
        handle: &Arc<RwLock<Self>>,
        intents: &[TierMutationIntent],
        base_revision: Option<u64>,
    ) -> std::result::Result<bool, AdminError> {
        let recovered = intents
            .iter()
            .cloned()
            .map(|intent| {
                let state = intent.state;
                RecoveredTierMutationIntent {
                    intent,
                    has_peer_record: true,
                    has_coordinator_record: false,
                    peer_state: Some(state),
                    coordinator_state: None,
                }
            })
            .collect::<Vec<_>>();
        for _ in 0..if base_revision.is_some() { 1 } else { 3 } {
            let expected_revision = match base_revision {
                Some(revision) => revision,
                None => Self::mutation_blocks_revision(handle).await,
            };
            if Self::reconcile_mutation_intent_blocks_with_revision(handle, &recovered, expected_revision, false)
                .await?
                .is_some()
            {
                return Ok(true);
            }
        }
        Ok(false)
    }

    async fn reconcile_mutation_intent_blocks_with_revision(
        handle: &Arc<RwLock<Self>>,
        intents: &[RecoveredTierMutationIntent],
        expected_revision: u64,
        retain_missing_mutation_blocks: bool,
    ) -> std::result::Result<Option<(MutationBlockAllowance, bool)>, AdminError> {
        let manager = handle.read().await;
        let published_digest = if intents
            .iter()
            .any(|recovered| recovered.intent.state == TierMutationIntentState::Committed)
        {
            Some(tier_config_candidate_digest(&manager).map_err(|err| {
                let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
                admin_err.message = format!("Failed to classify retained tier mutation tombstones: {err}");
                admin_err
            })?)
        } else {
            None
        };
        let runtime = tier_driver_runtime(handle, &manager);
        let mut runtime = lock_unpoisoned(&runtime);
        if runtime.mutation_blocks_revision != expected_revision {
            return Ok(None);
        }
        let locally_published_committed_mutations = intents
            .iter()
            .filter(|recovered| {
                recovered.intent.state == TierMutationIntentState::Committed
                    && published_digest == Some(recovered.intent.candidate_digest)
                    // An edit can retain the old digest. While the coordinator
                    // drains this exact mutation, matching bytes do not prove
                    // publication or peer acknowledgement.
                    && !recovered.intent.affected_targets.iter().any(|target| {
                        let id = &recovered.intent.mutation_id;
                        let tier = &target.tier_name;
                        runtime.draining.contains_key(tier)
                            && (runtime.prepared_mutation_blocks.get(tier) == Some(id)
                                || runtime.committed_mutation_blocks.get(tier).is_some_and(|ids| ids.contains(id)))
                    })
            })
            .map(|recovered| recovered.intent.mutation_id)
            .collect::<HashSet<_>>();
        let mut prepared_mutation_blocks = HashMap::new();
        let mut committed_mutation_blocks: HashMap<String, HashSet<uuid::Uuid>> = HashMap::new();
        for recovered in intents {
            // A matching in-memory manager has already crossed the local
            // publication boundary. Keep replaying and durably cleaning dual
            // records, but do not re-fence object operations while that
            // terminal work finishes. Likewise, once this node has already
            // published and settled a peer-only Committed tombstone (including
            // earlier mutations superseded by later edits or A->B->A restores),
            // do not re-fence the tier or re-trigger peer Commit replay loops.
            let is_settled_peer_committed_tombstone = recovered.is_peer_only_terminal()
                && recovered.intent.state == TierMutationIntentState::Committed
                && runtime
                    .settled_committed_mutations
                    .contains_key(&recovered.intent.mutation_id)
                && !runtime
                    .prepared_mutation_blocks
                    .values()
                    .any(|blocked_mutation_id| *blocked_mutation_id == recovered.intent.mutation_id)
                && !runtime
                    .committed_mutation_blocks
                    .values()
                    .any(|mutation_ids| mutation_ids.contains(&recovered.intent.mutation_id));
            let skip_runtime_fence = locally_published_committed_mutations.contains(&recovered.intent.mutation_id)
                || is_settled_peer_committed_tombstone
                || (recovered.is_peer_only_terminal()
                    && match recovered.intent.state {
                        TierMutationIntentState::Aborted => true,
                        TierMutationIntentState::Committed => !retain_missing_mutation_blocks,
                        TierMutationIntentState::Prepared => false,
                    });
            if skip_runtime_fence {
                continue;
            }
            Self::collect_prepared_mutation_intent_block(&mut prepared_mutation_blocks, &recovered.intent)?;
            Self::collect_committed_mutation_intent_blocks(&mut committed_mutation_blocks, &recovered.intent);
        }
        if retain_missing_mutation_blocks {
            for (tier_name, mutation_id) in &runtime.prepared_mutation_blocks {
                if locally_published_committed_mutations.contains(mutation_id) {
                    continue;
                }
                match prepared_mutation_blocks.entry(tier_name.clone()) {
                    Entry::Vacant(entry) => {
                        entry.insert(*mutation_id);
                    }
                    Entry::Occupied(entry) if *entry.get() == *mutation_id => {}
                    Entry::Occupied(_) => {
                        let mut err = ERR_TIER_BACKEND_IN_USE.clone();
                        err.message = format!("Remote tier {tier_name} has conflicting prepared mutations during recovery");
                        return Err(err);
                    }
                }
            }
            for (tier_name, mutation_ids) in &runtime.committed_mutation_blocks {
                for mutation_id in mutation_ids {
                    if locally_published_committed_mutations.contains(mutation_id) {
                        continue;
                    }
                    committed_mutation_blocks
                        .entry(tier_name.clone())
                        .or_default()
                        .insert(*mutation_id);
                }
            }
        }
        let changed = runtime.prepared_mutation_blocks != prepared_mutation_blocks
            || runtime.committed_mutation_blocks != committed_mutation_blocks;
        if changed {
            let next_revision = runtime.mutation_blocks_revision.checked_add(1).ok_or_else(|| {
                let mut err = ERR_TIER_INVALID_CONFIG.clone();
                err.message = "Remote tier mutation block revision exhausted".to_string();
                err
            })?;
            runtime.prepared_mutation_blocks = prepared_mutation_blocks;
            runtime.committed_mutation_blocks = committed_mutation_blocks;
            runtime.mutation_blocks_revision = next_revision;
        }
        let mutation_ids = runtime
            .prepared_mutation_blocks
            .values()
            .copied()
            .chain(
                runtime
                    .committed_mutation_blocks
                    .values()
                    .flat_map(|mutation_ids| mutation_ids.iter().copied()),
            )
            .collect();
        Ok(Some((
            MutationBlockAllowance {
                mutation_ids,
                revision: runtime.mutation_blocks_revision,
            },
            !runtime.committed_mutation_blocks.is_empty(),
        )))
    }

    pub(crate) async fn apply_prepared_mutation_intent_block(
        handle: &Arc<RwLock<Self>>,
        intent: &TierMutationIntent,
    ) -> std::result::Result<(), AdminError> {
        let target_tiers = intent
            .affected_targets
            .iter()
            .map(|target| target.tier_name.clone())
            .collect();
        Self::apply_prepared_mutation_intent_block_for_tiers(handle, intent, &target_tiers).await
    }

    async fn apply_prepared_mutation_intent_block_for_tiers(
        handle: &Arc<RwLock<Self>>,
        intent: &TierMutationIntent,
        target_tiers: &HashSet<String>,
    ) -> std::result::Result<(), AdminError> {
        if intent.state != TierMutationIntentState::Prepared {
            return Ok(());
        }
        let manager = handle.read().await;
        let runtime = tier_driver_runtime(handle, &manager);
        let mut runtime = lock_unpoisoned(&runtime);
        let mut prepared_mutation_blocks = runtime.prepared_mutation_blocks.clone();
        Self::collect_prepared_mutation_intent_block(&mut prepared_mutation_blocks, intent)?;
        for tier_name in target_tiers {
            match prepared_mutation_blocks.entry(tier_name.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(intent.mutation_id);
                }
                Entry::Occupied(entry) if *entry.get() == intent.mutation_id => {}
                Entry::Occupied(_) => {
                    let mut err = ERR_TIER_BACKEND_IN_USE.clone();
                    err.message = format!("Remote tier {tier_name} already has another prepared mutation");
                    return Err(err);
                }
            }
        }
        if prepared_mutation_blocks == runtime.prepared_mutation_blocks {
            return Ok(());
        }
        runtime.mutation_blocks_revision = runtime.mutation_blocks_revision.checked_add(1).ok_or_else(|| {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier mutation block revision exhausted".to_string();
            err
        })?;
        runtime.prepared_mutation_blocks = prepared_mutation_blocks;
        Ok(())
    }

    pub(crate) async fn wait_for_blocked_tier_operation_leases(
        handle: &Arc<RwLock<Self>>,
        intent: &TierMutationIntent,
    ) -> std::result::Result<(), AdminError> {
        let target_tiers = intent
            .affected_targets
            .iter()
            .map(|target| target.tier_name.clone())
            .collect();
        Self::wait_for_blocked_tier_operation_leases_for_tiers(handle, &target_tiers).await
    }

    async fn wait_for_blocked_tier_operation_leases_for_tiers(
        handle: &Arc<RwLock<Self>>,
        target_tiers: &HashSet<String>,
    ) -> std::result::Result<(), AdminError> {
        let generations = {
            let manager = handle.read().await;
            let Some(runtime) = registered_tier_driver_runtime(&manager) else {
                return Ok(());
            };
            let runtime = lock_unpoisoned(&runtime);
            target_tiers
                .iter()
                .filter_map(|tier_name| runtime.generations.get(tier_name).cloned())
                .collect::<Vec<_>>()
        };
        let drain = async {
            for generation in generations {
                generation.wait_for_no_active_leases().await;
            }
        };
        if tokio::time::timeout(TIER_OPERATION_DRAIN_TIMEOUT, drain).await.is_err() {
            let mut err = ERR_TIER_BACKEND_IN_USE.clone();
            err.message = "Timed out waiting for in-flight remote tier operations before reference proof".to_string();
            return Err(err);
        }
        Ok(())
    }

    pub(crate) async fn clear_prepared_mutation_intent_block(
        handle: &Arc<RwLock<Self>>,
        mutation_id: uuid::Uuid,
    ) -> std::result::Result<(), AdminError> {
        let manager = handle.read().await;
        let Some(runtime) = registered_tier_driver_runtime(&manager) else {
            return Ok(());
        };
        let mut runtime = lock_unpoisoned(&runtime);
        let changed = runtime
            .prepared_mutation_blocks
            .values()
            .any(|blocked_mutation_id| *blocked_mutation_id == mutation_id);
        if !changed {
            return Ok(());
        }
        runtime.mutation_blocks_revision = runtime.mutation_blocks_revision.checked_add(1).ok_or_else(|| {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier mutation block revision exhausted".to_string();
            err
        })?;
        runtime
            .prepared_mutation_blocks
            .retain(|_, blocked_mutation_id| *blocked_mutation_id != mutation_id);
        Ok(())
    }

    async fn clear_committed_mutation_intent_block(
        handle: &Arc<RwLock<Self>>,
        mutation_id: uuid::Uuid,
    ) -> std::result::Result<(), AdminError> {
        let manager = handle.read().await;
        let Some(runtime) = registered_tier_driver_runtime(&manager) else {
            return Ok(());
        };
        let mut runtime = lock_unpoisoned(&runtime);
        let changed = runtime
            .committed_mutation_blocks
            .values()
            .any(|mutation_ids| mutation_ids.contains(&mutation_id));
        if !changed {
            return Ok(());
        }
        runtime.mutation_blocks_revision = runtime.mutation_blocks_revision.checked_add(1).ok_or_else(|| {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier mutation block revision exhausted".to_string();
            err
        })?;
        runtime.committed_mutation_blocks.retain(|_, mutation_ids| {
            mutation_ids.remove(&mutation_id);
            !mutation_ids.is_empty()
        });
        Ok(())
    }

    pub(crate) async fn promote_prepared_mutation_intent_block(
        handle: &Arc<RwLock<Self>>,
        mutation_id: uuid::Uuid,
    ) -> std::result::Result<(), AdminError> {
        let manager = handle.read().await;
        let runtime = tier_driver_runtime(handle, &manager);
        let mut runtime = lock_unpoisoned(&runtime);
        let tiers = runtime
            .prepared_mutation_blocks
            .iter()
            .filter(|(_, blocked_mutation_id)| **blocked_mutation_id == mutation_id)
            .map(|(tier_name, _)| tier_name.clone())
            .collect::<Vec<_>>();
        if tiers.is_empty() {
            runtime.mutation_refresh.notify_one();
            return Ok(());
        }
        let next_revision = runtime.mutation_blocks_revision.checked_add(1).ok_or_else(|| {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier mutation block revision exhausted".to_string();
            err
        })?;
        for tier_name in tiers {
            runtime.prepared_mutation_blocks.remove(&tier_name);
            runtime
                .committed_mutation_blocks
                .entry(tier_name)
                .or_default()
                .insert(mutation_id);
        }
        runtime.mutation_blocks_revision = next_revision;
        runtime.mutation_refresh.notify_one();
        Ok(())
    }

    pub(crate) async fn apply_committed_mutation_intent_block(
        handle: &Arc<RwLock<Self>>,
        intent: &TierMutationIntent,
    ) -> std::result::Result<(), AdminError> {
        if intent.state != TierMutationIntentState::Committed {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier committed mutation block has a non-committed intent".to_string();
            return Err(err);
        }
        let manager = handle.read().await;
        let runtime = tier_driver_runtime(handle, &manager);
        let mut runtime = lock_unpoisoned(&runtime);
        let has_prepared_block = runtime
            .prepared_mutation_blocks
            .values()
            .any(|blocked_mutation_id| *blocked_mutation_id == intent.mutation_id);
        let already_settled = !has_prepared_block && runtime.settled_committed_mutations.contains_key(&intent.mutation_id);
        let already_converged = already_settled
            || (!has_prepared_block
                && intent
                    .committed_config_etag
                    .as_deref()
                    .filter(|etag| !etag.trim().is_empty())
                    .is_some_and(|etag| runtime.last_published_config_etag.as_deref() == Some(etag))
                && tier_config_candidate_digest(&manager).is_ok_and(|digest| digest == intent.candidate_digest));
        if already_converged {
            runtime
                .settled_committed_mutations
                .insert(intent.mutation_id, intent.expires_at_unix_nanos);
            return Ok(());
        }
        let mutation_refresh = runtime.mutation_refresh.clone();
        let changed = has_prepared_block
            || intent.affected_targets.iter().any(|target| {
                !runtime
                    .committed_mutation_blocks
                    .get(&target.tier_name)
                    .is_some_and(|mutation_ids| mutation_ids.contains(&intent.mutation_id))
            });
        if !changed {
            drop(runtime);
            drop(manager);
            mutation_refresh.notify_one();
            return Ok(());
        }
        let next_revision = runtime.mutation_blocks_revision.checked_add(1).ok_or_else(|| {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier mutation block revision exhausted".to_string();
            err
        })?;
        runtime
            .prepared_mutation_blocks
            .retain(|_, blocked_mutation_id| *blocked_mutation_id != intent.mutation_id);
        for target in &intent.affected_targets {
            runtime
                .committed_mutation_blocks
                .entry(target.tier_name.clone())
                .or_default()
                .insert(intent.mutation_id);
        }
        runtime.mutation_blocks_revision = next_revision;
        drop(runtime);
        drop(manager);
        mutation_refresh.notify_one();
        Ok(())
    }

    fn collect_prepared_mutation_intent_block(
        prepared_mutation_blocks: &mut HashMap<String, uuid::Uuid>,
        intent: &TierMutationIntent,
    ) -> std::result::Result<(), AdminError> {
        if intent.state != TierMutationIntentState::Prepared {
            return Ok(());
        }
        for target in &intent.affected_targets {
            match prepared_mutation_blocks.entry(target.tier_name.clone()) {
                Entry::Vacant(entry) => {
                    entry.insert(intent.mutation_id);
                }
                Entry::Occupied(entry) if *entry.get() == intent.mutation_id => {}
                Entry::Occupied(_) => {
                    let mut err = ERR_TIER_BACKEND_IN_USE.clone();
                    err.message = format!("Remote tier {} already has another prepared mutation", target.tier_name);
                    return Err(err);
                }
            }
        }
        Ok(())
    }

    fn collect_committed_mutation_intent_blocks(
        committed_mutation_blocks: &mut HashMap<String, HashSet<uuid::Uuid>>,
        intent: &TierMutationIntent,
    ) {
        if intent.state != TierMutationIntentState::Committed {
            return;
        }
        for target in &intent.affected_targets {
            committed_mutation_blocks
                .entry(target.tier_name.clone())
                .or_default()
                .insert(intent.mutation_id);
        }
    }

    /// Per-tier drift tokens are independent of unrelated tier edits. They
    /// cannot replace the full configuration revision for conditional writes.
    pub async fn directory_snapshot(api: Arc<ECStore>, key: Option<&str>) -> io::Result<TierDirectorySnapshot> {
        let deployment = api.id;
        let loaded = load_tier_config_for_recovery(api).await?;
        let mut credential_etags = BTreeMap::new();
        if let Some(key) = key.filter(|key| !key.is_empty()) {
            for tier in loaded.config.tiers.values() {
                let etag = tier_credential_etag(tier, deployment, key.as_bytes())?;
                credential_etags.insert(tier.name.clone(), etag);
            }
        }
        Ok(TierDirectorySnapshot {
            configs: loaded.config.list_tiers(),
            revision: loaded.revision,
            credential_etags,
        })
    }

    /// Return the redacted rows and revision from a single durable read.
    /// Pre-revision configurations remain readable but cannot authorize a write.
    pub async fn list_with_revision(api: Arc<ECStore>) -> io::Result<(Vec<TierConfig>, Option<[u8; 32]>)> {
        let loaded = load_tier_config_for_recovery(api).await?;
        Ok((loaded.config.list_tiers(), loaded.revision))
    }

    /// Exercise the same name, destination and credential checks as an add,
    /// without publishing the candidate or claiming a mutation.
    pub async fn validate_add(api: Arc<ECStore>, config: TierConfig) -> std::result::Result<TierConfig, TierConfigUpdateError> {
        Self::validate_add_with_force(api, config, false).await
    }

    /// Validate exactly the same remote-prefix policy used by add_and_save.
    pub async fn validate_add_with_force(
        api: Arc<ECStore>,
        config: TierConfig,
        force: bool,
    ) -> std::result::Result<TierConfig, TierConfigUpdateError> {
        let mutation = TierCandidateMutation::add(config, force).map_err(TierConfigUpdateError::Mutation)?;
        let (current, version) = load_tier_config_for_update(api).await.map_err(TierConfigUpdateError::Load)?;
        let prepared = Self::prevalidate_candidate_owned(current, version, mutation).await?;
        prepared
            .explicit_tier_name
            .as_ref()
            .and_then(|name| prepared.candidate.tiers.get(name))
            .cloned()
            .ok_or_else(|| TierConfigUpdateError::Mutation(ERR_TIER_NOT_FOUND.clone()))
    }

    pub async fn edit_if_current(
        handle: &Arc<RwLock<Self>>,
        api: Arc<ECStore>,
        tier_name: &str,
        credentials: TierCreds,
        revision: [u8; 32],
    ) -> std::result::Result<(), TierConfigUpdateError> {
        let mutation = TierCandidateMutation::Edit(tier_name.to_owned(), credentials);
        Self::update_candidate_if_current(handle, api, mutation, Some(revision)).await
    }

    /// Remove only named backends as one candidate. The existing reference,
    /// lease and peer proofs are mandatory for every affected target.
    pub async fn remove_if_current(
        handle: &Arc<RwLock<Self>>,
        api: Arc<ECStore>,
        names: Vec<String>,
        revision: [u8; 32],
    ) -> std::result::Result<(), TierConfigUpdateError> {
        let mutation = match names.as_slice() {
            [name] => TierCandidateMutation::Remove(name.clone(), false),
            _ => TierCandidateMutation::RemoveSelected(names),
        };
        Self::update_candidate_if_current(handle, api, mutation, Some(revision)).await
    }

    pub async fn add_and_save(
        handle: &Arc<RwLock<Self>>,
        api: Arc<ECStore>,
        tier_config: TierConfig,
        force: bool,
    ) -> std::result::Result<(), TierConfigUpdateError> {
        let mutation = TierCandidateMutation::add(tier_config, force).map_err(TierConfigUpdateError::Mutation)?;
        Self::update_candidate_with_config_lock(handle, api, mutation).await
    }

    pub async fn edit_and_save(
        handle: &Arc<RwLock<Self>>,
        api: Arc<ECStore>,
        tier_name: &str,
        credentials: TierCreds,
    ) -> std::result::Result<(), TierConfigUpdateError> {
        Self::update_candidate_with_config_lock(handle, api, TierCandidateMutation::Edit(tier_name.to_string(), credentials))
            .await
    }

    #[cfg(test)]
    async fn edit_and_save_with<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
        tier_name: &str,
        credentials: TierCreds,
    ) -> std::result::Result<(), TierConfigUpdateError>
    where
        S: TierReferenceProofStore + 'static,
    {
        let update = Self::admin_update_lock(handle).await;
        let (candidate, version) = load_tier_config_for_update(api.clone())
            .await
            .map_err(TierConfigUpdateError::Load)?;
        Self::update_candidate_owned(
            handle,
            api,
            candidate,
            version,
            TierCandidateMutation::Edit(tier_name.to_string(), credentials),
            update,
            None,
        )
        .await
    }

    /// Inspect local deletion blockers without remote probes, fences, or writes.
    /// A complete response is advisory; removal always performs a fresh proof.
    pub async fn deletion_check(
        handle: &Arc<RwLock<Self>>,
        api: Arc<ECStore>,
        tier_name: &str,
    ) -> std::result::Result<TierDeletionCheck, AdminError> {
        Self::deletion_check_with(handle, api, tier_name, Instant::now() + TIER_DELETION_CHECK_TIMEOUT).await
    }

    /// Attach an optional cleanup proof without extending the diagnostic deadline.
    /// Only the v5 diagnostic needs a stable mutation identity.
    pub async fn deletion_check_with_cleanup(
        handle: &Arc<RwLock<Self>>,
        api: Arc<ECStore>,
        tier_name: &str,
    ) -> std::result::Result<(TierDeletionCheck, Option<TierProofStatus>), AdminError> {
        let deadline = Instant::now() + TIER_DELETION_CHECK_TIMEOUT;
        let check = Self::deletion_check_with(handle, api.clone(), tier_name, deadline).await?;
        if !check
            .reasons
            .iter()
            .any(|reason| reason.kind == TierDeletionReasonKind::CleanupPending)
        {
            return Ok((check, None));
        }
        let proof = timeout_at(deadline, async {
            let loaded = load_tier_config_for_recovery(api.clone()).await.ok()?;
            let target = loaded.cleanup_target(tier_name)?;
            let status = ProofControl::find_cleanup(api.clone(), target).await?;
            // A concurrent rewrite, even with identical credentials and destination,
            // invalidates the hint. Retry performs its own check under a tier lease.
            load_matching_tier_config(api, Some(target.revision)).await.ok()?;
            let manager = handle.read().await;
            (tier_backend_identity(manager.tiers.get(tier_name)?).ok()? == target.backend).then_some(status)
        })
        .await
        .ok()
        .flatten();
        Ok((check, proof))
    }

    async fn deletion_check_with<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
        tier_name: &str,
        deadline: Instant,
    ) -> std::result::Result<TierDeletionCheck, AdminError>
    where
        S: TierReferenceProofStore + 'static,
    {
        let exists = match timeout_at(deadline, handle.read()).await {
            Ok(manager) => manager.tiers.contains_key(tier_name),
            Err(err) => return Ok(TierDeletionCheck::from_evidence(tier_name, Err(Error::other(err)))),
        };
        if !exists {
            return Err(ERR_TIER_NOT_FOUND.clone());
        }
        let cancellation = tokio_util::sync::CancellationToken::new();
        let _cancel_on_drop = cancellation.clone().drop_guard();
        let evidence = tier_deletion_check_references(api, tier_name, &cancellation, deadline).await;
        cancellation.cancel();
        let evidence = if Instant::now() >= deadline {
            Err(Error::other("tier deletion check deadline elapsed"))
        } else {
            evidence
        };
        Ok(TierDeletionCheck::from_evidence(tier_name, evidence))
    }

    pub async fn remove_and_save(
        handle: &Arc<RwLock<Self>>,
        api: Arc<ECStore>,
        tier_name: &str,
        force: bool,
    ) -> std::result::Result<(), TierConfigUpdateError> {
        Self::update_candidate_with_config_lock(handle, api, TierCandidateMutation::Remove(tier_name.to_string(), force)).await
    }

    #[allow(dead_code, reason = "reached only through #[cfg(test)] helpers in this file (backlog#1823)")]
    async fn remove_and_save_with<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
        tier_name: &str,
        force: bool,
    ) -> std::result::Result<(), TierConfigUpdateError>
    where
        S: TierReferenceProofStore + 'static,
    {
        let update = Self::admin_update_lock(handle).await;
        let (candidate, version) = load_tier_config_for_update(api.clone())
            .await
            .map_err(TierConfigUpdateError::Load)?;
        Self::update_candidate_owned(
            handle,
            api,
            candidate,
            version,
            TierCandidateMutation::Remove(tier_name.to_string(), force),
            update,
            None,
        )
        .await
    }

    pub async fn clear_and_save(
        handle: &Arc<RwLock<Self>>,
        api: Arc<ECStore>,
        force: bool,
    ) -> std::result::Result<(), TierConfigUpdateError> {
        Self::update_candidate_with_config_lock(handle, api, TierCandidateMutation::Clear(force)).await
    }

    #[allow(dead_code, reason = "reached only through #[cfg(test)] helpers in this file (backlog#1823)")]
    async fn clear_and_save_with<S>(
        handle: &Arc<RwLock<Self>>,
        api: Arc<S>,
        force: bool,
    ) -> std::result::Result<(), TierConfigUpdateError>
    where
        S: TierReferenceProofStore + 'static,
    {
        let update = Self::admin_update_lock(handle).await;
        let (candidate, version) = load_tier_config_for_update(api.clone())
            .await
            .map_err(TierConfigUpdateError::Load)?;
        Self::update_candidate_owned(handle, api, candidate, version, TierCandidateMutation::Clear(force), update, None).await
    }

    pub async fn verify_without_manager_lock(handle: &Arc<RwLock<Self>>, tier_name: &str) -> std::result::Result<(), io::Error> {
        let lease = Self::acquire_operation_lease(handle, tier_name)
            .await
            .map_err(io::Error::other)?;
        tokio::spawn(async move {
            let driver: WarmBackendImpl = shared_backend_proxy(lease.inner.driver.clone());
            let result = check_warm_backend(Some(&driver)).await.map_err(io::Error::other);
            drop(lease);
            result
        })
        .await
        .map_err(|_| io::Error::other("remote tier verification task failed"))?
    }

    /// Retry a failed proof against its original destination only. Keep the
    /// identity lease until the cleanup scanner has drained.
    pub async fn retry_failed_cleanup(
        api: Arc<ECStore>,
        tier_name: &str,
        id: uuid::Uuid,
    ) -> std::result::Result<(), TierConfigUpdateError> {
        use crate::bucket::lifecycle::tier_free_version_recovery::{TierCleanupRetryStatus, retry_tier_free_version_cleanup};

        let (record, _) = ProofControl::read(api.clone(), id)
            .await
            .map_err(|err| TierConfigUpdateError::Load(io::Error::other(err)))?
            .ok_or(TierConfigUpdateError::StaleRevision)?;
        let target = record.failed_target(tier_name).ok_or(TierConfigUpdateError::StaleRevision)?;
        let _lease = Self::acquire_operation_lease_for_backend_identity(&api.tier_config_mgr(), tier_name, target.backend)
            .await
            .map_err(TierConfigUpdateError::Mutation)?;
        let loaded = load_tier_config_for_recovery(api.clone())
            .await
            .map_err(TierConfigUpdateError::Load)?;
        if loaded.cleanup_target(tier_name) != Some(target) {
            return Err(TierConfigUpdateError::StaleRevision);
        }
        let report = retry_tier_free_version_cleanup(api, tier_name)
            .await
            .map_err(TierConfigUpdateError::Mutation)?;
        if report.status != TierCleanupRetryStatus::Accepted
            || report.failed != 0
            || report.unreadable_objects != 0
            || report.scan_truncated
        {
            return Err(TierConfigUpdateError::Load(io::Error::other("Tier cleanup scan incomplete")));
        }
        Ok(())
    }

    pub(crate) async fn acquire_operation_lease_for_backend_identity(
        handle: &Arc<RwLock<Self>>,
        tier_name: &str,
        expected: TierDestinationId,
    ) -> std::result::Result<TierOperationLease, AdminError> {
        let lease = Self::acquire_operation_lease(handle, tier_name).await?;
        if lease.backend_identity() != expected {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier backend identity no longer matches the recorded operation".to_string();
            return Err(err);
        }
        Ok(lease)
    }

    #[cfg(test)]
    #[allow(
        dead_code,
        reason = "lease accounting asserted by a bucket_lifecycle_ops test behind `--features test-util` (backlog#1823)"
    )]
    pub(crate) async fn active_operation_lease_count(handle: &Arc<RwLock<Self>>, tier_name: &str) -> usize {
        let manager = handle.read().await;
        let Some(runtime) = registered_tier_driver_runtime(&manager) else {
            return 0;
        };
        lock_unpoisoned(&runtime)
            .generations
            .get(tier_name)
            .map(|generation| generation.active_leases.load(Ordering::Acquire))
            .unwrap_or(0)
    }

    fn replace_driver(&mut self, tier_name: &str, driver: WarmBackendImpl) -> std::result::Result<(), AdminError> {
        let Some(runtime) = registered_tier_driver_runtime(self) else {
            self.driver_cache.insert(tier_name.to_string(), driver);
            return Ok(());
        };
        let config = self.tiers.get(tier_name).ok_or_else(|| ERR_TIER_NOT_FOUND.clone())?;
        let config_fingerprint = tier_config_fingerprint(tier_name, config).map_err(|err| {
            let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
            admin_err.message = err.to_string();
            admin_err
        })?;
        let backend_identity = tier_backend_identity(config).map_err(|err| {
            let mut admin_err = ERR_TIER_INVALID_CONFIG.clone();
            admin_err.message = err.to_string();
            admin_err
        })?;
        let exact_get_delete = tier_exact_get_delete(config);
        let mut runtime_guard = lock_unpoisoned(&runtime);
        let generation = runtime_guard.next_generation.checked_add(1).ok_or_else(|| {
            let mut err = ERR_TIER_INVALID_CONFIG.clone();
            err.message = "Remote tier driver generation exhausted".to_string();
            err
        })?;
        let driver: SharedWarmBackend = Arc::from(driver);
        let entry = Arc::new(TierDriverGeneration {
            tier_name: Arc::from(tier_name),
            tier_config: config.clone_with_credentials(),
            generation,
            config_fingerprint,
            backend_identity,
            exact_get_delete,
            driver: driver.clone(),
            reconciler: tokio::sync::OnceCell::new(),
            accepting: AtomicBool::new(true),
            active_leases: AtomicUsize::new(0),
            drained: tokio::sync::Notify::new(),
        });

        if let Some(previous) = runtime_guard.generations.insert(tier_name.to_string(), entry) {
            previous.accepting.store(false, Ordering::Release);
        }
        runtime_guard.next_generation = generation;
        drop(runtime_guard);
        self.driver_cache.insert(tier_name.to_string(), shared_backend_proxy(driver));
        Ok(())
    }

    #[cfg(any(test, feature = "test-util"))]
    pub(crate) async fn install_test_driver_in(
        handle: &Arc<RwLock<Self>>,
        tier_name: &str,
        driver: WarmBackendImpl,
    ) -> std::result::Result<(), AdminError> {
        let mut manager = handle.write().await;
        // Register the generation runtime before installing the mock so its
        // explicit lack of a network reconciler survives the first lease.
        tier_driver_runtime(handle, &manager);
        manager.install_test_driver(tier_name, driver)
    }

    #[cfg(any(test, feature = "test-util"))]
    pub(crate) fn install_test_driver(
        &mut self,
        tier_name: &str,
        driver: WarmBackendImpl,
    ) -> std::result::Result<(), AdminError> {
        self.replace_driver(tier_name, driver)?;
        if let Some(runtime) = registered_tier_driver_runtime(self)
            && let Some(generation) = lock_unpoisoned(&runtime).generations.get(tier_name).cloned()
        {
            // Test drivers own their candidate inventory; do not reconstruct a
            // real network reconciler from the placeholder test configuration.
            generation.reconciler.set(None).map_err(|_| {
                let mut err = ERR_TIER_INVALID_CONFIG.clone();
                err.message = "Test tier candidate reconciler was already initialized".to_string();
                err
            })?;
        }
        Ok(())
    }

    fn revoke_driver(&mut self, tier_name: &str) -> Option<Arc<TierDriverGeneration>> {
        let generation =
            registered_tier_driver_runtime(self).and_then(|runtime| lock_unpoisoned(&runtime).generations.remove(tier_name));
        if let Some(generation) = generation.as_ref() {
            generation.accepting.store(false, Ordering::Release);
        }
        self.driver_cache.remove(tier_name);
        generation
    }

    fn ensure_generation_is_idle(&self, tier_name: &str) -> std::result::Result<(), AdminError> {
        let Some(runtime) = registered_tier_driver_runtime(self) else {
            return Ok(());
        };
        let runtime = lock_unpoisoned(&runtime);
        let blocked = runtime_blocks_tier(&runtime, tier_name)
            || runtime
                .generations
                .get(tier_name)
                .is_some_and(|generation| generation.active_leases.load(Ordering::Acquire) != 0);
        if blocked {
            return Err(ERR_TIER_BACKEND_IN_USE.clone());
        }
        Ok(())
    }

    fn ensure_generations_are_idle<'a>(
        &self,
        tier_names: impl IntoIterator<Item = &'a String>,
    ) -> std::result::Result<(), AdminError> {
        for tier_name in tier_names {
            self.ensure_generation_is_idle(tier_name)?;
        }
        Ok(())
    }

    fn revoke_all_drivers(&mut self) {
        if let Some(runtime) = registered_tier_driver_runtime(self) {
            let mut runtime = lock_unpoisoned(&runtime);
            for (_, generation) in runtime.generations.drain() {
                generation.accepting.store(false, Ordering::Release);
            }
        }
        self.driver_cache.clear();
    }

    fn retire_all_drivers(&mut self) {
        self.revoke_all_drivers();
    }

    pub async fn reload(&mut self, api: Arc<ECStore>) -> std::result::Result<(), std::io::Error> {
        let config = load_tier_config(api).await?;
        self.publish_legacy_reload(config).await?;
        Ok(())
    }

    pub(crate) async fn publish_legacy_reload(&mut self, config: Self) -> io::Result<()> {
        let changed = changed_tier_names(self, &config);
        let replaced_destinations = replaced_tier_destinations(self, &config).map_err(io::Error::other)?;
        if let Some(runtime) = registered_tier_driver_runtime(self) {
            for tier_name in replaced_destinations.keys() {
                if !lock_unpoisoned(&runtime).generations.contains_key(tier_name)
                    && let Some(driver) = self.driver_cache.remove(tier_name)
                {
                    self.replace_driver(tier_name, driver).map_err(io::Error::other)?;
                }
            }
            let mut transition = Self::begin_tier_transition_in_runtime(runtime, changed, replaced_destinations, None)
                .map_err(io::Error::other)?;
            transition.wait_for_active_leases().await.map_err(io::Error::other)?;
            transition
                .ensure_replaced_destinations_are_empty()
                .await
                .map_err(io::Error::other)?;
            let runtime = lock_unpoisoned(&transition.runtime);
            if !transition
                .tokens
                .iter()
                .all(|(tier_name, epoch)| runtime.draining.get(tier_name) == Some(epoch))
            {
                return Err(io::Error::other("remote tier replacement ownership was lost before reload publish"));
            }
            if transition
                .tokens
                .iter()
                .any(|(tier_name, _)| runtime_mutation_blocks_tier_transition(&runtime, tier_name, None))
            {
                return Err(io::Error::other("remote tier mutation recovery changed before reload publish"));
            }
            for (tier_name, _) in &transition.tokens {
                self.driver_cache.remove(tier_name);
            }
            self.tiers = config.tiers;
            drop(runtime);
            transition.published = true;
        } else {
            ensure_replaced_destinations_are_empty(&replaced_destinations, &HashMap::new())
                .await
                .map_err(io::Error::other)?;
            self.tiers = config.tiers;
        }
        self.last_refreshed_at = OffsetDateTime::now_utc();
        Ok(())
    }

    fn apply_reloaded_tiers(&mut self, tiers: HashMap<String, TierConfig>) -> std::result::Result<(), AdminError> {
        if registered_tier_driver_runtime(self).is_some_and(|runtime| runtime_has_mutation_block(&lock_unpoisoned(&runtime))) {
            return Err(ERR_TIER_BACKEND_IN_USE.clone());
        }
        let changed_or_removed = self
            .tiers
            .iter()
            .filter_map(|(tier_name, current)| {
                let unchanged = tiers
                    .get(tier_name)
                    .is_some_and(|replacement| tier_configs_match(tier_name, current, replacement));
                (!unchanged).then(|| tier_name.clone())
            })
            .collect::<Vec<_>>();
        self.ensure_generations_are_idle(&changed_or_removed)?;
        for tier_name in &changed_or_removed {
            self.revoke_driver(tier_name);
        }
        self.tiers = tiers;
        Ok(())
    }

    pub async fn rollback_after_failed_save(&mut self, api: Arc<ECStore>) -> io::Result<()> {
        match load_tier_config(api).await {
            Ok(config) => {
                self.apply_reloaded_tiers(config.tiers).map_err(io::Error::other)?;
                Ok(())
            }
            Err(err) => {
                if let Some(runtime) = registered_tier_driver_runtime(self) {
                    let runtime = lock_unpoisoned(&runtime);
                    if runtime_has_mutation_block(&runtime)
                        || runtime
                            .generations
                            .values()
                            .any(|generation| generation.active_leases.load(Ordering::Acquire) != 0)
                    {
                        return Err(io::Error::other(format!(
                            "failed to reload tier configuration for rollback while a tier generation is active: {err}"
                        )));
                    }
                }
                self.retire_all_drivers();
                self.tiers.clear();
                Err(err)
            }
        }
    }

    pub async fn clear_tier(&mut self, force: bool) -> std::result::Result<(), AdminError> {
        if registered_tier_driver_runtime(self).is_some_and(|runtime| runtime_has_mutation_block(&lock_unpoisoned(&runtime))) {
            return Err(ERR_TIER_BACKEND_IN_USE.clone());
        }
        self.ensure_generations_are_idle(self.tiers.keys())?;
        if !force {
            let tier_names = self.tiers.keys().cloned().collect::<Vec<_>>();
            for tier_name in tier_names {
                match self.get_driver(&tier_name).await?.in_use().await {
                    Ok(true) => return Err(ERR_TIER_BACKEND_NOT_EMPTY.clone()),
                    Ok(false) => {}
                    Err(err) => {
                        let mut admin_err = ERR_TIER_PERM_ERR.clone();
                        admin_err.message.push('.');
                        admin_err.message.push_str(&err.to_string());
                        return Err(admin_err);
                    }
                }
            }
        }
        self.tiers.clear();
        self.revoke_all_drivers();
        Ok(())
    }

    #[tracing::instrument(level = "debug", name = "tier_save", skip(self))]
    pub async fn save(&self) -> std::result::Result<(), std::io::Error> {
        let Some(api) = runtime_sources::object_store_handle() else {
            return Err(tier_config_not_initialized_error("save tiering config"));
        };

        self.save_tiering_config(api).await
    }

    pub async fn save_tiering_config<S>(&self, api: Arc<S>) -> std::result::Result<(), std::io::Error>
    where
        S: ObjectIO<
                Error = Error,
                RangeSpec = HTTPRangeSpec,
                HeaderMap = HeaderMap,
                ObjectOptions = ObjectOptions,
                ObjectInfo = ObjectInfo,
                GetObjectReader = GetObjectReader,
                PutObjectReader = PutObjReader,
            >,
    {
        let data = encode_external_tiering_config_blob(self)?;
        let config_file = tier_config_path(TIER_CONFIG_FILE);

        self.save_config(api, &config_file, data).await
    }

    #[allow(dead_code, reason = "reached only through #[cfg(test)] helpers in this file (backlog#1823)")]
    async fn save_tiering_config_if_current<S>(
        &self,
        api: Arc<S>,
        version: Option<&str>,
    ) -> std::result::Result<(), std::io::Error>
    where
        S: ObjectIO<
                Error = Error,
                RangeSpec = HTTPRangeSpec,
                HeaderMap = HeaderMap,
                ObjectOptions = ObjectOptions,
                ObjectInfo = ObjectInfo,
                GetObjectReader = GetObjectReader,
                PutObjectReader = PutObjReader,
            >,
    {
        self.save_tiering_config_if_current_with_info(api, version, ObjectOptions::default())
            .await?;
        Ok(())
    }

    async fn save_tiering_config_if_current_with_info<S>(
        &self,
        api: Arc<S>,
        version: Option<&str>,
        mut options: ObjectOptions,
    ) -> std::result::Result<ObjectInfo, std::io::Error>
    where
        S: ObjectIO<
                Error = Error,
                RangeSpec = HTTPRangeSpec,
                HeaderMap = HeaderMap,
                ObjectOptions = ObjectOptions,
                ObjectInfo = ObjectInfo,
                GetObjectReader = GetObjectReader,
                PutObjectReader = PutObjReader,
            >,
    {
        let data = encode_external_tiering_config_blob(self)?;
        let config_file = tier_config_path(TIER_CONFIG_FILE);
        let http_preconditions = match version {
            Some(etag) => HTTPPreconditions {
                if_match: Some(etag.to_string()),
                ..Default::default()
            },
            None => HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            },
        };

        options.max_parity = true;
        options.http_preconditions = Some(http_preconditions);
        self.save_config_with_opts_info(api, &config_file, data, &options).await
    }

    pub async fn save_config<S>(&self, api: Arc<S>, file: &str, data: Bytes) -> std::result::Result<(), std::io::Error>
    where
        S: ObjectIO<
                Error = Error,
                RangeSpec = HTTPRangeSpec,
                HeaderMap = HeaderMap,
                ObjectOptions = ObjectOptions,
                ObjectInfo = ObjectInfo,
                GetObjectReader = GetObjectReader,
                PutObjectReader = PutObjReader,
            >,
    {
        self.save_config_with_opts(
            api,
            file,
            data,
            &ObjectOptions {
                max_parity: true,
                ..Default::default()
            },
        )
        .await
    }

    pub async fn save_config_with_opts<S>(
        &self,
        api: Arc<S>,
        file: &str,
        data: Bytes,
        opts: &ObjectOptions,
    ) -> std::result::Result<(), std::io::Error>
    where
        S: ObjectIO<
                Error = Error,
                RangeSpec = HTTPRangeSpec,
                HeaderMap = HeaderMap,
                ObjectOptions = ObjectOptions,
                ObjectInfo = ObjectInfo,
                GetObjectReader = GetObjectReader,
                PutObjectReader = PutObjReader,
            >,
    {
        self.save_config_with_opts_info(api, file, data, opts).await?;
        Ok(())
    }

    async fn save_config_with_opts_info<S>(
        &self,
        api: Arc<S>,
        file: &str,
        data: Bytes,
        opts: &ObjectOptions,
    ) -> std::result::Result<ObjectInfo, std::io::Error>
    where
        S: ObjectIO<
                Error = Error,
                RangeSpec = HTTPRangeSpec,
                HeaderMap = HeaderMap,
                ObjectOptions = ObjectOptions,
                ObjectInfo = ObjectInfo,
                GetObjectReader = GetObjectReader,
                PutObjectReader = PutObjReader,
            >,
    {
        debug!("save tier config:{}", file);
        let mut put_data = PutObjReader::from_vec(data.to_vec());
        api.put_object(RUSTFS_META_BUCKET, file, &mut put_data, opts)
            .await
            .map_err(io::Error::other)
    }

    pub async fn refresh_tier_config(&mut self, api: Arc<ECStore>) {
        let r = rand::rng().random_range(0.0..1.0);
        let rand_interval = || Duration::from_secs((r * 60_f64).round() as u64);

        let mut t = interval(TIER_CFG_REFRESH + rand_interval());
        loop {
            select! {
                _ = t.tick() => {
                    if let Err(err) = self.reload(api.clone()).await {
                      info!("{}", err);
                    }
                }
            }
        }
    }

    pub(crate) async fn refresh_tier_config_handle(handle: Arc<RwLock<Self>>, api: Arc<ECStore>) {
        let instance_ctx = api.ctx.clone();
        let shutdown = api.background_cancel_token().unwrap_or_default();
        let weak_api = Arc::downgrade(&api);
        drop(api);

        select! {
            () = shutdown.cancelled() => {}
            () = Self::refresh_tier_config_handle_with_store(handle, || instance_ctx.live_store().or_else(|| weak_api.upgrade())) => {}
        }
    }

    #[allow(dead_code, reason = "used by focused tier refresh tests and non-ECStore generic harnesses")]
    pub(crate) async fn refresh_tier_config_handle_with<S>(handle: Arc<RwLock<Self>>, api: Arc<S>)
    where
        S: EcstoreObjectIO
            + EcstoreObjectOperations
            + TierMutationTopology
            + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
            + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        Self::refresh_tier_config_handle_with_store(handle, || Some(api.clone())).await;
    }

    async fn refresh_tier_config_handle_with_store<S>(handle: Arc<RwLock<Self>>, current_store: impl Fn() -> Option<Arc<S>>)
    where
        S: EcstoreObjectIO
            + EcstoreObjectOperations
            + TierMutationTopology
            + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
            + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        let refresh_config = async {
            // Peer commit notifications let this worker converge sooner than the periodic refresh.
            let mutation_refresh = Self::mutation_refresh_notifier(&handle).await;
            let jitter = Duration::from_secs(rand::rng().random_range(0..=60));
            let mut refresh = delayed_tier_refresh_interval(TIER_CFG_REFRESH + jitter);
            loop {
                select! {
                    _ = refresh.tick() => {
                        let Some(api) = current_store() else {
                            return;
                        };
                        if let Err(err) = Self::reload_handle_with(&handle, api).await {
                            warn!(
                                event = EVENT_TIER_CONFIG_REFRESH,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_TIER,
                                trigger = "periodic",
                                result = "failed",
                                error = ?err,
                                "tier configuration refresh"
                            );
                        }
                    }
                    _ = mutation_refresh.notified() => {
                        Self::reload_after_committed_mutation_with_store(&handle, &current_store).await;
                    }
                }
                refresh.reset();
            }
        };

        // Proof collection must continue while the config worker handles notifications or retries.
        let collect_proofs = async {
            let mut marker = None;
            let mut delay = TIER_PROOF_GC_INTERVAL;
            loop {
                tokio::time::sleep(delay).await;
                let Some(api) = current_store() else {
                    return;
                };
                match super::tier_proof::collect_terminal_proofs(api, marker.clone()).await {
                    Ok(next) => {
                        marker = next;
                        delay = if marker.is_some() {
                            TIER_PROOF_GC_PAGE_DELAY
                        } else {
                            TIER_PROOF_GC_INTERVAL
                        };
                    }
                    Err(err) => {
                        warn!(
                            event = EVENT_TIER_CONFIG_REFRESH,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_TIER,
                            trigger = "proof_status_retention",
                            result = "failed",
                            error = ?err,
                            "tier proof status retention"
                        );
                        delay = TIER_PROOF_GC_INTERVAL;
                    }
                }
            }
        };

        select! {
            () = refresh_config => {}
            () = collect_proofs => {}
        }
    }

    #[cfg(test)]
    async fn reload_after_committed_mutation<S>(handle: &Arc<RwLock<Self>>, api: Arc<S>)
    where
        S: EcstoreObjectIO
            + EcstoreObjectOperations
            + TierMutationTopology
            + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
            + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        Self::reload_after_committed_mutation_with_store(handle, &|| Some(api.clone())).await;
    }

    async fn reload_after_committed_mutation_with_store<S>(
        handle: &Arc<RwLock<Self>>,
        current_store: &impl Fn() -> Option<Arc<S>>,
    ) where
        S: EcstoreObjectIO
            + EcstoreObjectOperations
            + TierMutationTopology
            + NamespaceLocking<Error = Error, NamespaceLock = rustfs_lock::NamespaceLockWrapper>
            + ListOperations<Error = Error, ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>>,
    {
        // 'retry_with_backoff' is finite; this path must continue until the
        // durable committed fence is gone, while bounding the retry delay.
        let mut retry_attempt = 0_u32;
        loop {
            let Some(api) = current_store() else {
                return;
            };
            match Self::reload_handle_outcome(handle, api.clone()).await {
                Ok(TierReloadOutcome::Converged) => return,
                Ok(TierReloadOutcome::RecoveryDeferred) => {
                    drop(api);
                    tokio::time::sleep(tier_mutation_refresh_retry_delay(retry_attempt)).await;
                    retry_attempt = retry_attempt.saturating_add(1);
                }
                Err(err) => {
                    let has_runtime_fence = Self::has_committed_mutation_block(handle).await;
                    let has_cleanup =
                        Self::terminal_mutation_cleanup_requires_retry(Self::has_retryable_terminal_mutation_cleanup(api).await);
                    if !has_runtime_fence && !has_cleanup {
                        warn!(
                            event = EVENT_TIER_CONFIG_REFRESH,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_TIER,
                            trigger = "committed_mutation",
                            result = "failed_without_retryable_state",
                            error = ?err,
                            "tier configuration refresh"
                        );
                        return;
                    }

                    let delay = tier_mutation_refresh_retry_delay(retry_attempt);
                    let attempt = retry_attempt.saturating_add(1);
                    if attempt == 1 {
                        warn!(
                            event = EVENT_TIER_CONFIG_REFRESH,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_TIER,
                            trigger = "committed_mutation",
                            result = "retrying",
                            retry_attempt = attempt,
                            retry_delay_ms = delay.as_millis(),
                            error = ?err,
                            "tier configuration refresh"
                        );
                    } else if attempt.is_power_of_two() {
                        debug!(
                            event = EVENT_TIER_CONFIG_REFRESH,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_TIER,
                            trigger = "committed_mutation",
                            result = "retrying",
                            retry_attempt = attempt,
                            retry_delay_ms = delay.as_millis(),
                            error = ?err,
                            "tier configuration refresh"
                        );
                    }
                    tokio::time::sleep(delay).await;
                    let Some(api) = current_store() else {
                        return;
                    };
                    let has_runtime_fence = Self::has_committed_mutation_block(handle).await;
                    let has_cleanup =
                        Self::terminal_mutation_cleanup_requires_retry(Self::has_retryable_terminal_mutation_cleanup(api).await);
                    if !has_runtime_fence && !has_cleanup {
                        return;
                    }
                    retry_attempt = retry_attempt.saturating_add(1);
                }
            }
        }
    }

    pub async fn init(&mut self, api: Arc<ECStore>) -> Result<()> {
        self.reload(api).await?;
        //if globalIsDistErasure {
        //    self.refresh_tier_config(api).await;
        //}
        Ok(())
    }
}

async fn new_and_save_tiering_config<S>(api: Arc<S>) -> Result<TierConfigMgr>
where
    S: EcstoreObjectIO,
{
    let mut cfg = TierConfigMgr {
        driver_cache: HashMap::new(),
        tiers: HashMap::new(),
        last_refreshed_at: OffsetDateTime::now_utc(),
    };
    //lookup_configs(&mut cfg, api.clone()).await;
    cfg.save_tiering_config(api).await?;

    Ok(cfg)
}

#[tracing::instrument(level = "debug", name = "load_tier_config", skip(api))]
async fn load_tier_config<S>(api: Arc<S>) -> std::result::Result<TierConfigMgr, std::io::Error>
where
    S: EcstoreObjectIO,
{
    let config_file = tier_config_path(TIER_CONFIG_FILE);
    match read_config(api.clone(), config_file.as_str()).await {
        Ok(data) => decode_tiering_config_blob(&data),
        Err(err) if is_err_config_not_found(&err) => {
            let legacy_file = tier_config_path(TIER_CONFIG_LEGACY_FILE);
            match read_config(api.clone(), legacy_file.as_str()).await {
                Ok(data) => {
                    let cfg = TierConfigMgr::unmarshal(&data)?;
                    let normalized = encode_external_tiering_config_blob(&cfg)?;
                    let mut put_data = PutObjReader::from_vec(normalized.to_vec());
                    let _ = api
                        .put_object(
                            RUSTFS_META_BUCKET,
                            &config_file,
                            &mut put_data,
                            &ObjectOptions {
                                max_parity: true,
                                ..Default::default()
                            },
                        )
                        .await;
                    Ok(cfg)
                }
                Err(legacy_err) if is_err_config_not_found(&legacy_err) => {
                    warn!("config not found, start to init");
                    if runtime_sources::first_cluster_node_is_local().await {
                        new_and_save_tiering_config(api).await.map_err(io::Error::other)
                    } else {
                        Ok(TierConfigMgr {
                            driver_cache: HashMap::new(),
                            tiers: HashMap::new(),
                            last_refreshed_at: OffsetDateTime::now_utc(),
                        })
                    }
                }
                Err(legacy_err) => Err(io::Error::other(legacy_err)),
            }
        }
        Err(err) => {
            error!("read config err {:?}", &err);
            Err(io::Error::other(err))
        }
    }
}

struct LoadedTierConfigForRecovery {
    config: TierConfigMgr,
    etag: Option<String>,
    revision: Option<[u8; 32]>,
    persisted_digest: Option<TierMutationDigest>,
}

impl LoadedTierConfigForRecovery {
    fn cleanup_target<'a>(&'a self, tier: &'a str) -> Option<CleanupTarget<'a>> {
        Some(CleanupTarget {
            tier,
            etag: self.etag.as_deref()?,
            revision: self.revision?,
            backend: tier_backend_identity(self.config.tiers.get(tier)?).ok()?,
        })
    }
}

// The persisted ETag alone can repeat after deletion and re-creation. Tie
// conditional admin writes to the same write observed by the list request.
fn tier_write_revision(etag: &str, time: OffsetDateTime) -> [u8; 32] {
    Sha256::new()
        .chain_update(b"tier-config-v1")
        .chain_update(time.unix_timestamp_nanos().to_be_bytes())
        .chain_update(etag.as_bytes())
        .finalize()
        .into()
}

async fn load_matching_tier_config<S: EcstoreObjectIO>(
    api: Arc<S>,
    expected: Option<[u8; 32]>,
) -> std::result::Result<LoadedTierConfigForRecovery, TierConfigUpdateError> {
    let loaded = load_tier_config_for_recovery(api)
        .await
        .map_err(TierConfigUpdateError::Load)?;
    if expected.is_some() && loaded.revision != expected {
        return Err(TierConfigUpdateError::StaleRevision);
    }
    Ok(loaded)
}

fn loaded_tier_config_matches_candidate_digest(
    loaded: &LoadedTierConfigForRecovery,
    candidate_digest: TierMutationDigest,
) -> io::Result<bool> {
    if loaded.persisted_digest == Some(candidate_digest) {
        return Ok(true);
    }
    Ok(tier_config_candidate_digest(&loaded.config)? == candidate_digest)
}

async fn load_tier_config_for_update<S>(api: Arc<S>) -> std::result::Result<(TierConfigMgr, Option<String>), std::io::Error>
where
    S: EcstoreObjectIO,
{
    let loaded = load_tier_config_for_recovery(api).await?;
    Ok((loaded.config, loaded.etag))
}

async fn load_tier_config_for_recovery<S>(api: Arc<S>) -> std::result::Result<LoadedTierConfigForRecovery, std::io::Error>
where
    S: EcstoreObjectIO,
{
    let config_file = tier_config_path(TIER_CONFIG_FILE);
    match read_config_with_metadata(api.clone(), &config_file, &ObjectOptions::default()).await {
        Ok((data, object_info)) => {
            let etag = object_info
                .etag
                .filter(|etag| !etag.trim().is_empty())
                .ok_or_else(|| io::Error::other("tier configuration object is missing an ETag"))?;
            Ok(LoadedTierConfigForRecovery {
                config: decode_tiering_config_blob(&data)?,
                revision: object_info.mod_time.map(|time| tier_write_revision(&etag, time)),
                etag: Some(etag),
                persisted_digest: Some(tier_config_digest(&data)),
            })
        }
        Err(err) if is_err_config_not_found(&err) => {
            let legacy_file = tier_config_path(TIER_CONFIG_LEGACY_FILE);
            match read_config(api, &legacy_file).await {
                Ok(data) => Ok(LoadedTierConfigForRecovery {
                    config: TierConfigMgr::unmarshal(&data)?,
                    etag: None,
                    revision: None,
                    persisted_digest: Some(tier_config_digest(&data)),
                }),
                Err(legacy_err) if is_err_config_not_found(&legacy_err) => Ok(LoadedTierConfigForRecovery {
                    config: TierConfigMgr {
                        driver_cache: HashMap::new(),
                        tiers: HashMap::new(),
                        last_refreshed_at: OffsetDateTime::now_utc(),
                    },
                    etag: None,
                    revision: None,
                    persisted_digest: None,
                }),
                Err(legacy_err) => Err(io::Error::other(legacy_err)),
            }
        }
        Err(err) => Err(io::Error::other(err)),
    }
}

pub(crate) async fn tier_config_etag_matches<S>(api: Arc<S>, expected: &str) -> io::Result<bool>
where
    S: EcstoreObjectIO,
{
    let (_, etag) = load_tier_config_for_update(api).await?;
    Ok(etag.as_deref() == Some(expected))
}

pub(crate) async fn tier_config_abort_matches<S>(api: Arc<S>, intent: &TierMutationIntent) -> io::Result<bool>
where
    S: EcstoreObjectIO,
{
    let loaded = load_tier_config_for_recovery(api).await?;
    if let Some(old_config_etag) = intent.old_config_etag.as_deref() {
        return Ok(loaded.etag.as_deref() == Some(old_config_etag));
    }
    Ok(!loaded_tier_config_matches_candidate_digest(&loaded, intent.candidate_digest)?)
}

pub(crate) async fn tier_config_commit_matches<S>(
    api: Arc<S>,
    expected_etag: &str,
    candidate_digest: TierMutationDigest,
) -> io::Result<bool>
where
    S: EcstoreObjectIO,
{
    let loaded = load_tier_config_for_recovery(api).await?;
    if loaded.etag.as_deref() != Some(expected_etag) {
        return Ok(false);
    }
    loaded_tier_config_matches_candidate_digest(&loaded, candidate_digest)
}

async fn read_tier_config_from_bucket<S>(
    api: Arc<S>,
    bucket: &str,
    path: &str,
    opts: &ObjectOptions,
) -> io::Result<Option<Vec<u8>>>
where
    S: EcstoreObjectIO,
{
    let mut rd = match api.get_object_reader(bucket, path, None, HeaderMap::new(), opts).await {
        Ok(v) => v,
        Err(err) if is_err_config_not_found(&err) => return Ok(None),
        Err(err) => return Err(io::Error::other(err)),
    };
    let data = rd.read_all().await.map_err(io::Error::other)?;
    if data.is_empty() {
        return Ok(None);
    }
    Ok(Some(data))
}

async fn write_tier_config_to_rustfs<S>(api: Arc<S>, path: &str, data: Bytes) -> io::Result<()>
where
    S: EcstoreObjectIO,
{
    let mut put_data = PutObjReader::from_vec(data.to_vec());
    api.put_object(
        RUSTFS_META_BUCKET,
        path,
        &mut put_data,
        &ObjectOptions {
            max_parity: true,
            ..Default::default()
        },
    )
    .await
    .map_err(io::Error::other)?;
    Ok(())
}

pub async fn try_migrate_tiering_config<S>(api: Arc<S>)
where
    S: ObjectIO<
            Error = Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + ObjectOperations<
            Error = Error,
            ObjectInfo = ObjectInfo,
            ObjectOptions = ObjectOptions,
            FileInfo = FileInfo,
            ObjectToDelete = ObjectToDelete,
            DeletedObject = DeletedObject,
        >,
{
    async move {
        let target_path = tier_config_path(TIER_CONFIG_FILE);
        if api
            .get_object_info(
                RUSTFS_META_BUCKET,
                &target_path,
                &ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .is_ok()
        {
            debug!("tier config already exists in RustFS metadata bucket, skip migration");
            return;
        }

        let opts = ObjectOptions {
            max_parity: true,
            no_lock: true,
            ..Default::default()
        };

        let legacy_path = tier_config_path(TIER_CONFIG_LEGACY_FILE);
        match read_tier_config_from_bucket(api.clone(), RUSTFS_META_BUCKET, &legacy_path, &opts).await {
            Ok(Some(data)) => match TierConfigMgr::unmarshal(&data)
                .and_then(|cfg| encode_external_tiering_config_blob(&cfg).map_err(io::Error::other))
            {
                Ok(out) => {
                    if write_tier_config_to_rustfs(api.clone(), &target_path, out).await.is_ok() {
                        info!("Migrated tier config from legacy RustFS metadata format");
                        return;
                    }
                }
                Err(err) => debug!(
                    bucket = RUSTFS_META_BUCKET,
                    path = %legacy_path,
                    error = %err,
                    "Skipping incompatible legacy tier config migration"
                ),
            },
            Ok(None) => {}
            Err(err) => debug!(
                bucket = RUSTFS_META_BUCKET,
                path = %legacy_path,
                error = %err,
                "Skipping legacy tier config migration after read failure"
            ),
        }

        match read_tier_config_from_bucket(api.clone(), MIGRATING_META_BUCKET, &target_path, &opts).await {
            Ok(Some(data)) => match decode_tiering_config_blob(&data).and_then(|cfg| encode_external_tiering_config_blob(&cfg)) {
                Ok(out) => {
                    if write_tier_config_to_rustfs(api.clone(), &target_path, out).await.is_ok() {
                        info!("Migrated compatible tier config from migrating metadata bucket");
                    }
                }
                Err(err) => debug!(
                    bucket = MIGRATING_META_BUCKET,
                    path = %target_path,
                    error = %err,
                    "Skipping incompatible migrating tier config"
                ),
            },
            Ok(None) => {}
            Err(err) => debug!(
                bucket = MIGRATING_META_BUCKET,
                path = %target_path,
                error = %err,
                "Skipping migrating tier config after read failure"
            ),
        }
    }
    .boxed()
    .await
}

pub fn is_err_config_not_found(err: &StorageError) -> bool {
    matches!(err, StorageError::ObjectNotFound(_, _) | StorageError::BucketNotFound(_)) || err == &StorageError::ConfigNotFound
}

fn tier_config_not_initialized_error(operation: &str) -> std::io::Error {
    std::io::Error::other(format!("failed to {operation}: object layer not initialized"))
}

#[cfg(test)]
#[path = "tier_tests.rs"]
mod tests;
