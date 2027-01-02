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

use crate::admin::auth::authorize_admin_envelope;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    app_context_from_envelope, current_deployment_id, current_iam_handle, current_object_store_handle, current_oidc_config_query,
    current_region, current_replication_pool_handle, current_replication_stats_handle, current_server_config,
    current_token_signing_key, object_store_from_envelope,
};
use crate::admin::storage_api::bucket::metadata::{
    BUCKET_CORS_CONFIG, BUCKET_LIFECYCLE_CONFIG, BUCKET_POLICY_CONFIG, BUCKET_QUOTA_CONFIG_FILE, BUCKET_REPLICATION_CONFIG,
    BUCKET_SSECONFIG, BUCKET_TAGGING_CONFIG, BUCKET_TARGETS_FILE, BUCKET_VERSIONING_CONFIG, OBJECT_LOCK_CONFIG,
};
use crate::admin::storage_api::bucket::metadata_sys;
use crate::admin::storage_api::bucket::quota::BucketQuota;
use crate::admin::storage_api::bucket::replication;
use crate::admin::storage_api::bucket::replication::{
    OperatorRuleContract, assign_site_replication_rule_priorities, merge_incoming_replication_config,
    replication_target_arn_deployment_id, site_replication_rule_deployment_id,
};
use crate::admin::storage_api::bucket::target::{BucketTarget, BucketTargetType, BucketTargets};
use crate::admin::storage_api::bucket::utils::{deserialize, serialize};
use crate::admin::storage_api::bucket::{
    AdminObjectLockConfigExt as _, AdminReplicationConfigExt as _, AdminVersioningConfigExt as _,
};
use crate::admin::storage_api::bucket_target_sys::BucketTargetSys;
use crate::admin::storage_api::contract::bucket::{
    BucketOperations, BucketOptions, DeleteBucketOptions, MakeBucketOptions, SRBucketDeleteOp,
};
use crate::admin::storage_api::error::{Error as StorageError, is_err_bucket_not_found};
use crate::admin::utils::{owned_empty_response, owned_json_response, read_compatible_admin_body};
use crate::error::ApiError;
use crate::server::ADMIN_PREFIX;
use crate::site_replication::identity::{
    canonical_endpoint, deployment_id_for_endpoint, is_https_endpoint, mark_unknown_peer_sync_enabled, same_identity_endpoint,
    site_identity_key,
};
use crate::storage::storage_api::{lock_bucket_targets_metadata, with_config_object_write_lock};
use crate::storage_api::site_replication::{format_lifecycle_date, parse_lifecycle_date};
use base64_simd::URL_SAFE_NO_PAD;
use futures::{FutureExt as _, future::BoxFuture};
use http::{HeaderMap, Uri, header::CONTENT_LENGTH};
use http_body_util::BodyExt;
use hyper::{Method, StatusCode};
use matchit::Params;
use rustfs_config::{DEFAULT_DELIMITER, MAX_ADMIN_REQUEST_BODY_SIZE};
use rustfs_gateway_types::dto::Status;
use rustfs_gateway_types::persistence::{
    PersistedObjectLockConfiguration as ObjectLockConfiguration, PersistedVersioningConfiguration as VersioningConfiguration,
};
use rustfs_gateway_types::persistence::{PersistedReplicationConfiguration, PersistedReplicationRule};
use rustfs_iam::error::is_err_no_such_service_account;
use rustfs_iam::federation::OIDC_VIRTUAL_PARENT_CLAIM;
use rustfs_iam::store::{MappedPolicy, UserType, mapping_rank, object::ObjectStore, sr_wire_user_type, user_type_from_sr_wire};
use rustfs_iam::sys::{
    IamSys, NewServiceAccountOpts, SITE_REPLICATOR_SERVICE_ACCOUNT, UpdateServiceAccountOpts, get_claims_from_token_with_secret,
};
use rustfs_madmin::{
    BucketBandwidth, GroupStatus, IDPSettings, InProgressMetric, InQueueMetric, LDAPConfigSettings, LDAPSettings,
    OpenIDProviderSettings, OpenIDSettings, PeerInfo, PeerSite, QStat, RStat, ReplProxyMetric, ReplicateAddStatus,
    ReplicateEditStatus, ReplicateRemoveStatus, ResyncBucketStatus, SITE_REPL_API_VERSION, SR_IAM_ITEM_STS_ACC,
    SR_IAM_ITEM_STS_ACC_LEGACY, SRBucketInfo, SRBucketMeta, SRBucketStatsSummary, SRGroupInfo, SRGroupStatsSummary, SRIAMItem,
    SRIAMUser, SRILMExpiryStatsSummary, SRInfo, SRMetric, SRMetricsSummary, SRPeerError, SRPeerJoinReq, SRPendingOperation,
    SRPolicyMapping, SRPolicyStatsSummary, SRRemoveReq, SRResyncOpStatus, SRSTSCredential, SRSiteSummary, SRStateEditReq,
    SRStateInfo, SRStatusInfo, SRSvcAccChange, SRSvcAccCreate, SRUserStatsSummary, SiteReplicationInfo, SyncStatus,
    TimedErrStats, WorkerStat,
};
use rustfs_policy::policy::{
    BucketPolicy, Policy,
    action::{Action, AdminAction},
};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::sync::{LazyLock, Mutex as StdMutex};
use std::time::Duration;
use time::OffsetDateTime;
use tokio::sync::{Mutex, Semaphore, SemaphorePermit};
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};
use url::Url;
use url::form_urlencoded;
use uuid::Uuid;

// The site-replication service subsystem (state, peer transport, retry queue,
// repair state machine, broadcast hooks) lives in `crate::site_replication`
// (backlog#1840); re-export it so existing `admin::handlers::site_replication`
// paths keep resolving while this file keeps only the HTTP handlers.
pub(crate) use crate::site_replication::*;

pub(super) mod add_v5;
mod admin_endpoint;
pub(super) use admin_endpoint::{GetSiteAdminEndpointHandler, SiteAdminEndpointHandler};
mod health_v5;
pub(super) mod network_v5;
mod reads_v5;
mod removal;
#[cfg(test)]
mod removal_tests;
pub(super) mod removal_v5;
pub(super) mod repair_v5;
pub(super) mod resync_v5;
pub(super) mod rotation_v5;
mod update_v5;
pub(super) use health_v5::{GetSiteReplicationStatusV5Handler, GetSiteReplicationV5Handler};
pub(super) use network_v5::TestSiteNetworkV5Handler;
pub(super) use reads_v5::{
    GetSiteRemovalCapabilitiesV5Handler, GetSiteRepairStatusV5Handler, GetSiteReplicationMetadataV5Handler, repair_operation,
};
use removal::{SiteRemovalV2CapabilitiesHandler, SiteRemovalV2Handler, SiteRemovalV2PeerHandler, resume_site_removal_v2};
pub(super) use update_v5::{EditSiteReplicationStateV5Handler, UpdateSiteReplicationV5Handler, member as member_v5};

// Serializes peer-join admission (staleness check -> IAM upsert -> state
// commit) across every node of this site; see admit_peer_join. Never an
// actual object — only a namespace-lock key, like the repair execution lock.
const SITE_REPLICATION_JOIN_ADMISSION_LOCK_PATH: &str = "config/site-replication/join-admission.lock";
const SITE_REPL_ADD_SUCCESS: &str = "Requested sites were configured for replication successfully.";
const SITE_REPL_EDIT_SUCCESS: &str = "Requested site was updated successfully.";
const SITE_REPL_REMOVE_SUCCESS: &str = "Requested site(s) were removed from cluster replication successfully.";
/// Local removal committed, but at least one peer could not be told. The
/// cluster is diverged until the removal finishes — the reconcile tick keeps
/// retrying it, and `replicate info` reports the pending operation meanwhile.
const SITE_REPL_REMOVE_PARTIAL: &str = "Partial";
const SITE_REPL_RESYNC_START: &str = "start";
const SITE_REPL_RESYNC_CANCEL: &str = "cancel";
const SITE_REPL_RESYNC_STATUS: &str = "status";
const SITE_REPL_RESYNC_DEFAULT_PAGE_SIZE: usize = 100;
const SITE_REPL_RESYNC_MAX_PAGE_SIZE: usize = 1000;
/// Bound on waiting for the lifecycle lock (below). 3x the peer request
/// timeout: outlives one full peer round of a healthy concurrent lifecycle
/// operation, while converting a holder wedged on unreachable peers into a
/// retryable 503 for the waiter instead of an unbounded hang.
const SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT: Duration = Duration::from_secs(30);
const SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT: usize = 32;
const IDENTITY_LDAP_SUB_SYS: &str = "identity_ldap";
const LEGACY_LDAP_SUB_SYS: &str = "ldapserverconfig";
const SITE_REPLICATION_PEER_JOIN_PATH: &str = "/rustfs/admin/peer/v5/siteReplication/join";
const SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH: &str =
    "/rustfs/admin/peer/v5/siteReplication/editCapabilities?capability=endpoint-target-refresh";
const SITE_REPLICATION_PEER_TLS_CAPABILITY_PATH: &str =
    "/rustfs/admin/peer/v5/siteReplication/editCapabilities?capability=peer-tls-settings";
const SITE_REPLICATION_PEER_EDIT_REFRESH_PATH: &str = "/rustfs/admin/peer/v5/siteReplication/edit?refresh-targets=true";
const SITE_REPLICATION_PEER_REMOVE_PATH: &str = "/rustfs/admin/peer/v5/siteReplication/remove";
const SITE_REPLICATION_DEVNULL_PATH: &str = "/rustfs/admin/peer/v5/siteReplication/speedTest";
pub(crate) const SITE_REPLICATION_DEVNULL_MAX_BYTES: u64 = 1024 * 1024 * 1024;
pub(crate) const SITE_REPLICATION_DEVNULL_MAX_DURATION: Duration = Duration::from_secs(30);
pub(crate) const SITE_REPLICATION_DEVNULL_MAX_CONCURRENCY: usize = 4;
static SITE_REPLICATION_DEVNULL_ADMISSION: Semaphore = Semaphore::const_new(SITE_REPLICATION_DEVNULL_MAX_CONCURRENCY);
fn site_replicator_service_account_policy() -> S3Result<Policy> {
    Policy::parse_config(
        br#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": [
        "admin:SiteReplicationAdd",
        "admin:SiteReplicationInfo",
        "admin:SiteReplicationOperation",
        "admin:SiteReplicationRemove"
      ]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetBucketLocation",
        "s3:HeadBucket",
        "s3:GetBucketVersioning",
        "s3:PutBucketVersioning",
        "s3:GetReplicationConfiguration",
        "s3:PutReplicationConfiguration",
        "s3:GetBucketObjectLockConfiguration",
        "s3:ListBucket",
        "s3:ListBucketVersions"
      ],
      "Resource": ["arn:aws:s3:::*"]
    },
    {
      "Effect": "Allow",
      "Action": [
        "s3:GetObject",
        "s3:GetObjectVersion",
        "s3:GetObjectVersionForReplication",
        "s3:PutObject",
        "s3:DeleteObject",
        "s3:DeleteObjectVersion",
        "s3:ForceDeleteObject",
        "s3:ReplicateObject",
        "s3:ReplicateDelete",
        "s3:ReplicateTags",
        "s3:GetObjectTagging",
        "s3:GetObjectVersionTagging",
        "s3:PutObjectTagging",
        "s3:PutObjectVersionTagging",
        "s3:DeleteObjectTagging",
        "s3:DeleteObjectVersionTagging",
        "s3:GetObjectRetention",
        "s3:PutObjectRetention",
        "s3:BypassGovernanceRetention",
        "s3:GetObjectLegalHold",
        "s3:PutObjectLegalHold"
      ],
      "Resource": ["arn:aws:s3:::*/*"]
    },
    {
      "Effect": "Allow",
      "Action": ["kms:GenerateDataKey"],
      "Resource": ["arn:aws:kms:::*"]
    }
  ]
}"#,
    )
    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("parse site replicator policy failed: {e}")))
}

/// Whether a stored site-replicator policy carries every grant added after the account was first shipped.
/// Accounts created before one of these was added keep their stored policy and must be refreshed in place.
///
/// - `s3:ForceDeleteObject`: a replicated force-delete needs it explicitly; `s3:*` does not grant it.
/// - `kms:GenerateDataKey`: with `RUSTFS_KMS_ENFORCE_SSE_KEY_POLICY=true` the receiving site authorizes a
///   replica `PUT` of an SSE-KMS object against the key it resolves to. `kms:Decrypt` is deliberately absent:
///   replication never reads through this account, and granting it would let a read proxied to a peer return
///   an SSE-KMS object to a caller who holds no `kms:Decrypt` of their own.
/// - `s3:BypassGovernanceRetention`: the receiving site lets a replicated version purge, or a replicated
///   retention change that shortens or clears GOVERNANCE retention, through its WORM gate only when the
///   caller holds this action. Replication forwards no bypass header, so the peer relies on the site
///   that took the client request to have decided the delete; without the grant it refuses a purge the
///   source authorized and the sites stay diverged until the lock on the replica lapses. COMPLIANCE
///   retention and legal hold are not covered by this action.
/// - `s3:GetBucketObjectLockConfiguration`: before a MinIO peer saves the replication rule of an object-lock
///   bucket it reads the destination bucket's lock configuration with this account, and it treats a refused
///   read as a destination without object locking. The rule is then never created and nothing in that bucket
///   replicates to this site. The grant is the read alone; changing a lock configuration stays with the
///   bucket-metadata push that `admin:SiteReplicationOperation` authorizes.
fn site_replicator_policy_is_current(policy: Option<&Policy>) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        let Some(policy) = policy else {
            return false;
        };
        let groups: Option<Vec<String>> = None;
        let claims = HashMap::new();
        let conditions = HashMap::new();
        let force_delete = rustfs_policy::policy::Args {
            account: SITE_REPLICATOR_SERVICE_ACCOUNT,
            groups: &groups,
            action: Action::S3Action(rustfs_policy::policy::action::S3Action::ForceDeleteObjectAction),
            conditions: &conditions,
            is_owner: false,
            claims: &claims,
            deny_only: false,
            bucket: "bucket",
            object: "prefix/",
        };
        // KMS call-site contract: the key identifier travels in `object` with `bucket` empty.
        let generate_data_key = rustfs_policy::policy::Args {
            action: Action::KmsAction(rustfs_policy::policy::action::KmsAction::GenerateDataKeyAction),
            bucket: "",
            object: "any-key",
            ..force_delete
        };
        let bypass_governance = rustfs_policy::policy::Args {
            action: Action::S3Action(rustfs_policy::policy::action::S3Action::BypassGovernanceRetentionAction),
            object: "prefix/object",
            ..force_delete
        };
        let read_object_lock_configuration = rustfs_policy::policy::Args {
            action: Action::S3Action(rustfs_policy::policy::action::S3Action::GetBucketObjectLockConfigurationAction),
            object: "",
            ..force_delete
        };
        policy.is_allowed(&force_delete).await
            && policy.is_allowed(&generate_data_key).await
            && policy.is_allowed(&bypass_governance).await
            && policy.is_allowed(&read_object_lock_configuration).await
    })
}

// Lock order: lifecycle -> bucket-mutation admission -> per-bucket mutation
// -> bucket operation -> repair admission -> state -> per-bucket metadata.
// "state" is the distributed state-object lock in
// crate::site_replication::state_lock, entered through
// update_site_replication_state (P1-15). There is no process-local state
// mutex any more: it could not order two nodes of one site, and the call
// sites that needed ordering carry a generation fence instead.
static SITE_REPLICATION_LIFECYCLE_LOCK: LazyLock<Mutex<()>> = LazyLock::new(|| Mutex::new(()));
static SITE_REPLICATION_ADD_BOOTSTRAP: LazyLock<StdMutex<Option<SiteReplicationAddBootstrap>>> =
    LazyLock::new(|| StdMutex::new(None));

struct SiteReplicationAddBootstrap {
    token: Uuid,
    buckets: HashSet<String>,
}

struct SiteReplicationAddInProgressGuard {
    token: Uuid,
    _lifecycle: SiteReplicationLifecycleGuard,
}

pub(super) struct SiteReplicationLifecycleGuard {
    _guard: tokio::sync::MutexGuard<'static, ()>,
}

impl SiteReplicationLifecycleGuard {
    /// Bounded acquire: a holder wedged on unreachable peers (each probe
    /// costs up to [`SITE_REPLICATION_PEER_REQUEST_TIMEOUT`]) must not hang
    /// every other lifecycle operation indefinitely, so waiters get a
    /// retryable 503 after [`SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT`].
    pub(super) fn acquire() -> BoxFuture<'static, S3Result<Self>> {
        async move {
            match tokio::time::timeout(SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT, SITE_REPLICATION_LIFECYCLE_LOCK.lock()).await {
                Ok(guard) => Ok(Self { _guard: guard }),
                Err(_) => Err(S3Error::with_message(
                    S3ErrorCode::ServiceUnavailable,
                    "another site replication lifecycle operation is in progress; retry later".to_string(),
                )),
            }
        }
        .boxed()
    }

    /// Non-blocking variant for the 30-second retry drain, which must never interleave with
    /// an add/remove/endpoint-refresh. Skipping one of its rounds is free: the next one is
    /// 30 seconds away. The 600-second reconciler must not use it, see
    /// [`reconcile_site_replication_wiring`].
    fn try_acquire() -> Option<Self> {
        SITE_REPLICATION_LIFECYCLE_LOCK
            .try_lock()
            .ok()
            .map(|guard| Self { _guard: guard })
    }
}

impl SiteReplicationAddInProgressGuard {
    fn start(lifecycle: SiteReplicationLifecycleGuard, buckets: HashSet<String>) -> S3Result<Self> {
        let token = Uuid::new_v4();
        let mut pending = SITE_REPLICATION_ADD_BOOTSTRAP.lock().map_err(|_| {
            S3Error::with_message(S3ErrorCode::InternalError, "site replication bootstrap lock poisoned".to_string())
        })?;
        *pending = Some(SiteReplicationAddBootstrap { token, buckets });
        Ok(Self {
            token,
            _lifecycle: lifecycle,
        })
    }
}

impl Drop for SiteReplicationAddInProgressGuard {
    fn drop(&mut self) {
        if let Ok(mut pending) = SITE_REPLICATION_ADD_BOOTSTRAP.lock()
            && pending.as_ref().is_some_and(|bootstrap| bootstrap.token == self.token)
        {
            *pending = None;
        }
    }
}

fn bootstrap_peer_bucket_operation_allowed(bucket: &str, operation: &str, bootstrap_token: Option<&str>) -> bool {
    if !matches!(operation, "make-with-versioning" | "configure-replication") {
        return false;
    }
    let parsed_token = bootstrap_token.and_then(|value| Uuid::parse_str(value).ok());
    SITE_REPLICATION_ADD_BOOTSTRAP.lock().is_ok_and(|pending| {
        pending.as_ref().is_some_and(|bootstrap| {
            parsed_token.is_some_and(|token| token == bootstrap.token)
                || (bootstrap_token.is_none() && bootstrap.buckets.contains(bucket))
        })
    })
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct EndpointRefreshRequest {
    id: String,
    peer: PeerInfo,
}

#[derive(Debug, Clone)]
struct SiteReplicationAddPreflightInfo {
    name: String,
    endpoint: String,
    deployment_id: String,
    enabled: bool,
    buckets: BTreeMap<String, AddPreflightBucketCompat>,
    peer_deployment_ids: BTreeSet<String>,
    idp_settings: serde_json::Value,
}

/// The per-bucket facts the add preflight compares across sites when more
/// than one requested site holds data (rustfs/backlog#2070). Only properties
/// that cannot converge after the add belong here — everything else is
/// reconciled by the bucket-metadata sync.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct AddPreflightBucketCompat {
    versioning_enabled: bool,
    object_lock_enabled: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct SRPeerJoinResponse {
    peer: PeerInfo,
    #[serde(rename = "initialSyncErrorMessage", default, skip_serializing_if = "String::is_empty")]
    initial_sync_error_message: String,
    #[serde(rename = "initialSyncDeferred", default, skip_serializing_if = "std::ops::Not::not")]
    initial_sync_deferred: bool,
    /// Whether the receiving site actually applied this join.
    ///
    /// Three-valued on purpose. `None` means the peer did not report — MinIO
    /// answers a successful `SRPeerJoin` with an empty body, and RustFS peers
    /// older than this field say nothing either — so the initiator must NOT
    /// read it as a failure. `Some(false)` is an explicit no-op: the peer had
    /// already moved past the snapshot it was sent and wrote nothing, which
    /// used to be indistinguishable from success (rustfs/rustfs#5963).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    applied: Option<bool>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
struct SRPeerJoinEnvelope {
    #[serde(flatten)]
    request: SRPeerJoinReq,
    #[serde(rename = "deferSyncStateEnable", default, skip_serializing_if = "std::ops::Not::not")]
    defer_sync_state_enable: bool,
    #[serde(rename = "deferInitialSync", default, skip_serializing_if = "std::ops::Not::not")]
    defer_initial_sync: bool,
}

#[derive(Debug, Default)]
struct SiteReplicationErrorSummary {
    entries: Vec<String>,
    total: usize,
}

impl SiteReplicationErrorSummary {
    fn push(&mut self, error: impl AsRef<str>) {
        self.total = self.total.saturating_add(1);
        if self.entries.len() < SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT {
            self.entries.push(summarize_peer_error_detail(error.as_ref()));
        }
    }

    fn extend(&mut self, other: Self) {
        self.total = self.total.saturating_add(other.total);
        let remaining = SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT.saturating_sub(self.entries.len());
        self.entries.extend(other.entries.into_iter().take(remaining));
    }

    fn is_empty(&self) -> bool {
        self.total == 0
    }

    fn reported(&self) -> usize {
        self.entries.len()
    }

    fn render(&self) -> String {
        let mut message = self.entries.join("; ");
        let omitted = self.total.saturating_sub(self.entries.len());
        if omitted > 0 {
            if !message.is_empty() {
                message.push_str("; ");
            }
            message.push_str(&format!("{omitted} additional error(s) omitted"));
        }
        message
    }
}

const GO_GOB_SITE_NETPERF_SCHEMA: &[u8] = &[
    0x7d, 0x7f, 0x03, 0x01, 0x01, 0x15, 0x53, 0x69, 0x74, 0x65, 0x4e, 0x65, 0x74, 0x50, 0x65, 0x72, 0x66, 0x4e, 0x6f, 0x64, 0x65,
    0x52, 0x65, 0x73, 0x75, 0x6c, 0x74, 0x01, 0xff, 0x80, 0x00, 0x01, 0x07, 0x01, 0x08, 0x45, 0x6e, 0x64, 0x70, 0x6f, 0x69, 0x6e,
    0x74, 0x01, 0x0c, 0x00, 0x01, 0x02, 0x54, 0x58, 0x01, 0x06, 0x00, 0x01, 0x0f, 0x54, 0x58, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x44,
    0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x01, 0x04, 0x00, 0x01, 0x02, 0x52, 0x58, 0x01, 0x06, 0x00, 0x01, 0x0f, 0x52, 0x58,
    0x54, 0x6f, 0x74, 0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x01, 0x04, 0x00, 0x01, 0x09, 0x54, 0x6f, 0x74,
    0x61, 0x6c, 0x43, 0x6f, 0x6e, 0x6e, 0x01, 0x06, 0x00, 0x01, 0x05, 0x45, 0x72, 0x72, 0x6f, 0x72, 0x01, 0x0c, 0x00, 0x00, 0x00,
];

#[derive(Debug, Clone)]
struct SiteNetPerfNodeResult {
    endpoint: String,
    tx: u64,
    tx_total_duration_ns: i64,
    rx: u64,
    rx_total_duration_ns: i64,
    total_conn: u64,
    error: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum SREntityType {
    #[default]
    Unspecified,
    Bucket,
    Policy,
    User,
    Group,
    IlmExpiryRule,
}

#[derive(Debug, Clone, Default)]
struct SRStatusOptions {
    buckets: bool,
    policies: bool,
    users: bool,
    groups: bool,
    metrics: bool,
    peer_state: bool,
    ilm_expiry_rules: bool,
    entity: SREntityType,
    entity_value: String,
}

impl SRStatusOptions {
    fn include_all_defaults(&self) -> bool {
        !(self.buckets
            || self.policies
            || self.users
            || self.groups
            || self.metrics
            || self.peer_state
            || self.ilm_expiry_rules
            || self.entity != SREntityType::Unspecified)
    }
}

pub fn register_site_replication_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    // Hand the reconciler to the infra-layer scheduler here rather than letting startup call
    // into this module: startup sits below this layer and must not depend upwards. The admin
    // router is built before startup reconciles, so the hook is always installed in time.
    crate::site_replication_reconcile::register_site_replication_reconciler(reconcile_site_replication_wiring);
    crate::site_replication_reconcile::register_site_replication_retry_drainer(reconcile_site_replication_retry_drain);
    crate::site_replication::register_own_iam_change_handler(record_own_iam_change);

    for (method, path, operation) in [
        (
            Method::GET,
            "/peer/v5/siteReplication/removalCapabilities",
            AdminOperation(&SiteRemovalV2CapabilitiesHandler),
        ),
        (
            Method::PUT,
            "/peer/v5/siteReplication/removeMember",
            AdminOperation(&SiteRemovalV2PeerHandler),
        ),
        (
            Method::GET,
            "/peer/v5/siteReplication/metadata",
            AdminOperation(&SiteReplicationMetaInfoHandler {}),
        ),
        (
            Method::POST,
            "/peer/v5/siteReplication/speedTest",
            AdminOperation(&SiteReplicationDevNullHandler {}),
        ),
        (Method::PUT, "/peer/v5/siteReplication/join", AdminOperation(&SRPeerJoinHandler {})),
        (
            Method::PUT,
            "/peer/v5/siteReplication/bucketOperations",
            AdminOperation(&SRPeerBucketOpsHandler {}),
        ),
        (
            Method::PUT,
            "/peer/v5/siteReplication/iamItem",
            AdminOperation(&SRPeerReplicateIAMItemHandler {}),
        ),
        (
            Method::PUT,
            "/peer/v5/siteReplication/bucketMetadata",
            AdminOperation(&SRPeerReplicateBucketItemHandler {}),
        ),
        (
            Method::GET,
            "/peer/v5/siteReplication/identityProviderSettings",
            AdminOperation(&SRPeerGetIDPSettingsHandler {}),
        ),
        (
            Method::PUT,
            "/peer/v5/siteReplication/editCapabilities",
            AdminOperation(&SRPeerEditCapabilitiesHandler {}),
        ),
        (Method::PUT, "/peer/v5/siteReplication/edit", AdminOperation(&SRPeerEditHandler {})),
        (Method::PUT, "/peer/v5/siteReplication/remove", AdminOperation(&SRPeerRemoveHandler {})),
        (Method::PUT, "/v3/site-replication/add", AdminOperation(&SiteReplicationAddHandler {})),
        (
            Method::GET,
            "/v3/site-replication/admin-endpoint",
            AdminOperation(&admin_endpoint::GetSiteAdminEndpointHandler),
        ),
        (
            Method::PUT,
            "/v3/site-replication/admin-endpoint",
            AdminOperation(&admin_endpoint::SiteAdminEndpointHandler),
        ),
        (
            Method::PUT,
            "/v3/site-replication/remove",
            AdminOperation(&SiteReplicationRemoveHandler {}),
        ),
        (Method::PUT, "/v3/site-replication/remove-v2", AdminOperation(&SiteRemovalV2Handler)),
        (
            Method::GET,
            "/v3/site-replication/remove-v2/capabilities",
            AdminOperation(&SiteRemovalV2CapabilitiesHandler),
        ),
        (
            Method::PUT,
            "/v3/site-replication/peer/remove-v2",
            AdminOperation(&SiteRemovalV2PeerHandler),
        ),
        (Method::GET, "/v3/site-replication/info", AdminOperation(&SiteReplicationInfoHandler {})),
        (
            Method::GET,
            "/v3/site-replication/metainfo",
            AdminOperation(&SiteReplicationMetaInfoHandler {}),
        ),
        (
            Method::GET,
            "/v3/site-replication/status",
            AdminOperation(&SiteReplicationStatusHandler {}),
        ),
        (
            Method::POST,
            "/v3/site-replication/devnull",
            AdminOperation(&SiteReplicationDevNullHandler {}),
        ),
        (
            Method::POST,
            "/v3/site-replication/netperf",
            AdminOperation(&SiteReplicationNetPerfHandler {}),
        ),
        (Method::PUT, "/v3/site-replication/join", AdminOperation(&SRPeerJoinHandler {})),
        (Method::PUT, "/v3/site-replication/peer/join", AdminOperation(&SRPeerJoinHandler {})),
        (
            Method::PUT,
            "/v3/site-replication/peer/bucket-ops",
            AdminOperation(&SRPeerBucketOpsHandler {}),
        ),
        (
            Method::PUT,
            "/v3/site-replication/peer/iam-item",
            AdminOperation(&SRPeerReplicateIAMItemHandler {}),
        ),
        (
            Method::PUT,
            "/v3/site-replication/peer/bucket-meta",
            AdminOperation(&SRPeerReplicateBucketItemHandler {}),
        ),
        (
            Method::GET,
            "/v3/site-replication/peer/idp-settings",
            AdminOperation(&SRPeerGetIDPSettingsHandler {}),
        ),
        (Method::PUT, "/v3/site-replication/edit", AdminOperation(&SiteReplicationEditHandler {})),
        (
            Method::PUT,
            "/v3/site-replication/peer/edit-capabilities",
            AdminOperation(&SRPeerEditCapabilitiesHandler {}),
        ),
        (Method::PUT, "/v3/site-replication/peer/edit", AdminOperation(&SRPeerEditHandler {})),
        (Method::PUT, "/v3/site-replication/peer/remove", AdminOperation(&SRPeerRemoveHandler {})),
        (
            Method::PUT,
            "/v3/site-replication/resync/op",
            AdminOperation(&SiteReplicationResyncOpHandler {}),
        ),
        (Method::PUT, "/v3/site-replication/state/edit", AdminOperation(&SRStateEditHandler {})),
        (
            Method::PUT,
            "/v3/site-replication/repair",
            AdminOperation(&SiteReplicationRepairHandler {}),
        ),
        (
            Method::GET,
            "/v3/site-replication/repair/status",
            AdminOperation(&SiteReplicationRepairStatusHandler {}),
        ),
        (
            Method::POST,
            "/v3/site-replication/rotate-svc-acct",
            AdminOperation(&SRRotateServiceAccountHandler {}),
        ),
    ] {
        r.insert(method, format!("{ADMIN_PREFIX}{path}").as_str(), operation)?;
    }

    Ok(())
}

pub(super) fn validate_site_replication_admin_request<'a>(
    req: &'a AdminRequest,
    action: AdminAction,
) -> BoxFuture<'a, S3Result<rustfs_credentials::Credentials>> {
    authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)])
}

fn validate_site_replication_admin_request_with_owner<'a>(
    req: &'a AdminRequest,
    action: AdminAction,
) -> BoxFuture<'a, S3Result<(rustfs_credentials::Credentials, bool)>> {
    crate::admin::auth::authorize_admin_envelope_with_owner(req.envelope(), vec![Action::AdminAction(action)])
}

pub(crate) fn reject_site_replicator_on_public_admin(cred: &rustfs_credentials::Credentials) -> S3Result<()> {
    if cred.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT {
        return Err(s3_error!(
            AccessDenied,
            "site replicator service account cannot modify site replication state"
        ));
    }
    Ok(())
}

/// Counterpart of [`reject_site_replicator_on_public_admin`] for internal peer
/// routes (`peer/iam-item`, `peer/bucket-meta`, `peer/edit`, and steady-state
/// `peer/bucket-ops`). Holding `admin:SiteReplicationOperation` alone is not
/// proof of a peer — diagnostics and repair routes share that action — so these
/// routes require site replication to be enabled and the caller to match the
/// configured site replicator service account (or an in-flight rotation's
/// target service account).
fn require_site_replicator_on_peer_route(cred: &rustfs_credentials::Credentials, state: &SiteReplicationState) -> S3Result<()> {
    require_site_replicator_key_on_peer_route(&cred.access_key, state)
}

fn require_site_replicator_key_on_peer_route(access_key: &str, state: &SiteReplicationState) -> S3Result<()> {
    if !state.enabled() {
        return Err(s3_error!(InvalidRequest, "site replication is not enabled"));
    }
    let current_key = state.service_account_access_key.as_str();
    let pending_key = state
        .pending_rotation
        .as_ref()
        .map(|pending| pending.access_key.as_str())
        .filter(|key| !key.is_empty());
    if current_key.is_empty() && pending_key.is_none() {
        return Err(s3_error!(InvalidRequest, "site replication is not enabled"));
    }
    let matches_current = !current_key.is_empty() && access_key == current_key;
    let matches_pending = pending_key.is_some_and(|key| access_key == key);
    if !matches_current && !matches_pending {
        return Err(s3_error!(
            AccessDenied,
            "site replication peer routes accept only the site replicator service account"
        ));
    }
    Ok(())
}

#[derive(Clone, Debug, PartialEq, Eq)]
struct PeerJoinCaller {
    access_key: String,
    owner_parent: Option<String>,
    is_service_account: bool,
}

impl PeerJoinCaller {
    fn from_authenticated(cred: &rustfs_credentials::Credentials, caller_is_owner: bool) -> Self {
        let unrestricted_owner = caller_is_owner && !rustfs_iam::sys::claims_have_policy_boundary(cred.claims_or_empty());
        let owner_parent = unrestricted_owner
            .then(|| {
                if cred.parent_user.is_empty() {
                    cred.access_key.clone()
                } else {
                    cred.parent_user.clone()
                }
            })
            .filter(|parent| !parent.is_empty());
        Self {
            access_key: cred.access_key.clone(),
            owner_parent,
            is_service_account: cred.is_service_account(),
        }
    }

    fn is_owner(&self) -> bool {
        self.owner_parent.is_some()
    }
}

/// A bootstrap peer join is a peer-provisioning operation: only an unrestricted
/// owner/root identity may create peer credentials, while steady-state joins
/// (such as a service-account rotation) must present the active configured
/// site-replicator service account. A delegated `admin:SiteReplicationAdd`
/// principal is not a peer.
fn authorize_peer_join_caller(caller: &PeerJoinCaller, state: &SiteReplicationState) -> S3Result<()> {
    if caller.is_owner() {
        return Ok(());
    }
    if caller.is_service_account && state.enabled() && !caller.access_key.is_empty() {
        let configured_replicator = state.service_account_access_key == caller.access_key
            || state
                .pending_rotation
                .as_ref()
                .is_some_and(|pending| pending.access_key == caller.access_key);
        if configured_replicator {
            return require_site_replicator_key_on_peer_route(&caller.access_key, state);
        }
    }
    Err(s3_error!(
        AccessDenied,
        "peer join requires the owner identity or the configured site replicator service account"
    ))
}

/// Validate that a peer join may only provision the fixed site-replicator
/// service account. Bootstrap joins from the owner must name the owner as the
/// service-account parent and must not reset an account owned by another
/// parent; the configured replicator service account may only rotate an
/// already-existing replicator secret without rebinding its parent.
fn validate_peer_join_service_account(
    join_req: &SRPeerJoinReq,
    caller: &PeerJoinCaller,
    existing_parent: Option<&str>,
) -> S3Result<()> {
    if !join_req.svc_acct_access_key.is_empty() && join_req.svc_acct_access_key != SITE_REPLICATOR_SERVICE_ACCOUNT {
        return Err(s3_error!(
            AccessDenied,
            "peer join may only provision the site replicator service account"
        ));
    }
    if join_req.svc_acct_access_key.is_empty() && join_req.svc_acct_secret_key.is_empty() {
        if !join_req.svc_acct_parent.trim().is_empty() {
            let Some(owner_parent) = caller.owner_parent.as_deref() else {
                return Err(s3_error!(
                    AccessDenied,
                    "peer join service account parent requires the authenticated owner"
                ));
            };
            if join_req.svc_acct_parent != owner_parent {
                return Err(s3_error!(
                    AccessDenied,
                    "peer join service account parent must match the authenticated owner"
                ));
            }
            if let Some(existing_parent) = existing_parent
                && existing_parent != owner_parent
            {
                return Err(s3_error!(
                    AccessDenied,
                    "peer join cannot reset a site replicator service account owned by another parent"
                ));
            }
        }
        return Ok(());
    }
    if join_req.svc_acct_access_key.is_empty() || join_req.svc_acct_secret_key.is_empty() {
        return Err(s3_error!(
            InvalidRequest,
            "peer join service account access key and secret key must both be provided"
        ));
    }
    if let Some(owner_parent) = caller.owner_parent.as_deref() {
        if join_req.svc_acct_parent.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "peer join service account parent is required"));
        }
        if join_req.svc_acct_parent != owner_parent {
            return Err(s3_error!(
                AccessDenied,
                "peer join service account parent must match the authenticated owner"
            ));
        }
        if let Some(existing_parent) = existing_parent
            && existing_parent != owner_parent
        {
            return Err(s3_error!(
                AccessDenied,
                "peer join cannot reset a site replicator service account owned by another parent"
            ));
        }
        return Ok(());
    }
    if existing_parent.is_none_or(|parent| parent.trim().is_empty()) {
        return Err(s3_error!(AccessDenied, "peer join service account creation requires the owner identity"));
    }
    Ok(())
}

/// Caller and state guard for `SRPeerBucketOpsHandler`, preserving the
/// bootstrap-token add window during an initial site add while restricting
/// callbacks to the site replicator service account.
fn require_site_replicator_on_peer_bucket_ops(
    cred: &rustfs_credentials::Credentials,
    state: &SiteReplicationState,
    bucket: &str,
    operation: &str,
    bootstrap_token: Option<&str>,
) -> S3Result<()> {
    if state.removal_pending() {
        return Err(s3_error!(InvalidRequest, "site replication is not enabled"));
    }
    if state.enabled() {
        return require_site_replicator_on_peer_route(cred, state);
    }
    if !bootstrap_peer_bucket_operation_allowed(bucket, operation, bootstrap_token) {
        return Err(s3_error!(InvalidRequest, "site replication is not enabled"));
    }
    if cred.access_key != SITE_REPLICATOR_SERVICE_ACCOUNT {
        return Err(s3_error!(
            AccessDenied,
            "site replication peer routes accept only the site replicator service account"
        ));
    }
    Ok(())
}

fn go_gob_site_netperf_response(value: &SiteNetPerfNodeResult) -> AdminResponse {
    let data = encode_go_gob_site_netperf_node_result(value);
    AdminResponse::new(StatusCode::OK, Body::from(data))
}

fn encode_go_gob_site_netperf_node_result(value: &SiteNetPerfNodeResult) -> Vec<u8> {
    let mut data = GO_GOB_SITE_NETPERF_SCHEMA.to_vec();
    let mut payload = Vec::new();
    write_go_gob_int(&mut payload, 64);

    let mut last_field = None;
    encode_go_gob_string_field(&mut payload, &mut last_field, 0, &value.endpoint);
    encode_go_gob_u64_field(&mut payload, &mut last_field, 1, value.tx);
    encode_go_gob_i64_field(&mut payload, &mut last_field, 2, value.tx_total_duration_ns);
    encode_go_gob_u64_field(&mut payload, &mut last_field, 3, value.rx);
    encode_go_gob_i64_field(&mut payload, &mut last_field, 4, value.rx_total_duration_ns);
    encode_go_gob_u64_field(&mut payload, &mut last_field, 5, value.total_conn);
    encode_go_gob_string_field(&mut payload, &mut last_field, 6, &value.error);
    payload.push(0);

    write_go_gob_uint(&mut data, payload.len() as u64);
    data.extend(payload);
    data
}

fn encode_go_gob_string_field(out: &mut Vec<u8>, last_field: &mut Option<usize>, field: usize, value: &str) {
    if value.is_empty() {
        return;
    }
    write_go_gob_field_delta(out, last_field, field);
    write_go_gob_uint(out, value.len() as u64);
    out.extend_from_slice(value.as_bytes());
}

fn encode_go_gob_u64_field(out: &mut Vec<u8>, last_field: &mut Option<usize>, field: usize, value: u64) {
    if value == 0 {
        return;
    }
    write_go_gob_field_delta(out, last_field, field);
    write_go_gob_uint(out, value);
}

fn encode_go_gob_i64_field(out: &mut Vec<u8>, last_field: &mut Option<usize>, field: usize, value: i64) {
    if value == 0 {
        return;
    }
    write_go_gob_field_delta(out, last_field, field);
    write_go_gob_int(out, value);
}

fn write_go_gob_field_delta(out: &mut Vec<u8>, last_field: &mut Option<usize>, field: usize) {
    let delta = match *last_field {
        Some(previous) => field - previous,
        None => field + 1,
    };
    write_go_gob_uint(out, delta as u64);
    *last_field = Some(field);
}

fn write_go_gob_int(out: &mut Vec<u8>, value: i64) {
    let encoded = if value < 0 {
        ((!value as u64) << 1) | 1
    } else {
        (value as u64) << 1
    };
    write_go_gob_uint(out, encoded);
}

fn write_go_gob_uint(out: &mut Vec<u8>, value: u64) {
    if value < 128 {
        out.push(value as u8);
        return;
    }

    let bytes = value.to_be_bytes();
    let first_non_zero = bytes.iter().position(|byte| *byte != 0).unwrap_or(bytes.len() - 1);
    let used = &bytes[first_non_zero..];
    out.push((0u8).wrapping_sub(used.len() as u8));
    out.extend_from_slice(used);
}

async fn read_plain_admin_body(mut input: Body) -> S3Result<Vec<u8>> {
    let body = input
        .store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE)
        .await
        .map_err(|e| s3_error!(InvalidRequest, "failed to read request body: {}", e))?;
    Ok(body.to_vec())
}

async fn read_site_replication_json<T: DeserializeOwned>(
    req: AdminRequest,
    secret_key: &str,
    compat_encrypted: bool,
) -> S3Result<T> {
    let body = read_site_replication_body(req, secret_key, compat_encrypted).await?;
    parse_site_replication_json(&body)
}

async fn read_site_replication_body(mut req: AdminRequest, secret_key: &str, compat_encrypted: bool) -> S3Result<Vec<u8>> {
    let body = if compat_encrypted {
        read_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, req.uri().path(), secret_key).await?
    } else {
        read_plain_admin_body(req.take_body()).await?
    };
    Ok(body)
}

fn parse_site_replication_json<T: DeserializeOwned>(body: &[u8]) -> S3Result<T> {
    serde_json::from_slice(body).map_err(|e| s3_error!(InvalidRequest, "invalid JSON: {}", e))
}

fn parse_public_peer_edit(body: &[u8]) -> S3Result<(PeerInfo, PeerTlsFieldPresence)> {
    Ok((parse_site_replication_json(body)?, parse_site_replication_json(body)?))
}

fn query_pairs(uri: &Uri) -> HashMap<String, String> {
    uri.query()
        .map(|query| {
            form_urlencoded::parse(query.as_bytes())
                .into_owned()
                .collect::<HashMap<String, String>>()
        })
        .unwrap_or_default()
}

fn query_flag(uri: &Uri, key: &str) -> bool {
    query_pairs(uri).get(key).is_some_and(|value| value == "true")
}

fn sr_entity_type(value: &str) -> SREntityType {
    match value {
        "bucket" => SREntityType::Bucket,
        "policy" => SREntityType::Policy,
        "user" => SREntityType::User,
        "group" => SREntityType::Group,
        "ilm-expiry-rule" => SREntityType::IlmExpiryRule,
        _ => SREntityType::Unspecified,
    }
}

fn sr_status_options(uri: &Uri) -> SRStatusOptions {
    let pairs = query_pairs(uri);
    SRStatusOptions {
        buckets: pairs.get("buckets").is_some_and(|value| value == "true"),
        policies: pairs.get("policies").is_some_and(|value| value == "true"),
        users: pairs.get("users").is_some_and(|value| value == "true"),
        groups: pairs.get("groups").is_some_and(|value| value == "true"),
        metrics: pairs.get("metrics").is_some_and(|value| value == "true"),
        peer_state: pairs.get("peer-state").is_some_and(|value| value == "true"),
        ilm_expiry_rules: pairs.get("ilm-expiry-rules").is_some_and(|value| value == "true"),
        entity: pairs
            .get("entity")
            .map(String::as_str)
            .map(sr_entity_type)
            .unwrap_or(SREntityType::Unspecified),
        entity_value: pairs.get("entityvalue").cloned().unwrap_or_default(),
    }
}

fn sr_add_replicate_ilm_expiry(uri: &Uri) -> bool {
    query_flag(uri, "replicateILMExpiry")
}

fn sr_edit_ilm_expiry_override(uri: &Uri) -> Option<bool> {
    if query_flag(uri, "enableILMExpiryReplication") {
        Some(true)
    } else if query_flag(uri, "disableILMExpiryReplication") {
        Some(false)
    } else {
        None
    }
}

fn config_enabled(value: Option<String>) -> bool {
    matches!(value.as_deref(), Some("on" | "true" | "enabled"))
}

fn ldap_settings_from_kvs(kvs: &rustfs_config::server_config::KVS) -> (LDAPSettings, LDAPConfigSettings) {
    let enabled = config_enabled(kvs.lookup("enable"));
    let settings = LDAPSettings {
        is_ldap_enabled: enabled,
        ldap_user_dn_search_base: kvs.get("user_dn_search_base_dn"),
        ldap_user_dn_search_filter: kvs.get("user_dn_search_filter"),
        ldap_group_search_base: kvs.get("group_search_base_dn"),
        ldap_group_search_filter: kvs.get("group_search_filter"),
    };

    let mut ldap_configs = LDAPConfigSettings {
        enabled,
        ..Default::default()
    };

    if !settings.ldap_user_dn_search_base.is_empty()
        || !settings.ldap_user_dn_search_filter.is_empty()
        || !settings.ldap_group_search_base.is_empty()
        || !settings.ldap_group_search_filter.is_empty()
    {
        ldap_configs.configs.insert(
            "default".to_string(),
            rustfs_madmin::LDAPProviderSettings {
                user_dn_search_base: settings.ldap_user_dn_search_base.clone(),
                user_dn_search_filter: settings.ldap_user_dn_search_filter.clone(),
                group_search_base: settings.ldap_group_search_base.clone(),
                group_search_filter: settings.ldap_group_search_filter.clone(),
            },
        );
    }

    (settings, ldap_configs)
}

fn load_ldap_idp_settings() -> (LDAPSettings, LDAPConfigSettings) {
    let Some(config) = current_server_config() else {
        return (LDAPSettings::default(), LDAPConfigSettings::default());
    };

    let ldap_kvs = config
        .get_value(IDENTITY_LDAP_SUB_SYS, DEFAULT_DELIMITER)
        .or_else(|| config.get_value(LEGACY_LDAP_SUB_SYS, DEFAULT_DELIMITER));

    ldap_kvs
        .as_ref()
        .map(ldap_settings_from_kvs)
        .unwrap_or_else(|| (LDAPSettings::default(), LDAPConfigSettings::default()))
}

fn qstat(count: i64, bytes: i64) -> QStat {
    QStat {
        count: count as f64,
        bytes: bytes as f64,
    }
}

fn non_negative_u64(value: i64) -> u64 {
    value.max(0) as u64
}

fn current_local_peer(req: &AdminRequest, state: &SiteReplicationState) -> PeerInfo {
    local_peer_at_endpoint(site_replication_local_endpoint(req.uri(), req.headers(), req.client_info()), state)
}

fn existing_peer_for_endpoint(state: &SiteReplicationState, endpoint: &str) -> Option<PeerInfo> {
    state
        .peers
        .values()
        .find(|peer| same_identity_endpoint(&peer.endpoint, endpoint))
        .cloned()
}

fn existing_peer_for_edit<'a>(state: &'a SiteReplicationState, incoming: &PeerInfo) -> Option<&'a PeerInfo> {
    state.peers.get(&incoming.deployment_id).or_else(|| {
        state
            .peers
            .values()
            .find(|peer| same_identity_endpoint(&peer.endpoint, &incoming.endpoint))
    })
}

fn apply_public_peer_edit_tls_presence(state: &SiteReplicationState, incoming: &mut PeerInfo, presence: PeerTlsFieldPresence) {
    let existing = existing_peer_for_edit(state, incoming);
    let Some(existing) = existing else {
        return;
    };
    if !presence.has_skip_tls_verify() {
        incoming.skip_tls_verify = existing.skip_tls_verify;
    }
    if !presence.has_ca_cert_pem() {
        incoming.ca_cert_pem = existing.ca_cert_pem.clone();
    }
}

/// An edit that omits the name keeps the stored one. Filled before the edit
/// is planned so the fan-out and the endpoint-refresh journal carry the name
/// too: a receiver that infers it from the new endpoint would rename the site.
fn fill_omitted_peer_edit_name(state: &SiteReplicationState, incoming: &mut PeerInfo) {
    if !incoming.name.is_empty() || incoming.deployment_id.is_empty() {
        return;
    }
    if let Some(existing) = state.peers.get(&incoming.deployment_id) {
        incoming.name = existing.name.clone();
    }
}

fn peer_deployment_id_for_endpoint(state: &SiteReplicationState, endpoint: &str) -> Option<String> {
    existing_peer_for_endpoint(state, endpoint)
        .map(|peer| peer.deployment_id)
        .filter(|deployment_id| !deployment_id.is_empty())
}

fn normalize_peer_site(site: PeerSite, replicate_ilm_expiry: bool) -> PeerInfo {
    normalize_peer_info(PeerInfo {
        endpoint: site.endpoint,
        name: site.name,
        deployment_id: String::new(),
        sync_state: SyncStatus::Unknown,
        default_bandwidth: BucketBandwidth::default(),
        replicate_ilm_expiry,
        object_naming_mode: String::new(),
        skip_tls_verify: site.skip_tls_verify,
        ca_cert_pem: site.ca_cert_pem,
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    })
}

fn validate_proposed_peer(peer: &PeerInfo) -> S3Result<()> {
    PeerConnection::try_from(peer).map(|_| ())
}

fn validate_join_peer_snapshot(peers: &BTreeMap<String, PeerInfo>) -> S3Result<()> {
    for (deployment_id, peer) in peers {
        validate_proposed_peer(peer).map_err(|err| {
            S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                format!("invalid site replication peer `{deployment_id}`: {err}"),
            )
        })?;
    }
    Ok(())
}

fn peer_tls_is_non_default(skip_tls_verify: bool, ca_cert_pem: &str) -> bool {
    skip_tls_verify || !ca_cert_pem.trim().is_empty()
}

fn add_peer_tls_capability_required(sites: &[PeerSite]) -> bool {
    sites
        .iter()
        .any(|site| peer_tls_is_non_default(site.skip_tls_verify, &site.ca_cert_pem))
}

fn peer_tls_capability_probe_sites(sites: &[PeerSite]) -> Vec<&PeerSite> {
    let mut seen = HashSet::new();
    sites
        .iter()
        .filter(|site| seen.insert(site_identity_key(&site.endpoint)))
        .collect()
}

fn edit_peer_tls_capability_required(existing: Option<&PeerInfo>, proposed: &PeerInfo) -> bool {
    peer_tls_is_non_default(proposed.skip_tls_verify, &proposed.ca_cert_pem)
        && existing.is_none_or(|existing| {
            existing.skip_tls_verify != proposed.skip_tls_verify || existing.ca_cert_pem.trim() != proposed.ca_cert_pem.trim()
        })
}

fn peer_tls_settings_changed(existing: Option<&PeerInfo>, proposed: &PeerInfo) -> bool {
    existing.is_some_and(|existing| {
        existing.skip_tls_verify != proposed.skip_tls_verify || existing.ca_cert_pem.trim() != proposed.ca_cert_pem.trim()
    })
}

fn peer_edit_capability_supported(capability: &str) -> bool {
    matches!(capability, "endpoint-target-refresh" | "peer-tls-settings" | "derived-rule-contract")
}

/// The name a site of an `add` request ends up with: the requested one, else the one already on
/// record for it, else the one inferred from its endpoint host. Mirrors what [`build_join_peers`]
/// stores, so validation judges the names the topology will actually carry.
fn resolved_add_site_name(state: &SiteReplicationState, local_peer: &PeerInfo, site: &PeerSite) -> String {
    let requested = site.name.trim();
    if !requested.is_empty() {
        return requested.to_string();
    }
    let recorded = if same_identity_endpoint(&site.endpoint, &local_peer.endpoint) {
        Some(local_peer.name.clone())
    } else {
        existing_peer_for_endpoint(state, &site.endpoint).map(|peer| peer.name)
    };
    recorded
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| infer_site_name(&site.endpoint))
}

fn validate_add_sites(state: &SiteReplicationState, sites: &[PeerSite], local_peer: &PeerInfo) -> S3Result<()> {
    if sites.is_empty() {
        return Err(s3_error!(InvalidRequest, "at least one site is required"));
    }

    let mut seen = HashSet::new();
    // Resolved name -> endpoint of the site holding it, when that site left its name out.
    let mut seen_names: HashMap<String, Option<&str>> = HashMap::new();
    let mut remote_count = 0usize;
    for site in sites {
        if site.endpoint.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "site endpoint is required"));
        }
        PeerConnection::try_from(site)?;
        let endpoint_key = site_identity_key(&site.endpoint);
        if !seen.insert(endpoint_key) {
            return Err(s3_error!(InvalidRequest, "duplicate site endpoint `{}`", site.endpoint));
        }
        // Removal addresses sites by name, and naming this site removes the whole configuration here,
        // so two sites under one name would let a removal meant for a peer dissolve the topology.
        // A site that leaves its name out still gets one, so the resolved names are what must differ.
        let name = resolved_add_site_name(state, local_peer, site);
        let unnamed = site.name.trim().is_empty().then_some(site.endpoint.as_str());
        if let Some(holder_unnamed) = seen_names.insert(name.clone(), unnamed) {
            return Err(match unnamed.or(holder_unnamed) {
                Some(endpoint) => s3_error!(
                    InvalidRequest,
                    "duplicate site name `{name}`: site `{endpoint}` has no name in the request and resolves to it; name it explicitly"
                ),
                None => s3_error!(InvalidRequest, "duplicate site name `{name}`"),
            });
        }

        if same_identity_endpoint(&site.endpoint, &local_peer.endpoint) {
            continue;
        }
        remote_count += 1;
        if site.access_key.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "accessKey is required for site `{}`", site.endpoint));
        }
        if site.secret_key.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "secretKey is required for site `{}`", site.endpoint));
        }
    }

    if remote_count == 0 {
        return Err(s3_error!(InvalidRequest, "at least one remote site is required"));
    }

    Ok(())
}

/// The web console's "Set Up Site Replication" flow sends only the remote peer(s) and omits the
/// local deployment from the add payload. The add preflight requires the local deployment to be
/// present (`validate_add_preflight_topology`), so inject the local site when the payload does not
/// already include it. `mc admin replicate add` includes every site (matched here by endpoint
/// identity), so this is a no-op for the CLI. The local site carries no credentials — they are not
/// required for the local peer (`validate_add_sites` skips credential checks for it).
fn ensure_local_site_present(sites: &mut Vec<PeerSite>, local_peer: &PeerInfo) {
    if sites
        .iter()
        .any(|site| same_identity_endpoint(&site.endpoint, &local_peer.endpoint))
    {
        return;
    }
    sites.insert(
        0,
        PeerSite {
            name: local_peer.name.clone(),
            endpoint: local_peer.endpoint.clone(),
            access_key: String::new(),
            secret_key: String::new(),
            skip_tls_verify: local_peer.skip_tls_verify,
            ca_cert_pem: local_peer.ca_cert_pem.clone(),
        },
    );
}

/// The local peer an `add` request works with, and the request completed with the local site.
///
/// The web console's "Set Up Site Replication" omits the local deployment from the payload, so it is
/// injected for the add preflight (a no-op for `mc`, which lists every site).
///
/// The local site then takes the name the request states for it. Its record is otherwise named after
/// the stored state or, on a first add, after its endpoint host, while every other site takes the
/// requested name: the site receiving `add` would be the only one the operator's name does not reach,
/// on itself and on every peer it sends the join to. A request that leaves the name empty keeps the
/// current one.
///
/// Requested names are trimmed here, once, before anything reads them: validation and removal
/// compare trimmed names, so a stored name with surrounding whitespace could not be removed by
/// name, and a whitespace-only name would replace the current one with a blank.
fn local_peer_for_add(local_endpoint: String, state: &SiteReplicationState, sites: &mut Vec<PeerSite>) -> PeerInfo {
    for site in sites.iter_mut() {
        let trimmed = site.name.trim();
        if trimmed.len() != site.name.len() {
            site.name = trimmed.to_string();
        }
    }
    let mut local_peer = local_peer_at_endpoint(local_endpoint, state);
    ensure_local_site_present(sites, &local_peer);
    if let Some(site) = sites
        .iter()
        .find(|site| same_identity_endpoint(&site.endpoint, &local_peer.endpoint))
        && !site.name.is_empty()
    {
        local_peer.name = site.name.clone();
    }
    local_peer
}

fn idp_settings_value(settings: &IDPSettings) -> S3Result<serde_json::Value> {
    serde_json::to_value(settings)
        .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize IDP settings failed: {e}")))
}

/// The merge-critical facts of one bucket a site reported in its add
/// preflight metainfo. The configs arrive as the `build_sr_info` wire form
/// (base64-encoded XML); an undecodable config fails the preflight instead of
/// defaulting, so corruption cannot admit an unsafe merge.
fn add_preflight_bucket_compat(endpoint: &str, bucket: &str, info: &SRBucketInfo) -> S3Result<AddPreflightBucketCompat> {
    let versioning_enabled = info
        .versioning
        .as_deref()
        .map(|raw| {
            deserialize::<VersioningConfiguration>(&decode_bucket_meta_wire_value(raw))
                .map(|config| config.enabled())
                .map_err(|e| {
                    s3_error!(
                        InvalidRequest,
                        "site `{endpoint}` reported an unreadable versioning config for bucket `{bucket}`: {e}"
                    )
                })
        })
        .transpose()?
        .unwrap_or(false);
    let object_lock_enabled = info
        .object_lock_config
        .as_deref()
        .map(|raw| {
            deserialize::<ObjectLockConfiguration>(&decode_bucket_meta_wire_value(raw))
                .map(|config| config.enabled())
                .map_err(|e| {
                    s3_error!(
                        InvalidRequest,
                        "site `{endpoint}` reported an unreadable object-lock config for bucket `{bucket}`: {e}"
                    )
                })
        })
        .transpose()?
        .unwrap_or(false);
    Ok(AddPreflightBucketCompat {
        versioning_enabled,
        object_lock_enabled,
    })
}

fn add_preflight_info_from_sr_info(
    site: &PeerSite,
    info: SRInfo,
    idp_settings: IDPSettings,
) -> S3Result<SiteReplicationAddPreflightInfo> {
    let buckets = info
        .buckets
        .iter()
        .map(|(bucket, bucket_info)| {
            add_preflight_bucket_compat(&site.endpoint, bucket, bucket_info).map(|compat| (bucket.clone(), compat))
        })
        .collect::<S3Result<BTreeMap<_, _>>>()?;
    Ok(SiteReplicationAddPreflightInfo {
        name: if info.name.is_empty() { site.name.clone() } else { info.name },
        endpoint: site.endpoint.clone(),
        deployment_id: info.deployment_id,
        enabled: info.enabled,
        buckets,
        peer_deployment_ids: info.state.peers.keys().cloned().collect(),
        idp_settings: idp_settings_value(&idp_settings)?,
    })
}

fn local_add_preflight_info<'a>(
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    local_site: &'a PeerSite,
) -> BoxFuture<'a, S3Result<SiteReplicationAddPreflightInfo>> {
    Box::pin(
        async move { add_preflight_info_from_sr_info(local_site, build_sr_info(state, local_peer).await?, local_idp_settings()) },
    )
}

async fn add_management_connection(
    site: &PeerSite,
    admission: Option<&add_v5::Admission>,
    probe_data: bool,
) -> S3Result<(PeerConnection, Uuid)> {
    match admission {
        Some(add) => add.connection(site, probe_data).await,
        None => admin_endpoint::site_add_management_connection(site).await,
    }
}

fn remote_add_preflight_info<'a>(
    site: &'a PeerSite,
    admission: Option<&'a add_v5::Admission>,
) -> BoxFuture<'a, S3Result<SiteReplicationAddPreflightInfo>> {
    Box::pin(async move {
        let (connection, registered_deployment) = add_management_connection(site, admission, true).await?;
        let client = site_replication_client_for(&connection).await?;
        let info_body = PeerAdminRequest::get(&connection, "/rustfs/admin/peer/v5/siteReplication/metadata", &site.access_key)
            .with_client(&client)
            .send_get(&site.secret_key)
            .await?;
        let info: SRInfo = serde_json::from_slice(&info_body).map_err(|e| {
            S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                format!("invalid site replication metainfo from `{}`: {e}", site.endpoint),
            )
        })?;
        admin_endpoint::require_same_deployment(registered_deployment, &info.deployment_id)?;

        let idp_body = PeerAdminRequest::get(
            &connection,
            "/rustfs/admin/peer/v5/siteReplication/identityProviderSettings",
            &site.access_key,
        )
        .with_client(&client)
        .send_get(&site.secret_key)
        .await?;
        let idp_settings: IDPSettings = serde_json::from_slice(&idp_body).map_err(|e| {
            S3Error::with_message(
                S3ErrorCode::InvalidRequest,
                format!("invalid site replication IDP settings from `{}`: {e}", site.endpoint),
            )
        })?;

        add_preflight_info_from_sr_info(site, info, idp_settings)
    })
}

/// Preflight every site in an add request while the lifecycle lock is held.
/// Probes run concurrently (matching the other peer fan-outs in this file):
/// k unreachable sites cost roughly one peer request timeout, not k of them.
/// Results (and the first error, if any) are reported in request order.
fn add_preflight_infos<'a>(
    sites: &'a [PeerSite],
    current_state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    admission: Option<&'a add_v5::Admission>,
) -> BoxFuture<'a, S3Result<Vec<SiteReplicationAddPreflightInfo>>> {
    async move {
        futures::future::join_all(sites.iter().map(|site| async move {
            if same_identity_endpoint(&site.endpoint, &local_peer.endpoint) {
                local_add_preflight_info(current_state, local_peer, site).await
            } else {
                remote_add_preflight_info(site, admission).await
            }
        }))
        .await
        .into_iter()
        .collect()
    }
    .boxed()
}

/// The first field at which a peer's reported IDP settings diverge from the
/// local ones, named so an operator can act on the rejection instead of
/// re-deriving the comparison (rustfs#7003). Values are reported except for
/// credential-derived leaves, which are named but never echoed.
fn idp_settings_difference(local: &serde_json::Value, peer: &serde_json::Value) -> Option<String> {
    // Only scalars are echoed: a nested object may carry credential-derived
    // leaves whose own field name never reaches `path`.
    fn scalar(value: &serde_json::Value) -> Option<String> {
        match value {
            serde_json::Value::String(text) => Some(text.clone()),
            serde_json::Value::Object(_) | serde_json::Value::Array(_) => None,
            other => Some(other.to_string()),
        }
    }

    fn presence(value: &serde_json::Value) -> &'static str {
        if value.is_null() { "absent" } else { "set" }
    }

    fn walk(path: &str, local: &serde_json::Value, peer: &serde_json::Value) -> Option<String> {
        if local == peer {
            return None;
        }

        if let (serde_json::Value::Object(local_fields), serde_json::Value::Object(peer_fields)) = (local, peer) {
            let keys: BTreeSet<&String> = local_fields.keys().chain(peer_fields.keys()).collect();
            for key in keys {
                let child_path = if path.is_empty() {
                    key.to_string()
                } else {
                    format!("{path}.{key}")
                };
                let difference = walk(
                    &child_path,
                    local_fields.get(key).unwrap_or(&serde_json::Value::Null),
                    peer_fields.get(key).unwrap_or(&serde_json::Value::Null),
                );
                if difference.is_some() {
                    return difference;
                }
            }
        }

        let field = if path.is_empty() { "<root>" } else { path };
        if field.to_ascii_lowercase().contains("secret") {
            return Some(format!("`{field}` differs (values redacted)"));
        }
        match (scalar(local), scalar(peer)) {
            (Some(local), Some(peer)) => Some(format!("`{field}` differs (local `{local}`, peer `{peer}`)")),
            _ => Some(format!("`{field}` differs (local {}, peer {})", presence(local), presence(peer))),
        }
    }

    walk("", local, peer)
}

fn validate_add_preflight_topology(infos: &[SiteReplicationAddPreflightInfo], local_peer: &PeerInfo) -> S3Result<()> {
    let mut deployment_ids = HashSet::new();
    let mut local_seen = false;
    let mut non_empty_sites = Vec::new();
    let local_idp = infos
        .iter()
        .find(|info| info.deployment_id == local_peer.deployment_id)
        .map(|info| &info.idp_settings);

    for info in infos {
        if info.deployment_id.trim().is_empty() {
            return Err(s3_error!(InvalidRequest, "site `{}` did not report deploymentID", info.endpoint));
        }
        if !deployment_ids.insert(info.deployment_id.clone()) {
            return Err(s3_error!(
                InvalidRequest,
                "duplicate deploymentID `{}` in site replication add request",
                info.deployment_id
            ));
        }
        if info.deployment_id == local_peer.deployment_id {
            local_seen = true;
        }
        if !info.buckets.is_empty() {
            non_empty_sites.push(info.name.clone());
        }
    }

    if !local_seen {
        return Err(s3_error!(
            InvalidRequest,
            "site replication add request must include the local deployment"
        ));
    }

    let Some(local_idp) = local_idp else {
        return Err(s3_error!(
            InvalidRequest,
            "local IDP settings unavailable for site replication add preflight"
        ));
    };
    for info in infos {
        if let Some(difference) = idp_settings_difference(local_idp, &info.idp_settings) {
            return Err(s3_error!(
                InvalidRequest,
                "IDP settings mismatch for site `{}`: {difference}",
                info.endpoint
            ));
        }
    }

    if non_empty_sites.len() > 1 {
        validate_nonempty_add_bucket_compatibility(infos)?;
        info!(
            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
            result = "nonempty_sites_admitted",
            non_empty_sites = %non_empty_sites.join(", "),
            "admin site replication state"
        );
    }

    let requested: BTreeSet<String> = infos.iter().map(|info| info.deployment_id.clone()).collect();
    // A request may form the requested group, finish forming it, or grow one existing group: list
    // every member of that group plus new sites. A grow that fails part way leaves the sites it
    // reached on the requested group and the rest on the group as it was, so every site that reports
    // a group must report either the requested one or one and the same earlier group, contained in
    // the request and listing the site itself. A group reaching beyond the request, a second earlier
    // group (two groups merged, or members disagreeing on theirs) and a site missing from the group
    // it reports are refused.
    let mut earlier_group: Option<(&SiteReplicationAddPreflightInfo, &BTreeSet<String>)> = None;
    for info in infos
        .iter()
        .filter(|info| info.enabled && !info.peer_deployment_ids.is_empty())
    {
        let group = &info.peer_deployment_ids;
        if *group == requested {
            continue;
        }
        let consistent = group.contains(&info.deployment_id)
            && group.is_subset(&requested)
            && earlier_group.is_none_or(|(_, earlier)| earlier == group);
        if !consistent {
            return Err(s3_error!(
                InvalidRequest,
                "site `{}` is already configured with a different site replication peer set",
                info.endpoint
            ));
        }
        earlier_group = Some((info, group));
    }

    // An earlier group is grown only by one of its members, whether that member still reports it or
    // already took the requested group from an interrupted grow: the join carries the receiving
    // site's records of the current members, and a site outside the group (one that never joined
    // it, or a new site that took the grown group) holds no authoritative copy of them.
    if let Some((reporter, earlier)) = earlier_group {
        let local_is_member = infos.iter().any(|info| {
            info.deployment_id == local_peer.deployment_id
                && info.enabled
                && !info.peer_deployment_ids.is_empty()
                && earlier.contains(&info.deployment_id)
        });
        if !local_is_member {
            return Err(s3_error!(
                InvalidRequest,
                "site `{}` is already configured with a different site replication peer set; only a site currently in that \
                 group can grow it",
                reporter.endpoint
            ));
        }
    }

    Ok(())
}

/// Operator recovery guidance for a rejected add between sites that both hold
/// data — the only supported path is to empty one side and let a resync copy
/// the objects back (rustfs/backlog#2070).
const NONEMPTY_ADD_RECOVERY_HINT: &str = "to pair these sites, delete the conflicting bucket (or its data) on all but one \
     site, re-run `replicate add`, then run `replicate resync` from the surviving site to restore the objects";

/// Admission check for an add in which more than one requested site holds
/// data — the DR re-pair case: two sites that were unpaired (or never
/// finished a removal) both keep their buckets, and the historical
/// unconditional "only one site may hold data" rejection made `replicate
/// remove` a one-way door (rustfs/backlog#2070).
///
/// The add is admitted when every bucket name held by MORE than one requested
/// site is provably safe to merge through the existing backfill/resync
/// convergence:
///
/// - versioning must be Enabled on every holder: replication into a versioned
///   bucket lands as another version, so a same-key object from the peer
///   never destroys the local copy — while on an unversioned holder it would
///   silently replace the only copy;
/// - object-lock enablement must match across holders: lock cannot be toggled
///   after bucket creation, so a mismatch never converges, and replicating
///   locked objects into a lock-less bucket would strip their WORM guarantee.
///
/// A bucket held by a single site carries no merge risk — the post-add
/// backfill creates it on the peers exactly as the historical
/// one-non-empty-site path always has.
fn validate_nonempty_add_bucket_compatibility(infos: &[SiteReplicationAddPreflightInfo]) -> S3Result<()> {
    let mut holders: BTreeMap<&str, Vec<(&SiteReplicationAddPreflightInfo, AddPreflightBucketCompat)>> = BTreeMap::new();
    for info in infos {
        for (bucket, compat) in &info.buckets {
            holders.entry(bucket.as_str()).or_default().push((info, *compat));
        }
    }

    for (bucket, holders) in holders {
        let [(first, first_compat), rest @ ..] = holders.as_slice() else {
            continue;
        };
        if rest.is_empty() {
            continue;
        }
        if let Some((conflicting, _)) = rest
            .iter()
            .find(|(_, compat)| compat.object_lock_enabled != first_compat.object_lock_enabled)
        {
            let (enabled_on, disabled_on) = if first_compat.object_lock_enabled {
                (&first.name, &conflicting.name)
            } else {
                (&conflicting.name, &first.name)
            };
            return Err(s3_error!(
                InvalidRequest,
                "bucket `{bucket}` has object lock enabled on site `{enabled_on}` but not on site `{disabled_on}`, and \
                 object lock cannot be changed after bucket creation; {NONEMPTY_ADD_RECOVERY_HINT}"
            ));
        }
        if let Some((unversioned, _)) = holders.iter().find(|(_, compat)| !compat.versioning_enabled) {
            return Err(s3_error!(
                InvalidRequest,
                "bucket `{bucket}` exists on more than one site but does not have versioning enabled on site `{}`, so \
                 merging could silently overwrite objects; enable versioning on every site holding it, or {NONEMPTY_ADD_RECOVERY_HINT}",
                unversioned.name
            ));
        }
    }

    Ok(())
}

fn site_replication_bootstrap_token(uri: &Uri) -> Option<String> {
    query_pairs(uri).get("bootstrapToken").cloned()
}

fn build_join_peers(
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    sites: Vec<PeerSite>,
    replicate_ilm_expiry: bool,
) -> BTreeMap<String, PeerInfo> {
    let mut peers = BTreeMap::new();
    let mut seen_endpoints = HashSet::new();
    // ILM expiry replication is one setting of the group, in effect while any peer carries it. Add
    // can turn it on but never off (that is an edit), so a grow that leaves the flag out keeps the
    // group's setting on every peer, the local one and the new sites included.
    let replicate_ilm_expiry = replicate_ilm_expiry || (state.enabled() && site_replication_state_replicates_ilm_expiry(state));

    let mut normalized_local = local_peer.clone();
    if let Some(local_site) = sites
        .iter()
        .find(|site| same_identity_endpoint(&site.endpoint, &normalized_local.endpoint))
        && (is_https_endpoint(&local_site.endpoint) || !is_https_endpoint(&normalized_local.endpoint))
    {
        normalized_local.endpoint = local_site.endpoint.clone();
        normalized_local.skip_tls_verify = local_site.skip_tls_verify;
        normalized_local.ca_cert_pem = local_site.ca_cert_pem.clone();
    }
    normalized_local.replicate_ilm_expiry = replicate_ilm_expiry;
    normalized_local = normalize_peer_info(normalized_local);
    seen_endpoints.insert(site_identity_key(&normalized_local.endpoint));
    peers.insert(normalized_local.deployment_id.clone(), normalized_local);

    for site in sites {
        let endpoint_key = site_identity_key(&site.endpoint);
        if !seen_endpoints.insert(endpoint_key) {
            continue;
        }

        let mut peer = existing_peer_for_endpoint(state, &site.endpoint)
            .unwrap_or_else(|| normalize_peer_site(site.clone(), replicate_ilm_expiry));
        peer.endpoint = site.endpoint;
        if !site.name.is_empty() {
            peer.name = site.name;
        }
        peer.skip_tls_verify = site.skip_tls_verify;
        peer.ca_cert_pem = site.ca_cert_pem;
        peer.replicate_ilm_expiry |= replicate_ilm_expiry;
        peer = normalize_peer_info(peer);
        peers.insert(peer.deployment_id.clone(), peer);
    }

    normalize_peer_map_by_identity(peers)
}

fn normalize_join_peers_for_local(local_peer: &PeerInfo, peers: BTreeMap<String, PeerInfo>) -> BTreeMap<String, PeerInfo> {
    let mut normalized = BTreeMap::new();

    for (_, incoming_peer) in peers {
        let mut peer = normalize_peer_info(incoming_peer);
        if same_identity_endpoint(&peer.endpoint, &local_peer.endpoint) {
            peer.deployment_id = local_peer.deployment_id.clone();
            if peer.name.is_empty() {
                peer.name = local_peer.name.clone();
            }
        }
        normalized.insert(peer.deployment_id.clone(), peer);
    }

    if !normalized.contains_key(&local_peer.deployment_id) {
        normalized.insert(local_peer.deployment_id.clone(), local_peer.clone());
    }

    normalize_peer_map_by_identity(normalized)
}

fn initialize_join_peer_sync_state(peers: &mut BTreeMap<String, PeerInfo>, defer_sync_state_enable: bool) {
    if !defer_sync_state_enable {
        mark_unknown_peer_sync_enabled(peers);
    }
}

/// Whether an incoming peer join carries a snapshot this site has already
/// moved past — an unstamped join against a configured site, or one whose
/// `updated_at` is not newer. Applying it would roll the local view back to
/// the older topology, so the join is answered as a no-op (MinIO-compatible
/// behaviour, kept verbatim from the pre-transaction handler).
fn join_request_is_superseded(state: &SiteReplicationState, incoming_updated_at: Option<OffsetDateTime>) -> bool {
    let Some(current_updated_at) = state.updated_at else {
        return false;
    };
    incoming_updated_at.is_none_or(|incoming_updated_at| incoming_updated_at <= current_updated_at)
}

/// Adopt an accepted peer join: the sending site's snapshot replaces the local
/// topology wholesale.
///
/// The peer-edit high-water marks are deliberately KEPT. Wiping them here
/// would reopen the exact window the fence closes: every join fan-out (adds
/// AND service-account rotations deliver `SRPeerJoin` to existing peers)
/// would discard live marks, letting a stalled older edit from a peer that
/// never left roll a record back. The one case a kept mark misfences — a
/// site removed while unreachable rejoining with a restarted generation
/// counter — already misfences its ordinary edits identically (pre-existing
/// since the fence landed) and needs an epoch in the fence to fix, not a
/// blanket reset. Marks of origins that left AND were observed leaving are
/// dropped on load by `parse_site_replication_state`.
fn apply_peer_join(
    state: &mut SiteReplicationState,
    local_peer: &PeerInfo,
    join_req: SRPeerJoinReq,
    defer_sync_state_enable: bool,
) {
    if !join_req.svc_acct_access_key.is_empty() {
        state.service_account_access_key = join_req.svc_acct_access_key;
    }
    if !join_req.svc_acct_parent.is_empty() {
        state.service_account_parent = join_req.svc_acct_parent;
    }
    state.updated_at = join_req.updated_at.or_else(|| Some(OffsetDateTime::now_utc()));
    state.peers = normalize_join_peers_for_local(local_peer, join_req.peers);
    initialize_join_peer_sync_state(&mut state.peers, defer_sync_state_enable);
    state.sync_state_initialized = true;
    // An accepted join supersedes a half-finished removal this site started:
    // the sender's snapshot IS the new topology, while the pending record only
    // exists to keep notifying peers about the OLD one. Leaving it set is what
    // kept a recovered site rejecting every peer bucket-op forever —
    // `SRPeerBucketOpsHandler` short-circuits on `pending_remove` BEFORE it
    // consults `enabled()`, so a successful re-add restored the topology on
    // both sides while replication stayed dead (rustfs/rustfs#5963).
    //
    // Safe against a concurrent removal: `SiteReplicationRemoveHandler` and
    // the join admission both hold the lifecycle guard, so a join is only ever
    // admitted before that handler starts or after it has returned.
    //
    // Deliberately NOT cleared here: the peer-edit high-water marks (see this
    // function's doc comment) — those fence edit ordering, not lifecycle.
    state.pending_remove = None;
    state.name = state
        .peers
        .get(&local_peer.deployment_id)
        .map(|peer| peer.name.clone())
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| local_peer.name.clone());
}

fn reconcile_peer_with_actual_identity(mut state: SiteReplicationState, actual_peer: PeerInfo) -> SiteReplicationState {
    let mut actual_peer = normalize_peer_info(actual_peer);
    if let Some(requested_peer) = state
        .peers
        .values()
        .find(|peer| same_identity_endpoint(&peer.endpoint, &actual_peer.endpoint))
    {
        actual_peer.skip_tls_verify = requested_peer.skip_tls_verify;
        actual_peer.ca_cert_pem = requested_peer.ca_cert_pem.clone();
    }
    state
        .peers
        .retain(|_, peer| !same_identity_endpoint(&peer.endpoint, &actual_peer.endpoint));
    state.peers.insert(actual_peer.deployment_id.clone(), actual_peer);
    state.peers = normalize_peer_map_by_identity(state.peers);
    state
}

fn set_site_replicator_service_account_secret<'a>(parent_user: &'a str, secret_key: String) -> BoxFuture<'a, S3Result<String>> {
    async move {
        let Some(iam_sys) = current_iam_handle() else {
            return Err(s3_error!(InvalidRequest, "iam not init"));
        };

        let access_key = SITE_REPLICATOR_SERVICE_ACCOUNT.to_string();

        if iam_sys.get_service_account(&access_key).await.is_ok() {
            iam_sys
                .update_service_account(
                    &access_key,
                    UpdateServiceAccountOpts {
                        session_policy: Some(site_replicator_service_account_policy()?),
                        secret_key: Some(secret_key.clone()),
                        name: None,
                        description: None,
                        expiration: None,
                        status: None,
                        parent_user: None,
                        allow_site_replicator_account: true,
                    },
                )
                .await
                .map_err(ApiError::from)?;
        } else {
            iam_sys
                .new_service_account(
                    parent_user,
                    None,
                    NewServiceAccountOpts {
                        session_policy: Some(site_replicator_service_account_policy()?),
                        access_key: access_key.clone(),
                        secret_key: secret_key.clone(),
                        name: None,
                        description: None,
                        expiration: None,
                        allow_site_replicator_account: true,
                        claims: None,
                        status: None,
                    },
                )
                .await
                .map_err(ApiError::from)?;
        }

        Ok(access_key)
    }
    .boxed()
}

fn ensure_site_replicator_service_account<'a>(
    parent_user: &'a str,
    rotate_secret: bool,
) -> BoxFuture<'a, S3Result<(String, String)>> {
    async move {
        let Some(iam_sys) = current_iam_handle() else {
            return Err(s3_error!(InvalidRequest, "iam not init"));
        };

        let access_key = SITE_REPLICATOR_SERVICE_ACCOUNT.to_string();
        let existing_secret = iam_sys.get_site_replicator_service_account_secret(&access_key).await.ok();
        let secret_key = if rotate_secret {
            rustfs_credentials::gen_secret_key(40)
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("generate secret key failed: {e}")))?
        } else if let Some(secret_key) = existing_secret {
            secret_key
        } else {
            rustfs_credentials::gen_secret_key(40)
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("generate secret key failed: {e}")))?
        };

        set_site_replicator_service_account_secret(parent_user, secret_key.clone()).await?;

        Ok((access_key, secret_key))
    }
    .boxed()
}

/// Whether a bucket target is one this site's own peer topology produced.
///
/// Bucket targets are writable by anyone holding `admin:SetBucketTarget`, so a target that
/// merely carries the `site-replicator-0` access key proves nothing: an attacker with only
/// that permission could plant a secret of their choosing and have reconciliation recreate
/// the broadly privileged replication account with it. Require the target to name a peer in
/// the persisted state *and* to point at that peer's recorded endpoint, which is state only
/// `replicate add`/`edit` can write.
fn bucket_target_matches_configured_peer(target: &BucketTarget, state: &SiteReplicationState) -> bool {
    let Some(deployment_id) = bucket_target_deployment_id(target) else {
        return false;
    };
    state
        .peers
        .get(&deployment_id)
        .is_some_and(|peer| bucket_target_endpoint(target) == canonical_endpoint(&peer.endpoint))
}

/// Recover the shared site-replication secret from a bucket target belonging to a configured
/// peer.
///
/// Every site-replication bucket target stores the `site-replicator-0` credentials in
/// `BUCKET_TARGETS_FILE`, which is not encrypted with the root credentials. That makes it the
/// one local copy that survives a root-credential change, so it can reseed the IAM account
/// when the IAM record itself became unreadable.
///
/// Returns `None` unless every matching target agrees on the secret: disagreement means at
/// least one was written by something other than this site's own reconciliation, and picking
/// either would be a guess.
fn site_replicator_secret_from_bucket_targets<'a>(
    access_key: &'a str,
    state: &'a SiteReplicationState,
) -> BoxFuture<'a, Option<String>> {
    Box::pin(async move {
        let store = current_object_store_handle()?;
        let buckets = store.list_bucket(&BucketOptions::default()).await.ok()?;
        let mut recovered: Option<String> = None;

        for bucket in buckets {
            if crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
                continue;
            }
            let Ok(targets) = metadata_sys::list_bucket_targets(&bucket.name).await else {
                continue;
            };
            for target in targets.targets {
                if target.target_type != BucketTargetType::ReplicationService
                    || !bucket_target_matches_configured_peer(&target, state)
                {
                    continue;
                }
                let Some(credentials) = target.credentials.as_ref() else {
                    continue;
                };
                if credentials.access_key != access_key || credentials.secret_key.is_empty() {
                    continue;
                }
                match &recovered {
                    Some(seen) if seen != &credentials.secret_key => return None,
                    Some(_) => {}
                    None => recovered = Some(credentials.secret_key.clone()),
                }
            }
        }

        recovered
    })
}

/// Whether the parent recorded in site-replication state can actually back a service account.
///
/// Repairing against a parent that does not exist would produce an account no policy path can
/// resolve, so a missing parent means "leave the current binding alone and report it".
fn site_replicator_parent_is_usable(parent: &str) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        if rustfs_iam::is_root_access_key(parent) {
            return true;
        }
        match current_iam_handle() {
            Some(iam_sys) => iam_sys.get_user_info(parent).await.is_ok(),
            None => false,
        }
    })
}

/// Whether an IAM lookup failure means the account is absent or unreadable, as opposed to a
/// transient store failure. Only the former may trigger a reseed from bucket targets.
fn is_missing_service_account_error(err: &rustfs_iam::error::Error) -> bool {
    matches!(
        err,
        rustfs_iam::error::Error::NoSuchAccount(_)
            | rustfs_iam::error::Error::NoSuchServiceAccount(_)
            | rustfs_iam::error::Error::NoSuchUser(_)
            | rustfs_iam::error::Error::ConfigNotFound
    )
}

/// Reconcile the local `site-replicator-0` account against the persisted site-replication
/// state, repairing the two drifts that no other code path can undo.
///
/// `update_service_account` cannot rewrite `parent_user`, so once the account is bound to a
/// parent that a root-credential change invalidated, every later `replicate add` takes the
/// update branch and preserves the stale binding forever. Worse, IAM records encrypted with
/// the previous root secret fail to decrypt and surface as "no such account", which silently
/// disables every control-plane push while `replicate info` still reports the site enabled.
/// Both used to require deleting and recreating the account by hand.
fn reconcile_site_replicator_service_account() -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        // Read-only against the state: `load_site_replication_state` takes the
        // object read lock on its own, and everything after it is IAM work.
        let state = load_site_replication_state().await?;
        if !state.enabled() || state.service_account_access_key != SITE_REPLICATOR_SERVICE_ACCOUNT {
            return Ok(());
        }

        let Some(iam_sys) = current_iam_handle() else {
            return Err(s3_error!(InvalidRequest, "iam not init"));
        };

        let parent_user = state.service_account_parent.clone();
        if parent_user.is_empty() {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "service_account_parent_unknown",
                "admin site replication state"
            );
            return Ok(());
        }

        let access_key = SITE_REPLICATOR_SERVICE_ACCOUNT;
        let session_policy = site_replicator_service_account_policy()?;
        let reason = match iam_sys.get_site_replicator_service_account_secret(access_key).await {
            Ok(_) => {
                // Never rebuild on an unread parent: `unwrap_or_default` here would compare an
                // empty string against a real parent and repair a healthy account on every boot.
                let Ok((credentials, stored_policy)) = iam_sys.get_service_account(access_key).await else {
                    return Ok(());
                };
                if credentials.parent_user == parent_user {
                    if site_replicator_policy_is_current(stored_policy.as_ref()).await {
                        return Ok(());
                    }

                    iam_sys
                        .update_service_account(
                            access_key,
                            UpdateServiceAccountOpts {
                                session_policy: Some(session_policy),
                                secret_key: None,
                                name: None,
                                description: None,
                                expiration: None,
                                status: None,
                                parent_user: None,
                                allow_site_replicator_account: true,
                            },
                        )
                        .await
                        .map_err(ApiError::from)?;
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "service_account_repaired",
                        reason = "outdated_policy",
                        parent = %parent_user,
                        "admin site replication state"
                    );
                    return Ok(());
                }

                if !site_replicator_parent_is_usable(&parent_user).await {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "service_account_parent_missing",
                        reason = "stale_parent",
                        parent = %parent_user,
                        "admin site replication state"
                    );
                    return Ok(());
                }

                // The record is intact and may be authenticating replication traffic right now,
                // so rebind it in place. Deleting first would open a window — however brief —
                // where a crash or a storage error leaves the site with no replication account
                // at all, which is worse than the stale binding being repaired.
                iam_sys
                    .update_service_account(
                        access_key,
                        UpdateServiceAccountOpts {
                            session_policy: Some(session_policy),
                            secret_key: None,
                            name: None,
                            description: None,
                            expiration: None,
                            status: None,
                            parent_user: Some(parent_user.clone()),
                            allow_site_replicator_account: true,
                        },
                    )
                    .await
                    .map_err(ApiError::from)?;
                "stale_parent"
            }
            // Only a genuinely absent or unreadable account may be reseeded from a bucket
            // target. A transient store error must not trigger a rewrite of a live account.
            Err(err) if is_missing_service_account_error(&err) => {
                let Some(secret) = site_replicator_secret_from_bucket_targets(access_key, &state).await else {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "service_account_unrecoverable",
                        error = ?err,
                        "admin site replication state"
                    );
                    return Ok(());
                };

                if !site_replicator_parent_is_usable(&parent_user).await {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "service_account_parent_missing",
                        reason = "account_unreadable",
                        parent = %parent_user,
                        "admin site replication state"
                    );
                    return Ok(());
                }

                // Nothing readable to preserve, so creation is the whole repair — there is no
                // delete to leave a gap behind.
                iam_sys
                    .new_service_account(
                        &parent_user,
                        None,
                        NewServiceAccountOpts {
                            session_policy: Some(session_policy),
                            access_key: access_key.to_string(),
                            secret_key: secret,
                            name: None,
                            description: None,
                            expiration: None,
                            allow_site_replicator_account: true,
                            claims: None,
                            status: None,
                        },
                    )
                    .await
                    .map_err(ApiError::from)?;
                "account_unreadable"
            }
            Err(err) => return Err(ApiError::from(err).into()),
        };

        warn!(
            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
            result = "service_account_repaired",
            reason,
            parent = %parent_user,
            "admin site replication state"
        );

        Ok(())
    })
}

/// Rebuild every replicated bucket's outbound rules and targets from the current peer set.
///
/// A bucket whose `site-repl-*` rule was overwritten by a peer's config points at this very
/// deployment and replicates nothing. Nothing else revisits an existing bucket — the rule
/// builders only run on bucket creation, peer bucket-ops and metadata pushes — so without a
/// pass here an upgraded site keeps the broken rules until someone recreates the bucket.
/// Reconciliation is a no-op write-wise when the rules already match.
fn reconcile_site_replication_buckets() -> BoxFuture<'static, S3Result<()>> {
    async move {
        let Some(runtime) = runtime_site_replication_targets().await? else {
            return Ok(());
        };
        let Some(store) = current_object_store_handle() else {
            return Ok(());
        };
        let buckets = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;

        for bucket in buckets {
            if crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
                continue;
            }
            if let Err(err) = ensure_site_replication_bucket_setup_with_runtime(&bucket.name, &runtime).await {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    bucket = %bucket.name,
                    result = "bucket_reconcile_failed",
                    error = ?err,
                    "admin site replication state"
                );
                continue;
            }

            // Once per bucket per pass, so an operator sees a rule that resolves to nothing
            // without the replication hot path logging it for every object. Reconciliation
            // cannot fix this case: the rules are right and the peer endpoint is not reachable.
            if let Ok(metadata) = metadata_sys::get(&bucket.name).await
                && !site_replication_targets_online(&bucket.name, &metadata.replication_config_xml).await
            {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    bucket = %bucket.name,
                    result = "replication_target_offline",
                    "a site replication rule has no usable remote target; objects for it are not replicating"
                );
            }
        }

        Ok(())
    }
    .boxed()
}

/// Repair drifted site-replication wiring: the service account first, since the bucket pass
/// signs its targets with that account's secret.
///
/// Registered into the infra-layer scheduler (`site_replication_reconcile`) rather than
/// called from it, so startup never has to reach up into this layer.
///
/// Never runs inside a multi-phase operation. Two mechanisms are needed: the lifecycle lock
/// covers add and remove, while an endpoint refresh commits bucket targets and peer state in
/// separate steps *without* holding that lock (`SiteReplicationEditHandler`), so a tick
/// landing between them would rewrite the targets from the stale endpoint. The pending marker
/// in the persisted state, read after the lock is held, closes that window.
///
/// Waits for the lock instead of trying it once. The retry drain's period divides this one's
/// and both timers start together, so every tick of this pass coincides with a drain that is
/// holding the lock for its admission check. Giving up there skipped every pass after startup,
/// and only this pass replays IAM and bucket-metadata snapshots to a peer that came back.
fn site_replication_reconcile_prerequisites_ready() -> BoxFuture<'static, bool> {
    Box::pin(async move {
        if current_iam_handle().is_none() || current_object_store_handle().is_none() {
            return false;
        }
        if rustfs_site_replication::admin_endpoint::migrate_site_admin_revisions(&crate::site_replication::HOST)
            .await
            .is_err()
        {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "management_revision_migration_failed",
                "admin site replication state"
            );
            return false;
        }
        if let Err(err) = migrate_collapsed_retry_queue_paths().await {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "retry_queue_migration_failed",
                error = ?err,
                "admin site replication state"
            );
            return false;
        }
        true
    })
}

fn reconcile_site_replication_retry_drain(_shutdown: CancellationToken) -> BoxFuture<'static, ()> {
    Box::pin(async {
        let Some(lifecycle) = SiteReplicationLifecycleGuard::try_acquire() else {
            return;
        };
        if !site_replication_reconcile_prerequisites_ready().await {
            return;
        }
        match load_site_replication_state().await {
            Ok(state) => {
                if state.pending_endpoint_refresh.is_some() || state.pending_rotation.is_some() || state.removal_pending() {
                    return;
                }
            }
            Err(_) => return,
        }
        // Admission above observes a lifecycle-stable state. The lightweight
        // drain itself handles only idempotent bucket setup, reloads state
        // under the distributed repair lock, and shares that lock with bucket
        // deletion. Do not hold this process-local guard across peer I/O: an
        // outage recovery must not make admin add/edit/remove time out.
        drop(lifecycle);
        drain_site_replication_retry_queue_lightweight().await;
    })
}

fn reconcile_site_replication_wiring(shutdown: CancellationToken) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        // The lightweight drain can take the same lock on this tick. Wait for
        // brief contention so it cannot delay snapshot replay by another interval.
        // Observe shutdown during lock admission, before any repair writes.
        let acquired = tokio::select! {
            biased;
            _ = shutdown.cancelled() => return,
            acquired = SiteReplicationLifecycleGuard::acquire() => acquired,
        };
        let Ok(lifecycle) = acquired else {
            return;
        };

        // The scheduler starts before IAM and the object store are guaranteed ready (IAM
        // bootstrap may still be recovering), so an early tick returns quietly instead of
        // logging a failure for every reconciler.
        if !site_replication_reconcile_prerequisites_ready().await {
            return;
        }

        match load_site_replication_state().await {
            Ok(state) => {
                if state.enabled() && state.iam_marks_since.is_none() {
                    // Any write sets it. After an upgrade there may be none before the first change arrives late.
                    let _ = update_site_replication_state(|_| Ok(())).await;
                }
                if !state.early_user_policies.is_empty() {
                    attach_waiting_user_policies().await;
                }
                if let Some(pending_endpoint_refresh) = state.pending_endpoint_refresh.clone() {
                    resume_pending_endpoint_refresh(&state, &pending_endpoint_refresh).await;
                    // The bucket reconciler below rewrites targets from the
                    // topology, which is exactly what this refresh is in the
                    // middle of changing, so it still waits for the next pass.
                    // The retry queue does not: it replays per-peer deliveries
                    // against the endpoints currently committed in state, and a
                    // refresh that cannot finish - a peer that never comes back
                    // - must not also stall replay to the healthy peers.
                    drop(lifecycle);
                    drain_site_replication_retry_queue().await;
                    return;
                }
                // A wedged rotation is worse than a wedged removal: the local
                // secret is already switched, so until the join lands every
                // outbound peer push signs with a secret the peers reject and
                // every inbound peer request carries a secret this site
                // rejects — both replication directions are dead. Nothing
                // else re-drives it; push it forward like the removal below.
                if let Some(pending_rotation) = state.pending_rotation.clone() {
                    resume_pending_rotation(&state, &pending_rotation).await;
                    return;
                }
                // A removal whose peers were unreachable is the one pending
                // marker that nothing else re-drives, and it wedges the site
                // while it sits there. Push it forward here rather than giving
                // up the round (rustfs/rustfs#5963). The reconcilers below
                // still skip this round either way: the topology is only
                // settled once the removal clears, and the next tick sees it.
                if let Some(pending) = state.pending_remove_v2.as_ref() {
                    if let Err(err) = resume_site_removal_v2(pending).await {
                        warn!(event = EVENT_ADMIN_SITE_REPLICATION_STATE, component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION, result = "decommission_resume_failed",
                            error = %err, "site replication decommission resume failed");
                    }
                    return;
                }
                if let Some(pending_remove) = state.pending_remove.clone() {
                    resume_pending_remove(&state, &pending_remove).await;
                    return;
                }
            }
            // Unreadable state is reported by the reconcilers below; do not double-log here.
            Err(_) => return,
        }

        if let Err(err) = reconcile_site_replicator_service_account().await {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "service_account_reconcile_failed",
                error = ?err,
                "admin site replication state"
            );
        }
        if let Err(err) = reconcile_site_replication_buckets().await {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "bucket_reconcile_failed",
                error = ?err,
                "admin site replication state"
            );
        }
        // The retry path re-checks membership from distributed state before
        // each request; release lifecycle before a potentially large replay.
        drop(lifecycle);
        drain_site_replication_retry_queue().await;
    })
}

fn send_site_replication_bootstrap_plan<'a>(
    peer: &'a PeerInfo,
    service_account_access_key: &'a str,
    service_account_secret_key: &'a str,
    plan: &'a SiteReplicationBootstrapPlan,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let transport = PeerTransport::for_runtime_peer(peer).await?;
        for item in &plan.iam_items {
            PeerAdminRequest::put(
                &transport.connection,
                "/rustfs/admin/peer/v5/siteReplication/iamItem",
                service_account_access_key,
            )
            .with_client(&transport.client)
            .send_with_retry_event(peer, service_account_secret_key, item)
            .await?;
        }

        let empty = serde_json::json!({});
        for path in &plan.bucket_make_ops {
            PeerAdminRequest::put(&transport.connection, path, service_account_access_key)
                .with_client(&transport.client)
                .send_with_retry_event(peer, service_account_secret_key, &empty)
                .await?;
        }

        for item in &plan.bucket_items {
            PeerAdminRequest::put(
                &transport.connection,
                "/rustfs/admin/peer/v5/siteReplication/bucketMetadata",
                service_account_access_key,
            )
            .with_client(&transport.client)
            .send_with_retry_event(peer, service_account_secret_key, item)
            .await?;
        }

        for path in &plan.bucket_configure_ops {
            PeerAdminRequest::put(&transport.connection, path, service_account_access_key)
                .with_client(&transport.client)
                .send_with_retry_event(peer, service_account_secret_key, &empty)
                .await?;
        }

        Ok(())
    })
}

fn bootstrap_existing_metadata_after_add<'a>(
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    service_account_secret_key: &'a str,
) -> BoxFuture<'a, SiteReplicationErrorSummary> {
    async move {
        let info = match build_sr_info(state, local_peer).await {
            Ok(info) => info,
            Err(err) => {
                let mut errors = SiteReplicationErrorSummary::default();
                errors.push(format!("local snapshot failed: {err}"));
                return errors;
            }
        };
        let plan = match build_site_replication_bootstrap_plan(&info).await {
            Ok(plan) => plan,
            Err(err) => {
                let mut errors = SiteReplicationErrorSummary::default();
                errors.push(format!("bootstrap plan failed: {err}"));
                return errors;
            }
        };

        let mut errors = SiteReplicationErrorSummary::default();
        for peer in state.peers.values() {
            if peer.deployment_id == local_peer.deployment_id || same_identity_endpoint(&peer.endpoint, &local_peer.endpoint) {
                continue;
            }

            if let Err(err) =
                send_site_replication_bootstrap_plan(peer, &state.service_account_access_key, service_account_secret_key, &plan)
                    .await
            {
                let detail = summarize_peer_error_detail(&err.to_string());
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    peer = %peer.endpoint,
                    error = %detail,
                    "site replication bootstrap metadata sync failed"
                );
                errors.push(format!("{}: {detail}", peer.endpoint));
            }
        }

        errors
    }
    .boxed()
}

/// The OpenID half of the IDP settings a site reports to its site-replication
/// peers, built from the active OIDC configuration snapshot and the site's own
/// region.
fn open_id_settings(providers: Vec<(String, OpenIDProviderSettings)>, region: String) -> OpenIDSettings {
    // `region` qualifies the provider identities, not the site: a site
    // without OpenID must report the empty settings in every region, or the
    // peer comparison in `validate_add_preflight_topology` would reject two
    // sites whose IDP configuration is identically absent (rustfs#7003).
    if providers.is_empty() {
        return OpenIDSettings::default();
    }

    let mut providers = providers;
    let claim_provider_index = providers
        .iter()
        .position(|(provider_id, _)| provider_id == "default")
        .unwrap_or_default();
    let (_, claim_provider) = providers.remove(claim_provider_index);
    let mut settings = OpenIDSettings {
        enabled: true,
        region,
        claim_provider,
        ..Default::default()
    };

    for (provider_id, provider_settings) in providers {
        settings.roles.insert(provider_id, provider_settings);
    }

    settings
}

fn open_id_settings_from_snapshot(snapshot: &rustfs_iam::oidc::OidcSiteReplicationSnapshot, region: String) -> OpenIDSettings {
    let providers = snapshot
        .providers()
        .iter()
        .map(|provider| {
            (
                provider.provider_id.clone(),
                OpenIDProviderSettings {
                    claim_name: provider.claim_name.clone(),
                    claim_userinfo_enabled: false,
                    role_policy: provider.role_policy.clone(),
                    client_id: provider.client_id.clone(),
                    hashed_client_secret: provider.hashed_client_secret.clone(),
                },
            )
        })
        .collect();

    open_id_settings(providers, region)
}

fn local_idp_settings() -> IDPSettings {
    let mut settings = IDPSettings::default();
    let region = current_region().map(|region| region.to_string()).unwrap_or_default();
    settings.open_id = current_oidc_config_query()
        .map(|query| open_id_settings_from_snapshot(&query.site_replication_snapshot(), region))
        .unwrap_or_default();

    let (ldap, ldap_configs) = load_ldap_idp_settings();
    settings.ldap = ldap;
    settings.ldap_configs = ldap_configs;
    settings
}

fn filter_sr_info(mut info: SRInfo, opts: &SRStatusOptions) -> SRInfo {
    if opts.include_all_defaults() {
        return info;
    }

    let include_buckets =
        opts.buckets || opts.metrics || matches!(opts.entity, SREntityType::Bucket | SREntityType::IlmExpiryRule);
    if !include_buckets {
        info.buckets.clear();
        info.replication_cfg.clear();
    } else if opts.entity == SREntityType::Bucket && !opts.entity_value.is_empty() {
        info.buckets.retain(|name, _| name == &opts.entity_value);
        info.replication_cfg.retain(|name, _| name == &opts.entity_value);
    }

    let include_policies = opts.policies || opts.entity == SREntityType::Policy;
    if !include_policies {
        info.policies.clear();
    } else if opts.entity == SREntityType::Policy && !opts.entity_value.is_empty() {
        info.policies.retain(|name, _| name == &opts.entity_value);
    }

    let include_users = opts.users || opts.entity == SREntityType::User;
    if !include_users {
        info.user_info_map.clear();
        info.user_policies.clear();
    } else if opts.entity == SREntityType::User && !opts.entity_value.is_empty() {
        info.user_info_map.retain(|name, _| name == &opts.entity_value);
        info.user_policies.retain(|name, _| name == &opts.entity_value);
    }

    let include_groups = opts.groups || opts.entity == SREntityType::Group;
    if !include_groups {
        info.group_desc_map.clear();
        info.group_policies.clear();
    } else if opts.entity == SREntityType::Group && !opts.entity_value.is_empty() {
        info.group_desc_map.retain(|name, _| name == &opts.entity_value);
        info.group_policies.retain(|name, _| name == &opts.entity_value);
    }

    let include_ilm_expiry = opts.ilm_expiry_rules || opts.entity == SREntityType::IlmExpiryRule;
    if !include_ilm_expiry {
        info.ilm_expiry_rules.clear();
    } else if opts.entity == SREntityType::IlmExpiryRule && !opts.entity_value.is_empty() {
        info.ilm_expiry_rules.retain(|name, _| name == &opts.entity_value);
    }

    info
}

/// Resolve one peer's downtime and last-seen from the replication heartbeat.
///
/// The heartbeat already tracks every remote endpoint it replicates to
/// (`EpHealth`, refreshed every `RUSTFS_REPL_HEALTH_CHECK_INTERVAL_MS`), so
/// these come from real observations instead of being synthesized per request.
/// `reachable` is the caller's live probe for this status call and wins over
/// the heartbeat's cached flag, which can lag by up to one probe interval.
///
/// An endpoint the heartbeat has never seen (no replication target points at
/// it yet) yields zero downtime rather than a fabricated outage.
fn peer_health_metric(endpoint: &str, reachable: bool) -> BoxFuture<'_, (i64, Option<OffsetDateTime>)> {
    Box::pin(async move {
        let fallback = (0, reachable.then(OffsetDateTime::now_utc));

        let Ok(url) = Url::parse(endpoint) else {
            return fallback;
        };
        let Some(health) = BucketTargetSys::get().endpoint_health(&url).await else {
            return fallback;
        };

        let total_downtime_ns = i64::try_from(health.offline_duration.as_nanos()).unwrap_or(i64::MAX);
        let last_online = if reachable {
            Some(OffsetDateTime::now_utc())
        } else {
            health.last_online
        };

        (total_downtime_ns, last_online)
    })
}

/// Assemble one peer's metric entry from already-resolved inputs.
///
/// Split out of [`build_metrics_summary`] so the local/remote and
/// reachable/unreachable matrix stays unit-testable without a live replication
/// stats handle or a populated heartbeat map.
fn peer_metric_entry(
    deployment_id: &str,
    endpoint: &str,
    is_local: bool,
    reachable: bool,
    (total_downtime_ns, last_online): (i64, Option<OffsetDateTime>),
    local_counters: (i64, i64),
    local_failures: TimedErrStats,
) -> SRMetric {
    let (replica_size, replica_count) = local_counters;

    SRMetric {
        deployment_id: deployment_id.to_string(),
        endpoint: endpoint.to_string(),
        online: reachable,
        total_downtime_ns,
        last_online,
        // Replication counters are node-local: they describe traffic this node
        // handled, so they belong only on the local entry. Copying them onto
        // remote entries would double-count them cluster-wide.
        replicated_size: if is_local { replica_size } else { 0 },
        replicated_count: if is_local { replica_count } else { 0 },
        failed: if is_local { local_failures } else { TimedErrStats::default() },
        ..Default::default()
    }
}

fn site_failure_stats(node: &crate::storage::storage_api::ReplicationSiteMetricsSnapshot) -> TimedErrStats {
    TimedErrStats {
        last_minute: RStat {
            count: node.failed_last_minute_count as f64,
            bytes: node.failed_last_minute_bytes,
        },
        last_hour: RStat {
            count: node.failed_last_hour_count as f64,
            bytes: node.failed_last_hour_bytes,
        },
        totals: RStat {
            count: node.failed_count as f64,
            bytes: node.failed_bytes,
        },
        ..Default::default()
    }
}

fn build_metrics_summary<'a>(
    local_peer: &'a PeerInfo,
    peers: &'a BTreeMap<String, PeerInfo>,
    reachable_peers: &'a HashSet<String>,
) -> BoxFuture<'a, SRMetricsSummary> {
    Box::pin(async move {
        let Some(stats) = current_replication_stats_handle() else {
            return SRMetricsSummary::default();
        };

        let node = stats.site_metrics_snapshot().await;
        let failures = site_failure_stats(&node);
        let mut metrics = BTreeMap::new();

        // Emit an entry for every peer, not just the local one. An operator reading
        // this page needs to know whether the *remote* site is reachable; reporting
        // only "I am online" made a peer outage invisible here, so a site could be
        // down for minutes while the status page stayed green.
        for (deployment_id, peer) in peers {
            let is_local = deployment_id == &local_peer.deployment_id;
            let reachable = is_local || reachable_peers.contains(deployment_id);
            let health = peer_health_metric(&peer.endpoint, reachable).await;

            metrics.insert(
                deployment_id.clone(),
                peer_metric_entry(
                    deployment_id,
                    &peer.endpoint,
                    is_local,
                    reachable,
                    health,
                    (node.replica_size, node.replica_count),
                    failures.clone(),
                ),
            );
        }

        // A peer map that somehow omits the local deployment must still report the
        // local counters rather than silently dropping them.
        metrics.entry(local_peer.deployment_id.clone()).or_insert_with(|| SRMetric {
            deployment_id: local_peer.deployment_id.clone(),
            endpoint: local_peer.endpoint.clone(),
            online: true,
            last_online: Some(OffsetDateTime::now_utc()),
            replicated_size: node.replica_size,
            replicated_count: node.replica_count,
            failed: failures,
            ..Default::default()
        });

        SRMetricsSummary {
            active_workers: WorkerStat {
                curr: node.active_workers_curr,
                avg: node.active_workers_avg,
                max: node.active_workers_max,
            },
            replica_size: node.replica_size,
            replica_count: node.replica_count,
            queued: InQueueMetric {
                curr: qstat(node.queued_curr_count, node.queued_curr_bytes),
                avg: qstat(node.queued_avg_count, node.queued_avg_bytes),
                max: qstat(node.queued_max_count, node.queued_max_bytes),
            },
            in_progress: InProgressMetric::default(),
            proxied: ReplProxyMetric {
                get_total: non_negative_u64(node.proxy_get_total),
                head_total: non_negative_u64(node.proxy_head_total),
                get_failed_total: non_negative_u64(node.proxy_get_failed),
                head_failed_total: non_negative_u64(node.proxy_head_failed),
                put_tag_total: non_negative_u64(node.proxy_put_tag_total),
                put_tag_failed_total: non_negative_u64(node.proxy_put_tag_failed),
                get_tag_total: non_negative_u64(node.proxy_get_tag_total),
                get_tag_failed_total: non_negative_u64(node.proxy_get_tag_failed),
                remove_tag_total: non_negative_u64(node.proxy_delete_tag_total),
                remove_tag_failed_total: non_negative_u64(node.proxy_delete_tag_failed),
            },
            metrics,
            uptime: node.uptime,
            ..Default::default()
        }
    })
}

fn sr_metainfo_path(uri: &Uri) -> String {
    uri.query()
        .map(|query| format!("/rustfs/admin/peer/v5/siteReplication/metadata?{query}"))
        .unwrap_or_else(|| "/rustfs/admin/peer/v5/siteReplication/metadata".to_string())
}

fn fetch_peer_sr_info<'a>(
    peer: &'a PeerInfo,
    state: &'a SiteReplicationState,
    service_account_secret_key: &'a str,
    uri: &'a Uri,
) -> BoxFuture<'a, S3Result<SRInfo>> {
    Box::pin(async move {
        if state.service_account_access_key.is_empty() || service_account_secret_key.is_empty() {
            return Err(s3_error!(InvalidRequest, "site replication service account is not configured"));
        }

        let connection = runtime_peer_admin_connection(peer).await?;
        let body = PeerAdminRequest::get(&connection, &sr_metainfo_path(uri), &state.service_account_access_key)
            .send_get(service_account_secret_key)
            .await?;

        serde_json::from_slice(&body).map_err(|e| {
            S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("parse site replication metainfo from {} failed: {e}", peer.endpoint),
            )
        })
    })
}

fn string_config_mismatch<'a>(values: impl Iterator<Item = Option<&'a String>>, total_sites: usize) -> (usize, bool) {
    let mut present = 0usize;
    let mut first: Option<&String> = None;
    let mut mismatch = false;

    for value in values.flatten() {
        present += 1;
        if let Some(first) = first {
            mismatch |= first != value;
        } else {
            first = Some(value);
        }
    }

    (present, present > 0 && (present < total_sites || mismatch))
}

fn value_config_mismatch<'a>(values: impl Iterator<Item = Option<&'a Value>>, total_sites: usize) -> (usize, bool) {
    let mut present = 0usize;
    let mut first: Option<Value> = None;
    let mut mismatch = false;

    for value in values.flatten() {
        present += 1;
        let value = canonical_status_json(value);
        if let Some(first) = &first {
            mismatch |= first != &value;
        } else {
            first = Some(value);
        }
    }

    (present, present > 0 && (present < total_sites || mismatch))
}

fn canonical_status_json(value: &Value) -> Value {
    match value {
        Value::Array(items) if items.iter().all(Value::is_string) => {
            let mut items = items.clone();
            items.sort_by(|left, right| left.as_str().cmp(&right.as_str()));
            Value::Array(items)
        }
        Value::Array(items) => Value::Array(items.iter().map(canonical_status_json).collect()),
        Value::Object(map) => Value::Object(
            map.iter()
                .map(|(key, value)| (key.clone(), canonical_status_json(value)))
                .collect(),
        ),
        _ => value.clone(),
    }
}

fn site_replication_rule_complete(rule: &PersistedReplicationRule, owner_deployment_id: &str) -> bool {
    let delete_marker_enabled = rule
        .delete_marker_replication
        .as_ref()
        .and_then(|delete_marker| delete_marker.status.as_ref())
        .is_some_and(|status| status == Status::ENABLED.as_str());
    let delete_enabled = rule
        .delete_replication
        .as_ref()
        .is_some_and(|delete| delete.status == Status::ENABLED.as_str());
    let existing_object_enabled = rule
        .existing_object_replication
        .as_ref()
        .is_some_and(|existing| existing.status == Status::ENABLED.as_str());
    let replica_modifications_enabled = rule
        .source_selection_criteria
        .as_ref()
        .and_then(|criteria| criteria.replica_modifications.as_ref())
        .is_some_and(|replica_modifications| replica_modifications.status == Status::ENABLED.as_str());

    // A rule whose destination ARN names the site that holds it can never replicate:
    // `reconcile_site_replication_bucket_targets` skips the local peer, so no bucket
    // target backs that ARN and every object is dropped. Two sites holding byte-identical
    // configs used to satisfy this check while exactly one of them could push.
    let points_at_remote_site = replication_target_arn_deployment_id(&rule.destination.bucket)
        .is_some_and(|deployment_id| deployment_id != owner_deployment_id);

    rule.id.as_deref().is_some_and(|id| id.starts_with("site-repl-"))
        && rule.status == Status::ENABLED.as_str()
        && points_at_remote_site
        && delete_marker_enabled
        && delete_enabled
        && existing_object_enabled
        && replica_modifications_enabled
}

fn site_replication_config_mismatch<'a>(
    values: impl Iterator<Item = (&'a str, Option<&'a String>)>,
    total_sites: usize,
) -> (usize, bool) {
    let values = values
        .filter_map(|(deployment_id, value)| value.map(|value| (deployment_id, value)))
        .collect::<Vec<_>>();
    let present = values.len();
    if present == 0 {
        return (0, false);
    }
    if present != total_sites {
        return (present, true);
    }

    let expected_rules = total_sites.saturating_sub(1);
    let replicated = values.iter().all(|(deployment_id, raw)| {
        // `raw` is the wire form produced by build_sr_info, i.e. base64-encoded XML
        // (raw_config_to_base64). Decode it before XML-parsing — parsing the base64 text
        // directly always fails, which would falsely report every replicated bucket as
        // out-of-sync ("0/N Buckets in sync"). decode_bucket_meta_wire_value falls back to
        // the raw bytes when the value is not base64, so plain-XML callers still work.
        let xml = decode_bucket_meta_wire_value(raw);
        deserialize::<PersistedReplicationConfiguration>(&xml).is_ok_and(|config| {
            config.rules.len() == expected_rules
                && config
                    .rules
                    .iter()
                    .all(|rule| site_replication_rule_complete(rule, deployment_id))
        })
    });

    (present, !replicated)
}

fn merge_bucket_status_info(status: &mut SRStatusInfo, site_infos: &BTreeMap<String, SRInfo>, opts: &SRStatusOptions) {
    if !(opts.include_all_defaults() || opts.buckets || opts.entity == SREntityType::Bucket) {
        return;
    }

    let total_sites = site_infos.len();
    let mut bucket_names = BTreeMap::<String, ()>::new();
    for info in site_infos.values() {
        for bucket_name in info.buckets.keys() {
            if opts.entity == SREntityType::Bucket && !opts.entity_value.is_empty() && bucket_name != &opts.entity_value {
                continue;
            }
            bucket_names.insert(bucket_name.clone(), ());
        }
    }

    for bucket_name in bucket_names.keys() {
        let bucket_values = site_infos.values().map(|info| info.buckets.get(bucket_name));
        let present_buckets = bucket_values.clone().filter(|bucket| bucket.is_some()).count();
        let (tag_count, tag_mismatch) = string_config_mismatch(
            site_infos
                .values()
                .map(|info| info.buckets.get(bucket_name).and_then(|bucket| bucket.tags.as_ref())),
            total_sites,
        );
        let (object_lock_count, object_lock_mismatch) = string_config_mismatch(
            site_infos.values().map(|info| {
                info.buckets
                    .get(bucket_name)
                    .and_then(|bucket| bucket.object_lock_config.as_ref())
            }),
            total_sites,
        );
        let (sse_count, sse_mismatch) = string_config_mismatch(
            site_infos
                .values()
                .map(|info| info.buckets.get(bucket_name).and_then(|bucket| bucket.sse_config.as_ref())),
            total_sites,
        );
        let (versioning_count, versioning_mismatch) = string_config_mismatch(
            site_infos
                .values()
                .map(|info| info.buckets.get(bucket_name).and_then(|bucket| bucket.versioning.as_ref())),
            total_sites,
        );
        let (_, rules_mismatch) = site_replication_config_mismatch(
            site_infos.iter().map(|(deployment_id, info)| {
                (
                    deployment_id.as_str(),
                    info.buckets
                        .get(bucket_name)
                        .and_then(|bucket| bucket.replication_config.as_ref()),
                )
            }),
            total_sites,
        );
        // Well-formed rules on a site that cannot reach the peer behind them replicate
        // nothing, so a site reporting an offline target is out of sync regardless of how
        // its rule set reads. Peers that do not report the field are left out of the verdict.
        let targets_offline = site_infos.values().any(|info| {
            info.buckets
                .get(bucket_name)
                .and_then(|bucket| bucket.replication_targets_online)
                == Some(false)
        });
        let replication_mismatch = rules_mismatch || targets_offline;
        let (quota_count, quota_mismatch) = string_config_mismatch(
            site_infos
                .values()
                .map(|info| info.buckets.get(bucket_name).and_then(|bucket| bucket.quota_config.as_ref())),
            total_sites,
        );
        let (cors_count, cors_mismatch) = string_config_mismatch(
            site_infos
                .values()
                .map(|info| info.buckets.get(bucket_name).and_then(|bucket| bucket.cors_config.as_ref())),
            total_sites,
        );
        let (policy_count, policy_mismatch) = value_config_mismatch(
            site_infos
                .values()
                .map(|info| info.buckets.get(bucket_name).and_then(|bucket| bucket.policy.as_ref())),
            total_sites,
        );

        for (deployment_id, info) in site_infos {
            let bucket_info = info.buckets.get(bucket_name);
            let summary = status
                .stats_summary
                .entry(deployment_id.clone())
                .or_insert_with(|| SRSiteSummary {
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                });
            summary.total_buckets_count += 1;
            if present_buckets == total_sites {
                summary.replicated_buckets += 1;
            }
            if tag_count > 0 {
                summary.total_tags_count += 1;
            }
            if !tag_mismatch && tag_count == total_sites {
                summary.replicated_tags += 1;
            }
            if object_lock_count > 0 {
                summary.total_lock_config_count += 1;
            }
            if !object_lock_mismatch && object_lock_count == total_sites {
                summary.replicated_lock_config += 1;
            }
            if sse_count > 0 {
                summary.total_sse_config_count += 1;
            }
            if !sse_mismatch && sse_count == total_sites {
                summary.replicated_sse_config += 1;
            }
            if versioning_count > 0 {
                summary.total_versioning_config_count += 1;
            }
            if !versioning_mismatch && versioning_count == total_sites {
                summary.replicated_versioning_config += 1;
            }
            if quota_count > 0 {
                summary.total_quota_config_count += 1;
            }
            if !quota_mismatch && quota_count == total_sites {
                summary.replicated_quota_config += 1;
            }
            if cors_count > 0 {
                summary.total_cors_config_count += 1;
            }
            if !cors_mismatch && cors_count == total_sites {
                summary.replicated_cors_config += 1;
            }
            if policy_count > 0 {
                summary.total_bucket_policies_count += 1;
            }
            if !policy_mismatch && policy_count == total_sites {
                summary.replicated_bucket_policies += 1;
            }

            status.bucket_stats.entry(bucket_name.clone()).or_default().insert(
                deployment_id.clone(),
                SRBucketStatsSummary {
                    deployment_id: deployment_id.clone(),
                    has_bucket: bucket_info.is_some(),
                    has_tags_set: bucket_info.is_some_and(|bucket| bucket.tags.is_some()),
                    has_object_lock_config_set: bucket_info.is_some_and(|bucket| bucket.object_lock_config.is_some()),
                    has_policy_set: bucket_info.is_some_and(|bucket| bucket.policy.is_some()),
                    has_sse_cfg_set: bucket_info.is_some_and(|bucket| bucket.sse_config.is_some()),
                    has_replication_cfg: bucket_info.is_some_and(|bucket| bucket.replication_config.is_some()),
                    has_quota_cfg_set: bucket_info.is_some_and(|bucket| bucket.quota_config.is_some()),
                    has_cors_cfg_set: bucket_info.is_some_and(|bucket| bucket.cors_config.is_some()),
                    tag_mismatch,
                    versioning_config_mismatch: versioning_mismatch,
                    object_lock_config_mismatch: object_lock_mismatch,
                    policy_mismatch,
                    sse_config_mismatch: sse_mismatch,
                    replication_cfg_mismatch: replication_mismatch && bucket_info.is_some_and(|b| b.replication_config.is_some()),
                    quota_cfg_mismatch: quota_mismatch,
                    cors_cfg_mismatch: cors_mismatch,
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                },
            );
        }
    }
}

fn merge_policy_status_info(status: &mut SRStatusInfo, site_infos: &BTreeMap<String, SRInfo>, opts: &SRStatusOptions) {
    if !(opts.include_all_defaults() || opts.policies || opts.entity == SREntityType::Policy) {
        return;
    }

    let total_sites = site_infos.len();
    let mut policy_names = BTreeMap::<String, ()>::new();
    for info in site_infos.values() {
        for policy_name in info.policies.keys() {
            if opts.entity == SREntityType::Policy && !opts.entity_value.is_empty() && policy_name != &opts.entity_value {
                continue;
            }
            policy_names.insert(policy_name.clone(), ());
        }
    }

    for policy_name in policy_names.keys() {
        let (policy_count, policy_mismatch) = value_config_mismatch(
            site_infos
                .values()
                .map(|info| info.policies.get(policy_name).and_then(|policy| policy.policy.as_ref())),
            total_sites,
        );

        for (deployment_id, info) in site_infos {
            let policy = info.policies.get(policy_name);
            let summary = status
                .stats_summary
                .entry(deployment_id.clone())
                .or_insert_with(|| SRSiteSummary {
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                });
            if policy_count > 0 {
                summary.total_iam_policies_count += 1;
            }
            if !policy_mismatch && policy_count == total_sites {
                summary.replicated_iam_policies += 1;
            }

            status.policy_stats.entry(policy_name.clone()).or_default().insert(
                deployment_id.clone(),
                SRPolicyStatsSummary {
                    deployment_id: deployment_id.clone(),
                    policy_mismatch,
                    has_policy: policy.is_some_and(|policy| policy.policy.is_some()),
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                },
            );
        }
    }
}

fn merge_status_info_for_site(status: &mut SRStatusInfo, deployment_id: &str, info: &SRInfo, opts: &SRStatusOptions) {
    if opts.include_all_defaults() || opts.users || opts.entity == SREntityType::User {
        for name in info.user_info_map.keys() {
            if opts.entity == SREntityType::User && !opts.entity_value.is_empty() && name != &opts.entity_value {
                continue;
            }
            let summary = status
                .stats_summary
                .entry(deployment_id.to_string())
                .or_insert_with(|| SRSiteSummary {
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                });
            summary.total_users_count += 1;
            summary.replicated_users += 1;
            if info.user_policies.contains_key(name) {
                summary.total_user_policy_mapping_count += 1;
                summary.replicated_user_policy_mappings += 1;
            }
            status.user_stats.entry(name.clone()).or_default().insert(
                deployment_id.to_string(),
                SRUserStatsSummary {
                    deployment_id: deployment_id.to_string(),
                    has_user: true,
                    has_policy_mapping: info.user_policies.contains_key(name),
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                },
            );
        }
    }

    if opts.include_all_defaults() || opts.groups || opts.entity == SREntityType::Group {
        for name in info.group_desc_map.keys() {
            if opts.entity == SREntityType::Group && !opts.entity_value.is_empty() && name != &opts.entity_value {
                continue;
            }
            let summary = status
                .stats_summary
                .entry(deployment_id.to_string())
                .or_insert_with(|| SRSiteSummary {
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                });
            summary.total_groups_count += 1;
            summary.replicated_groups += 1;
            if info.group_policies.contains_key(name) {
                summary.total_group_policy_mapping_count += 1;
                summary.replicated_group_policy_mappings += 1;
            }
            status.group_stats.entry(name.clone()).or_default().insert(
                deployment_id.to_string(),
                SRGroupStatsSummary {
                    deployment_id: deployment_id.to_string(),
                    has_group: true,
                    has_policy_mapping: info.group_policies.contains_key(name),
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                },
            );
        }
    }

    if opts.include_all_defaults() || opts.ilm_expiry_rules || opts.entity == SREntityType::IlmExpiryRule {
        for name in info.ilm_expiry_rules.keys() {
            if opts.entity == SREntityType::IlmExpiryRule && !opts.entity_value.is_empty() && name != &opts.entity_value {
                continue;
            }
            let summary = status
                .stats_summary
                .entry(deployment_id.to_string())
                .or_insert_with(|| SRSiteSummary {
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                });
            summary.total_ilm_expiry_rules_count += 1;
            summary.replicated_ilm_expiry_rules += 1;
            status.ilm_expiry_stats.entry(name.clone()).or_default().insert(
                deployment_id.to_string(),
                SRILMExpiryStatsSummary {
                    deployment_id: deployment_id.to_string(),
                    has_ilm_expiry_rules: true,
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                },
            );
        }
    }
}

fn prune_in_sync_status_details(status: &mut SRStatusInfo, opts: &SRStatusOptions) {
    if opts.entity != SREntityType::Bucket {
        status.bucket_stats.retain(|_, deployments| {
            deployments.values().any(|stats| {
                !stats.has_bucket
                    || stats.bucket_marked_deleted
                    || stats.tag_mismatch
                    || stats.versioning_config_mismatch
                    || stats.object_lock_config_mismatch
                    || stats.policy_mismatch
                    || stats.sse_config_mismatch
                    || stats.replication_cfg_mismatch
                    || stats.quota_cfg_mismatch
                    || stats.cors_cfg_mismatch
            })
        });
    }

    if opts.entity != SREntityType::Policy {
        status
            .policy_stats
            .retain(|_, deployments| deployments.values().any(|stats| stats.policy_mismatch));
    }
}

fn peer_states_from_infos(
    site_infos: BTreeMap<String, SRInfo>,
    reachable_peers: &HashSet<String>,
) -> BTreeMap<String, SRStateInfo> {
    // Failed metainfo fetches leave default entries in site_infos for comparison;
    // they must not become fabricated peer state. PeerErrors describes the failure.
    site_infos
        .into_iter()
        .filter(|(deployment_id, _)| reachable_peers.contains(deployment_id))
        .map(|(deployment_id, info)| (deployment_id, info.state))
        .collect()
}

fn build_status_info<'a>(
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    uri: &'a Uri,
) -> BoxFuture<'a, S3Result<SRStatusInfo>> {
    Box::pin(async move {
        let opts = sr_status_options(uri);
        let mut local_info = Some(filter_sr_info(build_sr_info(state, local_peer).await?, &opts));
        let metrics_requested = opts.metrics || opts.include_all_defaults() || opts.entity == SREntityType::Bucket;
        let service_account_secret_key = if state.enabled() && !state.service_account_access_key.is_empty() {
            site_replicator_service_account_secret(&state.service_account_access_key)
                .await
                .ok()
        } else {
            None
        };

        let mut site_infos = BTreeMap::new();
        let mut reachable_peers = HashSet::new();
        let mut peer_errors = BTreeMap::new();
        for (deployment_id, peer) in &state.peers {
            if deployment_id == &local_peer.deployment_id || same_identity_endpoint(&peer.endpoint, &local_peer.endpoint) {
                site_infos.insert(deployment_id.clone(), local_info.take().unwrap_or_default());
                reachable_peers.insert(deployment_id.clone());
                continue;
            }

            match service_account_secret_key.as_deref() {
                Some(secret_key) => match fetch_peer_sr_info(peer, state, secret_key, uri).await {
                    Ok(peer_info) => {
                        site_infos.insert(deployment_id.clone(), filter_sr_info(peer_info, &opts));
                        reachable_peers.insert(deployment_id.clone());
                    }
                    Err(err) => {
                        warn!(
                            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                            peer = %peer.endpoint,
                            result = "peer_metainfo_fetch_failed",
                            error = ?err,
                            "admin site replication state"
                        );
                        peer_errors.insert(deployment_id.clone(), status_peer_error(peer, err.to_string()));
                        site_infos.insert(deployment_id.clone(), SRInfo::default());
                    }
                },
                None => {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        peer = %peer.endpoint,
                        result = "site_replication_service_account_missing",
                        "admin site replication state"
                    );
                    peer_errors.insert(
                        deployment_id.clone(),
                        status_peer_error(peer, "site replication service account secret unavailable".to_string()),
                    );
                    site_infos.insert(deployment_id.clone(), SRInfo::default());
                }
            };
        }

        let max_buckets = site_infos.values().map(|info| info.buckets.len()).max().unwrap_or(0);
        let max_users = site_infos.values().map(|info| info.user_info_map.len()).max().unwrap_or(0);
        let max_groups = site_infos.values().map(|info| info.group_desc_map.len()).max().unwrap_or(0);
        let max_policies = site_infos.values().map(|info| info.policies.len()).max().unwrap_or(0);
        let max_ilm_expiry_rules = site_infos.values().map(|info| info.ilm_expiry_rules.len()).max().unwrap_or(0);

        let mut status = SRStatusInfo {
            enabled: state.enabled(),
            max_buckets,
            max_users,
            max_groups,
            max_policies,
            max_ilm_expiry_rules,
            sites: state.peers.clone(),
            peer_errors,
            pending_operation: pending_operation_for_state(state, local_peer),
            retry_stats: retry_stats_for_state(state),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        };

        for deployment_id in state.peers.keys() {
            status.stats_summary.insert(
                deployment_id.clone(),
                SRSiteSummary {
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                },
            );
        }
        merge_bucket_status_info(&mut status, &site_infos, &opts);
        merge_policy_status_info(&mut status, &site_infos, &opts);
        for (deployment_id, info) in &site_infos {
            merge_status_info_for_site(&mut status, deployment_id, info, &opts);
        }
        prune_in_sync_status_details(&mut status, &opts);

        // Fix 2: derive sync_state from real signals — reachability + replication rule completeness
        // instead of always returning SyncStatus::Unknown as stored in the persisted peer map.
        {
            let peer_has_replication_issue: HashMap<String, bool> = status
                .sites
                .keys()
                .map(|dep_id| {
                    let has_issue = status
                        .bucket_stats
                        .values()
                        .any(|by_dep| by_dep.get(dep_id.as_str()).is_some_and(|s| s.replication_cfg_mismatch));
                    (dep_id.clone(), has_issue)
                })
                .collect();

            for (deployment_id, peer) in status.sites.iter_mut() {
                if !reachable_peers.contains(deployment_id) {
                    peer.sync_state = SyncStatus::Unknown;
                } else if peer_has_replication_issue.get(deployment_id).copied().unwrap_or(false) {
                    peer.sync_state = SyncStatus::Disable;
                } else {
                    peer.sync_state = SyncStatus::Enable;
                }
            }
        }

        if metrics_requested {
            status.metrics = build_metrics_summary(local_peer, &state.peers, &reachable_peers).await;
        }

        if opts.peer_state {
            status.peer_states = peer_states_from_infos(site_infos, &reachable_peers);
        }

        Ok(status)
    })
}

fn merge_add_sites(
    mut state: SiteReplicationState,
    local_peer: PeerInfo,
    sites: Vec<PeerSite>,
    preflight_infos: &[SiteReplicationAddPreflightInfo],
    service_account_access_key: String,
    service_account_parent: String,
    replicate_ilm_expiry: bool,
) -> SiteReplicationState {
    state.name = local_peer.name.clone();
    state.service_account_access_key = service_account_access_key;
    state.service_account_parent = service_account_parent;
    let now = OffsetDateTime::now_utc();
    state.updated_at = Some(if !state.remove_v2_receipts.is_empty() {
        state
            .updated_at
            .filter(|previous| *previous >= now)
            .and_then(|previous| previous.checked_add(time::Duration::nanoseconds(1)))
            .unwrap_or(now)
    } else {
        now
    });
    state.peers = build_join_peers(&state, &local_peer, sites, replicate_ilm_expiry);
    // Every join must carry the verified identities, including peers that
    // have not joined yet. Fixing only the coordinator after each reply
    // leaves the other sites holding endpoint-derived placeholders.
    for info in preflight_infos {
        if let Some(mut peer) = existing_peer_for_endpoint(&state, &info.endpoint) {
            peer.deployment_id = info.deployment_id.clone();
            state = reconcile_peer_with_actual_identity(state, peer);
        }
    }
    state
}

fn update_peer(mut state: SiteReplicationState, incoming: PeerInfo, ilm_expiry_override: Option<bool>) -> SiteReplicationState {
    let name_omitted = incoming.name.is_empty();
    let mut peer = normalize_peer_info(incoming);
    // An older sender may still hold a placeholder after this site has
    // learned the real ID. Do not let that delivery downgrade the identity.
    if peer.deployment_id == deployment_id_for_endpoint(&peer.endpoint)
        && let Some(existing) = state.peers.values().find(|existing| {
            same_identity_endpoint(&existing.endpoint, &peer.endpoint)
                && existing.deployment_id != deployment_id_for_endpoint(&existing.endpoint)
        })
    {
        peer.deployment_id = existing.deployment_id.clone();
    }
    // An edit that omits the name (e.g. `mc admin replicate update --endpoint`)
    // changes the endpoint only. Keep the stored name instead of the one
    // inferred from the new endpoint, or the site is renamed after its host.
    if name_omitted
        && let Some(existing) = state.peers.get(&peer.deployment_id)
        && !existing.name.is_empty()
    {
        peer.name = existing.name.clone();
    }
    // Remove the placeholder before persistence normalizes duplicate
    // endpoints; otherwise map ordering can discard the real identity.
    state.peers.retain(|_, existing| {
        !same_identity_endpoint(&existing.endpoint, &peer.endpoint)
            || existing.deployment_id != deployment_id_for_endpoint(&existing.endpoint)
    });
    if let Some(enabled) = ilm_expiry_override {
        peer.replicate_ilm_expiry = enabled;
    }
    state.updated_at = Some(OffsetDateTime::now_utc());
    state.peers.insert(peer.deployment_id.clone(), peer);
    state
}

fn sync_state_name_for_local_peer(
    mut state: SiteReplicationState,
    local_peer: &PeerInfo,
    incoming: &PeerInfo,
) -> SiteReplicationState {
    if same_identity_endpoint(&incoming.endpoint, &local_peer.endpoint) && !incoming.name.is_empty() {
        state.name = incoming.name.clone();
    }
    state
}

fn edit_state(mut state: SiteReplicationState, incoming: PeerInfo, ilm_expiry_override: Option<bool>) -> SiteReplicationState {
    if let Some(enabled) = ilm_expiry_override {
        for peer in state.peers.values_mut() {
            peer.replicate_ilm_expiry = enabled;
        }
    }

    if !incoming.deployment_id.is_empty() || !incoming.endpoint.is_empty() || !incoming.name.is_empty() {
        state = update_peer(state, incoming, ilm_expiry_override);
    } else {
        state.updated_at = Some(OffsetDateTime::now_utc());
    }

    state
}

fn peer_edit_identity_is_empty(peer: &PeerInfo) -> bool {
    peer.deployment_id.is_empty() && peer.endpoint.is_empty() && peer.name.is_empty()
}

fn peer_edit_has_non_identity_payload(peer: &PeerInfo) -> bool {
    peer.sync_state != SyncStatus::Unknown
        || peer.default_bandwidth.limit != 0
        || peer.default_bandwidth.set
        || peer.default_bandwidth.updated_at.is_some()
        || peer.replicate_ilm_expiry
        || !peer.object_naming_mode.is_empty()
        || peer.skip_tls_verify
        || !peer.ca_cert_pem.is_empty()
        || peer.api_version.is_some()
}

fn apply_internal_peer_edit(
    state: SiteReplicationState,
    local_peer: &PeerInfo,
    incoming: PeerInfo,
    ilm_expiry_override: Option<bool>,
) -> S3Result<SiteReplicationState> {
    if peer_edit_identity_is_empty(&incoming) {
        if ilm_expiry_override.is_none() || peer_edit_has_non_identity_payload(&incoming) {
            return Err(s3_error!(InvalidRequest, "peer identity is required"));
        }
        return Ok(edit_state(state, incoming, ilm_expiry_override));
    }

    validate_proposed_peer(&incoming)?;
    Ok(sync_state_name_for_local_peer(
        update_peer(state, incoming.clone(), ilm_expiry_override),
        local_peer,
        &incoming,
    ))
}

fn peer_endpoint_edit_requested(state: &SiteReplicationState, incoming: &PeerInfo) -> bool {
    !incoming.deployment_id.is_empty() && !incoming.endpoint.is_empty() && state.peers.contains_key(&incoming.deployment_id)
}

fn peer_connection_settings_match(left: &PeerInfo, right: &PeerInfo) -> bool {
    canonical_endpoint(&left.endpoint) == canonical_endpoint(&right.endpoint)
        && left.skip_tls_verify == right.skip_tls_verify
        && left.ca_cert_pem.trim() == right.ca_cert_pem.trim()
}

fn peer_endpoint_refresh_requested(state: &SiteReplicationState, incoming: &PeerInfo) -> bool {
    if !peer_endpoint_edit_requested(state, incoming) {
        return false;
    }
    if let Some(pending) = pending_endpoint_refresh(state) {
        return pending.peer.deployment_id == incoming.deployment_id && peer_connection_settings_match(&pending.peer, incoming);
    }
    state
        .peers
        .get(&incoming.deployment_id)
        .is_some_and(|peer| !peer_connection_settings_match(peer, incoming))
}

/// A persisted refresh journal pins the edit's payload: the commit reads the
/// peer and the ilm-expiry override back out of it, so a re-run cannot change
/// them. Re-running without the flag keeps the pinned value - that is the
/// documented way to redrive a stuck refresh - but a re-run that asks for a
/// different value must be rejected rather than accepted and ignored.
/// The one construction of the concurrent-change error: every writer of a
/// pending refresh re-checks the journal inside its own transaction and
/// reports the same condition when it no longer owns it.
fn endpoint_refresh_state_changed() -> S3Error {
    s3_error!(InvalidRequest, "endpoint target refresh state changed during update")
}

fn endpoint_refresh_ilm_override_conflicts(persisted: &PendingEndpointRefresh, requested: Option<bool>) -> bool {
    requested.is_some() && requested != persisted.ilm_expiry_override
}

fn merge_pending_endpoint_refresh(
    state: &SiteReplicationState,
    candidate: &PendingEndpointRefresh,
    acked_deployment_ids: impl IntoIterator<Item = String>,
) -> S3Result<PendingEndpointRefresh> {
    let mut merged = if let Some(latest) = pending_endpoint_refresh(state) {
        if latest.id != candidate.id
            || latest.peer.deployment_id != candidate.peer.deployment_id
            || !peer_connection_settings_match(&latest.peer, &candidate.peer)
        {
            return Err(endpoint_refresh_state_changed());
        }
        latest
    } else {
        candidate.clone()
    };
    merged
        .acked_deployment_ids
        .extend(candidate.acked_deployment_ids.iter().cloned());
    merged.acked_deployment_ids.extend(acked_deployment_ids);
    Ok(merged)
}

fn internal_endpoint_refresh_already_committed(state: &SiteReplicationState, incoming: &PeerInfo) -> bool {
    pending_endpoint_refresh(state).is_none()
        && state
            .peers
            .get(&incoming.deployment_id)
            .is_some_and(|committed| peer_connection_settings_match(committed, incoming))
}

/// An admin add/edit's precondition, re-evaluated inside the transaction that
/// is about to commit: the topology must still be the one the operation was
/// planned against, and the endpoint refresh must still be the same one (or
/// still absent). The planning snapshot is taken before peer probes and
/// fan-outs, none of which may hold the state-object lock, so only the check
/// inside the committing closure binds — the same check between network
/// stages is advisory, fencing the common race off the side-effect path.
/// `stage` names what was in flight for the operator; a rejected commit is
/// safe to re-run.
fn ensure_edit_precondition(
    state: &SiteReplicationState,
    expected_updated_at: Option<OffsetDateTime>,
    expected_pending_id: Option<&String>,
    stage: &str,
) -> S3Result<()> {
    if state.pending_remove_v2.is_some()
        || state.updated_at != expected_updated_at
        || pending_endpoint_refresh(state).as_ref().map(|pending| &pending.id) != expected_pending_id
    {
        return Err(s3_error!(InvalidRequest, "site replication state changed during {stage}"));
    }
    Ok(())
}

fn set_pending_endpoint_refresh(state: &mut SiteReplicationState, pending: PendingEndpointRefresh) -> S3Result<()> {
    state
        .retry_queue
        .retain(|event| event.path != SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH);
    state.retry_queue.push(SiteReplicationRetryEvent {
        id: pending.id.clone(),
        peer_deployment_id: pending.peer.deployment_id.clone(),
        peer_endpoint: pending.peer.endpoint.clone(),
        path: SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH.to_string(),
        retry_count: 0,
        failed: false,
        last_error: "endpoint target refresh pending".to_string(),
        updated_at: Some(OffsetDateTime::now_utc()),
        edit_generation: None,
        peer_unreachable: false,
        deletions_recorded: false,
    });
    state.pending_endpoint_refresh = Some(pending);
    Ok(())
}

fn clear_pending_endpoint_refresh(state: &mut SiteReplicationState) {
    state.pending_endpoint_refresh = None;
    state
        .retry_queue
        .retain(|event| event.path != SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH);
}

fn endpoint_refresh_target_state(state: &SiteReplicationState, pending: &PendingEndpointRefresh) -> SiteReplicationState {
    let mut target_state = state.clone();
    let peer = normalize_peer_info(pending.peer.clone());
    target_state.peers.insert(peer.deployment_id.clone(), peer);
    target_state
}

fn require_endpoint_refresh(peer: &PeerInfo, status: StatusCode, body: &[u8]) -> S3Result<()> {
    if !peer_capability_response_supported(peer, status, body)? {
        return Err(s3_error!(NotImplemented, "site peer does not support endpoint target refresh"));
    }
    Ok(())
}

fn require_add_peer_tls_capability<'a>(
    sites: &'a [PeerSite],
    local_peer: &'a PeerInfo,
    admission: Option<&'a add_v5::Admission>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if !add_peer_tls_capability_required(sites) {
            return Ok(());
        }

        let remote_sites = peer_tls_capability_probe_sites(sites)
            .into_iter()
            .filter(|site| !same_identity_endpoint(&site.endpoint, &local_peer.endpoint))
            .collect::<Vec<_>>();
        let probes = futures::future::join_all(remote_sites.iter().map(|site| async move {
            let (connection, _) = add_management_connection(site, admission, false).await?;
            let client = site_replication_client_for(&connection).await?;
            PeerAdminRequest::put(&connection, SITE_REPLICATION_PEER_TLS_CAPABILITY_PATH, &site.access_key)
                .with_client(&client)
                .send_raw(&site.secret_key, Some(&()))
                .await
        }))
        .await;
        for (site, probe) in remote_sites.into_iter().zip(probes) {
            let (status, body) = probe?;
            let peer = normalize_peer_site(site.clone(), false);
            if !peer_capability_response_supported(&peer, status, &body)? {
                return Err(s3_error!(
                    InvalidRequest,
                    "site `{}` does not support site replication TLS settings",
                    site.endpoint
                ));
            }
        }
        Ok(())
    })
}

fn require_edit_peer_tls_capability<'a>(
    state: &'a SiteReplicationState,
    proposed: &'a PeerInfo,
    local_peer: &'a PeerInfo,
    access_key: &'a str,
    secret_key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let existing = existing_peer_for_edit(state, proposed);
        if !edit_peer_tls_capability_required(existing, proposed) {
            return Ok(());
        }

        let mut route_peer = proposed.clone();
        if let Some(existing) = existing
            && route_peer.deployment_id != existing.deployment_id
        {
            route_peer.deployment_id = existing.deployment_id.clone();
        }
        let routes = PendingEndpointRefresh {
            peer: route_peer,
            ..Default::default()
        };
        let targets = state
            .peers
            .values()
            .filter(|target| target.deployment_id != local_peer.deployment_id)
            .collect::<Vec<_>>();
        let probes = futures::future::join_all(targets.iter().map(|target| {
            send_endpoint_refresh_admin_request_raw(
                target,
                &routes,
                SITE_REPLICATION_PEER_TLS_CAPABILITY_PATH,
                access_key,
                secret_key,
                &(),
            )
        }))
        .await;
        for (target, probe) in targets.into_iter().zip(probes) {
            let (status, body) = probe?;
            if !peer_capability_response_supported(target, status, &body)? {
                return Err(s3_error!(
                    InvalidRequest,
                    "site `{}` does not support site replication TLS settings",
                    target.endpoint
                ));
            }
        }
        Ok(())
    })
}

// The proposed CA and verification mode apply to S3. The registered management
// listener has its own trust settings, so its signed probe cannot verify this TLS handshake.
async fn probe_peer_data_transport(peer: &PeerInfo) -> S3Result<()> {
    let data = runtime_peer_connection(peer)?;
    let response = site_replication_client_for(&data)
        .await?
        .head(data.endpoint())
        .send()
        .await
        .map_err(|_| s3_error!(InvalidRequest, "cannot connect to site data endpoint with proposed TLS settings"))?;
    if response.status().is_success() || matches!(response.status().as_u16(), 401 | 403) {
        Ok(())
    } else {
        Err(s3_error!(InvalidRequest, "unexpected response from site data endpoint"))
    }
}

fn probe_proposed_peer_tls_transport<'a>(
    peer: &'a PeerInfo,
    access_key: &'a str,
    secret_key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        probe_peer_data_transport(peer).await?;
        let connection = runtime_peer_admin_connection(peer).await?;
        let client = site_replication_client_for(&connection).await?;
        let (status, body) = PeerAdminRequest::put(&connection, SITE_REPLICATION_PEER_TLS_CAPABILITY_PATH, access_key)
            .with_client(&client)
            .send_raw(secret_key, Some(&()))
            .await?;
        if peer_capability_response_supported(peer, status, &body)? {
            Ok(())
        } else {
            Err(s3_error!(
                InvalidRequest,
                "site `{}` does not support site replication TLS settings",
                peer.endpoint
            ))
        }
    })
}

fn endpoint_refresh_peer<'a>(target: &'a PeerInfo, pending: &'a PendingEndpointRefresh) -> &'a PeerInfo {
    if target.deployment_id == pending.peer.deployment_id {
        &pending.peer
    } else {
        target
    }
}

fn endpoint_refresh_remote_targets<'a>(
    routing_peers: &'a BTreeMap<String, PeerInfo>,
    pending: Option<&PendingEndpointRefresh>,
    local_deployment_id: Option<&str>,
) -> Vec<&'a PeerInfo> {
    routing_peers
        .values()
        .filter(|target| {
            local_deployment_id.is_none_or(|deployment_id| deployment_id != target.deployment_id)
                && pending.is_none_or(|pending| !pending.acked_deployment_ids.contains(&target.deployment_id))
        })
        .collect()
}

fn send_endpoint_refresh_admin_request<'a, T: Serialize + Sync>(
    target: &'a PeerInfo,
    pending: &'a PendingEndpointRefresh,
    path: &'a str,
    access_key: &'a str,
    secret_key: &'a str,
    body: &'a T,
) -> BoxFuture<'a, S3Result<Vec<u8>>> {
    Box::pin(async move {
        let (status, response) =
            send_endpoint_refresh_admin_request_raw(target, pending, path, access_key, secret_key, body).await?;
        endpoint_refresh_response(target, status, response)
    })
}

fn endpoint_refresh_response(target: &PeerInfo, status: StatusCode, response: Vec<u8>) -> S3Result<Vec<u8>> {
    if status.is_success() {
        return Ok(response);
    }

    Err(S3Error::with_message(
        S3ErrorCode::InternalError,
        format!("peer {} endpoint target refresh failed with {status}", target.endpoint),
    ))
}

fn send_endpoint_refresh_admin_request_raw<'a, T: Serialize + Sync>(
    target: &'a PeerInfo,
    pending: &'a PendingEndpointRefresh,
    path: &'a str,
    access_key: &'a str,
    secret_key: &'a str,
    body: &'a T,
) -> BoxFuture<'a, S3Result<(StatusCode, Vec<u8>)>> {
    Box::pin(async move {
        let peer = endpoint_refresh_peer(target, pending);
        let transport = PeerTransport::for_runtime_peer(peer).await?;
        send_refresh(&transport, path, access_key, secret_key, body).await
    })
}

async fn send_refresh<T: Serialize + Sync>(
    transport: &PeerTransport,
    path: &str,
    access_key: &str,
    secret_key: &str,
    body: &T,
) -> S3Result<(StatusCode, Vec<u8>)> {
    PeerAdminRequest::put(&transport.connection, path, access_key)
        .with_client(&transport.client)
        .send_raw(secret_key, Some(body))
        .await
}

fn align_peer_edit_deployment_id(state: &SiteReplicationState, incoming: &mut PeerInfo) {
    if incoming.name.is_empty() || state.peers.contains_key(&incoming.deployment_id) {
        return;
    }

    let mut matches = state.peers.values().filter(|peer| peer.name == incoming.name);
    let Some(peer) = matches.next() else {
        return;
    };
    if matches.next().is_none() {
        if same_identity_endpoint(&peer.endpoint, &incoming.endpoint)
            && peer.deployment_id == deployment_id_for_endpoint(&peer.endpoint)
            && !incoming.deployment_id.is_empty()
            && incoming.deployment_id != deployment_id_for_endpoint(&incoming.endpoint)
        {
            return;
        }
        incoming.deployment_id = peer.deployment_id.clone();
    }
}

fn remove_sites(mut state: SiteReplicationState, req: SRRemoveReq) -> SiteReplicationState {
    if req.remove_all {
        state.peers.clear();
        state.resync_status.clear();
        state.retry_queue.clear();
        state.iam_deletion_replays.clear();
        state.iam_deletion_marks.clear();
        state.early_user_policies.clear();
        state.pending_endpoint_refresh = None;
        state.updated_at = Some(OffsetDateTime::now_utc());
        return state;
    }

    if req.site_names.contains(&state.name) {
        state.peers.clear();
        state.resync_status.clear();
        state.retry_queue.clear();
        state.iam_deletion_replays.clear();
        state.iam_deletion_marks.clear();
        state.early_user_policies.clear();
        state.pending_endpoint_refresh = None;
        state.updated_at = Some(OffsetDateTime::now_utc());
        return state;
    }

    let removed_peers = removed_deployment_ids_for_remove_req(&state, &req);
    for deployment_id in &removed_peers {
        state.peers.remove(deployment_id);
        state.resync_status.remove(deployment_id);
    }
    state
        .retry_queue
        .retain(|event| !removed_peers.contains(&event.peer_deployment_id));
    state
        .iam_deletion_replays
        .retain(|record| !removed_peers.contains(&record.peer_deployment_id));
    state
        .resync_status
        .retain(|deployment_id, _| state.peers.contains_key(deployment_id));
    if state
        .pending_endpoint_refresh
        .as_ref()
        .is_some_and(|pending| !state.peers.contains_key(&pending.peer.deployment_id))
    {
        clear_pending_endpoint_refresh(&mut state);
    }
    state.updated_at = Some(OffsetDateTime::now_utc());
    state
}

fn removed_deployment_ids_for_remove_req(state: &SiteReplicationState, req: &SRRemoveReq) -> HashSet<String> {
    if req.remove_all || req.site_names.contains(&state.name) {
        return state.peers.keys().cloned().collect();
    }

    let names: HashSet<&str> = req.site_names.iter().map(String::as_str).collect();
    state
        .peers
        .values()
        .filter(|peer| names.contains(peer.name.as_str()))
        .map(|peer| peer.deployment_id.clone())
        .collect()
}

fn validate_remove_sites_req(state: &SiteReplicationState, req: &SRRemoveReq) -> S3Result<()> {
    if req.remove_all {
        if !req.site_names.is_empty() {
            return Err(s3_error!(InvalidRequest, "sites must be empty when all=true"));
        }
        return Ok(());
    }

    if req.site_names.is_empty() {
        return Err(s3_error!(InvalidRequest, "sites is required when all=false"));
    }

    let mut seen = HashSet::new();
    let names: HashSet<&str> = req
        .site_names
        .iter()
        .map(|name| name.trim())
        .map(|name| {
            if name.is_empty() {
                Err(s3_error!(InvalidRequest, "site name must not be empty"))
            } else if !seen.insert(name.to_string()) {
                Err(s3_error!(InvalidRequest, "duplicate site name `{name}`"))
            } else {
                Ok(name)
            }
        })
        .collect::<S3Result<HashSet<_>>>()?;

    let matches_local = names.contains(state.name.as_str());
    let matches_peer = state.peers.values().any(|peer| names.contains(peer.name.as_str()));
    if !matches_local && !matches_peer {
        return Err(s3_error!(InvalidRequest, "none of the requested sites are configured"));
    }

    Ok(())
}

/// The (origin site, generation) fence an incoming peer edit carries, when the
/// sender stamped one. An unstamped edit (older peer) has no fence and is
/// applied as before.
fn peer_edit_fence(queries: &HashMap<String, String>) -> Option<(String, u64)> {
    let origin = queries
        .get(SITE_REPLICATION_EDIT_ORIGIN_QUERY)
        .filter(|origin| !origin.is_empty())?;
    let generation = queries.get(SITE_REPLICATION_EDIT_GENERATION_QUERY)?.parse::<u64>().ok()?;
    Some((origin.clone(), generation))
}

/// How far below the recorded high-water mark a delivery may sit and still
/// be fenced as stale. The distance a GENUINE superseded delivery can trail
/// its origin's mark is small: retransmissions re-run the sender flow and
/// mint a fresh generation (the retry queue keys on the bare path and never
/// replays a fenced URL), so only an in-flight straggler of the losing
/// fan-out race trails the mark, by delivery latency — minutes at the
/// outside. A mark further above than this window cannot be explained by
/// any genuine race, only by a forged fence (the shared service account
/// lets any peer stamp any origin) or by a persisted clock excursion the
/// origin has since left behind — and fencing on it would silently drop the
/// origin's real edits, so the stale check ignores it instead.
const PEER_EDIT_FENCE_STALENESS_WINDOW_NANOS: u64 = 24 * 60 * 60 * 1_000_000_000;

/// Whether an incoming fence may be honoured, as far as this site can vouch
/// for it. The sender's identity is unverifiable (shared service account),
/// so the check runs over what the receiving state knows: the claimed origin
/// must be a site this state currently replicates with — the same membership
/// rule the load-time mark pruning applies, so every mark recorded behind
/// this check is one a reload would keep — and not this site itself, which
/// never delivers edits to itself. The caller acknowledges an inadmissible
/// fenced request without applying it: after a remove commits, an older
/// in-flight retry from the departed origin must not recreate topology. Old
/// peers remain compatible because their unstamped edits still follow the
/// pre-fence path. The generation itself is NOT bounded here: a genuine
/// origin whose hybrid clock persisted a wall-clock excursion allocates
/// arbitrarily far in the future, and refusing to record its marks would
/// strip the ordering fence from exactly the deliveries that still race —
/// the staleness window on the read side is what defuses forged marks instead.
fn peer_edit_fence_is_admissible(state: &SiteReplicationState, local_deployment_id: &str, fence: &(String, u64)) -> bool {
    let (origin, generation) = fence;
    if origin != local_deployment_id && state.peers.contains_key(origin) {
        return true;
    }
    warn!(
        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
        component = LOG_COMPONENT_ADMIN,
        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
        result = "fence_origin_not_a_remote_peer",
        origin = %origin,
        generation = *generation,
        "ignoring inadmissible peer-edit fence"
    );
    false
}

/// True when a strictly newer edit from the same origin site already landed
/// here. No lock on the sending side can order deliveries issued by two
/// nodes of that site, so ordering is decided here, on the generation the
/// sender allocated under the distributed lock. Equal generations are NOT
/// stale: one edit legitimately fans out several deliveries under a single
/// generation (the ILM-expiry edit sends every peer's record), and a replay of
/// an applied delivery re-applies the same edit idempotently.
///
/// A mark more than [`PEER_EDIT_FENCE_STALENESS_WINDOW_NANOS`] above the
/// delivery is implausible and does NOT fence: the shared service account
/// means any peer can stamp any origin, so a forged `u64::MAX`-scale mark
/// would otherwise silently swallow the origin's genuine edits for good.
/// Bounding the fence by distance instead of by an absolute ceiling keeps
/// ordering intact wherever the origin's clock actually operates — two
/// racing deliveries trail each other by seconds whether the hybrid clock
/// tracks wall time or persists a long-gone excursion far ahead of it —
/// while a mark no genuine race can explain merely downgrades the origin to
/// unfenced (pre-fence) delivery instead of dropping its edits. (One genuine
/// shape does land out here: a plain-counter straggler arriving after its
/// origin's first hybrid-clock edit. It gets the same downgrade — applied
/// unfenced — once, at upgrade time; fencing it instead would silence the
/// mirror case, a hybrid-clock origin downgraded back to the plain counter.)
fn peer_edit_delivery_is_stale(state: &SiteReplicationState, origin: &str, generation: u64) -> bool {
    let Some(applied) = state.applied_edit_generations.get(origin) else {
        return false;
    };
    if *applied <= generation {
        return false;
    }
    if *applied - generation > PEER_EDIT_FENCE_STALENESS_WINDOW_NANOS {
        warn!(
            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
            result = "fence_mark_beyond_staleness_window",
            origin,
            generation,
            applied_mark = *applied,
            "ignoring implausibly distant peer-edit high-water mark"
        );
        return false;
    }
    true
}

fn record_applied_peer_edit_generation(state: &mut SiteReplicationState, origin: &str, generation: u64) {
    let applied = state.applied_edit_generations.entry(origin.to_string()).or_default();
    *applied = (*applied).max(generation);
}

/// The removal's client-facing verdict.
///
/// A fully-notified removal keeps answering with the historical success string,
/// byte for byte, so healthy runs stay wire-identical for every existing
/// client. Only the path that used to LIE — peers that could not be notified,
/// reported as unqualified success while the cluster silently diverged
/// (rustfs/rustfs#5963) — now says `Partial`, matching the vocabulary
/// `SRRotateServiceAccountHandler` already uses for the same situation.
fn site_replication_remove_status(peer_errors: &[String]) -> ReplicateRemoveStatus {
    if peer_errors.is_empty() {
        return ReplicateRemoveStatus {
            status: SITE_REPL_REMOVE_SUCCESS.to_string(),
            err_detail: String::new(),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        };
    }

    let summaries: Vec<String> = peer_errors.iter().map(|error| summarize_peer_error_detail(error)).collect();
    ReplicateRemoveStatus {
        status: SITE_REPL_REMOVE_PARTIAL.to_string(),
        err_detail: summarize_peer_error_detail(&format!(
            "failed to notify {} peer(s): {}",
            summaries.len(),
            summaries.join("; ")
        )),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    }
}

fn status_peer_error(peer: &PeerInfo, detail: String) -> SRPeerError {
    SRPeerError {
        name: peer.name.clone(),
        endpoint: peer.endpoint.clone(),
        error: summarize_peer_error_detail(&detail),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
    }
}

fn pending_operation_for_state(state: &SiteReplicationState, local_peer: &PeerInfo) -> Option<SRPendingOperation> {
    if let Some(pending) = &state.pending_remove_v2 {
        let acked = if pending.commit_decided {
            &pending.committed_peers
        } else {
            &pending.cleaned_peers
        };
        return Some(SRPendingOperation {
            operation: "decommission".to_string(),
            id: pending.plan.id.clone(),
            pending_peers: required_removal_peers(&pending.plan).difference(acked).cloned().collect(),
            acked_peers: acked.iter().cloned().collect(),
            updated_at: Some(pending.plan.topology_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        });
    }
    if let Some(pending) = state.pending_remove.as_ref() {
        let pending_peers = pending_remote_peer_ids(&pending.original_peers, local_peer)
            .into_iter()
            .filter(|deployment_id| !pending.acked_deployment_ids.contains(deployment_id))
            .collect();
        return Some(SRPendingOperation {
            operation: "remove".to_string(),
            id: pending.id.clone(),
            pending_peers,
            acked_peers: pending.acked_deployment_ids.iter().cloned().collect(),
            updated_at: pending.updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        });
    }

    if let Some(pending) = pending_endpoint_refresh(state) {
        let pending_peers = pending_endpoint_refresh_required_peer_ids(state, &pending, local_peer)
            .into_iter()
            .filter(|deployment_id| !pending.acked_deployment_ids.contains(deployment_id))
            .collect();
        return Some(SRPendingOperation {
            operation: "endpoint-refresh".to_string(),
            id: pending.id,
            pending_peers,
            acked_peers: pending.acked_deployment_ids.into_iter().collect(),
            updated_at: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        });
    }

    state.pending_rotation.as_ref().map(|pending| {
        let pending_peers = pending_remote_peer_ids(&pending.peers, local_peer)
            .into_iter()
            .filter(|deployment_id| !pending.acked_deployment_ids.contains(deployment_id))
            .collect();
        SRPendingOperation {
            operation: "rotate-svc-acct".to_string(),
            id: pending.id.clone(),
            pending_peers,
            acked_peers: pending.acked_deployment_ids.iter().cloned().collect(),
            updated_at: pending.updated_at,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }
    })
}

fn pending_remote_peer_ids(peers: &BTreeMap<String, PeerInfo>, local_peer: &PeerInfo) -> BTreeSet<String> {
    peers
        .values()
        .filter(|peer| {
            peer.deployment_id != local_peer.deployment_id && !same_identity_endpoint(&peer.endpoint, &local_peer.endpoint)
        })
        .map(|peer| peer.deployment_id.clone())
        .collect()
}

/// The peers a pending remove / rotation still has to notify: every remote
/// peer that has not acked, with the local site excluded by the same
/// deployment-id-or-endpoint identity [`pending_remote_peer_ids`] finalizes
/// on. The tick-driven `local_peer` carries the node's own listen address
/// rather than the registered site endpoint (and a handler's carries the
/// request `Host`, which behind a load balancer differs too), so an
/// endpoint-only check dialed the site itself, timed out against the
/// lifecycle lock this very request holds, and reported the operation as
/// `Partial` (backlog#2367 A-4).
fn pending_peers_awaiting_notification<'a>(
    peers: &'a BTreeMap<String, PeerInfo>,
    local_peer: &PeerInfo,
    acked_deployment_ids: &BTreeSet<String>,
) -> Vec<&'a PeerInfo> {
    peers
        .values()
        .filter(|peer| {
            peer.deployment_id != local_peer.deployment_id
                && !same_identity_endpoint(&peer.endpoint, &local_peer.endpoint)
                && !acked_deployment_ids.contains(&peer.deployment_id)
        })
        .collect()
}

fn pending_all_remote_peers_acked(
    peers: &BTreeMap<String, PeerInfo>,
    local_peer: &PeerInfo,
    acked_deployment_ids: &BTreeSet<String>,
) -> bool {
    pending_remote_peer_ids(peers, local_peer)
        .iter()
        .all(|deployment_id| acked_deployment_ids.contains(deployment_id))
}

fn pending_endpoint_refresh_required_peer_ids(
    state: &SiteReplicationState,
    pending: &PendingEndpointRefresh,
    local_peer: &PeerInfo,
) -> BTreeSet<String> {
    pending
        .remote_peers
        .values()
        .filter(|peer| {
            state.peers.contains_key(&peer.deployment_id)
                && peer.deployment_id != local_peer.deployment_id
                && !same_identity_endpoint(&peer.endpoint, &local_peer.endpoint)
        })
        .map(|peer| peer.deployment_id.clone())
        .collect()
}

fn pending_endpoint_refresh_is_complete(
    state: &SiteReplicationState,
    pending: &PendingEndpointRefresh,
    local_peer: &PeerInfo,
) -> bool {
    pending_endpoint_refresh_required_peer_ids(state, pending, local_peer)
        .iter()
        .all(|deployment_id| pending.acked_deployment_ids.contains(deployment_id))
}

fn pending_endpoint_refresh_allows_remove(
    state: &SiteReplicationState,
    pending: &PendingEndpointRefresh,
    local_peer: &PeerInfo,
    remove_req: &SRRemoveReq,
) -> bool {
    if remove_req.remove_all || remove_req.site_names.iter().any(|name| name == &local_peer.name) {
        return true;
    }
    let removed = removed_deployment_ids_for_remove_req(state, remove_req);
    pending_endpoint_refresh_required_peer_ids(state, pending, local_peer)
        .difference(&pending.acked_deployment_ids)
        .all(|deployment_id| removed.contains(deployment_id))
}

fn discard_endpoint_refresh_if_target_was_removed(state: &mut SiteReplicationState) {
    if pending_endpoint_refresh(state)
        .as_ref()
        .is_some_and(|pending| !state.peers.contains_key(&pending.peer.deployment_id))
    {
        clear_pending_endpoint_refresh(state);
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum EndpointRefreshPostwriteState {
    Current,
    Superseded,
    TargetRemoved,
}

fn endpoint_refresh_postwrite_state(
    state: &SiteReplicationState,
    pending_id: &str,
    target_deployment_id: &str,
) -> EndpointRefreshPostwriteState {
    if !state.peers.contains_key(target_deployment_id) {
        EndpointRefreshPostwriteState::TargetRemoved
    } else if pending_endpoint_refresh(state).is_some_and(|pending| pending.id == pending_id) {
        EndpointRefreshPostwriteState::Current
    } else {
        EndpointRefreshPostwriteState::Superseded
    }
}

fn push_unique_secret_candidate(candidates: &mut Vec<String>, secret: String) {
    if !secret.is_empty() && !candidates.iter().any(|candidate| candidate == &secret) {
        candidates.push(secret);
    }
}

fn record_pending_rotation_secret_candidate(rotation_id: &str, secret: String) -> BoxFuture<'static, S3Result<()>> {
    let rotation_id = rotation_id.to_string();
    Box::pin(async move {
        if secret.is_empty() {
            return Ok(());
        }

        update_site_replication_state_when_changed(move |state| {
            let Some(pending) = state.pending_rotation.as_mut().filter(|pending| pending.id == rotation_id) else {
                return Ok(StateCommit::Unchanged(()));
            };
            push_unique_secret_candidate(&mut pending.secret_candidates, secret);
            Ok(StateCommit::Changed(()))
        })
        .await
    })
}

fn record_pending_remove_secret_candidate(remove_id: &str, secret: String) -> BoxFuture<'static, S3Result<()>> {
    let remove_id = remove_id.to_string();
    Box::pin(async move {
        if secret.is_empty() {
            return Ok(());
        }

        update_site_replication_topology_when_changed(move |state| {
            let Some(pending) = state.pending_remove.as_mut().filter(|pending| pending.id == remove_id) else {
                return Ok(StateCommit::Unchanged(()));
            };
            push_unique_secret_candidate(&mut pending.secret_candidates, secret);
            Ok(StateCommit::Changed(()))
        })
        .await
    })
}

fn mark_pending_rotation_peer_acked(rotation_id: &str, deployment_id: &str) -> BoxFuture<'static, S3Result<()>> {
    let rotation_id = rotation_id.to_string();
    let deployment_id = deployment_id.to_string();
    Box::pin(async move {
        update_site_replication_state_when_changed(move |state| {
            let Some(pending) = state.pending_rotation.as_mut().filter(|pending| pending.id == rotation_id) else {
                return Ok(StateCommit::Unchanged(()));
            };
            pending.acked_deployment_ids.insert(deployment_id);
            Ok(StateCommit::Changed(()))
        })
        .await
    })
}

fn mark_pending_remove_peer_acked(remove_id: &str, deployment_id: &str) -> BoxFuture<'static, S3Result<()>> {
    let remove_id = remove_id.to_string();
    let deployment_id = deployment_id.to_string();
    Box::pin(async move {
        update_site_replication_topology_when_changed(move |state| {
            let Some(pending) = state.pending_remove.as_mut().filter(|pending| pending.id == remove_id) else {
                return Ok(StateCommit::Unchanged(()));
            };
            pending.acked_deployment_ids.insert(deployment_id);
            Ok(StateCommit::Changed(()))
        })
        .await
    })
}

fn finish_rotation(state: &mut SiteReplicationState, rotation_id: &str, local_peer: &PeerInfo) -> StateCommit<bool> {
    let Some(pending) = state.pending_rotation.as_ref() else {
        return StateCommit::Unchanged(true);
    };
    if pending.id != rotation_id {
        return StateCommit::Unchanged(false);
    }
    if !pending_all_remote_peers_acked(&pending.peers, local_peer, &pending.acked_deployment_ids) {
        return StateCommit::Unchanged(false);
    }

    if let Some(receipt) = state.rotation_receipts.get_mut(rotation_id) {
        receipt.completed_at = Some(OffsetDateTime::now_utc().max(receipt.admitted_at));
    }
    state.pending_rotation = None;
    StateCommit::Changed(true)
}

fn finalize_pending_rotation_if_complete(rotation_id: &str, local_peer: &PeerInfo) -> BoxFuture<'static, S3Result<bool>> {
    let rotation_id = rotation_id.to_string();
    let local_peer = local_peer.clone();
    update_site_replication_state_when_changed(move |state| Ok(finish_rotation(state, &rotation_id, &local_peer)))
}

/// The candidate secrets a rotation push may sign with, in trial order: the
/// persisted candidates recorded by earlier attempts, then the currently
/// installed secret (the pre-rotation one on a fresh drive — peers still hold
/// it, so it must come before the new secret), then the new secret itself.
fn rotation_secret_candidates(pending: &PendingRotation, current_secret: Option<String>) -> Vec<String> {
    let mut candidates = pending.secret_candidates.clone();
    if let Some(current_secret) = current_secret {
        push_unique_secret_candidate(&mut candidates, current_secret);
    }
    push_unique_secret_candidate(&mut candidates, pending.new_secret_key.clone());
    candidates
}

/// Push a half-finished service-account rotation one step forward: install the
/// new secret locally (idempotent), send the rotation join to every peer that
/// has not acked yet, then finalize if that completed the set. Returns the
/// per-peer failures and whether the rotation is now finished.
///
/// Shared by the operator-driven `SRRotateServiceAccountHandler` and the
/// reconcile tick. The tick is what makes this self-healing: a rotation whose
/// join push failed used to sit in `pending_rotation` forever while the local
/// secret was already switched — so both replication directions stayed dead
/// (outbound signed with a secret the peers reject, inbound rejecting the
/// secret the peers still sign with) until an operator re-ran the rotation.
///
/// Callers must hold the lifecycle guard.
fn drive_pending_rotation<'a>(
    pending: &'a PendingRotation,
    local_peer: &'a PeerInfo,
    require_confirmation: bool,
) -> BoxFuture<'a, S3Result<(Vec<String>, bool)>> {
    Box::pin(async move {
        // Capture the still-installed secret BEFORE the overwrite below: on the
        // first drive of a fresh rotation this is the secret the peers hold, and
        // it must be able to sign the join push — with only the new secret as a
        // candidate every peer rejects the push and the rotation wedges.
        let current_secret = site_replicator_service_account_secret(&pending.access_key).await.ok();
        if let Some(current_secret) = current_secret.clone() {
            record_pending_rotation_secret_candidate(&pending.id, current_secret).await?;
        }
        let secret_candidates = rotation_secret_candidates(pending, current_secret);

        set_site_replicator_service_account_secret(&pending.parent, pending.new_secret_key.clone()).await?;
        refresh_bucket_targets_after_service_account_rotation().await;

        let join_req = SRPeerJoinReq {
            svc_acct_access_key: pending.access_key.clone(),
            svc_acct_secret_key: pending.new_secret_key.clone(),
            svc_acct_parent: pending.parent.clone(),
            peers: pending.peers.clone(),
            updated_at: pending.updated_at,
        };

        let mut peer_errors = Vec::new();
        for peer in pending_peers_awaiting_notification(&pending.peers, local_peer, &pending.acked_deployment_ids) {
            // A superseded join returns BEFORE `apply_iam`, so a no-op answer
            // means the peer never installed the new secret. Acking it would
            // finalize a rotation half the mesh cannot authenticate against
            // (rustfs/rustfs#5963).
            let rotation_error = match PeerAdminRequest::put(
                &runtime_peer_admin_connection(peer).await?,
                SITE_REPLICATION_PEER_JOIN_PATH,
                &pending.access_key,
            )
            .send_with_secret_candidates(&secret_candidates, &join_req)
            .await
            {
                Err(err) => Some(summarize_peer_error_detail(&format!("{}: {err}", peer.endpoint))),
                Ok(body) => match parse_peer_join_response(&body, peer.clone()) {
                    Ok(response) if response.applied == Some(false) => Some(summarize_peer_error_detail(&format!(
                        "{}: peer did not apply the rotation join (its site replication state is newer than the snapshot it \
                     was sent); the new service account secret was not installed",
                        peer.endpoint
                    ))),
                    Ok(response) if require_confirmation && !rotation_v5::confirmed(&response, peer) => {
                        Some("peer did not confirm the requested rotation".to_owned())
                    }
                    Err(_) if require_confirmation => Some("peer returned an invalid rotation acknowledgement".to_owned()),
                    // Preserve legacy rotation's handling of empty MinIO replies.
                    Ok(_) | Err(_) => None,
                },
            };
            if let Some(detail) = rotation_error {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    peer = %peer.endpoint,
                    result = "service_account_rotation_failed",
                    error = %detail,
                    "admin site replication state"
                );
                peer_errors.push(detail);
            } else {
                mark_pending_rotation_peer_acked(&pending.id, &peer.deployment_id).await?;
            }
        }

        let complete = finalize_pending_rotation_if_complete(&pending.id, local_peer).await?;
        Ok((peer_errors, complete))
    })
}

/// The reconcile tick's half of [`drive_pending_rotation`]: resume the rotation
/// this site could not finish, and report the outcome. Runs under the tick's
/// lifecycle guard, which is what keeps it from racing an operator re-running
/// the rotation (that handler takes the same guard).
fn resume_pending_rotation<'a>(state: &'a SiteReplicationState, pending: &'a PendingRotation) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let local_peer = current_local_runtime_peer(state);
        match drive_pending_rotation(pending, &local_peer, state.rotation_receipts.contains_key(&pending.id)).await {
            Ok((peer_errors, complete)) => {
                if complete && peer_errors.is_empty() {
                    info!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "pending_rotation_resumed",
                        "admin site replication state"
                    );
                } else {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "pending_rotation_still_pending",
                        error_count = peer_errors.len(),
                        "admin site replication state"
                    );
                }
            }
            Err(err) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "pending_rotation_resume_failed",
                    error = ?err,
                    "admin site replication state"
                );
            }
        }
    })
}

fn mark_pending_endpoint_refresh_peer_acked(refresh_id: &str, deployment_id: &str) -> BoxFuture<'static, S3Result<()>> {
    let refresh_id = refresh_id.to_string();
    let deployment_id = deployment_id.to_string();
    Box::pin(async move {
        update_site_replication_topology_when_changed(move |state| {
            let Some(pending) = state
                .pending_endpoint_refresh
                .as_mut()
                .filter(|pending| pending.id == refresh_id)
            else {
                return Ok(StateCommit::Unchanged(()));
            };
            pending.acked_deployment_ids.insert(deployment_id);
            Ok(StateCommit::Changed(()))
        })
        .await
    })
}

fn finalize_pending_endpoint_refresh_if_complete<'a>(
    refresh_id: &'a str,
    service_account_secret_key: &'a str,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let state = load_site_replication_state().await?;
        let Some(pending) = pending_endpoint_refresh(&state).filter(|pending| pending.id == refresh_id) else {
            return Ok(true);
        };
        let local_peer = current_local_runtime_peer(&state);
        if !pending_endpoint_refresh_is_complete(&state, &pending, &local_peer) {
            return Ok(false);
        }

        refresh_bucket_targets_after_endpoint_edit(refresh_id, service_account_secret_key).await?;

        let refresh_id = refresh_id.to_string();
        update_site_replication_topology_when_changed(move |state| {
            let Some(pending) = pending_endpoint_refresh(state).filter(|pending| pending.id == refresh_id) else {
                return Ok(StateCommit::Unchanged(true));
            };
            let local_peer = current_local_runtime_peer(state);
            if !pending_endpoint_refresh_is_complete(state, &pending, &local_peer) {
                return Ok(StateCommit::Unchanged(false));
            }
            *state = edit_state(std::mem::take(state), pending.peer, pending.ilm_expiry_override);
            clear_pending_endpoint_refresh(state);
            Ok(StateCommit::Changed(true))
        })
        .await
    })
}

fn drive_pending_endpoint_refresh<'a>(
    state: &'a SiteReplicationState,
    pending: &'a PendingEndpointRefresh,
) -> BoxFuture<'a, S3Result<(Vec<String>, bool)>> {
    Box::pin(async move {
        admin_endpoint::registered_peers().await?;
        if state.service_account_access_key.is_empty() {
            return Err(s3_error!(InvalidRequest, "site replication service account is not configured"));
        }
        let service_account_secret_key = site_replicator_service_account_secret(&state.service_account_access_key).await?;
        let local_peer = current_local_runtime_peer(state);
        let required = pending_endpoint_refresh_required_peer_ids(state, pending, &local_peer);
        let mut peer_errors = Vec::new();

        for target in pending.remote_peers.values().filter(|target| {
            required.contains(&target.deployment_id) && !pending.acked_deployment_ids.contains(&target.deployment_id)
        }) {
            let refreshed = async {
                let (status, body) = send_endpoint_refresh_admin_request_raw(
                    target,
                    pending,
                    SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH,
                    &state.service_account_access_key,
                    &service_account_secret_key,
                    &(),
                )
                .await?;
                require_endpoint_refresh(target, status, &body)?;
                let request = EndpointRefreshRequest {
                    id: pending.id.clone(),
                    peer: pending.peer.clone(),
                };
                let body = send_endpoint_refresh_admin_request(
                    target,
                    pending,
                    SITE_REPLICATION_PEER_EDIT_REFRESH_PATH,
                    &state.service_account_access_key,
                    &service_account_secret_key,
                    &request,
                )
                .await?;
                parse_endpoint_refresh_status(target, &body)
            }
            .await;

            match refreshed {
                Ok(()) => mark_pending_endpoint_refresh_peer_acked(&pending.id, &target.deployment_id).await?,
                Err(err) => peer_errors.push(summarize_peer_error_detail(&format!("{}: {err}", target.endpoint))),
            }
        }

        let complete = finalize_pending_endpoint_refresh_if_complete(&pending.id, &service_account_secret_key).await?;
        Ok((peer_errors, complete))
    })
}

/// The coordinator of an endpoint edit snapshots the topology it must fan out
/// to into `remote_peers`; the peer-side handler persists its journal with an
/// empty map ([`SRPeerEditHandler`]) because it fans out to nobody. Only the
/// coordinator's journal may be resumed here. A receiver's journal has no
/// required peers, so it would read as complete on the first tick and commit
/// through [`edit_state`] instead of [`apply_internal_peer_edit`] — dropping
/// the local-name sync and racing the in-flight request that owns it, whose
/// own commit would then report the refresh as changed and leave the
/// coordinator waiting for an acknowledgement it will never get. A receiver's
/// journal is redriven by the coordinator resending the same refresh id.
fn pending_endpoint_refresh_is_locally_driven(pending: &PendingEndpointRefresh) -> bool {
    !pending.remote_peers.is_empty()
}

fn resume_pending_endpoint_refresh<'a>(
    state: &'a SiteReplicationState,
    pending: &'a PendingEndpointRefresh,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if !pending_endpoint_refresh_is_locally_driven(pending) {
            debug!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "pending_endpoint_refresh_owned_by_peer_request",
                "admin site replication state"
            );
            return;
        }
        match drive_pending_endpoint_refresh(state, pending).await {
            Ok((peer_errors, true)) if peer_errors.is_empty() => {
                info!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "pending_endpoint_refresh_resumed",
                    "admin site replication state"
                );
            }
            Ok((peer_errors, _)) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "pending_endpoint_refresh_still_pending",
                    error_count = peer_errors.len(),
                    "admin site replication state"
                );
            }
            Err(err) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "pending_endpoint_refresh_resume_failed",
                    error = ?err,
                    "admin site replication state"
                );
            }
        }
    })
}

fn pending_remove_ready_to_finalize<'a>(
    remove_id: &'a str,
    local_peer: &'a PeerInfo,
) -> BoxFuture<'a, S3Result<Option<PendingRemove>>> {
    Box::pin(async move {
        let state = load_site_replication_state().await?;
        let Some(pending) = state.pending_remove.as_ref() else {
            return Ok(None);
        };
        if pending.id != remove_id {
            return Ok(None);
        }
        if !pending_all_remote_peers_acked(&pending.original_peers, local_peer, &pending.acked_deployment_ids) {
            return Ok(None);
        }

        Ok(Some(pending.clone()))
    })
}

fn clear_pending_remove(remove_id: &str) -> BoxFuture<'static, S3Result<()>> {
    let remove_id = remove_id.to_string();
    Box::pin(async move {
        update_site_replication_topology_when_changed(move |state| {
            if state.pending_remove.as_ref().is_none_or(|pending| pending.id != remove_id) {
                return Ok(StateCommit::Unchanged(()));
            }
            state.pending_remove = None;
            Ok(StateCommit::Changed(()))
        })
        .await
    })
}

/// Push a half-finished removal one step forward: notify every peer that has
/// not acked yet, then finalize locally if that completed the set. Returns the
/// per-peer failures and whether the removal is now finished.
///
/// Shared by the operator-driven `SiteReplicationRemoveHandler` and the
/// reconcile tick. The tick is what makes this self-healing: a removal whose
/// peers were unreachable used to sit in `pending_remove` forever, and that one
/// field gates every peer bucket-op (`SRPeerBucketOpsHandler` checks it first)
/// plus every reconciler — so the site stayed wedged until an operator happened
/// to re-run `replicate remove` (rustfs/rustfs#5963).
///
/// Callers must hold the lifecycle guard: this both notifies peers and, on the
/// final step, takes the bucket-op write lock to clean up local rules.
fn drive_pending_remove<'a>(
    pending_remove: &'a PendingRemove,
    local_peer: &'a PeerInfo,
) -> BoxFuture<'a, S3Result<(Vec<String>, bool)>> {
    Box::pin(async move {
        admin_endpoint::registered_peers().await?;
        let mut peer_errors = Vec::new();
        let mut secret_candidates = pending_remove.secret_candidates.clone();
        if pending_remove.service_account_access_key.is_empty() {
            peer_errors.push("site replication service account unavailable".to_string());
        } else if let Ok(service_account_secret_key) =
            site_replicator_service_account_secret(&pending_remove.service_account_access_key).await
        {
            record_pending_remove_secret_candidate(&pending_remove.id, service_account_secret_key.clone()).await?;
            push_unique_secret_candidate(&mut secret_candidates, service_account_secret_key);
        }

        if secret_candidates.is_empty() {
            peer_errors.push("site replication service account secret unavailable".to_string());
        } else {
            for peer in pending_peers_awaiting_notification(
                &pending_remove.original_peers,
                local_peer,
                &pending_remove.acked_deployment_ids,
            ) {
                let remove_path = format!(
                    "{SITE_REPLICATION_PEER_REMOVE_PATH}?remove-id={}&remove-at={}",
                    pending_remove.id,
                    pending_remove
                        .updated_at
                        .map(|stamp| stamp.unix_timestamp_nanos())
                        .unwrap_or_default()
                );
                if let Err(err) = PeerAdminRequest::put(
                    &runtime_peer_admin_connection(peer).await?,
                    &remove_path,
                    &pending_remove.service_account_access_key,
                )
                .send_with_secret_candidates(&secret_candidates, &pending_remove.req)
                .await
                {
                    let err_detail = summarize_peer_error_detail(&format!("{}: {err}", peer.endpoint));
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        peer = %peer.endpoint,
                        result = "peer_remove_notification_failed",
                        error = %err_detail,
                        "admin site replication state"
                    );
                    peer_errors.push(err_detail);
                } else {
                    mark_pending_remove_peer_acked(&pending_remove.id, &peer.deployment_id).await?;
                }
            }
        }

        let finalize_candidate = pending_remove_ready_to_finalize(&pending_remove.id, local_peer).await?;
        let complete = if let Some(finalized_remove) = finalize_candidate {
            let _bucket_op_guard = SITE_REPLICATION_BUCKET_OP_LOCK.write().await;
            let removed_deployment_ids = removed_deployment_ids_for_pending_remove(&finalized_remove, local_peer);
            match cleanup_removed_site_replication_buckets(&removed_deployment_ids).await {
                Ok(removed) => {
                    if removed > 0 {
                        info!(
                            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                            removed,
                            result = "remove_cleanup_completed",
                            "admin site replication state"
                        );
                    }
                    clear_pending_remove(&pending_remove.id).await?;
                    true
                }
                Err(err) => {
                    peer_errors.push(summarize_peer_error_detail(&format!("local remove cleanup failed: {err}")));
                    false
                }
            }
        } else {
            false
        };

        Ok((peer_errors, complete))
    })
}

/// The reconcile tick's half of [`drive_pending_remove`]: resume the removal
/// this site could not finish, and report the outcome. Runs under the tick's
/// lifecycle guard, which is what keeps it from racing an operator re-running
/// `replicate remove` (that handler takes the same guard).
fn resume_pending_remove<'a>(state: &'a SiteReplicationState, pending_remove: &'a PendingRemove) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        let local_peer = current_local_runtime_peer(state);
        match drive_pending_remove(pending_remove, &local_peer).await {
            Ok((peer_errors, complete)) => {
                if complete && peer_errors.is_empty() {
                    info!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "pending_remove_resumed",
                        "admin site replication state"
                    );
                } else {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        result = "pending_remove_still_pending",
                        error_count = peer_errors.len(),
                        "admin site replication state"
                    );
                }
            }
            Err(err) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "pending_remove_resume_failed",
                    error = ?err,
                    "admin site replication state"
                );
            }
        }
    })
}

fn removed_deployment_ids_for_pending_remove(pending: &PendingRemove, local_peer: &PeerInfo) -> HashSet<String> {
    if pending.req.remove_all || pending.req.site_names.iter().any(|name| name == &local_peer.name) {
        return pending
            .original_peers
            .keys()
            .filter(|deployment_id| *deployment_id != &local_peer.deployment_id)
            .cloned()
            .collect();
    }

    let removed_names: HashSet<&str> = pending.req.site_names.iter().map(String::as_str).collect();
    pending
        .original_peers
        .iter()
        .filter(|(_, peer)| removed_names.contains(peer.name.as_str()))
        .map(|(deployment_id, _)| deployment_id.clone())
        .collect()
}

#[derive(Debug, Serialize, Deserialize)]
struct SiteResyncContinuationToken {
    id: String,
    generation: u64,
    offset: usize,
}

fn site_resync_is_active(status: &SRResyncOpStatus) -> bool {
    matches!(status.state.as_str(), "pending" | "running" | "canceling")
}

fn site_resync_cancel_is_idempotent(status: &SRResyncOpStatus) -> bool {
    status.state == "canceled"
}

fn site_resync_nonnegative(value: i64) -> u64 {
    u64::try_from(value.max(0)).unwrap_or_default()
}

fn site_resync_bucket_state(status: replication::ResyncStatusType) -> &'static str {
    match status {
        replication::ResyncStatusType::ResyncPending => "pending",
        replication::ResyncStatusType::ResyncStarted => "running",
        replication::ResyncStatusType::ResyncCompleted => "completed",
        replication::ResyncStatusType::ResyncCanceled => "canceled",
        replication::ResyncStatusType::ResyncFailed | replication::ResyncStatusType::NoResync => "failed",
    }
}

fn site_bucket_resync_is_active(status: replication::ResyncStatusType) -> bool {
    matches!(
        status,
        replication::ResyncStatusType::ResyncPending | replication::ResyncStatusType::ResyncStarted
    )
}

fn apply_site_resync_target_status(bucket: &mut ResyncBucketStatus, target: &replication::TargetReplicationResyncStatus) {
    bucket.status = site_resync_bucket_state(target.resync_status).to_string();
    bucket.started_at = target.start_time;
    bucket.updated_at = target.last_update;
    bucket.replicated_objects = site_resync_nonnegative(target.replicated_count);
    bucket.replicated_bytes = site_resync_nonnegative(target.replicated_size);
    bucket.failed_objects = site_resync_nonnegative(target.failed_count);
    bucket.failed_bytes = site_resync_nonnegative(target.failed_size);
    bucket.err_detail = target.error.as_deref().map(summarize_peer_error_detail).unwrap_or_default();
    if matches!(bucket.status.as_str(), "completed" | "canceled" | "failed") {
        bucket.completed_at = bucket.updated_at;
    }
}

fn summarize_site_resync_status(status: &mut SRResyncOpStatus, now: OffsetDateTime) {
    status.updated_at = Some(now);
    summarize_site_resync_progress(status);
}

fn summarize_site_resync_progress(status: &mut SRResyncOpStatus) {
    status.total_buckets = status.buckets.len() as u64;
    status.pending_buckets = 0;
    status.running_buckets = 0;
    status.completed_buckets = 0;
    status.failed_buckets = 0;
    status.canceled_buckets = 0;
    status.replicated_objects = 0;
    status.replicated_bytes = 0;
    status.failed_objects = 0;
    status.failed_bytes = 0;

    for bucket in &status.buckets {
        match bucket.status.as_str() {
            "pending" => status.pending_buckets += 1,
            "running" | "started" => status.running_buckets += 1,
            "completed" | "success" => status.completed_buckets += 1,
            "canceled" => status.canceled_buckets += 1,
            _ => status.failed_buckets += 1,
        }
        status.replicated_objects = status.replicated_objects.saturating_add(bucket.replicated_objects);
        status.replicated_bytes = status.replicated_bytes.saturating_add(bucket.replicated_bytes);
        status.failed_objects = status.failed_objects.saturating_add(bucket.failed_objects);
        status.failed_bytes = status.failed_bytes.saturating_add(bucket.failed_bytes);
    }

    status.status = if status.failed_buckets > 0 { "failed" } else { "success" }.to_string();
    let has_active_buckets = status.pending_buckets > 0
        || status.running_buckets > 0
        || status.buckets.iter().any(|bucket| bucket.status == "conflict");
    status.state = if has_active_buckets {
        if status.op_type == SITE_REPL_RESYNC_CANCEL {
            "canceling"
        } else if status.running_buckets > 0 {
            "running"
        } else {
            "pending"
        }
    } else if status.failed_buckets > 0 {
        "failed"
    } else if status.op_type == SITE_REPL_RESYNC_CANCEL || status.canceled_buckets == status.total_buckets {
        "canceled"
    } else {
        "completed"
    }
    .to_string();
    if matches!(status.state.as_str(), "completed" | "canceled" | "failed") && status.completed_at.is_none() {
        status.completed_at = status.updated_at;
    }
    status.err_detail = if status.failed_buckets > 0 {
        format!("{} of {} buckets failed", status.failed_buckets, status.total_buckets)
    } else {
        String::new()
    };
}

fn site_resync_page(status: &SRResyncOpStatus, limit: usize, offset: usize) -> S3Result<SRResyncOpStatus> {
    if offset > status.buckets.len() {
        return Err(s3_error!(InvalidRequest, "invalid resync continuation token"));
    }
    let mut response = status.clone();
    let end = offset.saturating_add(limit).min(status.buckets.len());
    response.buckets = status.buckets[offset..end].to_vec();
    response.truncated = end < status.buckets.len();
    response.next_continuation_token = if response.truncated {
        let token = SiteResyncContinuationToken {
            id: status.resync_id.clone(),
            generation: status.generation,
            offset: end,
        };
        let encoded = serde_json::to_vec(&token)
            .map_err(|err| S3Error::with_message(S3ErrorCode::InternalError, format!("encode resync cursor failed: {err}")))?;
        URL_SAFE_NO_PAD.encode_to_string(encoded)
    } else {
        String::new()
    };
    Ok(response)
}

fn parse_site_resync_page(query: &HashMap<String, String>, status: &SRResyncOpStatus) -> S3Result<(usize, usize)> {
    let limit = query
        .get("limit")
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| s3_error!(InvalidRequest, "invalid resync page limit"))?
        .unwrap_or(SITE_REPL_RESYNC_DEFAULT_PAGE_SIZE);
    if limit == 0 || limit > SITE_REPL_RESYNC_MAX_PAGE_SIZE {
        return Err(s3_error!(InvalidRequest, "invalid resync page limit"));
    }
    let offset = if let Some(value) = query.get("continuationToken") {
        let decoded = URL_SAFE_NO_PAD
            .decode_to_vec(value)
            .map_err(|_| s3_error!(InvalidRequest, "invalid resync continuation token"))?;
        let token: SiteResyncContinuationToken =
            serde_json::from_slice(&decoded).map_err(|_| s3_error!(InvalidRequest, "invalid resync continuation token"))?;
        if token.id != status.resync_id || token.generation != status.generation {
            return Err(s3_error!(InvalidRequest, "stale resync continuation token"));
        }
        token.offset
    } else {
        0
    };
    Ok((limit, offset))
}

fn bucket_target_deployment_id(target: &BucketTarget) -> Option<String> {
    if !target.deployment_id.trim().is_empty() {
        return Some(target.deployment_id.clone());
    }
    replication_target_arn_deployment_id(&target.arn)
}

/// The destination ARNs of the derived rules that `prune_removed_site_replication_rules`
/// will drop for `removed_deployment_ids`, plus a site-replication `Role`
/// naming one of them: the targets those ARNs back are the site's own.
fn removed_site_replication_rule_arns(
    config: Option<&PersistedReplicationConfiguration>,
    removed_deployment_ids: &HashSet<String>,
) -> HashSet<String> {
    let Some(config) = config else {
        return HashSet::new();
    };
    let mut arns: HashSet<String> = config
        .rules
        .iter()
        .filter(|rule| {
            replication_rule_deployment_id(rule).is_some_and(|deployment_id| removed_deployment_ids.contains(&deployment_id))
        })
        .map(|rule| rule.destination.bucket.clone())
        .collect();
    if replication_target_arn_deployment_id(&config.role)
        .is_some_and(|deployment_id| removed_deployment_ids.contains(&deployment_id))
    {
        arns.insert(config.role.clone());
    }
    arns
}

/// Drop the targets site replication itself derived for the removed peers:
/// those a pruned derived rule names, or the same-name target bucket on the
/// peer. An operator's bucket-level target to the same site (different
/// target bucket) carries the peer's deployment id too — it was stamped on
/// registration — but it is the operator's, and removing the peer from site
/// replication must not silently end their bucket replication
/// (rustfs/backlog#2489).
fn prune_removed_site_replication_bucket_targets(
    existing: BucketTargets,
    bucket: &str,
    removed_deployment_ids: &HashSet<String>,
    removed_rule_arns: &HashSet<String>,
) -> (BucketTargets, usize) {
    if removed_deployment_ids.is_empty() {
        return (existing, 0);
    }

    let original_len = existing.targets.len();
    let targets = existing
        .targets
        .into_iter()
        .filter(|target| {
            let site_owned = removed_rule_arns.contains(&target.arn) || target.target_bucket == bucket;
            target.target_type != BucketTargetType::ReplicationService
                || !site_owned
                || bucket_target_deployment_id(target)
                    .map(|deployment_id| !removed_deployment_ids.contains(&deployment_id))
                    .unwrap_or(true)
        })
        .collect::<Vec<_>>();
    let removed = original_len.saturating_sub(targets.len());

    (BucketTargets { targets }, removed)
}

/// Merge a peer's ILM expiry document into the local lifecycle config.
///
/// Mirrors MinIO's `mergeWithCurrentLCConfig` with one hardening: incoming
/// site-local fields (transitions, abort-multipart, del-marker expiration —
/// exactly what MinIO's `CloneNonTransition` sender never emits) are
/// discarded outright at the trust boundary, whatever the peer sends. Local
/// site-local fields always survive; a delete (`incoming == None`) therefore
/// merges with the empty set instead of dropping the whole config.
fn merge_incoming_lifecycle_config(
    incoming: Option<rustfs_gateway_types::persistence::PersistedLifecycleConfiguration>,
    local: Option<rustfs_gateway_types::persistence::PersistedLifecycleConfiguration>,
    updated_at: Option<OffsetDateTime>,
) -> std::io::Result<Option<rustfs_gateway_types::persistence::PersistedLifecycleConfiguration>> {
    // Incoming rules reduced to their traveling expiry side. Rules with no
    // expiry semantics after the strip are not installed.
    let mut incoming_by_id: HashMap<String, rustfs_gateway_types::persistence::PersistedLifecycleRule> = HashMap::new();
    let mut incoming_order: Vec<String> = Vec::new();
    for mut rule in incoming.into_iter().flat_map(|config| config.rules) {
        strip_site_local_lifecycle_fields(&mut rule);
        if !lifecycle_rule_has_expiry(&rule) {
            continue;
        }
        let id = rule.id.clone().unwrap_or_default();
        if incoming_by_id.insert(id.clone(), rule).is_none() {
            incoming_order.push(id);
        }
    }

    // Local order first, incoming-new appended: repeated delivery of the same
    // document is byte-stable, so bucket metadata is written once, not on
    // every broadcast.
    let local_expiry_updated_at = local.as_ref().and_then(|config| config.expiry_updated_at.clone());
    let transition_default_minimum_object_size = local
        .as_ref()
        .and_then(|config| config.transition_default_minimum_object_size);
    let mut rules: Vec<rustfs_gateway_types::persistence::PersistedLifecycleRule> = Vec::new();
    for mut rule in local.into_iter().flat_map(|config| config.rules) {
        let id = rule.id.clone().unwrap_or_default();
        if let Some(mut incoming_rule) = incoming_by_id.remove(&id) {
            incoming_order.retain(|pending| pending != &id);
            // The incoming expiry side wins; the local site-local side is
            // authoritative (MinIO CloneNonTransition + restore).
            incoming_rule.transitions = rule.transitions.take();
            incoming_rule.noncurrent_version_transitions = rule.noncurrent_version_transitions.take();
            incoming_rule.abort_incomplete_multipart_upload = rule.abort_incomplete_multipart_upload.take();
            incoming_rule.del_marker_expiration = rule.del_marker_expiration.take();
            rules.push(incoming_rule);
        } else if lifecycle_rule_has_expiry(&rule) {
            // Expiry rule dropped upstream: strip only the traveling expiry
            // side; the rule survives while any site-local action remains.
            rule.expiration = None;
            rule.noncurrent_version_expiration = None;
            if lifecycle_rule_has_transition(&rule)
                || rule.abort_incomplete_multipart_upload.is_some()
                || rule.del_marker_expiration.is_some()
            {
                rules.push(rule);
            }
        } else {
            // No traveling expiry semantics (transition-only / abort-mpu-only
            // / del-marker-only): not managed by expiry replication, keep
            // untouched.
            rules.push(rule);
        }
    }
    for id in incoming_order {
        if let Some(rule) = incoming_by_id.remove(&id) {
            rules.push(rule);
        }
    }

    if rules.is_empty() {
        return Ok(None);
    }

    Ok(Some(rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
        transition_default_minimum_object_size,
        rules,
        // Record the expiry axis the staleness guard compares on. (The PUT
        // path stamps `expiry_updated_at` only when the expiry subset
        // changes, so this axis is not inflated by transition-only edits.)
        expiry_updated_at: updated_at.map(format_lifecycle_date).transpose()?.or(local_expiry_updated_at),
    }))
}

fn lifecycle_rule_has_transition(rule: &rustfs_gateway_types::persistence::PersistedLifecycleRule) -> bool {
    rule.transitions.as_ref().is_some_and(|transitions| !transitions.is_empty())
        || rule
            .noncurrent_version_transitions
            .as_ref()
            .is_some_and(|transitions| !transitions.is_empty())
}

/// The timestamp an incoming lc-config item must beat to be applied.
///
/// - Present config with the expiry axis: the axis itself.
/// - Present legacy config that has expiry rules but predates the axis
///   field: the whole-config write time bounds its last expiry edit.
/// - Present transition-only config without the axis: `UNIX_EPOCH` — there
///   is no local expiry state to protect, and the whole-config time moves on
///   transition edits, which must not shadow independent peer expiry updates.
/// - Absent config: the whole-config write time — it survives deletion in
///   bucket metadata as the deletion's lower bound, so a delayed stale
///   broadcast cannot resurrect deleted expiry rules.
fn local_lifecycle_staleness_axis(
    local: Option<&rustfs_gateway_types::persistence::PersistedLifecycleConfiguration>,
    whole_config_axis: OffsetDateTime,
) -> std::io::Result<OffsetDateTime> {
    Ok(match local {
        Some(config) => match config.expiry_updated_at.clone() {
            Some(axis) => parse_lifecycle_date(&axis)?,
            None if config.rules.iter().any(lifecycle_rule_has_expiry) => whole_config_axis,
            None => OffsetDateTime::UNIX_EPOCH,
        },
        None => whole_config_axis,
    })
}

/// Recognize MinIO's zero-rule lifecycle tombstone (its delete /
/// transition-only state marshals `<LifecycleConfiguration>` with no `<Rule>`
/// child, which the strict s3s deserializer rejects). Only a well-delimited
/// document qualifies as the "no expiry rules here" statement; truncated or
/// otherwise malformed payloads are rejected rather than treated as a delete
/// that would erase local expiry rules.
fn is_zero_rule_lifecycle_tombstone(raw: &[u8]) -> bool {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct Tombstone {
        #[serde(rename = "@xmlns")]
        _xmlns: Option<String>,
        #[serde(rename = "ExpiryUpdatedAt")]
        expiry_updated_at: Option<String>,
    }

    let mut reader = quick_xml::Reader::from_reader(raw);
    let mut depth = 0usize;
    let mut seen_root = false;
    let mut closed_root = false;
    let mut seen_declaration = false;
    let well_formed_document = loop {
        match reader.read_event() {
            Ok(quick_xml::events::Event::Start(element)) => {
                if depth == 0 {
                    if seen_root || closed_root || element.name().as_ref() != "LifecycleConfiguration" {
                        break false;
                    }
                    seen_root = true;
                }
                depth += 1;
            }
            Ok(quick_xml::events::Event::Empty(element)) => {
                if depth == 0 {
                    if seen_root || closed_root || element.name().as_ref() != "LifecycleConfiguration" {
                        break false;
                    }
                    seen_root = true;
                    closed_root = true;
                }
            }
            Ok(quick_xml::events::Event::End(_)) => {
                if depth == 0 {
                    break false;
                }
                depth -= 1;
                if depth == 0 {
                    closed_root = true;
                }
            }
            Ok(quick_xml::events::Event::Decl(_)) => {
                if seen_declaration || seen_root || depth != 0 {
                    break false;
                }
                seen_declaration = true;
            }
            Ok(quick_xml::events::Event::DocType(_)) => break false,
            Ok(quick_xml::events::Event::Text(text))
                if depth == 0 && !text.as_ref().bytes().all(|byte| byte.is_ascii_whitespace()) =>
            {
                break false;
            }
            Ok(quick_xml::events::Event::Text(_)) => {}
            Ok(quick_xml::events::Event::CData(_)) if depth == 0 => break false,
            Ok(quick_xml::events::Event::Comment(_) | quick_xml::events::Event::PI(_)) => {}
            Ok(quick_xml::events::Event::Eof) => break seen_root && closed_root && depth == 0,
            Ok(_) if depth == 0 => break false,
            Ok(_) => {}
            Err(_) => break false,
        }
    };

    if !well_formed_document {
        return false;
    }
    let Ok(tombstone) = quick_xml::de::from_reader::<_, Tombstone>(raw) else {
        return false;
    };
    tombstone
        .expiry_updated_at
        .as_deref()
        .is_none_or(|value| parse_lifecycle_date(value).is_ok())
}

fn replication_rule_deployment_id(rule: &PersistedReplicationRule) -> Option<String> {
    if let Some(rule_id) = rule.id.as_deref() {
        if let Some(deployment_id) = rule_id.strip_prefix("site-repl-")
            && !deployment_id.is_empty()
        {
            return Some(deployment_id.to_string());
        }
        return None;
    }

    replication_target_arn_deployment_id(&rule.destination.bucket)
}

fn prune_removed_site_replication_rules(
    mut config: PersistedReplicationConfiguration,
    removed_deployment_ids: &HashSet<String>,
) -> (Option<PersistedReplicationConfiguration>, usize) {
    if removed_deployment_ids.is_empty() {
        return (Some(config), 0);
    }

    let original_role = config.role.clone();
    if replication_target_arn_deployment_id(&config.role)
        .map(|deployment_id| removed_deployment_ids.contains(&deployment_id))
        .unwrap_or(false)
    {
        config.role.clear();
    }

    let original_len = config.rules.len();
    config.rules.retain(|rule| {
        replication_rule_deployment_id(rule)
            .map(|deployment_id| !removed_deployment_ids.contains(&deployment_id))
            .unwrap_or(true)
    });
    let removed = original_len
        .saturating_sub(config.rules.len())
        .saturating_add(usize::from(config.role != original_role));

    if removed == 0 {
        return (Some(config), 0);
    }

    if config.rules.is_empty() {
        return (None, removed);
    }

    assign_site_replication_rule_priorities(&mut config.rules, is_derived_site_replication_rule);

    (Some(config), removed)
}

fn ensure_site_replication_bucket_targets<'a>(bucket: &'a str) -> BoxFuture<'a, S3Result<()>> {
    async move {
        let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(bucket)
            .await
            .map_err(ApiError::from)?;
        let _targets_guard = lock_bucket_targets_metadata(bucket).await;
        let Some(runtime) = runtime_site_replication_targets().await? else {
            return Ok(());
        };
        let config = bucket_replication_config_for_target_refresh(bucket).await?;
        let written = ensure_site_replication_bucket_targets_with_runtime(
            bucket,
            &runtime.state,
            &runtime.local_peer,
            config.as_ref(),
            &runtime.service_account_secret_key,
            expected_incarnation_id,
        )
        .await?;
        if written {
            reload_bucket_metadata_on_peers(bucket, "site_replication_bucket_targets", false).await;
        }
        Ok(())
    }
    .boxed()
}

fn ensure_site_replication_bucket_setup<'a>(bucket: &'a str) -> BoxFuture<'a, S3Result<bool>> {
    async move {
        let Some(runtime) = runtime_site_replication_targets().await? else {
            return Ok(false);
        };
        let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(bucket)
            .await
            .map_err(ApiError::from)?;
        ensure_site_replication_bucket_setup_with_runtime_for_incarnation(bucket, &runtime, expected_incarnation_id).await?;
        Ok(true)
    }
    .boxed()
}

fn ensure_site_replication_bucket_setup_for_incarnation<'a>(
    bucket: &'a str,
    incarnation_id: Uuid,
) -> BoxFuture<'a, S3Result<bool>> {
    async move {
        let Some(runtime) = runtime_site_replication_targets().await? else {
            return Ok(false);
        };
        ensure_site_replication_bucket_setup_with_runtime_for_incarnation(bucket, &runtime, incarnation_id).await?;
        Ok(true)
    }
    .boxed()
}

fn cleanup_removed_site_replication_bucket<'a>(
    bucket: &'a str,
    removed_deployment_ids: &'a HashSet<String>,
) -> BoxFuture<'a, S3Result<usize>> {
    Box::pin(async move {
        let incarnation = metadata_sys::capture_bucket_metadata_incarnation(bucket)
            .await
            .map_err(ApiError::from)?;
        let targets_guard = lock_bucket_targets_metadata(bucket).await;
        let transaction = metadata_sys::acquire_bucket_metadata_transaction_lock_for_incarnation(bucket, incarnation)
            .await
            .map_err(ApiError::from)?;
        let metadata = metadata_sys::get_config_from_disk(bucket).await.map_err(ApiError::from)?;
        if metadata.bucket_targets_unreadable()
            || (!metadata.replication_config_xml.is_empty() && metadata.replication_config.is_none())
        {
            return Err(s3_error!(
                InternalError,
                "unreadable bucket replication metadata cannot be cleared by decommissioning"
            ));
        }
        let config = metadata.replication_config;
        let original_targets = metadata.bucket_target_config.unwrap_or_default();
        let removed_arns = removed_site_replication_rule_arns(config.as_ref(), removed_deployment_ids);
        let (mut targets, removed_targets) = prune_removed_site_replication_bucket_targets(
            original_targets.clone(),
            bucket,
            removed_deployment_ids,
            &removed_arns,
        );
        let (updated_config, removed_rules) = match config {
            Some(config) => prune_removed_site_replication_rules(config, removed_deployment_ids),
            None => (None, 0),
        };
        // A target shared with an operator rule remains operator-owned.
        if let Some(remaining) = &updated_config {
            let surviving_arns = remaining.filter_all_replication_target_arns();
            for target in original_targets.targets.iter() {
                if surviving_arns.contains(&target.arn) && !targets.targets.iter().any(|kept| kept.arn == target.arn) {
                    targets.targets.push(target.clone());
                }
            }
        }
        // A shared target's operator resync remains live. Persist cancellation before
        // either config write so a restart cannot resume a site-only target intent.
        let surviving_arns = updated_config
            .as_ref()
            .map(|config| config.filter_all_replication_target_arns())
            .unwrap_or_default();
        let mut canceled_arns = removed_arns;
        canceled_arns.extend(
            original_targets
                .targets
                .iter()
                .filter(|original| !targets.targets.iter().any(|remaining| remaining.arn == original.arn))
                .map(|target| target.arn.clone()),
        );
        if let Some(pool) = current_replication_pool_handle() {
            for arn in canceled_arns.iter().filter(|arn| !surviving_arns.contains(arn)) {
                pool.cancel_bucket_resync_for_removed_target(bucket, arn)
                    .await
                    .map_err(ApiError::from)?;
            }
        }
        if removed_targets > 0 {
            let data = serde_json::to_vec(&targets).map_err(|_| s3_error!(InternalError, "cannot encode bucket targets"))?;
            metadata_sys::update_bucket_targets_under_transaction_lock(&transaction, bucket, data)
                .await
                .map_err(ApiError::from)?;
        }
        if removed_rules > 0 {
            if let Some(config) = updated_config {
                let data = serialize(&config).map_err(|_| s3_error!(InternalError, "cannot encode bucket replication rules"))?;
                metadata_sys::update_under_transaction_lock(&transaction, bucket, BUCKET_REPLICATION_CONFIG, data)
                    .await
                    .map_err(ApiError::from)?;
            } else {
                metadata_sys::delete_under_transaction_lock(&transaction, bucket, BUCKET_REPLICATION_CONFIG)
                    .await
                    .map_err(ApiError::from)?;
            }
        }
        drop(transaction);
        drop(targets_guard);
        let removed = removed_targets.saturating_add(removed_rules);
        if removed > 0 {
            reload_bucket_metadata_on_peers(bucket, "site_replication_bucket_cleanup", true).await;
        }
        // Also dirty an idempotent retry after a previous process persisted configuration.
        rustfs_scanner::record_scanner_maintenance_change(bucket);
        Ok(removed)
    })
}

fn cleanup_removed_site_replication_buckets<'a>(removed_deployment_ids: &'a HashSet<String>) -> BoxFuture<'a, S3Result<usize>> {
    Box::pin(async move {
        if removed_deployment_ids.is_empty() {
            return Ok(0);
        }

        admin_endpoint::registered_peers().await?;
        let store = current_object_store_handle()
            .ok_or_else(|| s3_error!(InternalError, "object store is unavailable during cleanup"))?;
        let buckets = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;
        let mut removed = 0usize;

        for bucket in buckets {
            if crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
                continue;
            }
            match cleanup_removed_site_replication_bucket(&bucket.name, removed_deployment_ids).await {
                Ok(bucket_removed) => {
                    removed = removed.saturating_add(bucket_removed);
                }
                Err(err) => {
                    if store
                        .get_bucket_info(&bucket.name, &BucketOptions::default())
                        .await
                        .is_err_and(|error| is_err_bucket_not_found(&error))
                    {
                        continue;
                    }
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        bucket = %bucket.name,
                        result = "remove_cleanup_failed",
                        error = ?err,
                        "admin site replication state"
                    );
                    return Err(err);
                }
            }
        }

        Ok(removed)
    })
}

pub(super) async fn target_peer_registration(id: &str) -> S3Result<rustfs_site_replication::admin_endpoint::SiteAdminEndpoint> {
    admin_endpoint::registered_peer(id)
        .await?
        .ok_or_else(|| s3_error!(PreconditionFailed))
}

pub fn site_replication_peer_deployment_id_for_endpoint(endpoint: &str) -> BoxFuture<'_, Option<String>> {
    Box::pin(async move {
        let state = load_site_replication_state().await.ok()?;
        peer_deployment_id_for_endpoint(&state, endpoint)
    })
}

/// Fix 1: after persisting a new site-replication state (add or join), enumerate every bucket
/// that already exists locally, wire up versioning + targets + replication config for each, and
/// kick a resync toward every remote peer so pre-existing objects back-fill. Returns a list of
/// human-readable per-bucket failure messages (empty on full success) so the caller can surface
/// them to the operator instead of silently reporting success; a failure never aborts the caller.
/// Probe every remote peer from the joining site before reporting the join a success.
///
/// A peer's endpoint is whatever that peer derived from the `Host` header of the admin
/// request that created the topology, so the initiator can record an address only it can
/// reach — a console-port rewrite, a NAT address, a LAN-only host. The initiator's own
/// probes all succeed in that case, and the reverse direction then fails silently forever
/// because nothing else pushes from here until an object is written. Report it in the add
/// response instead of rejecting the join: an operator may legitimately be opening the
/// return path afterwards.
fn probe_reverse_peer_reachability<'a>(
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
) -> BoxFuture<'a, SiteReplicationErrorSummary> {
    async move {
        let mut errors = SiteReplicationErrorSummary::default();
        let secret_key = match site_replicator_service_account_secret(&state.service_account_access_key).await {
            Ok(secret) => secret,
            Err(err) => {
                errors.push(format!("reverse reachability probe skipped: {err}"));
                return errors;
            }
        };

        for peer in state.peers.values() {
            if peer.deployment_id == local_peer.deployment_id || same_identity_endpoint(&peer.endpoint, &local_peer.endpoint) {
                continue;
            }
            let connection = match runtime_peer_admin_connection(peer).await {
                Ok(connection) => connection,
                Err(err) => {
                    errors.push(format!("{} is not reachable from this site: {err}", peer.endpoint));
                    continue;
                }
            };
            if let Err(err) = devnull_probe_request(&connection, &state.service_account_access_key)
                .send(&secret_key, &serde_json::json!({}))
                .await
            {
                errors.push(format!("{} is not reachable from this site: {err}", peer.endpoint));
            }
        }

        errors
    }
    .boxed()
}

/// The probe must target devnull with a method the admin router actually
/// registers for it — a mismatched method makes every probe fail and turns
/// the "not reachable" warning into permanent noise.
pub(crate) fn devnull_probe_request<'a>(connection: &'a PeerConnection, access_key: &'a str) -> PeerAdminRequest<'a> {
    PeerAdminRequest::post(connection, SITE_REPLICATION_DEVNULL_PATH, access_key)
}

fn backfill_existing_buckets_after_add<'a>(
    state: &'a SiteReplicationState,
    local_peer: &'a PeerInfo,
    bootstrap_token: Option<&'a str>,
) -> BoxFuture<'a, SiteReplicationErrorSummary> {
    Box::pin(async move {
        let mut errors = SiteReplicationErrorSummary::default();
        let Some(store) = current_object_store_handle() else {
            errors.push("object store not initialized; pre-existing buckets were not backfilled");
            return errors;
        };
        let buckets = match store.list_bucket(&BucketOptions::default()).await {
            Ok(b) => b,
            Err(err) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "backfill_list_buckets_failed",
                    error = ?err,
                    "admin site replication state"
                );
                errors.push(format!("list buckets failed: {err}"));
                return errors;
            }
        };

        let resync_id = Uuid::new_v4().to_string();
        for bucket in &buckets {
            if crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
                continue;
            }
            let operation_name = bucket.name.clone();
            let lock_bucket = operation_name.clone();
            let operation_state = state.clone();
            let operation_local_peer = local_peer.clone();
            let operation_resync_id = resync_id.clone();
            let operation_bootstrap_token = bootstrap_token.map(str::to_owned);
            let bucket_errors = with_site_replication_bucket_mutation_lock(store.clone(), &lock_bucket, move || async move {
                let mut errors = SiteReplicationErrorSummary::default();
                let name = &operation_name;

                if let Err(err) = ensure_site_replication_bucket_versioning(name).await {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        bucket = %name,
                        result = "backfill_versioning_setup_failed",
                        error = ?err,
                        "admin site replication state"
                    );
                    errors.push(format!("{name}: versioning setup failed: {err}"));
                    return errors;
                }
                match ensure_site_replication_bucket_setup(name).await {
                    Ok(true) => {}
                    Ok(false) => {
                        // Runtime targets unavailable: the setup silently no-ops, which would make the
                        // downstream make-bucket broadcast and resync fail. Record it and skip so the
                        // operator sees this bucket was not propagated instead of an unqualified success.
                        warn!(
                            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                            bucket = %name,
                            result = "backfill_bucket_setup_skipped",
                            "admin site replication state"
                        );
                        errors.push(format!("{name}: replication setup skipped (site replication runtime unavailable)"));
                        return errors;
                    }
                    Err(err) => {
                        warn!(
                            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                            bucket = %name,
                            result = "backfill_bucket_setup_failed",
                            error = ?err,
                            "admin site replication state"
                        );
                        errors.push(format!("{name}: bucket setup failed: {err}"));
                    }
                }
                // Broadcast the bucket to peers so they create it too (idempotent on the peer side).
                // Read the real lock_enabled flag so peers recreate the bucket with the same object-lock
                // setting — object lock cannot be added after bucket creation.
                let lock_enabled = match metadata_sys::get(name).await {
                    Ok(bm) => bm.lock_enabled,
                    Err(err) => {
                        warn!(
                            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                            bucket = %name,
                            result = "backfill_bucket_metadata_read_failed",
                            fallback = "lock_enabled=false",
                            error = ?err,
                            "admin site replication state"
                        );
                        false
                    }
                };
                if let Err(err) =
                    broadcast_site_replication_make_bucket(name, lock_enabled, None, operation_bootstrap_token.as_deref()).await
                {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        bucket = %name,
                        result = "backfill_make_bucket_broadcast_failed",
                        error = ?err,
                        "admin site replication state"
                    );
                    errors.push(format!("{name}: make-bucket broadcast failed: {err}"));
                }
                // Kick a resync toward every remote peer so existing objects travel across.
                for peer in operation_state.peers.values() {
                    if peer.deployment_id == operation_local_peer.deployment_id
                        || same_identity_endpoint(&peer.endpoint, &operation_local_peer.endpoint)
                    {
                        continue;
                    }
                    let manifest = site_bucket_resync_manifest_entry(name, peer, OffsetDateTime::now_utc()).await;
                    let result = if manifest.target_arn.is_empty() {
                        manifest
                    } else {
                        start_site_bucket_resync(name, &manifest.target_arn, &operation_resync_id).await
                    };
                    if result.status == "failed" {
                        warn!(
                            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                            bucket = %name,
                            peer = %peer.endpoint,
                            result = "backfill_resync_kick_failed",
                            detail = %result.err_detail,
                            "admin site replication state"
                        );
                        errors.push(format!("{name} -> {}: resync kick failed: {}", peer.endpoint, result.err_detail));
                    }
                }
                errors
            })
            .await;
            match bucket_errors {
                Ok(bucket_errors) => errors.extend(bucket_errors),
                Err(err) => {
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        bucket = %lock_bucket,
                        result = "backfill_bucket_mutation_lock_failed",
                        error = ?err,
                        "admin site replication state"
                    );
                    errors.push(format!("{lock_bucket}: bucket mutation lock failed: {err}"));
                }
            }
        }
        errors
    })
}

fn refresh_bucket_targets_after_service_account_rotation() -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let Some(store) = current_object_store_handle() else {
            return;
        };
        let buckets = match store.list_bucket(&BucketOptions::default()).await {
            Ok(buckets) => buckets,
            Err(err) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "rotation_target_refresh_list_buckets_failed",
                    error = ?err,
                    "admin site replication state"
                );
                return;
            }
        };

        for bucket in buckets {
            if crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
                continue;
            }
            if let Err(err) = ensure_site_replication_bucket_targets(&bucket.name).await {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    bucket = %bucket.name,
                    result = "rotation_target_refresh_failed",
                    error = ?err,
                    "admin site replication state"
                );
            }
        }
    })
}

fn refresh_bucket_targets_after_endpoint_edit<'a>(
    pending_id: &'a str,
    service_account_secret_key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        admin_endpoint::registered_peers().await?;
        let store = current_object_store_handle()
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "object store is not initialized".to_string()))?;
        let buckets = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;

        // Every bucket already rewritten in this pass carries the edited peer's
        // target. A remove accepted mid-pass must undo all of them, not just the
        // one in flight: the remove's own cleanup may have already walked past a
        // bucket this loop wrote afterwards.
        let mut rewritten = Vec::new();
        for bucket in buckets {
            if crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(&bucket.name) {
                continue;
            }
            let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(&bucket.name)
                .await
                .map_err(ApiError::from)?;
            // Read-only per bucket: the pending refresh is re-read (and re-checked)
            // every round, and the writes below are bucket metadata, not state.
            let state = load_site_replication_state().await?;
            let Some(pending) = pending_endpoint_refresh(&state).filter(|pending| pending.id == pending_id) else {
                return Err(endpoint_refresh_state_changed());
            };
            let target_state = endpoint_refresh_target_state(&state, &pending);
            let local_peer = current_local_runtime_peer(&target_state);
            let _targets_guard = lock_bucket_targets_metadata(&bucket.name).await;
            let replication_config = bucket_replication_config_for_target_refresh(&bucket.name).await?;
            let written = ensure_site_replication_bucket_targets_with_runtime(
                &bucket.name,
                &target_state,
                &local_peer,
                replication_config.as_ref(),
                service_account_secret_key,
                expected_incarnation_id,
            )
            .await?;
            if written {
                reload_bucket_metadata_on_peers(&bucket.name, "site_replication_endpoint_refresh", false).await;
            }

            rewritten.push(bucket.name.clone());

            // A remove accepted on another node can clear this journal while the
            // bucket rewrite is in flight. Re-check after the write: if it removed
            // the edited peer, undo the stale targets this pass restored, after
            // releasing the process-local target lock. If it committed the same
            // edit, the write is equivalent but this driver no longer owns
            // finalization.
            let latest = load_site_replication_state().await?;
            let postwrite = endpoint_refresh_postwrite_state(&latest, pending_id, &pending.peer.deployment_id);
            drop(_targets_guard);
            if postwrite == EndpointRefreshPostwriteState::TargetRemoved {
                let removed = HashSet::from([pending.peer.deployment_id.clone()]);
                let mut cleanup_error = None;
                for name in &rewritten {
                    // Attempt every bucket: one failure must not leave the rest
                    // of this pass's stale targets behind.
                    if let Err(err) = cleanup_removed_site_replication_bucket(name, &removed).await {
                        cleanup_error.get_or_insert(err);
                    }
                }
                if let Some(err) = cleanup_error {
                    return Err(err);
                }
            }
            if postwrite != EndpointRefreshPostwriteState::Current {
                return Err(endpoint_refresh_state_changed());
            }
        }

        Ok(())
    })
}

fn site_bucket_resync_manifest_entry<'a>(
    bucket: &'a str,
    peer: &'a PeerInfo,
    now: OffsetDateTime,
) -> BoxFuture<'a, ResyncBucketStatus> {
    async move {
        let mut entry = ResyncBucketStatus {
            bucket: bucket.to_string(),
            status: "pending".to_string(),
            created_at: Some(now),
            updated_at: Some(now),
            ..Default::default()
        };
        let _targets_guard = lock_bucket_targets_metadata(bucket).await;
        // Read what is persisted, not this node's cache: the wiring may have
        // been written by another node moments ago (`start_site_bucket_resync`
        // already reads its targets from disk), and an operator resync must see
        // the same records the drive will use.
        let (config, targets) = match site_bucket_resync_persisted_wiring(bucket).await {
            Ok(wiring) => wiring,
            Err(err) => {
                entry.status = "failed".to_string();
                entry.err_detail = summarize_peer_error_detail(&err.to_string());
                return entry;
            }
        };
        let Some(target) = site_bucket_resync_target_for_peer(bucket, &config, &targets, peer) else {
            entry.status = "failed".to_string();
            entry.err_detail = "no site replication target found for peer".to_string();
            return entry;
        };
        let (has_arn, existing_object_enabled) = config.has_existing_object_replication(&target.arn);
        if !has_arn || !existing_object_enabled {
            entry.status = "failed".to_string();
            entry.err_detail = "existing object replication is not enabled for the peer target".to_string();
            return entry;
        }
        entry.target_arn = target.arn.clone();
        entry
    }
    .boxed()
}

/// The bucket target a site resync drives for `peer`: the one the derived
/// `site-repl-<deployment id>` rule names. Matching targets by peer endpoint
/// or deployment id also catches an operator's bucket-level target to the
/// same site (different target bucket and credentials), which either aborted
/// the bucket as "multiple remote targets matched peer" or drove the resync
/// into the operator's bucket (rustfs/backlog#2489). Without a derived rule
/// the site target is recognised by its shape, as MinIO's
/// `getRemoteARNForPeer` does: the same-name target bucket on the peer.
fn site_bucket_resync_target_for_peer<'a>(
    bucket: &str,
    config: &PersistedReplicationConfiguration,
    targets: &'a BucketTargets,
    peer: &PeerInfo,
) -> Option<&'a BucketTarget> {
    let replication_targets = || {
        targets
            .targets
            .iter()
            .filter(|target| target.target_type == BucketTargetType::ReplicationService)
    };
    if let Some(arn) = config
        .rules
        .iter()
        .find(|rule| site_replication_rule_deployment_id(rule) == Some(peer.deployment_id.as_str()))
        .map(|rule| rule.destination.bucket.as_str())
    {
        return replication_targets().find(|target| target.arn == arn);
    }
    replication_targets().find(|target| target.target_bucket == bucket && bucket_target_matches_peer(target, peer))
}

/// The persisted replication configuration and bucket targets, bypassing the
/// node-local metadata cache. `ConfigNotFound` surfaces for a bucket without
/// a replication configuration, matching the cached read's error.
fn site_bucket_resync_persisted_wiring(
    bucket: &str,
) -> BoxFuture<'_, Result<(PersistedReplicationConfiguration, BucketTargets), StorageError>> {
    Box::pin(async move {
        let metadata = metadata_sys::get_config_from_disk(bucket).await?;
        let config = metadata.replication_config.ok_or(StorageError::ConfigNotFound)?;
        Ok((config, metadata.bucket_target_config.unwrap_or_default()))
    })
}

fn start_site_bucket_resync<'a>(bucket: &'a str, target_arn: &'a str, resync_id: &'a str) -> BoxFuture<'a, ResyncBucketStatus> {
    Box::pin(async move {
        let mut bucket_status = ResyncBucketStatus {
            bucket: bucket.to_string(),
            target_arn: target_arn.to_string(),
            status: "running".to_string(),
            ..Default::default()
        };
        let Some(pool) = current_replication_pool_handle() else {
            bucket_status.status = "failed".to_string();
            bucket_status.err_detail = "replication pool is not initialized".to_string();
            return bucket_status;
        };
        let _targets_guard = lock_bucket_targets_metadata(bucket).await;
        let transaction_guard = match metadata_sys::acquire_bucket_metadata_transaction_lock(bucket).await {
            Ok(guard) => guard,
            Err(_) => {
                bucket_status.status = "failed".to_string();
                bucket_status.err_detail = "replication target metadata transaction lock is unavailable".to_string();
                return bucket_status;
            }
        };

        let (config, targets) = match site_bucket_resync_persisted_wiring(bucket).await {
            Ok(wiring) => wiring,
            Err(err) => {
                bucket_status.status = "failed".to_string();
                bucket_status.err_detail = err.to_string();
                return bucket_status;
            }
        };
        let Some(target_index) = targets
            .targets
            .iter()
            .position(|target| target.target_type == BucketTargetType::ReplicationService && target.arn == target_arn)
        else {
            bucket_status.status = "failed".to_string();
            bucket_status.err_detail = "recorded remote target no longer exists".to_string();
            return bucket_status;
        };

        let existing_reset_id = targets.targets[target_index].reset_id.clone();
        if !existing_reset_id.is_empty() && existing_reset_id != resync_id {
            let existing_is_active = pool
                .get_bucket_resync_status(bucket)
                .await
                .ok()
                .and_then(|status| status.targets_map.get(target_arn).cloned())
                .is_none_or(|target| target.resync_id != existing_reset_id || site_bucket_resync_is_active(target.resync_status));
            if existing_is_active {
                bucket_status.status = "conflict".to_string();
                bucket_status.err_detail = "target belongs to a different active resync operation".to_string();
                return bucket_status;
            }
        }

        let reset_before = Some(OffsetDateTime::now_utc());
        let target_arn = {
            let target = &targets.targets[target_index];

            let (has_arn, existing_object_enabled) = config.has_existing_object_replication(&target.arn);
            if !has_arn || !existing_object_enabled {
                bucket_status.status = "failed".to_string();
                bucket_status.err_detail = "existing object replication is not enabled for the peer target".to_string();
                return bucket_status;
            }

            target.arn.clone()
        };

        let opts = replication::resync_opts(bucket, target_arn.clone(), resync_id, reset_before);
        let admission_pool = pool.clone();
        let activation_pool = pool.clone();
        let _committed_targets = match replication::commit_resync_target(
        targets,
        opts,
        move |opts| async move {
            let admission = admission_pool.admit_bucket_resync(opts).await;
            rustfs_scanner_metrics::metrics::global_metrics().record_site_resync_admission(&admission);
            admission
        },
        move |encoded| async move {
            metadata_sys::update_bucket_targets_under_transaction_lock(&transaction_guard, bucket, encoded)
                .await
                .map(|_| ())
                .map_err(|_| {
                    StorageError::other(
                        "replication resync was accepted but target metadata commit failed; retry the same resync ID to reconcile",
                    )
                })
        },
        move |opts, recovering| async move { activation_pool.activate_bucket_resync(opts, recovering).await },
    )
    .await
    {
        Ok(targets) => targets,
        Err(err) => {
            bucket_status.status = "failed".to_string();
            if let Some(active_resync_id) = replication::resync_start_conflict_id(&err) {
                bucket_status.status = "conflict".to_string();
                bucket_status.err_detail =
                    format!("replication resync {active_resync_id} is already active for this target");
            } else {
                bucket_status.err_detail = err.to_string();
            }
            return bucket_status;
        }
    };
        bucket_status
    })
}

fn cancel_site_bucket_resync<'a>(bucket: &'a str, target_arn: &'a str, resync_id: &'a str) -> BoxFuture<'a, ResyncBucketStatus> {
    Box::pin(async move {
        let mut bucket_status = ResyncBucketStatus {
            bucket: bucket.to_string(),
            target_arn: target_arn.to_string(),
            status: "canceled".to_string(),
            ..Default::default()
        };
        let expected_incarnation_id = match metadata_sys::capture_bucket_metadata_incarnation(bucket).await {
            Ok(incarnation_id) => incarnation_id,
            Err(err) => {
                bucket_status.status = "failed".to_string();
                bucket_status.err_detail = err.to_string();
                return bucket_status;
            }
        };
        let targets_guard = lock_bucket_targets_metadata(bucket).await;

        let mut targets = match metadata_sys::list_bucket_targets(bucket).await {
            Ok(targets) => targets,
            Err(err) => {
                bucket_status.status = "failed".to_string();
                bucket_status.err_detail = err.to_string();
                return bucket_status;
            }
        };

        let Some(target) = targets.targets.iter_mut().find(|target| {
            target.target_type == BucketTargetType::ReplicationService && target.arn == target_arn && target.reset_id == resync_id
        }) else {
            bucket_status.status = "failed".to_string();
            bucket_status.err_detail = "recorded resync target is not in progress".to_string();
            return bucket_status;
        };

        let target_arn = target.arn.clone();

        let Some(pool) = current_replication_pool_handle() else {
            bucket_status.status = "failed".to_string();
            bucket_status.err_detail = "replication pool is not initialized".to_string();
            return bucket_status;
        };

        if let Err(err) = pool
            .cancel_bucket_resync(replication::resync_opts(bucket, target_arn, resync_id, None))
            .await
        {
            bucket_status.status = "failed".to_string();
            bucket_status.err_detail = err.to_string();
            return bucket_status;
        }

        target.reset_id.clear();
        target.reset_before_date = None;

        let json_targets = match serde_json::to_vec(&targets) {
            Ok(json_targets) => json_targets,
            Err(err) => {
                bucket_status.status = "failed".to_string();
                bucket_status.err_detail = err.to_string();
                return bucket_status;
            }
        };

        if let Err(err) =
            metadata_sys::update_if_incarnation(bucket, BUCKET_TARGETS_FILE, json_targets, expected_incarnation_id).await
        {
            bucket_status.status = "failed".to_string();
            bucket_status.err_detail = err.to_string();
            return bucket_status;
        }
        drop(targets_guard);

        bucket_status
    })
}

fn recorded_site_resync_status(
    state: SiteReplicationState,
    local_id: &str,
    resync_id: &str,
) -> S3Result<(String, SRResyncOpStatus)> {
    let mut matches = state
        .resync_status
        .into_iter()
        .filter(|(_, status)| !resync_id.is_empty() && status.resync_id == resync_id);
    let (peer_id, status) = matches.next().ok_or_else(|| s3_error!(NoSuchKey, "site resync not found"))?;
    if matches.next().is_some()
        || local_id.is_empty()
        || !state.peers.contains_key(local_id)
        || peer_id.is_empty()
        || peer_id == local_id
        || state.peers.get(&peer_id).is_none_or(|peer| peer.deployment_id != peer_id)
        || status.truncated
        || !status.next_continuation_token.is_empty()
    {
        return Err(s3_error!(ServiceUnavailable, "site resync identity is unavailable"));
    }
    for bucket in &status.buckets {
        // A v3 manifest can contain unstarted or failed buckets before a
        // generation has been assigned to their individual target.
        if (bucket.generation != 0 && bucket.generation != status.generation)
            || replication_target_arn_deployment_id(&bucket.target_arn).is_some_and(|id| id != peer_id)
        {
            return Err(s3_error!(ServiceUnavailable, "site resync target is inconsistent"));
        }
    }
    Ok((peer_id, status))
}

fn observe_site_resync_bucket(
    bucket: &mut ResyncBucketStatus,
    resync_id: &str,
    live: &replication::BucketReplicationResyncStatus,
) -> bool {
    let Some(target) = live.targets_map.get(&bucket.target_arn) else {
        return false;
    };
    if target.resync_id != resync_id
        || (!target.bucket.is_empty() && target.bucket != bucket.bucket)
        || target.resync_status == replication::ResyncStatusType::NoResync
        || (site_bucket_resync_is_active(target.resync_status) && target.last_update < bucket.updated_at)
    {
        return false;
    }
    let (started, updated) = (bucket.started_at, bucket.updated_at);
    apply_site_resync_target_status(bucket, target);
    bucket.started_at = bucket.started_at.or(started);
    bucket.updated_at = bucket.updated_at.max(updated);
    true
}

/// Read one site run without admitting, recovering or persisting bucket work.
/// Only recorded progress timestamps contribute to the returned snapshot.
pub(super) async fn read_site_resync_status(resync_id: &str) -> S3Result<(String, SRResyncOpStatus)> {
    let local_id = current_deployment_id().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let (peer_id, mut status) = recorded_site_resync_status(load_site_replication_state().await?, &local_id, resync_id)?;
    let Some(pool) = current_replication_pool_handle() else {
        return Ok((peer_id, status));
    };
    let recorded_update = status.updated_at;
    let mut read_progress = false;
    let mut changed = false;
    for bucket in &mut status.buckets {
        if bucket.target_arn.is_empty() || !matches!(bucket.status.as_str(), "pending" | "running" | "started" | "conflict") {
            continue;
        }
        read_progress = true;
        let live = pool
            .get_bucket_resync_status(&bucket.bucket)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable, "site resync progress is unavailable"))?;
        if observe_site_resync_bucket(bucket, resync_id, &live) {
            status.updated_at = status.updated_at.max(bucket.updated_at);
            changed = true;
        }
    }
    if read_progress {
        // A cancel or replacement can race the independent per-bucket reads.
        let (current_peer, current) = recorded_site_resync_status(load_site_replication_state().await?, &local_id, resync_id)?;
        if current_peer != peer_id || current.generation != status.generation || current.updated_at != recorded_update {
            return Err(s3_error!(ServiceUnavailable, "site resync changed during the read"));
        }
    }
    if changed {
        summarize_site_resync_progress(&mut status);
    }
    Ok((peer_id, status))
}

fn refresh_site_resync_status<'a>(mut status: SRResyncOpStatus, peer: &'a PeerInfo) -> BoxFuture<'a, SRResyncOpStatus> {
    Box::pin(async move {
        for bucket in &mut status.buckets {
            if bucket.target_arn.is_empty() && matches!(bucket.status.as_str(), "pending" | "running" | "started") {
                let resolved = site_bucket_resync_manifest_entry(&bucket.bucket, peer, OffsetDateTime::now_utc()).await;
                if resolved.target_arn.is_empty() {
                    bucket.status = "failed".to_string();
                    bucket.err_detail = resolved.err_detail;
                } else {
                    bucket.target_arn = resolved.target_arn;
                    bucket.status = "pending".to_string();
                }
            }
        }
        if let Some(pool) = current_replication_pool_handle() {
            for bucket in &mut status.buckets {
                if bucket.target_arn.is_empty() || bucket.status == "failed" {
                    continue;
                }
                match pool.get_bucket_resync_status(&bucket.bucket).await {
                    Ok(live) => match live.targets_map.get(&bucket.target_arn) {
                        Some(target) if target.resync_id == status.resync_id => {
                            apply_site_resync_target_status(bucket, target);
                        }
                        Some(target) if !target.resync_id.is_empty() && site_bucket_resync_is_active(target.resync_status) => {
                            bucket.status = "conflict".to_string();
                            bucket.err_detail = "recorded target belongs to a different resync operation".to_string();
                            bucket.updated_at = Some(OffsetDateTime::now_utc());
                        }
                        Some(target) if !target.resync_id.is_empty() => {
                            bucket.status = "failed".to_string();
                            bucket.err_detail =
                                "recorded resync operation was superseded by a terminal bucket resync".to_string();
                            bucket.updated_at = Some(OffsetDateTime::now_utc());
                            bucket.completed_at = bucket.updated_at;
                        }
                        _ if matches!(bucket.status.as_str(), "pending" | "running" | "started") => {
                            let previous = bucket.clone();
                            let mut recovered =
                                start_site_bucket_resync(&previous.bucket, &previous.target_arn, &status.resync_id).await;
                            recovered.created_at = previous.created_at;
                            recovered.started_at = previous.started_at.or(Some(OffsetDateTime::now_utc()));
                            recovered.updated_at = Some(OffsetDateTime::now_utc());
                            recovered.generation = status.generation;
                            recovered.err_detail = summarize_peer_error_detail(&recovered.err_detail);
                            *bucket = recovered;
                        }
                        _ => {}
                    },
                    Err(err) => {
                        bucket.err_detail = summarize_peer_error_detail(&err.to_string());
                        bucket.updated_at = Some(OffsetDateTime::now_utc());
                    }
                }
            }
        }
        summarize_site_resync_status(&mut status, OffsetDateTime::now_utc());
        status
    })
}

fn persist_site_resync_status<'a>(peer_id: &'a str, status: &'a SRResyncOpStatus) -> BoxFuture<'a, S3Result<()>> {
    async move {
        let peer_id = peer_id.to_string();
        let status = status.clone();
        update_site_replication_state(move |state| {
            // The run identity is checked inside the transaction: a cancel or a
            // newer run that committed while this progress snapshot was being
            // built must not be overwritten by it.
            if state
                .resync_status
                .get(&peer_id)
                .is_some_and(|current| current.resync_id != status.resync_id || current.generation != status.generation)
            {
                return Err(s3_error!(InvalidRequest, "site replication resync state changed"));
            }
            state.resync_status.insert(peer_id, status);
            Ok(())
        })
        .await
    }
    .boxed()
}

fn persist_new_site_resync_status<'a>(peer_id: &'a str, status: &'a SRResyncOpStatus) -> BoxFuture<'a, S3Result<()>> {
    async move {
        let peer_id = peer_id.to_string();
        let status = status.clone();
        update_site_replication_state(move |state| {
            if state.resync_status.get(&peer_id).is_some_and(site_resync_is_active) {
                return Err(s3_error!(InvalidRequest, "site replication resync is already active"));
            }
            state.resync_status.insert(peer_id, status);
            Ok(())
        })
        .await
    }
    .boxed()
}

fn apply_state_edit_req(mut state: SiteReplicationState, body: SRStateEditReq) -> SiteReplicationState {
    let Some(incoming_updated_at) = body.updated_at else {
        return state;
    };
    if state.updated_at.is_some_and(|current| incoming_updated_at <= current) {
        return state;
    }

    for (deployment_id, mut peer) in body.peers {
        if peer.deployment_id.is_empty() {
            peer.deployment_id = deployment_id.clone();
        }
        if let Some(current_peer) = state.peers.get_mut(&deployment_id) {
            current_peer.replicate_ilm_expiry = peer.replicate_ilm_expiry;
        } else {
            state.peers.insert(deployment_id, normalize_peer_info(peer));
        }
    }

    state.updated_at = Some(incoming_updated_at);
    state
}

fn is_stale_update(local_updated_at: OffsetDateTime, incoming_updated_at: Option<OffsetDateTime>) -> bool {
    incoming_updated_at.is_some_and(|incoming_updated_at| incoming_updated_at < local_updated_at)
}

/// Verdict for an incoming IAM item judged against the local record it would
/// overwrite or delete (backlog#2291).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IamItemVerdict {
    /// Apply the item: there is no local record, the item carries no source
    /// timestamp (older peer), or it is at least as new as the local record.
    Apply,
    /// The local record was written from a newer source change; acknowledge the
    /// item without touching the record. Covers both directions: a delayed
    /// grant must not undo a newer revoke, and a delayed revoke must not undo a
    /// newer grant.
    SkipStale,
}

/// Ordering rule shared by the `policy`, `policy-mapping` and `group-info`
/// item paths (and matching `iam-user` / `service-account`).
///
/// `local_record_updated_at` is `None` when the targeted record does not
/// exist locally: nothing can be stale relative to an absent record, so a
/// create is applied and a delete falls through to the idempotent no-op paths
/// (backlog#2071). A record that exists but predates timestamps passes
/// `Some(UNIX_EPOCH)` and therefore never rejects an item.
fn judge_iam_item_staleness(
    local_record_updated_at: Option<OffsetDateTime>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> IamItemVerdict {
    match local_record_updated_at {
        Some(local_updated_at) if is_stale_update(local_updated_at, incoming_updated_at) => IamItemVerdict::SkipStale,
        _ => IamItemVerdict::Apply,
    }
}

/// What stands in for a record that is not here: the time of its deletion. A change that brings the record back has to be
/// later. If both have the same time the deletion wins, as on a site that has the record when it hears of the deletion.
fn deletion_to_beat(deleted_at: Option<OffsetDateTime>, is_deletion: bool) -> Option<OffsetDateTime> {
    if is_deletion {
        deleted_at
    } else {
        deleted_at.map(|deleted_at| deleted_at.saturating_add(time::Duration::NANOSECOND))
    }
}

fn bucket_meta_local_updated_at(
    bucket_meta: &crate::admin::storage_api::bucket::metadata::BucketMetadata,
    config_file: &str,
) -> OffsetDateTime {
    match config_file {
        BUCKET_POLICY_CONFIG => bucket_meta.policy_config_updated_at,
        BUCKET_TAGGING_CONFIG => bucket_meta.tagging_config_updated_at,
        BUCKET_VERSIONING_CONFIG => bucket_meta.versioning_config_updated_at,
        OBJECT_LOCK_CONFIG => bucket_meta.object_lock_config_updated_at,
        BUCKET_SSECONFIG => bucket_meta.encryption_config_updated_at,
        BUCKET_REPLICATION_CONFIG => bucket_meta.replication_config_updated_at,
        BUCKET_QUOTA_CONFIG_FILE => bucket_meta.quota_config_updated_at,
        BUCKET_LIFECYCLE_CONFIG => bucket_meta.lifecycle_config_updated_at,
        BUCKET_CORS_CONFIG => bucket_meta.cors_config_updated_at,
        _ => OffsetDateTime::UNIX_EPOCH,
    }
}

fn apply_bucket_meta_item(item: SRBucketMeta) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        let Some(store) = current_object_store_handle() else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };
        let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(&item.bucket)
            .await
            .map_err(ApiError::from)?;

        store
            .get_bucket_info(&item.bucket, &BucketOptions::default())
            .await
            .map_err(ApiError::from)?;

        let config_file = match item.r#type.as_str() {
            "policy" => BUCKET_POLICY_CONFIG,
            "tags" => BUCKET_TAGGING_CONFIG,
            "version-config" => BUCKET_VERSIONING_CONFIG,
            "object-lock-config" => OBJECT_LOCK_CONFIG,
            "sse-config" => BUCKET_SSECONFIG,
            "replication-config" => BUCKET_REPLICATION_CONFIG,
            "quota-config" => BUCKET_QUOTA_CONFIG_FILE,
            "lc-config" => BUCKET_LIFECYCLE_CONFIG,
            "cors-config" => BUCKET_CORS_CONFIG,
            _ => {
                return Err(s3_error!(
                    NotImplemented,
                    "site replication bucket metadata type `{}` is not supported",
                    item.r#type
                ));
            }
        };

        let incoming_updated_at = if item.r#type == "lc-config" {
            item.expiry_updated_at.or(item.updated_at)
        } else {
            item.updated_at
        };
        let targets_guard = if item.r#type == "replication-config" {
            Some(lock_bucket_targets_metadata(&item.bucket).await)
        } else {
            None
        };
        // lc-config staleness is judged on the expiry axis inside its merge block
        // below: `lifecycle_config_updated_at` moves on local transition-only
        // edits too, which would shadow newer peer expiry updates.
        if item.r#type != "lc-config"
            && let Ok(bucket_meta) = metadata_sys::get(&item.bucket).await
        {
            let local_updated_at = bucket_meta_local_updated_at(&bucket_meta, config_file);
            if is_stale_update(local_updated_at, incoming_updated_at) {
                return Ok(());
            }
        }

        // Nothing to write and nothing on disk to clear: the common case for a site joining a
        // replicated bucket, where every incoming rule is the sender's own. Skipping the write
        // avoids stamping an empty config over a bucket that never had one;
        // `ensure_site_replication_bucket_setup` below still installs this site's own rules.
        let mut skip_config_write = false;
        let merged_replication_config = if item.r#type == "replication-config" {
            let incoming = item
                .replication_config
                .as_ref()
                .map(|raw| {
                    let data = decode_bucket_meta_wire_value(raw);
                    deserialize::<PersistedReplicationConfiguration>(&data)
                })
                .transpose()
                .map_err(|e| s3_error!(InvalidRequest, "invalid replication config: {e}"))?;
            let local = match metadata_sys::get_replication_config(&item.bucket).await {
                Ok((config, _)) => Some(config),
                Err(StorageError::ConfigNotFound) => None,
                Err(err) => return Err(ApiError::from(err).into()),
            };
            let local_absent = local.is_none();
            let site_deployment_ids = site_replication_deployment_ids().await?;
            let contract = if item.derived_rule_contract {
                OperatorRuleContract::Derived
            } else {
                OperatorRuleContract::Legacy
            };
            match merge_incoming_replication_config(incoming, local, &site_deployment_ids, contract) {
                Some(config) => Some(serialize(&config).map_err(|e| {
                    S3Error::with_message(S3ErrorCode::InternalError, format!("serialize replication failed: {e}"))
                })?),
                None => {
                    skip_config_write = local_absent;
                    None
                }
            }
        } else {
            None
        };

        let (merged_lifecycle_config, lifecycle_guard) = if item.r#type == "lc-config" {
            // Receiver-side gate, symmetric with the sender hook: a peer must not
            // install expiry rules here while `replicateILMExpiry` is off. When
            // the state cannot be read, fall through and apply (pre-gate
            // behavior) rather than silently dropping a legitimate update. Note
            // the gate acks with 200 — the sender treats the item as delivered
            // and will not retry; items skipped inside the enable-flag
            // propagation window are healed by repair, not by retry.
            if let Ok(state) = load_site_replication_state().await
                && !site_replication_state_replicates_ilm_expiry(&state)
            {
                return Ok(());
            }

            let incoming = match item.expiry_lc_config.as_ref() {
                Some(raw) => {
                    let data = decode_bucket_meta_wire_value(raw);
                    match deserialize::<rustfs_gateway_types::persistence::PersistedLifecycleConfiguration>(&data) {
                        Ok(config) => Some(config),
                        // MinIO's delete tombstone / transition-only state is a
                        // zero-rule document the strict deserializer rejects; it
                        // means "no expiry rules here" (delete semantics). Any
                        // other malformed payload is rejected — treating it as a
                        // delete would let a bad payload erase local expiry rules.
                        Err(_) if is_zero_rule_lifecycle_tombstone(&data) => None,
                        Err(e) => return Err(s3_error!(InvalidRequest, "invalid lifecycle config: {e}")),
                    }
                }
                None => None,
            };
            let lifecycle_guard =
                metadata_sys::acquire_bucket_metadata_transaction_lock_for_incarnation(&item.bucket, expected_incarnation_id)
                    .await
                    .map_err(ApiError::from)?;
            let local_metadata = metadata_sys::get_config_from_disk(&item.bucket)
                .await
                .map_err(ApiError::from)?;
            let local = if local_metadata.lifecycle_config_xml.is_empty() {
                None
            } else {
                Some(
                    deserialize::<rustfs_gateway_types::persistence::PersistedLifecycleConfiguration>(
                        &local_metadata.lifecycle_config_xml,
                    )
                    .map_err(|e| {
                        S3Error::with_message(S3ErrorCode::InternalError, format!("invalid local lifecycle config: {e}"))
                    })?,
                )
            };
            let whole_config_axis = local_metadata.lifecycle_config_updated_at;
            let local_axis = local_lifecycle_staleness_axis(local.as_ref(), whole_config_axis)
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("invalid local lifecycle config: {e}")))?;
            if is_stale_update(local_axis, incoming_updated_at) {
                return Ok(());
            }
            let local_absent = local.is_none();
            let merged = match merge_incoming_lifecycle_config(incoming, local, incoming_updated_at)
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize lifecycle failed: {e}")))?
            {
                Some(config) => Some(serialize(&config).map_err(|e| {
                    S3Error::with_message(S3ErrorCode::InternalError, format!("serialize lifecycle failed: {e}"))
                })?),
                None => {
                    skip_config_write = local_absent;
                    None
                }
            };
            (merged, Some(lifecycle_guard))
        } else {
            (None, None)
        };

        let data = match item.r#type.as_str() {
            "policy" => item
                .policy
                .map(|mut policy| {
                    BucketPolicy::normalize_cors_actions(&mut policy);
                    serde_json::to_vec(&policy)
                })
                .transpose()
                .map_err(|e| s3_error!(InvalidRequest, "invalid bucket policy: {}", e))?,
            "quota-config" => item
                .quota
                .map(|quota| serde_json::to_vec(&quota))
                .transpose()
                .map_err(|e| s3_error!(InvalidRequest, "invalid bucket quota: {}", e))?,
            "tags" => decode_bucket_meta_wire_option(item.tags),
            "version-config" => decode_bucket_meta_wire_option(item.versioning),
            "object-lock-config" => decode_bucket_meta_wire_option(item.object_lock_config),
            "sse-config" => decode_bucket_meta_wire_option(item.sse_config),
            "replication-config" => merged_replication_config,
            "lc-config" => merged_lifecycle_config,
            "cors-config" => decode_bucket_meta_wire_option(item.cors),
            _ => unreachable!(),
        };

        // Persist the SOURCE `updated_at` as the stored `*_config_updated_at`
        // stamp, on writes and on deletes alike (backlog#2292). The staleness
        // gate above compares the next item's source time against that stamp, so
        // stamping the local apply time would reject a newer source edit that was
        // merely delivered after this write or delete (two quick edits under
        // delivery delay, or a peer clock ahead of ours).
        // Items without a source time keep the local stamp; lc-config keeps it
        // too: its staleness axis is the in-document `expiry_updated_at` the merge
        // above records, and the whole-config time is only its deletion / legacy
        // lower bound.
        let source_updated_at = if item.r#type == "lc-config" { None } else { item.updated_at };

        if !skip_config_write {
            if let Some(data) = data {
                if item.r#type == "quota-config" {
                    let quota: BucketQuota = serde_json::from_slice(&data)
                        .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid bucket quota: {e}")))?;
                    if quota.has_unsupported_reservation_protocol() {
                        return Err(S3Error::with_message(
                            S3ErrorCode::InvalidRequest,
                            "unsupported bucket quota reservation protocol".to_string(),
                        ));
                    }
                    if quota.reservation_protocol.is_some() {
                        let proof = crate::admin::storage_api::acquire_or_probe_cross_pool_fence_fleet_proof()
                            .await
                            .ok_or_else(|| {
                                S3Error::with_message(
                                    S3ErrorCode::ServiceUnavailable,
                                    "durable quota capability is not confirmed across the cluster".to_string(),
                                )
                            })?;
                        match source_updated_at {
                            Some(source_updated_at) => {
                                metadata_sys::update_quota_if_incarnation_at(
                                    &item.bucket,
                                    data,
                                    expected_incarnation_id,
                                    &proof,
                                    source_updated_at,
                                )
                                .await
                            }
                            None => {
                                metadata_sys::update_quota_if_incarnation(&item.bucket, data, expected_incarnation_id, &proof)
                                    .await
                            }
                        }
                        .map_err(ApiError::from)?;
                    } else {
                        write_replicated_bucket_config(
                            &item.bucket,
                            config_file,
                            data,
                            expected_incarnation_id,
                            source_updated_at,
                        )
                        .await?;
                    }
                } else {
                    if let Some(guard) = lifecycle_guard.as_ref() {
                        metadata_sys::update_under_transaction_lock(guard, &item.bucket, config_file, data)
                            .await
                            .map_err(ApiError::from)?;
                    } else {
                        write_replicated_bucket_config(
                            &item.bucket,
                            config_file,
                            data,
                            expected_incarnation_id,
                            source_updated_at,
                        )
                        .await?;
                    }
                }
            } else {
                if let Some(guard) = lifecycle_guard.as_ref() {
                    match incoming_updated_at {
                        Some(removed_at) => {
                            metadata_sys::delete_under_transaction_lock_at(guard, &item.bucket, config_file, removed_at).await
                        }
                        None => metadata_sys::delete_under_transaction_lock(guard, &item.bucket, config_file).await,
                    }
                    .map_err(ApiError::from)?;
                } else {
                    // A delete is stamped like a write: the source time survives
                    // as the config's `*_config_updated_at`, so a newer source
                    // re-create delivered later is not judged stale against the
                    // local time this delete landed (backlog#2292).
                    match source_updated_at {
                        Some(source_updated_at) => {
                            metadata_sys::delete_if_incarnation_at(
                                &item.bucket,
                                config_file,
                                expected_incarnation_id,
                                source_updated_at,
                            )
                            .await
                        }
                        None => metadata_sys::delete_if_incarnation(&item.bucket, config_file, expected_incarnation_id).await,
                    }
                    .map_err(ApiError::from)?;
                }
            }
        }
        drop(lifecycle_guard);
        drop(targets_guard);

        if !skip_config_write {
            reload_bucket_metadata_on_peers(&item.bucket, "site_replication_bucket_meta", item.r#type == "lc-config").await;
        }

        if item.r#type == "replication-config" {
            // Rebuild the local outbound rules too: a site that joined an already-replicated
            // bucket receives this item before it has any `site-repl-*` rule of its own.
            ensure_site_replication_bucket_setup_for_incarnation(&item.bucket, expected_incarnation_id).await?;
        }

        if item.r#type == "version-config"
            && metadata_sys::get_versioning_config(&item.bucket)
                .await
                .ok()
                .is_some_and(|(config, _)| config.enabled())
        {
            ensure_site_replication_bucket_setup_for_incarnation(&item.bucket, expected_incarnation_id).await?;
        }

        Ok(())
    })
}

/// Write one replicated bucket config, stamped with the item's source
/// `updated_at` when it carries one and with the local clock otherwise
/// (backlog#2292; see [`apply_bucket_meta_item`]).
fn write_replicated_bucket_config<'a>(
    bucket: &'a str,
    config_file: &'a str,
    data: Vec<u8>,
    expected_incarnation_id: Uuid,
    source_updated_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        match source_updated_at {
            Some(source_updated_at) => {
                metadata_sys::update_if_incarnation_at(bucket, config_file, data, expected_incarnation_id, source_updated_at)
                    .await
            }
            None => metadata_sys::update_if_incarnation(bucket, config_file, data, expected_incarnation_id).await,
        }
        .map_err(ApiError::from)?;
        Ok(())
    })
}

fn group_info_requires_upsert(update: &rustfs_madmin::GroupAddRemove) -> bool {
    !update.is_remove
}

#[derive(Debug)]
struct ReplicatedServiceAccountPolicy {
    policy: Option<Policy>,
    is_envelope: bool,
}

impl ReplicatedServiceAccountPolicy {
    fn for_existing_account(self) -> Option<Policy> {
        if self.is_envelope {
            Some(self.policy.unwrap_or_default())
        } else {
            self.policy
        }
    }

    fn metadata_for_existing_account(&self, value: String) -> Option<String> {
        (self.is_envelope || !value.is_empty()).then_some(value)
    }
}

fn decode_replicated_session_policy(raw: &str) -> S3Result<Policy> {
    let policy = Policy::from_stored_json(raw.as_bytes())
        .map_err(|err| s3_error!(InvalidRequest, "invalid replicated service account session policy: {}", err))?;
    policy
        .validate()
        .map_err(|err| s3_error!(InvalidRequest, "invalid replicated service account session policy: {}", err))?;
    Ok(policy)
}

fn decode_service_account_replication_policy(
    create: &SRSvcAccCreate,
    envelope: Option<&rustfs_madmin::SRSvcAccReplicationEnvelope>,
    incoming_updated_at: Option<OffsetDateTime>,
    local_updated_at: Option<OffsetDateTime>,
) -> S3Result<Option<ReplicatedServiceAccountPolicy>> {
    if local_updated_at.is_some_and(|local_updated_at| is_stale_update(local_updated_at, incoming_updated_at)) {
        return Ok(None);
    }

    let Some(envelope) = envelope else {
        let policy = create
            .session_policy
            .as_str()
            .map(decode_replicated_session_policy)
            .transpose()?;
        return Ok(Some(ReplicatedServiceAccountPolicy {
            policy,
            is_envelope: false,
        }));
    };
    if envelope.version != SERVICE_ACCOUNT_ENVELOPE_VERSION || !create.claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM) {
        return Err(s3_error!(InvalidRequest, "invalid service account replication envelope"));
    }

    if incoming_updated_at.is_none() {
        return Err(s3_error!(InvalidRequest, "service account replication envelope has no revision"));
    }
    let policy = decode_replicated_session_policy(
        create
            .session_policy
            .as_str()
            .ok_or_else(|| s3_error!(InvalidRequest, "service account replication envelope has no session policy"))?,
    )?;
    if policy.statements.is_empty() && (!policy.id.is_empty() || !policy.version.is_empty())
        || policy.version.is_empty() && !policy.statements.is_empty()
    {
        return Err(s3_error!(InvalidRequest, "replicated service account policy is not normalized"));
    }
    let policy = (!policy.id.is_empty() || !policy.version.is_empty() || !policy.statements.is_empty()).then_some(policy);
    Ok(Some(ReplicatedServiceAccountPolicy {
        policy,
        is_envelope: true,
    }))
}

/// See `SiteReplicationHost::record_own_iam_change`. Changes without marks are ordered by the records that they leave, but a
/// policy may wait here for a user who is made.
fn record_own_iam_change(item: SRIAMItem) -> BoxFuture<'static, S3Result<()>> {
    let makes_user = item.iam_user.as_ref().is_some_and(|user| !user.is_delete_req);
    if !makes_user && iam_item_deletion_mark_entities(&item).is_empty() && iam_item_group_times(&item).is_empty() {
        return Box::pin(std::future::ready(Ok(())));
    }
    apply_iam_item_from(item, true)
}

/// Whether `item`, a change made on this site, does not hold here any more. No change from a peer is under way while the
/// site replication state is locked.
fn own_iam_change_is_undone<'a>(iam_sys: &'a IamSys<ObjectStore>, item: &'a SRIAMItem) -> BoxFuture<'a, bool> {
    Box::pin(async move {
        match item.r#type.as_str() {
            "policy" => item.policy.is_none() && iam_sys.get_policy_doc(&item.name).await.is_ok(),
            "iam-user" => item
                .iam_user
                .as_ref()
                .is_some_and(|user| user.is_delete_req && iam_sys.has_traces_of_user(&user.access_key)),
            "service-account" => match item.svc_acc_change.as_ref().and_then(|change| change.delete.as_ref()) {
                Some(deleted) => iam_sys.get_user(&deleted.access_key).await.is_some(),
                None => false,
            },
            "policy-mapping" => match item.policy_mapping.as_ref().filter(|mapping| mapping.policy.is_empty()) {
                Some(mapping) => match user_type_from_sr_wire(mapping.user_type) {
                    Some(user_type) => iam_sys
                        .get_mapped_policy_record(&mapping.user_or_group, user_type, mapping.is_group)
                        .await
                        .is_some(),
                    None => false,
                },
                None => false,
            },
            "group-info" => {
                let Some(change) = item.group_info.as_ref() else {
                    return false;
                };
                let update = &change.update_req;
                let group = iam_sys.get_group_info(&update.group).await;
                if update.is_remove && update.members.is_empty() {
                    return group.is_some()
                        || iam_sys
                            .get_mapped_policy_record(&update.group, UserType::Reg, true)
                            .await
                            .is_some();
                }
                let Some(group) = group else {
                    return !update.is_remove;
                };
                let enabled = matches!(update.status, GroupStatus::Enabled);
                update
                    .members
                    .iter()
                    .any(|member| group.members.contains(member) == update.is_remove)
                    || (change.status_changed_at.is_some() && (group.status == "enabled") != enabled)
            }
            _ => false,
        }
    })
}

fn apply_iam_item(item: SRIAMItem) -> BoxFuture<'static, S3Result<()>> {
    apply_iam_item_from(item, false)
}

/// `made_here` tells a change of this site from one of a peer. It has been made already, and only its marks are missing.
fn apply_iam_item_from(item: SRIAMItem, made_here: bool) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        let Some(iam_sys) = current_iam_handle() else {
            return Err(s3_error!(InvalidRequest, "iam not init"));
        };
        match item.r#type.as_str() {
            // MinIO madmin-go sends `SRIAMItemSTSAcc = "sts-account"`. The legacy alias
            // `sts-credential` (emitted by older RustFS releases) stays accepted permanently
            // so mixed-version RustFS sites keep replicating STS credentials during rolling
            // upgrades; it is a compatibility layer, not temporary code.
            //
            // STS credentials carry no source revision and leave no deletion mark,
            // so they stay outside the ordered transaction below.
            SR_IAM_ITEM_STS_ACC | SR_IAM_ITEM_STS_ACC_LEGACY => {
                return apply_iam_sts_account_item(&iam_sys, item.sts_credential).await;
            }
            rustfs_madmin::SR_IAM_ITEM_CONSOLE_LOGOUT => {
                let event = item
                    .console_logout
                    .ok_or_else(|| s3_error!(InvalidRequest, "consoleLogout is required"))?;
                return iam_sys
                    .revoke_console_sessions(&event)
                    .await
                    .map_err(|err| ApiError::from(err).into());
            }
            "policy" | "policy-mapping" | "group-info" | "iam-user" | "service-account" => {}
            _ => {
                return Err(s3_error!(
                    NotImplemented,
                    "site replication IAM item type `{}` is not supported",
                    item.r#type
                ));
            }
        }

        // One transaction per item (backlog#2291). The staleness verdict, the IAM
        // write and the deletion-mark commit run under the distributed
        // state-object lock, so an older grant and a newer revoke delivered
        // concurrently — to this node or to a sibling node of this site — are
        // applied one after the other, each judged against what the other left
        // behind. The write stamps the record with the item's source
        // `updated_at`, which is what the next item is judged against: stamping
        // the local apply time would reject a newer source edit that was merely
        // delivered later. A committed deletion leaves no record, so its source
        // timestamp is kept as a mark in the same commit; failing to persist the
        // mark fails the item, and the sender retries the (idempotent) deletion
        // rather than leaving a revoke that a stale grant could still undo.
        with_site_replication_state_transaction(move |mut state| async move {
            if made_here && !state.enabled() {
                return Ok(((), None));
            }
            // A peer may deliver an old snapshot before the recovery worker runs.
            // Resolve a committed local removal before judging that grant.
            let recovered = !made_here && crate::site_replication::resolve_inbound_iam_removal(&mut state).await?;
            let incoming_updated_at = item.updated_at;
            let mut mark_entities = iam_item_deletion_mark_entities(&item);
            mark_entities.extend(marks_for_older_sender(&iam_sys, &item).await);
            let mut marks = iam_item_group_times(&item);
            let early_policies = state.early_user_policies.clone();
            let made_user = item
                .iam_user
                .as_ref()
                .filter(|user| !user.is_delete_req)
                .map(|user| user.access_key.clone());
            let group_status = item
                .group_info
                .as_ref()
                .map(|group| &group.update_req)
                .map(|update| (update.group.clone(), matches!(update.status, GroupStatus::Enabled)));
            let removes_members = item.r#type == "group-info"
                && item.group_info.as_ref().is_some_and(|group| group.update_req.is_remove)
                && incoming_updated_at.is_some_and(|removed_at| iam_marks_cover(&state, removed_at));
            let deletes_user = item.iam_user.as_ref().is_some_and(|user| user.is_delete_req);
            let applied = match item.r#type.as_str() {
                _ if made_here && !own_iam_change_is_undone(&iam_sys, &item).await => Ok(IamItemVerdict::Apply),
                "policy" => apply_iam_policy_item(&iam_sys, &state, &item.name, item.policy, incoming_updated_at).await,
                "policy-mapping" => {
                    apply_iam_policy_mapping_item(&iam_sys, &mut state, item.policy_mapping, incoming_updated_at).await
                }
                "group-info" => apply_iam_group_info_item(&iam_sys, &state, item.group_info, incoming_updated_at).await,
                "iam-user" => apply_iam_user_item(&iam_sys, &mut state, item.iam_user, incoming_updated_at).await,
                "service-account" => {
                    apply_iam_service_account_item(&iam_sys, &state, item.svc_acc_change, incoming_updated_at).await
                }
                _ => unreachable!("unsupported IAM item types are rejected before the transaction"),
            };
            let verdict = match applied {
                Err(err) if made_here => {
                    // The marks count all the same: what the peers send later is judged by them.
                    warn!(
                        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                        item_type = %item.r#type,
                        result = "own_iam_change_not_repeated",
                        error = ?err,
                        "admin site replication state"
                    );
                    IamItemVerdict::Apply
                }
                applied => applied?,
            };
            if let Some(user) = made_user {
                match attach_early_user_policy(&iam_sys, &mut state, &user).await {
                    // The user is there, and the policy keeps waiting. The next reconciliation attaches it.
                    Err(err) if made_here => warn_waiting_policy_not_attached(&err),
                    attached => attached?,
                }
            }
            // With a mark for a status that was not taken over, the same change could never be applied later.
            if let Some((group, enabled)) = group_status {
                let present = iam_sys.get_group_info(&group).await;
                if present.is_none_or(|group| (group.status == "enabled") != enabled) {
                    let status = iam_group_status_mark_entity(&group);
                    mark_entities.retain(|entity| *entity != status);
                    marks.retain(|(entity, _)| *entity != status);
                }
            }
            // The members of a group are judged one by one. A removal that was too old for the group is on record too: it
            // may still be newer than an add that arrives later. The same goes for the deletion of a user who was made again
            // since, and what the earlier one had.
            if (verdict == IamItemVerdict::Apply || removes_members || deletes_user || made_here)
                && let Some(updated_at) = incoming_updated_at
            {
                marks.extend(mark_entities.into_iter().map(|entity| (entity, updated_at)));
            }
            let marked = !marks.is_empty() && record_iam_marks(&mut state, marks);
            Ok(((), (marked || recovered || state.early_user_policies != early_policies).then_some(state)))
        })
        .await
    })
}

/// The stamp a replicated write persists on the record: the item's source
/// `updated_at`, or the local clock for an item from a peer that predates
/// timestamps (those keep last-writer-wins, see [`judge_iam_item_staleness`],
/// except against a record from a site whose clock is ahead of this one).
fn replicated_write_stamp(incoming_updated_at: Option<OffsetDateTime>) -> OffsetDateTime {
    incoming_updated_at.unwrap_or_else(OffsetDateTime::now_utc)
}

fn apply_iam_policy_item<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    marks: &'a SiteReplicationState,
    name: &'a str,
    policy: Option<Value>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, S3Result<IamItemVerdict>> {
    Box::pin(async move {
        crate::admin::handlers::policies::validate_policy_name(name)?;
        // Judge the item against the local document's own timestamp — the source
        // time of the edit that wrote it — so a delayed older body (or delete)
        // cannot overwrite a newer edit; once the document is deleted, its
        // deletion mark stands in for it (backlog#2291).
        let local_updated_at = match iam_sys.get_policy_doc(name).await {
            Ok(doc) => Some(doc.update_date.unwrap_or(OffsetDateTime::UNIX_EPOCH)),
            Err(err) if rustfs_iam::error::is_err_no_such_policy(&err) => {
                deletion_to_beat(iam_deletion_mark(marks, &[iam_policy_deletion_mark_entity(name)]), policy.is_none())
            }
            Err(err) => return Err(ApiError::from(err).into()),
        };
        if judge_iam_item_staleness(local_updated_at, incoming_updated_at) == IamItemVerdict::SkipStale {
            return Ok(IamItemVerdict::SkipStale);
        }
        let Some(policy) = policy else {
            // Idempotent delete: the retry drain replays recorded deletions, and
            // an entity already absent here IS the converged outcome — erroring
            // would wedge the replay forever (backlog#2071).
            return match iam_sys
                .delete_policy_at(name, replicated_write_stamp(incoming_updated_at))
                .await
            {
                Ok(true) => Ok(IamItemVerdict::Apply),
                Ok(false) => Ok(IamItemVerdict::SkipStale),
                Err(err) if rustfs_iam::error::is_err_no_such_policy(&err) => Ok(IamItemVerdict::Apply),
                Err(err) => Err(ApiError::from(err).into()),
            };
        };
        let policy_bytes = serde_json::to_vec(&policy).map_err(|e| s3_error!(InvalidRequest, "invalid policy body: {}", e))?;
        let policy =
            Policy::from_stored_json(&policy_bytes).map_err(|e| s3_error!(InvalidRequest, "invalid policy body: {}", e))?;
        policy
            .validate()
            .map_err(|e| s3_error!(InvalidRequest, "invalid policy body: {}", e))?;
        iam_sys
            .set_policy_at(name, policy, replicated_write_stamp(incoming_updated_at))
            .await
            .map_err(ApiError::from)?;
        Ok(IamItemVerdict::Apply)
    })
}

fn apply_iam_policy_mapping_item<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    state: &'a mut SiteReplicationState,
    policy_mapping: Option<SRPolicyMapping>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, S3Result<IamItemVerdict>> {
    Box::pin(async move {
        let Some(mapping) = policy_mapping else {
            return Err(s3_error!(InvalidRequest, "policyMapping is required"));
        };
        let user_type = user_type_from_sr_wire(mapping.user_type).ok_or_else(|| s3_error!(InvalidRequest, "invalid userType"))?;
        // Other products leave the type of a group mapping open. It is the record of a regular mapping, which keeps the time
        // of a detachment.
        let user_type = if user_type == UserType::None {
            UserType::Reg
        } else {
            user_type
        };
        // Judge the item against the stored mapping's timestamp so a delayed older
        // attach (or an older detach, `policy == ""`) cannot overwrite a newer one
        // (backlog#2291). A detach removes the mapping outright, so once it is
        // gone the detach's deletion mark stands in for the record.
        let local_updated_at = match iam_sys
            .get_mapped_policy_record(&mapping.user_or_group, user_type, mapping.is_group)
            .await
        {
            Some(record) => Some(record.update_at),
            None => {
                let own = iam_policy_mapping_deletion_mark_entity(&mapping.user_or_group, mapping.user_type, mapping.is_group);
                let deleted_at = iam_deletion_mark(state, &[own, iam_policy_mapping_owner_mark_entity(&mapping)]);
                deletion_to_beat(deleted_at, mapping.policy.is_empty())
            }
        };
        let of_user = !mapping.is_group && user_type == UserType::Reg;
        let early = state.early_user_policies.get(&mapping.user_or_group).filter(|_| of_user);
        let local_updated_at = local_updated_at.max(early.map(|early| early.attached_at));
        // Of two that wait with the same time, every site attaches the same one.
        let loses_tie = early.is_some_and(|early| {
            Some(early.attached_at) == incoming_updated_at && mapping_rank(&early.policy) > mapping_rank(&mapping.policy)
        });
        if loses_tie || judge_iam_item_staleness(local_updated_at, incoming_updated_at) == IamItemVerdict::SkipStale {
            return Ok(IamItemVerdict::SkipStale);
        }
        let stamp = replicated_write_stamp(incoming_updated_at);
        if of_user {
            // A stored mapping without its user would keep the name in use, and the user could not be created here any more.
            state.early_user_policies.remove(&mapping.user_or_group);
            if iam_sys
                .lacks_regular_user(&mapping.user_or_group)
                .await
                .map_err(ApiError::from)?
            {
                if !mapping.policy.is_empty() {
                    if !policies_exist(iam_sys, &mapping.policy).await? {
                        return Err(ApiError::from(rustfs_iam::error::Error::NoSuchPolicy).into());
                    }
                    let early = EarlyUserPolicy {
                        policy: mapping.policy,
                        attached_at: stamp,
                    };
                    state.early_user_policies.insert(mapping.user_or_group, early);
                }
                return Ok(IamItemVerdict::Apply);
            }
        }
        iam_sys
            .policy_db_set_at(&mapping.user_or_group, user_type, mapping.is_group, &mapping.policy, stamp)
            .await
            .map_err(ApiError::from)?;
        Ok(IamItemVerdict::Apply)
    })
}

fn policies_exist<'a>(iam_sys: &'a IamSys<ObjectStore>, policies: &'a str) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        for policy in MappedPolicy::new(policies).to_slice() {
            if !iam_sys.policy_exists(&policy).await.map_err(ApiError::from)? {
                return Ok(false);
            }
        }
        Ok(true)
    })
}

/// Attaches the policy that was heard of before the user `name`. It is judged like one that arrives now.
fn attach_early_user_policy<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    state: &'a mut SiteReplicationState,
    name: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let expired_before = OffsetDateTime::now_utc() - SITE_REPLICATION_IAM_DELETION_MARK_RETENTION;
        state
            .early_user_policies
            .retain(|_, early| early.attached_at >= expired_before);
        let Some(early) = state.early_user_policies.get(name).cloned() else {
            return Ok(());
        };
        // A policy that has been deleted since cannot be attached. The change that detached it is still to come, and must
        // not wait for this.
        if iam_sys.lacks_regular_user(name).await.map_err(ApiError::from)? || !policies_exist(iam_sys, &early.policy).await? {
            return Ok(());
        }
        state.early_user_policies.remove(name);
        let mapping = SRPolicyMapping {
            user_or_group: name.to_string(),
            user_type: sr_wire_user_type(UserType::Reg, false),
            policy: early.policy.clone(),
            ..Default::default()
        };
        let attached = apply_iam_policy_mapping_item(iam_sys, state, Some(mapping), Some(early.attached_at)).await;
        if attached.is_err() {
            state.early_user_policies.insert(name.to_string(), early);
        }
        attached.map(|_| ())
    })
}

/// Attaches the policies that wait here for users who are on this site by now. [`record_own_iam_change`] does that for each
/// user who is made here, but an import and the v5 API do not go through it, and it can fail.
pub(super) fn attach_waiting_user_policies() -> BoxFuture<'static, ()> {
    Box::pin(async move {
        let Some(iam_sys) = current_iam_handle() else {
            return;
        };
        let attached = with_site_replication_state_transaction(move |mut state| async move {
            if !state.enabled() {
                return Ok(((), None));
            }
            let waiting = state.early_user_policies.clone();
            for name in waiting.keys() {
                // One of them must not hold up the others.
                if let Err(err) = attach_early_user_policy(&iam_sys, &mut state, name).await {
                    warn_waiting_policy_not_attached(&err);
                }
            }
            Ok(((), (state.early_user_policies != waiting).then_some(state)))
        })
        .await;
        if let Err(err) = attached {
            warn_waiting_policy_not_attached(&err);
        }
    })
}

fn warn_waiting_policy_not_attached(err: &S3Error) {
    warn!(
        event = EVENT_ADMIN_SITE_REPLICATION_STATE,
        component = LOG_COMPONENT_ADMIN,
        subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
        result = "waiting_policy_not_attached",
        error = ?err,
        "admin site replication state"
    );
}

/// Whether marks are kept for everything that happened at `at`: they are kept for a limited time, and only while the site
/// is part of a group. Without that a missing mark says nothing.
fn iam_marks_cover(marks: &SiteReplicationState, at: OffsetDateTime) -> bool {
    at > OffsetDateTime::now_utc() - SITE_REPLICATION_IAM_DELETION_MARK_RETENTION
        && marks.iam_marks_since.is_some_and(|since| at > since)
}

fn group_time(nanos: i64) -> Option<OffsetDateTime> {
    OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos)).ok()
}

/// The marks for what `item` changes here if its sender, an older version, does not say when that happened. It may have
/// sent the whole group, so its time says nothing about the members that are here already. Without members it sets the
/// status, and that is on record also if the group has this status already: an older change of it may still arrive.
fn marks_for_older_sender<'a>(iam_sys: &'a IamSys<ObjectStore>, item: &'a SRIAMItem) -> BoxFuture<'a, Vec<String>> {
    Box::pin(async move {
        let Some(update) = item
            .group_info
            .as_ref()
            .filter(|group| item.r#type == "group-info" && group.member_added_at.is_none())
            .map(|group| &group.update_req)
            .filter(|update| !update.is_remove)
        else {
            return Vec::new();
        };
        let mut entities = Vec::new();
        let group = iam_sys.get_group_info(&update.group).await;
        if group_status_is_explicit(update)
            && (update.members.is_empty() || group.as_ref().is_none_or(|group| group.status == "enabled"))
        {
            entities.push(iam_group_status_mark_entity(&update.group));
        }
        if let Some(group) = group {
            let added = update.members.iter().filter(|member| !group.members.contains(member));
            entities.extend(added.map(|member| iam_group_member_added_mark_entity(&update.group, member)));
        }
        entities
    })
}

/// The policy mapping of a user or group that is about to be deleted, if it was made after `deleted_at`. The deletion takes
/// it along here, while a site that hears of the deletion first keeps it.
fn mapping_made_after<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    name: &'a str,
    is_group: bool,
    deleted_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, Option<MappedPolicy>> {
    Box::pin(async move {
        let mapping = iam_sys.get_mapped_policy_record(name, UserType::Reg, is_group).await?;
        deleted_at
            .is_some_and(|deleted_at| mapping.update_at > deleted_at)
            .then_some(mapping)
    })
}

fn restore_group_mapping<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    group: &'a str,
    mapping: Option<MappedPolicy>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(mapping) = mapping {
            iam_sys
                .policy_db_set_at(group, UserType::Reg, true, &mapping.policies, mapping.update_at)
                .await
                .map_err(ApiError::from)?;
        }
        Ok(())
    })
}

/// The deletion of a user or group takes its policy mapping along. `false` if there is none from before `deleted_at`.
fn detach_deleted_owner<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    name: &'a str,
    is_group: bool,
    deleted_at: OffsetDateTime,
) -> BoxFuture<'a, S3Result<bool>> {
    Box::pin(async move {
        let mapping = iam_sys.get_mapped_policy_record(name, UserType::Reg, is_group).await;
        if mapping.is_none_or(|mapping| mapping.update_at > deleted_at) {
            return Ok(false);
        }
        iam_sys
            .policy_db_set_at(name, UserType::Reg, is_group, "", deleted_at)
            .await
            .map_err(ApiError::from)?;
        Ok(true)
    })
}

/// The user `name` was made again after `deleted_at` and arrived here first, so it still has the groups of the deleted one. It
/// keeps those that it was added to after that. The others must go: with the mark of the deletion this site describes every
/// member that it lists as one that was added later, and the peers would take that over.
fn leave_groups_of_deleted_user<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    marks: &'a SiteReplicationState,
    name: &'a str,
    deleted_at: OffsetDateTime,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        for group in iam_sys.user_group_memberships(name) {
            let added_at = iam_deletion_mark(marks, &[iam_group_member_added_mark_entity(&group, name)]);
            if added_at.is_some_and(|added_at| added_at > deleted_at) {
                continue;
            }
            // Without all marks since the deletion, a later change of the group may have added the user.
            let changed_at = iam_sys.get_group_info(&group).await.and_then(|group| group.update_at);
            if changed_at > Some(deleted_at) && !iam_marks_cover(marks, deleted_at) {
                continue;
            }
            iam_sys
                .remove_users_from_group_at(&group, vec![name.to_string()], deleted_at)
                .await
                .map_err(ApiError::from)?;
        }
        Ok(())
    })
}

/// A change of group members that is older than the last change of the group. That one may have been
/// about other members: two sites changed the group at the same moment, or this item waited for this
/// site to come back. So each member is judged by its own marks, and the group keeps its time.
fn apply_older_group_member_change<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    marks: &'a SiteReplicationState,
    item: SRGroupInfo,
    incoming_updated_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, S3Result<IamItemVerdict>> {
    Box::pin(async move {
        let update = &item.update_req;
        let (Some(incoming), Some(group)) = (incoming_updated_at, iam_sys.get_group_info(&update.group).await) else {
            return Ok(IamItemVerdict::SkipStale);
        };
        // Otherwise nothing shows whether the change still holds.
        let Some(group_updated_at) = group.update_at.filter(|_| iam_marks_cover(marks, incoming)) else {
            return Ok(IamItemVerdict::SkipStale);
        };
        let superseded = |entity: String| iam_deletion_mark(marks, &[entity]).is_some_and(|mark| mark > incoming);
        let mut verdict = IamItemVerdict::SkipStale;
        // The time of the item is that of the whole group and says nothing about the status. An older version names no other
        // one. It counts for a group that was disabled there, or that would stay open here.
        let disables = item.member_added_at.is_none() && !update.is_remove && matches!(update.status, GroupStatus::Disabled);
        let status_changed_at = item.status_changed_at.and_then(group_time).or(disables.then_some(incoming));
        if let Some(changed_at) = status_changed_at
            && iam_marks_cover(marks, changed_at)
            && iam_deletion_mark(marks, &[iam_group_deletion_mark_entity(&update.group)]).is_none_or(|mark| changed_at > mark)
            // Without a mark a node of an older version may have set the status here since. Then the group must not be opened.
            && iam_deletion_mark(marks, &[iam_group_status_mark_entity(&update.group)])
                .map_or(matches!(update.status, GroupStatus::Disabled), |mark| group_status_is_newer(update, changed_at, mark))
        {
            iam_sys
                .set_group_status_at(&update.group, matches!(update.status, GroupStatus::Enabled), group_updated_at)
                .await
                .map_err(ApiError::from)?;
            verdict = IamItemVerdict::Apply;
        }
        // The deletion of a group takes everything along that was there before it. What came later is a new group.
        let named = if update.is_remove && update.members.is_empty() {
            if detach_deleted_owner(iam_sys, &update.group, true, incoming).await? {
                verdict = IamItemVerdict::Apply;
            }
            let disabled_at = iam_deletion_mark(marks, &[iam_group_status_mark_entity(&update.group)]);
            if group.status != "enabled" && disabled_at.is_some_and(|disabled_at| disabled_at <= incoming) {
                iam_sys
                    .set_group_status_at(&update.group, true, group_updated_at)
                    .await
                    .map_err(ApiError::from)?;
                verdict = IamItemVerdict::Apply;
            }
            &group.members
        } else {
            &update.members
        };
        let mut members = Vec::with_capacity(named.len());
        for member in named {
            let holds = if update.is_remove {
                group.members.contains(member)
                    && !superseded(iam_group_member_added_mark_entity(&update.group, member))
                    && iam_sys.get_user(member).await.is_some()
            } else {
                !group.members.contains(member)
                    && !superseded(iam_group_deletion_mark_entity(&update.group))
                    && !member_was_removed_since(marks, &item, member, incoming)
            };
            if holds {
                members.push(member.clone());
            }
        }
        if members.is_empty() {
            return Ok(verdict);
        }
        if update.is_remove {
            iam_sys
                .remove_users_from_group_at(&update.group, members, group_updated_at)
                .await
        } else {
            iam_sys.add_users_to_group_at(&update.group, members, group_updated_at).await
        }
        .map_err(ApiError::from)?;
        Ok(IamItemVerdict::Apply)
    })
}

/// Whether `member` was removed from the group after `item` knew it as a member, or at the same time. The description of a
/// whole group says for each member when it was added, if that is known; an older member may have been removed since.
fn member_was_removed_since(marks: &SiteReplicationState, item: &SRGroupInfo, member: &str, changed_at: OffsetDateTime) -> bool {
    let removed = iam_group_member_removed_at(marks, &item.update_req.group, member);
    let added = match &item.member_added_at {
        Some(times) => times.get(member).copied().and_then(group_time),
        None => Some(changed_at),
    };
    removed.is_some_and(|removed| added.is_none_or(|added| removed >= added))
}

/// Whether the status that `update` has set at `changed_at` replaces the one that was set at `known`. If two sites have set it
/// at the same time, the group ends up disabled on both.
fn group_status_is_newer(update: &rustfs_madmin::GroupAddRemove, changed_at: OffsetDateTime, known: OffsetDateTime) -> bool {
    changed_at > known || (changed_at == known && matches!(update.status, GroupStatus::Disabled))
}

/// The status that `item`, which is not older than the group here, sets. `exists` tells whether the group is here.
fn incoming_group_status(marks: &SiteReplicationState, item: &SRGroupInfo, exists: bool) -> Option<bool> {
    let update = &item.update_req;
    let enabled = matches!(update.status, GroupStatus::Enabled);
    if item.member_added_at.is_none() {
        // An older version has no other time than that of the group.
        return group_status_is_explicit(update).then_some(enabled);
    }
    let changed_at = item.status_changed_at.and_then(group_time);
    let deleted_at = iam_deletion_mark(marks, &[iam_group_deletion_mark_entity(&update.group)]);
    if changed_at
        .zip(deleted_at)
        .is_some_and(|(changed_at, deleted_at)| changed_at <= deleted_at)
        && !(exists && enabled)
    {
        // It was disabled before it was deleted. A group that is made again starts enabled.
        return (!exists).then_some(true);
    }
    if !exists {
        return Some(enabled);
    }
    let known = iam_deletion_mark(marks, &[iam_group_status_mark_entity(&update.group)]);
    let is_newer = match (changed_at, known) {
        (Some(changed_at), Some(known)) => group_status_is_newer(update, changed_at, known),
        (Some(changed_at), None) => !enabled || iam_marks_cover(marks, changed_at),
        // Nobody knows when the status was set. Without a mark here either, the group must not stay open.
        (None, known) => !enabled && known.is_none(),
    };
    is_newer.then_some(enabled)
}

fn apply_iam_group_info_item<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    marks: &'a SiteReplicationState,
    group_info: Option<SRGroupInfo>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, S3Result<IamItemVerdict>> {
    Box::pin(async move {
        let Some(mut group_info) = group_info else {
            return Err(s3_error!(InvalidRequest, "groupInfo is required"));
        };
        let update = &group_info.update_req;
        // The record is the group itself: its own timestamp moves on every
        // membership or status change, so a delayed older add cannot re-add a
        // member a newer removal took out, and a delayed older removal (or group
        // delete) cannot undo a newer add (backlog#2291). Once the group is gone
        // the mark of its deletion stands in for it, so a stale add cannot
        // re-create it. The marks of its members' removals are for the members.
        let local = iam_sys.get_group_info(&update.group).await;
        let local_updated_at = match &local {
            Some(group) => Some(group.update_at.unwrap_or(OffsetDateTime::UNIX_EPOCH)),
            None => deletion_to_beat(
                iam_deletion_mark(marks, &[iam_group_deletion_mark_entity(&update.group)]),
                update.is_remove,
            ),
        };
        if judge_iam_item_staleness(local_updated_at, incoming_updated_at) == IamItemVerdict::SkipStale {
            return apply_older_group_member_change(iam_sys, marks, group_info, incoming_updated_at).await;
        }
        let stamp = replicated_write_stamp(incoming_updated_at);
        if !group_info_requires_upsert(update) {
            // Idempotent removal: a replayed deletion may find the group or a
            // member already gone (deleted here earlier, or the user tombstone
            // was replayed first) — that IS the converged outcome, and erroring
            // would wedge the retry drain forever (backlog#2071). Members absent
            // here are dropped individually so one missing user cannot veto the
            // removal of the members that do exist.
            let mut members = Vec::with_capacity(update.members.len());
            for member in update.members.iter() {
                if iam_sys.get_user(member).await.is_some() {
                    members.push(member.clone());
                }
            }
            if members.is_empty() && !update.members.is_empty() {
                return Ok(IamItemVerdict::Apply);
            }
            // The group was empty where it was deleted. Every add moves its time, so a member that is still here was added
            // before that, by a site that had not heard of the deletion, and goes with the group.
            if update.members.is_empty() && incoming_updated_at.is_some() {
                let mut unknown = Vec::new();
                for member in local.iter().flat_map(|group| &group.members) {
                    if iam_sys.get_user(member).await.is_some() {
                        unknown.push(member.clone());
                    }
                }
                if !unknown.is_empty() {
                    iam_sys
                        .remove_users_from_group_at(&update.group, unknown, stamp)
                        .await
                        .map_err(ApiError::from)?;
                }
            }
            let later_mapping = mapping_made_after(iam_sys, &update.group, true, incoming_updated_at).await;
            match iam_sys.remove_users_from_group_at(&update.group, members, stamp).await {
                Ok(_) if update.members.is_empty() => restore_group_mapping(iam_sys, &update.group, later_mapping).await?,
                Ok(_) => {}
                Err(err) if rustfs_iam::error::is_err_no_such_group(&err) => {
                    if update.members.is_empty() {
                        detach_deleted_owner(iam_sys, &update.group, true, stamp).await?;
                    }
                }
                Err(err) => return Err(ApiError::from(err).into()),
            }
            return Ok(IamItemVerdict::Apply);
        }

        // A membership change carries the sender's client payload verbatim, and
        // the madmin wire maps an unset `groupStatus` to Enabled
        // (`crates/madmin/src/group.rs`), so writing the status alongside members
        // would re-enable a group this site has disabled. Disabled can only come
        // from an explicit "disabled", so it is never that default: honouring it
        // keeps the full-IAM snapshot (`site_replication::hooks`), which always
        // carries members and the real status, able to propagate a disabled group
        // to a peer that does not have it yet — `GroupInfo::new` would otherwise
        // create it enabled and hand its members live access.
        // That goes for an older version. This one says when the status was set.
        let status = incoming_group_status(marks, &group_info, local.is_some());
        if group_info.member_added_at.is_some() || local.is_none() || incoming_updated_at.is_some() {
            // The sender may not have heard yet that a member was removed here. An older version does not say when it added
            // the members. Its time still shows whether one of them was removed at the same moment.
            let present = local.as_ref().map(|group| &group.members);
            let members: Vec<String> = update
                .members
                .iter()
                .filter(|member| {
                    present.is_some_and(|present| present.contains(member))
                        || !member_was_removed_since(marks, &group_info, member, stamp)
                })
                .cloned()
                .collect();
            if local.is_none() && members.is_empty() && !update.members.is_empty() {
                return Ok(IamItemVerdict::SkipStale);
            }
            group_info.update_req.members = members;
        }
        let update = group_info.update_req;
        iam_sys
            .add_users_to_group_at(&update.group, update.members, stamp)
            .await
            .map_err(ApiError::from)?;
        if let Some(enabled) = status {
            iam_sys
                .set_group_status_at(&update.group, enabled, stamp)
                .await
                .map_err(ApiError::from)?;
        }
        Ok(IamItemVerdict::Apply)
    })
}

fn apply_iam_sts_account_item<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    sts_credential: Option<SRSTSCredential>,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let Some(sts_credential) = sts_credential else {
            return Err(s3_error!(InvalidRequest, "stsCredential is required"));
        };
        let Some(secret) = current_token_signing_key() else {
            return Err(s3_error!(InvalidRequest, "token signing key not initialized"));
        };
        let claims = get_claims_from_token_with_secret(&sts_credential.session_token, &secret)
            .map_err(|e| s3_error!(InvalidRequest, "invalid STS session token: {e}"))?;
        let expiration = claims
            .get("exp")
            .and_then(claims_unix_timestamp)
            .map(OffsetDateTime::from_unix_timestamp)
            .transpose()
            .map_err(|e| s3_error!(InvalidRequest, "invalid STS expiry: {e}"))?;
        let groups = string_list_claim(&claims, "groups");
        let compatibility_policy = sts_replication_compatibility_policy(&claims, &sts_credential.parent_policy_mapping);
        let cred = rustfs_credentials::Credentials {
            access_key: sts_credential.access_key.clone(),
            secret_key: sts_credential.secret_key.clone(),
            session_token: sts_credential.session_token.clone(),
            expiration,
            status: "on".to_string(),
            parent_user: sts_credential.parent_user.clone(),
            groups,
            claims: Some(claims),
            ..Default::default()
        };
        if let Some(stamp) = sts_credential.parent_updated_at {
            if compatibility_policy.is_some()
                || cred
                    .claims
                    .as_ref()
                    .is_some_and(|c| c.contains_key(OIDC_VIRTUAL_PARENT_CLAIM))
            {
                return Err(s3_error!(InvalidRequest, "Unexpected regular parent revision"));
            }
            iam_sys.replicate_parent_session(&cred, stamp).await.map_err(ApiError::from)?;
        } else {
            iam_sys
                .set_replicated_temp_user(&cred, compatibility_policy)
                .await
                .map_err(ApiError::from)?;
        }
        Ok(())
    })
}

fn apply_iam_user_item<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    state: &'a mut SiteReplicationState,
    iam_user: Option<SRIAMUser>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, S3Result<IamItemVerdict>> {
    Box::pin(async move {
        let Some(user) = iam_user else {
            return Err(s3_error!(InvalidRequest, "iamUser is required"));
        };
        // Once the identity is deleted, its deletion mark stands in for the
        // record so a stale re-create cannot resurrect it (backlog#2291).
        let local_updated_at = match iam_sys.get_user(&user.access_key).await {
            Some(local) => Some(local.update_at.unwrap_or(OffsetDateTime::UNIX_EPOCH)),
            None => deletion_to_beat(
                iam_deletion_mark(state, &[iam_user_deletion_mark_entity(&user.access_key)]),
                user.is_delete_req,
            ),
        };
        let stale = judge_iam_item_staleness(local_updated_at, incoming_updated_at) == IamItemVerdict::SkipStale;
        let stamp = replicated_write_stamp(incoming_updated_at);
        if user.is_delete_req {
            // The deletion also holds for a policy that waits here for the deleted user.
            let waiting = state.early_user_policies.get(&user.access_key);
            if waiting.is_some_and(|early| incoming_updated_at.is_none_or(|deleted_at| early.attached_at <= deleted_at)) {
                state.early_user_policies.remove(&user.access_key);
            }
            let later_mapping = mapping_made_after(iam_sys, &user.access_key, false, incoming_updated_at).await;
            let deleted = !stale
                && iam_sys
                    .delete_user_at(&user.access_key, true, stamp)
                    .await
                    .map_err(ApiError::from)?;
            if !deleted {
                // A user of the same name who was made after the deletion does not get what the deleted one had.
                if iam_sys.get_user(&user.access_key).await.is_some() {
                    detach_deleted_owner(iam_sys, &user.access_key, false, stamp).await?;
                    if let Some(deleted_at) = incoming_updated_at {
                        leave_groups_of_deleted_user(iam_sys, state, &user.access_key, deleted_at).await?;
                    }
                }
                return Ok(IamItemVerdict::SkipStale);
            }
            // It was made for a user who is made again, and waits for that one.
            if let Some(mapping) = later_mapping {
                let early = EarlyUserPolicy {
                    policy: mapping.policies,
                    attached_at: mapping.update_at,
                };
                state.early_user_policies.insert(user.access_key, early);
            }
        } else if stale {
            return Ok(IamItemVerdict::SkipStale);
        } else {
            let Some(mut user_req) = user.user_req else {
                return Err(s3_error!(InvalidRequest, "userReq is required"));
            };
            let is_status_only_update = user_req.secret_key.is_empty() && user_req.policy.is_none();
            if is_status_only_update {
                iam_sys
                    .set_user_status_at(&user.access_key, user_req.status, stamp)
                    .await
                    .map_err(ApiError::from)?;
            } else {
                // Older peers included the display policy on credential snapshots.
                // Only a separate policy-mapping item can change the assignment.
                if !user_req.secret_key.is_empty() {
                    user_req.policy = None;
                }
                iam_sys
                    .create_user_at(&user.access_key, &user_req, stamp)
                    .await
                    .map_err(ApiError::from)?;
            }
        }
        Ok(IamItemVerdict::Apply)
    })
}

fn apply_iam_service_account_item<'a>(
    iam_sys: &'a IamSys<ObjectStore>,
    marks: &'a SiteReplicationState,
    svc_acc_change: Option<SRSvcAccChange>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> BoxFuture<'a, S3Result<IamItemVerdict>> {
    Box::pin(async move {
        let Some(change) = svc_acc_change else {
            return Err(s3_error!(InvalidRequest, "serviceAccountChange is required"));
        };
        let envelope = change.oidc_service_account_envelope;
        let stamp = replicated_write_stamp(incoming_updated_at);
        if let Some(mut create) = change.create {
            // Like the user path: with the account already deleted here, the
            // recorded deletion mark is the timestamp a stale create/update
            // (a snapshot or a delayed delivery) has to beat (backlog#2291).
            let local_updated_at = match iam_sys.get_user(&create.access_key).await {
                Some(local) => Some(local.update_at.unwrap_or(OffsetDateTime::UNIX_EPOCH)),
                None if create.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT => None,
                // Deleting the parent removed the account without a mark of its own.
                None => {
                    let own = format!("svc-acc:{}", create.access_key);
                    let parent = iam_user_deletion_mark_entity(&create.parent);
                    deletion_to_beat(iam_deletion_mark(marks, &[own, parent]), false)
                }
            };
            let replicated_policy = if create.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT {
                if local_updated_at.is_some_and(|local_updated_at| is_stale_update(local_updated_at, incoming_updated_at)) {
                    return Ok(IamItemVerdict::SkipStale);
                }
                ReplicatedServiceAccountPolicy {
                    policy: Some(site_replicator_service_account_policy()?),
                    is_envelope: false,
                }
            } else {
                let Some(replicated_policy) =
                    decode_service_account_replication_policy(&create, envelope.as_ref(), incoming_updated_at, local_updated_at)?
                else {
                    return Ok(IamItemVerdict::SkipStale);
                };
                replicated_policy
            };
            match iam_sys.get_service_account(&create.access_key).await {
                Ok((existing, _)) => {
                    if existing.parent_user != create.parent {
                        return Err(s3_error!(
                            InvalidRequest,
                            "service account {} already exists with a different parent user",
                            create.access_key
                        ));
                    }
                    iam_sys
                        .replicate_service_account_at(
                            &create.access_key,
                            UpdateServiceAccountOpts {
                                name: replicated_policy.metadata_for_existing_account(create.name),
                                description: replicated_policy.metadata_for_existing_account(create.description),
                                session_policy: replicated_policy.for_existing_account(),
                                secret_key: Some(create.secret_key),
                                expiration: create.expiration,
                                status: (!create.status.is_empty()).then_some(create.status),
                                parent_user: None,
                                allow_site_replicator_account: create.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT,
                            },
                            stamp,
                        )
                        .await
                        .map_err(ApiError::from)?;
                }
                Err(err) if is_err_no_such_service_account(&err) => {
                    // A snapshot (bootstrap / repair / retry resend) carries the
                    // account's current status, and the account is created with
                    // it in the same write: a disabled account must never exist
                    // enabled here, not even between a create and a follow-up
                    // status write that might fail (backlog#2289).
                    create.claims.remove(rustfs_policy::policy::variables::MFA_VERIFIED_CLAIM);
                    iam_sys
                        .new_service_account_at(
                            &create.parent,
                            Some(create.groups),
                            NewServiceAccountOpts {
                                session_policy: replicated_policy.policy,
                                access_key: create.access_key,
                                secret_key: create.secret_key,
                                name: (!create.name.is_empty()).then_some(create.name),
                                description: (!create.description.is_empty()).then_some(create.description),
                                expiration: create.expiration,
                                allow_site_replicator_account: true,
                                claims: Some(create.claims),
                                status: (!create.status.is_empty()).then_some(create.status),
                            },
                            stamp,
                        )
                        .await
                        .map_err(ApiError::from)?;
                }
                Err(err) => return Err(ApiError::from(err).into()),
            }
            return Ok(IamItemVerdict::Apply);
        }

        if let Some(update) = change.update {
            if let Some(local) = iam_sys.get_user(&update.access_key).await
                && is_stale_update(local.update_at.unwrap_or(OffsetDateTime::UNIX_EPOCH), incoming_updated_at)
            {
                return Ok(IamItemVerdict::SkipStale);
            }
            let allow_site_replicator_account = update.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT;
            let session_policy = if allow_site_replicator_account {
                Some(site_replicator_service_account_policy()?)
            } else {
                update
                    .session_policy
                    .as_str()
                    .map(decode_replicated_session_policy)
                    .transpose()?
            };
            iam_sys
                .replicate_service_account_at(
                    &update.access_key,
                    UpdateServiceAccountOpts {
                        session_policy,
                        secret_key: (!update.secret_key.is_empty()).then_some(update.secret_key),
                        name: (!update.name.is_empty()).then_some(update.name),
                        description: (!update.description.is_empty()).then_some(update.description),
                        expiration: update.expiration,
                        status: (!update.status.is_empty()).then_some(update.status),
                        // Peers replicate credentials, never the local parent binding:
                        // each site resolves its own parent from its own IAM.
                        parent_user: None,
                        allow_site_replicator_account,
                    },
                    stamp,
                )
                .await
                .map_err(ApiError::from)?;
            return Ok(IamItemVerdict::Apply);
        }

        if let Some(delete) = change.delete {
            if let Some(local) = iam_sys.get_user(&delete.access_key).await
                && is_stale_update(local.update_at.unwrap_or(OffsetDateTime::UNIX_EPOCH), incoming_updated_at)
            {
                return Ok(IamItemVerdict::SkipStale);
            }
            let gone = iam_sys.delete_service_account_at(&delete.access_key, stamp).await;
            return Ok(if gone.map_err(ApiError::from)? {
                IamItemVerdict::Apply
            } else {
                IamItemVerdict::SkipStale
            });
        }

        Err(s3_error!(InvalidRequest, "serviceAccountChange is empty"))
    })
}

fn claims_unix_timestamp(value: &Value) -> Option<i64> {
    match value {
        Value::Number(number) => number.as_i64(),
        Value::String(raw) => raw.parse().ok(),
        _ => None,
    }
}

fn string_list_claim(claims: &HashMap<String, Value>, name: &str) -> Option<Vec<String>> {
    let values = claims.get(name)?.as_array()?;
    let values: Vec<String> = values
        .iter()
        .filter_map(Value::as_str)
        .filter(|value| !value.is_empty())
        .map(ToOwned::to_owned)
        .collect();
    (!values.is_empty()).then_some(values)
}

fn sts_replication_compatibility_policy<'a>(claims: &HashMap<String, Value>, parent_policy_mapping: &'a str) -> Option<&'a str> {
    (!claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM) && !parent_policy_mapping.is_empty()).then_some(parent_policy_mapping)
}

/// Adopt only the fields a committed add computed onto the freshly loaded
/// transaction state. Everything else is owned by writers that commit without
/// touching `updated_at` (retry events, peer-edit generations, resync
/// progress, the acks/clears of an already pending rotation), so the add's
/// `updated_at` CAS cannot vouch for them — they keep the freshly loaded
/// value, except `pending_remove`:
///
/// A committed add supersedes a half-finished removal THIS site started,
/// exactly as an accepted join does on the receiving side (`apply_peer_join`,
/// rustfs/rustfs#5963): the adopted topology IS the new membership, while the
/// pending record only exists to keep notifying peers about the old one. Left
/// in place, the reconcile tick would replay the stale `SRRemoveReq` against
/// a freshly re-paired peer — `SRPeerRemoveHandler` applies it
/// unconditionally — and dismantle the pairing this add just created
/// (rustfs/backlog#2070). A removal that started AFTER the add's preflight
/// snapshot moved `updated_at`, so the CAS refuses the commit before this
/// runs.
///
/// The exhaustive destructure makes adding a state field a compile error here
/// until it is classified.
fn adopt_add_commit_state(state: &mut SiteReplicationState, next_state: SiteReplicationState) {
    let SiteReplicationState {
        name,
        service_account_access_key,
        service_account_secret_key: _,
        service_account_parent,
        peers,
        updated_at,
        resync_status: _,
        pending_rotation: _,
        rotation_receipts: _,
        ordinary_removals: _,
        additions: _,
        pending_remove: _,
        pending_remove_v2: _,
        remove_v2_receipts: _,
        removal_v2_fence: _,
        pending_endpoint_refresh: _,
        retry_queue: _,
        retry_queue_normalized: _,
        iam_deletion_replays: _,
        pending_iam_removal: _,
        sync_state_initialized,
        edit_generation: _,
        applied_edit_generations: _,
        iam_deletion_marks: _,
        early_user_policies: _,
        iam_marks_since: _,
    } = next_state;
    state.name = name;
    state.service_account_access_key = service_account_access_key;
    state.service_account_parent = service_account_parent;
    state.peers = peers;
    state.updated_at = updated_at;
    state.sync_state_initialized = sync_state_initialized;
    state.pending_remove = None;
}

pub struct SiteReplicationAddHandler {}

/// MinIO's `SRPeerJoin` replies with an empty body on success; synthesize the
/// peer identity from the add preflight metainfo in that case.
fn parse_peer_join_response(body: &[u8], fallback_peer: PeerInfo) -> Result<SRPeerJoinResponse, serde_json::Error> {
    if body.iter().all(u8::is_ascii_whitespace) {
        // MinIO's empty-body success. `applied` stays `None`: the peer told us
        // nothing, which must not be reported as a no-op join.
        return Ok(SRPeerJoinResponse {
            peer: fallback_peer,
            initial_sync_error_message: String::new(),
            initial_sync_deferred: false,
            applied: None,
        });
    }
    serde_json::from_slice(body)
}

fn ensure_add_bucket_set_matches_preflight(expected: &HashSet<String>, present: &HashSet<String>) -> S3Result<()> {
    let mut missing = expected.difference(present).cloned().collect::<Vec<_>>();
    if !missing.is_empty() {
        missing.sort_unstable();
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!(
                "bucket `{}` disappeared while site replication was being added; peers may already be joined — re-run replicate add",
                missing[0]
            ),
        ));
    }

    let mut unexpected = present.difference(expected).cloned().collect::<Vec<_>>();
    if !unexpected.is_empty() {
        unexpected.sort_unstable();
        return Err(S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!(
                "bucket `{}` appeared while site replication was being added; peers may already be joined — re-run replicate add",
                unexpected[0]
            ),
        ));
    }

    Ok(())
}

#[async_trait::async_trait]
impl Operation for SiteReplicationAddHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;
        reject_site_replicator_on_public_admin(&cred)?;
        let replicate_ilm_expiry = sr_add_replicate_ilm_expiry(req.uri());
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers(), req.client_info());
        let lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
        let local_registration = match current_deployment_id() {
            Some(id) => admin_endpoint::registered_peer(&id).await?,
            None => None,
        };
        let require_registered = local_registration.is_some();
        let local_endpoint = local_registration.map_or(local_endpoint, |binding| binding.data_origin().to_owned());
        let sites: Vec<PeerSite> = read_site_replication_json(req, &cred.secret_key, true).await?;
        let admin_access_key = cred.access_key.clone();
        let initial_sync_errors = execute_site_add(
            sites,
            admin_access_key,
            local_endpoint,
            require_registered,
            replicate_ilm_expiry,
            lifecycle_guard,
            None,
        )
        .await?;
        owned_json_response(
            StatusCode::OK,
            &ReplicateAddStatus {
                success: true,
                status: SITE_REPL_ADD_SUCCESS.to_string(),
                initial_sync_error_message: initial_sync_errors.render(),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            },
        )
    }
}

// Both protocols use the same bucket barrier, two-phase join and bootstrap.
// V5 additionally pins the registered transports and journals its progress.
async fn execute_site_add(
    mut sites: Vec<PeerSite>,
    admin_access_key: String,
    local_endpoint: String,
    require_registered: bool,
    replicate_ilm_expiry: bool,
    lifecycle_guard: SiteReplicationLifecycleGuard,
    admission: Option<std::sync::Arc<add_v5::Admission>>,
) -> S3Result<SiteReplicationErrorSummary> {
    let admission_store =
        current_object_store_handle().ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()))?;
    let list_store = admission_store.clone();
    let lifecycle_store = admission_store.clone();
    let (state, edit_generation, local_peer, service_account_secret_key, mut initial_sync_errors, _add_guard) =
            removal::with_removal_admission(lifecycle_store, move || async move {
            with_site_replication_bucket_mutation_admission_lock(admission_store, move || async move {
                // The writer starts before the local bucket snapshot and stays
                // held through every peer join and the topology commit. A
                // delete followed by a same-name create therefore cannot hide
                // behind an unchanged final name set. Peer bootstrap callbacks
                // use their internal path and do not acquire this public-
                // mutation admission lock.
                let current_state = load_site_replication_state().await?;
                if current_state.pending_remove_v2.is_some() {
                return Err(s3_error!(InvalidRequest, "durable decommission is pending"));
            }
            if pending_endpoint_refresh(&current_state).is_some() {
                    return Err(s3_error!(InvalidRequest, "endpoint target refresh is pending"));
                }
                let local_peer = local_peer_for_add(local_endpoint, &current_state, &mut sites);
                validate_add_sites(&current_state, &sites, &local_peer)?;
                let preflight_infos = add_preflight_infos(&sites, &current_state, &local_peer, admission.as_deref()).await?;
                validate_add_preflight_topology(&preflight_infos, &local_peer)?;
                let expected_updated_at = current_state.updated_at;
                require_add_peer_tls_capability(&sites, &local_peer, admission.as_deref()).await?;
                if require_registered {
                    let registrations = admin_endpoint::registered_peers().await?;
                    if preflight_infos.iter().any(|site| {
                        !Uuid::parse_str(&site.deployment_id).is_ok_and(|id| registrations.contains_key(&id))
                    }) {
                        return Err(s3_error!(PreconditionFailed, "register all site replication peers before adding"));
                    }
                }
                // Early exit on a state that moved under the preflight probes, BEFORE
                // the IAM write and the join fan-out change anything remote. Advisory
                // only — the binding check is the CAS inside the commit — but it fences
                // the common race off the side-effect path and refreshes the merge
                // base so the CAS window is only the join round trips.
                let latest_state = load_site_replication_state().await?;
                ensure_edit_precondition(&latest_state, expected_updated_at, None, "add preflight")?;
                let current_state = latest_state;
                if let Some(add) = &admission {
                    add.begin(expected_updated_at, &preflight_infos).await?;
                }
                let (service_account_access_key, service_account_secret_key) =
                    ensure_site_replicator_service_account(&admin_access_key, false).await?;
                if let Some(add) = &admission {
                    add.service_account_ready().await?;
                }
                let expected_buckets: HashSet<String> =
                    preflight_infos.iter().flat_map(|info| info.buckets.keys().cloned()).collect();
                let bootstrap_buckets: HashSet<String> = preflight_infos
                    .iter()
                    .filter(|info| !same_identity_endpoint(&info.endpoint, &local_peer.endpoint))
                    .flat_map(|info| info.buckets.keys().cloned())
                    .collect();
                let add_in_progress_guard =
                    SiteReplicationAddInProgressGuard::start(lifecycle_guard, bootstrap_buckets.clone())?;
                let mut state = merge_add_sites(
                    current_state,
                    local_peer.clone(),
                    sites.clone(),
                    &preflight_infos,
                    service_account_access_key.clone(),
                    admin_access_key,
                    replicate_ilm_expiry,
                );
                state.sync_state_initialized = true;
                let join_req = SRPeerJoinEnvelope {
                    request: SRPeerJoinReq {
                        svc_acct_access_key: service_account_access_key,
                        svc_acct_secret_key: service_account_secret_key.clone(),
                        svc_acct_parent: String::new(),
                        peers: state.peers.clone(),
                        updated_at: state.updated_at,
                    },
                    defer_sync_state_enable: true,
                    defer_initial_sync: true,
                };
                let mut peer_join_path = with_site_replication_bootstrap_token(
                    SITE_REPLICATION_PEER_JOIN_PATH,
                    &add_in_progress_guard.token.to_string(),
                );
                if require_registered {
                    peer_join_path.push_str("&require-registered-admin=true");
                }

                // Install every site's service account before any receiver probes or
                // backfills to a peer that may not have joined yet. Reuse the join
                // snapshot for the second pass without repeating IAM/topology writes.
                // Only peers acknowledging deferral get a second request; older
                // receivers retain their one-pass behavior and reported errors.
                let initial_sync_path = format!("{peer_join_path}&initial-sync=true");
                let mut initial_sync_errors = SiteReplicationErrorSummary::default();
                let mut deferred_endpoints = HashSet::new();
                for (path, defer_initial_sync) in [(&peer_join_path, true), (&initial_sync_path, false)] {
                    let mut joined_endpoints = HashSet::new();
                    for (site, preflight) in sites.iter().zip(preflight_infos.iter()) {
                        if same_identity_endpoint(&site.endpoint, &local_peer.endpoint)
                            || (!defer_initial_sync && !deferred_endpoints.contains(&site_identity_key(&site.endpoint)))
                            || !joined_endpoints.insert(site_identity_key(&site.endpoint))
                        {
                            continue;
                        }

                        let mut peer_join_req = join_req.clone();
                        peer_join_req.defer_initial_sync = defer_initial_sync;
                        peer_join_req.request.svc_acct_parent = site.access_key.clone();
                        let (connection, registered_deployment) = add_management_connection(site, admission.as_deref(), false).await?;
                        admin_endpoint::require_same_deployment(registered_deployment, &preflight.deployment_id)?;
                        let pinned_path = format!("{path}&expectedDeploymentId={registered_deployment}");
                        let body = PeerAdminRequest::put(&connection, &pinned_path, &site.access_key)
                            .send(&site.secret_key, &peer_join_req)
                            .await?;

                        let mut fallback_peer = existing_peer_for_endpoint(&state, &site.endpoint)
                            .unwrap_or_else(|| normalize_peer_site(site.clone(), replicate_ilm_expiry));
                        fallback_peer.deployment_id = preflight.deployment_id.clone();
                        let join_response = parse_peer_join_response(&body, fallback_peer).map_err(|e| {
                            S3Error::with_message(
                                S3ErrorCode::InternalError,
                                format!("parse peer join response from {} failed: {e}", site.endpoint),
                            )
                        })?;
                        admin_endpoint::require_same_deployment(registered_deployment, &join_response.peer.deployment_id)?;
                        if let Some(add) = &admission {
                            add.acknowledge(&join_response, defer_initial_sync).await?;
                        }
                        if join_response.initial_sync_deferred {
                            if defer_initial_sync {
                                deferred_endpoints.insert(site_identity_key(&site.endpoint));
                            } else {
                                initial_sync_errors.push(format!("{}: peer did not complete initial sync", site.endpoint));
                            }
                        }
                        if !join_response.initial_sync_error_message.is_empty() {
                            initial_sync_errors.push(format!("{}: {}", site.endpoint, join_response.initial_sync_error_message));
                        }
                        // An explicit no-op join. The peer answered 200 but wrote nothing —
                        // its persisted state is already newer than the snapshot it was
                        // sent — so the add is only PARTIALLY configured and saying
                        // "configured successfully" would be a lie (rustfs/rustfs#5963).
                        // `None` (a MinIO peer, or one older than the field) is not a
                        // no-op signal and is deliberately not reported.
                        if join_response.applied == Some(false) {
                            let phase = if defer_initial_sync { "join" } else { "initial sync" };
                            initial_sync_errors.push(format!(
                                "{}: peer did not apply the {phase} (its site replication state is newer than the snapshot it was sent); \
                                 the site is not configured against this peer",
                                site.endpoint
                            ));
                        }
                        state = reconcile_peer_with_actual_identity(state, join_response.peer);
                        let reconciled_peer = existing_peer_for_endpoint(&state, &site.endpoint).ok_or_else(|| {
                            S3Error::with_message(
                                S3ErrorCode::InternalError,
                                format!("peer join response from {} did not identify the requested site", site.endpoint),
                            )
                        })?;
                        validate_proposed_peer(&reconciled_peer).map_err(|err| {
                            S3Error::with_message(
                                S3ErrorCode::InvalidRequest,
                                format!("invalid peer join response from {}: {err}", site.endpoint),
                            )
                        })?;
                    }
                }

                mark_unknown_peer_sync_enabled(&mut state.peers);

                // Commit. The state transaction's CAS still fences topology
                // writers that do not use bucket admission. By this point
                // remote sites may already have accepted their joins, so a
                // mismatch asks the operator to re-run add and reconverge.
                let next_state = state;
                let present = list_store
                    .list_bucket(&BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?
                    .into_iter()
                    .map(|bucket| bucket.name)
                    .filter(|name| {
                        !crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(name)
                    })
                    .collect::<HashSet<_>>();
                ensure_add_bucket_set_matches_preflight(&expected_buckets, &present)?;
                let commit = move |state: &mut SiteReplicationState| {
                    if state.updated_at != expected_updated_at || pending_endpoint_refresh(state).is_some() || state.pending_remove_v2.is_some() {
                        return Err(s3_error!(
                            InvalidRequest,
                            "site replication state changed during peer join; the peers may already be joined — re-run replicate add"
                        ));
                    }
                    adopt_add_commit_state(state, next_state);
                    Ok(next_peer_edit_generation(state))
                };
                let (state, edit_generation) = if let Some(add) = admission {
                    add.commit(commit).await?
                } else {
                    update_site_replication_topology(move |state| {
                        let edit_generation = commit(state)?;
                        Ok((state.clone(), edit_generation))
                    }).await?
                };
                Ok((
                    state,
                    edit_generation,
                    local_peer,
                    service_account_secret_key,
                    initial_sync_errors,
                    add_in_progress_guard,
                ))
            })
            .await
            }).await?;

    // The finalize fan-out delivers peer-edit payloads, so it carries the
    // generation allocated in the commit above: the receiving site orders
    // it against any edit that follows instead of applying whichever
    // delivery happens to arrive last. It runs outside the transaction —
    // holding the state-object lock across peer traffic would block every
    // node of this site, including this add's own retry bookkeeping.
    let local_deployment_id = current_deployment_id();
    let finalize_edit_path = peer_edit_path_with_fence(local_deployment_id.as_deref(), edit_generation);
    for target in state.peers.values() {
        if target.deployment_id == local_peer.deployment_id || same_identity_endpoint(&target.endpoint, &local_peer.endpoint) {
            continue;
        }
        let transport = match PeerTransport::for_runtime_peer(target).await {
            Ok(transport) => transport,
            Err(err) => {
                initial_sync_errors.push(format!("{}: finalize peer sync state failed: {err}", target.endpoint));
                continue;
            }
        };
        for peer in state.peers.values() {
            if let Err(err) = PeerAdminRequest::put(&transport.connection, &finalize_edit_path, &state.service_account_access_key)
                .with_client(&transport.client)
                .send(&service_account_secret_key, peer)
                .await
            {
                initial_sync_errors.push(format!("{}: finalize sync state for {} failed: {err}", target.endpoint, peer.endpoint));
            }
        }
    }

    initial_sync_errors.extend(bootstrap_existing_metadata_after_add(&state, &local_peer, &service_account_secret_key).await);

    // Fix 1: back-fill pre-existing buckets so objects created before `replicate add`
    // are not silently left out of replication. Per-bucket failures are surfaced in the add
    // response below (BUG2) rather than swallowed; they do not abort the overall add.
    initial_sync_errors.extend(backfill_existing_buckets_after_add(&state, &local_peer, None).await);

    Ok(initial_sync_errors)
}

pub struct SiteReplicationRemoveHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationRemoveHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationRemoveAction).await?;
        reject_site_replicator_on_public_admin(&cred)?;
        let _lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
        // The request body is read before the bucket-op guard and the state
        // transaction: a client that stalls mid-body must hold neither the
        // state-object lock nor the write half of the bucket-op RwLock (which
        // would starve every bucket-operation hook in the meantime).
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers(), req.client_info());
        let remove_req: SRRemoveReq = read_site_replication_json(req, "", false).await?;
        let admission_store =
            current_object_store_handle().ok_or_else(|| s3_error!(InternalError, "object store is unavailable"))?;
        let (pending_remove, local_peer) =
            with_config_object_write_lock(admission_store, SITE_REMOVE_V2_ADMISSION_LOCK.to_string(), move |_guard| async move {
                let _bucket_op_guard = SITE_REPLICATION_BUCKET_OP_LOCK.write().await;
                update_site_replication_topology_when_changed(move |state| {
                    let local_peer = local_peer_at_endpoint(local_endpoint, state);
                    if let Some(pending) = pending_endpoint_refresh(state)
                        && !pending_endpoint_refresh_allows_remove(state, &pending, &local_peer, &remove_req)
                    {
                        return Err(s3_error!(InvalidRequest, "endpoint target refresh is pending"));
                    }
                    if state.pending_rotation.is_some() {
                        return Err(s3_error!(InvalidRequest, "service account rotation is pending"));
                    }

                    if state.pending_remove_v2.is_some() {
                        return Err(s3_error!(InvalidRequest, "durable decommission is pending; resume remove-v2"));
                    }
                    // Resuming: the peers were already told about this pending
                    // removal, so re-persisting the same record buys nothing.
                    if let Some(pending) = state.pending_remove.clone() {
                        return Ok(StateCommit::Unchanged((pending, local_peer)));
                    }

                    validate_remove_sites_req(state, &remove_req)?;
                    let removal_at = next_site_removal_timestamp(state, OffsetDateTime::now_utc())?;
                    let service_account_access_key = state.service_account_access_key.clone();
                    let secret_candidates = legacy_site_replicator_state_secret(state).into_iter().collect();
                    let original_peers = state.peers.clone();
                    let mut peer_remove_req = remove_req.clone();
                    peer_remove_req.requesting_dep_id = local_peer.deployment_id.clone();
                    *state = remove_sites(std::mem::take(state), remove_req);
                    state.updated_at = Some(removal_at);
                    // A permitted remove can include the endpoint being edited.
                    // Drop that obsolete journal before recording the removal;
                    // otherwise its resume path would commit the edited peer back
                    // into the topology on the next heavyweight tick.
                    discard_endpoint_refresh_if_target_was_removed(state);
                    let pending = PendingRemove {
                        id: Uuid::new_v4().to_string(),
                        req: peer_remove_req,
                        service_account_access_key,
                        secret_candidates,
                        original_peers,
                        acked_deployment_ids: BTreeSet::new(),
                        updated_at: state.updated_at,
                    };
                    state.pending_remove = Some(pending.clone());
                    Ok(StateCommit::Changed((pending, local_peer)))
                })
                .await
            })
            .await
            .map_err(|err| S3Error::from(ApiError::from(err)))??;

        let (mut peer_errors, complete) = drive_pending_remove(&pending_remove, &local_peer).await?;
        if !complete && peer_errors.is_empty() {
            peer_errors.push("site replication remove is still pending".to_string());
        }
        let status = if complete && peer_errors.is_empty() {
            site_replication_remove_status(&[])
        } else {
            site_replication_remove_status(&peer_errors)
        };

        owned_json_response(StatusCode::OK, &status)
    }
}

/// The `replicate info` projection.
///
/// Carries the peer-facing health this endpoint used to omit entirely: a peer
/// rejecting every operation, or a removal stuck mid-flight, left `info`
/// reporting a perfectly healthy cluster while replication was dead — both were
/// only visible through `replicate status --json` (rustfs/rustfs#5963). Split
/// out so that omission is a test failure rather than an invisible regression.
fn site_replication_info_for(state: &SiteReplicationState, local_peer: &PeerInfo) -> SiteReplicationInfo {
    SiteReplicationInfo {
        enabled: state.enabled(),
        name: local_peer.name.clone(),
        sites: state.peers.values().cloned().collect(),
        service_account_access_key: state.service_account_access_key.clone(),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        retry_stats: retry_stats_for_state(state),
        pending_operation: pending_operation_for_state(state, local_peer),
    }
}

pub struct SiteReplicationInfoHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationInfoAction).await?;
        let state = load_site_replication_state().await?;
        let local_peer = current_local_peer(&req, &state);
        owned_json_response(StatusCode::OK, &site_replication_info_for(&state, &local_peer))
    }
}

fn peer_state_metainfo(uri: &Uri, state: &SiteReplicationState, local_peer: &PeerInfo) -> Option<SRInfo> {
    // Only the standalone identity probe can skip both inventories. Keep mixed queries on the full filter path.
    (uri.query() == Some("peer-state=true")).then(|| rustfs_site_replication::build_sr_peer_state_info(state, local_peer))
}

pub struct SiteReplicationMetaInfoHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationMetaInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationInfoAction).await?;
        let state = load_site_replication_state().await?;
        let local_peer = current_local_peer(&req, &state);
        let info = match peer_state_metainfo(req.uri(), &state, &local_peer) {
            Some(info) => info,
            None => {
                let opts = sr_status_options(req.uri());
                filter_sr_info(build_sr_info(&state, &local_peer).await?, &opts)
            }
        };
        owned_json_response(StatusCode::OK, &info)
    }
}

pub struct SiteReplicationStatusHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationInfoAction).await?;
        let state = load_site_replication_state().await?;
        let local_peer = current_local_peer(&req, &state);
        let status = build_status_info(&state, &local_peer, req.uri()).await?;
        owned_json_response(StatusCode::OK, &status)
    }
}

fn validate_site_replication_devnull_content_length(headers: &HeaderMap) -> S3Result<()> {
    let mut parsed = None;
    for content_length in headers.get_all(CONTENT_LENGTH) {
        let content_length = content_length
            .to_str()
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .ok_or_else(|| s3_error!(InvalidRequest, "invalid Content-Length for site replication devnull stream"))?;
        if parsed.is_some_and(|prev| prev != content_length) {
            return Err(s3_error!(
                InvalidRequest,
                "conflicting Content-Length headers for site replication devnull stream"
            ));
        }
        if content_length > SITE_REPLICATION_DEVNULL_MAX_BYTES {
            return Err(s3_error!(
                EntityTooLarge,
                "site replication devnull stream exceeds the {}-byte limit",
                SITE_REPLICATION_DEVNULL_MAX_BYTES
            ));
        }
        parsed = Some(content_length);
    }
    Ok(())
}

fn acquire_site_replication_devnull_permit() -> S3Result<SemaphorePermit<'static>> {
    SITE_REPLICATION_DEVNULL_ADMISSION.try_acquire().map_err(|_| {
        s3_error!(
            SlowDown,
            "site replication devnull concurrency limit of {} is exhausted",
            SITE_REPLICATION_DEVNULL_MAX_CONCURRENCY
        )
    })
}

/// `POST /peer/v5/siteReplication/speedTest` and `POST /v3/site-replication/devnull`
/// — bounded peer link-check upload drain.
///
/// Streams and discards probe bodies larger than the 1 MiB buffered admin
/// ceiling while enforcing the same byte, duration, and concurrency bounds
/// as `SpeedtestClientDevnullHandler`.
fn drain_site_replication_devnull_with_limits(
    input: Body,
    max_bytes: u64,
    max_duration: Duration,
) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        tokio::time::timeout(max_duration, async move {
            let mut input = input;
            let mut total = 0u64;
            while let Some(frame) = input.frame().await {
                let frame = frame.map_err(|e| s3_error!(InvalidRequest, "failed to read devnull stream: {}", e))?;
                let Ok(chunk) = frame.into_data() else {
                    continue;
                };
                let chunk_len = u64::try_from(chunk.len())
                    .map_err(|_| s3_error!(InternalError, "devnull stream chunk length exceeds supported range"))?;
                total = total.checked_add(chunk_len).ok_or_else(|| {
                    s3_error!(EntityTooLarge, "site replication devnull stream exceeds the configured byte limit")
                })?;
                if total > max_bytes {
                    return Err(s3_error!(
                        EntityTooLarge,
                        "site replication devnull stream exceeds the {}-byte limit",
                        max_bytes
                    ));
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            s3_error!(
                RequestTimeout,
                "site replication devnull stream exceeded the {}-second limit",
                max_duration.as_secs()
            )
        })?
    })
}

fn drain_site_replication_devnull(input: Body) -> BoxFuture<'static, S3Result<()>> {
    drain_site_replication_devnull_with_limits(input, SITE_REPLICATION_DEVNULL_MAX_BYTES, SITE_REPLICATION_DEVNULL_MAX_DURATION)
}

pub struct SiteReplicationDevNullHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationDevNullHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        validate_site_replication_devnull_content_length(req.headers())?;
        let _permit = acquire_site_replication_devnull_permit()?;
        drain_site_replication_devnull(req.take_body()).await?;
        Ok(owned_empty_response(StatusCode::NO_CONTENT))
    }
}

pub struct SiteReplicationNetPerfHandler {}

fn unsupported_site_netperf_result(endpoint: String) -> SiteNetPerfNodeResult {
    SiteNetPerfNodeResult {
        endpoint,
        tx: 0,
        tx_total_duration_ns: 0,
        rx: 0,
        rx_total_duration_ns: 0,
        total_conn: 0,
        error: "site-replication netperf is unsupported because RustFS does not perform peer traffic".to_string(),
    }
}

#[async_trait::async_trait]
impl Operation for SiteReplicationNetPerfHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        let endpoint = request_endpoint(req.uri(), req.headers(), req.client_info());
        Ok(go_gob_site_netperf_response(&unsupported_site_netperf_result(endpoint)))
    }
}

pub struct SRPeerJoinHandler {}

fn ensure_initial_sync_join_current(state: &SiteReplicationState, join_req: &SRPeerJoinReq) -> S3Result<()> {
    if !state.enabled()
        || join_req.updated_at.is_none()
        || state.updated_at != join_req.updated_at
        || state.service_account_access_key.is_empty()
        || state.service_account_access_key != join_req.svc_acct_access_key
        || state.removal_pending()
        || state.pending_rotation.is_some()
        || pending_endpoint_refresh(state).is_some()
    {
        return Err(s3_error!(
            InvalidRequest,
            "site replication changed before initial sync; re-run replicate add"
        ));
    }
    Ok(())
}

/// What the join admission decided about an incoming peer join. The verdict —
/// and the committed state the back-fill afterwards needs — travel out of
/// [`admit_peer_join`] instead of being answered where they are decided.
enum PeerJoinOutcome {
    Applied(Box<SiteReplicationState>, PeerInfo),
    /// A newer join already landed here; the sender is answered with the local
    /// peer record and nothing is written.
    Superseded(PeerInfo),
}

/// The serialized half of an accepted peer join: staleness check, IAM apply,
/// state commit.
///
/// Two locks, two scopes. The lifecycle guard (process-local) keeps the
/// admission mutually exclusive with this node's add / remove / rotate /
/// reconciler. The distributed join-admission lock then serializes the
/// admission CLUSTER-WIDE — the IAM write and the state commit cannot share
/// a transaction, so without it two joins accepted by different nodes of
/// this site interleave as "A checks for older T1, B applies secret B and
/// commits newer T2, A overwrites IAM with secret A, A's commit is refused
/// as superseded" — leaving the persisted state advertising B's contract
/// while IAM only accepts A's secret. Under the admission lock the
/// staleness check runs against a load taken INSIDE the lock, before
/// `apply_iam` changes anything, so a superseded join exits without
/// touching IAM at all. Crash safety is the lock subsystem's lease expiry
/// (same pattern as the repair execution lock); the closing transaction
/// still re-checks staleness for defence in depth and for old-version nodes
/// that do not take the admission lock during a rolling upgrade.
///
/// Lock order: lifecycle -> join admission -> state object lock (the repair
/// path nests config-object locks the same way: repair execution -> state).
///
/// `apply_iam` is injected so the interleaving regression tests can gate it
/// mid-flight; production passes the real service-account upsert.
fn admit_peer_join<F, Fut>(
    local_endpoint: String,
    join_req: SRPeerJoinReq,
    defer_sync_state_enable: bool,
    apply_iam: F,
) -> BoxFuture<'static, S3Result<PeerJoinOutcome>>
where
    F: FnOnce(SRPeerJoinReq, SiteReplicationState) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<()>> + Send + 'static,
{
    Box::pin(async move {
        let _lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
        admit_peer_join_across_nodes(local_endpoint, join_req, defer_sync_state_enable, apply_iam).await
    })
}

/// [`admit_peer_join`] minus the process-local lifecycle guard: the
/// distributed admission lock plus the fenced sequence under it. This is
/// exactly what a second node of this site runs concurrently — the lifecycle
/// guard cannot reach it — so the separate-nodes regression test drives this
/// function directly, and removing the admission lock breaks it.
fn admit_peer_join_across_nodes<F, Fut>(
    local_endpoint: String,
    join_req: SRPeerJoinReq,
    defer_sync_state_enable: bool,
    apply_iam: F,
) -> BoxFuture<'static, S3Result<PeerJoinOutcome>>
where
    F: FnOnce(SRPeerJoinReq, SiteReplicationState) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<()>> + Send + 'static,
{
    Box::pin(async move {
        let store = current_object_store_handle()
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()))?;
        with_config_object_write_lock(
            store,
            SITE_REPLICATION_JOIN_ADMISSION_LOCK_PATH.to_string(),
            move |_write_guard| async move {
                let fresh = load_site_replication_state().await?;
                let fresh_local_peer = local_peer_at_endpoint(local_endpoint.clone(), &fresh);
                if fresh.pending_remove_v2.is_some() {
                    return Err(s3_error!(InvalidRequest, "durable decommission is pending"));
                }
                if !fresh.remove_v2_receipts.is_empty()
                    && !fresh.peers.contains_key(&fresh_local_peer.deployment_id)
                    && !join_req.peers.contains_key(&fresh_local_peer.deployment_id)
                {
                    return Err(s3_error!(PreconditionFailed, "join does not include this deployment"));
                }
                if join_request_is_superseded(&fresh, join_req.updated_at) {
                    let peer = fresh
                        .peers
                        .get(&fresh_local_peer.deployment_id)
                        .cloned()
                        .unwrap_or(fresh_local_peer);
                    return Ok(PeerJoinOutcome::Superseded(peer));
                }

                apply_iam(join_req.clone(), fresh.clone()).await?;

                let incoming_updated_at = join_req.updated_at;
                update_site_replication_topology_when_changed(move |state| {
                    if state.pending_remove_v2.is_some() {
                        return Err(s3_error!(InvalidRequest, "durable decommission is pending"));
                    }
                    let local_peer = local_peer_at_endpoint(local_endpoint, state);
                    if join_request_is_superseded(state, incoming_updated_at) {
                        let peer = state.peers.get(&local_peer.deployment_id).cloned().unwrap_or(local_peer);
                        return Ok(StateCommit::Unchanged(PeerJoinOutcome::Superseded(peer)));
                    }
                    apply_peer_join(state, &local_peer, join_req, defer_sync_state_enable);
                    Ok(StateCommit::Changed(PeerJoinOutcome::Applied(Box::new(state.clone()), local_peer)))
                })
                .await
            },
        )
        .await
        .map_err(|e| {
            S3Error::with_message(S3ErrorCode::InternalError, format!("lock site replication join admission failed: {e}"))
        })?
    })
}

/// Upsert the replication service account a peer join carries. No-op when the
/// join brings no credentials.
fn apply_peer_join_service_account(
    join_req: SRPeerJoinReq,
    state: SiteReplicationState,
    caller: PeerJoinCaller,
) -> BoxFuture<'static, S3Result<()>> {
    Box::pin(async move {
        authorize_peer_join_caller(&caller, &state)?;
        if !join_req.svc_acct_access_key.is_empty() && join_req.svc_acct_access_key != SITE_REPLICATOR_SERVICE_ACCOUNT {
            return Err(s3_error!(
                AccessDenied,
                "peer join may only provision the site replicator service account"
            ));
        }
        if join_req.svc_acct_access_key.is_empty()
            && join_req.svc_acct_secret_key.is_empty()
            && join_req.svc_acct_parent.trim().is_empty()
        {
            return Ok(());
        }
        let Some(iam_sys) = current_iam_handle() else {
            return Err(s3_error!(InvalidRequest, "iam not init"));
        };

        let existing_parent = match iam_sys.get_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT).await {
            Ok((credentials, _)) => Some(credentials.parent_user),
            Err(err) if is_missing_service_account_error(&err) => None,
            Err(err) => return Err(ApiError::from(err).into()),
        };
        validate_peer_join_service_account(&join_req, &caller, existing_parent.as_deref())?;
        if join_req.svc_acct_access_key.is_empty() {
            return Ok(());
        }

        let session_policy = site_replicator_service_account_policy()?;
        if existing_parent.is_some() {
            iam_sys
                .update_service_account(
                    SITE_REPLICATOR_SERVICE_ACCOUNT,
                    UpdateServiceAccountOpts {
                        session_policy: Some(session_policy),
                        secret_key: Some(join_req.svc_acct_secret_key.clone()),
                        name: None,
                        description: None,
                        expiration: None,
                        status: None,
                        parent_user: None,
                        allow_site_replicator_account: true,
                    },
                )
                .await
                .map_err(ApiError::from)?;
        } else {
            iam_sys
                .new_service_account(
                    &join_req.svc_acct_parent,
                    None,
                    NewServiceAccountOpts {
                        session_policy: Some(session_policy),
                        access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                        secret_key: join_req.svc_acct_secret_key.clone(),
                        name: None,
                        description: None,
                        expiration: None,
                        allow_site_replicator_account: true,
                        claims: None,
                        status: None,
                    },
                )
                .await
                .map_err(ApiError::from)?;
        }
        Ok(())
    })
}

/// The answer to a join this site refused to apply because it had already
/// moved past the sender's snapshot. Split out so the verdict itself is
/// testable: answering `applied: Some(true)` here (or omitting the field) is
/// exactly the silent no-op that made `replicate add` report success against a
/// peer that wrote nothing (rustfs/rustfs#5963).
fn superseded_join_response(peer: PeerInfo) -> SRPeerJoinResponse {
    SRPeerJoinResponse {
        peer,
        initial_sync_error_message: String::new(),
        initial_sync_deferred: false,
        applied: Some(false),
    }
}

/// The answer to a join this site committed.
fn applied_join_response(peer: PeerInfo, initial_sync_error_message: String) -> SRPeerJoinResponse {
    SRPeerJoinResponse {
        peer,
        initial_sync_error_message,
        initial_sync_deferred: false,
        applied: Some(true),
    }
}

#[async_trait::async_trait]
impl Operation for SRPeerJoinHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (cred, caller_is_owner) =
            validate_site_replication_admin_request_with_owner(&req, AdminAction::SiteReplicationAddAction).await?;
        let caller = PeerJoinCaller::from_authenticated(&cred, caller_is_owner);
        if !caller.is_owner() {
            let preflight_state = load_site_replication_state().await?;
            authorize_peer_join_caller(&caller, &preflight_state)?;
        }
        let bootstrap_token = site_replication_bootstrap_token(req.uri());
        add_v5::verify_join_destination(req.uri().query().unwrap_or_default(), current_deployment_id().as_deref())?;
        let query = query_pairs(req.uri());
        let initial_sync_only = query.get("initial-sync").is_some_and(|value| value == "true");
        let require_registered = query.get("require-registered-admin").is_some_and(|value| value == "true");
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers(), req.client_info());
        // The body is fully read before the admission takes the lifecycle
        // guard: a sender that stalls mid-body must not block this node's
        // add/remove/rotate/reconciler.
        let join_envelope: SRPeerJoinEnvelope = read_site_replication_json(req, &cred.secret_key, true).await?;
        let defer_sync_state_enable = join_envelope.defer_sync_state_enable;
        let defer_initial_sync = join_envelope.defer_initial_sync;
        let mut join_req = join_envelope.request;
        if !caller.is_owner() {
            // Steady-state peer rotation sends the initiating site's local
            // parent; preserve this site's persisted service-account parent.
            join_req.svc_acct_parent.clear();
        }
        validate_join_peer_snapshot(&join_req.peers)?;
        let local_endpoint = admin_endpoint::registered_local_data_origin(local_endpoint).await?;
        admin_endpoint::validate_registered_join_peers(&join_req.peers, require_registered).await?;

        let _initial_sync_guard = if initial_sync_only {
            Some(SiteReplicationLifecycleGuard::acquire().await?)
        } else {
            None
        };
        let committed = if initial_sync_only {
            let state = load_site_replication_state().await?;
            authorize_peer_join_caller(&caller, &state)?;
            ensure_initial_sync_join_current(&state, &join_req)?;
            let local_peer = local_peer_at_endpoint(local_endpoint, &state);
            PeerJoinOutcome::Applied(Box::new(state), local_peer)
        } else {
            admit_peer_join(local_endpoint, join_req, defer_sync_state_enable, move |join_req, state| {
                apply_peer_join_service_account(join_req, state, caller)
            })
            .await?
        };
        // Committed; the reverse-reachability probe and the bucket back-fill
        // run outside the transaction — their transport helpers' retry-event
        // bookkeeping re-enters it (P1-15).
        let (state, local_peer) = match committed {
            PeerJoinOutcome::Applied(state, local_peer) => (*state, local_peer),
            PeerJoinOutcome::Superseded(peer) => {
                warn!(
                    event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                    result = "join_superseded",
                    "admin site replication state"
                );
                return owned_json_response(StatusCode::OK, &superseded_join_response(peer));
            }
        };
        if defer_initial_sync && !initial_sync_only {
            let mut response =
                applied_join_response(state.peers.get(&local_peer.deployment_id).cloned().unwrap_or(local_peer), String::new());
            response.initial_sync_deferred = true;
            return owned_json_response(StatusCode::OK, &response);
        }
        // Fix 1 (receiving side): ensure the joining peer also sets up replication for any
        // buckets it already owns so the reverse direction works from the start. Per-bucket
        // failures are logged (BUG2) so a reverse-direction back-fill gap is observable.
        let mut backfill_errors = probe_reverse_peer_reachability(&state, &local_peer).await;
        backfill_errors.extend(backfill_existing_buckets_after_add(&state, &local_peer, bootstrap_token.as_deref()).await);
        if !backfill_errors.is_empty() {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "join_backfill_incomplete",
                error_count = backfill_errors.total,
                reported_error_count = backfill_errors.reported(),
                "admin site replication state"
            );
        }
        owned_json_response(
            StatusCode::OK,
            &applied_join_response(
                state.peers.get(&local_peer.deployment_id).cloned().unwrap_or(local_peer),
                backfill_errors.render(),
            ),
        )
    }
}

/// Outcome of a peer-driven `purge-deleted-bucket` replay. A bucket that is
/// already gone means the purge raced an earlier replay or a local delete —
/// that is success — but any other failure must reach the sender like the
/// sibling delete branches do: swallowing it answered 200 while the bucket
/// survived on this site.
fn purge_deleted_bucket_result(result: Result<(), StorageError>) -> S3Result<()> {
    match result {
        Ok(()) => Ok(()),
        Err(err) if is_err_bucket_not_found(&err) => Ok(()),
        Err(err) => Err(ApiError::from(err).into()),
    }
}

async fn finalize_site_replication_bucket_delete(bucket: &str, envelope: &crate::app::RequestEnvelope) {
    let cache_adapter =
        crate::app::runtime_sources::current_object_data_cache_for_context(app_context_from_envelope(envelope).as_deref());
    let _ = crate::app::object_data_cache::invalidate_object_data_cache_bucket_after_delete(&cache_adapter, bucket).await;
    rustfs_scanner::record_scanner_maintenance_change(bucket);
    crate::app::bucket_usecase::notify_bucket_metadata_delete(bucket.to_owned(), envelope.request_context().cloned());
}

pub struct SRPeerBucketOpsHandler {}

#[async_trait::async_trait]
impl Operation for SRPeerBucketOpsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        let _bucket_op_guard = SITE_REPLICATION_BUCKET_OP_LOCK.read().await;
        let state = load_site_replication_state().await?;
        let queries = query_pairs(req.uri());
        let bucket = queries
            .get("bucket")
            .filter(|bucket| !bucket.is_empty())
            .cloned()
            .ok_or_else(|| s3_error!(InvalidRequest, "bucket is required"))?;
        let operation = queries
            .get("operation")
            .filter(|value| !value.is_empty())
            .cloned()
            .ok_or_else(|| s3_error!(InvalidRequest, "operation is required"))?;
        require_site_replicator_on_peer_bucket_ops(
            &cred,
            &state,
            &bucket,
            &operation,
            queries.get("bootstrapToken").map(String::as_str),
        )?;

        let Some(store) = object_store_from_envelope(req.envelope()) else {
            return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
        };

        match operation.as_str() {
            "make-with-versioning" => {
                let created_at = queries
                    .get("createdAt")
                    .and_then(|value| OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok());
                let lock_enabled = queries.get("lockEnabled").is_some_and(|value| value == "true");
                store
                    .make_bucket(
                        &bucket,
                        &MakeBucketOptions {
                            versioning_enabled: true,
                            lock_enabled,
                            created_at,
                            force_create: true,
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(ApiError::from)?;
                let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(&bucket)
                    .await
                    .map_err(ApiError::from)?;
                metadata_sys::update_if_incarnation(
                    &bucket,
                    BUCKET_VERSIONING_CONFIG,
                    bucket_versioning_xml()?,
                    expected_incarnation_id,
                )
                .await
                .map_err(ApiError::from)?;
                reload_bucket_metadata_on_peers(&bucket, "site_replication_make_bucket", false).await;
            }
            "configure-replication" => {
                store
                    .get_bucket_info(&bucket, &BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?;
                ensure_site_replication_bucket_setup(&bucket).await?;
            }
            "delete-bucket" => {
                store
                    .delete_bucket(
                        &bucket,
                        &DeleteBucketOptions {
                            force: false,
                            srdelete_op: SRBucketDeleteOp::MarkDelete,
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(ApiError::from)?;
                finalize_site_replication_bucket_delete(&bucket, req.envelope()).await;
            }
            "force-delete-bucket" => {
                store
                    .delete_bucket(
                        &bucket,
                        &DeleteBucketOptions {
                            force: true,
                            srdelete_op: SRBucketDeleteOp::Purge,
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(ApiError::from)?;
                finalize_site_replication_bucket_delete(&bucket, req.envelope()).await;
            }
            "purge-deleted-bucket" => {
                purge_deleted_bucket_result(
                    store
                        .delete_bucket(
                            &bucket,
                            &DeleteBucketOptions {
                                force: true,
                                srdelete_op: SRBucketDeleteOp::Purge,
                                ..Default::default()
                            },
                        )
                        .await,
                )?;
                finalize_site_replication_bucket_delete(&bucket, req.envelope()).await;
            }
            _ => return Err(s3_error!(InvalidRequest, "unsupported site replication bucket operation")),
        }

        Ok(owned_empty_response(StatusCode::OK))
    }
}

pub struct SRPeerReplicateIAMItemHandler {}

#[async_trait::async_trait]
impl Operation for SRPeerReplicateIAMItemHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        require_site_replicator_on_peer_route(&cred, &load_site_replication_state().await?)?;
        let item: SRIAMItem = read_site_replication_json(req, "", false).await?;
        apply_iam_item(item).await?;
        Ok(owned_empty_response(StatusCode::OK))
    }
}

pub struct SRPeerReplicateBucketItemHandler {}

#[async_trait::async_trait]
impl Operation for SRPeerReplicateBucketItemHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        require_site_replicator_on_peer_route(&cred, &load_site_replication_state().await?)?;
        let item: SRBucketMeta = read_site_replication_json(req, "", false).await?;
        apply_bucket_meta_item(item).await?;
        Ok(owned_empty_response(StatusCode::OK))
    }
}

fn peer_idp_settings_caller_allowed(is_owner: bool, access_key: &str) -> bool {
    is_owner || access_key == SITE_REPLICATOR_SERVICE_ACCOUNT
}

async fn authorize_peer_idp_settings_request(req: &AdminRequest, cred: &rustfs_credentials::Credentials) -> S3Result<()> {
    let is_owner = req.req_info().is_some_and(|info| info.is_owner);
    if peer_idp_settings_caller_allowed(is_owner, &cred.access_key) {
        return Ok(());
    }
    validate_site_replication_admin_request(req, AdminAction::ServerInfoAdminAction).await?;
    Ok(())
}

pub struct SRPeerGetIDPSettingsHandler {}

#[async_trait::async_trait]
impl Operation for SRPeerGetIDPSettingsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;
        authorize_peer_idp_settings_request(&req, &cred).await?;

        owned_json_response(StatusCode::OK, &local_idp_settings())
    }
}

pub struct SiteReplicationEditHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationEditHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;
        reject_site_replicator_on_public_admin(&cred)?;
        let ilm_expiry_override = sr_edit_ilm_expiry_override(req.uri());
        let body = read_site_replication_body(req, &cred.secret_key, true).await?;
        let (mut incoming, tls_presence) = parse_public_peer_edit(&body)?;
        // Planning snapshot: every commit below re-loads the state inside its
        // transaction and re-checks the `updated_at` / pending-refresh
        // precondition there, because the peer probes and fan-outs in between
        // must not run under the state-object lock.
        let current_state = load_site_replication_state().await?;
        apply_public_peer_edit_tls_presence(&current_state, &mut incoming, tls_presence);
        fill_omitted_peer_edit_name(&current_state, &mut incoming);
        if !incoming.deployment_id.is_empty() || !incoming.endpoint.is_empty() || !incoming.name.is_empty() {
            validate_proposed_peer(&incoming)?;
        }
        if current_state.pending_rotation.is_some() || current_state.removal_pending() {
            return Err(s3_error!(InvalidRequest, "another site replication operation is pending"));
        }
        let persisted_pending = pending_endpoint_refresh(&current_state);
        let endpoint_refresh_requested = peer_endpoint_refresh_requested(&current_state, &incoming);
        let registrations = admin_endpoint::registered_peers().await?;
        if endpoint_refresh_requested {
            admin_endpoint::validate_registered_peer(&registrations, &incoming)?;
        }
        if persisted_pending.is_some() && !endpoint_refresh_requested {
            return Err(s3_error!(InvalidRequest, "an endpoint target refresh is already pending"));
        }
        if endpoint_refresh_requested
            && let Some(persisted) = persisted_pending.as_ref()
            && endpoint_refresh_ilm_override_conflicts(persisted, ilm_expiry_override)
        {
            return Err(s3_error!(
                InvalidRequest,
                "endpoint target refresh is pending with a different ilm expiry setting"
            ));
        }
        let pending = endpoint_refresh_requested.then(|| {
            persisted_pending.clone().unwrap_or_else(|| PendingEndpointRefresh {
                id: Uuid::new_v4().to_string(),
                peer: normalize_peer_info(incoming.clone()),
                ilm_expiry_override,
                remote_peers: current_state.peers.clone(),
                acked_deployment_ids: BTreeSet::new(),
            })
        });
        // The precondition every commit below re-checks: the topology this
        // edit was planned against, and the endpoint refresh it either
        // continues or requires the absence of.
        let expected_updated_at = current_state.updated_at;
        let expected_pending_id = persisted_pending.as_ref().map(|pending| pending.id.clone());
        let local_peer = current_local_runtime_peer(&current_state);
        let existing_peer = existing_peer_for_edit(&current_state, &incoming);
        let tls_capability_required = edit_peer_tls_capability_required(existing_peer, &incoming);
        let tls_transport_probe_required = peer_tls_settings_changed(existing_peer, &incoming);
        let mut service_account_secret_key = None;
        if tls_capability_required || tls_transport_probe_required {
            if current_state.service_account_access_key.is_empty() {
                return Err(s3_error!(InvalidRequest, "site replication service account is not configured"));
            }
            let secret = site_replicator_service_account_secret(&current_state.service_account_access_key).await?;
            if tls_capability_required {
                require_edit_peer_tls_capability(
                    &current_state,
                    &incoming,
                    &local_peer,
                    &current_state.service_account_access_key,
                    &secret,
                )
                .await?;
            }
            if tls_transport_probe_required {
                probe_proposed_peer_tls_transport(&incoming, &current_state.service_account_access_key, &secret).await?;
            }
            // Early exit on a state that moved under the probe. Advisory only:
            // the binding check is the CAS inside whichever commit follows.
            let latest_state = load_site_replication_state().await?;
            ensure_edit_precondition(&latest_state, expected_updated_at, expected_pending_id.as_ref(), "capability probe")?;
            service_account_secret_key = Some(secret);
        }
        if endpoint_refresh_requested && current_state.service_account_access_key.is_empty() {
            return Err(s3_error!(InvalidRequest, "site replication service account is not configured"));
        }
        if current_state.service_account_access_key.is_empty() {
            // No peers to notify: the edit is the whole operation, so it is
            // computed and committed in one transaction.
            let incoming = incoming.clone();
            update_site_replication_topology(move |state| {
                ensure_edit_precondition(state, expected_updated_at, expected_pending_id.as_ref(), "the edit")?;
                *state = edit_state(std::mem::take(state), incoming, ilm_expiry_override);
                Ok(())
            })
            .await?;
        } else {
            let service_account_secret_key = match service_account_secret_key {
                Some(secret) => secret,
                None => site_replicator_service_account_secret(&current_state.service_account_access_key).await?,
            };
            let routing_peers = pending
                .as_ref()
                .map(|pending| &pending.remote_peers)
                .unwrap_or(&current_state.peers);
            let local_deployment_id = current_deployment_id();
            let remote_targets = endpoint_refresh_remote_targets(routing_peers, pending.as_ref(), local_deployment_id.as_deref());

            if endpoint_refresh_requested {
                let pending = pending.clone().ok_or_else(|| {
                    S3Error::with_message(S3ErrorCode::InternalError, "endpoint refresh state is missing".to_string())
                })?;
                let probes = futures::future::join_all(remote_targets.iter().map(|target| {
                    send_endpoint_refresh_admin_request_raw(
                        target,
                        &pending,
                        SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH,
                        &current_state.service_account_access_key,
                        &service_account_secret_key,
                        &(),
                    )
                }))
                .await;
                for (target, probe) in remote_targets.iter().zip(probes) {
                    let (status, body) = probe.map_err(|err| {
                        S3Error::with_message(
                            S3ErrorCode::InternalError,
                            format!("probe endpoint target refresh on peer {} failed: {err}", target.endpoint),
                        )
                    })?;
                    require_endpoint_refresh(target, status, &body)?;
                }

                let pending_id = pending.id.clone();
                let refresh_request = EndpointRefreshRequest {
                    id: pending.id.clone(),
                    peer: pending.peer.clone(),
                };
                // Announce the pending refresh. The CAS sits in the same
                // transaction as the write it guards, so a topology change
                // that landed during the capability probes above cannot be
                // overwritten by this snapshot.
                let expected_pending_id = expected_pending_id.clone();
                let pending = update_site_replication_topology(move |state| {
                    ensure_edit_precondition(state, expected_updated_at, expected_pending_id.as_ref(), "capability probe")?;
                    let pending = merge_pending_endpoint_refresh(state, &pending, std::iter::empty::<String>())?;
                    set_pending_endpoint_refresh(state, pending.clone())?;
                    Ok(pending)
                })
                .await?;
                let responses = futures::future::join_all(remote_targets.iter().map(|target| async {
                    let body = send_endpoint_refresh_admin_request(
                        target,
                        &pending,
                        SITE_REPLICATION_PEER_EDIT_REFRESH_PATH,
                        &current_state.service_account_access_key,
                        &service_account_secret_key,
                        &refresh_request,
                    )
                    .await?;
                    parse_endpoint_refresh_status(target, &body)
                }))
                .await;
                let mut acked_deployment_ids = BTreeSet::new();
                let mut refresh_error = None;
                for (target, response) in remote_targets.iter().zip(responses) {
                    match response {
                        Ok(()) => {
                            acked_deployment_ids.insert(target.deployment_id.clone());
                        }
                        Err(err) if refresh_error.is_none() => refresh_error = Some(err),
                        Err(_) => {}
                    }
                }

                let acked_pending_id = pending_id.clone();
                let service_account_access_key = update_site_replication_topology(move |state| {
                    let Some(pending) = pending_endpoint_refresh(state).filter(|pending| pending.id == acked_pending_id) else {
                        return Err(endpoint_refresh_state_changed());
                    };
                    let pending = merge_pending_endpoint_refresh(state, &pending, acked_deployment_ids)?;
                    set_pending_endpoint_refresh(state, pending)?;
                    Ok(state.service_account_access_key.clone())
                })
                .await?;
                if let Some(err) = refresh_error {
                    return Err(err);
                }
                let service_account_secret_key = site_replicator_service_account_secret(&service_account_access_key).await?;
                refresh_bucket_targets_after_endpoint_edit(&pending_id, &service_account_secret_key).await?;
                update_site_replication_topology(move |state| {
                    let Some(pending) = pending_endpoint_refresh(state).filter(|pending| pending.id == pending_id) else {
                        return Err(endpoint_refresh_state_changed());
                    };
                    *state = edit_state(std::mem::take(state), pending.peer, pending.ilm_expiry_override);
                    clear_pending_endpoint_refresh(state);
                    Ok(())
                })
                .await?;
            } else {
                // Commit before the peer fan-out (mirrors the add/join
                // handlers): a failed notification is recorded as a retry
                // event and converges from the committed local state —
                // fanning out first meant the retry event pointed at a state
                // the local site had not saved. The edit itself is applied to
                // the state the transaction loads, under the CAS, so a
                // topology change that slipped past the planning snapshot
                // fails the edit instead of being overwritten by it. The
                // generation is allocated in that same commit, i.e. under the
                // state-object lock, so it orders this edit against one
                // another node of this site accepts concurrently.
                let incoming = incoming.clone();
                let (edit_generation, peers_to_send) = update_site_replication_topology(move |state| {
                    ensure_edit_precondition(state, expected_updated_at, expected_pending_id.as_ref(), "the edit")?;
                    *state = edit_state(std::mem::take(state), incoming.clone(), ilm_expiry_override);
                    let peers_to_send: Vec<PeerInfo> = if ilm_expiry_override.is_some() {
                        state.peers.values().cloned().collect()
                    } else {
                        vec![normalize_peer_info(incoming)]
                    };
                    Ok((next_peer_edit_generation(state), peers_to_send))
                })
                .await?;
                let edit_path = peer_edit_path_with_fence(local_deployment_id.as_deref(), edit_generation);
                let delivery_fence = local_deployment_id.is_some().then_some(edit_generation);

                // The fan-out runs outside the transaction — peer traffic
                // under the state-object lock would stall every writer of this
                // site, and the retry bookkeeping below re-enters it (P1-15).
                // Ordering is the generation fence's job: a delivery this
                // fan-out is still retrying is rejected by the receiver once a
                // newer generation from this site has landed there.
                let mut delivered: Vec<PeerInfo> = Vec::new();
                let mut failure: Option<(PeerInfo, S3Error)> = None;
                'fanout: for target in remote_targets {
                    let transport = PeerTransport::for_runtime_peer(target).await?;
                    for peer in &peers_to_send {
                        if let Err(err) =
                            PeerAdminRequest::put(&transport.connection, &edit_path, &current_state.service_account_access_key)
                                .with_client(&transport.client)
                                .send(&service_account_secret_key, peer)
                                .await
                        {
                            failure = Some((target.clone(), err));
                            break 'fanout;
                        }
                    }
                    delivered.push(target.clone());
                }

                // Settle only what this generation is entitled to: a newer
                // edit that committed and failed its own delivery while this
                // fan-out was in flight left a retry event that must survive.
                for target in &delivered {
                    dequeue_site_replication_retry_event_for_generation(target, SITE_REPLICATION_PEER_EDIT_PATH, delivery_fence)
                        .await;
                }
                if let Some((target, err)) = failure {
                    enqueue_site_replication_retry_event_for_generation(
                        &target,
                        SITE_REPLICATION_PEER_EDIT_PATH,
                        &err,
                        delivery_fence,
                    )
                    .await;
                    return Err(err);
                }
            }
        }

        owned_json_response(
            StatusCode::OK,
            &ReplicateEditStatus {
                success: true,
                status: SITE_REPL_EDIT_SUCCESS.to_string(),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            },
        )
    }
}

pub struct SRPeerEditCapabilitiesHandler {}

#[async_trait::async_trait]
impl Operation for SRPeerEditCapabilitiesHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        owned_json_response(
            StatusCode::OK,
            &ReplicateEditStatus {
                success: query_pairs(req.uri())
                    .get("capability")
                    .is_some_and(|value| peer_edit_capability_supported(value)),
                status: SITE_REPL_EDIT_SUCCESS.to_string(),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            },
        )
    }
}

pub struct SRPeerEditHandler {}

/// What the peer-edit transaction decided about an incoming delivery. The
/// checks and the write share one transaction, so the verdict has to travel
/// out of the closure instead of being answered where it is taken.
enum PeerEditOutcome {
    /// Applied; carries the service account access key the follow-up
    /// endpoint-refresh work needs from the committed state.
    Applied(String),
    /// Nothing to do — a superseded delivery or one this site already
    /// committed. Answered as success so the sender stops retrying.
    Acked,
    /// Refused, with the detail the sender is told.
    Rejected(&'static str),
}

#[async_trait::async_trait]
impl Operation for SRPeerEditHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        require_site_replicator_on_peer_route(&cred, &load_site_replication_state().await?)?;
        let queries = query_pairs(req.uri());
        let ilm_expiry_override = sr_edit_ilm_expiry_override(req.uri());
        let endpoint_refresh_requested = queries.get("refresh-targets").is_some_and(|value| value == "true");
        let commit_fence = peer_edit_fence(&queries);
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers(), req.client_info());
        let local_endpoint = admin_endpoint::registered_local_data_origin(local_endpoint).await?;
        let (refresh_id, incoming): (Option<String>, PeerInfo) = if endpoint_refresh_requested {
            let refresh: EndpointRefreshRequest = read_site_replication_json(req, "", false).await?;
            (Some(refresh.id), refresh.peer)
        } else {
            (None, read_site_replication_json(req, "", false).await?)
        };

        let registered_peers = admin_endpoint::registered_peers().await?;

        // Everything the delivery is checked against — the fence, the pending
        // operations, the peer it names — is read inside the transaction that
        // applies it. Checking against a state loaded before the lock would
        // let the check pass on one snapshot and the write land on another.
        let commit_endpoint = local_endpoint.clone();
        let commit_refresh_id = refresh_id.clone();
        let outcome = update_site_replication_topology_when_changed(move |state| {
            require_site_replicator_on_peer_route(&cred, state)?;
            let mut incoming = incoming;
            let local_peer = local_peer_at_endpoint(commit_endpoint, state);
            if state.pending_remove_v2.is_some() {
                return Err(s3_error!(InvalidRequest, "durable decommission is pending"));
            }
            if !state.remove_v2_receipts.is_empty()
                && !state.peers.contains_key(&incoming.deployment_id)
                && !same_identity_endpoint(&incoming.endpoint, &local_peer.endpoint)
            {
                return Err(s3_error!(PreconditionFailed, "removed deployments must rejoin through explicit site add"));
            }
            // The fence is self-reported — the shared service account means
            // the sender cannot be identified — so it is honoured only after
            // the admissibility check, against the same state it will gate.
            let commit_fence = match commit_fence {
                Some(fence) if peer_edit_fence_is_admissible(state, &local_peer.deployment_id, &fence) => Some(fence),
                // A fenced edit can only come from a current remote peer. If
                // that origin left while the retry was in flight, applying
                // its body here would resurrect the removed topology.
                Some(_) => return Ok(StateCommit::Unchanged(PeerEditOutcome::Acked)),
                None => None,
            };
            // Ordering fence: the sending site allocates the generation under
            // its state-object lock, so a delivery that lost the race carries
            // a generation this site has already passed. Applying it would
            // roll the peer back to the older edit. Ack it — the newer edit
            // already landed, so the sender has nothing to retry.
            if let Some((origin, generation)) = commit_fence.as_ref()
                && peer_edit_delivery_is_stale(state, origin, *generation)
            {
                return Ok(StateCommit::Unchanged(PeerEditOutcome::Acked));
            }
            if endpoint_refresh_requested && (state.pending_rotation.is_some() || state.removal_pending()) {
                return Ok(StateCommit::Unchanged(PeerEditOutcome::Rejected(
                    "another site replication operation is pending",
                )));
            }
            if same_identity_endpoint(&incoming.endpoint, &local_peer.endpoint) {
                incoming.deployment_id = local_peer.deployment_id.clone();
                if incoming.name.is_empty() {
                    incoming.name = local_peer.name.clone();
                }
            }
            align_peer_edit_deployment_id(state, &mut incoming);
            admin_endpoint::validate_registered_peer(&registered_peers, &incoming)?;
            if endpoint_refresh_requested
                && pending_endpoint_refresh(state).is_some_and(|pending| commit_refresh_id.as_deref() != Some(&pending.id))
            {
                return Ok(StateCommit::Unchanged(PeerEditOutcome::Rejected(
                    "another endpoint target refresh is pending",
                )));
            }
            if endpoint_refresh_requested
                && (commit_refresh_id.as_ref().is_none_or(String::is_empty) || !peer_endpoint_edit_requested(state, &incoming))
            {
                return Ok(StateCommit::Unchanged(PeerEditOutcome::Rejected("peer endpoint was not found")));
            }
            if endpoint_refresh_requested && internal_endpoint_refresh_already_committed(state, &incoming) {
                return Ok(StateCommit::Unchanged(PeerEditOutcome::Acked));
            }

            if endpoint_refresh_requested {
                validate_proposed_peer(&incoming)?;
                set_pending_endpoint_refresh(
                    state,
                    PendingEndpointRefresh {
                        id: commit_refresh_id.unwrap_or_default(),
                        peer: incoming,
                        ilm_expiry_override,
                        remote_peers: BTreeMap::new(),
                        acked_deployment_ids: BTreeSet::new(),
                    },
                )?;
            } else {
                *state = apply_internal_peer_edit(std::mem::take(state), &local_peer, incoming, ilm_expiry_override)?;
            }
            // Raise the origin's high-water mark in the same commit as the
            // edit it fences: a crash between the two would let the superseded
            // delivery apply on the next attempt.
            if let Some((origin, generation)) = commit_fence.as_ref() {
                record_applied_peer_edit_generation(state, origin, *generation);
            }
            Ok(StateCommit::Changed(PeerEditOutcome::Applied(state.service_account_access_key.clone())))
        })
        .await?;

        let service_account_access_key = match outcome {
            PeerEditOutcome::Applied(service_account_access_key) => service_account_access_key,
            PeerEditOutcome::Acked => {
                return owned_json_response(
                    StatusCode::OK,
                    &ReplicateEditStatus {
                        success: true,
                        status: SITE_REPL_EDIT_SUCCESS.to_string(),
                        api_version: Some(SITE_REPL_API_VERSION.to_string()),
                        ..Default::default()
                    },
                );
            }
            PeerEditOutcome::Rejected(err_detail) => {
                return owned_json_response(
                    StatusCode::OK,
                    &ReplicateEditStatus {
                        success: false,
                        status: SITE_REPL_EDIT_SUCCESS.to_string(),
                        err_detail: err_detail.to_string(),
                        api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    },
                );
            }
        };
        if endpoint_refresh_requested {
            if service_account_access_key.is_empty() {
                return owned_json_response(
                    StatusCode::OK,
                    &ReplicateEditStatus {
                        success: false,
                        status: SITE_REPL_EDIT_SUCCESS.to_string(),
                        err_detail: "site replicator service account is not configured".to_string(),
                        api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    },
                );
            }
            let service_account_secret_key = site_replicator_service_account_secret(&service_account_access_key).await?;
            let pending_id = refresh_id.unwrap_or_default();
            // The bucket-target rewrite talks to the store for every bucket;
            // it runs between the two transactions, never inside one.
            refresh_bucket_targets_after_endpoint_edit(&pending_id, &service_account_secret_key).await?;
            let committed = update_site_replication_topology_when_changed(move |state| {
                let local_peer = local_peer_at_endpoint(local_endpoint, state);
                let Some(pending) = pending_endpoint_refresh(state).filter(|pending| pending.id == pending_id) else {
                    return Ok(StateCommit::Unchanged(false));
                };
                *state = apply_internal_peer_edit(std::mem::take(state), &local_peer, pending.peer, pending.ilm_expiry_override)?;
                clear_pending_endpoint_refresh(state);
                Ok(StateCommit::Changed(true))
            })
            .await?;
            if !committed {
                return owned_json_response(
                    StatusCode::OK,
                    &ReplicateEditStatus {
                        success: false,
                        status: SITE_REPL_EDIT_SUCCESS.to_string(),
                        err_detail: "endpoint target refresh state changed during update".to_string(),
                        api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    },
                );
            }
            return owned_json_response(
                StatusCode::OK,
                &ReplicateEditStatus {
                    success: true,
                    status: SITE_REPL_EDIT_SUCCESS.to_string(),
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                },
            );
        }
        Ok(owned_empty_response(StatusCode::OK))
    }
}

pub struct SRPeerRemoveHandler {}

#[async_trait::async_trait]
impl Operation for SRPeerRemoveHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationRemoveAction).await?;
        let query = query_pairs(req.uri());
        let remove_id_valid = query.get("remove-id").is_some_and(|id| Uuid::parse_str(id).is_ok());
        let remove_at = query
            .get("remove-at")
            .and_then(|stamp| stamp.parse::<i128>().ok())
            .and_then(|stamp| OffsetDateTime::from_unix_timestamp_nanos(stamp).ok());
        let remove_req: SRRemoveReq = read_site_replication_json(req, "", false).await?;
        let _lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
        let _bucket_op_guard = SITE_REPLICATION_BUCKET_OP_LOCK.write().await;
        let removed_deployment_ids = update_site_replication_topology(move |state| {
            if state.pending_remove_v2.is_some() {
                return Err(s3_error!(InvalidRequest, "legacy peer removal cannot cross a durable decommission"));
            }
            if let Some(fence) = state.removal_v2_fence
                && (!remove_id_valid
                    || remove_at.is_none_or(|stamp| stamp <= fence || state.updated_at.is_some_and(|current| stamp < current)))
            {
                return Err(s3_error!(PreconditionFailed, "legacy removal predates the current topology"));
            }
            if pending_endpoint_refresh(state).is_some() {
                return Err(s3_error!(InvalidRequest, "endpoint target refresh is pending"));
            }
            if state.pending_rotation.is_some() {
                return Err(s3_error!(InvalidRequest, "service account rotation is pending"));
            }

            let removed_deployment_ids = removed_deployment_ids_for_remove_req(state, &remove_req);
            *state = remove_sites(std::mem::take(state), remove_req);
            if state.removal_v2_fence.is_some() {
                state.updated_at = remove_at;
            }
            Ok(removed_deployment_ids)
        })
        .await?;

        // Clean up bucket targets and replication rules that referenced removed peers.
        if !removed_deployment_ids.is_empty()
            && let Err(err) = cleanup_removed_site_replication_buckets(&removed_deployment_ids).await
        {
            warn!(
                event = EVENT_ADMIN_SITE_REPLICATION_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
                result = "peer_remove_bucket_cleanup_failed",
                error = ?err,
                "admin site replication state"
            );
        }

        Ok(owned_empty_response(StatusCode::OK))
    }
}

pub struct SiteReplicationResyncOpHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationResyncOpHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationResyncAction).await?;
        let query = query_pairs(req.uri());
        let operation = query.get("operation").cloned().unwrap_or_default();
        let resolved_store = object_store_from_envelope(req.envelope());
        let requested_peer: PeerInfo = read_site_replication_json(req, "", false).await?;
        let _lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
        let (peer, existing_status) = {
            let state = load_site_replication_state().await?;
            let local_peer = current_local_runtime_peer(&state);
            let requested_peer = normalize_peer_info(requested_peer);
            if requested_peer.deployment_id == local_peer.deployment_id {
                return Err(s3_error!(InvalidRequest, "invalid peer specified - cannot resync to self"));
            }
            let peer = state
                .peers
                .get(&requested_peer.deployment_id)
                .cloned()
                .ok_or_else(|| s3_error!(InvalidRequest, "site replication peer not found"))?;
            (peer, state.resync_status.get(&requested_peer.deployment_id).cloned())
        };

        let mut status = match operation.as_str() {
            SITE_REPL_RESYNC_START => {
                if let Some(existing) = existing_status.as_ref() {
                    let existing = refresh_site_resync_status(existing.clone(), &peer).await;
                    persist_site_resync_status(&peer.deployment_id, &existing).await?;
                    if site_resync_is_active(&existing) {
                        return Err(s3_error!(InvalidRequest, "site replication resync is already active"));
                    }
                }
                let Some(store) = resolved_store else {
                    return Err(S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()));
                };
                let mut bucket_names: Vec<String> = store
                    .list_bucket(&BucketOptions::default())
                    .await
                    .map_err(ApiError::from)?
                    .into_iter()
                    .map(|bucket| bucket.name)
                    .filter(|name| {
                        !crate::admin::storage_api::bucket::metadata::BucketMetadata::is_canonical_vector_storage_bucket_id(name)
                    })
                    .collect();
                bucket_names.sort();
                let now = OffsetDateTime::now_utc();
                let mut bucket_statuses = Vec::with_capacity(bucket_names.len());
                for bucket in bucket_names {
                    bucket_statuses.push(site_bucket_resync_manifest_entry(&bucket, &peer, now).await);
                }
                let mut status = SRResyncOpStatus {
                    op_type: SITE_REPL_RESYNC_START.to_string(),
                    resync_id: Uuid::new_v4().to_string(),
                    status: "success".to_string(),
                    state: "pending".to_string(),
                    buckets: bucket_statuses,
                    created_at: Some(now),
                    started_at: Some(now),
                    updated_at: Some(now),
                    generation: existing_status
                        .as_ref()
                        .map_or(1, |existing| existing.generation.saturating_add(1).max(1)),
                    ..Default::default()
                };
                summarize_site_resync_status(&mut status, now);
                persist_new_site_resync_status(&peer.deployment_id, &status).await?;
                for index in 0..status.buckets.len() {
                    if status.buckets[index].target_arn.is_empty() || status.buckets[index].status == "failed" {
                        continue;
                    }
                    let previous = status.buckets[index].clone();
                    let mut result = start_site_bucket_resync(&previous.bucket, &previous.target_arn, &status.resync_id).await;
                    result.created_at = previous.created_at;
                    result.started_at = Some(OffsetDateTime::now_utc());
                    result.updated_at = result.started_at;
                    result.generation = status.generation;
                    result.err_detail = summarize_peer_error_detail(&result.err_detail);
                    status.buckets[index] = result;
                    summarize_site_resync_status(&mut status, OffsetDateTime::now_utc());
                    persist_site_resync_status(&peer.deployment_id, &status).await?;
                }
                status = refresh_site_resync_status(status, &peer).await;
                persist_site_resync_status(&peer.deployment_id, &status).await?;
                status
            }
            SITE_REPL_RESYNC_CANCEL => {
                let Some(existing_status) = existing_status else {
                    return Err(s3_error!(InvalidRequest, "no resync in progress"));
                };
                if existing_status.resync_id.is_empty() {
                    return Err(s3_error!(InvalidRequest, "no resync in progress"));
                }
                let mut status = refresh_site_resync_status(existing_status, &peer).await;
                if status.buckets.iter().any(|bucket| bucket.status == "conflict") {
                    return Err(s3_error!(
                        InvalidRequest,
                        "site replication resync target belongs to a different active operation"
                    ));
                }
                if site_resync_cancel_is_idempotent(&status) {
                    status.op_type = SITE_REPL_RESYNC_CANCEL.to_string();
                    for bucket in &status.buckets {
                        if !bucket.target_arn.is_empty() {
                            let _ = cancel_site_bucket_resync(&bucket.bucket, &bucket.target_arn, &status.resync_id).await;
                        }
                    }
                    status
                } else {
                    if !site_resync_is_active(&status) {
                        return Err(s3_error!(InvalidRequest, "no active resync to cancel"));
                    }
                    status.op_type = SITE_REPL_RESYNC_CANCEL.to_string();
                    status.state = "canceling".to_string();
                    status.updated_at = Some(OffsetDateTime::now_utc());
                    persist_site_resync_status(&peer.deployment_id, &status).await?;
                    for index in 0..status.buckets.len() {
                        if status.buckets[index].target_arn.is_empty()
                            || matches!(status.buckets[index].status.as_str(), "failed" | "canceled")
                        {
                            continue;
                        }
                        let previous = status.buckets[index].clone();
                        let mut result =
                            cancel_site_bucket_resync(&previous.bucket, &previous.target_arn, &status.resync_id).await;
                        result.created_at = previous.created_at;
                        result.started_at = previous.started_at;
                        result.updated_at = Some(OffsetDateTime::now_utc());
                        result.completed_at = result.updated_at;
                        result.generation = status.generation;
                        result.err_detail = summarize_peer_error_detail(&result.err_detail);
                        status.buckets[index] = result;
                        summarize_site_resync_status(&mut status, OffsetDateTime::now_utc());
                        persist_site_resync_status(&peer.deployment_id, &status).await?;
                    }
                    status = refresh_site_resync_status(status, &peer).await;
                    persist_site_resync_status(&peer.deployment_id, &status).await?;
                    status
                }
            }
            SITE_REPL_RESYNC_STATUS => {
                let status = existing_status.unwrap_or_else(|| SRResyncOpStatus {
                    op_type: SITE_REPL_RESYNC_STATUS.to_string(),
                    status: "not-found".to_string(),
                    ..Default::default()
                });
                if status.resync_id.is_empty() {
                    status
                } else {
                    let status = refresh_site_resync_status(status, &peer).await;
                    persist_site_resync_status(&peer.deployment_id, &status).await?;
                    status
                }
            }
            _ => return Err(s3_error!(InvalidRequest, "unsupported resync operation")),
        };
        status
            .buckets
            .sort_by(|left, right| left.bucket.cmp(&right.bucket).then(left.target_arn.cmp(&right.target_arn)));
        let (limit, offset) = parse_site_resync_page(&query, &status)?;
        owned_json_response(StatusCode::OK, &site_resync_page(&status, limit, offset)?)
    }
}

pub struct SRStateEditHandler {}

#[async_trait::async_trait]
impl Operation for SRStateEditHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        reject_site_replicator_on_public_admin(&cred)?;
        let body: SRStateEditReq = read_site_replication_json(req, "", false).await?;
        update_site_replication_topology(move |state| {
            if state.pending_remove_v2.is_some() {
                return Err(s3_error!(InvalidRequest, "durable decommission is pending"));
            }
            if !state.remove_v2_receipts.is_empty() && body.peers.keys().any(|id| !state.peers.contains_key(id)) {
                return Err(s3_error!(PreconditionFailed, "removed deployments must rejoin through explicit site add"));
            }
            *state = apply_state_edit_req(std::mem::take(state), body);
            Ok(())
        })
        .await?;
        Ok(owned_empty_response(StatusCode::OK))
    }
}

pub struct SiteReplicationRepairHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationRepairHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        reject_site_replicator_on_public_admin(&cred)?;
        let state = load_site_replication_state().await?;
        if !state.enabled() || state.service_account_access_key.is_empty() {
            return Err(s3_error!(InvalidRequest, "site replication is not configured"));
        }
        let local_peer = current_local_peer(&req, &state);
        let body: SiteReplicationRepairRequest = read_site_replication_json(req, "", false).await?;
        let info = build_sr_info(&state, &local_peer).await?;
        let plan = build_site_replication_bootstrap_plan(&info).await?;
        let signing_key = current_token_signing_key().ok_or_else(|| {
            S3Error::with_message(S3ErrorCode::InternalError, "token signing key is not initialized".to_string())
        })?;
        let preflight_token = site_replication_repair_preflight_token(&state, &plan, signing_key.as_bytes())?;
        let sites = site_replication_repair_sites(&state, &local_peer, &plan, signing_key.as_bytes())?;

        if body.mode == SiteReplicationRepairMode::DryRun {
            if body.preflight_token.is_some() || body.operation_id.is_some() {
                return Err(s3_error!(InvalidRequest, "dry-run does not accept preflightToken or operationId"));
            }
            return owned_json_response(
                StatusCode::OK,
                &SiteReplicationRepairPreflight {
                    mode: "dry-run",
                    status: "planned",
                    preflight_token,
                    retry_events: state
                        .retry_queue
                        .iter()
                        .filter(|event| retry_event_replayed_by_bootstrap(event))
                        .count(),
                    sites,
                },
            );
        }

        let supplied_token = body
            .preflight_token
            .as_deref()
            .filter(|token| {
                token.len() == 43
                    && token
                        .bytes()
                        .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_'))
            })
            .ok_or_else(|| s3_error!(InvalidRequest, "execute requires a valid preflightToken"))?;
        let operation_id = match body.operation_id {
            Some(id) => Uuid::parse_str(&id)
                .map_err(|_| s3_error!(InvalidRequest, "operationId must be a UUID"))?
                .to_string(),
            None => Uuid::new_v4().to_string(),
        };
        let (status, headers, body) = execute_site_replication_repair(SiteReplicationRepairExecutionRequest {
            local_peer,
            preflight_token: supplied_token.to_string(),
            operation_id,
            signing_key,
        })
        .await?;
        Ok(AdminResponse::with_headers(status, body, headers))
    }
}

pub struct SiteReplicationRepairStatusHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationRepairStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        reject_site_replicator_on_public_admin(&cred)?;
        let operation_id = req
            .uri()
            .query()
            .and_then(|query| {
                form_urlencoded::parse(query.as_bytes())
                    .find_map(|(key, value)| (key == "operation-id").then(|| value.into_owned()))
            })
            .ok_or_else(|| s3_error!(InvalidRequest, "operation-id is required"))?;
        let operation_id = Uuid::parse_str(&operation_id)
            .map_err(|_| s3_error!(InvalidRequest, "operation-id must be a UUID"))?
            .to_string();
        let operation = read_site_replication_repair_state()
            .await?
            .operations
            .get(&operation_id)
            .cloned()
            .ok_or_else(|| s3_error!(InvalidRequest, "repair operation was not found"))?;
        owned_json_response(StatusCode::OK, &site_replication_repair_operation_response(&operation))
    }
}

/// Repairs a split-brained `site-replicator-0` service account.
///
/// When the internal service account is desynced (e.g. after a failed `rm` left stale state on
/// one peer), admin calls to that peer return 403. This handler recovers the cluster without a
/// full teardown:
///
/// 1. Generates a fresh service-account secret locally.
/// 2. Applies it to the local node and persists state.
/// 3. Pushes `peer/join` with the new credentials to every remote peer.
///    A peer whose secret is already correct accepts the update idempotently.
///    A peer whose secret was stale is repaired.
///
/// **Partial failure**: if one or more peers are unreachable the local node is still updated and
/// `status="Partial"` is returned with `err_detail` listing each failed endpoint and its error.
/// The call is **idempotent** — re-run it until `status="Success"` to repair all peers.
pub struct SRRotateServiceAccountHandler {}

#[async_trait::async_trait]
impl Operation for SRRotateServiceAccountHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
        reject_site_replicator_on_public_admin(&cred)?;
        // The lifecycle guard is what keeps the rotation's IAM writes and the
        // background service-account reconciler apart: the reconciler runs
        // its whole repair under a lifecycle try-acquire, and its
        // pending-rotation precheck is only sound if a rotation cannot start
        // mid-repair and race its own IAM write against the reconciler's
        // stale one. (The removed process mutex used to provide this
        // exclusion as a side effect.)
        let _lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers(), req.client_info());
        let rotation_parent = cred.access_key.clone();
        let (pending_rotation, local_peer, previous_access_key, require_confirmation) =
            update_site_replication_state_when_changed(move |state| {
                if !state.enabled() {
                    return Err(s3_error!(InvalidRequest, "site replication is not configured"));
                }
                if pending_endpoint_refresh(state).is_some() {
                    return Err(s3_error!(InvalidRequest, "endpoint target refresh is pending"));
                }
                if state.removal_pending() {
                    return Err(s3_error!(InvalidRequest, "site replication remove is pending"));
                }
                let local_peer = local_peer_at_endpoint(local_endpoint, state);
                let previous_access_key = state.service_account_access_key.clone();

                // Resuming a rotation another attempt already recorded must
                // not rewrite the state: the pending record is the contract
                // the peers were told about.
                if let Some(pending) = state.pending_rotation.clone() {
                    let strict = state.rotation_receipts.contains_key(&pending.id);
                    return Ok(StateCommit::Unchanged((pending, local_peer, previous_access_key, strict)));
                }

                let new_secret_key = rustfs_credentials::gen_secret_key(40)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("generate secret key failed: {e}")))?;
                state.service_account_access_key = SITE_REPLICATOR_SERVICE_ACCOUNT.to_string();
                state.service_account_parent = rotation_parent.clone();
                state.updated_at = Some(OffsetDateTime::now_utc());
                let pending = PendingRotation {
                    id: Uuid::new_v4().to_string(),
                    access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                    parent: rotation_parent,
                    new_secret_key,
                    secret_candidates: legacy_site_replicator_state_secret(state).into_iter().collect(),
                    peers: state.peers.clone(),
                    acked_deployment_ids: BTreeSet::new(),
                    updated_at: state.updated_at,
                };
                state.pending_rotation = Some(pending.clone());
                next_peer_edit_generation(state);
                Ok(StateCommit::Changed((pending, local_peer, previous_access_key, false)))
            })
            .await?;

        // Record the pre-rotation secret before drive_pending_rotation
        // overwrites the local one: the join push must still be able to sign
        // with the secret the peers hold, and the persisted candidate is also
        // what lets a later resume recover a rotation this attempt could not
        // finish. Push it into the local copy too — the persisted record alone
        // is invisible to the snapshot this call already holds.
        let mut pending_rotation = pending_rotation;
        if !previous_access_key.is_empty()
            && let Ok(previous_iam_secret) = site_replicator_service_account_secret(&previous_access_key).await
        {
            record_pending_rotation_secret_candidate(&pending_rotation.id, previous_iam_secret.clone()).await?;
            push_unique_secret_candidate(&mut pending_rotation.secret_candidates, previous_iam_secret);
        }

        let (mut peer_errors, complete) = drive_pending_rotation(&pending_rotation, &local_peer, require_confirmation).await?;
        if !complete && peer_errors.is_empty() {
            peer_errors.push("service account rotation is still pending".to_string());
        }

        owned_json_response(
            StatusCode::OK,
            &ReplicateEditStatus {
                success: complete && peer_errors.is_empty(),
                status: if complete && peer_errors.is_empty() {
                    "Success"
                } else {
                    "Partial"
                }
                .to_string(),
                err_detail: peer_errors.join("; "),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            },
        )
    }
}

#[cfg(test)]
#[path = "site_replication_tests.rs"]
mod tests;
