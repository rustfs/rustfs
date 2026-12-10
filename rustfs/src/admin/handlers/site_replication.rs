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
    current_deployment_id, current_iam_handle, current_object_store_handle, current_oidc_config_query, current_region,
    current_replication_pool_handle, current_replication_stats_handle, current_server_config, current_token_signing_key,
    object_store_from_envelope,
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
use http::Uri;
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
use rustfs_iam::store::object::ObjectStore;
use rustfs_iam::store::user_type_from_sr_wire;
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
    Policy,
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
use tokio::sync::Mutex;
use tracing::{debug, info, warn};
use url::Url;
use url::form_urlencoded;
use uuid::Uuid;

// The site-replication service subsystem (state, peer transport, retry queue,
// repair state machine, broadcast hooks) lives in `crate::site_replication`
// (backlog#1840); re-export it so existing `admin::handlers::site_replication`
// paths keep resolving while this file keeps only the HTTP handlers.
pub(crate) use crate::site_replication::*;

mod removal;
#[cfg(test)]
mod removal_tests;
use removal::{SiteRemovalV2CapabilitiesHandler, SiteRemovalV2Handler, SiteRemovalV2PeerHandler, resume_site_removal_v2};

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
const SITE_REPLICATION_PEER_JOIN_PATH: &str = "/rustfs/admin/v3/site-replication/peer/join";
const SITE_REPLICATION_PEER_EDIT_CAPABILITY_PATH: &str =
    "/rustfs/admin/v3/site-replication/peer/edit-capabilities?capability=endpoint-target-refresh";
const SITE_REPLICATION_PEER_TLS_CAPABILITY_PATH: &str =
    "/rustfs/admin/v3/site-replication/peer/edit-capabilities?capability=peer-tls-settings";
const SITE_REPLICATION_PEER_EDIT_REFRESH_PATH: &str = "/rustfs/admin/v3/site-replication/peer/edit?refresh-targets=true";
const SITE_REPLICATION_PEER_REMOVE_PATH: &str = "/rustfs/admin/v3/site-replication/peer/remove";
const SITE_REPLICATION_DEVNULL_PATH: &str = "/rustfs/admin/v3/site-replication/devnull";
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
async fn site_replicator_policy_is_current(policy: Option<&Policy>) -> bool {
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
    policy.is_allowed(&force_delete).await
        && policy.is_allowed(&generate_data_key).await
        && policy.is_allowed(&bypass_governance).await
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

struct SiteReplicationLifecycleGuard {
    _guard: tokio::sync::MutexGuard<'static, ()>,
}

impl SiteReplicationLifecycleGuard {
    /// Bounded acquire: a holder wedged on unreachable peers (each probe
    /// costs up to [`SITE_REPLICATION_PEER_REQUEST_TIMEOUT`]) must not hang
    /// every other lifecycle operation indefinitely, so waiters get a
    /// retryable 503 after [`SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT`].
    async fn acquire() -> S3Result<Self> {
        match tokio::time::timeout(SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT, SITE_REPLICATION_LIFECYCLE_LOCK.lock()).await {
            Ok(guard) => Ok(Self { _guard: guard }),
            Err(_) => Err(S3Error::with_message(
                S3ErrorCode::ServiceUnavailable,
                "another site replication lifecycle operation is in progress; retry later".to_string(),
            )),
        }
    }

    /// Non-blocking variant for background work that must never interleave with an
    /// add/remove/endpoint-refresh: those run in phases, and rebuilding rules between two of
    /// them would resurrect exactly what the operation just tore down. Skipping a round is
    /// free — the next tick picks it up.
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

    for (method, path, operation) in [
        (Method::PUT, "/v3/site-replication/add", AdminOperation(&SiteReplicationAddHandler {})),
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

async fn validate_site_replication_admin_request(
    req: &AdminRequest,
    action: AdminAction,
) -> S3Result<rustfs_credentials::Credentials> {
    authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)]).await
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
    let matches_current = !current_key.is_empty() && cred.access_key == current_key;
    let matches_pending = pending_key.is_some_and(|key| cred.access_key == key);
    if !matches_current && !matches_pending {
        return Err(s3_error!(
            AccessDenied,
            "site replication peer routes accept only the site replicator service account"
        ));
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
    local_peer_at_endpoint(site_replication_local_endpoint(req.uri(), req.headers()), state)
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

fn validate_add_sites(sites: &[PeerSite], local_peer: &PeerInfo) -> S3Result<()> {
    if sites.is_empty() {
        return Err(s3_error!(InvalidRequest, "at least one site is required"));
    }

    let mut seen = HashSet::new();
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

async fn local_add_preflight_info(
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    local_site: &PeerSite,
) -> S3Result<SiteReplicationAddPreflightInfo> {
    add_preflight_info_from_sr_info(local_site, build_sr_info(state, local_peer).await?, local_idp_settings())
}

async fn remote_add_preflight_info(site: &PeerSite) -> S3Result<SiteReplicationAddPreflightInfo> {
    let connection = PeerConnection::try_from(site)?;
    let client = site_replication_client_for(&connection).await?;
    let info_body = PeerAdminRequest::get(&connection, "/rustfs/admin/v3/site-replication/metainfo", &site.access_key)
        .with_client(&client)
        .send_get(&site.secret_key)
        .await?;
    let info: SRInfo = serde_json::from_slice(&info_body).map_err(|e| {
        S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            format!("invalid site replication metainfo from `{}`: {e}", site.endpoint),
        )
    })?;
    if info.deployment_id.is_empty() {
        // The peer will be tracked under a locally derived fallback ID
        // (deployment_id_for_endpoint) instead of its real deployment ID.
        warn!(
            event = EVENT_ADMIN_SITE_REPLICATION_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_SITE_REPLICATION,
            result = "peer_deployment_id_missing",
            peer_endpoint = %site.endpoint,
            "admin site replication state"
        );
    }

    let idp_body = PeerAdminRequest::get(&connection, "/rustfs/admin/v3/site-replication/peer/idp-settings", &site.access_key)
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
}

/// Preflight every site in an add request while the lifecycle lock is held.
/// Probes run concurrently (matching the other peer fan-outs in this file):
/// k unreachable sites cost roughly one peer request timeout, not k of them.
/// Results (and the first error, if any) are reported in request order.
async fn add_preflight_infos(
    sites: &[PeerSite],
    current_state: &SiteReplicationState,
    local_peer: &PeerInfo,
) -> S3Result<Vec<SiteReplicationAddPreflightInfo>> {
    futures::future::join_all(sites.iter().map(|site| async move {
        if same_identity_endpoint(&site.endpoint, &local_peer.endpoint) {
            local_add_preflight_info(current_state, local_peer, site).await
        } else {
            remote_add_preflight_info(site).await
        }
    }))
    .await
    .into_iter()
    .collect()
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
    for info in infos.iter().filter(|info| info.enabled) {
        if !info.peer_deployment_ids.is_empty() && info.peer_deployment_ids != requested {
            return Err(s3_error!(
                InvalidRequest,
                "site `{}` is already configured with a different site replication peer set",
                info.endpoint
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
    state.service_account_access_key = join_req.svc_acct_access_key;
    state.service_account_parent = join_req.svc_acct_parent;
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

async fn set_site_replicator_service_account_secret(parent_user: &str, secret_key: String) -> S3Result<String> {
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

async fn ensure_site_replicator_service_account(parent_user: &str, rotate_secret: bool) -> S3Result<(String, String)> {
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
async fn site_replicator_secret_from_bucket_targets(access_key: &str, state: &SiteReplicationState) -> Option<String> {
    let store = current_object_store_handle()?;
    let buckets = store.list_bucket(&BucketOptions::default()).await.ok()?;
    let mut recovered: Option<String> = None;

    for bucket in buckets {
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
}

/// Whether the parent recorded in site-replication state can actually back a service account.
///
/// Repairing against a parent that does not exist would produce an account no policy path can
/// resolve, so a missing parent means "leave the current binding alone and report it".
async fn site_replicator_parent_is_usable(parent: &str) -> bool {
    if rustfs_iam::is_root_access_key(parent) {
        return true;
    }
    match current_iam_handle() {
        Some(iam_sys) => iam_sys.get_user_info(parent).await.is_ok(),
        None => false,
    }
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
async fn reconcile_site_replicator_service_account() -> S3Result<()> {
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
}

/// Rebuild every replicated bucket's outbound rules and targets from the current peer set.
///
/// A bucket whose `site-repl-*` rule was overwritten by a peer's config points at this very
/// deployment and replicates nothing. Nothing else revisits an existing bucket — the rule
/// builders only run on bucket creation, peer bucket-ops and metadata pushes — so without a
/// pass here an upgraded site keeps the broken rules until someone recreates the bucket.
/// Reconciliation is a no-op write-wise when the rules already match.
async fn reconcile_site_replication_buckets() -> S3Result<()> {
    let Some(runtime) = runtime_site_replication_targets().await? else {
        return Ok(());
    };
    let Some(store) = current_object_store_handle() else {
        return Ok(());
    };
    let buckets = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;

    for bucket in buckets {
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

/// Repair drifted site-replication wiring: the service account first, since the bucket pass
/// signs its targets with that account's secret.
///
/// Registered into the infra-layer scheduler (`site_replication_reconcile`) rather than
/// called from it, so startup never has to reach up into this layer.
///
/// Gives up the whole round rather than racing a multi-phase operation. Two mechanisms are
/// needed: the lifecycle lock covers add and remove, while an endpoint refresh commits
/// bucket targets and peer state in separate steps *without* holding that lock
/// (`SiteReplicationEditHandler`), so a tick landing between them would rewrite the targets
/// from the stale endpoint. The pending marker in the persisted state closes that window.
/// Skipping costs nothing — the timer comes back.
async fn site_replication_reconcile_prerequisites_ready() -> bool {
    if current_iam_handle().is_none() || current_object_store_handle().is_none() {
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
}

fn reconcile_site_replication_retry_drain() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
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

fn reconcile_site_replication_wiring() -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + Send>> {
    Box::pin(async {
        // The scheduler starts before IAM and the object store are guaranteed ready (IAM
        // bootstrap may still be recovering), so an early tick returns quietly instead of
        // logging a failure for every reconciler.
        let Some(lifecycle) = SiteReplicationLifecycleGuard::try_acquire() else {
            return;
        };

        if !site_replication_reconcile_prerequisites_ready().await {
            return;
        }

        match load_site_replication_state().await {
            Ok(state) => {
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

async fn send_site_replication_bootstrap_plan(
    peer: &PeerInfo,
    service_account_access_key: &str,
    service_account_secret_key: &str,
    plan: &SiteReplicationBootstrapPlan,
) -> S3Result<()> {
    let transport = PeerTransport::for_runtime_peer(peer).await?;
    for item in &plan.iam_items {
        PeerAdminRequest::put(
            &transport.connection,
            "/rustfs/admin/v3/site-replication/peer/iam-item",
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
            "/rustfs/admin/v3/site-replication/peer/bucket-meta",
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
}

async fn bootstrap_existing_metadata_after_add(
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    service_account_secret_key: &str,
) -> SiteReplicationErrorSummary {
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
            send_site_replication_bootstrap_plan(peer, &state.service_account_access_key, service_account_secret_key, &plan).await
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
async fn peer_health_metric(endpoint: &str, reachable: bool) -> (i64, Option<OffsetDateTime>) {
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

async fn build_metrics_summary(
    local_peer: &PeerInfo,
    peers: &BTreeMap<String, PeerInfo>,
    reachable_peers: &HashSet<String>,
) -> SRMetricsSummary {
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
}

fn sr_metainfo_path(uri: &Uri) -> String {
    uri.query()
        .map(|query| format!("/rustfs/admin/v3/site-replication/metainfo?{query}"))
        .unwrap_or_else(|| "/rustfs/admin/v3/site-replication/metainfo".to_string())
}

async fn fetch_peer_sr_info(
    peer: &PeerInfo,
    state: &SiteReplicationState,
    service_account_secret_key: &str,
    uri: &Uri,
) -> S3Result<SRInfo> {
    if state.service_account_access_key.is_empty() || service_account_secret_key.is_empty() {
        return Err(s3_error!(InvalidRequest, "site replication service account is not configured"));
    }

    let body = PeerAdminRequest::get(&runtime_peer_connection(peer)?, &sr_metainfo_path(uri), &state.service_account_access_key)
        .send_get(service_account_secret_key)
        .await?;

    serde_json::from_slice(&body).map_err(|e| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("parse site replication metainfo from {} failed: {e}", peer.endpoint),
        )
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

async fn build_status_info(state: &SiteReplicationState, local_peer: &PeerInfo, uri: &Uri) -> S3Result<SRStatusInfo> {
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

fn endpoint_refresh_capability_supported(peer: &PeerInfo, status: StatusCode, body: &[u8]) -> S3Result<bool> {
    peer_capability_response_supported(peer, status, body)
}

async fn require_add_peer_tls_capability(sites: &[PeerSite], local_peer: &PeerInfo) -> S3Result<()> {
    if !add_peer_tls_capability_required(sites) {
        return Ok(());
    }

    let remote_sites = peer_tls_capability_probe_sites(sites)
        .into_iter()
        .filter(|site| !same_identity_endpoint(&site.endpoint, &local_peer.endpoint))
        .collect::<Vec<_>>();
    let probes = futures::future::join_all(remote_sites.iter().map(|site| async move {
        let connection = PeerConnection::try_from(*site)?;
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
}

async fn require_edit_peer_tls_capability(
    state: &SiteReplicationState,
    proposed: &PeerInfo,
    local_peer: &PeerInfo,
    access_key: &str,
    secret_key: &str,
) -> S3Result<()> {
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
}

async fn probe_proposed_peer_tls_transport(peer: &PeerInfo, access_key: &str, secret_key: &str) -> S3Result<()> {
    let connection = PeerConnection::try_from(peer)?;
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
}

fn endpoint_refresh_route_endpoints(target: &PeerInfo, pending: &PendingEndpointRefresh) -> S3Result<Vec<PeerConnection>> {
    let mut endpoints = Vec::new();
    let mut invalid = None;
    match runtime_peer_connection(target) {
        Ok(connection) => endpoints.push(connection),
        Err(err) => invalid = Some(err),
    }
    if target.deployment_id == pending.peer.deployment_id {
        match runtime_peer_connection(&pending.peer) {
            Ok(connection) if !endpoints.contains(&connection) => endpoints.push(connection),
            Ok(_) => {}
            Err(err) if invalid.is_none() => invalid = Some(err),
            Err(_) => {}
        }
    }
    if endpoints.is_empty() {
        return Err(invalid.unwrap_or_else(|| {
            S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("site replication peer `{}` has no usable endpoint", target.endpoint),
            )
        }));
    }
    Ok(endpoints)
}

async fn endpoint_refresh_route_transports(target: &PeerInfo, pending: &PendingEndpointRefresh) -> S3Result<Vec<PeerTransport>> {
    let mut transports = Vec::new();
    let mut first_error = None;
    for connection in endpoint_refresh_route_endpoints(target, pending)? {
        match site_replication_client_for(&connection).await {
            Ok(client) => transports.push(PeerTransport { connection, client }),
            Err(err) if first_error.is_none() => {
                first_error = Some(S3Error::with_message(
                    S3ErrorCode::InternalError,
                    format!("initialize persisted site replication peer `{}` transport failed: {err}", target.endpoint),
                ));
            }
            Err(_) => {}
        }
    }
    if transports.is_empty() {
        return Err(first_error.unwrap_or_else(|| {
            S3Error::with_message(
                S3ErrorCode::InternalError,
                format!("site replication peer `{}` has no usable transport", target.endpoint),
            )
        }));
    }
    Ok(transports)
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

async fn send_endpoint_refresh_admin_request<T: Serialize>(
    target: &PeerInfo,
    pending: &PendingEndpointRefresh,
    path: &str,
    access_key: &str,
    secret_key: &str,
    body: &T,
) -> S3Result<Vec<u8>> {
    let (status, response) = send_endpoint_refresh_admin_request_raw(target, pending, path, access_key, secret_key, body).await?;
    endpoint_refresh_response(target, status, response)
}

async fn send_endpoint_refresh_admin_request_with_transports<T: Serialize>(
    target: &PeerInfo,
    transports: &[PeerTransport],
    path: &str,
    access_key: &str,
    secret_key: &str,
    body: &T,
) -> S3Result<Vec<u8>> {
    let (status, response) =
        send_endpoint_refresh_admin_request_raw_with_transports(target, transports, path, access_key, secret_key, body).await?;
    endpoint_refresh_response(target, status, response)
}

fn endpoint_refresh_response(target: &PeerInfo, status: StatusCode, response: Vec<u8>) -> S3Result<Vec<u8>> {
    if status.is_success() {
        return Ok(response);
    }

    Err(S3Error::with_message(
        S3ErrorCode::InternalError,
        format!(
            "peer {} endpoint target refresh failed with {status}: {}",
            target.endpoint,
            String::from_utf8_lossy(&response)
        ),
    ))
}

async fn send_endpoint_refresh_admin_request_raw<T: Serialize>(
    target: &PeerInfo,
    pending: &PendingEndpointRefresh,
    path: &str,
    access_key: &str,
    secret_key: &str,
    body: &T,
) -> S3Result<(StatusCode, Vec<u8>)> {
    let transports = endpoint_refresh_route_transports(target, pending).await?;
    send_endpoint_refresh_admin_request_raw_with_transports(target, &transports, path, access_key, secret_key, body).await
}

async fn send_endpoint_refresh_admin_request_raw_with_transports<T: Serialize>(
    target: &PeerInfo,
    transports: &[PeerTransport],
    path: &str,
    access_key: &str,
    secret_key: &str,
    body: &T,
) -> S3Result<(StatusCode, Vec<u8>)> {
    let mut last_error = None;
    let mut last_response = None;
    for transport in transports {
        match PeerAdminRequest::put(&transport.connection, path, access_key)
            .with_client(&transport.client)
            .send_raw(secret_key, Some(body))
            .await
        {
            Ok((status, response))
                if matches!(status, StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED | StatusCode::GONE)
                    || status.is_server_error() =>
            {
                last_response = Some((status, response));
            }
            Ok(response) => return Ok(response),
            Err(err) => last_error = Some(err),
        }
    }

    if let Some(response) = last_response {
        return Ok(response);
    }
    Err(last_error.unwrap_or_else(|| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("peer {} endpoint target refresh failed", target.endpoint),
        )
    }))
}

async fn legacy_peer_bucket_names_with_transports(
    target: &PeerInfo,
    transports: &[PeerTransport],
    access_key: &str,
    secret_key: &str,
) -> S3Result<Vec<String>> {
    let mut last_error = None;
    for transport in transports {
        match PeerAdminRequest::get(
            &transport.connection,
            "/rustfs/admin/v3/site-replication/metainfo?buckets=true",
            access_key,
        )
        .with_client(&transport.client)
        .send_get(secret_key)
        .await
        {
            Ok(body) => return peer_bucket_names_from_metainfo(transport.connection.endpoint(), &body),
            Err(err) => last_error = Some(err),
        }
    }

    Err(last_error.unwrap_or_else(|| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("list site replication buckets on peer {} failed", target.endpoint),
        )
    }))
}

fn peer_bucket_names_from_metainfo(endpoint: &str, body: &[u8]) -> S3Result<Vec<String>> {
    let info: Value = serde_json::from_slice(body).map_err(|err| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("parse site replication metainfo from {endpoint} failed: {err}"),
        )
    })?;
    let Some(buckets) = info.get("buckets").or_else(|| info.get("Buckets")) else {
        return Ok(Vec::new());
    };
    let buckets = buckets.as_object().ok_or_else(|| {
        S3Error::with_message(
            S3ErrorCode::InternalError,
            format!("site replication metainfo from {endpoint} has invalid buckets"),
        )
    })?;
    Ok(buckets.keys().cloned().collect())
}

async fn refresh_legacy_peer_bucket_targets(
    target: &PeerInfo,
    pending: &PendingEndpointRefresh,
    access_key: &str,
    secret_key: &str,
) -> S3Result<()> {
    let transports = endpoint_refresh_route_transports(target, pending).await?;
    send_endpoint_refresh_admin_request_with_transports(
        target,
        &transports,
        SITE_REPLICATION_PEER_EDIT_PATH,
        access_key,
        secret_key,
        &pending.peer,
    )
    .await?;

    let buckets = legacy_peer_bucket_names_with_transports(target, &transports, access_key, secret_key).await?;
    let mut configure_operation = None;
    for bucket in &buckets {
        if let Some(operation) = configure_operation {
            let path = bootstrap_bucket_op_path(bucket, operation);
            send_endpoint_refresh_admin_request_with_transports(
                target,
                &transports,
                &path,
                access_key,
                secret_key,
                &serde_json::json!({}),
            )
            .await?;
            continue;
        }

        let minio_path = bootstrap_bucket_op_path(bucket, "ConfigureReplication");
        let (status, _) = send_endpoint_refresh_admin_request_raw_with_transports(
            target,
            &transports,
            &minio_path,
            access_key,
            secret_key,
            &serde_json::json!({}),
        )
        .await?;
        if status.is_success() {
            configure_operation = Some("ConfigureReplication");
            continue;
        }

        let rustfs_path = bootstrap_bucket_op_path(bucket, SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION);
        send_endpoint_refresh_admin_request_with_transports(
            target,
            &transports,
            &rustfs_path,
            access_key,
            secret_key,
            &serde_json::json!({}),
        )
        .await?;
        configure_operation = Some(SITE_REPLICATION_BUCKET_OP_CONFIGURE_REPLICATION);
    }

    Ok(())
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
        state.pending_endpoint_refresh = None;
        state.updated_at = Some(OffsetDateTime::now_utc());
        return state;
    }

    let names: HashSet<String> = req.site_names.into_iter().collect();
    if names.contains(&state.name) {
        state.peers.clear();
        state.resync_status.clear();
        state.retry_queue.clear();
        state.iam_deletion_replays.clear();
        state.iam_deletion_marks.clear();
        state.pending_endpoint_refresh = None;
        state.updated_at = Some(OffsetDateTime::now_utc());
        return state;
    }

    let removed_peers: Vec<(String, String)> = state
        .peers
        .iter()
        .filter(|(_, peer)| names.contains(&peer.name))
        .map(|(deployment_id, peer)| (deployment_id.clone(), peer.endpoint.clone()))
        .collect();
    for (deployment_id, _) in &removed_peers {
        state.peers.remove(deployment_id);
        state.resync_status.remove(deployment_id);
    }
    state.retry_queue.retain(|event| {
        !removed_peers
            .iter()
            .any(|(deployment_id, endpoint)| &event.peer_deployment_id == deployment_id || &event.peer_endpoint == endpoint)
    });
    state.iam_deletion_replays.retain(|record| {
        !removed_peers
            .iter()
            .any(|(deployment_id, endpoint)| &record.peer_deployment_id == deployment_id || &record.peer_endpoint == endpoint)
    });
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

async fn record_pending_rotation_secret_candidate(rotation_id: &str, secret: String) -> S3Result<()> {
    if secret.is_empty() {
        return Ok(());
    }

    let rotation_id = rotation_id.to_string();
    update_site_replication_state_when_changed(move |state| {
        let Some(pending) = state.pending_rotation.as_mut().filter(|pending| pending.id == rotation_id) else {
            return Ok(StateCommit::Unchanged(()));
        };
        push_unique_secret_candidate(&mut pending.secret_candidates, secret);
        Ok(StateCommit::Changed(()))
    })
    .await
}

async fn record_pending_remove_secret_candidate(remove_id: &str, secret: String) -> S3Result<()> {
    if secret.is_empty() {
        return Ok(());
    }

    let remove_id = remove_id.to_string();
    update_site_replication_state_when_changed(move |state| {
        let Some(pending) = state.pending_remove.as_mut().filter(|pending| pending.id == remove_id) else {
            return Ok(StateCommit::Unchanged(()));
        };
        push_unique_secret_candidate(&mut pending.secret_candidates, secret);
        Ok(StateCommit::Changed(()))
    })
    .await
}

async fn mark_pending_rotation_peer_acked(rotation_id: &str, deployment_id: &str) -> S3Result<()> {
    let rotation_id = rotation_id.to_string();
    let deployment_id = deployment_id.to_string();
    update_site_replication_state_when_changed(move |state| {
        let Some(pending) = state.pending_rotation.as_mut().filter(|pending| pending.id == rotation_id) else {
            return Ok(StateCommit::Unchanged(()));
        };
        pending.acked_deployment_ids.insert(deployment_id);
        Ok(StateCommit::Changed(()))
    })
    .await
}

async fn mark_pending_remove_peer_acked(remove_id: &str, deployment_id: &str) -> S3Result<()> {
    let remove_id = remove_id.to_string();
    let deployment_id = deployment_id.to_string();
    update_site_replication_state_when_changed(move |state| {
        let Some(pending) = state.pending_remove.as_mut().filter(|pending| pending.id == remove_id) else {
            return Ok(StateCommit::Unchanged(()));
        };
        pending.acked_deployment_ids.insert(deployment_id);
        Ok(StateCommit::Changed(()))
    })
    .await
}

async fn finalize_pending_rotation_if_complete(rotation_id: &str, local_peer: &PeerInfo) -> S3Result<bool> {
    let rotation_id = rotation_id.to_string();
    let local_peer = local_peer.clone();
    update_site_replication_state_when_changed(move |state| {
        let Some(pending) = state.pending_rotation.as_ref() else {
            return Ok(StateCommit::Unchanged(true));
        };
        if pending.id != rotation_id {
            return Ok(StateCommit::Unchanged(false));
        }
        if !pending_all_remote_peers_acked(&pending.peers, &local_peer, &pending.acked_deployment_ids) {
            return Ok(StateCommit::Unchanged(false));
        }

        state.pending_rotation = None;
        Ok(StateCommit::Changed(true))
    })
    .await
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
async fn drive_pending_rotation(pending: &PendingRotation, local_peer: &PeerInfo) -> S3Result<(Vec<String>, bool)> {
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
        let rotation_error =
            match PeerAdminRequest::put(&runtime_peer_connection(peer)?, SITE_REPLICATION_PEER_JOIN_PATH, &pending.access_key)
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
                    // Unparseable bodies keep the pre-existing behaviour: the
                    // transport succeeded, and MinIO peers answer with an empty
                    // body this helper already tolerates.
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
}

/// The reconcile tick's half of [`drive_pending_rotation`]: resume the rotation
/// this site could not finish, and report the outcome. Runs under the tick's
/// lifecycle guard, which is what keeps it from racing an operator re-running
/// the rotation (that handler takes the same guard).
async fn resume_pending_rotation(state: &SiteReplicationState, pending: &PendingRotation) {
    let local_peer = current_local_runtime_peer(state);
    match drive_pending_rotation(pending, &local_peer).await {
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
}

async fn mark_pending_endpoint_refresh_peer_acked(refresh_id: &str, deployment_id: &str) -> S3Result<()> {
    let refresh_id = refresh_id.to_string();
    let deployment_id = deployment_id.to_string();
    update_site_replication_state_when_changed(move |state| {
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
}

async fn finalize_pending_endpoint_refresh_if_complete(refresh_id: &str, service_account_secret_key: &str) -> S3Result<bool> {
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
    update_site_replication_state_when_changed(move |state| {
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
}

async fn drive_pending_endpoint_refresh(
    state: &SiteReplicationState,
    pending: &PendingEndpointRefresh,
) -> S3Result<(Vec<String>, bool)> {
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
            if endpoint_refresh_capability_supported(target, status, &body)? {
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
            } else {
                refresh_legacy_peer_bucket_targets(
                    target,
                    pending,
                    &state.service_account_access_key,
                    &service_account_secret_key,
                )
                .await
            }
        }
        .await;

        match refreshed {
            Ok(()) => mark_pending_endpoint_refresh_peer_acked(&pending.id, &target.deployment_id).await?,
            Err(err) => peer_errors.push(summarize_peer_error_detail(&format!("{}: {err}", target.endpoint))),
        }
    }

    let complete = finalize_pending_endpoint_refresh_if_complete(&pending.id, &service_account_secret_key).await?;
    Ok((peer_errors, complete))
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

async fn resume_pending_endpoint_refresh(state: &SiteReplicationState, pending: &PendingEndpointRefresh) {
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
}

async fn pending_remove_ready_to_finalize(remove_id: &str, local_peer: &PeerInfo) -> S3Result<Option<PendingRemove>> {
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
}

async fn clear_pending_remove(remove_id: &str) -> S3Result<()> {
    let remove_id = remove_id.to_string();
    update_site_replication_state_when_changed(move |state| {
        if state.pending_remove.as_ref().is_none_or(|pending| pending.id != remove_id) {
            return Ok(StateCommit::Unchanged(()));
        }
        state.pending_remove = None;
        Ok(StateCommit::Changed(()))
    })
    .await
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
async fn drive_pending_remove(pending_remove: &PendingRemove, local_peer: &PeerInfo) -> S3Result<(Vec<String>, bool)> {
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
        for peer in
            pending_peers_awaiting_notification(&pending_remove.original_peers, local_peer, &pending_remove.acked_deployment_ids)
        {
            let remove_path = format!(
                "{SITE_REPLICATION_PEER_REMOVE_PATH}?remove-id={}&remove-at={}",
                pending_remove.id,
                pending_remove
                    .updated_at
                    .map(|stamp| stamp.unix_timestamp_nanos())
                    .unwrap_or_default()
            );
            if let Err(err) =
                PeerAdminRequest::put(&runtime_peer_connection(peer)?, &remove_path, &pending_remove.service_account_access_key)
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
}

/// The reconcile tick's half of [`drive_pending_remove`]: resume the removal
/// this site could not finish, and report the outcome. Runs under the tick's
/// lifecycle guard, which is what keeps it from racing an operator re-running
/// `replicate remove` (that handler takes the same guard).
async fn resume_pending_remove(state: &SiteReplicationState, pending_remove: &PendingRemove) {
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

    status.updated_at = Some(now);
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
        status.completed_at = Some(now);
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

async fn ensure_site_replication_bucket_targets(bucket: &str) -> S3Result<()> {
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

async fn ensure_site_replication_bucket_setup(bucket: &str) -> S3Result<bool> {
    let Some(runtime) = runtime_site_replication_targets().await? else {
        return Ok(false);
    };
    let expected_incarnation_id = metadata_sys::capture_bucket_metadata_incarnation(bucket)
        .await
        .map_err(ApiError::from)?;
    ensure_site_replication_bucket_setup_with_runtime_for_incarnation(bucket, &runtime, expected_incarnation_id).await?;
    Ok(true)
}

async fn ensure_site_replication_bucket_setup_for_incarnation(bucket: &str, incarnation_id: Uuid) -> S3Result<bool> {
    let Some(runtime) = runtime_site_replication_targets().await? else {
        return Ok(false);
    };
    ensure_site_replication_bucket_setup_with_runtime_for_incarnation(bucket, &runtime, incarnation_id).await?;
    Ok(true)
}

async fn cleanup_removed_site_replication_bucket(bucket: &str, removed_deployment_ids: &HashSet<String>) -> S3Result<usize> {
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
    let (mut targets, removed_targets) =
        prune_removed_site_replication_bucket_targets(original_targets.clone(), bucket, removed_deployment_ids, &removed_arns);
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
}

async fn cleanup_removed_site_replication_buckets(removed_deployment_ids: &HashSet<String>) -> S3Result<usize> {
    if removed_deployment_ids.is_empty() {
        return Ok(0);
    }

    let store =
        current_object_store_handle().ok_or_else(|| s3_error!(InternalError, "object store is unavailable during cleanup"))?;
    let buckets = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;
    let mut removed = 0usize;

    for bucket in buckets {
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
}

pub async fn site_replication_peer_deployment_id_for_endpoint(endpoint: &str) -> Option<String> {
    let state = load_site_replication_state().await.ok()?;
    peer_deployment_id_for_endpoint(&state, endpoint)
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
async fn probe_reverse_peer_reachability(state: &SiteReplicationState, local_peer: &PeerInfo) -> SiteReplicationErrorSummary {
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
        let connection = match runtime_peer_connection(peer) {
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

/// The probe must target devnull with a method the admin router actually
/// registers for it — a mismatched method makes every probe fail and turns
/// the "not reachable" warning into permanent noise.
pub(crate) fn devnull_probe_request<'a>(connection: &'a PeerConnection, access_key: &'a str) -> PeerAdminRequest<'a> {
    PeerAdminRequest::post(connection, SITE_REPLICATION_DEVNULL_PATH, access_key)
}

async fn backfill_existing_buckets_after_add(
    state: &SiteReplicationState,
    local_peer: &PeerInfo,
    bootstrap_token: Option<&str>,
) -> SiteReplicationErrorSummary {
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
}

async fn refresh_bucket_targets_after_service_account_rotation() {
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
}

async fn refresh_bucket_targets_after_endpoint_edit(pending_id: &str, service_account_secret_key: &str) -> S3Result<()> {
    let store = current_object_store_handle()
        .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "object store is not initialized".to_string()))?;
    let buckets = store.list_bucket(&BucketOptions::default()).await.map_err(ApiError::from)?;

    // Every bucket already rewritten in this pass carries the edited peer's
    // target. A remove accepted mid-pass must undo all of them, not just the
    // one in flight: the remove's own cleanup may have already walked past a
    // bucket this loop wrote afterwards.
    let mut rewritten = Vec::new();
    for bucket in buckets {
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
}

async fn site_bucket_resync_manifest_entry(bucket: &str, peer: &PeerInfo, now: OffsetDateTime) -> ResyncBucketStatus {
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
async fn site_bucket_resync_persisted_wiring(
    bucket: &str,
) -> Result<(PersistedReplicationConfiguration, BucketTargets), StorageError> {
    let metadata = metadata_sys::get_config_from_disk(bucket).await?;
    let config = metadata.replication_config.ok_or(StorageError::ConfigNotFound)?;
    Ok((config, metadata.bucket_target_config.unwrap_or_default()))
}

async fn start_site_bucket_resync(bucket: &str, target_arn: &str, resync_id: &str) -> ResyncBucketStatus {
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
}

async fn cancel_site_bucket_resync(bucket: &str, target_arn: &str, resync_id: &str) -> ResyncBucketStatus {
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
}

async fn refresh_site_resync_status(mut status: SRResyncOpStatus, peer: &PeerInfo) -> SRResyncOpStatus {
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
                        bucket.err_detail = "recorded resync operation was superseded by a terminal bucket resync".to_string();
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
}

async fn persist_site_resync_status(peer_id: &str, status: &SRResyncOpStatus) -> S3Result<()> {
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

async fn persist_new_site_resync_status(peer_id: &str, status: &SRResyncOpStatus) -> S3Result<()> {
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

async fn apply_bucket_meta_item(item: SRBucketMeta) -> S3Result<()> {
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
    let merged_replication_config =
        if item.r#type == "replication-config" {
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
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("invalid local lifecycle config: {e}")))?,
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
            Some(config) => Some(
                serialize(&config)
                    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("serialize lifecycle failed: {e}")))?,
            ),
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
            .map(|policy| serde_json::to_vec(&policy))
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
                if quota.uses_durable_reservations() {
                    let proof = crate::admin::storage_api::acquire_cross_pool_fence_fleet_proof().ok_or_else(|| {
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
                            metadata_sys::update_quota_if_incarnation(&item.bucket, data, expected_incarnation_id, &proof).await
                        }
                    }
                    .map_err(ApiError::from)?;
                } else {
                    write_replicated_bucket_config(&item.bucket, config_file, data, expected_incarnation_id, source_updated_at)
                        .await?;
                }
            } else {
                if let Some(guard) = lifecycle_guard.as_ref() {
                    metadata_sys::update_under_transaction_lock(guard, &item.bucket, config_file, data)
                        .await
                        .map_err(ApiError::from)?;
                } else {
                    write_replicated_bucket_config(&item.bucket, config_file, data, expected_incarnation_id, source_updated_at)
                        .await?;
                }
            }
        } else {
            if let Some(guard) = lifecycle_guard.as_ref() {
                metadata_sys::delete_under_transaction_lock(guard, &item.bucket, config_file)
                    .await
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
}

/// Write one replicated bucket config, stamped with the item's source
/// `updated_at` when it carries one and with the local clock otherwise
/// (backlog#2292; see [`apply_bucket_meta_item`]).
async fn write_replicated_bucket_config(
    bucket: &str,
    config_file: &str,
    data: Vec<u8>,
    expected_incarnation_id: Uuid,
    source_updated_at: Option<OffsetDateTime>,
) -> S3Result<()> {
    match source_updated_at {
        Some(source_updated_at) => {
            metadata_sys::update_if_incarnation_at(bucket, config_file, data, expected_incarnation_id, source_updated_at).await
        }
        None => metadata_sys::update_if_incarnation(bucket, config_file, data, expected_incarnation_id).await,
    }
    .map_err(ApiError::from)?;
    Ok(())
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
        return Ok(Some(ReplicatedServiceAccountPolicy {
            policy: create.session_policy.as_str().and_then(|raw| serde_json::from_str(raw).ok()),
            is_envelope: false,
        }));
    };
    if envelope.version != SERVICE_ACCOUNT_ENVELOPE_VERSION || !create.claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM) {
        return Err(s3_error!(InvalidRequest, "invalid service account replication envelope"));
    }

    if incoming_updated_at.is_none() {
        return Err(s3_error!(InvalidRequest, "service account replication envelope has no revision"));
    }
    let policy: Policy = serde_json::from_str(
        create
            .session_policy
            .as_str()
            .ok_or_else(|| s3_error!(InvalidRequest, "service account replication envelope has no session policy"))?,
    )
    .map_err(|err| s3_error!(InvalidRequest, "invalid replicated service account session policy: {}", err))?;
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

async fn apply_iam_item(item: SRIAMItem) -> S3Result<()> {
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
        let incoming_updated_at = item.updated_at;
        let deletion_mark_entities = iam_item_deletion_mark_entities(&item);
        let verdict = match item.r#type.as_str() {
            "policy" => apply_iam_policy_item(&iam_sys, &state, &item.name, item.policy, incoming_updated_at).await?,
            "policy-mapping" => apply_iam_policy_mapping_item(&iam_sys, &state, item.policy_mapping, incoming_updated_at).await?,
            "group-info" => apply_iam_group_info_item(&iam_sys, &state, item.group_info, incoming_updated_at).await?,
            "iam-user" => apply_iam_user_item(&iam_sys, &state, item.iam_user, incoming_updated_at).await?,
            "service-account" => {
                apply_iam_service_account_item(&iam_sys, &state, item.svc_acc_change, incoming_updated_at).await?
            }
            _ => unreachable!("unsupported IAM item types are rejected before the transaction"),
        };
        let changed = verdict == IamItemVerdict::Apply
            && incoming_updated_at
                .filter(|_| !deletion_mark_entities.is_empty())
                .is_some_and(|deleted_at| record_iam_deletion_marks(&mut state, &deletion_mark_entities, deleted_at));
        Ok(((), changed.then_some(state)))
    })
    .await
}

/// The stamp a replicated write persists on the record: the item's source
/// `updated_at`, or the local clock for an item from a peer that predates
/// timestamps (those keep last-writer-wins, see [`judge_iam_item_staleness`]).
fn replicated_write_stamp(incoming_updated_at: Option<OffsetDateTime>) -> OffsetDateTime {
    incoming_updated_at.unwrap_or_else(OffsetDateTime::now_utc)
}

async fn apply_iam_policy_item(
    iam_sys: &IamSys<ObjectStore>,
    marks: &SiteReplicationState,
    name: &str,
    policy: Option<Value>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> S3Result<IamItemVerdict> {
    // Judge the item against the local document's own timestamp — the source
    // time of the edit that wrote it — so a delayed older body (or delete)
    // cannot overwrite a newer edit; once the document is deleted, its
    // deletion mark stands in for it (backlog#2291).
    let local_updated_at = match iam_sys.get_policy_doc(name).await {
        Ok(doc) => Some(doc.update_date.unwrap_or(OffsetDateTime::UNIX_EPOCH)),
        Err(err) if rustfs_iam::error::is_err_no_such_policy(&err) => {
            iam_deletion_mark(marks, &[iam_policy_deletion_mark_entity(name)])
        }
        Err(err) => return Err(ApiError::from(err).into()),
    };
    if judge_iam_item_staleness(local_updated_at, incoming_updated_at) == IamItemVerdict::SkipStale {
        return Ok(IamItemVerdict::SkipStale);
    }
    if let Some(policy) = policy {
        let policy: Policy =
            serde_json::from_value(policy).map_err(|e| s3_error!(InvalidRequest, "invalid policy body: {}", e))?;
        iam_sys
            .set_policy_at(name, policy, replicated_write_stamp(incoming_updated_at))
            .await
            .map_err(ApiError::from)?;
    } else {
        // Idempotent delete: the retry drain replays recorded deletions, and
        // an entity already absent here IS the converged outcome — erroring
        // would wedge the replay forever (backlog#2071).
        match iam_sys.delete_policy(name, true).await {
            Ok(()) => {}
            Err(err) if rustfs_iam::error::is_err_no_such_policy(&err) => {}
            Err(err) => return Err(ApiError::from(err).into()),
        }
    }
    Ok(IamItemVerdict::Apply)
}

async fn apply_iam_policy_mapping_item(
    iam_sys: &IamSys<ObjectStore>,
    marks: &SiteReplicationState,
    policy_mapping: Option<SRPolicyMapping>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> S3Result<IamItemVerdict> {
    let Some(mapping) = policy_mapping else {
        return Err(s3_error!(InvalidRequest, "policyMapping is required"));
    };
    let user_type = user_type_from_sr_wire(mapping.user_type).ok_or_else(|| s3_error!(InvalidRequest, "invalid userType"))?;
    // Judge the item against the stored mapping's timestamp so a delayed older
    // attach (or an older detach, `policy == ""`) cannot overwrite a newer one
    // (backlog#2291). A detach removes the mapping outright, so once it is
    // gone the detach's deletion mark stands in for the record.
    let local_updated_at = match iam_sys
        .get_mapped_policy_record(&mapping.user_or_group, user_type, mapping.is_group)
        .await
    {
        Some(record) => Some(record.update_at),
        None => iam_deletion_mark(
            marks,
            &[iam_policy_mapping_deletion_mark_entity(
                &mapping.user_or_group,
                mapping.user_type,
                mapping.is_group,
            )],
        ),
    };
    if judge_iam_item_staleness(local_updated_at, incoming_updated_at) == IamItemVerdict::SkipStale {
        return Ok(IamItemVerdict::SkipStale);
    }
    iam_sys
        .policy_db_set_at(
            &mapping.user_or_group,
            user_type,
            mapping.is_group,
            &mapping.policy,
            replicated_write_stamp(incoming_updated_at),
        )
        .await
        .map_err(ApiError::from)?;
    Ok(IamItemVerdict::Apply)
}

async fn apply_iam_group_info_item(
    iam_sys: &IamSys<ObjectStore>,
    marks: &SiteReplicationState,
    group_info: Option<SRGroupInfo>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> S3Result<IamItemVerdict> {
    let Some(group_info) = group_info else {
        return Err(s3_error!(InvalidRequest, "groupInfo is required"));
    };
    let update = group_info.update_req;
    // The record is the group itself: its own timestamp moves on every
    // membership or status change, so a delayed older add cannot re-add a
    // member a newer removal took out, and a delayed older removal (or group
    // delete) cannot undo a newer add (backlog#2291). Once the group is gone
    // the marks of its deletion and of its members' removals stand in for it,
    // so a stale add cannot re-create it or re-add a removed member.
    let local_updated_at = match iam_sys.get_group_info(&update.group).await {
        Some(group) => Some(group.update_at.unwrap_or(OffsetDateTime::UNIX_EPOCH)),
        None => {
            let entities: Vec<String> = std::iter::once(iam_group_deletion_mark_entity(&update.group))
                .chain(
                    update
                        .members
                        .iter()
                        .map(|member| iam_group_member_deletion_mark_entity(&update.group, member)),
                )
                .collect();
            iam_deletion_mark(marks, &entities)
        }
    };
    if judge_iam_item_staleness(local_updated_at, incoming_updated_at) == IamItemVerdict::SkipStale {
        return Ok(IamItemVerdict::SkipStale);
    }
    let stamp = replicated_write_stamp(incoming_updated_at);
    if !group_info_requires_upsert(&update) {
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
        match iam_sys.remove_users_from_group_at(&update.group, members, stamp).await {
            Ok(_) => {}
            Err(err) if rustfs_iam::error::is_err_no_such_group(&err) => {}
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
    let status_is_explicit = update.members.is_empty() || matches!(update.status, GroupStatus::Disabled);
    iam_sys
        .add_users_to_group_at(&update.group, update.members, stamp)
        .await
        .map_err(ApiError::from)?;
    if status_is_explicit {
        iam_sys
            .set_group_status_at(&update.group, matches!(update.status, GroupStatus::Enabled), stamp)
            .await
            .map_err(ApiError::from)?;
    }
    Ok(IamItemVerdict::Apply)
}

async fn apply_iam_sts_account_item(iam_sys: &IamSys<ObjectStore>, sts_credential: Option<SRSTSCredential>) -> S3Result<()> {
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
    iam_sys
        .set_temp_user(&sts_credential.access_key, &cred, compatibility_policy)
        .await
        .map_err(ApiError::from)?;
    Ok(())
}

async fn apply_iam_user_item(
    iam_sys: &IamSys<ObjectStore>,
    marks: &SiteReplicationState,
    iam_user: Option<SRIAMUser>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> S3Result<IamItemVerdict> {
    let Some(user) = iam_user else {
        return Err(s3_error!(InvalidRequest, "iamUser is required"));
    };
    // Once the identity is deleted, its deletion mark stands in for the
    // record so a stale re-create cannot resurrect it (backlog#2291).
    let local_updated_at = match iam_sys.get_user(&user.access_key).await {
        Some(local) => Some(local.update_at.unwrap_or(OffsetDateTime::UNIX_EPOCH)),
        None => iam_deletion_mark(marks, &[iam_user_deletion_mark_entity(&user.access_key)]),
    };
    if judge_iam_item_staleness(local_updated_at, incoming_updated_at) == IamItemVerdict::SkipStale {
        return Ok(IamItemVerdict::SkipStale);
    }
    let stamp = replicated_write_stamp(incoming_updated_at);
    if user.is_delete_req {
        iam_sys.delete_user(&user.access_key, true).await.map_err(ApiError::from)?;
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
}

async fn apply_iam_service_account_item(
    iam_sys: &IamSys<ObjectStore>,
    marks: &SiteReplicationState,
    svc_acc_change: Option<SRSvcAccChange>,
    incoming_updated_at: Option<OffsetDateTime>,
) -> S3Result<IamItemVerdict> {
    let Some(change) = svc_acc_change else {
        return Err(s3_error!(InvalidRequest, "serviceAccountChange is required"));
    };
    let envelope = change.oidc_service_account_envelope;
    let stamp = replicated_write_stamp(incoming_updated_at);
    if let Some(create) = change.create {
        // Like the user path: with the account already deleted here, the
        // recorded deletion mark is the timestamp a stale create/update
        // (a snapshot or a delayed delivery) has to beat (backlog#2291).
        let local_updated_at = match iam_sys.get_user(&create.access_key).await {
            Some(local) => Some(local.update_at.unwrap_or(OffsetDateTime::UNIX_EPOCH)),
            None if create.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT => None,
            None => iam_deletion_mark(marks, &[format!("svc-acc:{}", create.access_key)]),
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
                    .update_service_account_at(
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
            update.session_policy.as_str().and_then(|raw| serde_json::from_str(raw).ok())
        };
        iam_sys
            .update_service_account_at(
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
        iam_sys
            .delete_service_account(&delete.access_key, true)
            .await
            .map_err(ApiError::from)?;
        return Ok(IamItemVerdict::Apply);
    }

    Err(s3_error!(InvalidRequest, "serviceAccountChange is empty"))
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
        pending_remove: _,
        pending_remove_v2: _,
        remove_v2_receipts: _,
        removal_v2_fence: _,
        pending_endpoint_refresh: _,
        retry_queue: _,
        iam_deletion_replays: _,
        sync_state_initialized,
        edit_generation: _,
        applied_edit_generations: _,
        iam_deletion_marks: _,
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
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers());
        let lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
        let mut sites: Vec<PeerSite> = read_site_replication_json(req, &cred.secret_key, true).await?;
        let admin_access_key = cred.access_key.clone();
        let admission_store = current_object_store_handle()
            .ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()))?;
        let list_store = admission_store.clone();
        let lifecycle_store = admission_store.clone();
        let (state, edit_generation, local_peer, service_account_secret_key, mut initial_sync_errors, _add_guard) =
            with_config_object_write_lock(lifecycle_store, SITE_REMOVE_V2_ADMISSION_LOCK.to_string(), move |_guard| async move {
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
                let local_peer = local_peer_at_endpoint(local_endpoint, &current_state);
                // The web console's "Set Up Site Replication" omits the local deployment from the payload;
                // inject it so the add preflight (which requires the local deployment) succeeds. No-op for `mc`.
                ensure_local_site_present(&mut sites, &local_peer);
                validate_add_sites(&sites, &local_peer)?;
                let preflight_infos = add_preflight_infos(&sites, &current_state, &local_peer).await?;
                validate_add_preflight_topology(&preflight_infos, &local_peer)?;
                let expected_updated_at = current_state.updated_at;
                require_add_peer_tls_capability(&sites, &local_peer).await?;
                // Early exit on a state that moved under the preflight probes, BEFORE
                // the IAM write and the join fan-out change anything remote. Advisory
                // only — the binding check is the CAS inside the commit — but it fences
                // the common race off the side-effect path and refreshes the merge
                // base so the CAS window is only the join round trips.
                let latest_state = load_site_replication_state().await?;
                ensure_edit_precondition(&latest_state, expected_updated_at, None, "add preflight")?;
                let current_state = latest_state;
                let (service_account_access_key, service_account_secret_key) =
                    ensure_site_replicator_service_account(&admin_access_key, false).await?;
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
                let peer_join_path = with_site_replication_bootstrap_token(
                    SITE_REPLICATION_PEER_JOIN_PATH,
                    &add_in_progress_guard.token.to_string(),
                );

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
                        let connection = PeerConnection::try_from(site)?;
                        let body = PeerAdminRequest::put(&connection, path, &site.access_key)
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
                    .collect::<HashSet<_>>();
                ensure_add_bucket_set_matches_preflight(&expected_buckets, &present)?;
                let (state, edit_generation) = update_site_replication_state(move |state| {
                    if state.updated_at != expected_updated_at || pending_endpoint_refresh(state).is_some() || state.pending_remove_v2.is_some() {
                        return Err(s3_error!(
                            InvalidRequest,
                            "site replication state changed during peer join; the peers may already be joined — re-run replicate add"
                        ));
                    }
                    adopt_add_commit_state(state, next_state);
                    let edit_generation = next_peer_edit_generation(state);
                    Ok((state.clone(), edit_generation))
                })
                .await?;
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
            }).await.map_err(|err| S3Error::from(ApiError::from(err)))??;

        // The finalize fan-out delivers peer-edit payloads, so it carries the
        // generation allocated in the commit above: the receiving site orders
        // it against any edit that follows instead of applying whichever
        // delivery happens to arrive last. It runs outside the transaction —
        // holding the state-object lock across peer traffic would block every
        // node of this site, including this add's own retry bookkeeping.
        let local_deployment_id = current_deployment_id();
        let finalize_edit_path = peer_edit_path_with_fence(local_deployment_id.as_deref(), edit_generation);
        for target in state.peers.values() {
            if target.deployment_id == local_peer.deployment_id || same_identity_endpoint(&target.endpoint, &local_peer.endpoint)
            {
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
                if let Err(err) =
                    PeerAdminRequest::put(&transport.connection, &finalize_edit_path, &state.service_account_access_key)
                        .with_client(&transport.client)
                        .send(&service_account_secret_key, peer)
                        .await
                {
                    initial_sync_errors
                        .push(format!("{}: finalize sync state for {} failed: {err}", target.endpoint, peer.endpoint));
                }
            }
        }

        initial_sync_errors.extend(bootstrap_existing_metadata_after_add(&state, &local_peer, &service_account_secret_key).await);

        // Fix 1: back-fill pre-existing buckets so objects created before `replicate add`
        // are not silently left out of replication. Per-bucket failures are surfaced in the add
        // response below (BUG2) rather than swallowed; they do not abort the overall add.
        initial_sync_errors.extend(backfill_existing_buckets_after_add(&state, &local_peer, None).await);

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
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers());
        let remove_req: SRRemoveReq = read_site_replication_json(req, "", false).await?;
        let admission_store =
            current_object_store_handle().ok_or_else(|| s3_error!(InternalError, "object store is unavailable"))?;
        let (pending_remove, local_peer) =
            with_config_object_write_lock(admission_store, SITE_REMOVE_V2_ADMISSION_LOCK.to_string(), move |_guard| async move {
                let _bucket_op_guard = SITE_REPLICATION_BUCKET_OP_LOCK.write().await;
                update_site_replication_state_when_changed(move |state| {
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

pub struct SiteReplicationMetaInfoHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationMetaInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationInfoAction).await?;
        let state = load_site_replication_state().await?;
        let local_peer = current_local_peer(&req, &state);
        let opts = sr_status_options(req.uri());
        let info = filter_sr_info(build_sr_info(&state, &local_peer).await?, &opts);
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

/// `POST /v3/site-replication/devnull` — peer link-check upload drain.
/// MinIO streams multi-megabyte probe bodies here during site netperf link
/// checks and expects an unbounded discard (its handler copies to io.Discard);
/// buffering through the 1MB admin body cap turned any larger probe into a
/// 400 and a false link failure. Stream and discard instead — no size cap.
async fn drain_site_replication_devnull(mut input: Body) -> S3Result<()> {
    while let Some(frame) = input.frame().await {
        frame.map_err(|e| s3_error!(InvalidRequest, "failed to read devnull stream: {}", e))?;
    }
    Ok(())
}

pub struct SiteReplicationDevNullHandler {}

#[async_trait::async_trait]
impl Operation for SiteReplicationDevNullHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;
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
        let endpoint = request_endpoint(req.uri(), req.headers());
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
async fn admit_peer_join<F, Fut>(
    local_endpoint: String,
    join_req: SRPeerJoinReq,
    defer_sync_state_enable: bool,
    apply_iam: F,
) -> S3Result<PeerJoinOutcome>
where
    F: FnOnce(SRPeerJoinReq) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<()>> + Send + 'static,
{
    let _lifecycle_guard = SiteReplicationLifecycleGuard::acquire().await?;
    admit_peer_join_across_nodes(local_endpoint, join_req, defer_sync_state_enable, apply_iam).await
}

/// [`admit_peer_join`] minus the process-local lifecycle guard: the
/// distributed admission lock plus the fenced sequence under it. This is
/// exactly what a second node of this site runs concurrently — the lifecycle
/// guard cannot reach it — so the separate-nodes regression test drives this
/// function directly, and removing the admission lock breaks it.
async fn admit_peer_join_across_nodes<F, Fut>(
    local_endpoint: String,
    join_req: SRPeerJoinReq,
    defer_sync_state_enable: bool,
    apply_iam: F,
) -> S3Result<PeerJoinOutcome>
where
    F: FnOnce(SRPeerJoinReq) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = S3Result<()>> + Send + 'static,
{
    let store =
        current_object_store_handle().ok_or_else(|| S3Error::with_message(S3ErrorCode::InternalError, "Not init".to_string()))?;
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

            apply_iam(join_req.clone()).await?;

            let incoming_updated_at = join_req.updated_at;
            update_site_replication_state_when_changed(move |state| {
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
    .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, format!("lock site replication join admission failed: {e}")))?
}

/// Upsert the replication service account a peer join carries. No-op when the
/// join brings no credentials.
async fn apply_peer_join_service_account(join_req: SRPeerJoinReq) -> S3Result<()> {
    if join_req.svc_acct_access_key.is_empty() || join_req.svc_acct_secret_key.is_empty() {
        return Ok(());
    }
    let Some(iam_sys) = current_iam_handle() else {
        return Err(s3_error!(InvalidRequest, "iam not init"));
    };

    if iam_sys.get_service_account(&join_req.svc_acct_access_key).await.is_ok() {
        iam_sys
            .update_service_account(
                &join_req.svc_acct_access_key,
                UpdateServiceAccountOpts {
                    session_policy: if join_req.svc_acct_access_key == SITE_REPLICATOR_SERVICE_ACCOUNT {
                        Some(site_replicator_service_account_policy()?)
                    } else {
                        None
                    },
                    secret_key: Some(join_req.svc_acct_secret_key.clone()),
                    name: None,
                    description: None,
                    expiration: None,
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: join_req.svc_acct_access_key == SITE_REPLICATOR_SERVICE_ACCOUNT,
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
                    session_policy: if join_req.svc_acct_access_key == SITE_REPLICATOR_SERVICE_ACCOUNT {
                        Some(site_replicator_service_account_policy()?)
                    } else {
                        None
                    },
                    access_key: join_req.svc_acct_access_key.clone(),
                    secret_key: join_req.svc_acct_secret_key.clone(),
                    name: None,
                    description: None,
                    expiration: None,
                    allow_site_replicator_account: join_req.svc_acct_access_key == SITE_REPLICATOR_SERVICE_ACCOUNT,
                    claims: None,
                    status: None,
                },
            )
            .await
            .map_err(ApiError::from)?;
    }
    Ok(())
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
        let cred = validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;
        let bootstrap_token = site_replication_bootstrap_token(req.uri());
        let initial_sync_only = query_pairs(req.uri())
            .get("initial-sync")
            .is_some_and(|value| value == "true");
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers());
        // The body is fully read before the admission takes the lifecycle
        // guard: a sender that stalls mid-body must not block this node's
        // add/remove/rotate/reconciler.
        let join_envelope: SRPeerJoinEnvelope = read_site_replication_json(req, &cred.secret_key, true).await?;
        let defer_sync_state_enable = join_envelope.defer_sync_state_enable;
        let defer_initial_sync = join_envelope.defer_initial_sync;
        let join_req = join_envelope.request;
        validate_join_peer_snapshot(&join_req.peers)?;

        let _initial_sync_guard = if initial_sync_only {
            Some(SiteReplicationLifecycleGuard::acquire().await?)
        } else {
            None
        };
        let committed = if initial_sync_only {
            let state = load_site_replication_state().await?;
            ensure_initial_sync_join_current(&state, &join_req)?;
            let local_peer = local_peer_at_endpoint(local_endpoint, &state);
            PeerJoinOutcome::Applied(Box::new(state), local_peer)
        } else {
            admit_peer_join(local_endpoint, join_req, defer_sync_state_enable, apply_peer_join_service_account).await?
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

pub struct SRPeerGetIDPSettingsHandler {}

#[async_trait::async_trait]
impl Operation for SRPeerGetIDPSettingsHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;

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
            update_site_replication_state(move |state| {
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
                let mut legacy_deployment_ids = BTreeSet::new();
                for (target, probe) in remote_targets.iter().zip(probes) {
                    let (status, body) = probe.map_err(|err| {
                        S3Error::with_message(
                            S3ErrorCode::InternalError,
                            format!("probe endpoint target refresh on peer {} failed: {err}", target.endpoint),
                        )
                    })?;
                    if endpoint_refresh_capability_supported(target, status, &body)? {
                        continue;
                    } else {
                        legacy_deployment_ids.insert(target.deployment_id.clone());
                    }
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
                let pending = update_site_replication_state(move |state| {
                    ensure_edit_precondition(state, expected_updated_at, expected_pending_id.as_ref(), "capability probe")?;
                    let pending = merge_pending_endpoint_refresh(state, &pending, std::iter::empty::<String>())?;
                    set_pending_endpoint_refresh(state, pending.clone())?;
                    Ok(pending)
                })
                .await?;
                let responses = futures::future::join_all(remote_targets.iter().map(|target| async {
                    if legacy_deployment_ids.contains(&target.deployment_id) {
                        refresh_legacy_peer_bucket_targets(
                            target,
                            &pending,
                            &current_state.service_account_access_key,
                            &service_account_secret_key,
                        )
                        .await
                    } else {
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
                    }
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
                let service_account_access_key = update_site_replication_state(move |state| {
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
                update_site_replication_state(move |state| {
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
                let (edit_generation, peers_to_send) = update_site_replication_state(move |state| {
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
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers());
        let (refresh_id, incoming) = if endpoint_refresh_requested {
            let refresh: EndpointRefreshRequest = read_site_replication_json(req, "", false).await?;
            (Some(refresh.id), refresh.peer)
        } else {
            (None, read_site_replication_json(req, "", false).await?)
        };

        // Everything the delivery is checked against — the fence, the pending
        // operations, the peer it names — is read inside the transaction that
        // applies it. Checking against a state loaded before the lock would
        // let the check pass on one snapshot and the write land on another.
        let commit_endpoint = local_endpoint.clone();
        let commit_refresh_id = refresh_id.clone();
        let outcome = update_site_replication_state_when_changed(move |state| {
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
            let committed = update_site_replication_state_when_changed(move |state| {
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
        let removed_deployment_ids = update_site_replication_state(move |state| {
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
        update_site_replication_state(move |state| {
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
        let local_endpoint = site_replication_local_endpoint(req.uri(), req.headers());
        let rotation_parent = cred.access_key.clone();
        let (pending_rotation, local_peer, previous_access_key) = update_site_replication_state_when_changed(move |state| {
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
                return Ok(StateCommit::Unchanged((pending, local_peer, previous_access_key)));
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
            Ok(StateCommit::Changed((pending, local_peer, previous_access_key)))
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

        let (mut peer_errors, complete) = drive_pending_rotation(&pending_rotation, &local_peer).await?;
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
mod tests {
    use super::*;
    use rustfs_madmin::SRSessionPolicy;

    #[test]
    fn peer_states_preserve_each_sites_actual_membership_and_metadata() {
        let local = SRStateInfo {
            name: "local".to_string(),
            peers: BTreeMap::from([(
                "actual-remote".to_string(),
                PeerInfo {
                    deployment_id: "actual-remote".to_string(),
                    endpoint: "http://remote:9000".to_string(),
                    ..Default::default()
                },
            )]),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
            api_version: Some("1".to_string()),
        };
        let remote = SRStateInfo {
            name: "remote-reported-name".to_string(),
            peers: BTreeMap::from([(
                "legacy-placeholder".to_string(),
                PeerInfo {
                    deployment_id: "legacy-placeholder".to_string(),
                    endpoint: "http://local:9000".to_string(),
                    ..Default::default()
                },
            )]),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10)),
            api_version: None,
        };
        let infos = BTreeMap::from([
            (
                "local".to_string(),
                SRInfo {
                    state: local.clone(),
                    ..Default::default()
                },
            ),
            (
                "remote".to_string(),
                SRInfo {
                    state: remote.clone(),
                    ..Default::default()
                },
            ),
        ]);
        let states = peer_states_from_infos(infos, &HashSet::from(["local".to_string(), "remote".to_string()]));
        assert_eq!(states.len(), 2);
        assert_eq!(serde_json::to_value(&states["local"]).unwrap(), serde_json::to_value(local).unwrap());
        assert_eq!(serde_json::to_value(&states["remote"]).unwrap(), serde_json::to_value(remote).unwrap());
    }

    #[test]
    fn peer_states_omit_unreachable_peers_instead_of_defaulting_them() {
        let infos = BTreeMap::from([
            ("local".to_string(), SRInfo::default()),
            ("offline".to_string(), SRInfo::default()),
        ]);
        let states = peer_states_from_infos(infos, &HashSet::from(["local".to_string()]));
        assert_eq!(states.len(), 1);
        assert!(states.contains_key("local"));
        assert!(!states.contains_key("offline"));
    }

    #[test]
    fn peer_states_preserve_a_reachable_peers_empty_membership() {
        let states = peer_states_from_infos(
            BTreeMap::from([(
                "remote".to_string(),
                SRInfo {
                    enabled: false,
                    state: SRStateInfo {
                        name: "remote".to_string(),
                        ..Default::default()
                    },
                    ..Default::default()
                },
            )]),
            &HashSet::from(["remote".to_string()]),
        );
        assert_eq!(states["remote"].name, "remote");
        assert!(states["remote"].peers.is_empty());
        assert!(states["remote"].updated_at.is_none());
        assert!(states["remote"].api_version.is_none());
    }

    /// A peer the status probe could not reach must render as offline.
    ///
    /// Regression: `build_metrics_summary` used to hardcode `online: true` and
    /// only ever emitted the local deployment, so a peer outage was invisible
    /// on the status page — `Link: ● online` stayed green through a multi-minute
    /// outage while replication was failing.
    #[test]
    fn peer_metric_entry_reports_unreachable_peer_as_offline() {
        let heartbeat_last_online = OffsetDateTime::UNIX_EPOCH;
        let entry = peer_metric_entry(
            "remote-deployment",
            "http://remote.example:9000",
            false,
            false,
            (5_000_000_000, Some(heartbeat_last_online)),
            (4096, 8),
            TimedErrStats::default(),
        );

        assert!(!entry.online, "an unreachable peer must not be reported online");
        assert_eq!(entry.total_downtime_ns, 5_000_000_000);
        assert_eq!(
            entry.last_online,
            Some(heartbeat_last_online),
            "an offline peer keeps the heartbeat's last-seen instead of being stamped 'now'"
        );
    }

    /// Node-local replication counters must not be copied onto remote entries,
    /// or a two-site cluster would double-count its own traffic.
    #[test]
    fn peer_metric_entry_keeps_replication_counters_on_the_local_entry() {
        let local = peer_metric_entry(
            "local",
            "http://local.example:9000",
            true,
            true,
            (0, None),
            (4096, 8),
            TimedErrStats::default(),
        );
        let remote = peer_metric_entry(
            "remote",
            "http://remote.example:9000",
            false,
            true,
            (0, None),
            (4096, 8),
            TimedErrStats::default(),
        );

        assert_eq!(local.replicated_size, 4096);
        assert_eq!(local.replicated_count, 8);
        assert_eq!(remote.replicated_size, 0);
        assert_eq!(remote.replicated_count, 0);
        assert!(remote.online, "a reachable remote peer is still online");
    }

    #[test]
    fn peer_metric_entry_wires_local_replication_failures() {
        let source = include_str!("site_replication.rs");
        let body = source
            .split("fn peer_metric_entry(")
            .nth(1)
            .and_then(|rest| rest.split("async fn build_metrics_summary").next())
            .expect("peer metric builder");

        assert!(body.contains("failed:"), "the local site metric must expose failed replication totals");

        let failures = TimedErrStats {
            totals: RStat { count: 3.0, bytes: 900 },
            ..Default::default()
        };
        let local = peer_metric_entry("local", "http://local", true, true, (0, None), (0, 0), failures.clone());
        let remote = peer_metric_entry("remote", "http://remote", false, true, (0, None), (0, 0), failures);
        assert_eq!(local.failed.totals.count, 3.0);
        assert_eq!(local.failed.totals.bytes, 900);
        assert_eq!(remote.failed.totals.count, 0.0, "node-local failures must not be copied to peers");
    }

    #[test]
    fn test_rotation_secret_candidates_try_the_installed_secret_before_the_new_one() {
        let mut pending = PendingRotation {
            id: "rotation-id".to_string(),
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            parent: "root".to_string(),
            new_secret_key: "new-secret".to_string(),
            ..Default::default()
        };

        // Fresh rotation: nothing persisted yet, the installed secret is still
        // the pre-rotation one the peers hold — it must be tried first.
        assert_eq!(
            rotation_secret_candidates(&pending, Some("old-secret".to_string())),
            ["old-secret", "new-secret"]
        );

        // Resume after a failed first push: the old secret was persisted by
        // that attempt, and the installed secret is already the new one.
        pending.secret_candidates = vec!["old-secret".to_string()];
        assert_eq!(
            rotation_secret_candidates(&pending, Some("new-secret".to_string())),
            ["old-secret", "new-secret"]
        );

        // An unreadable installed secret must still leave the push a candidate.
        pending.secret_candidates = Vec::new();
        assert_eq!(rotation_secret_candidates(&pending, None), ["new-secret"]);
    }
    use axum::{Router, extract::State, routing::any};
    use base64_simd::STANDARD as BASE64_STANDARD;
    use http::Uri;
    use rustfs_madmin::{SRBucketInfo, SRIAMPolicy};
    use rustfs_policy::policy::action::S3Action;
    use rustfs_tls_runtime::GlobalPublishedOutboundTlsState;
    use serial_test::serial;
    use std::sync::{
        Arc, Mutex as StdMutex,
        atomic::{AtomicBool, Ordering},
    };
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    #[test]
    fn sts_replication_restores_groups_from_signed_claims() {
        let claims = HashMap::from([("groups".to_string(), serde_json::json!(["devs", "auditors"]))]);

        assert_eq!(
            string_list_claim(&claims, "groups"),
            Some(vec!["devs".to_string(), "auditors".to_string()])
        );
    }

    #[test]
    fn oidc_sts_replication_uses_signed_policy_instead_of_virtual_parent_mapping() {
        let verified_claims =
            HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=parent".to_string()))]);
        let legacy_claims = HashMap::new();

        assert!(sts_replication_compatibility_policy(&verified_claims, "readonly").is_none());
        assert_eq!(sts_replication_compatibility_policy(&legacy_claims, "readonly"), Some("readonly"));
    }

    /// Publish a ready IAM app context so `apply_iam_item` gets past its IAM guard.
    /// Tests using this real storage fixture keep the `durable_iam_state_` prefix so
    /// nextest reserves capacity while their internal races retain production deadlines.
    async fn publish_ready_iam_context() {
        use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
        use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};

        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        if current_iam_handle().is_none() {
            let env = rustfs_test_utils::TestECStoreEnv::builder()
                .prefix("site_replication_iam_item")
                .disk_count(1)
                .init_bucket_metadata(false)
                .build()
                .await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&env.ecstore))
                .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .expect("seed IAM format");
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore))
                .await
                .expect("build test IAM");
            publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
                env.ecstore,
                iam,
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            )));
        }
        assert!(current_iam_handle().is_some(), "test IAM should be published");
    }

    fn replicated_sts_item(item_type: &str) -> SRIAMItem {
        SRIAMItem {
            r#type: item_type.to_string(),
            sts_credential: Some(rustfs_madmin::SRSTSCredential {
                access_key: "REPLICATEDSTSACCESS".to_string(),
                secret_key: "replicatedStsSecret123".to_string(),
                session_token: "not-a-valid-session-token".to_string(),
                parent_user: "replicated-sts-parent".to_string(),
                parent_policy_mapping: String::new(),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            updated_at: Some(OffsetDateTime::UNIX_EPOCH),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        }
    }

    // --- Review regressions on rustfs#7195 (backlog#2289 / #2291 / #2292):
    // delivery order and concurrency through the real receiver.

    /// Two-peer state so the apply transaction's persist keeps the state
    /// object (a single-peer state is cleared on write) and the deletion
    /// marks it records survive between items.
    async fn seed_two_peer_state_for_iam_apply() {
        let seed = SiteReplicationState {
            peers: BTreeMap::from([
                (
                    "site-a".to_string(),
                    PeerInfo {
                        deployment_id: "site-a".to_string(),
                        ..peer("site-a", "https://a.example:9000")
                    },
                ),
                (
                    "site-b".to_string(),
                    PeerInfo {
                        deployment_id: "site-b".to_string(),
                        ..peer("site-b", "https://b.example:9000")
                    },
                ),
            ]),
            ..Default::default()
        };
        save_site_replication_state(&seed).await.expect("seed state");
    }

    async fn clear_seeded_state() {
        save_site_replication_state(&SiteReplicationState::default())
            .await
            .expect("clear state");
    }

    fn sr_item(item_type: &str, updated_at: OffsetDateTime) -> SRIAMItem {
        SRIAMItem {
            r#type: item_type.to_string(),
            updated_at: Some(updated_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        }
    }

    fn allow_actions_policy(actions: &[&str]) -> serde_json::Value {
        serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{"Effect": "Allow", "Action": actions, "Resource": ["arn:aws:s3:::*"]}]
        })
    }

    fn sr_policy_item(name: &str, body: serde_json::Value, updated_at: OffsetDateTime) -> SRIAMItem {
        let mut item = sr_item("policy", updated_at);
        item.name = name.to_string();
        item.policy = Some(body);
        item
    }

    fn sr_mapping_item(user: &str, policy: &str, updated_at: OffsetDateTime) -> SRIAMItem {
        let mut item = sr_item("policy-mapping", updated_at);
        item.policy_mapping = Some(SRPolicyMapping {
            user_or_group: user.to_string(),
            user_type: 0,
            is_group: false,
            policy: policy.to_string(),
            ..Default::default()
        });
        item
    }

    fn sr_group_item(group: &str, members: &[&str], is_remove: bool, updated_at: OffsetDateTime) -> SRIAMItem {
        sr_group_item_with_status(group, members, is_remove, rustfs_madmin::GroupStatus::Enabled, updated_at)
    }

    fn sr_group_item_with_status(
        group: &str,
        members: &[&str],
        is_remove: bool,
        status: rustfs_madmin::GroupStatus,
        updated_at: OffsetDateTime,
    ) -> SRIAMItem {
        let mut item = sr_item("group-info", updated_at);
        item.group_info = Some(SRGroupInfo {
            update_req: rustfs_madmin::GroupAddRemove {
                group: group.to_string(),
                members: members.iter().map(|member| member.to_string()).collect(),
                status,
                is_remove,
            },
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        });
        item
    }

    fn sr_user_item(
        access_key: &str,
        user_req: Option<rustfs_madmin::AddOrUpdateUserReq>,
        updated_at: OffsetDateTime,
    ) -> SRIAMItem {
        let mut item = sr_item("iam-user", updated_at);
        item.iam_user = Some(SRIAMUser {
            access_key: access_key.to_string(),
            is_delete_req: user_req.is_none(),
            user_req,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        });
        item
    }

    fn user_req(secret_key: &str, status: rustfs_madmin::AccountStatus) -> rustfs_madmin::AddOrUpdateUserReq {
        rustfs_madmin::AddOrUpdateUserReq {
            secret_key: secret_key.to_string(),
            policy: None,
            status,
        }
    }

    fn sr_service_account_create_item(parent: &str, access_key: &str, status: &str, updated_at: OffsetDateTime) -> SRIAMItem {
        let mut item = sr_item("service-account", updated_at);
        item.svc_acc_change = Some(SRSvcAccChange {
            create: Some(SRSvcAccCreate {
                parent: parent.to_string(),
                access_key: access_key.to_string(),
                secret_key: "replicated-svc-secret-123".to_string(),
                groups: Vec::new(),
                claims: HashMap::new(),
                session_policy: rustfs_madmin::SRSessionPolicy::default(),
                status: status.to_string(),
                name: String::new(),
                description: String::new(),
                expiration: None,
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            ..Default::default()
        });
        item
    }

    async fn stored_policy_json(name: &str) -> (String, Option<OffsetDateTime>) {
        let iam = current_iam_handle().expect("test IAM");
        let doc = iam.get_policy_doc(name).await.expect("policy doc");
        (serde_json::to_string(&doc.policy).expect("serialize policy"), doc.update_date)
    }

    #[tokio::test]
    #[serial]
    async fn durable_iam_state_legacy_bootstrap_user_leaves_grants_to_policy_mappings() {
        publish_ready_iam_context().await;
        seed_two_peer_state_for_iam_apply().await;
        let iam = current_iam_handle().expect("test IAM");
        let user = "sr-bootstrap-mapped-user";
        let user_time = OffsetDateTime::now_utc() - time::Duration::hours(2);
        let mapping_time = user_time - time::Duration::minutes(5);
        let user_type = rustfs_iam::store::UserType::Reg;
        let mut request = user_req("bootstrap-user-secret", rustfs_madmin::AccountStatus::Enabled);
        request.policy = Some("readwrite".to_string());
        apply_iam_item(sr_user_item(user, Some(request), user_time))
            .await
            .expect("legacy user snapshot");
        assert_eq!(iam.get_user(user).await.expect("user").update_at, Some(user_time));
        assert!(iam.get_mapped_policy_record(user, user_type, false).await.is_none());

        apply_iam_item(sr_mapping_item(user, "readonly", mapping_time))
            .await
            .expect("separate mapping");
        let mapping = iam.get_mapped_policy_record(user, user_type, false).await.expect("mapping");
        assert_eq!(mapping.policies, "readonly");
        assert_eq!(mapping.update_at, mapping_time);
        clear_seeded_state().await;
    }

    /// Review finding on rustfs#7195 (P1): two source edits T1 < T2 that both
    /// predate their delivery. The record T1 writes must carry T1 — not the
    /// later receive time — or T2 is judged stale against it and the newer
    /// revoke is silently dropped. Exercised through the real receiver for
    /// every gated item type.
    #[tokio::test]
    #[serial]
    async fn durable_iam_state_apply_iam_item_applies_delayed_in_order_updates_through_the_receiver() {
        publish_ready_iam_context().await;
        seed_two_peer_state_for_iam_apply().await;
        let iam = current_iam_handle().expect("test IAM");
        let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
        let t2 = t1 + time::Duration::minutes(5);

        // policy: the grant, then the narrower revision.
        let policy = "sr-delayed-order-policy";
        apply_iam_item(sr_policy_item(policy, allow_actions_policy(&["s3:GetObject", "s3:PutObject"]), t1))
            .await
            .expect("T1 grant");
        apply_iam_item(sr_policy_item(policy, allow_actions_policy(&["s3:GetObject"]), t2))
            .await
            .expect("T2 narrowed body");
        let (stored, stamp) = stored_policy_json(policy).await;
        assert_eq!(stamp, Some(t2), "the stored stamp is the source time of the last applied edit");
        assert!(
            !stored.contains("s3:PutObject"),
            "the narrower T2 body must replace the T1 grant: {stored}"
        );

        // policy-mapping: attach the wide policy, then the narrow one.
        for (name, actions) in [
            ("sr-delayed-order-wide", &["s3:*"][..]),
            ("sr-delayed-order-narrow", &["s3:GetObject"][..]),
        ] {
            let body: rustfs_policy::policy::Policy = serde_json::from_value(allow_actions_policy(actions)).expect("policy body");
            iam.set_policy(name, body).await.expect("local policy");
        }
        let user = "sr-delayed-order-user";
        apply_iam_item(sr_mapping_item(user, "sr-delayed-order-wide", t1))
            .await
            .expect("T1 attach");
        apply_iam_item(sr_mapping_item(user, "sr-delayed-order-narrow", t2))
            .await
            .expect("T2 attach");
        let mapping = iam
            .get_mapped_policy_record(user, rustfs_iam::store::UserType::Reg, false)
            .await
            .expect("mapping");
        assert_eq!(mapping.policies, "sr-delayed-order-narrow");
        assert_eq!(mapping.update_at, t2);

        // group: add the member, then remove it.
        let member = "sr-delayed-order-member";
        iam.create_user(member, &user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
            .await
            .expect("member");
        let group = "sr-delayed-order-group";
        apply_iam_item(sr_group_item(group, &[member], false, t1))
            .await
            .expect("T1 add");
        apply_iam_item(sr_group_item(group, &[member], true, t2))
            .await
            .expect("T2 remove");
        let info = iam.get_group_info(group).await.expect("group");
        assert!(info.members.is_empty(), "the T2 removal must land after the delayed T1 add");
        assert_eq!(info.update_at, Some(t2));

        // iam-user: create enabled, then the status-only disable.
        let access_key = "sr-delayed-order-account";
        apply_iam_item(sr_user_item(
            access_key,
            Some(user_req("account-secret-key-123", rustfs_madmin::AccountStatus::Enabled)),
            t1,
        ))
        .await
        .expect("T1 create");
        apply_iam_item(sr_user_item(access_key, Some(user_req("", rustfs_madmin::AccountStatus::Disabled)), t2))
            .await
            .expect("T2 disable");
        let identity = iam.get_user(access_key).await.expect("user");
        assert_eq!(identity.credentials.status, "off", "the T2 disable must land after the delayed T1 create");
        assert_eq!(identity.update_at, Some(t2));

        clear_seeded_state().await;
    }

    #[tokio::test]
    #[serial]
    async fn durable_iam_state_apply_group_member_add_preserves_a_disabled_group_status() {
        publish_ready_iam_context().await;
        seed_two_peer_state_for_iam_apply().await;
        let iam = current_iam_handle().expect("test IAM");
        let member = "sr-disabled-group-member";
        let group = "sr-disabled-group";
        iam.create_user(member, &user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
            .await
            .expect("member");
        iam.add_users_to_group(group, Vec::new()).await.expect("group");
        iam.set_group_status(group, false).await.expect("disable group");

        apply_iam_item(sr_group_item(
            group,
            &[member],
            false,
            OffsetDateTime::now_utc() + time::Duration::seconds(1),
        ))
        .await
        .expect("replicated member add");

        let info = iam.get_group_info(group).await.expect("group after replicated member add");
        assert_eq!(info.status, "disabled", "a membership-only update must not enable the group");
        assert!(info.members.iter().any(|current| current == member));
        clear_seeded_state().await;
    }

    /// A full-IAM snapshot always carries members and the sender's real group
    /// status (`site_replication::hooks`). A peer that does not have the group
    /// yet creates it through `GroupInfo::new`, which is enabled — so dropping
    /// an explicit Disabled here would hand every member of a frozen group
    /// live access on the peer, which is the same escalation the
    /// membership-only guard above exists to prevent.
    #[tokio::test]
    #[serial]
    async fn durable_iam_state_apply_group_snapshot_propagates_a_disabled_status_with_members() {
        publish_ready_iam_context().await;
        seed_two_peer_state_for_iam_apply().await;
        let iam = current_iam_handle().expect("test IAM");
        let member = "sr-snapshot-group-member";
        let group = "sr-snapshot-disabled-group";
        iam.create_user(member, &user_req("member-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
            .await
            .expect("member");

        apply_iam_item(sr_group_item_with_status(
            group,
            &[member],
            false,
            rustfs_madmin::GroupStatus::Disabled,
            OffsetDateTime::now_utc() + time::Duration::seconds(1),
        ))
        .await
        .expect("replicated group snapshot");

        let info = iam.get_group_info(group).await.expect("group after replicated snapshot");
        assert_eq!(
            info.status, "disabled",
            "a snapshot carrying an explicit disabled status must not create an enabled group"
        );
        assert!(info.members.iter().any(|current| current == member));
        clear_seeded_state().await;
    }

    /// Review finding on rustfs#7195: an older grant and a newer revoke for
    /// the same record delivered concurrently must always leave the revoke,
    /// whichever request reaches the transaction first — the verdict and
    /// the write of one cannot interleave with the other's.
    #[tokio::test]
    #[serial]
    async fn durable_iam_state_apply_iam_item_serializes_a_concurrent_older_grant_and_newer_revoke() {
        publish_ready_iam_context().await;
        seed_two_peer_state_for_iam_apply().await;
        let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
        let t2 = t1 + time::Duration::minutes(5);

        for round in 0..6u32 {
            let policy = format!("sr-race-policy-{round}");
            let grant = tokio::spawn(apply_iam_item(sr_policy_item(
                &policy,
                allow_actions_policy(&["s3:GetObject", "s3:PutObject"]),
                t1,
            )));
            let revoke = tokio::spawn(apply_iam_item(sr_policy_item(&policy, allow_actions_policy(&["s3:GetObject"]), t2)));
            let (grant, revoke) = if round % 2 == 0 {
                tokio::join!(grant, revoke)
            } else {
                let (revoke, grant) = tokio::join!(revoke, grant);
                (grant, revoke)
            };
            grant.expect("join grant").expect("grant delivery is acknowledged");
            revoke.expect("join revoke").expect("revoke delivery is acknowledged");
            let (stored, stamp) = stored_policy_json(&policy).await;
            assert!(
                !stored.contains("s3:PutObject"),
                "round {round}: the grant won over the newer revoke: {stored}"
            );
            assert_eq!(stamp, Some(t2), "round {round}");
        }

        clear_seeded_state().await;
    }

    /// Review finding on rustfs#7195: a replicated delete followed by the
    /// delayed delivery of the older create must not resurrect the entity,
    /// and the mark that fences it is committed by the same transaction that
    /// applied the delete; a genuinely newer create still lands.
    #[tokio::test]
    #[serial]
    async fn durable_iam_state_apply_iam_item_rejects_a_stale_recreate_after_a_replicated_delete() {
        publish_ready_iam_context().await;
        seed_two_peer_state_for_iam_apply().await;
        let iam = current_iam_handle().expect("test IAM");
        let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
        let t3 = t1 + time::Duration::minutes(10);
        let t4 = t3 + time::Duration::minutes(10);
        let access_key = "sr-recreate-account";
        let create = |at| {
            sr_user_item(
                access_key,
                Some(user_req("recreate-secret-key-123", rustfs_madmin::AccountStatus::Enabled)),
                at,
            )
        };

        apply_iam_item(create(t1)).await.expect("T1 create");
        assert!(iam.get_user(access_key).await.is_some());
        apply_iam_item(sr_user_item(access_key, None, t3)).await.expect("T3 delete");
        assert!(iam.get_user(access_key).await.is_none());
        let state = load_site_replication_state().await.expect("state");
        assert_eq!(
            state.iam_deletion_marks.get(&iam_user_deletion_mark_entity(access_key)),
            Some(&t3),
            "the delete's mark is committed with the delete"
        );

        apply_iam_item(create(t1)).await.expect("the stale replay is acknowledged");
        assert!(
            iam.get_user(access_key).await.is_none(),
            "a create older than the recorded deletion must not re-create the user"
        );

        apply_iam_item(create(t4)).await.expect("T4 create");
        let identity = iam.get_user(access_key).await.expect("a newer create lands");
        assert_eq!(identity.update_at, Some(t4));

        clear_seeded_state().await;
    }

    /// Review finding on rustfs#7195 (backlog#2289): a replicated disabled
    /// service account is created disabled in one write, never enabled and
    /// then switched off, and carries the source stamp.
    #[tokio::test]
    #[serial]
    async fn durable_iam_state_apply_iam_item_creates_a_replicated_service_account_with_its_status() {
        publish_ready_iam_context().await;
        seed_two_peer_state_for_iam_apply().await;
        let iam = current_iam_handle().expect("test IAM");
        let t1 = OffsetDateTime::now_utc() - time::Duration::hours(2);
        let parent = "sr-svc-parent";
        iam.create_user(parent, &user_req("parent-secret-key-123", rustfs_madmin::AccountStatus::Enabled))
            .await
            .expect("parent");

        for (access_key, status, expected) in [
            ("sr-svc-disabled", "off", "off"),
            ("sr-svc-enabled", "on", "on"),
            ("sr-svc-default", "", "on"),
        ] {
            apply_iam_item(sr_service_account_create_item(parent, access_key, status, t1))
                .await
                .expect("service account create");
            let (credentials, _) = iam.get_service_account(access_key).await.expect("service account");
            assert_eq!(credentials.status, expected, "{access_key}");
            let identity = iam.get_user(access_key).await.expect("identity");
            assert_eq!(identity.update_at, Some(t1), "{access_key} carries the source stamp");
        }

        clear_seeded_state().await;
    }

    #[tokio::test]
    #[serial]
    async fn durable_iam_state_apply_iam_item_accepts_minio_sts_account_item_type() {
        publish_ready_iam_context().await;

        // MinIO madmin-go sends `SRIAMItemSTSAcc = "sts-account"`. The bogus session token
        // must reach token verification — falling into the unknown-type NotImplemented arm
        // means MinIO-originated STS replication would be rejected.
        let err = apply_iam_item(replicated_sts_item("sts-account"))
            .await
            .expect_err("bogus session token must fail verification");
        assert_ne!(
            *err.code(),
            S3ErrorCode::NotImplemented,
            "sts-account must be dispatched to the STS credential arm, got: {err:?}"
        );
        assert!(
            err.message().unwrap_or_default().contains("invalid STS session token"),
            "expected a token verification error, got: {err:?}"
        );
    }

    #[tokio::test]
    #[serial]
    async fn durable_iam_state_apply_iam_item_still_accepts_legacy_sts_credential_item_type() {
        publish_ready_iam_context().await;

        // Older RustFS peers emit `sts-credential`; the alias stays accepted permanently
        // so mixed-version RustFS sites keep replicating STS credentials.
        let err = apply_iam_item(replicated_sts_item("sts-credential"))
            .await
            .expect_err("bogus session token must fail verification");
        assert_ne!(
            *err.code(),
            S3ErrorCode::NotImplemented,
            "legacy sts-credential must stay accepted, got: {err:?}"
        );
        assert!(
            err.message().unwrap_or_default().contains("invalid STS session token"),
            "expected a token verification error, got: {err:?}"
        );
    }

    #[test]
    fn oidc_service_account_envelope_round_trips_actual_policy() {
        let actual_policy = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"]}]}"#;
        let updated_at = OffsetDateTime::UNIX_EPOCH;
        let claims =
            HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]);
        let (wire_policy, envelope) =
            encode_service_account_replication_policy(&claims, Some(actual_policy)).expect("encode envelope");
        let create = SRSvcAccCreate {
            parent: "openid=verified-parent".to_string(),
            access_key: "OIDCREPLICATEDSERVICE".to_string(),
            secret_key: "oidcReplicatedSecret123".to_string(),
            groups: Vec::new(),
            claims,
            session_policy: wire_policy,
            status: String::new(),
            name: String::new(),
            description: String::new(),
            expiration: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        };
        let old_receiver_policy: Policy = serde_json::from_str(
            create
                .session_policy
                .as_str()
                .expect("old receiver gets a standard session policy"),
        )
        .expect("parse old receiver policy");
        assert_eq!(
            serde_json::to_value(old_receiver_policy).expect("serialize old receiver policy"),
            serde_json::from_str::<Value>(actual_policy).expect("parse expected policy")
        );
        assert_eq!(envelope.as_ref().map(|envelope| envelope.version), Some(SERVICE_ACCOUNT_ENVELOPE_VERSION));
        assert_eq!(create.claims.len(), 1);

        let decoded = decode_service_account_replication_policy(&create, envelope.as_ref(), Some(updated_at), None)
            .expect("decode envelope")
            .expect("current envelope");
        assert!(decoded.is_envelope);
        let restored = decoded.policy.expect("actual policy");

        assert_eq!(
            serde_json::to_value(restored).expect("serialize restored policy"),
            serde_json::from_str::<Value>(actual_policy).expect("parse expected policy")
        );
    }

    #[test]
    fn oidc_service_account_envelope_clears_policy_on_existing_account() {
        let updated_at = OffsetDateTime::UNIX_EPOCH;
        let claims =
            HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]);
        let (wire_policy, envelope) =
            encode_service_account_replication_policy(&claims, None).expect("encode inherited envelope");
        let create = SRSvcAccCreate {
            parent: "openid=verified-parent".to_string(),
            access_key: "OIDCREPLICATEDSERVICE".to_string(),
            secret_key: "oidcReplicatedSecret123".to_string(),
            groups: Vec::new(),
            claims,
            session_policy: wire_policy,
            status: String::new(),
            name: String::new(),
            description: String::new(),
            expiration: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        };
        let old_receiver_policy: Policy = serde_json::from_str(
            create
                .session_policy
                .as_str()
                .expect("old receiver gets an explicit empty policy"),
        )
        .expect("parse old receiver policy");
        assert!(old_receiver_policy.version.is_empty());
        assert!(old_receiver_policy.statements.is_empty());

        let decoded = decode_service_account_replication_policy(&create, envelope.as_ref(), Some(updated_at), None)
            .expect("decode inherited envelope")
            .expect("current envelope");

        assert!(decoded.is_envelope);
        assert!(decoded.policy.is_none());
        assert_eq!(decoded.metadata_for_existing_account(String::new()), Some(String::new()));
        let update_policy = decoded
            .for_existing_account()
            .expect("existing account needs an explicit clear");
        assert!(update_policy.version.is_empty());
        assert!(update_policy.statements.is_empty());
    }

    #[test]
    fn oidc_service_account_envelope_replays_normalized_empty_policy() {
        let actual_policy = r#"{"ID":"deny-boundary","Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]}"#;
        let claims =
            HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]);
        let (wire_policy, envelope) =
            encode_service_account_replication_policy(&claims, Some(actual_policy)).expect("encode envelope");
        let create = SRSvcAccCreate {
            parent: "openid=verified-parent".to_string(),
            access_key: "OIDCREPLICATEDSERVICE".to_string(),
            secret_key: "oidcReplicatedSecret123".to_string(),
            groups: Vec::new(),
            claims,
            session_policy: wire_policy,
            status: "on".to_string(),
            name: String::new(),
            description: String::new(),
            expiration: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        };

        let decoded =
            decode_service_account_replication_policy(&create, envelope.as_ref(), Some(OffsetDateTime::UNIX_EPOCH), None)
                .expect("decode normalized empty policy")
                .expect("current envelope");
        let restored = decoded.policy.as_ref().expect("normalized policy must remain explicit");
        assert_eq!(
            serde_json::to_value(restored).expect("serialize restored policy"),
            serde_json::from_str::<Value>(actual_policy).expect("parse expected policy")
        );
        assert!(decoded.for_existing_account().is_some());
    }

    #[test]
    fn oidc_service_account_envelope_rejects_missing_policy() {
        let create = SRSvcAccCreate {
            parent: "openid=verified-parent".to_string(),
            access_key: "OIDCREPLICATEDSERVICE".to_string(),
            secret_key: "oidcReplicatedSecret123".to_string(),
            groups: Vec::new(),
            claims: HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]),
            session_policy: SRSessionPolicy::default(),
            status: String::new(),
            name: String::new(),
            description: String::new(),
            expiration: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        };

        let envelope = rustfs_madmin::SRSvcAccReplicationEnvelope {
            version: SERVICE_ACCOUNT_ENVELOPE_VERSION,
        };
        let err = decode_service_account_replication_policy(&create, Some(&envelope), Some(OffsetDateTime::UNIX_EPOCH), None)
            .expect_err("policy-less envelope must fail closed");

        assert_eq!(*err.code(), S3ErrorCode::InvalidRequest);
    }

    #[test]
    fn stale_oidc_service_account_envelope_is_ignored_before_decoding() {
        let create = SRSvcAccCreate {
            parent: "openid=verified-parent".to_string(),
            access_key: "OIDCREPLICATEDSERVICE".to_string(),
            secret_key: "oidcReplicatedSecret123".to_string(),
            groups: Vec::new(),
            claims: HashMap::new(),
            session_policy: SRSessionPolicy::default(),
            status: String::new(),
            name: String::new(),
            description: String::new(),
            expiration: None,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        };

        let envelope = rustfs_madmin::SRSvcAccReplicationEnvelope {
            version: SERVICE_ACCOUNT_ENVELOPE_VERSION + 1,
        };
        let decoded = decode_service_account_replication_policy(
            &create,
            Some(&envelope),
            Some(OffsetDateTime::UNIX_EPOCH),
            Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
        )
        .expect("stale envelope must be ignored before validation");

        assert!(decoded.is_none());
    }

    #[test]
    fn oidc_service_account_envelope_does_not_survive_a_legacy_hop() {
        #[derive(serde::Deserialize, serde::Serialize)]
        struct LegacyServiceAccountChange {
            #[serde(rename = "crSvcAccCreate", skip_serializing_if = "Option::is_none")]
            create: Option<SRSvcAccCreate>,
            #[serde(rename = "apiVersion", skip_serializing_if = "Option::is_none")]
            api_version: Option<String>,
        }

        let claims =
            HashMap::from([(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=verified-parent".to_string()))]);
        let (session_policy, envelope) =
            encode_service_account_replication_policy(&claims, None).expect("encode envelope for legacy hop");
        let change = rustfs_madmin::SRSvcAccChange {
            create: Some(SRSvcAccCreate {
                parent: "openid=verified-parent".to_string(),
                access_key: "OIDCREPLICATEDSERVICE".to_string(),
                secret_key: "oidcReplicatedSecret123".to_string(),
                groups: Vec::new(),
                claims,
                session_policy,
                status: String::new(),
                name: String::new(),
                description: String::new(),
                expiration: None,
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            }),
            oidc_service_account_envelope: envelope,
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        };

        let legacy: LegacyServiceAccountChange =
            serde_json::from_value(serde_json::to_value(change).expect("serialize new replication payload"))
                .expect("legacy node must ignore the unknown envelope field");
        let legacy_claims = legacy
            .create
            .as_ref()
            .expect("legacy payload has a create operation")
            .claims
            .clone();
        assert_eq!(legacy_claims.len(), 1);

        let reemitted: rustfs_madmin::SRSvcAccChange = serde_json::from_value(
            serde_json::to_value(LegacyServiceAccountChange {
                create: Some(SRSvcAccCreate {
                    parent: "openid=verified-parent".to_string(),
                    access_key: "OIDCLEGACYCHILD001".to_string(),
                    secret_key: "oidcLegacyChildSecret123".to_string(),
                    groups: Vec::new(),
                    claims: legacy_claims,
                    session_policy: SRSessionPolicy::default(),
                    status: String::new(),
                    name: String::new(),
                    description: String::new(),
                    expiration: None,
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                }),
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
            })
            .expect("serialize legacy child replication payload"),
        )
        .expect("new node accepts legacy child replication payload");

        assert!(reemitted.oidc_service_account_envelope.is_none());
        let create = reemitted.create.expect("reemitted payload has a create operation");
        let decoded = decode_service_account_replication_policy(&create, None, Some(OffsetDateTime::UNIX_EPOCH), None)
            .expect("legacy payload must not be parsed as an envelope")
            .expect("legacy payload should be accepted");
        assert!(!decoded.is_envelope);
    }

    fn valid_test_ca_pem(name: &str) -> String {
        rcgen::generate_simple_self_signed(vec![name.to_string()])
            .expect("generate test CA")
            .cert
            .pem()
    }

    struct TestTlsIdentity {
        cert_pem: String,
        cert_der: rustls_pki_types::CertificateDer<'static>,
        key_der: rustls_pki_types::PrivateKeyDer<'static>,
    }

    fn test_tls_identity() -> TestTlsIdentity {
        let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
        let certified =
            rcgen::generate_simple_self_signed(vec!["127.0.0.1".to_string()]).expect("generate TLS server certificate");
        TestTlsIdentity {
            cert_pem: certified.cert.pem(),
            cert_der: certified.cert.der().clone(),
            key_der: rustls_pki_types::PrivateKeyDer::try_from(certified.signing_key.serialize_der())
                .expect("convert TLS server private key"),
        }
    }

    async fn spawn_recording_tls_server(
        identity: &TestTlsIdentity,
        response: &'static [u8],
    ) -> (String, tokio::task::JoinHandle<Option<String>>) {
        let config = rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(vec![identity.cert_der.clone()], identity.key_der.clone_key())
            .expect("build recording TLS server config");
        let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind recording TLS server");
        let endpoint = format!("https://{}", listener.local_addr().expect("recording TLS server address"));
        let task = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.ok()?;
            let mut stream = acceptor.accept(stream).await.ok()?;
            let mut request = Vec::new();
            let mut buffer = [0_u8; 1024];
            loop {
                let read = stream.read(&mut buffer).await.ok()?;
                if read == 0 {
                    return None;
                }
                request.extend_from_slice(&buffer[..read]);
                if request.windows(4).any(|window| window == b"\r\n\r\n") {
                    break;
                }
            }
            let method = std::str::from_utf8(&request).ok()?.split_whitespace().next()?.to_string();
            stream.write_all(response).await.ok()?;
            Some(method)
        });
        (endpoint, task)
    }

    #[test]
    fn persisted_peer_connection_errors_are_internal_and_refresh_can_use_valid_candidate() {
        let invalid_peer = PeerInfo {
            endpoint: "https://peer.example.com/not-an-origin".to_string(),
            deployment_id: "remote".to_string(),
            ..Default::default()
        };
        let runtime_error = runtime_peer_connection(&invalid_peer).expect_err("invalid persisted peer must fail");
        assert_eq!(runtime_error.code(), &S3ErrorCode::InternalError);

        let input_site = PeerSite {
            endpoint: invalid_peer.endpoint.clone(),
            ..Default::default()
        };
        let input_error = PeerConnection::try_from(&input_site).expect_err("invalid input site must fail");
        assert_eq!(input_error.code(), &S3ErrorCode::InvalidRequest);

        let pending = PendingEndpointRefresh {
            peer: PeerInfo {
                endpoint: "https://replacement.example.com".to_string(),
                deployment_id: "remote".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };
        let candidates = endpoint_refresh_route_endpoints(&invalid_peer, &pending)
            .expect("valid replacement endpoint must survive invalid persisted endpoint");
        assert_eq!(candidates.len(), 1);
        assert_eq!(candidates[0].endpoint(), "https://replacement.example.com");
    }

    #[tokio::test]
    #[serial]
    async fn peer_admin_transport_uses_full_connection_for_get_and_put() {
        temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
            let ca_identity = test_tls_identity();
            let (ca_endpoint, ca_server) =
                spawn_recording_tls_server(&ca_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok")
                    .await;
            let ca_connection =
                PeerConnection::new(&ca_endpoint, false, &ca_identity.cert_pem).expect("production custom-CA peer connection");
            let get_body = PeerAdminRequest::get(&ca_connection, "/rustfs/admin/v3/site-replication/metainfo", "ak")
                .send_get("sk")
                .await
                .expect("production custom-CA GET");
            assert_eq!(get_body, b"ok");
            assert_eq!(ca_server.await.expect("custom-CA GET server task").as_deref(), Some("GET"));

            let skip_identity = test_tls_identity();
            let (skip_endpoint, skip_server) = spawn_recording_tls_server(
                &skip_identity,
                b"HTTP/1.1 200 OK\r\ncontent-length: 2\r\nconnection: close\r\n\r\nok",
            )
            .await;
            let skip_connection = PeerConnection::new(&skip_endpoint, true, "").expect("production skip-verify peer connection");
            let (status, put_body) = PeerAdminRequest::put(&skip_connection, "/rustfs/admin/v3/site-replication/peer/edit", "ak")
                .send_raw("sk", Some(&serde_json::json!({"peer": "test"})))
                .await
                .expect("production skip-verify PUT");
            assert_eq!(status, StatusCode::OK);
            assert_eq!(put_body, b"ok");
            assert_eq!(skip_server.await.expect("skip-verify PUT server task").as_deref(), Some("PUT"));
        })
        .await;
    }

    #[tokio::test]
    async fn custom_peer_client_composes_global_and_peer_roots_without_leaking_peer_root() {
        let global_identity = test_tls_identity();
        let peer_identity = test_tls_identity();
        let unrelated_identity = test_tls_identity();
        let outbound_tls = GlobalPublishedOutboundTlsState {
            generation: rustfs_tls_runtime::TlsGeneration(1),
            root_ca_pem: Some(global_identity.cert_pem.as_bytes().to_vec()),
            mtls_identity: None,
        };

        let (peer_endpoint, peer_server) =
            spawn_recording_tls_server(&peer_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await;
        let peer_connection =
            validate_peer_connection_inner(&peer_endpoint, false, &peer_identity.cert_pem, true).expect("peer-root connection");
        let peer_client =
            build_custom_site_replication_peer_client(&outbound_tls, &peer_connection).expect("composed peer client");
        assert_eq!(
            peer_client
                .get(&peer_endpoint)
                .send()
                .await
                .expect("peer-root request")
                .status(),
            StatusCode::OK
        );
        assert_eq!(peer_server.await.expect("peer-root server task").as_deref(), Some("GET"));

        let (global_endpoint, global_server) =
            spawn_recording_tls_server(&global_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await;
        assert_eq!(
            peer_client
                .get(&global_endpoint)
                .send()
                .await
                .expect("global-root request through peer client")
                .status(),
            StatusCode::OK
        );
        assert_eq!(global_server.await.expect("global-root server task").as_deref(), Some("GET"));

        let unrelated_connection =
            validate_peer_connection_inner("https://127.0.0.1:1", false, &unrelated_identity.cert_pem, true)
                .expect("unrelated peer connection");
        let unrelated_client =
            build_custom_site_replication_peer_client(&outbound_tls, &unrelated_connection).expect("unrelated peer client");
        let (peer_endpoint, peer_server) =
            spawn_recording_tls_server(&peer_identity, b"HTTP/1.1 200 OK\r\ncontent-length: 0\r\nconnection: close\r\n\r\n")
                .await;
        assert!(unrelated_client.get(&peer_endpoint).send().await.is_err());
        assert!(peer_server.await.expect("unrelated peer isolation server task").is_none());
    }

    fn peer(name: &str, endpoint: &str) -> PeerInfo {
        PeerInfo {
            name: name.to_string(),
            endpoint: endpoint.to_string(),
            deployment_id: String::new(),
            sync_state: SyncStatus::Unknown,
            default_bandwidth: BucketBandwidth::default(),
            replicate_ilm_expiry: false,
            object_naming_mode: String::new(),
            skip_tls_verify: false,
            ca_cert_pem: String::new(),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }
    }

    #[test]
    fn test_normalize_peer_site_preserves_tls_settings() {
        let peer = normalize_peer_site(
            PeerSite {
                name: "remote".to_string(),
                endpoint: "https://remote.example.com".to_string(),
                skip_tls_verify: true,
                ca_cert_pem: "custom-ca".to_string(),
                ..PeerSite::default()
            },
            false,
        );

        assert!(peer.skip_tls_verify);
        assert_eq!(peer.ca_cert_pem, "custom-ca");
    }

    #[test]
    fn test_build_join_peers_applies_local_site_tls_settings() {
        let local_peer = PeerInfo {
            deployment_id: "local-deployment".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let peers = build_join_peers(
            &SiteReplicationState::default(),
            &local_peer,
            vec![PeerSite {
                name: "local".to_string(),
                endpoint: "https://local.example.com/".to_string(),
                skip_tls_verify: true,
                ca_cert_pem: "local-ca".to_string(),
                ..PeerSite::default()
            }],
            false,
        );

        let local = peers.get("local-deployment").expect("local peer should be present");
        assert!(local.skip_tls_verify);
        assert_eq!(local.ca_cert_pem, "local-ca");
    }

    #[test]
    fn test_build_join_peers_prefers_explicit_https_for_all_local_peer_tls_modes() {
        let local_peer = PeerInfo {
            deployment_id: "local-deployment".to_string(),
            ..peer("local", "http://local.example.com:9000")
        };
        let custom_ca = valid_test_ca_pem("local.example.com");

        for (skip_tls_verify, ca_cert_pem) in [(false, String::new()), (true, String::new()), (false, custom_ca)] {
            let peers = build_join_peers(
                &SiteReplicationState::default(),
                &local_peer,
                vec![PeerSite {
                    name: "local".to_string(),
                    endpoint: "https://local.example.com:9000".to_string(),
                    skip_tls_verify,
                    ca_cert_pem: ca_cert_pem.clone(),
                    ..PeerSite::default()
                }],
                false,
            );

            let local = peers.get("local-deployment").expect("local peer should be present");
            assert_eq!(local.endpoint, "https://local.example.com:9000");
            assert_eq!(local.skip_tls_verify, skip_tls_verify);
            assert_eq!(local.ca_cert_pem, ca_cert_pem);
            assert!(validate_join_peer_snapshot(&peers).is_ok());
        }
    }

    #[test]
    fn test_build_join_peers_does_not_downgrade_local_https_tls_modes() {
        let custom_ca = valid_test_ca_pem("local.example.com");

        for (skip_tls_verify, ca_cert_pem) in [(false, String::new()), (true, String::new()), (false, custom_ca)] {
            let local_peer = PeerInfo {
                deployment_id: "local-deployment".to_string(),
                skip_tls_verify,
                ca_cert_pem: ca_cert_pem.clone(),
                ..peer("local", "https://local.example.com:9000")
            };
            let peers = build_join_peers(
                &SiteReplicationState::default(),
                &local_peer,
                vec![PeerSite {
                    name: "local".to_string(),
                    endpoint: "http://local.example.com:9000".to_string(),
                    ..PeerSite::default()
                }],
                false,
            );

            let local = peers.get("local-deployment").expect("local peer should be present");
            assert_eq!(local.endpoint, "https://local.example.com:9000");
            assert_eq!(local.skip_tls_verify, skip_tls_verify);
            assert_eq!(local.ca_cert_pem, ca_cert_pem);
            assert!(validate_join_peer_snapshot(&peers).is_ok());
        }
    }

    #[test]
    fn test_build_join_peers_explicitly_disables_existing_remote_tls_settings() {
        let local_peer = PeerInfo {
            deployment_id: "local-deployment".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let existing_remote = PeerInfo {
            deployment_id: "remote-deployment".to_string(),
            skip_tls_verify: true,
            ca_cert_pem: "old-remote-ca".to_string(),
            ..peer("remote", "https://remote.example.com")
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([("remote-deployment".to_string(), existing_remote)]),
            ..SiteReplicationState::default()
        };

        let peers = build_join_peers(
            &state,
            &local_peer,
            vec![PeerSite {
                name: "remote".to_string(),
                endpoint: "https://remote.example.com".to_string(),
                skip_tls_verify: false,
                ca_cert_pem: String::new(),
                ..PeerSite::default()
            }],
            false,
        );

        let remote = peers
            .get("remote-deployment")
            .expect("existing remote peer should be present");
        assert!(!remote.skip_tls_verify);
        assert_eq!(remote.ca_cert_pem, "");
    }

    #[test]
    fn test_public_peer_edit_missing_tls_fields_preserves_existing_settings() {
        let existing = PeerInfo {
            deployment_id: "remote-deployment".to_string(),
            skip_tls_verify: true,
            ..peer("remote", "https://remote.example.com")
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([("remote-deployment".to_string(), existing)]),
            ..Default::default()
        };
        let body = br#"{"deploymentID":"remote-deployment","endpoint":"https://remote.example.com","name":"renamed"}"#;
        let (mut incoming, presence) = parse_public_peer_edit(body).expect("parse public peer edit");

        apply_public_peer_edit_tls_presence(&state, &mut incoming, presence);

        assert!(incoming.skip_tls_verify);
        assert_eq!(incoming.ca_cert_pem, "");
    }

    #[test]
    fn test_public_peer_edit_explicit_default_tls_settings_are_propagated() {
        let existing = PeerInfo {
            deployment_id: "remote-deployment".to_string(),
            skip_tls_verify: true,
            ca_cert_pem: "old-ca".to_string(),
            ..peer("remote", "https://remote.example.com")
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([("remote-deployment".to_string(), existing)]),
            ..Default::default()
        };
        let body = br#"{"deploymentID":"remote-deployment","endpoint":"https://remote.example.com","skipTlsVerify":false,"caCertPem":""}"#;
        let (mut incoming, presence) = parse_public_peer_edit(body).expect("parse public peer edit");

        apply_public_peer_edit_tls_presence(&state, &mut incoming, presence);
        let propagated = serde_json::to_value(&incoming).expect("serialize propagated peer edit");

        assert!(!incoming.skip_tls_verify);
        assert_eq!(incoming.ca_cert_pem, "");
        assert_eq!(propagated.get("skipTlsVerify"), Some(&serde_json::json!(false)));
        assert_eq!(propagated.get("caCertPem"), Some(&serde_json::json!("")));
    }

    #[test]
    fn test_reconcile_join_response_preserves_requested_tls_trust() {
        let requested = PeerInfo {
            deployment_id: "temporary-id".to_string(),
            skip_tls_verify: true,
            ..peer("requested-name", "https://remote.example.com")
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([("temporary-id".to_string(), requested)]),
            ..Default::default()
        };

        let reconciled = reconcile_peer_with_actual_identity(
            state,
            PeerInfo {
                deployment_id: "actual-id".to_string(),
                api_version: Some("2".to_string()),
                ..peer("actual-name", "https://remote.example.com/")
            },
        );
        let actual = reconciled.peers.get("actual-id").expect("actual peer identity");

        assert_eq!(actual.name, "actual-name");
        assert_eq!(actual.api_version.as_deref(), Some("2"));
        assert!(actual.skip_tls_verify);
        assert_eq!(actual.ca_cert_pem, "");
    }

    #[test]
    fn test_internal_join_and_edit_reject_invalid_peer_tls_settings() {
        let invalid = PeerInfo {
            deployment_id: "remote".to_string(),
            skip_tls_verify: true,
            ..peer("remote", "http://remote.example.com")
        };

        assert!(validate_proposed_peer(&invalid).is_err());
        assert!(validate_join_peer_snapshot(&BTreeMap::from([("remote".to_string(), invalid)])).is_err());
    }

    #[test]
    fn test_internal_ilm_only_edit_does_not_create_a_pseudo_peer() {
        let local = PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let remote = PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        };
        let original_keys = BTreeSet::from(["local".to_string(), "remote".to_string()]);
        let state = SiteReplicationState {
            peers: BTreeMap::from([("local".to_string(), local.clone()), ("remote".to_string(), remote)]),
            ..Default::default()
        };

        let updated = apply_internal_peer_edit(state, &local, PeerInfo::default(), Some(true)).expect("ILM-only edit");

        assert_eq!(updated.peers.keys().cloned().collect::<BTreeSet<_>>(), original_keys);
        assert!(updated.peers.values().all(|peer| peer.replicate_ilm_expiry));
        assert!(!updated.peers.contains_key(&deployment_id_for_endpoint("")));
    }

    #[test]
    fn test_internal_empty_identity_edit_requires_only_an_ilm_override() {
        let local = PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([("local".to_string(), local.clone())]),
            ..Default::default()
        };

        assert!(apply_internal_peer_edit(state.clone(), &local, PeerInfo::default(), None).is_err());
        assert!(
            apply_internal_peer_edit(
                state,
                &local,
                PeerInfo {
                    skip_tls_verify: true,
                    ..Default::default()
                },
                Some(true),
            )
            .is_err()
        );
    }

    #[test]
    fn test_peer_tls_capability_gate_covers_full_topology_only_when_needed() {
        let default_sites = vec![PeerSite {
            endpoint: "https://remote.example.com".to_string(),
            ..Default::default()
        }];
        assert!(!add_peer_tls_capability_required(&default_sites));

        let custom_sites = vec![
            default_sites[0].clone(),
            PeerSite {
                endpoint: "https://custom.example.com".to_string(),
                skip_tls_verify: true,
                ..Default::default()
            },
        ];
        assert!(add_peer_tls_capability_required(&custom_sites));
        assert_eq!(peer_tls_capability_probe_sites(&custom_sites).len(), 2);

        let current = peer("remote", "https://remote.example.com");
        let changed = PeerInfo {
            skip_tls_verify: true,
            ..current.clone()
        };
        assert!(edit_peer_tls_capability_required(Some(&current), &changed));
        assert!(!edit_peer_tls_capability_required(Some(&changed), &changed));
        assert!(!edit_peer_tls_capability_required(Some(&changed), &current));
    }

    #[test]
    fn test_tls_only_edit_uses_pending_overlay_without_mutating_committed_peer() {
        let committed = PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        };
        let proposed = PeerInfo {
            skip_tls_verify: true,
            ..committed.clone()
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([("remote".to_string(), committed)]),
            ..Default::default()
        };
        let pending = PendingEndpointRefresh {
            id: "refresh-tls".to_string(),
            peer: proposed,
            ..Default::default()
        };

        assert!(peer_endpoint_refresh_requested(&state, &pending.peer));
        let target_state = endpoint_refresh_target_state(&state, &pending);
        assert!(!state.peers["remote"].skip_tls_verify);
        assert!(target_state.peers["remote"].skip_tls_verify);
    }

    #[test]
    fn test_pending_endpoint_refresh_retry_summary_redacts_pem() {
        let pem = "-----BEGIN CERTIFICATE-----\nsecret-marker\n-----END CERTIFICATE-----";
        let mut state = SiteReplicationState::default();
        set_pending_endpoint_refresh(
            &mut state,
            PendingEndpointRefresh {
                id: "refresh-pem".to_string(),
                peer: PeerInfo {
                    deployment_id: "remote".to_string(),
                    ca_cert_pem: pem.to_string(),
                    ..peer("remote", "https://remote.example.com")
                },
                ..Default::default()
            },
        )
        .expect("set pending endpoint refresh");

        assert_eq!(
            state
                .pending_endpoint_refresh
                .as_ref()
                .expect("dedicated pending")
                .peer
                .ca_cert_pem,
            pem
        );
        assert!(
            state
                .retry_queue
                .iter()
                .all(|event| !event.last_error.contains("secret-marker"))
        );
        state.pending_endpoint_refresh = None;
        assert!(pending_endpoint_refresh(&state).is_none(), "safe summaries are not pending JSON");
    }

    #[test]
    fn test_pending_endpoint_refresh_ack_merge_is_monotonic() {
        let latest = PendingEndpointRefresh {
            id: "refresh-acks".to_string(),
            peer: PeerInfo {
                deployment_id: "remote".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
            acked_deployment_ids: BTreeSet::from(["peer-a".to_string()]),
            ..Default::default()
        };
        let stale = PendingEndpointRefresh {
            acked_deployment_ids: BTreeSet::new(),
            ..latest.clone()
        };
        let state = SiteReplicationState {
            pending_endpoint_refresh: Some(latest),
            ..Default::default()
        };

        let merged = merge_pending_endpoint_refresh(&state, &stale, ["peer-b".to_string()]).expect("merge ACKs");
        assert_eq!(merged.acked_deployment_ids, BTreeSet::from(["peer-a".to_string(), "peer-b".to_string()]));
    }

    /// A refresh that cannot finish used to take the whole heavyweight pass
    /// with it, including the retry drain, so an unreachable peer froze IAM
    /// and bucket replay to every healthy peer as well. The bucket reconciler
    /// still waits - it rewrites the topology the refresh is changing - but
    /// the drain must run.
    #[test]
    fn a_pending_endpoint_refresh_still_drains_the_retry_queue() {
        let source = include_str!("site_replication.rs");
        let body = source
            .split("fn reconcile_site_replication_wiring()")
            .nth(1)
            .and_then(|rest| rest.split("async fn send_site_replication_bootstrap_plan").next())
            .expect("reconcile function body");
        let refresh_arm = body
            .split("resume_pending_endpoint_refresh(")
            .nth(1)
            .and_then(|rest| rest.split("A wedged rotation").next())
            .expect("endpoint refresh arm");

        assert!(
            refresh_arm.contains("drain_site_replication_retry_queue().await;"),
            "a pending endpoint refresh must not stall replay to the healthy peers"
        );
        assert!(
            !refresh_arm.contains("reconcile_site_replication_buckets"),
            "bucket wiring still waits for the refresh to settle"
        );
    }

    #[test]
    fn reconcile_redrives_a_pending_endpoint_refresh() {
        let source = include_str!("site_replication.rs");
        let body = source
            .split("fn reconcile_site_replication_wiring()")
            .nth(1)
            .and_then(|rest| rest.split("async fn send_site_replication_bootstrap_plan").next())
            .expect("reconcile function body");

        assert!(
            body.contains("resume_pending_endpoint_refresh"),
            "the heavyweight reconcile tick must resume a persisted endpoint refresh"
        );
    }

    #[test]
    fn test_internal_endpoint_refresh_retry_is_strictly_idempotent() {
        let committed = PeerInfo {
            deployment_id: "remote".to_string(),
            skip_tls_verify: true,
            ..peer("remote", "https://remote.example.com")
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([("remote".to_string(), committed.clone())]),
            ..Default::default()
        };

        assert!(internal_endpoint_refresh_already_committed(&state, &committed));
        assert!(!internal_endpoint_refresh_already_committed(
            &state,
            &PeerInfo {
                deployment_id: "other".to_string(),
                ..committed.clone()
            }
        ));
        assert!(!internal_endpoint_refresh_already_committed(
            &state,
            &PeerInfo {
                skip_tls_verify: false,
                ..committed
            }
        ));
    }

    #[tokio::test]
    async fn test_wrong_proposed_ca_fails_before_committed_state_changes() {
        temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
            let server_identity = test_tls_identity();
            let wrong_identity = test_tls_identity();
            let (endpoint, server) = spawn_recording_tls_server(
                &server_identity,
                b"HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 16\r\nconnection: close\r\n\r\n{\"success\":true}",
            )
            .await;
            let committed = PeerInfo {
                deployment_id: "remote".to_string(),
                ..peer("remote", &endpoint)
            };
            let proposed = PeerInfo {
                ca_cert_pem: wrong_identity.cert_pem,
                ..committed.clone()
            };
            let state = SiteReplicationState {
                peers: BTreeMap::from([("remote".to_string(), committed.clone())]),
                ..Default::default()
            };

            assert!(probe_proposed_peer_tls_transport(&proposed, "access", "secret").await.is_err());
            assert_eq!(state.peers["remote"].ca_cert_pem, committed.ca_cert_pem);
            assert!(state.pending_endpoint_refresh.is_none());
            assert!(server.await.expect("wrong-CA server task").is_none());
        })
        .await;
    }

    #[test]
    fn test_peer_tls_capability_query_is_supported_and_legacy_response_fails_closed() {
        let remote = peer("remote", "https://remote.example.com");

        assert!(peer_edit_capability_supported("peer-tls-settings"));
        assert!(peer_edit_capability_supported("endpoint-target-refresh"));
        assert!(peer_edit_capability_supported("derived-rule-contract"));
        assert!(!peer_edit_capability_supported("unknown"));
        assert!(peer_capability_response_supported(&remote, StatusCode::OK, br#"{"success":true}"#).expect("supported"));
        assert!(!peer_capability_response_supported(&remote, StatusCode::NOT_FOUND, b"").expect("legacy peer"));
    }

    /// P1-15 PR2: the add's finalize fan-out delivers peer edits after its
    /// state transaction has been released — nothing may hold the state-object
    /// lock across peer traffic. Ordering therefore rests entirely on the
    /// generation allocated in that commit: an unstamped delivery is applied
    /// by the receiver in arrival order, which is what the removed process
    /// guard used to paper over (and never could across two nodes).
    #[test]
    fn add_handler_fans_out_peer_edits_under_the_committed_generation() {
        let src = include_str!("site_replication.rs");
        let add = src
            .split("impl Operation for SiteReplicationAddHandler")
            .nth(1)
            .and_then(|rest| rest.split("pub struct SiteReplicationRemoveHandler").next())
            .expect("add handler block");

        assert!(
            add.contains("next_peer_edit_generation"),
            "the add must allocate a fan-out generation (inside the committing transaction)"
        );
        assert!(
            add.contains("peer_edit_path_with_fence"),
            "the add's finalize fan-out must carry the committed generation fence"
        );
        assert!(
            !add.contains("SITE_REPLICATION_PEER_EDIT_PATH"),
            "the finalize fan-out must not fall back to the unstamped peer-edit path"
        );
    }

    #[test]
    fn add_admission_starts_before_preflight_and_rejects_bucket_set_changes() {
        let expected = HashSet::from(["remote-owned".to_string(), "shared".to_string()]);
        let present = HashSet::from(["shared".to_string()]);

        let err = ensure_add_bucket_set_matches_preflight(&expected, &present)
            .expect_err("a missing bootstrap bucket must reject the topology commit");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

        let present = HashSet::from([
            "remote-owned".to_string(),
            "shared".to_string(),
            "created-during-add".to_string(),
        ]);
        let err = ensure_add_bucket_set_matches_preflight(&expected, &present)
            .expect_err("a bucket created during add must reject the topology commit");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

        let src = include_str!("site_replication.rs");
        let add = src
            .split("impl Operation for SiteReplicationAddHandler")
            .nth(1)
            .and_then(|rest| rest.split("pub struct SiteReplicationRemoveHandler").next())
            .expect("add handler block");
        let admission = add
            .find("with_site_replication_bucket_mutation_admission_lock")
            .expect("distributed mutation admission");
        let preflight = add.find("add_preflight_infos").expect("bucket preflight");
        let validation = add
            .find("ensure_add_bucket_set_matches_preflight")
            .expect("bucket-set validation");
        let commit = add.find("adopt_add_commit_state").expect("topology commit");
        assert!(admission < preflight && preflight < validation && validation < commit);
    }

    #[test]
    fn test_tls_capability_gates_run_before_add_or_edit_state_side_effects() {
        let src = include_str!("site_replication.rs");
        let add = src
            .split("impl Operation for SiteReplicationAddHandler")
            .nth(1)
            .and_then(|rest| rest.split("pub struct SiteReplicationRemoveHandler").next())
            .expect("add handler block");
        let edit = src
            .split("impl Operation for SiteReplicationEditHandler")
            .nth(1)
            .and_then(|rest| rest.split("pub struct SRPeerEditCapabilitiesHandler").next())
            .expect("edit handler block");

        assert!(
            add.find("require_add_peer_tls_capability").expect("add capability gate")
                < add
                    .find("ensure_site_replicator_service_account")
                    .expect("service-account creation"),
            "add capability gate must run before service-account creation"
        );
        assert!(
            edit.find("require_edit_peer_tls_capability").expect("edit capability gate")
                < edit.find("set_pending_endpoint_refresh").expect("pending state write"),
            "edit capability gate must run before pending state is recorded"
        );
        assert!(
            edit.find("require_edit_peer_tls_capability").expect("edit capability gate")
                < edit.find("update_site_replication_state(").expect("state commit"),
            "edit capability gate must run before the state is committed"
        );
    }

    #[derive(Clone, Default)]
    struct LegacyPeerTestState {
        requests: Arc<StdMutex<Vec<String>>>,
        minio_operation_supported: Arc<AtomicBool>,
    }

    async fn legacy_peer_test_handler(
        State(state): State<LegacyPeerTestState>,
        method: Method,
        uri: Uri,
    ) -> (StatusCode, String) {
        state
            .requests
            .lock()
            .expect("legacy peer request log")
            .push(format!("{method} {}", uri.path_and_query().map_or("/", |value| value.as_str())));
        match (method, uri.path()) {
            (Method::GET, "/minio/admin/v3/site-replication/metainfo") => {
                (StatusCode::OK, r#"{"Buckets":{"photos":{}}}"#.to_string())
            }
            (Method::PUT, "/minio/admin/v3/site-replication/peer/edit") => (StatusCode::OK, String::new()),
            (Method::PUT, "/minio/admin/v3/site-replication/peer/bucket-ops")
                if !uri
                    .query()
                    .is_some_and(|query| query.contains("operation=ConfigureReplication"))
                    || state.minio_operation_supported.load(Ordering::Relaxed) =>
            {
                (StatusCode::OK, String::new())
            }
            _ => (StatusCode::NOT_FOUND, String::new()),
        }
    }

    #[tokio::test]
    #[serial]
    async fn legacy_endpoint_refresh_executes_peer_edit_and_bucket_repair() {
        temp_env::async_with_vars(
            [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))],
            legacy_endpoint_refresh_executes_peer_edit_and_bucket_repair_inner(),
        )
        .await;
    }

    async fn legacy_endpoint_refresh_executes_peer_edit_and_bucket_repair_inner() {
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("bind legacy peer test server: {err}"),
        };
        let endpoint = format!("http://{}", listener.local_addr().expect("legacy peer test address"));
        let state = LegacyPeerTestState::default();
        state.minio_operation_supported.store(true, Ordering::Relaxed);
        let requests = state.requests.clone();
        let minio_operation_supported = state.minio_operation_supported.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().fallback(any(legacy_peer_test_handler)).with_state(state))
                .await
                .expect("serve legacy peer test requests");
        });

        let target = PeerInfo {
            deployment_id: "remote".to_string(),
            endpoint: endpoint.clone(),
            ..Default::default()
        };
        let pending = PendingEndpointRefresh {
            id: "refresh-legacy".to_string(),
            peer: PeerInfo {
                deployment_id: "remote".to_string(),
                endpoint,
                ..Default::default()
            },
            ..Default::default()
        };

        refresh_legacy_peer_bucket_targets(&target, &pending, "site-replicator-0", "test-secret")
            .await
            .expect("legacy peer endpoint refresh");
        assert_eq!(
            *requests.lock().expect("legacy peer request log"),
            vec![
                "PUT /minio/admin/v3/site-replication/peer/edit".to_string(),
                "GET /minio/admin/v3/site-replication/metainfo?buckets=true".to_string(),
                "PUT /minio/admin/v3/site-replication/peer/bucket-ops?bucket=photos&operation=ConfigureReplication".to_string(),
            ]
        );

        requests.lock().expect("legacy peer request log").clear();
        minio_operation_supported.store(false, Ordering::Relaxed);
        refresh_legacy_peer_bucket_targets(&target, &pending, "site-replicator-0", "test-secret")
            .await
            .expect("legacy RustFS peer endpoint refresh");
        server.abort();
        assert_eq!(
            *requests.lock().expect("legacy peer request log"),
            vec![
                "PUT /minio/admin/v3/site-replication/peer/edit".to_string(),
                "GET /minio/admin/v3/site-replication/metainfo?buckets=true".to_string(),
                "PUT /minio/admin/v3/site-replication/peer/bucket-ops?bucket=photos&operation=ConfigureReplication".to_string(),
                "PUT /minio/admin/v3/site-replication/peer/bucket-ops?bucket=photos&operation=configure-replication".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn test_site_replicator_service_account_policy_allows_peer_and_object_replication() {
        let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
        let groups: Option<Vec<String>> = None;
        let claims = HashMap::new();
        let conditions = HashMap::new();

        let operation_args = rustfs_policy::policy::Args {
            account: SITE_REPLICATOR_SERVICE_ACCOUNT,
            groups: &groups,
            action: Action::AdminAction(AdminAction::SiteReplicationOperationAction),
            conditions: &conditions,
            is_owner: false,
            claims: &claims,
            deny_only: false,
            bucket: "",
            object: "",
        };
        assert!(policy.is_allowed(&operation_args).await);

        let info_args = rustfs_policy::policy::Args {
            action: Action::AdminAction(AdminAction::SiteReplicationInfoAction),
            ..operation_args
        };
        assert!(policy.is_allowed(&info_args).await);

        let replicate_object_args = rustfs_policy::policy::Args {
            action: Action::S3Action(S3Action::ReplicateObjectAction),
            bucket: "photos",
            object: "image.jpg",
            ..operation_args
        };
        assert!(policy.is_allowed(&replicate_object_args).await);

        let put_object_args = rustfs_policy::policy::Args {
            action: Action::S3Action(S3Action::PutObjectAction),
            ..replicate_object_args
        };
        assert!(policy.is_allowed(&put_object_args).await);

        let get_versioning_args = rustfs_policy::policy::Args {
            action: Action::S3Action(S3Action::GetBucketVersioningAction),
            bucket: "photos",
            object: "",
            ..operation_args
        };
        assert!(policy.is_allowed(&get_versioning_args).await);

        let add_args = rustfs_policy::policy::Args {
            action: Action::AdminAction(AdminAction::SiteReplicationAddAction),
            ..operation_args
        };
        assert!(policy.is_allowed(&add_args).await);

        let remove_args = rustfs_policy::policy::Args {
            action: Action::AdminAction(AdminAction::SiteReplicationRemoveAction),
            ..operation_args
        };
        assert!(policy.is_allowed(&remove_args).await);

        let resync_args = rustfs_policy::policy::Args {
            action: Action::AdminAction(AdminAction::SiteReplicationResyncAction),
            ..operation_args
        };
        assert!(!policy.is_allowed(&resync_args).await);

        let put_policy_args = rustfs_policy::policy::Args {
            action: Action::S3Action(S3Action::PutBucketPolicyAction),
            bucket: "photos",
            object: "",
            ..operation_args
        };
        assert!(!policy.is_allowed(&put_policy_args).await);
    }

    // A replicated force-delete (Console folder delete, `x-rustfs-force-delete: true`) is rejected by the
    // peer with AccessDenied unless the replication account names `s3:ForceDeleteObject` explicitly.
    #[tokio::test]
    async fn test_site_replicator_policy_allows_force_delete_replication() {
        let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
        assert!(site_replicator_policy_is_current(Some(&policy)).await);
    }

    // Accounts created before the action was added keep their stored policy until the reconciler refreshes it.
    #[tokio::test]
    async fn test_outdated_site_replicator_policy_is_not_treated_as_current() {
        assert!(!site_replicator_policy_is_current(None).await);

        let outdated: Policy = serde_json::from_value(serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3:DeleteObject", "s3:DeleteObjectVersion", "s3:ReplicateDelete", "s3:*"],
                "Resource": ["arn:aws:s3:::*/*"]
            }]
        }))
        .expect("outdated policy should parse");
        assert!(!site_replicator_policy_is_current(Some(&outdated)).await);
    }

    // With SSE key-policy enforcement on, the receiving site authorizes a replica PUT of an SSE-KMS object
    // against the key it resolves to, so the replication account needs kms:GenerateDataKey on every key.
    // It must not hold kms:Decrypt: reads proxied to a peer run as this account.
    #[tokio::test]
    async fn test_site_replicator_policy_allows_sse_kms_replica_writes_only() {
        use rustfs_policy::policy::action::KmsAction;

        let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
        let groups: Option<Vec<String>> = None;
        let claims = HashMap::new();
        let conditions = HashMap::new();
        let generate = rustfs_policy::policy::Args {
            account: SITE_REPLICATOR_SERVICE_ACCOUNT,
            groups: &groups,
            action: Action::KmsAction(KmsAction::GenerateDataKeyAction),
            conditions: &conditions,
            is_owner: false,
            claims: &claims,
            deny_only: false,
            bucket: "",
            object: "74e5921e-107a-4584-bfda-a5dadeb3e13e",
        };
        assert!(policy.is_allowed(&generate).await);

        for action in [
            KmsAction::DecryptAction,
            KmsAction::DisableKeyAction,
            KmsAction::DeleteKeyAction,
        ] {
            let args = rustfs_policy::policy::Args {
                action: Action::KmsAction(action),
                ..generate
            };
            assert!(!policy.is_allowed(&args).await, "site replicator must not hold {action:?}");
        }
    }

    // An account whose stored policy predates the KMS grant is refreshed by the reconciler.
    #[tokio::test]
    async fn test_site_replicator_policy_without_kms_grant_is_not_current() {
        let mut value = serde_json::to_value(site_replicator_service_account_policy().expect("policy should parse"))
            .expect("policy should serialize");
        let statements = value["Statement"].as_array_mut().expect("statements");
        let before = statements.len();
        statements.retain(|statement| !statement["Action"].to_string().contains("kms:"));
        assert_eq!(statements.len(), before - 1, "exactly the KMS statement is removed");
        let without_kms: Policy = serde_json::from_value(value).expect("policy without KMS grant should parse");
        assert!(!site_replicator_policy_is_current(Some(&without_kms)).await);
    }

    // The replication service account must be able to carry object-lock metadata to the peer.
    // Without these actions the peer answers AccessDenied for any replicated object that has
    // retention or a legal hold, so a WORM-protected object never reaches the replica at all,
    // and a retention change made after upload never propagates.
    #[tokio::test]
    async fn test_site_replicator_policy_allows_object_lock_replication() {
        let policy = site_replicator_service_account_policy().expect("site replicator policy should parse");
        let groups: Option<Vec<String>> = None;
        let claims = HashMap::new();
        let conditions = HashMap::new();

        let base_args = rustfs_policy::policy::Args {
            account: SITE_REPLICATOR_SERVICE_ACCOUNT,
            groups: &groups,
            action: Action::S3Action(S3Action::PutObjectRetentionAction),
            conditions: &conditions,
            is_owner: false,
            claims: &claims,
            deny_only: false,
            bucket: "photos",
            object: "image.jpg",
        };

        for action in [
            S3Action::PutObjectRetentionAction,
            S3Action::GetObjectRetentionAction,
            S3Action::PutObjectLegalHoldAction,
            S3Action::GetObjectLegalHoldAction,
        ] {
            let args = rustfs_policy::policy::Args {
                action: Action::S3Action(action),
                ..base_args
            };
            assert!(
                policy.is_allowed(&args).await,
                "site replicator must be allowed to replicate object-lock metadata: {action:?}"
            );
        }

        // Governance bypass stays denied: replication must not be able to erase a retained
        // version on the peer.
        // The receiving site lets a replicated version purge, or a replicated change that weakens
        // GOVERNANCE retention, through only when the caller itself holds the bypass action;
        // replication forwards no bypass header. Without it a version deleted on the source with an
        // authorized bypass is refused by the peer and the sites stay diverged until the lock lapses
        // (rustfs/rustfs#6850).
        let bypass_args = rustfs_policy::policy::Args {
            action: Action::S3Action(S3Action::BypassGovernanceRetentionAction),
            ..base_args
        };
        assert!(
            policy.is_allowed(&bypass_args).await,
            "site replicator must hold governance bypass on objects to replicate a bypass-authorized version purge"
        );
        // The grant is on objects only, as the action is evaluated: a bucket-level resource gets nothing.
        let bypass_on_bucket = rustfs_policy::policy::Args {
            object: "",
            ..bypass_args
        };
        assert!(
            !policy.is_allowed(&bypass_on_bucket).await,
            "governance bypass is granted on object resources only"
        );
    }

    /// The shipped replicator policy with the governance-bypass action taken out: what a site that
    /// created the account before the grant existed still has in IAM.
    fn site_replicator_policy_without_governance_bypass() -> Policy {
        let mut value = serde_json::to_value(site_replicator_service_account_policy().expect("policy should parse"))
            .expect("policy should serialize");
        let mut removed = 0;
        for statement in value["Statement"].as_array_mut().expect("statements") {
            let actions = statement["Action"].as_array_mut().expect("actions");
            let before = actions.len();
            actions.retain(|action| action != "s3:BypassGovernanceRetention");
            removed += before - actions.len();
        }
        assert_eq!(removed, 1, "exactly the governance-bypass action is removed");
        serde_json::from_value(value).expect("policy without governance bypass should parse")
    }

    // An account whose stored policy predates the governance-bypass grant is refreshed by the reconciler.
    #[tokio::test]
    async fn test_site_replicator_policy_without_governance_bypass_is_not_current() {
        let shipped = site_replicator_service_account_policy().expect("policy should parse");
        assert!(site_replicator_policy_is_current(Some(&shipped)).await);

        let without_bypass = site_replicator_policy_without_governance_bypass();

        // Everything else the stored policy granted before is still there, so only the missing
        // governance bypass can make it stale.
        let groups: Option<Vec<String>> = None;
        let claims = HashMap::new();
        let conditions = HashMap::new();
        let force_delete = rustfs_policy::policy::Args {
            account: SITE_REPLICATOR_SERVICE_ACCOUNT,
            groups: &groups,
            action: Action::S3Action(S3Action::ForceDeleteObjectAction),
            conditions: &conditions,
            is_owner: false,
            claims: &claims,
            deny_only: false,
            bucket: "photos",
            object: "image.jpg",
        };
        let generate_data_key = rustfs_policy::policy::Args {
            action: Action::KmsAction(rustfs_policy::policy::action::KmsAction::GenerateDataKeyAction),
            bucket: "",
            object: "any-key",
            ..force_delete
        };
        assert!(without_bypass.is_allowed(&force_delete).await);
        assert!(without_bypass.is_allowed(&generate_data_key).await);

        assert!(!site_replicator_policy_is_current(Some(&without_bypass)).await);
    }

    /// The IAM decision the receiving site makes when it probes `s3:BypassGovernanceRetention` for a
    /// replicated version purge signed by the replicator account, taken from the stored credentials.
    async fn stored_site_replicator_may_bypass_governance() -> bool {
        let iam = current_iam_handle().expect("test IAM");
        let stored = iam
            .check_key(SITE_REPLICATOR_SERVICE_ACCOUNT)
            .await
            .expect("replicator credentials should load")
            .0
            .expect("replicator credentials should exist")
            .credentials;
        let (credentials, is_owner) = crate::auth::check_key_valid(&stored.session_token, &stored.access_key)
            .await
            .expect("replicator credentials should validate");
        assert!(!is_owner, "the replicator account is decided by its embedded policy, not as the owner");
        let claims = credentials.claims.clone().unwrap_or_default();
        let conditions = HashMap::new();
        iam.is_allowed(&rustfs_policy::policy::Args {
            account: &credentials.access_key,
            groups: &credentials.groups,
            action: Action::S3Action(S3Action::BypassGovernanceRetentionAction),
            conditions: &conditions,
            is_owner,
            claims: &claims,
            deny_only: false,
            bucket: "photos",
            object: "image.jpg",
        })
        .await
    }

    // A site upgraded from a build without the governance-bypass grant keeps the old policy in IAM, so
    // its peers' bypass-authorized version purges are still refused. The reconcile pass has to rewrite
    // the stored policy without an operator re-running `replicate add`.
    #[tokio::test]
    #[serial]
    async fn durable_iam_state_reconcile_grants_governance_bypass_to_a_stale_site_replicator_account() {
        publish_ready_iam_context().await;
        let iam = current_iam_handle().expect("test IAM");
        let root = rustfs_credentials::get_global_action_cred()
            .expect("root credentials should be published")
            .access_key;

        let _ = iam.delete_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT, false).await;
        iam.new_service_account(
            &root,
            None,
            rustfs_iam::sys::NewServiceAccountOpts {
                session_policy: Some(site_replicator_policy_without_governance_bypass()),
                access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                secret_key: "stale-replicator-secret-123".to_string(),
                allow_site_replicator_account: true,
                ..Default::default()
            },
        )
        .await
        .expect("create the replicator account with its pre-grant policy");
        save_site_replication_state(&SiteReplicationState {
            service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            service_account_parent: root.clone(),
            peers: BTreeMap::from([
                (
                    "site-a".to_string(),
                    PeerInfo {
                        deployment_id: "site-a".to_string(),
                        ..peer("site-a", "https://a.example:9000")
                    },
                ),
                (
                    "site-b".to_string(),
                    PeerInfo {
                        deployment_id: "site-b".to_string(),
                        ..peer("site-b", "https://b.example:9000")
                    },
                ),
            ]),
            ..Default::default()
        })
        .await
        .expect("seed enabled site replication state");
        assert!(
            !stored_site_replicator_may_bypass_governance().await,
            "the pre-grant stored policy must refuse the governance-bypass probe"
        );

        reconcile_site_replicator_service_account()
            .await
            .expect("reconcile the replicator account");

        let (credentials, stored_policy) = iam
            .get_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT)
            .await
            .expect("replicator account");
        assert_eq!(credentials.parent_user, root, "an in-place policy refresh keeps the parent binding");
        assert!(site_replicator_policy_is_current(stored_policy.as_ref()).await);
        assert!(
            stored_site_replicator_may_bypass_governance().await,
            "the refreshed account must pass the governance-bypass probe"
        );

        iam.delete_service_account(SITE_REPLICATOR_SERVICE_ACCOUNT, false)
            .await
            .expect("remove the replicator account");
        clear_seeded_state().await;
    }

    #[test]
    fn test_sr_peer_edit_handler_uses_site_replication_operation_action() {
        let src = include_str!("site_replication.rs");
        let handler_block = src
            .split("impl Operation for SRPeerEditHandler")
            .nth(1)
            .and_then(|rest| rest.split("pub struct SRPeerRemoveHandler").next())
            .expect("SRPeerEditHandler block should exist");

        assert!(
            handler_block
                .contains("validate_site_replication_admin_request(&req, AdminAction::SiteReplicationOperationAction).await?;"),
            "SRPeerEditHandler should authorize internal peer edits with SiteReplicationOperationAction"
        );
        assert!(
            !handler_block
                .contains("validate_site_replication_admin_request(&req, AdminAction::SiteReplicationAddAction).await?;"),
            "SRPeerEditHandler must not require SiteReplicationAddAction for internal peer edits"
        );
        // P1-15 review follow-up: the ordering fence is only worth anything if
        // the handler both rejects a superseded delivery and raises the mark it
        // rejects against — dropping either half silently restores
        // last-writer-wins between two nodes of the sending site.
        assert!(
            handler_block.contains("peer_edit_delivery_is_stale(state, origin, *generation)"),
            "SRPeerEditHandler must reject peer edits a newer generation already superseded"
        );
        assert!(
            handler_block.contains("record_applied_peer_edit_generation(state, origin, *generation);"),
            "SRPeerEditHandler must record the applied generation so later stale deliveries are recognised"
        );
        // Fence hardening: origin and generation are self-reported by a
        // caller the shared service account cannot identify, so the handler
        // must admit the fence against the same state it gates. An origin
        // removed while a retry was in flight is acknowledged without
        // applying the stale body; otherwise it could recreate topology.
        assert!(
            handler_block.contains(
                "Some(fence) if peer_edit_fence_is_admissible(state, &local_peer.deployment_id, &fence) => Some(fence)"
            ),
            "SRPeerEditHandler must admit a fence only through peer_edit_fence_is_admissible inside the state transaction"
        );
        assert!(
            handler_block.contains("Some(_) => return Ok(StateCommit::Unchanged(PeerEditOutcome::Acked))"),
            "SRPeerEditHandler must not apply a fenced edit after its origin leaves the current topology"
        );
        // P1-15 PR2: both halves of the fence and the edit they fence share
        // ONE transaction. Checking the fence against a state read outside the
        // lock would let the check pass on one snapshot and the write land on
        // another — which is the interleaving the fence exists to reject.
        assert!(
            handler_block.contains("update_site_replication_state_when_changed(move |state| {"),
            "SRPeerEditHandler must take the fence decision inside the state transaction"
        );
        assert!(
            !handler_block.contains("save_site_replication_state("),
            "SRPeerEditHandler must not write the state outside the transaction boundary"
        );

        let sender_block = src
            .split("impl Operation for SiteReplicationEditHandler")
            .nth(1)
            .and_then(|rest| rest.split("pub struct SRPeerEditCapabilitiesHandler").next())
            .expect("SiteReplicationEditHandler block should exist");
        assert!(
            sender_block.contains("Ok((next_peer_edit_generation(state), peers_to_send))"),
            "the edit handler must allocate the generation inside the committed state, not outside the lock"
        );
    }

    #[test]
    fn test_peer_routes_accept_only_the_site_replicator_account() {
        let operator = rustfs_credentials::Credentials {
            access_key: "sr-operator".to_string(),
            ..Default::default()
        };
        let replicator = rustfs_credentials::Credentials {
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            ..Default::default()
        };

        // Disabled site: nobody is accepted, including the replicator account.
        let unconfigured = SiteReplicationState::default();
        assert_eq!(
            require_site_replicator_on_peer_route(&operator, &unconfigured)
                .expect_err("operator must be refused on an unconfigured site")
                .code(),
            &S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            require_site_replicator_on_peer_route(&replicator, &unconfigured)
                .expect_err("replicator must be refused on an unconfigured site")
                .code(),
            &S3ErrorCode::InvalidRequest
        );

        let enabled_peers = BTreeMap::from([
            (
                "local".to_string(),
                PeerInfo {
                    deployment_id: "local".to_string(),
                    ..peer("local", "http://local:9000")
                },
            ),
            (
                "remote".to_string(),
                PeerInfo {
                    deployment_id: "remote".to_string(),
                    ..peer("remote", "http://remote:9000")
                },
            ),
        ]);

        // Enabled peers without a configured service account fail closed.
        let missing_service_account = SiteReplicationState {
            peers: enabled_peers.clone(),
            ..Default::default()
        };
        assert_eq!(
            require_site_replicator_on_peer_route(&replicator, &missing_service_account)
                .expect_err("empty service account must fail closed")
                .code(),
            &S3ErrorCode::InvalidRequest
        );

        let enabled = SiteReplicationState {
            service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            peers: enabled_peers.clone(),
            ..Default::default()
        };
        assert!(enabled.enabled());
        assert_eq!(
            require_site_replicator_on_peer_route(&operator, &enabled)
                .expect_err("non-replicator user must be refused on an enabled site")
                .code(),
            &S3ErrorCode::AccessDenied
        );
        require_site_replicator_on_peer_route(&replicator, &enabled).expect("replicator account must be accepted");

        // During a rotation window from a legacy access key, both the current
        // and pending target replicator keys are accepted, while other callers stay denied.
        let rotating = SiteReplicationState {
            service_account_access_key: "legacy-replicator".to_string(),
            peers: enabled_peers,
            pending_rotation: Some(PendingRotation {
                access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let legacy = rustfs_credentials::Credentials {
            access_key: "legacy-replicator".to_string(),
            ..Default::default()
        };
        require_site_replicator_on_peer_route(&legacy, &rotating).expect("current replicator key stays accepted");
        require_site_replicator_on_peer_route(&replicator, &rotating).expect("pending rotation target key is accepted");
        assert_eq!(
            require_site_replicator_on_peer_route(&operator, &rotating)
                .expect_err("unrelated operator stays denied during rotation")
                .code(),
            &S3ErrorCode::AccessDenied
        );
    }

    #[tokio::test]
    #[serial]
    async fn test_peer_bucket_ops_guard_preserves_bootstrap_window_for_replicator_only() {
        let operator = rustfs_credentials::Credentials {
            access_key: "sr-operator".to_string(),
            ..Default::default()
        };
        let replicator = rustfs_credentials::Credentials {
            access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            ..Default::default()
        };
        let disabled = SiteReplicationState::default();

        // Outside an add window, disabled sites refuse everyone.
        assert_eq!(
            require_site_replicator_on_peer_bucket_ops(&replicator, &disabled, "photos", "make-with-versioning", None)
                .expect_err("disabled site outside add window must fail")
                .code(),
            &S3ErrorCode::InvalidRequest
        );

        // During an initial add window, valid bootstrap callbacks are allowed
        // ONLY for the site replicator account, never for other callers.
        {
            let lifecycle = SiteReplicationLifecycleGuard::acquire()
                .await
                .expect("acquire lifecycle guard");
            let guard = SiteReplicationAddInProgressGuard::start(lifecycle, HashSet::from(["legacy-bucket".to_string()]))
                .expect("start add bootstrap guard");
            let token = guard.token.to_string();

            assert_eq!(
                require_site_replicator_on_peer_bucket_ops(&operator, &disabled, "photos", "make-with-versioning", Some(&token))
                    .expect_err("non-replicator caller must be denied even with bootstrap token")
                    .code(),
                &S3ErrorCode::AccessDenied
            );
            assert_eq!(
                require_site_replicator_on_peer_bucket_ops(&operator, &disabled, "legacy-bucket", "make-with-versioning", None)
                    .expect_err("non-replicator caller must be denied on legacy bootstrap fallback")
                    .code(),
                &S3ErrorCode::AccessDenied
            );
            require_site_replicator_on_peer_bucket_ops(&replicator, &disabled, "photos", "make-with-versioning", Some(&token))
                .expect("replicator bootstrap callback with valid token must be accepted");
            require_site_replicator_on_peer_bucket_ops(&replicator, &disabled, "legacy-bucket", "configure-replication", None)
                .expect("replicator legacy bootstrap callback must be accepted");
            assert_eq!(
                require_site_replicator_on_peer_bucket_ops(&replicator, &disabled, "photos", "force-delete-bucket", Some(&token))
                    .expect_err("destructive op must never pass bootstrap window")
                    .code(),
                &S3ErrorCode::InvalidRequest
            );
        }

        // Enabled site rejects non-replicator callers with AccessDenied and accepts replicator.
        let enabled = SiteReplicationState {
            service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
            peers: BTreeMap::from([
                (
                    "local".to_string(),
                    PeerInfo {
                        deployment_id: "local".to_string(),
                        ..peer("local", "http://local:9000")
                    },
                ),
                (
                    "remote".to_string(),
                    PeerInfo {
                        deployment_id: "remote".to_string(),
                        ..peer("remote", "http://remote:9000")
                    },
                ),
            ]),
            ..Default::default()
        };
        assert_eq!(
            require_site_replicator_on_peer_bucket_ops(&operator, &enabled, "photos", "force-delete-bucket", None)
                .expect_err("operator must be denied on enabled peer/bucket-ops")
                .code(),
            &S3ErrorCode::AccessDenied
        );
        require_site_replicator_on_peer_bucket_ops(&replicator, &enabled, "photos", "force-delete-bucket", None)
            .expect("replicator must be accepted on enabled peer/bucket-ops");
    }

    #[test]
    #[serial]
    fn test_peer_handlers_reject_non_replicator_site_replication_operation_holder() {
        crate::app::gating_test_env::run_large_stack_test("sr-peer-routes-authz", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
            use rustfs_iam::store::{Store as _, UserType};
            use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
            use rustfs_policy::policy::Policy;
            use std::sync::Arc;

            struct ReadyIam(Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>);
            impl IamInterface for ReadyIam {
                fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>> {
                    Arc::clone(&self.0)
                }
                fn is_ready(&self) -> bool {
                    true
                }
            }
            struct TestKms;
            impl KmsInterface for TestKms {
                fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                    Arc::new(rustfs_kms::KmsServiceManager::new())
                }
            }

            let previous = crate::runtime_sources::current_app_context();
            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    serde_json::json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .expect("seed IAM format");

            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.expect("init IAM");
            let operator_key = "sr-operator";
            let operator_secret = "sr-operator-secret";
            iam.create_user(
                operator_key,
                &AddOrUpdateUserReq {
                    secret_key: operator_secret.to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create operator");
            iam.set_policy(
                "sr-op-only",
                Policy::parse_config(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:SiteReplicationOperation"]}]}"#,
                )
                .expect("parse policy"),
            )
            .await
            .expect("store policy");
            iam.policy_db_set(operator_key, UserType::Reg, false, "sr-op-only")
                .await
                .expect("attach policy");

            let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(iam)), Arc::new(TestKms)));
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "sr-test-root".to_owned(),
                secret_key: "sr-test-root-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            publish_test_app_context(context);

            let make_req = |uri: &str, body: &str| {
                TestRequest::new(Method::PUT, uri)
                    .credentials(operator_key, operator_secret, None)
                    .body(body.to_owned())
                    .build()
            };

            let iam_body = r#"{"type":"policy-mapping","policyMapping":{"userOrGroup":"sr-operator","userType":0,"isGroup":false,"policy":"consoleAdmin"}}"#;
            let bucket_meta_body = r#"{"type":"policy","bucket":"private"}"#;
            let peer_edit_body = r#"{"name":"remote","endpoint":"http://remote:9000","deploymentID":"remote"}"#;

            // Phase 1: site replication disabled -> all four peer routes reject with InvalidRequest.
            let err = SRPeerReplicateIAMItemHandler {}
                .call(make_req("/rustfs/admin/v3/site-replication/peer/iam-item", iam_body), Params::new())
                .await
                .expect_err("peer/iam-item must refuse operator when disabled");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

            let err = SRPeerReplicateBucketItemHandler {}
                .call(
                    make_req("/rustfs/admin/v3/site-replication/peer/bucket-meta", bucket_meta_body),
                    Params::new(),
                )
                .await
                .expect_err("peer/bucket-meta must refuse operator when disabled");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

            let err = SRPeerEditHandler {}
                .call(make_req("/rustfs/admin/v3/site-replication/peer/edit", peer_edit_body), Params::new())
                .await
                .expect_err("peer/edit must refuse operator when disabled");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

            let err = SRPeerBucketOpsHandler {}
                .call(
                    make_req(
                        "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=private&operation=force-delete-bucket",
                        "{}",
                    ),
                    Params::new(),
                )
                .await
                .expect_err("peer/bucket-ops must refuse operator when disabled");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

            // Phase 2: site replication enabled with site-replicator-0 -> non-replicator
            // caller with admin:SiteReplicationOperation is rejected with AccessDenied on all 4 routes.
            let enabled_state = SiteReplicationState {
                service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                peers: BTreeMap::from([
                    (
                        "local".to_string(),
                        PeerInfo {
                            deployment_id: "local".to_string(),
                            ..peer("local", "http://local:9000")
                        },
                    ),
                    (
                        "remote".to_string(),
                        PeerInfo {
                            deployment_id: "remote".to_string(),
                            ..peer("remote", "http://remote:9000")
                        },
                    ),
                ]),
                ..Default::default()
            };
            save_site_replication_state(&enabled_state)
                .await
                .expect("persist enabled site replication state");

            let err = SRPeerReplicateIAMItemHandler {}
                .call(make_req("/rustfs/admin/v3/site-replication/peer/iam-item", iam_body), Params::new())
                .await
                .expect_err("peer/iam-item must deny non-replicator when enabled");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            let err = SRPeerReplicateBucketItemHandler {}
                .call(
                    make_req("/rustfs/admin/v3/site-replication/peer/bucket-meta", bucket_meta_body),
                    Params::new(),
                )
                .await
                .expect_err("peer/bucket-meta must deny non-replicator when enabled");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            let err = SRPeerEditHandler {}
                .call(make_req("/rustfs/admin/v3/site-replication/peer/edit", peer_edit_body), Params::new())
                .await
                .expect_err("peer/edit must deny non-replicator when enabled");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            let err = SRPeerBucketOpsHandler {}
                .call(
                    make_req(
                        "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=private&operation=force-delete-bucket",
                        "{}",
                    ),
                    Params::new(),
                )
                .await
                .expect_err("peer/bucket-ops must deny non-replicator when enabled");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

            // Capabilities preflight remains callable by admin/operator identities.
            let caps_resp = SRPeerEditCapabilitiesHandler {}
                .call(
                    make_req(
                        "/rustfs/admin/v3/site-replication/peer/edit-capabilities?capability=endpoint-target-refresh",
                        "",
                    ),
                    Params::new(),
                )
                .await
                .expect("peer/edit-capabilities must remain accessible for add preflight");
            assert_eq!(caps_resp.into_parts().0, StatusCode::OK);

            if let Some(previous) = previous {
                publish_test_app_context(previous);
            }
        });
    }

    #[test]
    fn test_sr_metainfo_path_preserves_status_query() {
        let uri: Uri = "/rustfs/admin/v3/site-replication/status?buckets=true&entity=bucket&entityvalue=photos"
            .parse()
            .unwrap();

        assert_eq!(
            sr_metainfo_path(&uri),
            "/rustfs/admin/v3/site-replication/metainfo?buckets=true&entity=bucket&entityvalue=photos"
        );
    }

    #[test]
    fn test_site_replication_config_status_accepts_peer_specific_targets() {
        let site_a_config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(
                "arn:rustfs:replication::site-b:test-replication",
                1,
                "site-repl-site-b",
            )],
        };
        let site_b_config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(
                "arn:rustfs:replication::site-a:test-replication",
                1,
                "site-repl-site-a",
            )],
        };
        let site_a_xml = String::from_utf8(serialize(&site_a_config).expect("site replication XML should serialize"))
            .expect("site replication XML should be UTF-8");
        let site_b_xml = String::from_utf8(serialize(&site_b_config).expect("site replication XML should serialize"))
            .expect("site replication XML should be UTF-8");

        assert!(site_replication_rule_complete(&site_a_config.rules[0], "site-a"));
        assert_eq!(
            site_replication_config_mismatch(vec![("site-a", Some(&site_a_xml)), ("site-b", Some(&site_b_xml))].into_iter(), 2),
            (2, false)
        );
    }

    // A site whose rules are well-formed but whose peer endpoint it cannot reach builds no
    // target client, so it replicates nothing while its rule set still reads as correct.
    // Rule-shape checking alone cannot see that, so the reporting site says so directly.
    #[test]
    fn test_merge_bucket_status_reports_offline_targets_as_mismatch() {
        // Both sites carry a correct, peer-specific rule set: rule-shape checking alone
        // sees a healthy pair. Only the reported target health distinguishes them.
        let site_info = |peer: &str, targets_online: Option<bool>| {
            let xml = String::from_utf8(serialize(&site_repl_config(peer)).unwrap()).unwrap();
            let mut info = SRInfo::default();
            info.buckets.insert(
                "photos".to_string(),
                SRBucketInfo {
                    bucket: "photos".to_string(),
                    replication_config: Some(xml),
                    replication_targets_online: targets_online,
                    ..Default::default()
                },
            );
            info
        };

        let mut status = SRStatusInfo::default();
        let site_infos = BTreeMap::from([
            ("site-a".to_string(), site_info("site-b", Some(true))),
            ("site-b".to_string(), site_info("site-a", Some(false))),
        ]);
        merge_bucket_status_info(&mut status, &site_infos, &SRStatusOptions::default());

        let summary = status
            .bucket_stats
            .get("photos")
            .and_then(|per_site| per_site.get("site-a"))
            .expect("bucket stats should carry a per-site summary");
        assert!(
            summary.replication_cfg_mismatch,
            "a peer reporting an offline replication target must not read as in sync"
        );
    }

    // A peer that predates the field reports nothing; that is unknown, not a fault, and must
    // not flip every bucket to out-of-sync during a mixed-version upgrade.
    #[test]
    fn test_merge_bucket_status_treats_absent_target_health_as_unknown() {
        let site_info = |peer: &str| {
            let xml = String::from_utf8(serialize(&site_repl_config(peer)).unwrap()).unwrap();
            let mut info = SRInfo::default();
            info.buckets.insert(
                "photos".to_string(),
                SRBucketInfo {
                    bucket: "photos".to_string(),
                    replication_config: Some(xml),
                    replication_targets_online: None,
                    ..Default::default()
                },
            );
            info
        };

        let mut status = SRStatusInfo::default();
        let site_infos = BTreeMap::from([
            ("site-a".to_string(), site_info("site-b")),
            ("site-b".to_string(), site_info("site-a")),
        ]);
        merge_bucket_status_info(&mut status, &site_infos, &SRStatusOptions::default());

        let summary = status
            .bucket_stats
            .get("photos")
            .and_then(|per_site| per_site.get("site-a"))
            .expect("bucket stats should carry a per-site summary");
        assert!(
            !summary.replication_cfg_mismatch,
            "peers that do not report target health must not be treated as broken"
        );
    }

    // The one-directional regression: a `replication-config` broadcast overwrote the receiver's
    // rules with the sender's, leaving both sites holding byte-identical XML whose destination
    // ARN names the receiver. Only one site could push, yet the status check counted rules and
    // reported "in sync" — the operator's single health signal agreed with the broken state.
    #[test]
    fn test_site_replication_config_mismatch_rejects_rule_pointing_at_owning_site() {
        let shared_config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(
                "arn:rustfs:replication::site-b:test-replication",
                1,
                "site-repl-site-b",
            )],
        };
        let shared_xml = String::from_utf8(serialize(&shared_config).expect("site replication XML should serialize"))
            .expect("site replication XML should be UTF-8");

        assert!(
            !site_replication_rule_complete(&shared_config.rules[0], "site-b"),
            "a rule whose destination ARN names its own site can never replicate"
        );
        assert_eq!(
            site_replication_config_mismatch(vec![("site-a", Some(&shared_xml)), ("site-b", Some(&shared_xml))].into_iter(), 2),
            (2, true),
            "identical configs mean site-b points at itself and cannot push"
        );
    }

    #[test]
    fn test_status_policy_compare_ignores_string_array_order() {
        let site_a_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3:GetBucketQuota", "s3:GetBucketLocation", "s3:GetObject"],
                "Resource": ["arn:aws:s3:::*"]
            }]
        });
        let site_b_policy = serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3:GetObject", "s3:GetBucketLocation", "s3:GetBucketQuota"],
                "Resource": ["arn:aws:s3:::*"]
            }]
        });

        assert_eq!(
            value_config_mismatch(vec![Some(&site_a_policy), Some(&site_b_policy)].into_iter(), 2),
            (2, false)
        );
    }

    #[test]
    fn test_sr_status_options_parse_minio_query_flags() {
        let uri: Uri = "/rustfs/admin/v3/site-replication/status?buckets=true&policies=true&users=true&groups=true&metrics=true&peer-state=true&ilm-expiry-rules=true&entity=bucket&entityvalue=photos"
            .parse()
            .unwrap();

        let opts = sr_status_options(&uri);

        assert!(opts.buckets);
        assert!(opts.policies);
        assert!(opts.users);
        assert!(opts.groups);
        assert!(opts.metrics);
        assert!(opts.peer_state);
        assert!(opts.ilm_expiry_rules);
        assert_eq!(opts.entity, SREntityType::Bucket);
        assert_eq!(opts.entity_value, "photos");
    }

    #[test]
    fn test_query_flag_parses_lock_enabled() {
        let uri: Uri =
            "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=photos&operation=make-with-versioning&lockEnabled=true"
                .parse()
                .unwrap();

        assert!(query_flag(&uri, "lockEnabled"));
        assert!(!query_flag(&uri, "missing"));
    }

    /// A5 red-light: a `purge-deleted-bucket` replay must report success when
    /// the bucket is already gone, and must propagate every other failure —
    /// the swallowed error answered 200 while the bucket survived.
    #[test]
    fn test_purge_deleted_bucket_result_tolerates_only_missing_bucket() {
        assert!(purge_deleted_bucket_result(Ok(())).is_ok());
        assert!(purge_deleted_bucket_result(Err(StorageError::BucketNotFound("photos".to_string()))).is_ok());
        assert!(purge_deleted_bucket_result(Err(StorageError::VolumeNotFound)).is_ok());
        let err = purge_deleted_bucket_result(Err(StorageError::StorageFull))
            .expect_err("non-not-found delete failures must propagate");
        assert_ne!(*err.code(), S3ErrorCode::NoSuchBucket);
    }

    /// C5 red-light: the site-replication devnull drain must accept bodies
    /// beyond the 1MB admin body cap — MinIO's link check streams large
    /// probe bodies and treats a 400 as a broken link.
    #[tokio::test]
    async fn test_site_replication_devnull_drains_body_beyond_admin_cap() {
        let body = Body::from(vec![0u8; MAX_ADMIN_REQUEST_BODY_SIZE + 1]);
        drain_site_replication_devnull(body)
            .await
            .expect("devnull must drain bodies larger than the admin body cap");
    }

    #[tokio::test]
    #[serial]
    async fn test_add_bootstrap_scope_only_allows_expected_bucket_setup_until_guard_drops() {
        let token;
        {
            let lifecycle = SiteReplicationLifecycleGuard::acquire()
                .await
                .expect("acquire lifecycle guard");
            let guard = SiteReplicationAddInProgressGuard::start(lifecycle, HashSet::from(["legacy-bucket".to_string()]))
                .expect("start site replication add guard");
            token = guard.token.to_string();
            assert!(bootstrap_peer_bucket_operation_allowed(
                "new-bucket",
                "make-with-versioning",
                Some(&token)
            ));
            assert!(bootstrap_peer_bucket_operation_allowed(
                "new-bucket",
                "configure-replication",
                Some(&token)
            ));
            assert!(bootstrap_peer_bucket_operation_allowed("legacy-bucket", "make-with-versioning", None));
            assert!(!bootstrap_peer_bucket_operation_allowed(
                "unexpected-bucket",
                "make-with-versioning",
                None
            ));
            assert!(!bootstrap_peer_bucket_operation_allowed(
                "legacy-bucket",
                "force-delete-bucket",
                Some(&token)
            ));
            assert!(!bootstrap_peer_bucket_operation_allowed(
                "legacy-bucket",
                "make-with-versioning",
                Some(&Uuid::new_v4().to_string())
            ));
        }
        assert!(!bootstrap_peer_bucket_operation_allowed(
            "new-bucket",
            "make-with-versioning",
            Some(&token)
        ));
    }

    #[test]
    fn test_add_bootstrap_token_round_trips_from_join_to_bucket_operation() {
        let token = Uuid::new_v4().to_string();
        let join_path = with_site_replication_bootstrap_token(SITE_REPLICATION_PEER_JOIN_PATH, &token);
        let join_uri: Uri = join_path.parse().expect("parse peer join path");
        let received_token = site_replication_bootstrap_token(&join_uri).expect("peer join bootstrap token");
        let bucket_path =
            with_site_replication_bootstrap_token(&bootstrap_bucket_op_path("photos", "configure-replication"), &received_token);
        let bucket_uri: Uri = bucket_path.parse().expect("parse bucket operation path");
        let query = query_pairs(&bucket_uri);

        assert_eq!(query.get("bootstrapToken"), Some(&token));
        assert_eq!(query.get("operation").map(String::as_str), Some("configure-replication"));
    }

    #[tokio::test]
    #[serial]
    async fn test_add_lifecycle_allows_callback_before_remove_writer() {
        let lifecycle = SiteReplicationLifecycleGuard::acquire()
            .await
            .expect("acquire lifecycle guard");
        let add_guard =
            SiteReplicationAddInProgressGuard::start(lifecycle, HashSet::new()).expect("start site replication add guard");
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (entered_tx, mut entered_rx) = tokio::sync::oneshot::channel();
        let remove = tokio::spawn(async move {
            let _ = started_tx.send(());
            let _lifecycle = SiteReplicationLifecycleGuard::acquire()
                .await
                .expect("acquire lifecycle guard");
            let _bucket_op = SITE_REPLICATION_BUCKET_OP_LOCK.write().await;
            let _ = entered_tx.send(());
        });
        started_rx.await.expect("remove task started");

        let callback = tokio::time::timeout(Duration::from_millis(500), SITE_REPLICATION_BUCKET_OP_LOCK.read())
            .await
            .expect("callback read lock should not wait behind remove");
        assert!(matches!(entered_rx.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)));

        drop(callback);
        drop(add_guard);
        tokio::time::timeout(Duration::from_millis(500), remove)
            .await
            .expect("remove should enter after add finishes")
            .expect("remove task should finish");
        entered_rx.await.expect("remove entered lifecycle");
    }

    /// Deleting either constant (or "simplifying" the client builders to
    /// inline values) removes the only bound on how long a lifecycle
    /// operation can be wedged per unreachable peer (#1889 C1 / #1952 C2).
    #[test]
    fn test_peer_timeout_constants_bound_unreachable_peer_probes() {
        assert_eq!(SITE_REPLICATION_PEER_REQUEST_TIMEOUT, Duration::from_secs(10));
        assert_eq!(SITE_REPLICATION_PEER_CONNECT_TIMEOUT, Duration::from_secs(3));
        assert!(
            SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT >= SITE_REPLICATION_PEER_REQUEST_TIMEOUT,
            "a waiter must not give up before the holder's single wedged peer probe can finish"
        );
    }

    #[tokio::test(start_paused = true)]
    #[serial]
    async fn test_lifecycle_guard_acquire_times_out_with_retryable_503() {
        let holder = SiteReplicationLifecycleGuard::acquire().await.expect("first acquire");
        let err =
            match tokio::time::timeout(SITE_REPLICATION_LIFECYCLE_LOCK_TIMEOUT * 2, SiteReplicationLifecycleGuard::acquire())
                .await
                .expect("bounded acquire must not hang while the lock is held")
            {
                Ok(_) => panic!("acquire while the lock is held should time out"),
                Err(err) => err,
            };
        assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);

        drop(holder);
        tokio::time::timeout(Duration::from_secs(1), SiteReplicationLifecycleGuard::acquire())
            .await
            .expect("acquire after release must not wait")
            .expect("acquire after release");
    }

    #[derive(Clone)]
    struct PreflightFanoutTestState {
        metainfo_barrier: Arc<tokio::sync::Barrier>,
    }

    async fn preflight_fanout_test_handler(State(state): State<PreflightFanoutTestState>, uri: Uri) -> (StatusCode, String) {
        if uri.path().ends_with("/site-replication/metainfo") {
            state.metainfo_barrier.wait().await;
        }
        (StatusCode::OK, "{}".to_string())
    }

    #[tokio::test]
    #[serial]
    async fn test_add_preflight_probes_sites_concurrently() {
        temp_env::async_with_vars(
            [(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))],
            add_preflight_probes_sites_concurrently_inner(),
        )
        .await;
    }

    async fn add_preflight_probes_sites_concurrently_inner() {
        const REMOTE_SITES: usize = 3;
        let listener = match TcpListener::bind("127.0.0.1:0").await {
            Ok(listener) => listener,
            Err(err) if err.kind() == std::io::ErrorKind::PermissionDenied => return,
            Err(err) => panic!("bind preflight test server: {err}"),
        };
        let endpoint = format!("http://{}", listener.local_addr().expect("preflight test address"));
        let state = PreflightFanoutTestState {
            metainfo_barrier: Arc::new(tokio::sync::Barrier::new(REMOTE_SITES)),
        };
        let server = tokio::spawn(async move {
            axum::serve(listener, Router::new().fallback(any(preflight_fanout_test_handler)).with_state(state))
                .await
                .expect("serve preflight test requests");
        });

        let sites: Vec<PeerSite> = (0..REMOTE_SITES)
            .map(|index| PeerSite {
                name: format!("site-{index}"),
                endpoint: endpoint.clone(),
                access_key: "test-access".to_string(),
                secret_key: "test-secret".to_string(),
                ..Default::default()
            })
            .collect();
        let local_peer = PeerInfo {
            deployment_id: "local".to_string(),
            endpoint: "http://192.0.2.1:9000".to_string(),
            ..Default::default()
        };
        let current_state = SiteReplicationState::default();

        // Each site's metainfo request parks on a barrier that only releases
        // once every site's request has arrived: serial probing never sends
        // the second request and dies on the peer request timeout, so
        // finishing well inside that timeout proves the probes overlap —
        // which is what caps k unreachable sites at one timeout, not k.
        let infos = tokio::time::timeout(
            SITE_REPLICATION_PEER_REQUEST_TIMEOUT / 2,
            add_preflight_infos(&sites, &current_state, &local_peer),
        )
        .await
        .expect("preflight probes must fan out concurrently, not serially")
        .expect("preflight infos");
        assert_eq!(infos.len(), REMOTE_SITES);
        server.abort();
    }

    #[test]
    fn test_merge_add_sites_propagates_replicate_ilm_expiry() {
        let state = merge_add_sites(
            SiteReplicationState::default(),
            peer("local", "https://local.example.com"),
            vec![PeerSite {
                name: "remote".to_string(),
                endpoint: "https://remote.example.com".to_string(),
                access_key: "remote-ak".to_string(),
                secret_key: "remote-sk".to_string(),
                ..PeerSite::default()
            }],
            &[],
            "svc-ak".to_string(),
            "root".to_string(),
            true,
        );

        assert!(state.peers.values().all(|peer| peer.replicate_ilm_expiry));
    }

    #[test]
    fn test_merge_add_sites_deduplicates_local_site_from_input() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let state = merge_add_sites(
            SiteReplicationState::default(),
            local_peer,
            vec![
                PeerSite {
                    name: "local".to_string(),
                    endpoint: "https://local.example.com/".to_string(),
                    access_key: "local-ak".to_string(),
                    secret_key: "local-sk".to_string(),
                    ..PeerSite::default()
                },
                PeerSite {
                    name: "remote".to_string(),
                    endpoint: "https://remote.example.com".to_string(),
                    access_key: "remote-ak".to_string(),
                    secret_key: "remote-sk".to_string(),
                    ..PeerSite::default()
                },
            ],
            &[],
            "svc-ak".to_string(),
            "root".to_string(),
            true,
        );

        assert_eq!(state.peers.len(), 2);
        assert!(state.peers.contains_key("local-dep"));
    }

    #[test]
    fn test_validate_add_sites_rejects_duplicate_endpoints() {
        let local_peer = peer("local", "https://local.example.com");
        let sites = vec![
            PeerSite {
                endpoint: "https://remote.example.com".to_string(),
                access_key: "remote-ak".to_string(),
                secret_key: "remote-sk".to_string(),
                ..Default::default()
            },
            PeerSite {
                endpoint: "https://remote.example.com/".to_string(),
                access_key: "remote-ak".to_string(),
                secret_key: "remote-sk".to_string(),
                ..Default::default()
            },
        ];

        let err = validate_add_sites(&sites, &local_peer).expect_err("duplicate endpoint should fail");

        assert!(err.to_string().contains("duplicate site endpoint"));
    }

    #[test]
    fn test_validate_add_sites_requires_remote_credentials() {
        let local_peer = peer("local", "https://local.example.com");
        let sites = vec![PeerSite {
            endpoint: "https://remote.example.com".to_string(),
            access_key: "remote-ak".to_string(),
            ..Default::default()
        }];

        let err = validate_add_sites(&sites, &local_peer).expect_err("missing remote secret should fail");

        assert!(err.to_string().contains("secretKey is required"));
    }

    // Console fix: the web UI omits the local deployment from the add payload. ensure_local_site_present
    // injects it so the add preflight (which requires the local deployment) succeeds.
    #[test]
    fn test_ensure_local_site_present_injects_when_missing() {
        let local_peer = peer("local", "https://local.example.com");
        let mut sites = vec![PeerSite {
            name: "remote".to_string(),
            endpoint: "https://remote.example.com".to_string(),
            access_key: "remote-ak".to_string(),
            secret_key: "remote-sk".to_string(),
            ..Default::default()
        }];

        ensure_local_site_present(&mut sites, &local_peer);

        assert_eq!(sites.len(), 2, "the local site must be injected when missing");
        assert!(
            sites
                .iter()
                .any(|s| same_identity_endpoint(&s.endpoint, &local_peer.endpoint)),
            "an injected site must match the local endpoint"
        );
        // The console payload (remote-only) now validates end-to-end at the add-sites stage.
        validate_add_sites(&sites, &local_peer).expect("add sites must validate after injecting the local site");
    }

    #[test]
    fn test_ensure_local_site_present_noop_when_already_included() {
        let local_peer = peer("local", "https://local.example.com");
        let mut sites = vec![
            PeerSite {
                name: "local".to_string(),
                endpoint: "https://local.example.com".to_string(),
                ..Default::default()
            },
            PeerSite {
                name: "remote".to_string(),
                endpoint: "https://remote.example.com".to_string(),
                access_key: "remote-ak".to_string(),
                secret_key: "remote-sk".to_string(),
                ..Default::default()
            },
        ];

        ensure_local_site_present(&mut sites, &local_peer);

        assert_eq!(sites.len(), 2, "the local site must not be duplicated when already present");
        assert_eq!(
            sites
                .iter()
                .filter(|s| same_identity_endpoint(&s.endpoint, &local_peer.endpoint))
                .count(),
            1,
            "exactly one local site entry"
        );
    }

    fn preflight_site(name: &str, endpoint: &str, deployment_id: &str, bucket_count: usize) -> SiteReplicationAddPreflightInfo {
        // Site-prefixed names keep the generated buckets disjoint across
        // sites; tests exercising shared-bucket merges insert their own.
        let buckets = (0..bucket_count)
            .map(|i| (format!("{name}-bucket-{i}"), versioned_bucket()))
            .collect();
        SiteReplicationAddPreflightInfo {
            name: name.to_string(),
            endpoint: endpoint.to_string(),
            deployment_id: deployment_id.to_string(),
            enabled: false,
            buckets,
            peer_deployment_ids: BTreeSet::new(),
            idp_settings: serde_json::json!({"provider": "same"}),
        }
    }

    fn versioned_bucket() -> AddPreflightBucketCompat {
        AddPreflightBucketCompat {
            versioning_enabled: true,
            object_lock_enabled: false,
        }
    }

    #[test]
    fn test_validate_add_preflight_topology_accepts_matching_sites() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let infos = vec![
            preflight_site("local", "https://local.example.com", "local-dep", 1),
            preflight_site("remote", "https://remote.example.com", "remote-dep", 0),
        ];

        validate_add_preflight_topology(&infos, &local_peer).expect("matching preflight should pass");
    }

    #[test]
    fn test_validate_add_preflight_topology_rejects_duplicate_deployment_id() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let infos = vec![
            preflight_site("local", "https://local.example.com", "local-dep", 0),
            preflight_site("remote", "https://remote.example.com", "local-dep", 0),
        ];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("duplicate deploymentID should fail");

        assert!(err.to_string().contains("duplicate deploymentID"));
    }

    #[test]
    fn test_validate_add_preflight_topology_requires_local_deployment() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let infos = vec![preflight_site("remote", "https://remote.example.com", "remote-dep", 0)];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("missing local deployment should fail");

        assert!(err.to_string().contains("must include the local deployment"));
    }

    fn openid_provider(client_id: &str) -> OpenIDProviderSettings {
        OpenIDProviderSettings {
            claim_name: "groups".to_string(),
            claim_userinfo_enabled: false,
            role_policy: "readwrite".to_string(),
            client_id: client_id.to_string(),
            hashed_client_secret: "hashed".to_string(),
        }
    }

    fn oidc_snapshot_provider(id: &str, client_id: &str) -> rustfs_iam::oidc::SourcedOidcProviderConfig {
        rustfs_iam::oidc::SourcedOidcProviderConfig {
            config: rustfs_iam::oidc::OidcProviderConfig {
                id: id.to_string(),
                enabled: true,
                config_url: format!("https://idp.example.com/{id}/.well-known/openid-configuration"),
                issuer: None,
                client_id: client_id.to_string(),
                client_secret: Some("secret".to_string()),
                scopes: vec!["openid".to_string()],
                other_audiences: Vec::new(),
                redirect_uri: None,
                redirect_uri_dynamic: true,
                claim_name: "groups".to_string(),
                claim_prefix: String::new(),
                role_policy: "readwrite".to_string(),
                display_name: id.to_string(),
                groups_claim: "groups".to_string(),
                roles_claim: String::new(),
                email_claim: "email".to_string(),
                username_claim: "username".to_string(),
                hide_from_ui: false,
            },
            source: rustfs_iam::oidc::OidcProviderConfigSource::Persisted,
        }
    }

    fn ldap_settings_kvs() -> rustfs_config::server_config::KVS {
        rustfs_config::server_config::KVS(vec![
            rustfs_config::server_config::KV {
                key: "enable".to_string(),
                value: "on".to_string(),
                hidden_if_empty: false,
            },
            rustfs_config::server_config::KV {
                key: "user_dn_search_base_dn".to_string(),
                value: "ou=people,dc=example,dc=com".to_string(),
                hidden_if_empty: false,
            },
            rustfs_config::server_config::KV {
                key: "user_dn_search_filter".to_string(),
                value: "(uid=%s)".to_string(),
                hidden_if_empty: false,
            },
            rustfs_config::server_config::KV {
                key: "group_search_base_dn".to_string(),
                value: "ou=groups,dc=example,dc=com".to_string(),
                hidden_if_empty: false,
            },
            rustfs_config::server_config::KV {
                key: "group_search_filter".to_string(),
                value: "(&(objectclass=groupOfNames)(member=%s))".to_string(),
                hidden_if_empty: false,
            },
        ])
    }

    // rustfs#7003: the site region is per-site and must not reach the peer
    // IDP comparison while OpenID is unconfigured, or two sites in different
    // regions can never be paired even with an identical (empty) IDP config.
    #[test]
    fn test_open_id_settings_omits_region_without_providers() {
        let settings = open_id_settings(Vec::new(), "eu-site-1".to_string());

        assert!(!settings.enabled);
        assert_eq!(settings.region, "");
        assert!(settings.roles.is_empty());
        assert_eq!(
            serde_json::to_value(&settings).expect("serialize OpenID settings"),
            serde_json::to_value(OpenIDSettings::default()).expect("serialize default OpenID settings"),
            "a site without OpenID providers must report the same settings in every region"
        );
    }

    #[test]
    fn test_open_id_settings_keeps_region_with_providers() {
        let settings = open_id_settings(vec![("default".to_string(), openid_provider("client-a"))], "eu-site-1".to_string());

        assert!(settings.enabled);
        assert_eq!(settings.region, "eu-site-1");
        assert_eq!(settings.claim_provider.client_id, "client-a");
    }

    #[test]
    fn test_open_id_settings_uses_first_named_provider_without_default() {
        let settings = open_id_settings(
            vec![
                ("alpha".to_string(), openid_provider("client-a")),
                ("corp".to_string(), openid_provider("client-b")),
            ],
            "eu-site-1".to_string(),
        );

        assert_eq!(settings.claim_provider.client_id, "client-a");
        assert_eq!(settings.roles.get("corp").map(|provider| provider.client_id.as_str()), Some("client-b"));
    }

    #[test]
    fn idp_settings_preserve_site_replication_wire_shape() {
        let (ldap, ldap_configs) = ldap_settings_from_kvs(&ldap_settings_kvs());
        let settings = IDPSettings {
            ldap,
            ldap_configs,
            open_id: open_id_settings(
                vec![
                    ("default".to_string(), openid_provider("client-a")),
                    ("corp".to_string(), openid_provider("client-b")),
                ],
                "eu-site-1".to_string(),
            ),
        };

        assert_eq!(
            serde_json::to_value(settings).expect("serialize IDP settings"),
            serde_json::json!({
                "LDAP": {
                    "IsLDAPEnabled": true,
                    "LDAPUserDNSearchBase": "ou=people,dc=example,dc=com",
                    "LDAPUserDNSearchFilter": "(uid=%s)",
                    "LDAPGroupSearchBase": "ou=groups,dc=example,dc=com",
                    "LDAPGroupSearchFilter": "(&(objectclass=groupOfNames)(member=%s))",
                },
                "LDAPConfigs": {
                    "Enabled": true,
                    "Configs": {
                        "default": {
                            "UserDNSearchBase": "ou=people,dc=example,dc=com",
                            "UserDNSearchFilter": "(uid=%s)",
                            "GroupSearchBase": "ou=groups,dc=example,dc=com",
                            "GroupSearchFilter": "(&(objectclass=groupOfNames)(member=%s))",
                        }
                    }
                },
                "OpenID": {
                    "Enabled": true,
                    "Region": "eu-site-1",
                    "Roles": {
                        "corp": {
                            "ClaimName": "groups",
                            "ClaimUserinfoEnabled": false,
                            "RolePolicy": "readwrite",
                            "ClientID": "client-b",
                            "HashedClientSecret": "hashed",
                        }
                    },
                    "ClaimProvider": {
                        "ClaimName": "groups",
                        "ClaimUserinfoEnabled": false,
                        "RolePolicy": "readwrite",
                        "ClientID": "client-a",
                        "HashedClientSecret": "hashed",
                    }
                }
            })
        );
    }

    #[test]
    fn oidc_config_snapshot_preserves_site_replication_settings() {
        let snapshot = rustfs_iam::oidc::OidcSiteReplicationSnapshot::from_config_snapshot(
            &rustfs_iam::oidc::OidcConfigSnapshot::new(vec![
                oidc_snapshot_provider("corp", "client-b"),
                oidc_snapshot_provider("default", "client-a"),
            ]),
        );

        assert_eq!(
            snapshot
                .providers()
                .iter()
                .map(|provider| provider.provider_id.as_str())
                .collect::<Vec<_>>(),
            ["default", "corp"]
        );

        assert_eq!(
            serde_json::to_value(open_id_settings_from_snapshot(&snapshot, "eu-site-1".to_string()))
                .expect("serialize OpenID settings"),
            serde_json::json!({
                "Enabled": true,
                "Region": "eu-site-1",
                "Roles": {
                    "corp": {
                        "ClaimName": "groups",
                        "ClaimUserinfoEnabled": false,
                        "RolePolicy": "readwrite",
                        "ClientID": "client-b",
                        "HashedClientSecret": "K7gNU3sdo-OL0wNhqoVWhr3g6s1xYv72ol_pe_Unols",
                    }
                },
                "ClaimProvider": {
                    "ClaimName": "groups",
                    "ClaimUserinfoEnabled": false,
                    "RolePolicy": "readwrite",
                    "ClientID": "client-a",
                    "HashedClientSecret": "K7gNU3sdo-OL0wNhqoVWhr3g6s1xYv72ol_pe_Unols",
                }
            })
        );
    }

    // A whole provider object present on one side only must not spill its
    // credential-derived leaves into the rejection message.
    #[test]
    fn test_validate_add_preflight_topology_omits_nested_values_in_idp_diff() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
        local.idp_settings = serde_json::json!({
            "OpenID": {"Enabled": true, "ClaimProvider": {"ClientID": "client-a", "HashedClientSecret": "local-hash"}},
        });
        let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
        remote.idp_settings = serde_json::json!({"OpenID": {"Enabled": true}});
        let infos = vec![local, remote];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("IDP mismatch should fail");
        let message = err.to_string();

        assert!(message.contains("OpenID.ClaimProvider"), "{message}");
        assert!(!message.contains("local-hash"), "{message}");
    }

    // rustfs#7003: a bare "IDP settings mismatch" leaves the operator with no
    // way to tell which element diverged.
    #[test]
    fn test_validate_add_preflight_topology_reports_differing_idp_field() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
        local.idp_settings = serde_json::json!({
            "LDAP": {"IsLDAPEnabled": false},
            "OpenID": {"Enabled": false, "Region": "eu-site-1"},
        });
        let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
        remote.idp_settings = serde_json::json!({
            "LDAP": {"IsLDAPEnabled": false},
            "OpenID": {"Enabled": false, "Region": "eu-site-2"},
        });
        let infos = vec![local, remote];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("IDP mismatch should fail");
        let message = err.to_string();

        assert!(message.contains("OpenID.Region"), "{message}");
        assert!(message.contains("eu-site-1"), "{message}");
        assert!(message.contains("eu-site-2"), "{message}");
    }

    // Hashed client secrets are still credential-derived material: name the
    // field that diverged, never its value.
    #[test]
    fn test_validate_add_preflight_topology_redacts_secret_values_in_idp_diff() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
        local.idp_settings = serde_json::json!({
            "OpenID": {"ClaimProvider": {"HashedClientSecret": "local-hash"}},
        });
        let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
        remote.idp_settings = serde_json::json!({
            "OpenID": {"ClaimProvider": {"HashedClientSecret": "remote-hash"}},
        });
        let infos = vec![local, remote];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("IDP mismatch should fail");
        let message = err.to_string();

        assert!(message.contains("OpenID.ClaimProvider.HashedClientSecret"), "{message}");
        assert!(!message.contains("local-hash"), "{message}");
        assert!(!message.contains("remote-hash"), "{message}");
    }

    #[test]
    fn test_validate_add_preflight_topology_rejects_idp_mismatch() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
        remote.idp_settings = serde_json::json!({"provider": "different"});
        let infos = vec![preflight_site("local", "https://local.example.com", "local-dep", 0), remote];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("IDP mismatch should fail");

        assert!(err.to_string().contains("IDP settings mismatch"));
    }

    // rustfs/backlog#2070: two sites that both hold data (the DR re-pair
    // case) must be admitted when their bucket sets are merge-safe, instead
    // of the historical unconditional "only one site may hold data" rejection
    // that made `replicate remove` a one-way door.
    #[test]
    fn test_validate_add_preflight_topology_accepts_compatible_non_empty_sites() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let mut local = preflight_site("local", "https://local.example.com", "local-dep", 1);
        let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 1);
        // The same bucket on both sites, versioning enabled on both: the
        // exact shape a formerly paired cluster is left in after a remove.
        local.buckets.insert("shared".to_string(), versioned_bucket());
        remote.buckets.insert("shared".to_string(), versioned_bucket());
        let infos = vec![local, remote];

        validate_add_preflight_topology(&infos, &local_peer).expect("compatible non-empty sites should be admitted");
    }

    #[test]
    fn test_validate_add_preflight_topology_accepts_disjoint_non_empty_sites() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let infos = vec![
            preflight_site("local", "https://local.example.com", "local-dep", 2),
            preflight_site("remote", "https://remote.example.com", "remote-dep", 2),
        ];

        validate_add_preflight_topology(&infos, &local_peer).expect("disjoint non-empty sites should be admitted");
    }

    #[test]
    fn test_validate_add_preflight_topology_rejects_shared_bucket_object_lock_mismatch() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
        let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
        local.buckets.insert(
            "shared".to_string(),
            AddPreflightBucketCompat {
                versioning_enabled: true,
                object_lock_enabled: true,
            },
        );
        remote.buckets.insert("shared".to_string(), versioned_bucket());
        let infos = vec![local, remote];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("object-lock mismatch should fail");

        let message = err.to_string();
        assert!(
            message.contains("bucket `shared` has object lock enabled on site `local`"),
            "got: {message}"
        );
        // The rejection must carry the operator recovery steps, not a bare no.
        assert!(message.contains("re-run `replicate add`"), "got: {message}");
        assert!(message.contains("`replicate resync`"), "got: {message}");
    }

    #[test]
    fn test_validate_add_preflight_topology_rejects_shared_unversioned_bucket() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let mut local = preflight_site("local", "https://local.example.com", "local-dep", 0);
        let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
        local.buckets.insert("shared".to_string(), versioned_bucket());
        remote.buckets.insert(
            "shared".to_string(),
            AddPreflightBucketCompat {
                versioning_enabled: false,
                object_lock_enabled: false,
            },
        );
        let infos = vec![local, remote];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("shared unversioned bucket should fail");

        let message = err.to_string();
        assert!(
            message.contains("bucket `shared`") && message.contains("versioning enabled on site `remote`"),
            "got: {message}"
        );
        assert!(message.contains("re-run `replicate add`"), "got: {message}");
    }

    // A bucket held by a single site never blocks the add, whatever its
    // configs: the backfill creates it on the peers exactly like the
    // historical one-non-empty-site path.
    #[test]
    fn test_validate_add_preflight_topology_ignores_unshared_bucket_configs() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let mut local = preflight_site("local", "https://local.example.com", "local-dep", 1);
        let remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 1);
        local.buckets.insert(
            "local-only".to_string(),
            AddPreflightBucketCompat {
                versioning_enabled: false,
                object_lock_enabled: true,
            },
        );
        let infos = vec![local, remote];

        validate_add_preflight_topology(&infos, &local_peer).expect("unshared buckets should not block the add");
    }

    #[test]
    fn test_validate_add_preflight_topology_rejects_existing_peer_set_mismatch() {
        let local_peer = PeerInfo {
            deployment_id: "local-dep".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let local = preflight_site("local", "https://local.example.com", "local-dep", 0);
        let mut remote = preflight_site("remote", "https://remote.example.com", "remote-dep", 0);
        remote.enabled = true;
        remote.peer_deployment_ids = BTreeSet::from(["remote-dep".to_string(), "old-dep".to_string()]);
        let infos = vec![local, remote];

        let err = validate_add_preflight_topology(&infos, &local_peer).expect_err("peer set mismatch should fail");

        assert!(err.to_string().contains("different site replication peer set"));
    }

    // add_preflight_bucket_compat reads the build_sr_info wire form:
    // base64-encoded XML for both the versioning and the object-lock config.
    #[test]
    fn test_add_preflight_bucket_compat_parses_wire_configs() {
        let info = SRBucketInfo {
            versioning: Some(
                BASE64_STANDARD.encode_to_string(b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"),
            ),
            object_lock_config: Some(BASE64_STANDARD.encode_to_string(
                b"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
            )),
            ..Default::default()
        };

        let compat = add_preflight_bucket_compat("https://a.example.com", "b", &info).expect("wire configs should parse");

        assert!(compat.versioning_enabled);
        assert!(compat.object_lock_enabled);
    }

    #[test]
    fn test_add_preflight_bucket_compat_absent_and_suspended_configs_are_disabled() {
        let absent = add_preflight_bucket_compat("https://a.example.com", "b", &SRBucketInfo::default())
            .expect("absent configs should parse");
        assert!(!absent.versioning_enabled);
        assert!(!absent.object_lock_enabled);

        let suspended = SRBucketInfo {
            versioning: Some(
                BASE64_STANDARD
                    .encode_to_string(b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>"),
            ),
            ..Default::default()
        };
        let compat =
            add_preflight_bucket_compat("https://a.example.com", "b", &suspended).expect("suspended config should parse");
        assert!(!compat.versioning_enabled, "suspended versioning is not merge-safe");
    }

    // rustfs/backlog#2070: a committed add must supersede this site's own
    // half-finished removal (mirroring the join side, rustfs/rustfs#5963) —
    // otherwise the reconcile tick replays the stale removal against the
    // freshly re-paired peer and dismantles the new pairing.
    #[test]
    fn test_adopt_add_commit_state_clears_pending_remove() {
        let mut state = SiteReplicationState {
            pending_remove: Some(PendingRemove {
                id: "remove-1".to_string(),
                ..Default::default()
            }),
            edit_generation: 7,
            ..Default::default()
        };
        let next_state = SiteReplicationState {
            name: "local".to_string(),
            peers: BTreeMap::from([
                ("local-dep".to_string(), peer("local", "https://local.example.com")),
                ("remote-dep".to_string(), peer("remote", "https://remote.example.com")),
            ]),
            updated_at: Some(OffsetDateTime::now_utc()),
            sync_state_initialized: true,
            ..Default::default()
        };

        adopt_add_commit_state(&mut state, next_state);

        assert!(state.pending_remove.is_none(), "the committed add supersedes the removal");
        assert_eq!(state.peers.len(), 2, "the add's topology is adopted");
        assert_eq!(state.edit_generation, 7, "commit-owned fields keep the loaded value");
    }

    // Fail closed: a config this site cannot read must fail the preflight
    // instead of defaulting into an unsafe admission.
    #[test]
    fn test_add_preflight_bucket_compat_rejects_undecodable_config() {
        let info = SRBucketInfo {
            versioning: Some(BASE64_STANDARD.encode_to_string(b"<VersioningConfiguration")),
            ..Default::default()
        };

        let err = add_preflight_bucket_compat("https://a.example.com", "b", &info).expect_err("broken XML should fail");

        assert!(err.to_string().contains("unreadable versioning config"));
    }

    /// P1-15 review follow-up: the receiving side of the ordering fence. Two
    /// nodes of the sending site can fan out in the opposite order to their
    /// commits; the receiver decides ordering from the generation the sender
    /// allocated under the distributed state lock.
    #[test]
    fn peer_edit_fence_rejects_a_delivery_the_newer_edit_already_passed() {
        let mut state = SiteReplicationState::default();
        let path = peer_edit_path_with_fence(Some("origin-site"), 7);
        let queries = query_pairs(&path.parse::<Uri>().expect("the fenced path must be a valid request uri"));
        let (origin, generation) = peer_edit_fence(&queries).expect("the fence must round-trip through the request path");
        assert_eq!((origin.as_str(), generation), ("origin-site", 7));

        assert!(!peer_edit_delivery_is_stale(&state, &origin, generation));
        record_applied_peer_edit_generation(&mut state, &origin, generation);

        // The delivery that lost the race carries the older generation.
        assert!(peer_edit_delivery_is_stale(&state, "origin-site", 6));
        // The generation already applied is NOT stale: one edit fans out one
        // delivery per peer record under a single generation (the ILM-expiry
        // edit), so an equal-generation delivery is the same edit's next body
        // (or an idempotent replay) and must apply.
        assert!(!peer_edit_delivery_is_stale(&state, "origin-site", 7));
        // The next edit from that origin still applies...
        assert!(!peer_edit_delivery_is_stale(&state, "origin-site", 8));
        // ...and another origin site is ordered independently.
        assert!(!peer_edit_delivery_is_stale(&state, "other-site", 1));

        // A sender with no deployment id has nothing to fence against, and a
        // peer that predates the fence sends no query: both keep the previous
        // last-writer-wins behaviour rather than being rejected.
        assert_eq!(peer_edit_path_with_fence(None, 9), SITE_REPLICATION_PEER_EDIT_PATH);
        assert_eq!(peer_edit_path_with_fence(Some(""), 9), SITE_REPLICATION_PEER_EDIT_PATH);
        assert!(peer_edit_fence(&HashMap::new()).is_none());
    }

    /// P1-15 PR2: an accepted join must PRESERVE the peer-edit high-water
    /// marks of peers that stayed. Join fan-outs are routine (every add and
    /// every service-account rotation delivers `SRPeerJoin` to existing
    /// peers), so a blanket reset here would let any stalled older edit from
    /// a peer that never left land after the join and roll its record back —
    /// exactly the interleaving the fence exists to reject.
    #[test]
    fn peer_join_preserves_live_edit_generation_marks() {
        let local = PeerInfo {
            deployment_id: "site-b".to_string(),
            ..peer("site-b", "https://site-b.example.com")
        };
        let remote = PeerInfo {
            deployment_id: "site-a".to_string(),
            ..peer("site-a", "https://site-a.example.com")
        };
        // `remote` is already a peer and has delivered edits up to generation
        // 12; the incoming join (say, a rotation fan-out) keeps both sites.
        let mut state = SiteReplicationState {
            peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            applied_edit_generations: BTreeMap::from([(remote.deployment_id.clone(), 12)]),
            ..Default::default()
        };

        apply_peer_join(
            &mut state,
            &local,
            SRPeerJoinReq {
                svc_acct_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                svc_acct_secret_key: "svc-secret".to_string(),
                svc_acct_parent: "root".to_string(),
                peers: BTreeMap::from([
                    (local.deployment_id.clone(), local.clone()),
                    (remote.deployment_id.clone(), remote.clone()),
                ]),
                updated_at: Some(OffsetDateTime::now_utc()),
            },
            true,
        );

        assert_eq!(
            state.applied_edit_generations.get(&remote.deployment_id),
            Some(&12),
            "the join must keep the live mark for a peer that stayed: {:?}",
            state.applied_edit_generations
        );
        assert!(
            peer_edit_delivery_is_stale(&state, &remote.deployment_id, 11),
            "a stalled pre-join delivery must still be fenced out after the join"
        );
        assert_eq!(state.peers.len(), 2, "the join snapshot replaces the local topology");
    }

    /// One edit fans out one delivery per peer record under a single
    /// generation (the ILM-expiry edit sends every peer's record). The
    /// receiver's fenced sequence — staleness check, apply, raise the
    /// high-water mark — must therefore accept every body of that fan-out,
    /// not just the first, while a strictly older delivery stays rejected.
    #[test]
    fn peer_edit_fence_admits_every_body_of_one_edits_fan_out() {
        let local = PeerInfo {
            deployment_id: "site-a".to_string(),
            ..peer("site-a", "https://site-a.example.com")
        };
        let mut state = SiteReplicationState {
            peers: BTreeMap::from([
                ("site-a".to_string(), local.clone()),
                (
                    "site-b".to_string(),
                    PeerInfo {
                        deployment_id: "site-b".to_string(),
                        ..peer("site-b", "https://site-b.example.com")
                    },
                ),
                (
                    "site-c".to_string(),
                    PeerInfo {
                        deployment_id: "site-c".to_string(),
                        ..peer("site-c", "https://site-c.example.com")
                    },
                ),
            ]),
            ..Default::default()
        };
        let origin = "origin-site";
        let generation = 2;

        let bodies: Vec<PeerInfo> = state
            .peers
            .values()
            .map(|peer| PeerInfo {
                replicate_ilm_expiry: true,
                ..peer.clone()
            })
            .collect();
        for body in bodies {
            assert!(
                !peer_edit_delivery_is_stale(&state, origin, generation),
                "a same-generation fan-out body must not be fenced out"
            );
            state = apply_internal_peer_edit(state, &local, body, None).expect("fan-out body applies");
            record_applied_peer_edit_generation(&mut state, origin, generation);
        }

        assert!(
            state.peers.values().all(|peer| peer.replicate_ilm_expiry),
            "every peer record from the fan-out must be applied: {:?}",
            state.peers
        );
        assert!(peer_edit_delivery_is_stale(&state, origin, generation - 1));
    }

    /// A fence is self-reported: every site authenticates peer traffic with
    /// the same site-replicator credential, so a compromised peer can stamp
    /// ANY origin with ANY generation. An origin the receiver does not
    /// replicate with — or the receiver itself — is inadmissible and plants
    /// no mark; the handler acknowledges such a request without applying its
    /// body. A mark a compromised peer plants for a CURRENT origin cannot
    /// silence that origin, because the staleness window refuses to fence on
    /// a mark implausibly far above the genuine deliveries.
    #[test]
    fn forged_peer_edit_fences_cannot_poison_the_high_water_marks() {
        let mut state = SiteReplicationState {
            peers: BTreeMap::from([
                (
                    "site-local".to_string(),
                    PeerInfo {
                        deployment_id: "site-local".to_string(),
                        ..peer("local", "https://local.example:9000")
                    },
                ),
                (
                    "site-victim".to_string(),
                    PeerInfo {
                        deployment_id: "site-victim".to_string(),
                        ..peer("victim", "https://victim.example:9000")
                    },
                ),
            ]),
            ..Default::default()
        };
        // An origin outside the current membership is refused outright...
        let unknown = ("site-unknown".to_string(), 4u64);
        assert!(!peer_edit_fence_is_admissible(&state, "site-local", &unknown));

        // No site delivers edits to itself: a fence claiming the receiver as
        // its origin is forged by construction, current peer or not.
        let own = ("site-local".to_string(), 4u64);
        assert!(!peer_edit_fence_is_admissible(&state, "site-local", &own));

        // A current remote peer's fence is admitted and works end to end.
        let genuine = ("site-victim".to_string(), 1u64);
        assert!(peer_edit_fence_is_admissible(&state, "site-local", &genuine));
        assert!(!peer_edit_delivery_is_stale(&state, &genuine.0, genuine.1));
        record_applied_peer_edit_generation(&mut state, &genuine.0, genuine.1);
        assert_eq!(state.applied_edit_generations.get("site-victim"), Some(&1));

        // A forged u64::MAX-scale mark CAN be recorded — the shared service
        // account means the receiver cannot tell the stamp was forged — but
        // it is inert: the victim's genuine hybrid-clock deliveries sit far
        // more than the staleness window below it, so they keep applying
        // instead of being silently acked-and-dropped.
        record_applied_peer_edit_generation(&mut state, "site-victim", u64::MAX);
        assert!(!peer_edit_delivery_is_stale(&state, "site-victim", edit_generation_wall_clock()));
    }

    /// The staleness window bounds the fence by DISTANCE from the mark, not
    /// by an absolute clock ceiling, so ordering must hold wherever the
    /// origin's hybrid clock actually operates. The regression that matters:
    /// a temporary wall-clock excursion far in the future is persisted by
    /// `next_peer_edit_generation` (`max(now, prev + 1)` never comes back
    /// down), and two later edits g+1 then g can arrive in reverse order —
    /// g must still be fenced, even though both generations dwarf the
    /// receiver's clock. Conversely a mark further above a delivery than any
    /// genuine race can explain must not fence it.
    #[test]
    fn peer_edit_fence_orders_a_persisted_future_clock_and_defuses_distant_marks() {
        let mut state = SiteReplicationState {
            peers: BTreeMap::from([(
                "site-origin".to_string(),
                PeerInfo {
                    deployment_id: "site-origin".to_string(),
                    ..peer("origin", "https://origin.example:9000")
                },
            )]),
            ..Default::default()
        };

        // The origin's clock once jumped ten years ahead; the hybrid clock
        // keeps allocating from there long after the clock was corrected.
        let excursion = edit_generation_wall_clock() + 10 * 365 * 24 * 60 * 60 * 1_000_000_000;
        let fence = ("site-origin".to_string(), excursion + 1);
        assert!(peer_edit_fence_is_admissible(&state, "site-local", &fence));
        record_applied_peer_edit_generation(&mut state, &fence.0, fence.1);

        // The reverse delivery of the race: g arrives after g+1 landed.
        // Without the fence it would commit last and roll g+1 back.
        assert!(peer_edit_delivery_is_stale(&state, "site-origin", excursion));
        // Equal generation (same edit's fan-out or a replay) still applies,
        // as does the next edit.
        assert!(!peer_edit_delivery_is_stale(&state, "site-origin", excursion + 1));
        assert!(!peer_edit_delivery_is_stale(&state, "site-origin", excursion + 2));

        // The window's exact boundary: a delivery trailing the mark by the
        // full window is still fenced; one nanosecond further is not — that
        // distance is no longer explicable by a genuine race, only by a
        // forged mark or an excursion the origin has left behind.
        let mark = fence.1;
        // A straggler trailing by a concrete hour must still be fenced —
        // pins the window's real magnitude, not just its symbolic boundary.
        assert!(peer_edit_delivery_is_stale(&state, "site-origin", mark - 60 * 60 * 1_000_000_000));
        assert!(peer_edit_delivery_is_stale(
            &state,
            "site-origin",
            mark - PEER_EDIT_FENCE_STALENESS_WINDOW_NANOS
        ));
        assert!(!peer_edit_delivery_is_stale(
            &state,
            "site-origin",
            mark - PEER_EDIT_FENCE_STALENESS_WINDOW_NANOS - 1
        ));

        // A pre-hybrid plain-counter origin trails such a mark by eons: it
        // is not fenced (the rc.2-era downgrade case), it just runs
        // unfenced until its counter regime catches up.
        assert!(!peer_edit_delivery_is_stale(&state, "site-origin", 3));
    }

    /// P1-15 review follow-up: a site that leaves the mesh drops below two
    /// peers, which clears its state object and restarts its generation
    /// counter at zero. A mark left over from its previous membership would
    /// make every edit it sends after rejoining look stale — i.e. the fence
    /// would silently swallow that site's edits forever.
    #[test]
    fn peer_edit_marks_do_not_outlive_the_peer_that_earned_them() {
        let mut state = SiteReplicationState::default();
        state.peers.insert(
            "origin-site".to_string(),
            PeerInfo {
                deployment_id: "origin-site".to_string(),
                ..peer("origin", "https://origin.example:9000")
            },
        );
        record_applied_peer_edit_generation(&mut state, "origin-site", 12);
        let retained = serde_json::to_vec(&state).expect("serialize state with a live peer");
        assert_eq!(
            parse_site_replication_state(&retained)
                .expect("reload")
                .applied_edit_generations
                .get("origin-site"),
            Some(&12),
            "the mark for a current peer must survive a reload"
        );

        state.peers.remove("origin-site");
        let departed = serde_json::to_vec(&state).expect("serialize state after the peer left");
        let reloaded = parse_site_replication_state(&departed).expect("reload");
        assert!(
            reloaded.applied_edit_generations.is_empty(),
            "a departed peer's mark must not fence its edits after it rejoins: {:?}",
            reloaded.applied_edit_generations
        );
        assert!(!peer_edit_delivery_is_stale(&reloaded, "origin-site", 1));
    }

    /// The unilateral-removal rejoin gap the hybrid clock closes. The origin
    /// was removed while unreachable, but THIS site never dropped it from
    /// its peer map, so the load-time mark pruning never fired and the mark
    /// from the previous membership survives. The origin's recreated state
    /// object restarts its counter, and with a plain `previous + 1` counter
    /// every delivery it sent — generations 1, 2, … below the stale mark —
    /// would be silently acked-and-dropped until the counter caught up. The
    /// wall-clock floor in `next_peer_edit_generation` lifts the restarted
    /// counter over every value the deleted lifetime handed out. Reverting
    /// the allocation to the plain counter (dropping the wall-clock max)
    /// turns the not-stale assertion red.
    #[test]
    fn hybrid_generation_unfences_a_rejoined_origin_whose_counter_restarted() {
        // First lifetime of the origin's state object: two allocations, both
        // capped by the wall clock at their own allocation.
        let mut first_life = SiteReplicationState::default();
        let straggler = next_peer_edit_generation(&mut first_life);
        let last_applied = next_peer_edit_generation(&mut first_life);
        assert!(last_applied > straggler, "allocations must be strictly increasing");

        // The receiver applied up to `last_applied` and keeps the origin in
        // its peer map across the unilateral removal — reloading must keep
        // the mark, which is exactly why pruning cannot cover this case.
        let mut receiver = SiteReplicationState::default();
        receiver.peers.insert(
            "origin-site".to_string(),
            PeerInfo {
                deployment_id: "origin-site".to_string(),
                ..peer("origin", "https://origin.example:9000")
            },
        );
        record_applied_peer_edit_generation(&mut receiver, "origin-site", last_applied);
        let mut receiver = parse_site_replication_state(&serde_json::to_vec(&receiver).expect("serialize")).expect("reload");
        assert_eq!(receiver.applied_edit_generations.get("origin-site"), Some(&last_applied));

        // The origin rejoins with a RECREATED state object: counter back at
        // zero. The wall-clock floor must lift its first allocation over the
        // previous lifetime's mark…
        let mut second_life = SiteReplicationState::default();
        let restarted = next_peer_edit_generation(&mut second_life);
        assert!(
            !peer_edit_delivery_is_stale(&receiver, "origin-site", restarted),
            "the recreated lifetime's first allocation ({restarted}) must not be fenced by the previous lifetime's mark ({last_applied})"
        );
        record_applied_peer_edit_generation(&mut receiver, "origin-site", restarted);

        // …while a pre-removal delivery still in flight stays below the new
        // floor and remains correctly fenced — the rollback the fence exists
        // to reject.
        assert!(
            peer_edit_delivery_is_stale(&receiver, "origin-site", straggler),
            "a pre-removal in-flight delivery ({straggler}) must stay fenced after the rejoin"
        );
    }

    /// Marks recorded before the hybrid clock existed are small plain-counter
    /// values, far below any wall-clock allocation: a restarted origin passes
    /// them as soon as the SENDER runs the hybrid clock — nothing changes on
    /// the wire or in the receiver, so pre-hybrid receivers get the fix too.
    /// The other direction is unchanged: among plain-counter values the
    /// generation order still fences the delivery that lost the race.
    #[test]
    fn hybrid_generation_passes_marks_recorded_by_plain_counter_receivers() {
        let mut receiver = SiteReplicationState::default();
        record_applied_peer_edit_generation(&mut receiver, "origin-site", 57);
        assert!(peer_edit_delivery_is_stale(&receiver, "origin-site", 56));
        assert!(!peer_edit_delivery_is_stale(&receiver, "origin-site", 57));

        let mut rejoined = SiteReplicationState::default();
        let restarted = next_peer_edit_generation(&mut rejoined);
        assert!(
            !peer_edit_delivery_is_stale(&receiver, "origin-site", restarted),
            "a wall-clock allocation ({restarted}) must clear a plain-counter mark (57)"
        );
    }

    #[test]
    fn test_remove_sites_prunes_retry_queue_for_removed_peer() {
        let state = SiteReplicationState {
            name: "local".to_string(),
            peers: BTreeMap::from([(
                "remote-dep".to_string(),
                PeerInfo {
                    deployment_id: "remote-dep".to_string(),
                    name: "remote".to_string(),
                    endpoint: "https://remote.example.com".to_string(),
                    ..Default::default()
                },
            )]),
            retry_queue: vec![SiteReplicationRetryEvent {
                peer_deployment_id: "remote-dep".to_string(),
                peer_endpoint: "https://remote.example.com".to_string(),
                path: "/rustfs/admin/v3/site-replication/peer/iam-item".to_string(),
                ..Default::default()
            }],
            iam_deletion_replays: vec![SiteReplicationIamDeletionReplay {
                id: "record-1".to_string(),
                peer_deployment_id: "remote-dep".to_string(),
                peer_endpoint: "https://remote.example.com".to_string(),
                entity: "iam-user:alice".to_string(),
                ..Default::default()
            }],
            ..Default::default()
        };

        let state = remove_sites(
            state,
            SRRemoveReq {
                site_names: vec!["remote".to_string()],
                ..Default::default()
            },
        );

        assert!(state.retry_queue.is_empty());
        assert!(
            state.iam_deletion_replays.is_empty(),
            "a departed peer's recorded deletions can never be replayed"
        );
    }

    #[test]
    fn test_removed_deployment_ids_for_remove_req_uses_pre_remove_state() {
        let state = SiteReplicationState {
            name: "site-c".to_string(),
            peers: BTreeMap::from([
                (
                    "site-a-dep".to_string(),
                    PeerInfo {
                        deployment_id: "site-a-dep".to_string(),
                        name: "site-a".to_string(),
                        ..peer("site-a", "https://site-a.example.com")
                    },
                ),
                (
                    "site-b-dep".to_string(),
                    PeerInfo {
                        deployment_id: "site-b-dep".to_string(),
                        name: "site-b".to_string(),
                        ..peer("site-b", "https://site-b.example.com")
                    },
                ),
                (
                    "site-c-dep".to_string(),
                    PeerInfo {
                        deployment_id: "site-c-dep".to_string(),
                        name: "site-c".to_string(),
                        ..peer("site-c", "https://site-c.example.com")
                    },
                ),
            ]),
            ..Default::default()
        };

        let removed = removed_deployment_ids_for_remove_req(
            &state,
            &SRRemoveReq {
                site_names: vec!["site-b".to_string()],
                ..Default::default()
            },
        );
        assert_eq!(removed, HashSet::from(["site-b-dep".to_string()]));

        let removed_local = removed_deployment_ids_for_remove_req(
            &state,
            &SRRemoveReq {
                site_names: vec!["site-c".to_string()],
                ..Default::default()
            },
        );
        assert_eq!(
            removed_local,
            HashSet::from(["site-a-dep".to_string(), "site-b-dep".to_string(), "site-c-dep".to_string()])
        );
    }

    fn endpoint_refresh_remove_fixture() -> (SiteReplicationState, PendingEndpointRefresh, PeerInfo) {
        let local = PeerInfo {
            deployment_id: "site-a-dep".to_string(),
            name: "site-a".to_string(),
            ..peer("site-a", "https://site-a.example.com")
        };
        let edited = PeerInfo {
            deployment_id: "site-b-dep".to_string(),
            name: "site-b".to_string(),
            ..peer("site-b", "https://new-site-b.example.com")
        };
        let unavailable = PeerInfo {
            deployment_id: "site-c-dep".to_string(),
            name: "site-c".to_string(),
            ..peer("site-c", "https://site-c.example.com")
        };
        let peers = BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (edited.deployment_id.clone(), edited.clone()),
            (unavailable.deployment_id.clone(), unavailable),
        ]);
        let pending = PendingEndpointRefresh {
            id: "refresh-1".to_string(),
            peer: edited,
            remote_peers: peers.clone(),
            acked_deployment_ids: BTreeSet::from(["site-b-dep".to_string()]),
            ..Default::default()
        };
        let state = SiteReplicationState {
            name: local.name.clone(),
            peers,
            pending_endpoint_refresh: Some(pending.clone()),
            ..Default::default()
        };
        (state, pending, local)
    }

    #[test]
    fn pending_endpoint_refresh_allows_removing_every_unacked_peer() {
        let (state, pending, local) = endpoint_refresh_remove_fixture();
        let remove_unacked = SRRemoveReq {
            site_names: vec!["site-c".to_string()],
            ..Default::default()
        };
        let remove_acked_only = SRRemoveReq {
            site_names: vec!["site-b".to_string()],
            ..Default::default()
        };

        assert!(pending_endpoint_refresh_allows_remove(&state, &pending, &local, &remove_unacked));
        assert!(!pending_endpoint_refresh_allows_remove(&state, &pending, &local, &remove_acked_only));
        assert!(pending_endpoint_refresh_allows_remove(
            &state,
            &pending,
            &local,
            &SRRemoveReq {
                remove_all: true,
                ..Default::default()
            }
        ));
    }

    /// The peer-side edit handler journals a refresh with no `remote_peers`
    /// and commits it inside the same request. That journal reads as complete
    /// on sight, so the reconcile tick must not adopt it: committing it here
    /// would use `edit_state` (no local-name sync) and would clear the journal
    /// under the request that owns it, whose own commit then reports the
    /// refresh as changed and denies the coordinator its acknowledgement.
    /// Needs a live store to exercise, so pin the shape instead: the undo
    /// must cover every bucket the pass already rewrote, not only the one
    /// holding the lock when the removal was noticed.
    #[test]
    fn an_interrupted_endpoint_refresh_undoes_every_bucket_it_rewrote() {
        let body = include_str!("site_replication.rs")
            .split("async fn refresh_bucket_targets_after_endpoint_edit")
            .nth(1)
            .and_then(|rest| rest.split("async fn site_bucket_resync_manifest_entry").next())
            .expect("refresh body");

        assert!(body.contains("rewritten.push(bucket.name.clone());"));
        assert!(
            body.contains("for name in "),
            "the removal undo must walk every bucket rewritten in this pass"
        );
    }

    #[test]
    fn a_pending_endpoint_refresh_pins_its_ilm_expiry_override() {
        let (_, pending, _) = endpoint_refresh_remove_fixture();
        let with_override = PendingEndpointRefresh {
            ilm_expiry_override: Some(true),
            ..pending.clone()
        };

        assert!(
            !endpoint_refresh_ilm_override_conflicts(&with_override, None),
            "re-running the edit without the flag redrives the pinned refresh"
        );
        assert!(!endpoint_refresh_ilm_override_conflicts(&with_override, Some(true)));
        assert!(
            endpoint_refresh_ilm_override_conflicts(&with_override, Some(false)),
            "a different requested value must be rejected, not silently ignored"
        );
        assert!(
            endpoint_refresh_ilm_override_conflicts(&pending, Some(false)),
            "the journal pins an unset override too"
        );
    }

    #[test]
    fn a_peer_side_endpoint_refresh_journal_is_not_resumed_locally() {
        let (state, coordinator_pending, local) = endpoint_refresh_remove_fixture();
        let peer_side = PendingEndpointRefresh {
            remote_peers: BTreeMap::new(),
            acked_deployment_ids: BTreeSet::new(),
            ..coordinator_pending.clone()
        };

        assert!(pending_endpoint_refresh_is_locally_driven(&coordinator_pending));
        assert!(!pending_endpoint_refresh_is_locally_driven(&peer_side));
        assert!(
            pending_endpoint_refresh_is_complete(&state, &peer_side, &local),
            "a peer-side journal has no required peers, so only the driver guard keeps the tick off it"
        );
        assert!(
            include_str!("site_replication.rs")
                .split("async fn resume_pending_endpoint_refresh")
                .nth(1)
                .and_then(|rest| rest.split("async fn pending_remove_ready_to_finalize").next())
                .expect("resume body")
                .contains("pending_endpoint_refresh_is_locally_driven"),
            "the resume path must refuse a journal it does not own"
        );
    }

    #[test]
    fn pending_endpoint_refresh_completion_ignores_a_peer_removed_from_the_topology() {
        let (mut state, pending, local) = endpoint_refresh_remove_fixture();
        assert!(!pending_endpoint_refresh_is_complete(&state, &pending, &local));

        state.peers.remove("site-c-dep");
        assert!(pending_endpoint_refresh_is_complete(&state, &pending, &local));
    }

    #[test]
    fn removing_the_edited_peer_discards_its_pending_endpoint_refresh() {
        let (state, pending, _) = endpoint_refresh_remove_fixture();
        assert_eq!(
            endpoint_refresh_postwrite_state(&state, &pending.id, &pending.peer.deployment_id),
            EndpointRefreshPostwriteState::Current
        );
        let mut state = remove_sites(
            state,
            SRRemoveReq {
                site_names: vec!["site-b".to_string(), "site-c".to_string()],
                ..Default::default()
            },
        );

        discard_endpoint_refresh_if_target_was_removed(&mut state);

        assert!(pending_endpoint_refresh(&state).is_none());
        assert!(
            state
                .retry_queue
                .iter()
                .all(|event| event.path != SITE_REPLICATION_ENDPOINT_REFRESH_RETRY_PATH)
        );
        assert_eq!(
            endpoint_refresh_postwrite_state(&state, &pending.id, &pending.peer.deployment_id),
            EndpointRefreshPostwriteState::TargetRemoved,
            "a refresh write racing this removal must clean the stale target it may have restored"
        );

        let mut completed = endpoint_refresh_remove_fixture().0;
        completed.pending_endpoint_refresh = None;
        assert_eq!(
            endpoint_refresh_postwrite_state(&completed, &pending.id, &pending.peer.deployment_id),
            EndpointRefreshPostwriteState::Superseded
        );
    }

    #[test]
    fn test_normalize_join_peers_rewrites_local_endpoint_to_real_deployment_id() {
        let local_peer = PeerInfo {
            deployment_id: "real-local".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let peers = BTreeMap::from([
            (
                "hash-local".to_string(),
                PeerInfo {
                    deployment_id: "hash-local".to_string(),
                    ..peer("local", "https://local.example.com/")
                },
            ),
            (
                "hash-remote".to_string(),
                PeerInfo {
                    deployment_id: "hash-remote".to_string(),
                    ..peer("remote", "https://remote.example.com")
                },
            ),
        ]);

        let normalized = normalize_join_peers_for_local(&local_peer, peers);

        assert!(normalized.contains_key("real-local"));
        assert!(!normalized.contains_key("hash-local"));
        assert!(normalized.contains_key("hash-remote"));
    }

    #[test]
    fn test_peer_identity_join_snapshot_uses_verified_ids() {
        let actual = ["site-a", "site-b", "site-c"].map(|name| PeerInfo {
            deployment_id: format!("{name}-deployment"),
            ..peer(name, &format!("https://{name}.example.com:9000"))
        });
        let preflight = actual
            .iter()
            .map(|peer| preflight_site("reported-name", &peer.endpoint, &peer.deployment_id, 0))
            .collect::<Vec<_>>();
        let sites = actual
            .iter()
            .map(|peer| PeerSite {
                name: peer.name.clone(),
                endpoint: peer.endpoint.clone(),
                skip_tls_verify: true,
                ca_cert_pem: "requested-ca".to_string(),
                ..Default::default()
            })
            .collect();
        let state = merge_add_sites(
            SiteReplicationState::default(),
            actual[0].clone(),
            sites,
            &preflight,
            "svc-ak".to_string(),
            "root".to_string(),
            false,
        );
        assert_eq!(state.peers.len(), actual.len());
        for expected in &actual {
            let stored = state
                .peers
                .get(&expected.deployment_id)
                .expect("verified ID in initial join map");
            assert_eq!(stored.name, expected.name);
            assert_eq!(stored.endpoint, expected.endpoint);
            assert!(stored.skip_tls_verify);
            assert_eq!(stored.ca_cert_pem, "requested-ca");
        }
        for local in &actual[1..] {
            let mut joined = SiteReplicationState::default();
            apply_peer_join(
                &mut joined,
                local,
                SRPeerJoinReq {
                    peers: state.peers.clone(),
                    ..Default::default()
                },
                true,
            );
            assert_eq!(joined.peers.keys().collect::<Vec<_>>(), state.peers.keys().collect::<Vec<_>>());
        }
    }

    #[test]
    fn test_peer_identity_legacy_edit_does_not_restore_placeholder() {
        let actual = PeerInfo {
            deployment_id: "actual-remote".to_string(),
            ..peer("remote", "http://remote.example.com:9000")
        };
        for name in ["remote", ""] {
            let state = SiteReplicationState {
                peers: BTreeMap::from([(actual.deployment_id.clone(), actual.clone())]),
                ..Default::default()
            };
            let mut incoming = PeerInfo {
                deployment_id: deployment_id_for_endpoint("https://REMOTE.example.com:9000/"),
                sync_state: SyncStatus::Enable,
                ..peer(name, "https://REMOTE.example.com:9000/")
            };
            align_peer_edit_deployment_id(&state, &mut incoming);
            let state = update_peer(state, incoming, None);
            assert_eq!(state.peers.len(), 1);
            assert_eq!(state.peers[&actual.deployment_id].sync_state, SyncStatus::Enable);
        }
    }

    #[test]
    fn test_peer_identity_finalization_repairs_legacy_three_site_join() {
        let actual = ["site-a", "site-b", "site-c"].map(|name| PeerInfo {
            deployment_id: format!("{name}-deployment"),
            ..peer(name, &format!("http://{name}.example.com:9000"))
        });
        let sites = actual
            .iter()
            .map(|peer| PeerSite {
                name: peer.name.clone(),
                endpoint: peer.endpoint.clone(),
                ..Default::default()
            })
            .collect();
        let mut coordinator = merge_add_sites(
            SiteReplicationState::default(),
            actual[0].clone(),
            sites,
            &[],
            "svc-ak".to_string(),
            "root".to_string(),
            true,
        );
        let join = SRPeerJoinReq {
            peers: coordinator.peers.clone(),
            ..Default::default()
        };
        for remote in &actual[1..] {
            coordinator = reconcile_peer_with_actual_identity(coordinator, remote.clone());
        }
        mark_unknown_peer_sync_enabled(&mut coordinator.peers);

        for local in &actual[1..] {
            let mut state = SiteReplicationState::default();
            apply_peer_join(&mut state, local, join.clone(), true);
            for mut incoming in coordinator.peers.values().cloned() {
                align_peer_edit_deployment_id(&state, &mut incoming);
                state = apply_internal_peer_edit(state, local, incoming, None).expect("finalize peer identity");
            }
            assert_eq!(state.peers.len(), actual.len(), "finalization must not retain placeholder peers");
            for expected in &actual {
                let stored = existing_peer_for_endpoint(&state, &expected.endpoint).expect("peer remains configured");
                assert_eq!(stored.deployment_id, expected.deployment_id, "observer: {}", local.name);
                assert_eq!(stored.sync_state, SyncStatus::Enable);
            }
        }
    }

    #[test]
    fn test_peer_identity_edit_replaces_placeholder_for_canonical_endpoint() {
        let local = PeerInfo {
            deployment_id: "local-deployment".to_string(),
            ..peer("local", "https://local.example.com:9000")
        };
        let endpoint = "http://remote.example.com:9000";
        let placeholder = PeerInfo {
            deployment_id: deployment_id_for_endpoint(endpoint),
            ..peer("remote", endpoint)
        };
        for deployment_id in ["00000000-0000-4000-8000-000000000001", "ffffffff-ffff-4fff-bfff-ffffffffffff"] {
            for name in ["remote", ""] {
                for already_present in [false, true] {
                    let mut incoming = PeerInfo {
                        deployment_id: deployment_id.to_string(),
                        sync_state: SyncStatus::Enable,
                        ..peer(name, "https://REMOTE.example.com:9000/")
                    };
                    let mut state = SiteReplicationState {
                        peers: BTreeMap::from([
                            (local.deployment_id.clone(), local.clone()),
                            (placeholder.deployment_id.clone(), placeholder.clone()),
                        ]),
                        ..Default::default()
                    };
                    if already_present {
                        state.peers.insert(incoming.deployment_id.clone(), incoming.clone());
                    }
                    align_peer_edit_deployment_id(&state, &mut incoming);
                    let state = apply_internal_peer_edit(state, &local, incoming, None).expect("repair peer identity");
                    assert_eq!(state.peers.len(), 2, "repair must replace, not duplicate, the placeholder");
                    assert!(!state.peers.contains_key(&placeholder.deployment_id));
                    assert!(state.peers.contains_key(deployment_id));
                    let normalized = normalize_peer_map_by_identity(state.peers);
                    assert!(normalized.contains_key(deployment_id), "normalization must retain the actual ID");
                }
            }
        }
    }

    #[test]
    fn test_reconcile_peer_with_actual_identity_replaces_endpoint_hash_key() {
        let mut state = SiteReplicationState::default();
        state.peers.insert(
            "local".to_string(),
            PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com")
            },
        );
        state.peers.insert(
            "hash-remote".to_string(),
            PeerInfo {
                deployment_id: "hash-remote".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
        );

        let reconciled = reconcile_peer_with_actual_identity(
            state,
            PeerInfo {
                deployment_id: "real-remote".to_string(),
                ..peer("remote", "https://remote.example.com/")
            },
        );

        assert!(reconciled.peers.contains_key("local"));
        assert!(reconciled.peers.contains_key("real-remote"));
        assert!(!reconciled.peers.contains_key("hash-remote"));
    }

    #[test]
    fn test_sync_state_name_for_local_peer_updates_top_level_name() {
        let mut state = SiteReplicationState {
            name: "old-local".to_string(),
            ..Default::default()
        };
        let local_peer = PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("old-local", "https://local.example.com")
        };
        let incoming = PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("new-local", "https://local.example.com/")
        };

        state = sync_state_name_for_local_peer(state, &local_peer, &incoming);

        assert_eq!(state.name, "new-local");
    }

    #[test]
    fn test_validate_remove_sites_req_rejects_empty_and_unknown_sites() {
        let mut state = SiteReplicationState {
            name: "local".to_string(),
            ..Default::default()
        };
        state.peers.insert(
            "remote".to_string(),
            PeerInfo {
                deployment_id: "remote".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
        );

        assert!(validate_remove_sites_req(&state, &SRRemoveReq::default()).is_err());
        assert!(
            validate_remove_sites_req(
                &state,
                &SRRemoveReq {
                    remove_all: true,
                    site_names: vec!["remote".to_string()],
                    ..Default::default()
                }
            )
            .is_err()
        );
        assert!(
            validate_remove_sites_req(
                &state,
                &SRRemoveReq {
                    site_names: vec!["missing".to_string()],
                    ..Default::default()
                }
            )
            .is_err()
        );
        assert!(
            validate_remove_sites_req(
                &state,
                &SRRemoveReq {
                    site_names: vec!["remote".to_string()],
                    ..Default::default()
                }
            )
            .is_ok()
        );
    }

    #[test]
    fn test_remove_sites_keeps_local_success_with_peer_errors() {
        let mut state = SiteReplicationState::default();
        state.peers.insert(
            "local".to_string(),
            PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com")
            },
        );
        state.peers.insert(
            "remote".to_string(),
            PeerInfo {
                deployment_id: "remote".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
        );

        let state = remove_sites(
            state,
            SRRemoveReq {
                remove_all: true,
                ..Default::default()
            },
        );
        let status =
            site_replication_remove_status(&["peer request to https://remote.example.com failed with 403 Forbidden".to_string()]);

        assert!(state.peers.is_empty());
        assert_eq!(
            status.status, SITE_REPL_REMOVE_PARTIAL,
            "a removal whose peer could not be notified must not report unqualified success"
        );
        assert!(status.err_detail.contains("failed to notify 1 peer"));
        assert!(status.err_detail.contains("403 Forbidden"));

        // The fully-notified path stays byte-identical for existing clients.
        let clean = site_replication_remove_status(&[]);
        assert_eq!(clean.status, SITE_REPL_REMOVE_SUCCESS);
        assert!(clean.err_detail.is_empty());
    }

    #[test]
    fn test_remove_sites_drops_resync_status_for_removed_peer() {
        let mut state = SiteReplicationState {
            name: "local".to_string(),
            ..Default::default()
        };
        state.peers.insert(
            "local-deployment".to_string(),
            PeerInfo {
                deployment_id: "local-deployment".to_string(),
                ..peer("local", "https://local.example.com")
            },
        );
        state.peers.insert(
            "remote-a-deployment".to_string(),
            PeerInfo {
                deployment_id: "remote-a-deployment".to_string(),
                ..peer("remote-a", "https://remote-a.example.com")
            },
        );
        state.peers.insert(
            "remote-b-deployment".to_string(),
            PeerInfo {
                deployment_id: "remote-b-deployment".to_string(),
                ..peer("remote-b", "https://remote-b.example.com")
            },
        );
        state.resync_status.insert(
            "remote-a-deployment".to_string(),
            SRResyncOpStatus {
                resync_id: "stale-a".to_string(),
                status: "success".to_string(),
                ..Default::default()
            },
        );
        state.resync_status.insert(
            "remote-a-legacy-key".to_string(),
            SRResyncOpStatus {
                resync_id: "stale-a-legacy".to_string(),
                status: "success".to_string(),
                ..Default::default()
            },
        );
        state.resync_status.insert(
            "remote-b-deployment".to_string(),
            SRResyncOpStatus {
                resync_id: "active-b".to_string(),
                status: "success".to_string(),
                ..Default::default()
            },
        );

        let state = remove_sites(
            state,
            SRRemoveReq {
                site_names: vec!["remote-a".to_string()],
                ..Default::default()
            },
        );

        assert!(state.peers.contains_key("local-deployment"));
        assert!(!state.peers.contains_key("remote-a-deployment"));
        assert!(state.peers.contains_key("remote-b-deployment"));
        assert!(!state.resync_status.contains_key("remote-a-deployment"));
        assert!(!state.resync_status.contains_key("remote-a-legacy-key"));
        assert!(state.resync_status.contains_key("remote-b-deployment"));
    }

    #[test]
    fn test_remove_sites_prunes_orphan_resync_status_without_matching_site() {
        let mut state = SiteReplicationState {
            name: "local".to_string(),
            ..Default::default()
        };
        state.peers.insert(
            "remote-a-deployment".to_string(),
            PeerInfo {
                deployment_id: "remote-a-deployment".to_string(),
                ..peer("remote-a", "https://remote-a.example.com")
            },
        );
        state.peers.insert(
            "remote-b-deployment".to_string(),
            PeerInfo {
                deployment_id: "remote-b-deployment".to_string(),
                ..peer("remote-b", "https://remote-b.example.com")
            },
        );
        state.resync_status.insert(
            "remote-a-deployment".to_string(),
            SRResyncOpStatus {
                resync_id: "active-a".to_string(),
                status: "success".to_string(),
                ..Default::default()
            },
        );
        state.resync_status.insert(
            "removed-deployment".to_string(),
            SRResyncOpStatus {
                resync_id: "orphaned".to_string(),
                status: "success".to_string(),
                ..Default::default()
            },
        );

        let state = remove_sites(
            state,
            SRRemoveReq {
                site_names: vec!["missing-site".to_string()],
                ..Default::default()
            },
        );

        assert!(state.peers.contains_key("remote-a-deployment"));
        assert!(state.peers.contains_key("remote-b-deployment"));
        assert!(state.resync_status.contains_key("remote-a-deployment"));
        assert!(!state.resync_status.contains_key("removed-deployment"));
    }

    #[test]
    fn test_remove_sites_clears_state_when_local_site_is_removed() {
        let mut state = SiteReplicationState {
            name: "local".to_string(),
            ..Default::default()
        };
        state.peers.insert(
            "local-deployment".to_string(),
            PeerInfo {
                deployment_id: "local-deployment".to_string(),
                ..peer("local", "https://local.example.com")
            },
        );
        state.peers.insert(
            "remote-a-deployment".to_string(),
            PeerInfo {
                deployment_id: "remote-a-deployment".to_string(),
                ..peer("remote-a", "https://remote-a.example.com")
            },
        );
        state.peers.insert(
            "remote-b-deployment".to_string(),
            PeerInfo {
                deployment_id: "remote-b-deployment".to_string(),
                ..peer("remote-b", "https://remote-b.example.com")
            },
        );
        state.resync_status.insert(
            "remote-a-deployment".to_string(),
            SRResyncOpStatus {
                resync_id: "active-a".to_string(),
                status: "success".to_string(),
                ..Default::default()
            },
        );

        let state = remove_sites(
            state,
            SRRemoveReq {
                site_names: vec!["local".to_string()],
                ..Default::default()
            },
        );

        assert!(state.peers.is_empty());
        assert!(state.resync_status.is_empty());
    }

    #[test]
    fn test_site_replication_remove_status_truncates_peer_error_detail() {
        let long_peer_body = "peer response body ".repeat(40);
        let status = site_replication_remove_status(&[format!(
            "https://remote.example.com: peer request failed with 403 Forbidden: {long_peer_body}"
        )]);

        assert!(status.err_detail.contains("403 Forbidden"));
        assert!(status.err_detail.contains("truncated"));
        assert!(!status.err_detail.contains(&long_peer_body));
    }

    #[test]
    fn test_site_replication_remove_status_caps_final_error_detail() {
        let peer_errors: Vec<String> = (0..8)
            .map(|idx| format!("https://remote-{idx}.example.com: {}", "peer response body ".repeat(40)))
            .collect();
        let status = site_replication_remove_status(&peer_errors);

        assert!(status.err_detail.chars().count() <= SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT);
        assert!(status.err_detail.contains("truncated"));
    }

    #[test]
    fn test_update_peer_respects_ilm_expiry_override() {
        let peer = peer("remote", "https://remote.example.com");

        let state = update_peer(SiteReplicationState::default(), peer, Some(true));

        assert!(state.peers.values().next().unwrap().replicate_ilm_expiry);
    }

    #[test]
    fn test_edit_state_updates_ilm_expiry_for_all_peers() {
        let mut state = SiteReplicationState::default();
        state.peers.insert(
            "local".to_string(),
            PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com")
            },
        );
        state.peers.insert(
            "remote".to_string(),
            PeerInfo {
                deployment_id: "remote".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
        );

        let edited = edit_state(state, PeerInfo::default(), Some(true));

        assert!(edited.peers.values().all(|peer| peer.replicate_ilm_expiry));
    }

    fn endpoint_only_edit_fixture() -> (SiteReplicationState, PeerInfo, PeerInfo) {
        let local = PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("sr3-a", "https://site-a.example.com")
        };
        let edited = PeerInfo {
            deployment_id: "edited".to_string(),
            ..peer("sr3-c", "https://site-c.example.com")
        };
        let state = SiteReplicationState {
            name: "sr3-a".to_string(),
            peers: BTreeMap::from([("local".to_string(), local.clone()), ("edited".to_string(), edited)]),
            ..Default::default()
        };
        // What `mc admin replicate update --deployment-id <ID> --endpoint <URL>`
        // sends: the deployment ID and the new endpoint, no name.
        let incoming = PeerInfo {
            deployment_id: "edited".to_string(),
            ..peer("", "https://moved-c.example.com")
        };
        (state, local, incoming)
    }

    #[test]
    fn test_endpoint_only_edit_keeps_stored_peer_name_on_editing_site() {
        let (state, _, incoming) = endpoint_only_edit_fixture();

        let edited = edit_state(state, incoming, None);

        let peer = &edited.peers["edited"];
        assert_eq!(peer.name, "sr3-c");
        assert_eq!(peer.endpoint, "https://moved-c.example.com");
        assert_eq!(edited.name, "sr3-a");
        assert_eq!(edited.peers.len(), 2);
    }

    #[test]
    fn test_endpoint_only_edit_keeps_stored_peer_name_on_receivers() {
        let (state, local, incoming) = endpoint_only_edit_fixture();

        let updated = apply_internal_peer_edit(state, &local, incoming, None).expect("endpoint-only edit");

        assert_eq!(updated.peers["edited"].name, "sr3-c");
        assert_eq!(updated.peers["edited"].endpoint, "https://moved-c.example.com");
        assert_eq!(updated.name, "sr3-a");
    }

    #[test]
    fn test_endpoint_only_edit_keeps_name_on_the_edited_site_itself() {
        let (mut state, _, incoming) = endpoint_only_edit_fixture();
        state.name = "sr3-c".to_string();
        let edited_local = PeerInfo {
            deployment_id: "edited".to_string(),
            ..peer("sr3-c", "https://moved-c.example.com")
        };

        let updated = apply_internal_peer_edit(state, &edited_local, incoming, None).expect("endpoint-only edit");

        assert_eq!(updated.peers["edited"].name, "sr3-c");
        assert_eq!(updated.name, "sr3-c");
    }

    #[test]
    fn test_public_endpoint_only_edit_carries_stored_name_to_peers() {
        let (state, _, mut incoming) = endpoint_only_edit_fixture();

        fill_omitted_peer_edit_name(&state, &mut incoming);

        assert_eq!(incoming.name, "sr3-c");
        assert_eq!(normalize_peer_info(incoming).name, "sr3-c");
    }

    #[test]
    fn test_peer_edit_name_rules_for_renames_and_unknown_peers() {
        let (state, local, mut incoming) = endpoint_only_edit_fixture();
        incoming.name = "renamed".to_string();
        let renamed = apply_internal_peer_edit(state.clone(), &local, incoming, None).expect("rename");
        assert_eq!(renamed.peers["edited"].name, "renamed");

        // A peer this site does not know yet still gets its name inferred
        // from the endpoint, as add and join have always done.
        let mut unknown = PeerInfo {
            deployment_id: "new".to_string(),
            ..peer("", "http://new-site.example.com:9000")
        };
        fill_omitted_peer_edit_name(&state, &mut unknown);
        assert!(unknown.name.is_empty());
        let added = update_peer(state, unknown, None);
        assert_eq!(added.peers["new"].name, "new-site.example.com");
    }

    #[test]
    fn test_peer_deployment_id_for_endpoint_matches_normalized_endpoint() {
        let mut state = SiteReplicationState::default();
        let mut remote = peer("remote", "https://remote.example.com");
        remote.deployment_id = "remote-dep".to_string();
        state.peers.insert(remote.deployment_id.clone(), remote);

        let deployment_id = peer_deployment_id_for_endpoint(&state, "https://remote.example.com/");

        assert_eq!(deployment_id.as_deref(), Some("remote-dep"));
    }

    fn site_repl_config(peer: &str) -> PersistedReplicationConfiguration {
        PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(
                &format!("arn:rustfs:replication::{peer}:photos"),
                1,
                &format!("site-repl-{peer}"),
            )],
        }
    }

    fn replication_target(deployment_id: &str, endpoint: &str, secret: &str) -> BucketTarget {
        BucketTarget {
            source_bucket: "photos".to_string(),
            target_bucket: "photos".to_string(),
            endpoint: endpoint.to_string(),
            deployment_id: deployment_id.to_string(),
            arn: format!("arn:rustfs:replication::{deployment_id}:photos"),
            target_type: BucketTargetType::ReplicationService,
            credentials: Some(crate::admin::storage_api::bucket::target::Credentials {
                access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                secret_key: secret.to_string(),
                session_token: None,
                expiration: None,
            }),
            ..Default::default()
        }
    }

    fn state_with_peer(deployment_id: &str, endpoint: &str) -> SiteReplicationState {
        let mut state = SiteReplicationState::default();
        state.peers.insert(
            deployment_id.to_string(),
            PeerInfo {
                deployment_id: deployment_id.to_string(),
                ..peer(deployment_id, endpoint)
            },
        );
        state
    }

    // Bucket targets are writable by anyone holding `admin:SetBucketTarget`. Recovering a
    // secret from a target that merely carries the site-replicator access key would let such
    // a principal choose the secret for the broadly privileged replication account.
    #[test]
    fn test_secret_recovery_rejects_target_outside_the_peer_topology() {
        let state = state_with_peer("remote", "http://remote.example.com:9000");

        assert!(
            bucket_target_matches_configured_peer(
                &replication_target("remote", "remote.example.com:9000", "shared-secret"),
                &state
            ),
            "a target naming a configured peer at its recorded endpoint is ours"
        );
        assert!(
            !bucket_target_matches_configured_peer(
                &replication_target("attacker", "attacker.example.com:9000", "planted-secret"),
                &state
            ),
            "a target naming an unknown deployment must never seed the replication account"
        );
        assert!(
            !bucket_target_matches_configured_peer(
                &replication_target("remote", "attacker.example.com:9000", "planted-secret"),
                &state
            ),
            "a target reusing a peer id but pointing elsewhere must not seed the account"
        );
    }

    // A transient store failure must not be read as "the account is gone" and trigger a
    // reseed that overwrites a live account.
    #[test]
    fn test_only_missing_account_errors_allow_reseeding() {
        use rustfs_iam::error::Error as IamError;

        assert!(is_missing_service_account_error(&IamError::NoSuchAccount("x".into())));
        assert!(is_missing_service_account_error(&IamError::NoSuchServiceAccount("x".into())));
        assert!(is_missing_service_account_error(&IamError::ConfigNotFound));
        assert!(
            !is_missing_service_account_error(&IamError::IAMActionNotAllowed),
            "a permission failure is not evidence that the account is absent"
        );
    }

    fn lc_rule(
        id: &str,
        expiry_days: Option<i32>,
        transition_days: Option<i32>,
    ) -> rustfs_gateway_types::persistence::PersistedLifecycleRule {
        rustfs_gateway_types::persistence::PersistedLifecycleRule {
            id: Some(id.to_string()),
            status: "Enabled".to_owned(),
            prefix: Some(String::new()),
            expiration: expiry_days.map(|days| rustfs_gateway_types::persistence::PersistedLifecycleExpiration {
                days: Some(days),
                ..Default::default()
            }),
            transitions: transition_days.map(|days| {
                vec![rustfs_gateway_types::persistence::PersistedTransition {
                    days: Some(days),
                    storage_class: Some("GLACIER".to_owned()),
                    date: None,
                }]
            }),
            abort_incomplete_multipart_upload: None,
            del_marker_expiration: None,
            filter: None,
            noncurrent_version_expiration: None,
            noncurrent_version_transitions: None,
        }
    }

    fn lc_config(
        rules: Vec<rustfs_gateway_types::persistence::PersistedLifecycleRule>,
    ) -> rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
        rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
            rules,
            expiry_updated_at: None,
        }
    }

    fn rule_ids(config: &rustfs_gateway_types::persistence::PersistedLifecycleConfiguration) -> Vec<&str> {
        config.rules.iter().filter_map(|rule| rule.id.as_deref()).collect()
    }

    /// P1-1 red-light: an incoming expiry-only document must not erase the
    /// receiver's local transition/tiering rules (today the receiver
    /// overwrites the whole lifecycle config).
    #[test]
    fn test_merge_incoming_lifecycle_preserves_local_transition_rule() {
        let merged = merge_incoming_lifecycle_config(
            Some(lc_config(vec![lc_rule("e1", Some(7), None)])),
            Some(lc_config(vec![lc_rule("t1", None, Some(30))])),
            None,
        )
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");

        let mut ids = rule_ids(&merged);
        ids.sort_unstable();
        assert_eq!(ids, vec!["e1", "t1"]);
        let t1 = merged.rules.iter().find(|rule| rule.id.as_deref() == Some("t1")).unwrap();
        assert!(t1.transitions.as_ref().is_some_and(|t| !t.is_empty()), "local transition must survive");
    }

    /// Same-id incoming rule updates the expiry side but the local transition
    /// side is authoritative (MinIO `CloneNonTransition` + restore).
    #[test]
    fn test_merge_incoming_lifecycle_same_id_keeps_local_transition() {
        let merged = merge_incoming_lifecycle_config(
            Some(lc_config(vec![lc_rule("r1", Some(7), None)])),
            Some(lc_config(vec![lc_rule("r1", Some(1), Some(30))])),
            None,
        )
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");

        assert_eq!(merged.rules.len(), 1);
        let r1 = &merged.rules[0];
        assert_eq!(r1.expiration.as_ref().and_then(|e| e.days), Some(7), "incoming expiry wins");
        assert!(
            r1.transitions.as_ref().is_some_and(|t| !t.is_empty()),
            "local transition is authoritative"
        );
    }

    /// Trust boundary: whatever the peer sends, its transition fields never
    /// land here — a new incoming rule is stripped to its expiry parts.
    #[test]
    fn test_merge_incoming_lifecycle_strips_incoming_transitions() {
        let merged = merge_incoming_lifecycle_config(
            Some(lc_config(vec![lc_rule("r1", Some(7), Some(1))])),
            Some(lc_config(vec![lc_rule("t1", None, Some(30))])),
            None,
        )
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");

        let r1 = merged.rules.iter().find(|rule| rule.id.as_deref() == Some("r1")).unwrap();
        assert!(
            r1.transitions.as_ref().is_none_or(|t| t.is_empty()),
            "incoming transition fields must be discarded"
        );
    }

    /// A local rule whose expiry part was dropped upstream loses only the
    /// expiry fields; a pure-expiry rule disappears entirely.
    #[test]
    fn test_merge_incoming_lifecycle_dropped_rule_strips_expiry_keeps_transition() {
        let merged = merge_incoming_lifecycle_config(
            Some(lc_config(vec![lc_rule("other", Some(3), None)])),
            Some(lc_config(vec![
                lc_rule("mixed", Some(1), Some(30)),
                lc_rule("pure-expiry", Some(2), None),
            ])),
            None,
        )
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");

        let mut ids = rule_ids(&merged);
        ids.sort_unstable();
        assert_eq!(ids, vec!["mixed", "other"], "pure-expiry rule not in the incoming set is removed");
        let mixed = merged.rules.iter().find(|rule| rule.id.as_deref() == Some("mixed")).unwrap();
        assert!(mixed.expiration.is_none(), "expiry side cleared");
        assert!(mixed.transitions.as_ref().is_some_and(|t| !t.is_empty()), "transition side kept");
    }

    /// Peer lifecycle delete merges with the empty set: local transition rules
    /// survive with their expiry parts cleared; only when nothing remains does
    /// the whole config disappear.
    #[test]
    fn test_merge_incoming_lifecycle_delete_merges_with_empty() {
        let merged = merge_incoming_lifecycle_config(
            None,
            Some(lc_config(vec![
                lc_rule("mixed", Some(1), Some(30)),
                lc_rule("pure-expiry", Some(2), None),
            ])),
            None,
        )
        .expect("expiry timestamp must remain encodable")
        .expect("transition rules must survive a peer lifecycle delete");
        assert_eq!(rule_ids(&merged), vec!["mixed"]);
        assert!(merged.rules[0].expiration.is_none());

        assert!(
            merge_incoming_lifecycle_config(None, Some(lc_config(vec![lc_rule("pure-expiry", Some(2), None)])), None)
                .expect("expiry timestamp must remain encodable")
                .is_none(),
            "an all-expiry config deletes cleanly"
        );
    }

    /// Disabled rules must survive the merge like enabled ones — the merge
    /// must not reuse ENABLED-filtered helpers.
    #[test]
    fn test_merge_incoming_lifecycle_keeps_disabled_transition_rule() {
        let mut disabled = lc_rule("t-disabled", None, Some(30));
        disabled.status = "Disabled".to_owned();

        let merged = merge_incoming_lifecycle_config(
            Some(lc_config(vec![lc_rule("e1", Some(7), None)])),
            Some(lc_config(vec![disabled])),
            None,
        )
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");

        let mut ids = rule_ids(&merged);
        ids.sort_unstable();
        assert_eq!(ids, vec!["e1", "t-disabled"]);
    }

    /// Abort-multipart-only rules carry no expiry semantics: local ones stay
    /// untouched, incoming ones are not installed (they are site-local, like
    /// MinIO's sender-side filter).
    #[test]
    fn test_merge_incoming_lifecycle_abort_mpu_rules_stay_local() {
        let abort_only = |id: &str| rustfs_gateway_types::persistence::PersistedLifecycleRule {
            id: Some(id.to_string()),
            status: "Enabled".to_owned(),
            prefix: Some(String::new()),
            abort_incomplete_multipart_upload: Some(rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                days_after_initiation: Some(3),
            }),
            del_marker_expiration: None,
            expiration: None,
            filter: None,
            noncurrent_version_expiration: None,
            noncurrent_version_transitions: None,
            transitions: None,
        };

        let merged = merge_incoming_lifecycle_config(
            Some(lc_config(vec![abort_only("incoming-abort"), lc_rule("e1", Some(7), None)])),
            Some(lc_config(vec![abort_only("local-abort")])),
            None,
        )
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");

        let mut ids = rule_ids(&merged);
        ids.sort_unstable();
        assert_eq!(
            ids,
            vec!["e1", "local-abort"],
            "incoming abort-mpu rule is not installed; local one survives"
        );
    }

    /// Repeated delivery of the same document must be byte-stable (rule order
    /// deterministic), or every broadcast rewrites bucket metadata.
    #[test]
    fn test_merge_incoming_lifecycle_is_idempotent() {
        let incoming = || Some(lc_config(vec![lc_rule("e1", Some(7), None), lc_rule("e2", Some(9), None)]));
        let local = Some(lc_config(vec![lc_rule("t1", None, Some(30))]));

        let once = merge_incoming_lifecycle_config(incoming(), local, None)
            .expect("expiry timestamp must remain encodable")
            .expect("first merge");
        let twice = merge_incoming_lifecycle_config(incoming(), Some(once.clone()), None)
            .expect("expiry timestamp must remain encodable")
            .expect("second merge");

        assert_eq!(
            serialize(&once).expect("serialize once"),
            serialize(&twice).expect("serialize twice"),
            "merge must be idempotent for identical input"
        );
    }

    /// The merged config records the expiry axis timestamp so the staleness
    /// guard compares expiry updates against expiry updates (a local
    /// transition-only edit must not shadow newer peer expiry updates).
    #[test]
    fn test_merge_incoming_lifecycle_stamps_expiry_updated_at() {
        let updated_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
        let merged = merge_incoming_lifecycle_config(Some(lc_config(vec![lc_rule("e1", Some(7), None)])), None, Some(updated_at))
            .expect("expiry timestamp must remain encodable")
            .expect("merge should keep rules");

        let stamped = merged.expiry_updated_at.expect("expiry_updated_at must be stamped");
        assert_eq!(
            parse_lifecycle_date(&stamped)
                .expect("read stamped expiry axis")
                .unix_timestamp(),
            updated_at.unix_timestamp()
        );
    }

    /// MinIO's sender never emits del-marker-expiration rules
    /// (CloneNonTransition drops them), so a MinIO expiry broadcast must not
    /// delete this site's del-marker-only rules, and the local del-marker
    /// side of a same-id rule is authoritative.
    #[test]
    fn test_merge_incoming_lifecycle_del_marker_rules_stay_local() {
        let del_marker_only = |id: &str| {
            let mut rule = lc_rule(id, None, None);
            rule.del_marker_expiration = Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(3) });
            rule
        };

        // A local del-marker-only rule survives an incoming expiry document
        // that does not mention it.
        let merged = merge_incoming_lifecycle_config(
            Some(lc_config(vec![lc_rule("e1", Some(7), None)])),
            Some(lc_config(vec![del_marker_only("dm-local")])),
            None,
        )
        .expect("expiry timestamp must remain encodable")
        .expect("merge should keep rules");
        let mut ids = rule_ids(&merged);
        ids.sort_unstable();
        assert_eq!(ids, vec!["dm-local", "e1"]);

        // Same-id: the incoming expiry side wins, the local del-marker /
        // abort-mpu side is authoritative and an incoming del-marker field is
        // discarded at the trust boundary.
        let mut local_mixed = lc_rule("r1", Some(1), None);
        local_mixed.del_marker_expiration =
            Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(3) });
        local_mixed.abort_incomplete_multipart_upload =
            Some(rustfs_gateway_types::persistence::PersistedAbortIncompleteMultipartUpload {
                days_after_initiation: Some(5),
            });
        let mut incoming_mixed = lc_rule("r1", Some(7), None);
        incoming_mixed.del_marker_expiration =
            Some(rustfs_gateway_types::persistence::PersistedDelMarkerExpiration { days: Some(9) });

        let merged =
            merge_incoming_lifecycle_config(Some(lc_config(vec![incoming_mixed])), Some(lc_config(vec![local_mixed])), None)
                .expect("expiry timestamp must remain encodable")
                .expect("merge should keep rules");
        let r1 = &merged.rules[0];
        assert_eq!(r1.expiration.as_ref().and_then(|e| e.days), Some(7));
        assert_eq!(r1.del_marker_expiration.as_ref().and_then(|d| d.days), Some(3), "local del-marker wins");
        assert_eq!(
            r1.abort_incomplete_multipart_upload
                .as_ref()
                .and_then(|a| a.days_after_initiation),
            Some(5),
            "local abort-mpu wins"
        );
    }

    /// Only a well-delimited zero-rule `<LifecycleConfiguration>` document is
    /// the delete statement; truncated or foreign payloads must be rejected,
    /// not treated as a delete that erases local expiry rules.
    #[test]
    fn test_zero_rule_lifecycle_tombstone_recognition() {
        assert!(is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><ExpiryUpdatedAt>2026-01-01T00:00:00Z</ExpiryUpdatedAt></LifecycleConfiguration>"
        ));
        assert!(is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><ExpiryUpdatedAt>2026-01-01T00:00:00.123456Z</ExpiryUpdatedAt></LifecycleConfiguration>"
        ));
        assert!(is_zero_rule_lifecycle_tombstone(
            b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n<LifecycleConfiguration xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"></LifecycleConfiguration>"
        ));
        assert!(is_zero_rule_lifecycle_tombstone(b"<LifecycleConfiguration/>"));

        // Documents with rules are not tombstones (they must parse strictly).
        assert!(!is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><Rule><ID>x</ID></Rule></LifecycleConfiguration>"
        ));
        // Truncated / malformed / foreign payloads are rejected.
        assert!(!is_zero_rule_lifecycle_tombstone(b"<LifecycleConfiguration><ExpiryUpdatedAt>"));
        assert!(!is_zero_rule_lifecycle_tombstone(b"<LifecycleConfiguration><Rule></Broken>"));
        assert!(!is_zero_rule_lifecycle_tombstone(b"garbage"));
        assert!(!is_zero_rule_lifecycle_tombstone(b"<SomethingElse></SomethingElse>"));
        assert!(!is_zero_rule_lifecycle_tombstone(b""));
        // Malformed children inside a well-delimited root are still rejected
        // (second review round): a dangling open tag, stray text, an
        // unclosed child, or nested markup is not a tombstone.
        assert!(!is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><ExpiryUpdatedAt></LifecycleConfiguration>"
        ));
        assert!(!is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration>stray text</LifecycleConfiguration>"
        ));
        assert!(!is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><A><Rule/></A></LifecycleConfiguration>"
        ));
        assert!(!is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><Marker/></LifecycleConfiguration>"
        ));
        assert!(!is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><ExpiryUpdatedAt>&bogus;</ExpiryUpdatedAt></LifecycleConfiguration>"
        ));
        assert!(!is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><ExpiryUpdatedAt>not-a-date</ExpiryUpdatedAt></LifecycleConfiguration>"
        ));
        assert!(!is_zero_rule_lifecycle_tombstone(b"<evil:LifecycleConfiguration/>"));
        assert!(!is_zero_rule_lifecycle_tombstone(
            b"<LifecycleConfiguration><ExpiryUpdatedAt>2026-01-01T00:00:00Z</ExpiryUpdatedAt></LifecycleConfiguration><Marker/>"
        ));
        assert!(!is_zero_rule_lifecycle_tombstone(b"<LifecycleConfiguration/>&bogus;"));
    }

    #[test]
    fn test_lifecycle_merge_holds_metadata_transaction_across_read_and_write() {
        let source = include_str!("site_replication.rs");
        let apply = source
            .split("async fn apply_bucket_meta_item")
            .nth(1)
            .and_then(|rest| rest.split("fn group_info_requires_upsert").next())
            .expect("apply_bucket_meta_item source");
        let acquire = apply
            .find("acquire_bucket_metadata_transaction_lock_for_incarnation")
            .expect("lifecycle merge transaction acquisition");
        let read = apply.find("get_config_from_disk").expect("fresh lifecycle config read");
        let write = apply
            .find("update_under_transaction_lock")
            .expect("lifecycle config write under transaction");

        assert!(
            acquire < read && read < write,
            "the transaction must span the lifecycle read, merge, and write"
        );
    }

    /// The staleness axis an incoming lc-config item must beat: the expiry
    /// axis when present; the whole-config write time only for deleted or
    /// legacy-with-expiry state; epoch for a transition-only config (its
    /// whole-config time moves on transition edits and must not shadow
    /// independent peer expiry updates — review finding).
    #[test]
    fn test_local_lifecycle_staleness_axis_selection() {
        let whole = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("timestamp");
        let axis_ts = OffsetDateTime::from_unix_timestamp(1_600_000_000).expect("timestamp");

        let mut with_axis = lc_config(vec![lc_rule("e1", Some(7), None)]);
        with_axis.expiry_updated_at = Some(format_lifecycle_date(axis_ts).expect("format expiry axis"));
        assert_eq!(
            local_lifecycle_staleness_axis(Some(&with_axis), whole).expect("expiry axis must remain readable"),
            axis_ts
        );

        let legacy_with_expiry = lc_config(vec![lc_rule("e1", Some(7), None)]);
        assert_eq!(
            local_lifecycle_staleness_axis(Some(&legacy_with_expiry), whole).expect("expiry axis must remain readable"),
            whole
        );

        let transition_only = lc_config(vec![lc_rule("t1", None, Some(30))]);
        assert_eq!(
            local_lifecycle_staleness_axis(Some(&transition_only), whole).expect("expiry axis must remain readable"),
            OffsetDateTime::UNIX_EPOCH,
            "a transition-only config has no expiry state to protect"
        );

        assert_eq!(
            local_lifecycle_staleness_axis(None, whole).expect("expiry axis must remain readable"),
            whole,
            "deletion lower bound"
        );
    }

    #[test]
    fn test_lifecycle_staleness_preserves_legacy_submillisecond_axis() {
        let raw = include_bytes!(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../crates/ecstore/tests/fixtures/bucket-config-goldens/lifecycle/minio.in.xml"
        ));
        // Answer of s3s 5761ddfe (`Timestamp::parse(DateTime)` on this document's
        // ExpiryUpdatedAt). The owned axis must keep that instant.
        let legacy_axis =
            parse_lifecycle_date("2026-07-07T15:58:57.337315Z").expect("the legacy expiry axis is the minio.in.xml value");
        let new = deserialize(raw).expect("read the persisted lifecycle expiry axis");
        let new_axis = local_lifecycle_staleness_axis(Some(&new), OffsetDateTime::UNIX_EPOCH)
            .expect("the parsed lifecycle axis is readable");
        let incoming = parse_lifecycle_date("2026-07-07T15:58:57.337100Z").expect("the incoming expiry axis is valid");
        assert_eq!(new_axis, legacy_axis, "the parsed axis must keep the legacy submillisecond instant");
        assert_eq!(
            is_stale_update(new_axis, Some(incoming)),
            is_stale_update(legacy_axis, Some(incoming)),
            "a peer update older than the full-precision local axis must remain stale"
        );
    }

    #[test]
    fn test_reconcile_site_replication_bucket_targets_upserts_remote_peer_targets() {
        let mut state = SiteReplicationState {
            service_account_access_key: "site-replicator-0".to_string(),
            service_account_secret_key: "stale-state-secret".to_string(),
            ..Default::default()
        };
        state.peers.insert(
            "local".to_string(),
            PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com")
            },
        );
        state.peers.insert(
            "remote".to_string(),
            PeerInfo {
                deployment_id: "remote".to_string(),
                ..peer("remote", "http://remote.example.com:9000")
            },
        );

        let targets = reconcile_site_replication_bucket_targets(
            BucketTargets::default(),
            "photos",
            &state,
            &PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com")
            },
            None,
            "runtime-iam-secret",
        )
        .expect("reconcile bucket targets");

        assert_eq!(targets.targets.len(), 1);
        let target = &targets.targets[0];
        assert_eq!(target.target_type, BucketTargetType::ReplicationService);
        assert_eq!(target.endpoint, "remote.example.com:9000");
        assert!(!target.secure);
        assert_eq!(target.target_bucket, "photos");
        assert_eq!(target.deployment_id, "remote");
        // Freshly minted ARNs use the `minio` partition so madmin-go tooling
        // can parse them; legacy `arn:rustfs:` targets are preserved as-is
        // (see the MinIO-era preservation test below).
        assert_eq!(target.arn, "arn:minio:replication::remote:photos");
        assert_eq!(target.region, "us-east-1");
        let credentials = target
            .credentials
            .as_ref()
            .expect("site replication target should carry credentials");
        assert_eq!(credentials.access_key, "site-replicator-0");
        assert_eq!(credentials.secret_key, "runtime-iam-secret");

        let regional_arn = "arn:rustfs:replication:eu-west-1:remote:photos";
        let config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(regional_arn, 1, "site-repl-remote")],
        };
        state.peers.get_mut("remote").expect("remote peer should exist").endpoint = "http://moved.example.com:9001".to_string();
        let targets = reconcile_site_replication_bucket_targets(
            targets,
            "photos",
            &state,
            &PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com")
            },
            Some(&config),
            "runtime-iam-secret",
        )
        .expect("reconcile moved peer target");

        assert_eq!(targets.targets.len(), 1);
        assert_eq!(targets.targets[0].endpoint, "moved.example.com:9001");
        assert_eq!(targets.targets[0].arn, regional_arn);
        assert_eq!(
            replication_target_arn_deployment_id("arn:minio:replication:eu-west-1:remote:photos").as_deref(),
            Some("remote")
        );

        let retry = PeerInfo {
            deployment_id: "remote".to_string(),
            endpoint: "https://moved.example.com:9001".to_string(),
            ..Default::default()
        };
        assert!(peer_endpoint_edit_requested(&state, &retry));
        state.peers.get_mut("remote").expect("remote peer should exist").endpoint = retry.endpoint;
        let targets = reconcile_site_replication_bucket_targets(
            targets,
            "photos",
            &state,
            &PeerInfo {
                deployment_id: "local".to_string(),
                ..peer("local", "https://local.example.com")
            },
            Some(&config),
            "runtime-iam-secret",
        )
        .expect("reconcile secure peer target");

        assert_eq!(targets.targets.len(), 1);
        assert_eq!(targets.targets[0].endpoint, "moved.example.com:9001");
        assert_eq!(targets.targets[0].arn, regional_arn);
        assert!(targets.targets[0].secure);

        let mut mismatched = PeerInfo {
            deployment_id: "source-view-remote".to_string(),
            name: "remote".to_string(),
            endpoint: "https://moved.example.com:9001".to_string(),
            ..Default::default()
        };
        align_peer_edit_deployment_id(&state, &mut mismatched);
        assert_eq!(mismatched.deployment_id, "remote");

        let retry_peer = PeerInfo {
            deployment_id: "remote".to_string(),
            endpoint: "https://moved.example.com:9001".to_string(),
            ..Default::default()
        };
        assert!(!peer_endpoint_refresh_requested(&state, &retry_peer));

        let mut ambiguous_state = state.clone();
        ambiguous_state.peers.insert(
            "remote-duplicate".to_string(),
            PeerInfo {
                deployment_id: "remote-duplicate".to_string(),
                name: "remote".to_string(),
                endpoint: "https://duplicate.example.com:9001".to_string(),
                ..Default::default()
            },
        );
        let mut ambiguous = mismatched.clone();
        ambiguous.deployment_id = "source-view-remote".to_string();
        align_peer_edit_deployment_id(&ambiguous_state, &mut ambiguous);
        assert_eq!(ambiguous.deployment_id, "source-view-remote");

        let remote_peers = state.peers.clone();
        set_pending_endpoint_refresh(
            &mut state,
            PendingEndpointRefresh {
                id: "refresh-1".to_string(),
                peer: retry_peer.clone(),
                ilm_expiry_override: None,
                remote_peers,
                acked_deployment_ids: BTreeSet::new(),
            },
        )
        .expect("set pending endpoint refresh");
        assert!(peer_endpoint_refresh_requested(&state, &retry_peer));
        state.pending_endpoint_refresh = None;
        assert!(pending_endpoint_refresh(&state).is_none());
        clear_pending_endpoint_refresh(&mut state);
        assert!(pending_endpoint_refresh(&state).is_none());
        assert!(!peer_endpoint_refresh_requested(&state, &retry_peer));
        assert!(parse_endpoint_refresh_status(&mismatched, b"").is_err());
        assert!(parse_endpoint_refresh_status(&mismatched, br#"{"success":false,"errorDetail":"refresh failed"}"#).is_err());
        assert!(parse_endpoint_refresh_status(&mismatched, br#"{"success":true}"#).is_ok());
        assert!(
            endpoint_refresh_capability_supported(&mismatched, StatusCode::OK, br#"{"success":true}"#)
                .expect("current peer capability response")
        );
        assert!(!endpoint_refresh_capability_supported(&mismatched, StatusCode::OK, b"").expect("legacy empty response"));
        assert!(
            !endpoint_refresh_capability_supported(&mismatched, StatusCode::BAD_REQUEST, b"unsupported")
                .expect("legacy bad request response")
        );
        assert!(endpoint_refresh_capability_supported(&mismatched, StatusCode::UNAUTHORIZED, b"denied").is_err());

        let old_target = PeerInfo {
            deployment_id: "remote".to_string(),
            endpoint: "http://old.example.com:9000".to_string(),
            ..Default::default()
        };
        let pending = PendingEndpointRefresh {
            id: "refresh-2".to_string(),
            peer: PeerInfo {
                deployment_id: "remote".to_string(),
                endpoint: "https://new.example.com:9001".to_string(),
                ..Default::default()
            },
            ..Default::default()
        };
        let route_endpoints = endpoint_refresh_route_endpoints(&old_target, &pending)
            .expect("endpoint refresh routes")
            .into_iter()
            .map(|connection| connection.endpoint().to_string())
            .collect::<Vec<_>>();
        assert_eq!(
            route_endpoints,
            vec![
                "http://old.example.com:9000".to_string(),
                "https://new.example.com:9001".to_string()
            ]
        );

        let tls_changed = PendingEndpointRefresh {
            peer: PeerInfo {
                deployment_id: "remote".to_string(),
                endpoint: "https://same.example.com".to_string(),
                skip_tls_verify: true,
                ..Default::default()
            },
            ..Default::default()
        };
        let old_tls_target = PeerInfo {
            deployment_id: "remote".to_string(),
            endpoint: "https://same.example.com".to_string(),
            ..Default::default()
        };
        assert_eq!(
            endpoint_refresh_route_endpoints(&old_tls_target, &tls_changed)
                .expect("TLS-only endpoint refresh routes")
                .len(),
            2
        );
        let routing_peers = BTreeMap::from([
            (
                "local".to_string(),
                PeerInfo {
                    deployment_id: "local".to_string(),
                    ..Default::default()
                },
            ),
            ("remote".to_string(), old_target),
        ]);
        let mut acked_pending = pending.clone();
        acked_pending.acked_deployment_ids.insert("remote".to_string());
        assert!(endpoint_refresh_remote_targets(&routing_peers, Some(&acked_pending), Some("local")).is_empty());

        let mut request = serde_json::to_value(EndpointRefreshRequest {
            id: pending.id,
            peer: pending.peer,
        })
        .expect("serialize endpoint refresh request");
        request
            .as_object_mut()
            .expect("endpoint refresh request object")
            .insert("unexpected".to_string(), Value::Bool(true));
        assert!(serde_json::from_value::<EndpointRefreshRequest>(request).is_err());
        assert_eq!(
            peer_bucket_names_from_metainfo("https://minio.example.com", br#"{"Buckets":{"archive":{},"photos":{}}}"#)
                .expect("MinIO metainfo bucket inventory"),
            vec!["archive".to_string(), "photos".to_string()]
        );
        assert_eq!(
            peer_bucket_names_from_metainfo("https://rustfs.example.com", br#"{"buckets":{"photos":{}}}"#)
                .expect("RustFS metainfo bucket inventory"),
            vec!["photos".to_string()]
        );
    }

    #[test]
    fn test_prune_removed_site_replication_bucket_targets_keeps_unrelated_targets() {
        let removed_deployment_ids = HashSet::from(["removed-dep".to_string()]);
        let targets = BucketTargets {
            targets: vec![
                BucketTarget {
                    arn: "arn:rustfs:replication::removed-dep:photos".to_string(),
                    deployment_id: "removed-dep".to_string(),
                    target_bucket: "photos".to_string(),
                    target_type: BucketTargetType::ReplicationService,
                    ..Default::default()
                },
                BucketTarget {
                    arn: "arn:rustfs:replication::kept-dep:photos".to_string(),
                    deployment_id: "kept-dep".to_string(),
                    target_bucket: "photos".to_string(),
                    target_type: BucketTargetType::ReplicationService,
                    ..Default::default()
                },
                BucketTarget {
                    arn: "arn:rustfs:ilm::removed-dep:photos".to_string(),
                    deployment_id: "removed-dep".to_string(),
                    target_type: BucketTargetType::IlmService,
                    ..Default::default()
                },
            ],
        };

        let (updated, removed) =
            prune_removed_site_replication_bucket_targets(targets, "photos", &removed_deployment_ids, &HashSet::new());

        assert_eq!(removed, 1);
        assert_eq!(updated.targets.len(), 2);
        assert!(updated.targets.iter().any(|target| target.deployment_id == "kept-dep"));
        assert!(
            updated
                .targets
                .iter()
                .any(|target| target.target_type == BucketTargetType::IlmService)
        );
    }

    /// rustfs/backlog#2489: removing a peer drops the targets the site derived
    /// for it — by pruned-rule ARN or same-name shape — and leaves an
    /// operator's bucket-level target to that peer alone even though it
    /// carries the peer's deployment id.
    #[test]
    fn test_prune_removed_site_replication_bucket_targets_keeps_operator_target_to_removed_peer() {
        let removed_deployment_ids = HashSet::from(["removed-dep".to_string()]);
        let config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![
                build_site_replication_rule("arn:rustfs:replication:eu-west-1:removed-dep:photos", 1, "site-repl-removed-dep"),
                build_site_replication_rule("arn:minio:replication::removed-dep:photos-dst", 9, "operator-rule"),
            ],
        };
        let removed_rule_arns = removed_site_replication_rule_arns(Some(&config), &removed_deployment_ids);
        assert_eq!(
            removed_rule_arns,
            HashSet::from(["arn:rustfs:replication:eu-west-1:removed-dep:photos".to_string()]),
            "only the derived rule's ARN is the site's"
        );

        let targets = BucketTargets {
            targets: vec![
                BucketTarget {
                    arn: "arn:rustfs:replication:eu-west-1:removed-dep:photos".to_string(),
                    deployment_id: "removed-dep".to_string(),
                    target_bucket: "photos".to_string(),
                    target_type: BucketTargetType::ReplicationService,
                    ..Default::default()
                },
                BucketTarget {
                    arn: "arn:minio:replication::removed-dep:photos-dst".to_string(),
                    deployment_id: "removed-dep".to_string(),
                    target_bucket: "photos-dst".to_string(),
                    target_type: BucketTargetType::ReplicationService,
                    ..Default::default()
                },
            ],
        };
        let (updated, removed) =
            prune_removed_site_replication_bucket_targets(targets, "photos", &removed_deployment_ids, &removed_rule_arns);

        assert_eq!(removed, 1);
        assert_eq!(updated.targets.len(), 1);
        assert_eq!(
            updated.targets[0].target_bucket, "photos-dst",
            "the operator target survives the peer removal"
        );
    }

    /// rustfs/backlog#2489: the resync manifest picks the derived rule's
    /// target, never an operator target to the same peer; without a derived
    /// rule it falls back to the same-name shape.
    #[test]
    fn test_site_bucket_resync_target_for_peer_ignores_operator_target() {
        let peer = PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "http://remote.example.com:9000")
        };
        let targets = BucketTargets {
            targets: vec![
                BucketTarget {
                    arn: "arn:minio:replication::7c0c5a1e-operator:photos-dst".to_string(),
                    deployment_id: "remote".to_string(),
                    target_bucket: "photos-dst".to_string(),
                    endpoint: "remote.example.com:9000".to_string(),
                    target_type: BucketTargetType::ReplicationService,
                    ..Default::default()
                },
                BucketTarget {
                    arn: "arn:minio:replication::remote:photos".to_string(),
                    deployment_id: "remote".to_string(),
                    target_bucket: "photos".to_string(),
                    endpoint: "remote.example.com:9000".to_string(),
                    target_type: BucketTargetType::ReplicationService,
                    ..Default::default()
                },
            ],
        };
        let config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![
                build_site_replication_rule("arn:minio:replication::7c0c5a1e-operator:photos-dst", 9, "operator-rule"),
                build_site_replication_rule("arn:minio:replication::remote:photos", 1, "site-repl-remote"),
            ],
        };
        let picked = site_bucket_resync_target_for_peer("photos", &config, &targets, &peer).expect("site target");
        assert_eq!(picked.arn, "arn:minio:replication::remote:photos");

        let without_rule = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![build_site_replication_rule(
                "arn:minio:replication::7c0c5a1e-operator:photos-dst",
                9,
                "operator-rule",
            )],
        };
        let picked = site_bucket_resync_target_for_peer("photos", &without_rule, &targets, &peer).expect("shape fallback");
        assert_eq!(picked.arn, "arn:minio:replication::remote:photos");
    }

    #[test]
    fn test_prune_removed_site_replication_rules_removes_site_rule_and_keeps_operator_priority() {
        let removed_deployment_ids = HashSet::from(["removed-dep".to_string()]);
        let kept_rule = build_site_replication_rule("arn:rustfs:replication::kept-dep:photos", 3, "site-repl-kept-dep");
        let removed_rule = build_site_replication_rule("arn:rustfs:replication::removed-dep:photos", 1, "site-repl-removed-dep");
        let user_rule = build_site_replication_rule("arn:rustfs:replication::removed-dep:photos", 9, "user-managed-rule");
        let config = PersistedReplicationConfiguration {
            role: "arn:rustfs:replication::removed-dep:photos".to_string(),
            rules: vec![removed_rule, user_rule, kept_rule],
        };

        let (updated, removed) = prune_removed_site_replication_rules(config, &removed_deployment_ids);
        let updated = updated.expect("config should keep non-removed rules");

        assert_eq!(removed, 2, "the removed legacy role and derived rule are both persisted changes");
        assert!(updated.role.is_empty());
        assert_eq!(updated.rules.len(), 2);
        assert_eq!(updated.rules[0].id.as_deref(), Some("user-managed-rule"));
        assert_eq!(updated.rules[0].priority, Some(9), "the operator's priority is policy and stays");
        assert_eq!(updated.rules[1].id.as_deref(), Some("site-repl-kept-dep"));
        assert_eq!(updated.rules[1].priority, Some(1), "the derived rule moves to the lowest free slot");
    }

    // Issue #1948 review: an owner's `site-repl-user` rule on an operator ARN
    // is outside the derived shape, so neither the prune nor the reconciler
    // treats it as theirs; a leftover in the derived shape still is.
    #[test]
    fn test_derived_shape_excludes_owner_site_repl_user_rule() {
        let owner_rule = build_site_replication_rule("arn:minio:replication:us-east-1:2f1c-remote:photos", 9, "site-repl-user");
        assert!(!is_derived_site_replication_rule(&owner_rule));
        assert!(is_derived_site_replication_rule(&build_site_replication_rule(
            "arn:rustfs:replication::gone-dep:photos",
            1,
            "site-repl-gone-dep"
        )));

        let config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![
                build_site_replication_rule("arn:rustfs:replication::removed-dep:photos", 1, "site-repl-removed-dep"),
                owner_rule,
                build_site_replication_rule("arn:rustfs:replication::kept-dep:photos", 2, "site-repl-kept-dep"),
            ],
        };
        let (updated, removed) = prune_removed_site_replication_rules(config, &HashSet::from(["removed-dep".to_string()]));
        let updated = updated.expect("rules remain");
        assert_eq!(removed, 1);
        let rules: Vec<_> = updated
            .rules
            .iter()
            .map(|rule| (rule.id.as_deref().unwrap(), rule.priority))
            .collect();
        assert_eq!(rules, vec![("site-repl-user", Some(9)), ("site-repl-kept-dep", Some(1))]);
    }

    #[test]
    fn test_pending_remote_peer_ack_completion_ignores_local_peer() {
        let local = PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let remote = PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        };
        let peers = BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote),
        ]);

        assert!(!pending_all_remote_peers_acked(&peers, &local, &BTreeSet::new()));
        assert!(pending_all_remote_peers_acked(&peers, &local, &BTreeSet::from(["remote".to_string()])));
    }

    #[test]
    fn test_pending_operation_for_state_reports_remove_progress() {
        let local = PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let remote_a = PeerInfo {
            deployment_id: "remote-a".to_string(),
            ..peer("remote-a", "https://remote-a.example.com")
        };
        let remote_b = PeerInfo {
            deployment_id: "remote-b".to_string(),
            ..peer("remote-b", "https://remote-b.example.com")
        };
        let state = SiteReplicationState {
            pending_remove: Some(PendingRemove {
                id: "remove-id".to_string(),
                original_peers: BTreeMap::from([
                    (local.deployment_id.clone(), local.clone()),
                    (remote_a.deployment_id.clone(), remote_a),
                    (remote_b.deployment_id.clone(), remote_b),
                ]),
                acked_deployment_ids: BTreeSet::from(["remote-a".to_string()]),
                ..Default::default()
            }),
            ..Default::default()
        };

        let operation = pending_operation_for_state(&state, &local).expect("pending remove operation");

        assert_eq!(operation.operation, "remove");
        assert_eq!(operation.id, "remove-id");
        assert_eq!(operation.acked_peers, vec!["remote-a".to_string()]);
        assert_eq!(operation.pending_peers, vec!["remote-b".to_string()]);
    }

    #[test]
    fn test_pending_operation_for_state_reports_endpoint_refresh_progress() {
        let local = PeerInfo {
            deployment_id: "local".to_string(),
            ..peer("local", "https://local.example.com")
        };
        let remote_a = PeerInfo {
            deployment_id: "remote-a".to_string(),
            ..peer("remote-a", "https://remote-a.example.com")
        };
        let remote_b = PeerInfo {
            deployment_id: "remote-b".to_string(),
            ..peer("remote-b", "https://remote-b.example.com")
        };
        let state = SiteReplicationState {
            peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote_a.deployment_id.clone(), remote_a.clone()),
                (remote_b.deployment_id.clone(), remote_b.clone()),
            ]),
            pending_endpoint_refresh: Some(PendingEndpointRefresh {
                id: "refresh-id".to_string(),
                peer: PeerInfo {
                    endpoint: "https://remote-a-new.example.com".to_string(),
                    ..remote_a.clone()
                },
                remote_peers: BTreeMap::from([
                    (remote_a.deployment_id.clone(), remote_a),
                    (remote_b.deployment_id.clone(), remote_b),
                    (local.deployment_id.clone(), local.clone()),
                ]),
                acked_deployment_ids: BTreeSet::from(["remote-b".to_string()]),
                ..Default::default()
            }),
            ..Default::default()
        };

        let operation = pending_operation_for_state(&state, &local).expect("pending endpoint refresh operation");

        assert_eq!(operation.operation, "endpoint-refresh");
        assert_eq!(operation.id, "refresh-id");
        assert_eq!(operation.acked_peers, vec!["remote-b".to_string()]);
        assert_eq!(operation.pending_peers, vec!["remote-a".to_string()]);
    }

    #[test]
    fn test_status_peer_error_summarizes_details() {
        let remote = PeerInfo {
            deployment_id: "remote".to_string(),
            ..peer("remote", "https://remote.example.com")
        };
        let detail = format!("HEAD{}TAIL", "x".repeat(SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT + 32));

        let error = status_peer_error(&remote, detail);

        assert_eq!(error.name, "remote");
        assert_eq!(error.endpoint, "https://remote.example.com");
        assert!(error.error.contains("(truncated)"));
        assert!(error.error.starts_with("HEAD"));
        assert!(error.error.ends_with("TAIL"));
        assert!(error.error.chars().count() <= SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT);
    }

    #[test]
    fn test_site_replication_peer_wire_path_matches_minio_routes() {
        assert_eq!(
            site_replication_peer_wire_path(SITE_REPLICATION_PEER_JOIN_PATH),
            "/minio/admin/v3/site-replication/peer/join"
        );
        assert_eq!(
            site_replication_peer_wire_path("/rustfs/admin/v3/site-replication/peer/bucket-meta"),
            "/minio/admin/v3/site-replication/peer/bucket-meta"
        );
        assert_eq!(
            site_replication_peer_wire_path("/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=photos"),
            "/minio/admin/v3/site-replication/peer/bucket-ops?bucket=photos"
        );
    }

    #[test]
    fn test_parse_peer_join_response_tolerates_empty_minio_success_body() {
        let fallback = PeerInfo {
            deployment_id: "remote-deployment".to_string(),
            ..peer("remote", "https://remote.example.com")
        };

        for body in [&b""[..], b" \r\n\t "] {
            let response = parse_peer_join_response(body, fallback.clone()).expect("empty join body is a MinIO success");
            assert_eq!(response.peer.deployment_id, "remote-deployment");
            assert_eq!(response.peer.endpoint, "https://remote.example.com");
            assert!(response.initial_sync_error_message.is_empty());
            assert!(!response.initial_sync_deferred);
            assert_eq!(
                response.applied, None,
                "a MinIO empty-body success reports nothing; it must not read as a no-op join"
            );
        }

        let json = serde_json::to_vec(&SRPeerJoinResponse {
            peer: peer("actual", "https://actual.example.com"),
            initial_sync_error_message: "sync failed".to_string(),
            initial_sync_deferred: false,
            applied: Some(true),
        })
        .expect("serialize join response");
        let response = parse_peer_join_response(&json, fallback.clone()).expect("parse join response body");
        assert_eq!(response.peer.endpoint, "https://actual.example.com");
        assert_eq!(response.initial_sync_error_message, "sync failed");
        assert_eq!(response.applied, Some(true));

        assert!(parse_peer_join_response(b"not-json", fallback).is_err());
    }

    #[test]
    fn test_stale_update_detects_older_incoming_timestamp() {
        let local = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(20);
        let stale = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10);
        let fresh = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(30);

        assert!(is_stale_update(local, Some(stale)));
        assert!(!is_stale_update(local, Some(local)));
        assert!(!is_stale_update(local, Some(fresh)));
        assert!(!is_stale_update(local, None));
    }

    /// Minimal model of one replicated IAM record (a policy document body, a
    /// user/group mapping, or a group's member set) as the apply paths treat
    /// it: `None` is "absent", `Some((content, stamp))` is the local record
    /// with the timestamp of the change that last wrote it. Applying an item
    /// goes through `judge_iam_item_staleness` exactly like the three apply
    /// functions do; a delete (`incoming == None`) on an absent record is the
    /// idempotent no-op of backlog#2071.
    fn apply_iam_item_to_model(
        record: &mut Option<(&'static str, OffsetDateTime)>,
        incoming: Option<&'static str>,
        incoming_updated_at: Option<OffsetDateTime>,
    ) -> IamItemVerdict {
        let verdict = judge_iam_item_staleness(record.map(|(_, stamp)| stamp), incoming_updated_at);
        if verdict == IamItemVerdict::Apply {
            *record = incoming.map(|content| (content, incoming_updated_at.unwrap_or(OffsetDateTime::UNIX_EPOCH)));
        }
        verdict
    }

    fn at(seconds: i64) -> OffsetDateTime {
        OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(seconds)
    }

    /// backlog#2291: a revoke (narrowed policy body, detached mapping, member
    /// removed from the group) followed by the delayed delivery of the older
    /// grant must leave the revoke in place.
    #[test]
    fn test_iam_item_stale_grant_after_revoke_is_not_applied() {
        let mut record = None;
        assert_eq!(apply_iam_item_to_model(&mut record, Some("grant"), Some(at(10))), IamItemVerdict::Apply);
        assert_eq!(apply_iam_item_to_model(&mut record, Some("revoke"), Some(at(20))), IamItemVerdict::Apply);

        // The older grant is redelivered (retry drain, slow peer) after the revoke.
        assert_eq!(
            apply_iam_item_to_model(&mut record, Some("grant"), Some(at(10))),
            IamItemVerdict::SkipStale,
            "a grant older than the local revoke must be acknowledged without being applied"
        );
        assert_eq!(record, Some(("revoke", at(20))), "the revoke must survive the stale grant");
    }

    /// backlog#2291: the mirror image — a grant followed by the delayed delivery
    /// of an older revoke (older body, older detach, older member removal, or
    /// an older delete) must leave the grant in place.
    #[test]
    fn test_iam_item_stale_revoke_after_grant_is_not_applied() {
        let mut record = None;
        assert_eq!(apply_iam_item_to_model(&mut record, Some("revoke"), Some(at(10))), IamItemVerdict::Apply);
        assert_eq!(apply_iam_item_to_model(&mut record, Some("grant"), Some(at(20))), IamItemVerdict::Apply);

        assert_eq!(
            apply_iam_item_to_model(&mut record, Some("revoke"), Some(at(10))),
            IamItemVerdict::SkipStale,
            "a revoke older than the local grant must not be applied"
        );
        assert_eq!(
            apply_iam_item_to_model(&mut record, None, Some(at(15))),
            IamItemVerdict::SkipStale,
            "a delete older than the local record must not remove it"
        );
        assert_eq!(record, Some(("grant", at(20))));
    }

    /// backlog#2291: an item at least as new as the local record is applied,
    /// including a newer delete; equal timestamps are not stale (same rule as
    /// `iam-user`).
    #[test]
    fn test_iam_item_newer_than_local_record_is_applied() {
        let mut record = Some(("grant", at(20)));
        assert_eq!(apply_iam_item_to_model(&mut record, Some("revoke"), Some(at(20))), IamItemVerdict::Apply);
        assert_eq!(record, Some(("revoke", at(20))));

        assert_eq!(apply_iam_item_to_model(&mut record, Some("grant"), Some(at(30))), IamItemVerdict::Apply);
        assert_eq!(record, Some(("grant", at(30))));

        assert_eq!(apply_iam_item_to_model(&mut record, None, Some(at(40))), IamItemVerdict::Apply);
        assert_eq!(record, None, "a newer delete removes the record");
    }

    /// backlog#2291: peers that predate item timestamps keep today's
    /// last-writer-wins behaviour — an item without `updatedAt` is applied even
    /// over a newer local record.
    #[test]
    fn test_iam_item_without_source_timestamp_is_applied() {
        let mut record = Some(("grant", at(20)));
        assert_eq!(apply_iam_item_to_model(&mut record, Some("revoke"), None), IamItemVerdict::Apply);
        assert_eq!(record.map(|(content, _)| content), Some("revoke"));

        assert_eq!(judge_iam_item_staleness(Some(at(20)), None), IamItemVerdict::Apply);
        assert_eq!(judge_iam_item_staleness(None, None), IamItemVerdict::Apply);
    }

    /// backlog#2291: nothing is stale relative to an absent record. A create
    /// with any timestamp is applied, and a delete falls through to the
    /// idempotent no-op paths (backlog#2071) instead of being judged.
    #[test]
    fn test_iam_item_targeting_absent_record_is_applied() {
        assert_eq!(judge_iam_item_staleness(None, Some(at(1))), IamItemVerdict::Apply);

        let mut record = None;
        assert_eq!(apply_iam_item_to_model(&mut record, None, Some(at(1))), IamItemVerdict::Apply);
        assert_eq!(record, None);
        assert_eq!(apply_iam_item_to_model(&mut record, Some("grant"), Some(at(1))), IamItemVerdict::Apply);
        assert_eq!(record, Some(("grant", at(1))));

        // A record that predates timestamps is reported as UNIX_EPOCH by the
        // apply paths and therefore never rejects an item.
        assert_eq!(
            judge_iam_item_staleness(Some(OffsetDateTime::UNIX_EPOCH), Some(at(1))),
            IamItemVerdict::Apply
        );
    }

    /// The apply paths once the record is gone: the local timestamp the gate
    /// sees is the deletion mark (or `None` when no deletion was recorded),
    /// and a committed deletion records its source timestamp as the mark —
    /// the same sequence `apply_iam_item` runs.
    fn apply_iam_item_to_deleted_record_model(
        marks: &mut SiteReplicationState,
        entity: &str,
        incoming_is_delete: bool,
        incoming_updated_at: Option<OffsetDateTime>,
    ) -> IamItemVerdict {
        let entities = vec![entity.to_string()];
        let verdict = judge_iam_item_staleness(iam_deletion_mark(marks, &entities), incoming_updated_at);
        if verdict == IamItemVerdict::Apply
            && incoming_is_delete
            && let Some(deleted_at) = incoming_updated_at
        {
            // Pruning is judged from the deletion's own clock in the model.
            record_iam_deletion_marks_at(marks, &entities, deleted_at, deleted_at);
        }
        verdict
    }

    /// backlog#2291 (real-VM case R6.3a of backlog#2080): a detach deletes the
    /// mapping outright, so the older grant that arrives afterwards finds no
    /// record — the deletion mark must stand in for it and reject the grant.
    /// The same holds for a deleted policy document, user or group.
    #[test]
    fn test_iam_item_stale_grant_after_record_deletion_is_not_applied() {
        let mut marks = SiteReplicationState::default();
        let entity = "policy-mapping:alice:0:false";

        // The revoke (detach) is applied first: the record is gone, the mark stays.
        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, entity, true, Some(at(20))),
            IamItemVerdict::Apply
        );
        assert_eq!(marks.iam_deletion_marks.get(entity), Some(&at(20)));

        // The older grant is delivered after the revoke.
        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, entity, false, Some(at(10))),
            IamItemVerdict::SkipStale,
            "a grant older than the recorded deletion must not re-create the record"
        );
        // A replayed copy of the same revoke stays a no-op and keeps the mark.
        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, entity, true, Some(at(20))),
            IamItemVerdict::Apply
        );
        assert_eq!(marks.iam_deletion_marks.get(entity), Some(&at(20)));
        // An older replayed revoke is stale against the newer one.
        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, entity, true, Some(at(5))),
            IamItemVerdict::SkipStale
        );
        assert_eq!(
            marks.iam_deletion_marks.get(entity),
            Some(&at(20)),
            "an older deletion never lowers the mark"
        );
    }

    /// backlog#2291: a mark only fences items older than the deletion. A grant
    /// newer than (or as new as) the recorded deletion re-creates the record,
    /// an unmarked entity and an item without a source timestamp keep today's
    /// behaviour.
    #[test]
    fn test_iam_item_newer_than_deletion_mark_is_applied() {
        let mut marks = SiteReplicationState::default();
        let entity = "policy:readonly";
        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, entity, true, Some(at(20))),
            IamItemVerdict::Apply
        );

        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, entity, false, Some(at(20))),
            IamItemVerdict::Apply,
            "a grant as new as the deletion is not stale"
        );
        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, entity, false, Some(at(30))),
            IamItemVerdict::Apply
        );
        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, entity, false, None),
            IamItemVerdict::Apply,
            "an item from a peer without timestamps keeps last-writer-wins"
        );
        assert_eq!(
            apply_iam_item_to_deleted_record_model(&mut marks, "policy:other", false, Some(at(1))),
            IamItemVerdict::Apply,
            "no mark, no record: nothing to be stale against"
        );
        assert_eq!(
            judge_iam_item_staleness(iam_deletion_mark(&marks, &[]), Some(at(1))),
            IamItemVerdict::Apply
        );
    }

    /// backlog#2291: a group's removal marks are per member (plus the group
    /// itself for a group delete), so with the group gone a stale add is
    /// judged against the newest mark among the group and the members it
    /// would add.
    #[test]
    fn test_iam_group_item_after_deletion_is_judged_against_member_marks() {
        let mut marks = SiteReplicationState::default();
        let bob = iam_group_member_deletion_mark_entity("devs", "bob");
        let group = iam_group_deletion_mark_entity("devs");
        record_iam_deletion_marks_at(&mut marks, std::slice::from_ref(&bob), at(20), at(20));
        record_iam_deletion_marks_at(&mut marks, std::slice::from_ref(&group), at(30), at(30));

        // The gate for an add of `bob` to the (deleted) group.
        let add_bob = [group.clone(), bob.clone()];
        assert_eq!(iam_deletion_mark(&marks, &add_bob), Some(at(30)));
        assert_eq!(
            judge_iam_item_staleness(iam_deletion_mark(&marks, &add_bob), Some(at(25))),
            IamItemVerdict::SkipStale
        );
        assert_eq!(
            judge_iam_item_staleness(iam_deletion_mark(&marks, &add_bob), Some(at(30))),
            IamItemVerdict::Apply
        );

        // An add of `carol` to a group that was only ever partially emptied
        // (no group delete) is judged against carol's own mark only.
        marks.iam_deletion_marks.remove(&group);
        let add_carol = [group.clone(), iam_group_member_deletion_mark_entity("devs", "carol")];
        assert_eq!(iam_deletion_mark(&marks, &add_carol), None);
        assert_eq!(
            judge_iam_item_staleness(iam_deletion_mark(&marks, &add_carol), Some(at(1))),
            IamItemVerdict::Apply
        );
        let add_bob = [group, bob];
        assert_eq!(
            judge_iam_item_staleness(iam_deletion_mark(&marks, &add_bob), Some(at(10))),
            IamItemVerdict::SkipStale
        );
    }

    /// Cheap wiring guard for backlog#2291: every one of the `policy`,
    /// `policy-mapping`, `group-info`, `iam-user` and `service-account` apply
    /// paths must judge the item against the local record (falling back to
    /// the deletion marks of the transaction's state when the record is
    /// absent) before it writes or deletes anything, must stamp every write
    /// with the item's source time, and `apply_iam_item` must run verdict,
    /// write and mark commit inside one state transaction. The ordering rule
    /// itself is covered by the `test_iam_item_*` model tests above and the
    /// `apply_iam_item_*` receiver tests; this only pins that no path bypasses
    /// it again.
    #[test]
    fn test_iam_policy_mapping_and_group_items_gate_on_incoming_updated_at() {
        let source = include_str!("site_replication.rs");
        let locally_stamped_writes = [
            ".set_policy(",
            ".policy_db_set(",
            ".add_users_to_group(",
            ".remove_users_from_group(",
            ".set_group_status(",
            ".create_user(",
            ".set_user_status(",
            ".new_service_account(",
            ".update_service_account(",
        ];
        for (start, end, judged_by_shared_verdict) in [
            ("async fn apply_iam_policy_item(", "async fn apply_iam_policy_mapping_item(", true),
            ("async fn apply_iam_policy_mapping_item(", "async fn apply_iam_group_info_item(", true),
            ("async fn apply_iam_group_info_item(", "async fn apply_iam_sts_account_item(", true),
            ("async fn apply_iam_user_item(", "async fn apply_iam_service_account_item(", true),
            ("async fn apply_iam_service_account_item(", "fn claims_unix_timestamp(", false),
        ] {
            let body = source
                .split(start)
                .nth(1)
                .and_then(|rest| rest.split(end).next())
                .expect(start);
            if judged_by_shared_verdict {
                assert!(
                    body.contains("judge_iam_item_staleness(local_updated_at, incoming_updated_at)"),
                    "{start} must judge the item against the local record before applying it"
                );
            } else {
                assert!(
                    body.contains("is_stale_update(local_updated_at, incoming_updated_at)"),
                    "{start} must judge the item against the local record before applying it"
                );
            }
            assert!(
                body.contains("iam_deletion_mark("),
                "{start} must fall back to the deletion marks of the transaction's state when the record is absent"
            );
            assert!(
                body.contains("replicated_write_stamp(incoming_updated_at)"),
                "{start} must stamp its writes with the item's source time"
            );
            for write in locally_stamped_writes {
                assert!(
                    !body.contains(write),
                    "{start} must not stamp a replicated write with the local clock ({write})"
                );
            }
        }
        let dispatch = source
            .split("async fn apply_iam_item(")
            .nth(1)
            .and_then(|rest| rest.split("fn replicated_write_stamp(").next())
            .expect("apply_iam_item");
        assert!(
            dispatch.contains("with_site_replication_state_transaction(move |mut state| async move {"),
            "apply_iam_item must run verdict, write and mark commit in one state transaction"
        );
        assert!(
            dispatch.contains("record_iam_deletion_marks(&mut state, &deletion_mark_entities, deleted_at)"),
            "apply_iam_item must record the mark of a deletion it committed in the same transaction"
        );
        assert!(
            !dispatch.contains("commit_iam_deletion_marks("),
            "the mark must not be committed in a second transaction"
        );
        // backlog#2289: a replicated service account is created with its
        // status; a second status write could fail and leave it enabled.
        let create_branch = source
            .split("Err(err) if is_err_no_such_service_account(&err) => {")
            .nth(1)
            .and_then(|rest| rest.split("Err(err) => return Err(ApiError::from(err).into()),").next())
            .expect("service account create branch");
        assert!(
            create_branch.contains("status: (!create.status.is_empty()).then_some(create.status),"),
            "the service account must be created with the source status"
        );
        assert!(
            !create_branch.contains("update_service_account"),
            "the created service account's status must not depend on a second write"
        );
    }

    #[test]
    fn test_apply_state_edit_req_only_updates_ilm_expiry_flags() {
        let mut state = SiteReplicationState::default();
        let mut remote = peer("remote", "https://remote.example.com");
        remote.deployment_id = "remote".to_string();
        remote.object_naming_mode = "uuid".to_string();
        state.peers.insert(remote.deployment_id.clone(), remote);
        state.updated_at = Some(OffsetDateTime::UNIX_EPOCH);

        let edited = apply_state_edit_req(
            state,
            SRStateEditReq {
                peers: BTreeMap::from([(
                    "remote".to_string(),
                    PeerInfo {
                        deployment_id: "remote".to_string(),
                        replicate_ilm_expiry: true,
                        object_naming_mode: "should-not-overwrite".to_string(),
                        ..peer("remote", "https://remote.example.com")
                    },
                )]),
                updated_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10)),
            },
        );

        assert!(edited.peers["remote"].replicate_ilm_expiry);
        assert_eq!(edited.peers["remote"].object_naming_mode, "uuid");
    }

    #[test]
    fn test_apply_state_edit_req_ignores_stale_updates() {
        let mut state = SiteReplicationState::default();
        let mut remote = peer("remote", "https://remote.example.com");
        remote.deployment_id = "remote".to_string();
        state.peers.insert(remote.deployment_id.clone(), remote);
        state.updated_at = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(20));

        let edited = apply_state_edit_req(
            state.clone(),
            SRStateEditReq {
                peers: BTreeMap::from([(
                    "remote".to_string(),
                    PeerInfo {
                        deployment_id: "remote".to_string(),
                        replicate_ilm_expiry: true,
                        ..peer("remote", "https://remote.example.com")
                    },
                )]),
                updated_at: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10)),
            },
        );

        assert_eq!(edited.updated_at, state.updated_at);
        assert!(!edited.peers["remote"].replicate_ilm_expiry);
    }

    #[test]
    fn test_apply_state_edit_req_ignores_missing_updated_at() {
        let mut state = SiteReplicationState::default();
        let mut remote = peer("remote", "https://remote.example.com");
        remote.deployment_id = "remote".to_string();
        state.peers.insert(remote.deployment_id.clone(), remote);
        state.updated_at = Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(20));

        let edited = apply_state_edit_req(
            state.clone(),
            SRStateEditReq {
                peers: BTreeMap::from([(
                    "remote".to_string(),
                    PeerInfo {
                        deployment_id: "remote".to_string(),
                        replicate_ilm_expiry: true,
                        ..peer("remote", "https://remote.example.com")
                    },
                )]),
                updated_at: None,
            },
        );

        assert_eq!(edited.updated_at, state.updated_at);
        assert!(!edited.peers["remote"].replicate_ilm_expiry);
    }

    #[test]
    fn test_filter_sr_info_keeps_only_requested_entity() {
        let mut info = SRInfo::default();
        info.buckets.insert("photos".to_string(), SRBucketInfo::default());
        info.buckets.insert("logs".to_string(), SRBucketInfo::default());
        info.policies.insert("readonly".to_string(), SRIAMPolicy::default());

        let filtered = filter_sr_info(
            info,
            &SRStatusOptions {
                entity: SREntityType::Bucket,
                entity_value: "photos".to_string(),
                ..Default::default()
            },
        );

        assert!(filtered.buckets.contains_key("photos"));
        assert!(!filtered.buckets.contains_key("logs"));
        assert!(filtered.policies.is_empty());
    }

    #[test]
    fn test_ldap_settings_from_kvs_reads_minio_style_keys() {
        let kvs = ldap_settings_kvs();

        let (ldap, ldap_configs) = ldap_settings_from_kvs(&kvs);

        assert!(ldap.is_ldap_enabled);
        assert_eq!(ldap.ldap_user_dn_search_base, "ou=people,dc=example,dc=com");
        assert_eq!(ldap.ldap_user_dn_search_filter, "(uid=%s)");
        assert_eq!(ldap.ldap_group_search_base, "ou=groups,dc=example,dc=com");
        assert_eq!(ldap.ldap_group_search_filter, "(&(objectclass=groupOfNames)(member=%s))");
        assert!(ldap_configs.enabled);
        assert!(ldap_configs.configs.contains_key("default"));
    }

    #[test]
    fn test_site_repl_netperf_reports_unsupported_without_measurements() {
        let result = unsupported_site_netperf_result("https://peer.example.com".to_string());

        assert_eq!(result.endpoint, "https://peer.example.com");
        assert_eq!(result.tx, 0);
        assert_eq!(result.rx, 0);
        assert_eq!(result.total_conn, 0);
        assert!(result.error.contains("unsupported"));
    }

    #[test]
    fn test_gob_site_netperf_node_result_matches_go_encoding() {
        let data = encode_go_gob_site_netperf_node_result(&SiteNetPerfNodeResult {
            endpoint: "https://peer.example.com".to_string(),
            tx: 123,
            tx_total_duration_ns: 456,
            rx: 789,
            rx_total_duration_ns: 321,
            total_conn: 3,
            error: String::new(),
        });

        let expected: &[u8] = &[
            0x7d, 0x7f, 0x03, 0x01, 0x01, 0x15, 0x53, 0x69, 0x74, 0x65, 0x4e, 0x65, 0x74, 0x50, 0x65, 0x72, 0x66, 0x4e, 0x6f,
            0x64, 0x65, 0x52, 0x65, 0x73, 0x75, 0x6c, 0x74, 0x01, 0xff, 0x80, 0x00, 0x01, 0x07, 0x01, 0x08, 0x45, 0x6e, 0x64,
            0x70, 0x6f, 0x69, 0x6e, 0x74, 0x01, 0x0c, 0x00, 0x01, 0x02, 0x54, 0x58, 0x01, 0x06, 0x00, 0x01, 0x0f, 0x54, 0x58,
            0x54, 0x6f, 0x74, 0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x01, 0x04, 0x00, 0x01, 0x02, 0x52,
            0x58, 0x01, 0x06, 0x00, 0x01, 0x0f, 0x52, 0x58, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69,
            0x6f, 0x6e, 0x01, 0x04, 0x00, 0x01, 0x09, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x43, 0x6f, 0x6e, 0x6e, 0x01, 0x06, 0x00,
            0x01, 0x05, 0x45, 0x72, 0x72, 0x6f, 0x72, 0x01, 0x0c, 0x00, 0x00, 0x00, 0x2d, 0xff, 0x80, 0x01, 0x18, 0x68, 0x74,
            0x74, 0x70, 0x73, 0x3a, 0x2f, 0x2f, 0x70, 0x65, 0x65, 0x72, 0x2e, 0x65, 0x78, 0x61, 0x6d, 0x70, 0x6c, 0x65, 0x2e,
            0x63, 0x6f, 0x6d, 0x01, 0x7b, 0x01, 0xfe, 0x03, 0x90, 0x01, 0xfe, 0x03, 0x15, 0x01, 0xfe, 0x02, 0x82, 0x01, 0x03,
            0x00,
        ];

        assert_eq!(data, expected);
    }

    #[test]
    fn test_gob_site_netperf_unsupported_error_matches_go_encoding() {
        let data =
            encode_go_gob_site_netperf_node_result(&unsupported_site_netperf_result("https://peer.example.com".to_string()));

        // Generated independently with Go's encoding/gob Encoder from the
        // MinIO-compatible SiteNetPerfNodeResult shape. This specifically
        // covers the field delta from Endpoint to Error when all counters are zero.
        let expected: &[u8] = &[
            0x7d, 0x7f, 0x03, 0x01, 0x01, 0x15, 0x53, 0x69, 0x74, 0x65, 0x4e, 0x65, 0x74, 0x50, 0x65, 0x72, 0x66, 0x4e, 0x6f,
            0x64, 0x65, 0x52, 0x65, 0x73, 0x75, 0x6c, 0x74, 0x01, 0xff, 0x80, 0x00, 0x01, 0x07, 0x01, 0x08, 0x45, 0x6e, 0x64,
            0x70, 0x6f, 0x69, 0x6e, 0x74, 0x01, 0x0c, 0x00, 0x01, 0x02, 0x54, 0x58, 0x01, 0x06, 0x00, 0x01, 0x0f, 0x54, 0x58,
            0x54, 0x6f, 0x74, 0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69, 0x6f, 0x6e, 0x01, 0x04, 0x00, 0x01, 0x02, 0x52,
            0x58, 0x01, 0x06, 0x00, 0x01, 0x0f, 0x52, 0x58, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x44, 0x75, 0x72, 0x61, 0x74, 0x69,
            0x6f, 0x6e, 0x01, 0x04, 0x00, 0x01, 0x09, 0x54, 0x6f, 0x74, 0x61, 0x6c, 0x43, 0x6f, 0x6e, 0x6e, 0x01, 0x06, 0x00,
            0x01, 0x05, 0x45, 0x72, 0x72, 0x6f, 0x72, 0x01, 0x0c, 0x00, 0x00, 0x00, 0x73, 0xff, 0x80, 0x01, 0x18, 0x68, 0x74,
            0x74, 0x70, 0x73, 0x3a, 0x2f, 0x2f, 0x70, 0x65, 0x65, 0x72, 0x2e, 0x65, 0x78, 0x61, 0x6d, 0x70, 0x6c, 0x65, 0x2e,
            0x63, 0x6f, 0x6d, 0x06, 0x54, 0x73, 0x69, 0x74, 0x65, 0x2d, 0x72, 0x65, 0x70, 0x6c, 0x69, 0x63, 0x61, 0x74, 0x69,
            0x6f, 0x6e, 0x20, 0x6e, 0x65, 0x74, 0x70, 0x65, 0x72, 0x66, 0x20, 0x69, 0x73, 0x20, 0x75, 0x6e, 0x73, 0x75, 0x70,
            0x70, 0x6f, 0x72, 0x74, 0x65, 0x64, 0x20, 0x62, 0x65, 0x63, 0x61, 0x75, 0x73, 0x65, 0x20, 0x52, 0x75, 0x73, 0x74,
            0x46, 0x53, 0x20, 0x64, 0x6f, 0x65, 0x73, 0x20, 0x6e, 0x6f, 0x74, 0x20, 0x70, 0x65, 0x72, 0x66, 0x6f, 0x72, 0x6d,
            0x20, 0x70, 0x65, 0x65, 0x72, 0x20, 0x74, 0x72, 0x61, 0x66, 0x66, 0x69, 0x63, 0x00,
        ];

        assert_eq!(data, expected);
    }

    #[test]
    fn test_group_info_with_empty_members_still_requires_group_upsert() {
        let update = rustfs_madmin::GroupAddRemove {
            group: "empty-group".to_string(),
            members: vec![],
            status: GroupStatus::Enabled,
            is_remove: false,
        };

        assert!(group_info_requires_upsert(&update));
    }

    // Fix 3: replication_cfg_mismatch must not be set for deployments that simply have no
    // replication config. Setting it globally caused mc to count N mismatch entries for a
    // single bucket (one per deployment), while max_buckets=1, producing -1/N in sync.
    #[test]
    fn test_replication_cfg_mismatch_only_set_for_deployments_with_config() {
        use rustfs_madmin::{SRBucketInfo, SRInfo};

        let repl_xml = {
            let config = PersistedReplicationConfiguration {
                role: String::new(),
                rules: vec![build_site_replication_rule(
                    "arn:rustfs:replication::site-b:photos",
                    1,
                    "site-repl-site-b",
                )],
            };
            String::from_utf8(serialize(&config).unwrap()).unwrap()
        };

        let mut site_a_info = SRInfo::default();
        site_a_info.buckets.insert(
            "photos".to_string(),
            SRBucketInfo {
                bucket: "photos".to_string(),
                replication_config: Some(repl_xml),
                ..Default::default()
            },
        );

        // Site B has the bucket but NO replication config yet (partial setup)
        let mut site_b_info = SRInfo::default();
        site_b_info.buckets.insert(
            "photos".to_string(),
            SRBucketInfo {
                bucket: "photos".to_string(),
                replication_config: None,
                ..Default::default()
            },
        );

        let site_infos: BTreeMap<String, SRInfo> = [("dep-a".to_string(), site_a_info), ("dep-b".to_string(), site_b_info)]
            .into_iter()
            .collect();

        let mut status = SRStatusInfo {
            sites: site_infos
                .keys()
                .map(|k| {
                    (
                        k.clone(),
                        PeerInfo {
                            deployment_id: k.clone(),
                            ..Default::default()
                        },
                    )
                })
                .collect(),
            ..Default::default()
        };
        for k in site_infos.keys() {
            status.stats_summary.insert(
                k.clone(),
                SRSiteSummary {
                    api_version: Some(SITE_REPL_API_VERSION.to_string()),
                    ..Default::default()
                },
            );
        }

        let opts = SRStatusOptions {
            buckets: true,
            ..Default::default()
        };
        merge_bucket_status_info(&mut status, &site_infos, &opts);

        let bucket_stats = status.bucket_stats.get("photos").expect("photos bucket stats");
        let dep_a = bucket_stats.get("dep-a").expect("dep-a stats");
        let dep_b = bucket_stats.get("dep-b").expect("dep-b stats");

        // dep-a has a config but it doesn't cover all peers → mismatch
        assert!(dep_a.replication_cfg_mismatch, "dep-a has config but it is incomplete");
        // dep-b has NO config → must NOT be flagged as mismatch (only has_replication_cfg=false)
        assert!(
            !dep_b.replication_cfg_mismatch,
            "dep-b has no config, mismatch must not be set to avoid -1 in mc output"
        );
        assert!(!dep_b.has_replication_cfg, "dep-b should show has_replication_cfg=false");
    }

    // Fix 4: status operation must return a well-formed SRResyncOpStatus (not an empty body)
    #[test]
    fn test_resync_status_returns_not_found_when_no_resync_in_progress() {
        let state = SiteReplicationState::default();
        let status = state
            .resync_status
            .get("nonexistent-peer")
            .cloned()
            .unwrap_or_else(|| SRResyncOpStatus {
                op_type: SITE_REPL_RESYNC_STATUS.to_string(),
                status: "not-found".to_string(),
                ..Default::default()
            });
        assert_eq!(status.status, "not-found");
        assert_eq!(status.op_type, SITE_REPL_RESYNC_STATUS);
    }

    #[test]
    fn test_resync_status_returns_existing_status_for_known_peer() {
        let mut state = SiteReplicationState::default();
        state.resync_status.insert(
            "peer-dep".to_string(),
            SRResyncOpStatus {
                op_type: SITE_REPL_RESYNC_START.to_string(),
                resync_id: "abc-123".to_string(),
                status: "success".to_string(),
                ..Default::default()
            },
        );
        let status = state
            .resync_status
            .get("peer-dep")
            .cloned()
            .unwrap_or_else(|| SRResyncOpStatus {
                op_type: SITE_REPL_RESYNC_STATUS.to_string(),
                status: "not-found".to_string(),
                ..Default::default()
            });
        assert_eq!(status.op_type, SITE_REPL_RESYNC_START);
        assert_eq!(status.resync_id, "abc-123");
    }

    // Fix 2: sync_state must derive from real health signals, not always Unknown
    #[test]
    fn test_derive_sync_state_from_replication_completeness() {
        // A peer that is reachable and has complete replication rules for all other peers
        // should be Enable; one that is reachable but has an incomplete config should be Disable.
        let site_config_xml = |peer: &str| {
            let config = PersistedReplicationConfiguration {
                role: String::new(),
                rules: vec![build_site_replication_rule(
                    &format!("arn:rustfs:replication::{peer}:bucket"),
                    1,
                    &format!("site-repl-{peer}"),
                )],
            };
            String::from_utf8(serialize(&config).unwrap()).unwrap()
        };
        let dep_a_xml = site_config_xml("dep-b");
        let dep_b_xml = site_config_xml("dep-a");

        // Peer that has complete config for 2-site setup
        assert!(site_replication_rule_complete(
            &build_site_replication_rule("arn:rustfs:replication::dep-b:bucket", 1, "site-repl-dep-b"),
            "dep-a"
        ));
        assert_eq!(
            site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_xml)), ("dep-b", Some(&dep_b_xml))].into_iter(), 2),
            (2, false),
            "complete rules on both sites → no mismatch"
        );
        assert_eq!(
            site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_xml)), ("dep-b", None)].into_iter(), 2),
            (1, true),
            "config only on one of two sites → mismatch"
        );
    }

    // Status miscount regression: build_sr_info stores replication_config as base64-encoded XML
    // (the wire form). site_replication_config_mismatch must decode it before XML-parsing; before
    // the fix it parsed the base64 text directly, always failed, and reported every replicated
    // bucket as out-of-sync ("0/N Buckets in sync"). This test feeds the real base64 wire form.
    #[test]
    fn test_site_replication_config_mismatch_accepts_base64_wire_form() {
        let site_config_xml = |peer: &str| {
            let config = PersistedReplicationConfiguration {
                role: String::new(),
                rules: vec![build_site_replication_rule(
                    &format!("arn:rustfs:replication::{peer}:bucket"),
                    1,
                    &format!("site-repl-{peer}"),
                )],
            };
            String::from_utf8(serialize(&config).unwrap()).unwrap()
        };
        let dep_a_xml = site_config_xml("dep-b");
        let dep_b_xml = site_config_xml("dep-a");
        let dep_a_b64 = BASE64_STANDARD.encode_to_string(dep_a_xml.as_bytes());
        let dep_b_b64 = BASE64_STANDARD.encode_to_string(dep_b_xml.as_bytes());

        // Both sites present the complete config in base64 wire form → NOT a mismatch.
        assert_eq!(
            site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_b64)), ("dep-b", Some(&dep_b_b64))].into_iter(), 2),
            (2, false),
            "base64-encoded complete configs on both sites must not be reported as a mismatch"
        );
        // The tolerant decode keeps plain-XML callers working too.
        assert_eq!(
            site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_xml)), ("dep-b", Some(&dep_b_xml))].into_iter(), 2),
            (2, false),
            "raw-XML wire form still parses via the base64 fallback"
        );
        // A base64 config present on only one of two sites is still a mismatch.
        assert_eq!(
            site_replication_config_mismatch(vec![("dep-a", Some(&dep_a_b64)), ("dep-b", None)].into_iter(), 2),
            (1, true),
            "config present on only one site is a mismatch regardless of encoding"
        );
    }

    // BUG1: peers persisted on add/join must carry a real sync_state (Enable), not Unknown,
    // so `mc admin replicate info` and the console show the correct state for healthy peers.
    #[test]
    fn test_added_peers_persist_enable_sync_state() {
        let local = peer("local", "https://local.example.com");
        let sites = vec![PeerSite {
            name: "remote".to_string(),
            endpoint: "https://remote.example.com".to_string(),
            ..Default::default()
        }];
        let mut peers = build_join_peers(&SiteReplicationState::default(), &local, sites, false);
        // Construction defaults every peer to Unknown — the pre-fix behavior that made
        // `replicate info` render a blank/Unknown Sync column.
        assert!(
            peers.values().all(|p| p.sync_state == SyncStatus::Unknown),
            "freshly constructed peers default to Unknown"
        );
        mark_unknown_peer_sync_enabled(&mut peers);
        assert!(
            !peers.is_empty() && peers.values().all(|p| p.sync_state == SyncStatus::Enable),
            "add/join must persist Enable so the info endpoint reports a real sync state"
        );
    }

    #[test]
    fn test_join_peer_sync_state_waits_for_deferred_commit() {
        let mut peers = BTreeMap::from([("a".to_string(), peer("a", "https://a.example.com"))]);

        initialize_join_peer_sync_state(&mut peers, true);
        assert_eq!(peers["a"].sync_state, SyncStatus::Unknown);

        initialize_join_peer_sync_state(&mut peers, false);
        assert_eq!(peers["a"].sync_state, SyncStatus::Enable);
    }

    #[test]
    fn test_join_deferred_sync_state_flag_is_wire_compatible() {
        let legacy: SRPeerJoinEnvelope = serde_json::from_value(serde_json::json!({})).expect("parse legacy peer join request");
        assert!(!legacy.defer_sync_state_enable);

        let value = serde_json::to_value(SRPeerJoinEnvelope {
            defer_sync_state_enable: true,
            ..Default::default()
        })
        .expect("serialize peer join request");
        assert_eq!(value.get("deferSyncStateEnable"), Some(&Value::Bool(true)));
    }

    #[test]
    fn test_initial_sync_join_requires_the_committed_snapshot() {
        let now = OffsetDateTime::now_utc();
        let mut state = SiteReplicationState {
            updated_at: Some(now),
            service_account_access_key: "replicator".to_string(),
            peers: BTreeMap::from([
                ("a".to_string(), peer("a", "https://a.example.com")),
                ("b".to_string(), peer("b", "https://b.example.com")),
            ]),
            ..Default::default()
        };
        let mut request = SRPeerJoinReq {
            updated_at: Some(now),
            svc_acct_access_key: "replicator".to_string(),
            ..Default::default()
        };
        ensure_initial_sync_join_current(&state, &request).expect("same committed join");
        for timestamp in [None, Some(now - time::Duration::SECOND), Some(now + time::Duration::SECOND)] {
            request.updated_at = timestamp;
            assert!(ensure_initial_sync_join_current(&state, &request).is_err());
        }
        request.updated_at = Some(now);
        request.svc_acct_access_key = "another-replicator".to_string();
        assert!(ensure_initial_sync_join_current(&state, &request).is_err());
        request.svc_acct_access_key.clone_from(&state.service_account_access_key);
        state.pending_remove = Some(PendingRemove::default());
        assert!(ensure_initial_sync_join_current(&state, &request).is_err());
        state.pending_remove = None;
        state.pending_rotation = Some(PendingRotation::default());
        assert!(ensure_initial_sync_join_current(&state, &request).is_err());
        state.pending_rotation = None;
        state.pending_endpoint_refresh = Some(PendingEndpointRefresh::default());
        assert!(ensure_initial_sync_join_current(&state, &request).is_err());
        state.pending_endpoint_refresh = None;
        state.service_account_access_key.clear();
        request.svc_acct_access_key.clear();
        assert!(ensure_initial_sync_join_current(&state, &request).is_err());
        state.service_account_access_key = "replicator".to_string();
        request.svc_acct_access_key.clone_from(&state.service_account_access_key);
        state.peers.clear();
        assert!(ensure_initial_sync_join_current(&state, &request).is_err());
    }

    #[test]
    fn test_join_initial_sync_deferral_preserves_legacy_requests() {
        let legacy: SRPeerJoinEnvelope = serde_json::from_str("{}").expect("legacy join");
        assert!(!legacy.defer_initial_sync);
        assert!(serde_json::to_value(&legacy).unwrap().get("deferInitialSync").is_none());
        let deferred: SRPeerJoinEnvelope = serde_json::from_str(r#"{"deferInitialSync":true}"#).expect("deferred join");
        assert!(deferred.defer_initial_sync);
        assert_eq!(serde_json::to_value(deferred).unwrap()["deferInitialSync"], true);
        let mut response = applied_join_response(peer("b", "https://b.example.com"), String::new());
        assert!(serde_json::to_value(&response).unwrap().get("initialSyncDeferred").is_none());
        response.initial_sync_deferred = true;
        let wire = serde_json::to_vec(&response).unwrap();
        assert!(
            parse_peer_join_response(&wire, PeerInfo::default())
                .unwrap()
                .initial_sync_deferred
        );
    }

    // BUG2: pre-existing-bucket back-fill failures must be surfaced in the add response's
    // initial_sync_error_message, not swallowed behind an unqualified success.
    #[test]
    fn test_initial_sync_error_message_surfaces_backfill_failures() {
        let bootstrap_errors = vec!["peer-x: metadata sync failed".to_string()];
        let backfill_errors = vec![
            "test78787: replication setup skipped (site replication runtime unavailable)".to_string(),
            "test78787 -> https://peer.example.com: resync kick failed: timeout".to_string(),
        ];
        let mut errors = SiteReplicationErrorSummary::default();
        for error in bootstrap_errors.into_iter().chain(backfill_errors) {
            errors.push(error);
        }
        let msg = errors.render();
        assert!(msg.contains("peer-x: metadata sync failed"), "bootstrap errors must be surfaced");
        assert!(
            msg.contains("test78787: replication setup skipped"),
            "a back-fill setup-skip must be surfaced so a dropped bucket is visible"
        );
        assert!(msg.contains("resync kick failed"), "resync kick failures must be surfaced");
    }

    #[test]
    fn test_initial_sync_error_summary_is_bounded() {
        let mut errors = SiteReplicationErrorSummary::default();
        for index in 0..(SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT + 5) {
            errors.push(format!("bucket-{index}: {}", "x".repeat(SITE_REPLICATION_PEER_ERROR_DETAIL_LIMIT + 32)));
        }

        let message = errors.render();

        assert_eq!(errors.reported(), SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT);
        assert!(message.contains("5 additional error(s) omitted"));
        assert!(message.chars().count() <= SITE_REPLICATION_INITIAL_SYNC_ERROR_LIMIT * 258 + 64);
    }

    #[test]
    fn test_peer_join_response_error_summary_is_wire_compatible() {
        let response: SRPeerJoinResponse = serde_json::from_value(serde_json::json!({
            "peer": peer("remote", "https://remote.example.com")
        }))
        .expect("parse legacy peer join response");

        assert!(response.initial_sync_error_message.is_empty());
        assert_eq!(
            response.applied, None,
            "a peer older than the field says nothing about whether it applied the join"
        );

        let value = serde_json::to_value(SRPeerJoinResponse {
            peer: peer("remote", "https://remote.example.com"),
            initial_sync_error_message: "bucket setup failed".to_string(),
            initial_sync_deferred: false,
            applied: Some(true),
        })
        .expect("serialize peer join response");
        assert_eq!(value.get("initialSyncErrorMessage").and_then(Value::as_str), Some("bucket setup failed"));
        assert_eq!(value.get("applied").and_then(Value::as_bool), Some(true));

        // An unset verdict must not appear on the wire, so a peer that never
        // learned the field keeps deserializing byte-identical payloads.
        let value = serde_json::to_value(SRPeerJoinResponse {
            peer: peer("remote", "https://remote.example.com"),
            initial_sync_error_message: String::new(),
            initial_sync_deferred: false,
            applied: None,
        })
        .expect("serialize peer join response");
        assert!(value.get("applied").is_none(), "an unset verdict must be omitted: {value}");
    }

    /// rustfs/rustfs#5963: a removal that could not notify its peers leaves
    /// `pending_remove` set, and that field alone makes `SRPeerBucketOpsHandler`
    /// reject every peer operation — before it ever consults `enabled()`. A
    /// later join restored the topology but left the marker, so a "successful"
    /// re-add produced a cluster that reported Enabled/2-sites on both sides
    /// while replication stayed dead. The join must clear it.
    #[test]
    fn peer_join_clears_a_stuck_pending_remove() {
        let local = PeerInfo {
            deployment_id: "site-b".to_string(),
            ..peer("site-b", "https://site-b.example.com")
        };
        let remote = PeerInfo {
            deployment_id: "site-a".to_string(),
            ..peer("site-a", "https://site-a.example.com")
        };
        let mut state = SiteReplicationState {
            peers: BTreeMap::from([(local.deployment_id.clone(), local.clone())]),
            pending_remove: Some(PendingRemove {
                id: "stuck-remove".to_string(),
                req: SRRemoveReq {
                    remove_all: true,
                    ..Default::default()
                },
                service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                secret_candidates: Vec::new(),
                original_peers: BTreeMap::from([
                    (local.deployment_id.clone(), local.clone()),
                    (remote.deployment_id.clone(), remote.clone()),
                ]),
                acked_deployment_ids: BTreeSet::new(),
                updated_at: Some(OffsetDateTime::now_utc()),
            }),
            ..Default::default()
        };

        apply_peer_join(
            &mut state,
            &local,
            SRPeerJoinReq {
                svc_acct_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                svc_acct_secret_key: "svc-secret".to_string(),
                svc_acct_parent: "root".to_string(),
                peers: BTreeMap::from([
                    (local.deployment_id.clone(), local.clone()),
                    (remote.deployment_id.clone(), remote),
                ]),
                updated_at: Some(OffsetDateTime::now_utc()),
            },
            false,
        );

        assert!(
            state.pending_remove.is_none(),
            "an accepted join supersedes the half-finished removal it lands on"
        );
        assert!(state.enabled(), "the join restores the two-site topology");
        // The guard `SRPeerBucketOpsHandler` evaluates, asserted directly: with
        // the marker cleared and the topology back, peer bucket-ops are
        // admitted again.
        assert!(
            state.pending_remove.is_none() && state.enabled(),
            "the bucket-ops admission predicate must now pass"
        );
    }

    /// The fence marks are lifecycle-independent and must survive the clearing
    /// above — wiping them would reopen the rollback window the fence closes.
    #[test]
    fn peer_join_clearing_pending_remove_keeps_edit_generation_marks() {
        let local = PeerInfo {
            deployment_id: "site-b".to_string(),
            ..peer("site-b", "https://site-b.example.com")
        };
        let remote = PeerInfo {
            deployment_id: "site-a".to_string(),
            ..peer("site-a", "https://site-a.example.com")
        };
        let mut state = SiteReplicationState {
            peers: BTreeMap::from([(local.deployment_id.clone(), local.clone())]),
            applied_edit_generations: BTreeMap::from([(remote.deployment_id.clone(), 7)]),
            pending_remove: Some(PendingRemove {
                id: "stuck-remove".to_string(),
                req: SRRemoveReq {
                    remove_all: true,
                    ..Default::default()
                },
                service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                secret_candidates: Vec::new(),
                original_peers: BTreeMap::from([
                    (local.deployment_id.clone(), local.clone()),
                    (remote.deployment_id.clone(), remote.clone()),
                ]),
                acked_deployment_ids: BTreeSet::new(),
                updated_at: Some(OffsetDateTime::now_utc()),
            }),
            ..Default::default()
        };

        apply_peer_join(
            &mut state,
            &local,
            SRPeerJoinReq {
                svc_acct_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                svc_acct_secret_key: "svc-secret".to_string(),
                svc_acct_parent: "root".to_string(),
                peers: BTreeMap::from([
                    (local.deployment_id.clone(), local.clone()),
                    (remote.deployment_id.clone(), remote.clone()),
                ]),
                updated_at: Some(OffsetDateTime::now_utc()),
            },
            false,
        );

        assert!(state.pending_remove.is_none());
        assert_eq!(
            state.applied_edit_generations.get(&remote.deployment_id),
            Some(&7),
            "clearing the lifecycle marker must not touch the ordering fence"
        );
    }

    /// rustfs/rustfs#5963: the two join verdicts must be distinguishable on the
    /// wire. `Some(true)`/`Some(false)` is what lets the initiator tell a real
    /// configuration from a 200 that wrote nothing; flipping either one back to
    /// an unset verdict re-hides the no-op.
    #[test]
    fn join_verdicts_are_distinguishable_on_the_wire() {
        let remote = peer("remote", "https://remote.example.com");

        let superseded = superseded_join_response(remote.clone());
        assert_eq!(
            superseded.applied,
            Some(false),
            "a join this site refused to apply must say so explicitly"
        );
        assert!(superseded.initial_sync_error_message.is_empty());

        let applied = applied_join_response(remote, "bucket setup failed".to_string());
        assert_eq!(applied.applied, Some(true));
        assert_eq!(applied.initial_sync_error_message, "bucket setup failed");

        // Round-tripping through the wire keeps the two apart — the initiator
        // only ever sees the serialized form.
        let decoded: SRPeerJoinResponse =
            serde_json::from_slice(&serde_json::to_vec(&superseded_join_response(peer("r", "https://r.example.com"))).unwrap())
                .expect("round-trip superseded verdict");
        assert_eq!(decoded.applied, Some(false));
    }

    /// rustfs/rustfs#5963: a stuck removal must be visible on the endpoint
    /// operators actually run. `replicate info` used to report only
    /// `enabled: false`, which reads as "never configured" rather than "a
    /// removal is wedged here and this site rejects every peer operation".
    #[test]
    fn site_replication_info_reports_a_wedged_removal() {
        let local = PeerInfo {
            deployment_id: "site-b".to_string(),
            ..peer("site-b", "https://site-b.example.com")
        };
        let remote = PeerInfo {
            deployment_id: "site-a".to_string(),
            ..peer("site-a", "https://site-a.example.com")
        };
        let state = SiteReplicationState {
            name: "site-b".to_string(),
            peers: BTreeMap::from([(local.deployment_id.clone(), local.clone())]),
            pending_remove: Some(PendingRemove {
                id: "stuck-remove".to_string(),
                req: SRRemoveReq {
                    remove_all: true,
                    ..Default::default()
                },
                service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                secret_candidates: Vec::new(),
                original_peers: BTreeMap::from([
                    (local.deployment_id.clone(), local.clone()),
                    (remote.deployment_id.clone(), remote.clone()),
                ]),
                acked_deployment_ids: BTreeSet::new(),
                updated_at: Some(OffsetDateTime::now_utc()),
            }),
            ..Default::default()
        };

        let info = site_replication_info_for(&state, &local);
        assert!(!info.enabled, "the peer set is already torn down");
        let pending = info
            .pending_operation
            .as_ref()
            .expect("a wedged removal must surface as a pending operation");
        assert_eq!(pending.operation, "remove");
        assert!(
            pending.pending_peers.contains(&remote.deployment_id),
            "the peer that was never notified must be named: {pending:?}"
        );
    }

    /// The source side of the same failure: peer operations are being rejected,
    /// the topology still looks like a healthy two-site cluster, and `info` has
    /// to say the deliveries are failing.
    #[test]
    fn site_replication_info_reports_failing_peer_deliveries() {
        let local = PeerInfo {
            deployment_id: "site-a".to_string(),
            ..peer("site-a", "https://site-a.example.com")
        };
        let remote = PeerInfo {
            deployment_id: "site-b".to_string(),
            ..peer("site-b", "https://site-b.example.com")
        };
        let state = SiteReplicationState {
            name: "site-a".to_string(),
            peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            retry_queue: vec![SiteReplicationRetryEvent {
                id: "evt".to_string(),
                peer_deployment_id: remote.deployment_id.clone(),
                peer_endpoint: remote.endpoint,
                path: "/rustfs/admin/v3/site-replication/peer/bucket-ops?bucket=demo&operation=make-with-versioning".to_string(),
                retry_count: 9,
                failed: true,
                last_error: "site replication is not enabled".to_string(),
                updated_at: Some(OffsetDateTime::now_utc()),
                edit_generation: None,
                peer_unreachable: false,
                deletions_recorded: false,
            }],
            ..Default::default()
        };

        let info = site_replication_info_for(&state, &local);
        assert!(info.enabled, "the topology still reports two sites — that was the trap");
        let stats = info
            .retry_stats
            .as_ref()
            .expect("a peer rejecting every delivery must be visible in `info`");
        assert_eq!(stats.failed, 1);
        assert_eq!(stats.last_error, "site replication is not enabled");

        // A healthy site must stay wire-identical to before the field existed.
        let healthy = SiteReplicationState {
            retry_queue: Vec::new(),
            ..state
        };
        let info = site_replication_info_for(&healthy, &local);
        assert!(info.retry_stats.is_none());
        assert!(info.pending_operation.is_none());
    }

    // Fix 5: remove --all must purge local state unconditionally even when peer errors occur
    #[test]
    fn test_remove_all_purges_local_state_unconditionally() {
        let mut state = SiteReplicationState {
            name: "local".to_string(),
            service_account_access_key: "site-replicator-0".to_string(),
            service_account_secret_key: "some-secret".to_string(),
            ..Default::default()
        };
        state.peers.insert(
            "local-dep".to_string(),
            PeerInfo {
                deployment_id: "local-dep".to_string(),
                ..peer("local", "https://local.example.com")
            },
        );
        state.peers.insert(
            "remote-dep".to_string(),
            PeerInfo {
                deployment_id: "remote-dep".to_string(),
                ..peer("remote", "https://remote.example.com")
            },
        );
        state.resync_status.insert(
            "remote-dep".to_string(),
            SRResyncOpStatus {
                resync_id: "r1".to_string(),
                status: "success".to_string(),
                ..Default::default()
            },
        );

        // Simulate remove --all
        let state = remove_sites(
            state,
            SRRemoveReq {
                remove_all: true,
                ..Default::default()
            },
        );

        // Local state must be cleared regardless of whether peer notifications succeed
        assert!(state.peers.is_empty(), "peers must be cleared on remove --all");
        assert!(state.resync_status.is_empty(), "resync_status must be cleared on remove --all");

        // The local side is torn down either way, but a peer that returned 403
        // (desynced account) leaves the cluster diverged — the response must
        // say so instead of reporting unqualified success (rustfs/rustfs#5963).
        let status =
            site_replication_remove_status(&["https://remote.example.com: peer/remove returned 403 Forbidden".to_string()]);
        assert_eq!(
            status.status, SITE_REPL_REMOVE_PARTIAL,
            "local remove must report a partial result when peer notifications fail"
        );
        assert!(
            status.err_detail.contains("403 Forbidden"),
            "peer errors are included in err_detail for diagnostics"
        );
    }

    #[test]
    fn site_resync_summary_reports_partial_failure_and_clamps_counters() {
        let now = OffsetDateTime::now_utc();
        let mut running = ResyncBucketStatus {
            bucket: "b".to_string(),
            target_arn: "arn-b".to_string(),
            ..Default::default()
        };
        apply_site_resync_target_status(
            &mut running,
            &replication::TargetReplicationResyncStatus {
                resync_status: replication::ResyncStatusType::ResyncStarted,
                resync_id: "run-1".to_string(),
                replicated_count: 4,
                replicated_size: 16,
                failed_count: -1,
                failed_size: -2,
                ..Default::default()
            },
        );
        let failed = ResyncBucketStatus {
            bucket: "a".to_string(),
            target_arn: "arn-a".to_string(),
            status: "conflict".to_string(),
            err_detail: "durable failure".to_string(),
            ..Default::default()
        };
        let mut status = SRResyncOpStatus {
            op_type: SITE_REPL_RESYNC_START.to_string(),
            resync_id: "run-1".to_string(),
            buckets: vec![running, failed],
            ..Default::default()
        };

        summarize_site_resync_status(&mut status, now);

        assert_eq!(status.status, "failed");
        assert_eq!(status.state, "running");
        assert_eq!(status.running_buckets, 1);
        assert_eq!(status.failed_buckets, 1);
        assert_eq!(status.replicated_objects, 4);
        assert_eq!(status.replicated_bytes, 16);
        assert_eq!(status.failed_objects, 0);
        assert_eq!(status.failed_bytes, 0);
        assert_eq!(status.completed_at, None);
        assert!(site_resync_is_active(&status));
        assert!(site_resync_cancel_is_idempotent(&SRResyncOpStatus {
            state: "canceled".to_string(),
            ..Default::default()
        }));
        assert!(site_bucket_resync_is_active(replication::ResyncStatusType::ResyncPending));
        assert!(site_bucket_resync_is_active(replication::ResyncStatusType::ResyncStarted));
        assert!(!site_bucket_resync_is_active(replication::ResyncStatusType::ResyncCompleted));
    }

    #[test]
    fn site_resync_pagination_is_sorted_and_rejects_stale_cursor() {
        let status = SRResyncOpStatus {
            resync_id: "run-1".to_string(),
            generation: 3,
            buckets: ["a", "b", "c"]
                .into_iter()
                .map(|bucket| ResyncBucketStatus {
                    bucket: bucket.to_string(),
                    ..Default::default()
                })
                .collect(),
            ..Default::default()
        };
        let first = site_resync_page(&status, 2, 0).expect("first page should be valid");
        assert!(first.truncated);
        assert_eq!(first.buckets.iter().map(|bucket| bucket.bucket.as_str()).collect::<Vec<_>>(), ["a", "b"]);

        let query = HashMap::from([
            ("limit".to_string(), "2".to_string()),
            ("continuationToken".to_string(), first.next_continuation_token),
        ]);
        let (_, offset) = parse_site_resync_page(&query, &status).expect("cursor should match operation");
        assert_eq!(offset, 2);
        let mut newer = status;
        newer.generation += 1;
        assert!(parse_site_resync_page(&query, &newer).is_err());
    }

    /// P1-15 PR2: the persist-or-skip side of the transaction. A miss
    /// (`StateCommit::Unchanged`) must not write at all: the shared persist
    /// helper clears the whole object once a state has ≤1 peer and no pending
    /// rotation/removal, so a no-op ack or clear that "harmlessly" persisted
    /// would delete the retry queue and every other field along with it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn durable_iam_state_test_missed_pending_clear_must_not_rewrite_the_state_object() {
        publish_ready_iam_context().await;

        // One peer, no pending records: exactly the shape the persist helper's clear
        // branch fires on. Only the test-only seeder can write it.
        let seed = SiteReplicationState {
            peers: BTreeMap::from([(
                "site-solo".to_string(),
                PeerInfo {
                    deployment_id: "site-solo".to_string(),
                    ..peer("site-solo", "https://solo.example:9000")
                },
            )]),
            retry_queue: vec![SiteReplicationRetryEvent {
                id: "evt-1".to_string(),
                peer_deployment_id: "site-gone".to_string(),
                peer_endpoint: "https://gone.example:9000".to_string(),
                path: "/rustfs/admin/v3/site-replication/peer/iam-item".to_string(),
                retry_count: 2,
                failed: false,
                last_error: "peer offline".to_string(),
                updated_at: Some(OffsetDateTime::now_utc()),
                edit_generation: None,
                peer_unreachable: false,
                deletions_recorded: false,
            }],
            ..Default::default()
        };
        save_site_replication_state(&seed).await.expect("seed state");

        clear_pending_remove("no-such-remove").await.expect("no-op clear");
        mark_pending_rotation_peer_acked("no-such-rotation", "site-x")
            .await
            .expect("no-op ack");
        record_pending_remove_secret_candidate("no-such-remove", "secret".to_string())
            .await
            .expect("no-op candidate");

        let reloaded = load_site_replication_state().await.expect("reload");
        assert_eq!(
            reloaded.retry_queue.len(),
            1,
            "a missed pending lookup persisted (and therefore cleared) the state object"
        );
        assert_eq!(reloaded.peers.len(), 1, "the peer record must survive the no-op calls");
    }

    /// Review follow-up on P1-15 PR2 (overtrue): two joins accepted by the
    /// same node must not interleave their IAM writes with each other's
    /// commits. Join A loads a stale snapshot and pauses before its IAM
    /// write; join B (newer) applies secret B and commits; A resumes, its
    /// IAM write would overwrite secret B, and its commit is then refused as
    /// superseded — the persisted state advertises B's contract while IAM
    /// holds A's secret. `admit_peer_join` closes this by serializing the
    /// whole admission under the lifecycle guard and re-checking staleness
    /// BEFORE the IAM step: with the guard, B cannot even start while A is
    /// gated mid-IAM. Remove the guard (or move the IAM step ahead of the
    /// fresh staleness check) and this test deadlocks or records B's IAM
    /// write before A finishes.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn durable_iam_state_test_peer_join_admission_serializes_iam_apply_against_a_newer_join() {
        publish_ready_iam_context().await;

        // Whole-second timestamps so the RFC3339 round trip through the state
        // object cannot lose sub-second precision under the equality asserts.
        let now = OffsetDateTime::now_utc().replace_nanosecond(0).expect("truncate nanos");
        let local = PeerInfo {
            deployment_id: "site-local".to_string(),
            ..peer("site-local", "https://local.example:9000")
        };
        let remote = PeerInfo {
            deployment_id: "site-remote".to_string(),
            ..peer("site-remote", "https://remote.example:9000")
        };
        let seed = SiteReplicationState {
            peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            updated_at: Some(now - Duration::from_secs(60)),
            ..Default::default()
        };
        save_site_replication_state(&seed).await.expect("seed state");

        let join_peers = BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]);
        let join_req = |updated_at: OffsetDateTime, secret: &str| SRPeerJoinReq {
            svc_acct_access_key: "svc-join".to_string(),
            svc_acct_secret_key: secret.to_string(),
            svc_acct_parent: "root".to_string(),
            peers: join_peers.clone(),
            updated_at: Some(updated_at),
        };

        let iam_log: Arc<StdMutex<Vec<&'static str>>> = Arc::new(StdMutex::new(Vec::new()));
        let (a_entered_tx, a_entered_rx) = tokio::sync::oneshot::channel();
        let (a_gate_tx, a_gate_rx) = tokio::sync::oneshot::channel::<()>();

        // Join A (older, T1): pauses inside its IAM step.
        let log_a = iam_log.clone();
        let endpoint_a = "https://local.example:9000".to_string();
        let req_a = join_req(now - Duration::from_secs(30), "secret-a");
        let join_a = tokio::spawn(async move {
            admit_peer_join(endpoint_a, req_a, true, move |_req| async move {
                let _ = a_entered_tx.send(());
                let _ = a_gate_rx.await;
                log_a.lock().expect("iam log").push("iam-a");
                Ok(())
            })
            .await
        });
        a_entered_rx.await.expect("join A reached its IAM step");

        // Join B (newer, T2) arrives while A is gated mid-IAM. The lifecycle
        // guard must hold it at the door.
        let log_b = iam_log.clone();
        let endpoint_b = "https://local.example:9000".to_string();
        let req_b = join_req(now, "secret-b");
        let join_b = tokio::spawn(async move {
            admit_peer_join(endpoint_b, req_b, true, move |_req| async move {
                log_b.lock().expect("iam log").push("iam-b");
                Ok(())
            })
            .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            iam_log.lock().expect("iam log").is_empty(),
            "join B ran its IAM step while join A was still mid-admission: {:?}",
            iam_log.lock().expect("iam log")
        );

        a_gate_tx.send(()).expect("release join A");
        let outcome_a = join_a.await.expect("join A task").expect("join A admission");
        let outcome_b = join_b.await.expect("join B task").expect("join B admission");
        assert!(matches!(outcome_a, PeerJoinOutcome::Applied(..)), "join A must commit first");
        assert!(
            matches!(outcome_b, PeerJoinOutcome::Applied(..)),
            "the newer join B must still apply after A"
        );
        assert_eq!(
            *iam_log.lock().expect("iam log"),
            vec!["iam-a", "iam-b"],
            "IAM writes must land in admission order, ending on the committed join's secret"
        );
        assert_eq!(
            load_site_replication_state().await.expect("reload").updated_at,
            Some(now),
            "the persisted state must end on join B, matching the last IAM write"
        );
    }

    /// Review follow-up on P1-15 PR2 (overtrue, round 2): the same
    /// interleaving driven by two SEPARATE NODES, which the process-local
    /// lifecycle guard cannot reach. Both admissions run
    /// `admit_peer_join_across_nodes` — the production path minus the
    /// process-local guard, exactly what a second node executes — so only
    /// the distributed join-admission lock keeps join B out while join A is
    /// gated mid-IAM. Remove that lock and B's IAM write lands during A's
    /// admission: the assertion on the empty IAM log turns red.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn durable_iam_state_test_peer_join_admission_serializes_across_separate_nodes() {
        publish_ready_iam_context().await;

        let now = OffsetDateTime::now_utc().replace_nanosecond(0).expect("truncate nanos");
        let local = PeerInfo {
            deployment_id: "site-local".to_string(),
            ..peer("site-local", "https://local.example:9000")
        };
        let remote = PeerInfo {
            deployment_id: "site-remote".to_string(),
            ..peer("site-remote", "https://remote.example:9000")
        };
        let seed = SiteReplicationState {
            peers: BTreeMap::from([
                (local.deployment_id.clone(), local.clone()),
                (remote.deployment_id.clone(), remote.clone()),
            ]),
            updated_at: Some(now - Duration::from_secs(60)),
            ..Default::default()
        };
        save_site_replication_state(&seed).await.expect("seed state");

        let join_peers = BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]);
        let join_req = |updated_at: OffsetDateTime, secret: &str| SRPeerJoinReq {
            svc_acct_access_key: "svc-join".to_string(),
            svc_acct_secret_key: secret.to_string(),
            svc_acct_parent: "root".to_string(),
            peers: join_peers.clone(),
            updated_at: Some(updated_at),
        };

        let iam_log: Arc<StdMutex<Vec<&'static str>>> = Arc::new(StdMutex::new(Vec::new()));
        let (a_entered_tx, a_entered_rx) = tokio::sync::oneshot::channel();
        let (a_gate_tx, a_gate_rx) = tokio::sync::oneshot::channel::<()>();

        // Node A (older join, T1) pauses inside its IAM step while holding
        // only the distributed admission lock.
        let log_a = iam_log.clone();
        let req_a = join_req(now - Duration::from_secs(30), "secret-a");
        let join_a = tokio::spawn(async move {
            admit_peer_join_across_nodes("https://local.example:9000".to_string(), req_a, true, move |_req| async move {
                let _ = a_entered_tx.send(());
                let _ = a_gate_rx.await;
                log_a.lock().expect("iam log").push("iam-a");
                Ok(())
            })
            .await
        });
        a_entered_rx.await.expect("node A reached its IAM step");

        // Node B (newer join, T2) arrives on "another node": no process-local
        // guard applies. The distributed admission lock must hold it.
        let log_b = iam_log.clone();
        let req_b = join_req(now, "secret-b");
        let join_b = tokio::spawn(async move {
            admit_peer_join_across_nodes("https://local.example:9000".to_string(), req_b, true, move |_req| async move {
                log_b.lock().expect("iam log").push("iam-b");
                Ok(())
            })
            .await
        });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(
            iam_log.lock().expect("iam log").is_empty(),
            "node B ran its IAM step while node A was still mid-admission: {:?}",
            iam_log.lock().expect("iam log")
        );

        a_gate_tx.send(()).expect("release node A");
        let outcome_a = join_a.await.expect("node A task").expect("node A admission");
        let outcome_b = join_b.await.expect("node B task").expect("node B admission");
        assert!(matches!(outcome_a, PeerJoinOutcome::Applied(..)), "node A must commit first");
        assert!(
            matches!(outcome_b, PeerJoinOutcome::Applied(..)),
            "the newer join B must still apply after A"
        );
        assert_eq!(
            *iam_log.lock().expect("iam log"),
            vec!["iam-a", "iam-b"],
            "IAM writes must land in admission order, ending on the committed join's secret"
        );
        assert_eq!(
            load_site_replication_state().await.expect("reload").updated_at,
            Some(now),
            "the persisted state must end on join B, matching the last IAM write"
        );
    }

    /// P1-15 PR2: the three-way contract of `finalize_pending_rotation_if_complete`
    /// — no pending means "already finalized" (true, nothing written), a
    /// different or incomplete rotation is left alone (false), and a fully
    /// acked rotation is cleared in the same transaction that reports true.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial]
    async fn durable_iam_state_test_finalize_pending_rotation_three_way_contract() {
        publish_ready_iam_context().await;

        let local_peer = PeerInfo {
            deployment_id: "site-local".to_string(),
            ..peer("site-local", "https://local.example:9000")
        };
        let remote_peer = PeerInfo {
            deployment_id: "site-remote".to_string(),
            ..peer("site-remote", "https://remote.example:9000")
        };
        let seed = SiteReplicationState {
            peers: BTreeMap::from([
                (local_peer.deployment_id.clone(), local_peer.clone()),
                (remote_peer.deployment_id.clone(), remote_peer.clone()),
            ]),
            pending_rotation: Some(PendingRotation {
                id: "rot-final".to_string(),
                access_key: "svc-account".to_string(),
                peers: BTreeMap::from([
                    (local_peer.deployment_id.clone(), local_peer.clone()),
                    (remote_peer.deployment_id.clone(), remote_peer.clone()),
                ]),
                ..Default::default()
            }),
            ..Default::default()
        };
        save_site_replication_state(&seed).await.expect("seed state");

        assert!(
            !finalize_pending_rotation_if_complete("other-rotation", &local_peer)
                .await
                .expect("mismatched id"),
            "a different rotation id must not finalize"
        );
        assert!(
            !finalize_pending_rotation_if_complete("rot-final", &local_peer)
                .await
                .expect("incomplete acks"),
            "an un-acked remote peer must block finalization"
        );
        assert!(
            load_site_replication_state()
                .await
                .expect("reload")
                .pending_rotation
                .is_some(),
            "the pending rotation must survive both refusals"
        );

        mark_pending_rotation_peer_acked("rot-final", &remote_peer.deployment_id)
            .await
            .expect("ack remote");
        assert!(
            finalize_pending_rotation_if_complete("rot-final", &local_peer)
                .await
                .expect("finalize"),
            "a fully acked rotation must finalize"
        );
        assert!(
            load_site_replication_state()
                .await
                .expect("reload")
                .pending_rotation
                .is_none(),
            "finalization must clear the pending rotation"
        );
        assert!(
            finalize_pending_rotation_if_complete("rot-final", &local_peer)
                .await
                .expect("idempotent"),
            "no pending rotation means already finalized"
        );
    }

    /// P1-15 review follow-up: isolates the DISTRIBUTED guard, which is now
    /// the whole boundary. Two "nodes" run the production transaction
    /// concurrently; only the state-object write lock keeps their
    /// read-modify-write sequences apart — drop it and this test loses an
    /// update.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn durable_iam_state_test_state_object_lock_serializes_writers_from_separate_nodes() {
        publish_ready_iam_context().await;

        let seed = SiteReplicationState {
            pending_rotation: Some(PendingRotation {
                id: "rot-nodes".to_string(),
                access_key: "svc-account".to_string(),
                ..Default::default()
            }),
            ..Default::default()
        };
        save_site_replication_state(&seed).await.expect("seed state");

        // Each "node" runs the production transaction; the distributed
        // state-object lock is the only thing keeping them apart.
        fn node_local_update(candidate: String) -> impl std::future::Future<Output = S3Result<()>> {
            update_site_replication_state(move |state| {
                if let Some(pending) = state.pending_rotation.as_mut() {
                    pending.secret_candidates.push(candidate);
                }
                Ok(())
            })
        }

        const ROUNDS: usize = 8;
        for round in 0..ROUNDS {
            let node_a = tokio::spawn(node_local_update(format!("node-a-{round}")));
            let node_b = tokio::spawn(node_local_update(format!("node-b-{round}")));
            node_a.await.expect("node a task").expect("node a update");
            node_b.await.expect("node b task").expect("node b update");
        }

        let final_state = load_site_replication_state().await.expect("reload");
        let pending = final_state.pending_rotation.expect("pending rotation survives");
        for round in 0..ROUNDS {
            for node in ["node-a", "node-b"] {
                assert!(
                    pending.secret_candidates.contains(&format!("{node}-{round}")),
                    "{node} update {round} was lost across nodes; candidates: {:?}",
                    pending.secret_candidates
                );
            }
        }
    }

    /// P1-15 review follow-up: the sending side of the peer-edit ordering
    /// fence, driven by two separate nodes. The generation is unique only
    /// because it is allocated inside the state transaction, under the
    /// distributed state-object lock. Two nodes sharing a generation would
    /// leave the receiver unable to tell which edit is newer.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn durable_iam_state_test_peer_edit_generations_are_unique_across_nodes() {
        publish_ready_iam_context().await;
        // A configured site: `persist_site_replication_state_no_lock` clears
        // the object once a site drops below two peers, and a cleared object
        // would reset the counter between allocations.
        let seed = SiteReplicationState {
            peers: ["site-a", "site-b"]
                .into_iter()
                .map(|name| (name.to_string(), peer(name, &format!("https://{name}.example:9000"))))
                .collect(),
            ..Default::default()
        };
        save_site_replication_state(&seed).await.expect("seed state");

        fn node_local_allocate() -> impl std::future::Future<Output = S3Result<u64>> {
            update_site_replication_state(|state| Ok(next_peer_edit_generation(state)))
        }

        const ROUNDS: usize = 8;
        let mut generations = Vec::new();
        for _ in 0..ROUNDS {
            let node_a = tokio::spawn(node_local_allocate());
            let node_b = tokio::spawn(node_local_allocate());
            generations.push(node_a.await.expect("node a task").expect("node a allocation"));
            generations.push(node_b.await.expect("node b task").expect("node b allocation"));
        }

        let unique: BTreeSet<u64> = generations.iter().copied().collect();
        assert_eq!(
            unique.len(),
            generations.len(),
            "two nodes took the same edit generation, so their deliveries cannot be ordered: {generations:?}"
        );
        // The hybrid clock allocates `max(wall nanos, previous + 1)` — the
        // persisted counter is the largest allocation, and the `+ 1` half
        // keeps allocations distinct even inside one clock tick.
        assert_eq!(
            Some(&load_site_replication_state().await.expect("reload").edit_generation),
            unique.last(),
            "the persisted counter must be the largest allocation handed out"
        );
    }

    /// The unilateral-removal rejoin, end to end across the state object's
    /// real lifecycle: dropping below two peers clears the object (the
    /// counter dies with it), and the recreated object's first allocation —
    /// raced by two nodes — must clear the previous lifetime's values via
    /// the wall-clock floor, so a receiver still holding the old mark
    /// accepts the restarted counter instead of fencing it.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn durable_iam_state_test_recreated_state_object_allocates_over_the_previous_lifetimes_mark() {
        publish_ready_iam_context().await;
        let seed = || SiteReplicationState {
            peers: ["site-a", "site-b"]
                .into_iter()
                .map(|name| (name.to_string(), peer(name, &format!("https://{name}.example:9000"))))
                .collect(),
            ..Default::default()
        };

        save_site_replication_state(&seed()).await.expect("seed state");
        let straggler = update_site_replication_state(|state| Ok(next_peer_edit_generation(state)))
            .await
            .expect("first-life allocation");
        let last_applied = update_site_replication_state(|state| Ok(next_peer_edit_generation(state)))
            .await
            .expect("first-life allocation");
        // A receiver that never dropped this site from its peer map holds
        // this mark across the removal.
        let mut receiver = SiteReplicationState::default();
        record_applied_peer_edit_generation(&mut receiver, "origin-site", last_applied);

        // Unilateral removal: the site drops below two peers, which clears
        // its state object and the counter with it.
        let mut departed = seed();
        departed.peers.remove("site-b");
        save_site_replication_state(&departed).await.expect("clear state");
        assert_eq!(
            load_site_replication_state().await.expect("reload").edit_generation,
            0,
            "clearing the state object must take the counter with it"
        );

        // Rejoin recreates the state object; two nodes race the first
        // allocation of the new life.
        save_site_replication_state(&seed()).await.expect("recreate state");
        let node_a = tokio::spawn(update_site_replication_state(|state| Ok(next_peer_edit_generation(state))));
        let node_b = tokio::spawn(update_site_replication_state(|state| Ok(next_peer_edit_generation(state))));
        let generation_a = node_a.await.expect("node a task").expect("node a allocation");
        let generation_b = node_b.await.expect("node b task").expect("node b allocation");
        assert_ne!(generation_a, generation_b, "racing allocations must stay distinct");

        // The receiver's stale mark must not fence the restarted counter…
        let restarted = generation_a.min(generation_b);
        assert!(
            !peer_edit_delivery_is_stale(&receiver, "origin-site", restarted),
            "the recreated life's first allocation ({restarted}) must clear the previous life's mark ({last_applied})"
        );
        record_applied_peer_edit_generation(&mut receiver, "origin-site", restarted);
        // …while the cleared life's in-flight leftovers stay fenced.
        assert!(
            peer_edit_delivery_is_stale(&receiver, "origin-site", straggler),
            "a pre-removal in-flight delivery ({straggler}) must stay fenced after the rejoin"
        );
    }

    /// P1-15 (rustfs/backlog#1675 B2): every state RMW — including the
    /// retry-event writers that hang off the hook broadcast paths — now runs
    /// through `update_site_replication_state`, which holds the process
    /// mutex plus the distributed state-object write lock for the whole
    /// load -> mutate -> persist. Before the fix the retry writers took no
    /// lock at all: this concurrent mix deterministically lost one side
    /// (the red-light commit pinned the exact interleaving).
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn durable_iam_state_test_retry_event_persist_must_not_wipe_concurrent_locked_rmw() {
        publish_ready_iam_context().await;

        const ROUNDS: usize = 8;
        let seed = SiteReplicationState {
            pending_rotation: Some(PendingRotation {
                id: "rot-1".to_string(),
                access_key: "svc-account".to_string(),
                ..Default::default()
            }),
            // Retry events are only recorded for current peers; seed them so
            // the concurrency assertion below exercises the persist path.
            peers: (0..ROUNDS)
                .map(|round| {
                    let deployment_id = format!("peer-{round}-deployment");
                    (
                        deployment_id.clone(),
                        PeerInfo {
                            endpoint: format!("https://peer-{round}.example:9000"),
                            deployment_id,
                            ..Default::default()
                        },
                    )
                })
                .collect(),
            ..Default::default()
        };
        save_site_replication_state(&seed).await.expect("seed state");
        for round in 0..ROUNDS {
            let peer = PeerInfo {
                endpoint: format!("https://peer-{round}.example:9000"),
                deployment_id: format!("peer-{round}-deployment"),
                ..Default::default()
            };
            let enqueue = tokio::spawn(async move {
                let error = S3Error::with_message(S3ErrorCode::InternalError, "peer offline".to_string());
                enqueue_site_replication_retry_event(&peer, "bucket-meta", &error).await;
            });
            let ack_id = format!("ack-{round}-deployment");
            let ack = tokio::spawn(async move {
                mark_pending_rotation_peer_acked("rot-1", &ack_id)
                    .await
                    .expect("locked writer must succeed");
            });
            enqueue.await.expect("enqueue task");
            ack.await.expect("ack task");
        }

        let final_state = load_site_replication_state().await.expect("reload final state");
        assert_eq!(
            final_state.retry_queue.len(),
            ROUNDS,
            "every concurrently-enqueued retry event must survive"
        );
        let acked = &final_state
            .pending_rotation
            .as_ref()
            .expect("pending rotation must survive")
            .acked_deployment_ids;
        for round in 0..ROUNDS {
            assert!(
                acked.contains(&format!("ack-{round}-deployment")),
                "rotation ack {round} must survive the concurrent retry-event writers; acked: {acked:?}"
            );
        }
    }

    /// backlog#2292: the receiver persists the SOURCE `updated_at` of an
    /// applied bucket config and judges the next item's source time against
    /// it. Stamping the local apply time instead rejected a source edit that
    /// was newer than the applied one but delivered after the local stamp
    /// (two quick source edits under delivery delay; a peer clock ahead of
    /// ours) and acknowledged it with 200.
    #[test]
    fn test_bucket_meta_staleness_is_judged_against_the_applied_source_timestamp() {
        let apply_wall_clock = OffsetDateTime::now_utc();
        let source_edit_t1 = apply_wall_clock - time::Duration::seconds(30);
        let source_edit_t2 = source_edit_t1 + time::Duration::seconds(2);
        let source_edit_t0 = source_edit_t1 - time::Duration::seconds(2);
        assert!(
            source_edit_t2 < apply_wall_clock,
            "T2 is newer at the source yet older than the local apply clock"
        );

        // Edit T1 arrives first and is applied the way apply_bucket_meta_item
        // persists a replicated config: stamped with its source time.
        let mut meta = crate::admin::storage_api::bucket::metadata::BucketMetadata::new("photos");
        meta.update_config_at(
            BUCKET_POLICY_CONFIG,
            br#"{"Version":"2012-10-17","Statement":[]}"#.to_vec(),
            source_edit_t1,
        )
        .expect("apply edit T1");
        let local_updated_at = bucket_meta_local_updated_at(&meta, BUCKET_POLICY_CONFIG);
        assert_eq!(
            local_updated_at, source_edit_t1,
            "the stored stamp is the source time, not the apply clock"
        );

        // Edit T2 is newer at the source but delivered late: it must apply.
        assert!(
            !is_stale_update(local_updated_at, Some(source_edit_t2)),
            "edit T2 ({source_edit_t2}) is newer than applied edit T1 ({source_edit_t1}) but is rejected against local stamp {local_updated_at}"
        );
        // Edit T0 predates the applied edit: it stays rejected.
        assert!(
            is_stale_update(local_updated_at, Some(source_edit_t0)),
            "edit T0 ({source_edit_t0}) is older than applied edit T1 ({source_edit_t1}) and must be rejected"
        );
        // An item without a source time is never judged stale (unchanged).
        assert!(!is_stale_update(local_updated_at, None));
    }

    /// backlog#2292: the replicated-config write in `apply_bucket_meta_item`
    /// must go through the source-stamped entries; a plain
    /// `update_if_incarnation` there would reintroduce local stamping.
    #[test]
    fn test_apply_bucket_meta_item_writes_through_the_source_stamped_entries() {
        let source = include_str!("site_replication.rs");
        let apply = source
            .split("async fn apply_bucket_meta_item")
            .nth(1)
            .and_then(|rest| rest.split("fn group_info_requires_upsert").next())
            .expect("apply_bucket_meta_item source");
        assert!(
            apply.contains("update_quota_if_incarnation_at("),
            "durable quota must carry the source stamp"
        );
        assert!(apply.contains("update_if_incarnation_at("), "bucket configs must carry the source stamp");
        assert!(
            apply.contains("delete_if_incarnation_at("),
            "bucket config deletes must carry the source stamp too, or a newer re-create is judged stale"
        );
        assert!(
            !apply.contains("metadata_sys::update_if_incarnation(&item.bucket"),
            "no replicated config write may bypass the source stamp"
        );
    }

    /// backlog#2367 A-4: `remove --all` notified "the peer" at the site's own
    /// registered endpoint. The tick-driven local peer carries the node's
    /// listen address, so an endpoint-only self check let the loop dial the
    /// site itself and report `Partial: failed to notify 1 peer(s)`.
    #[test]
    fn pending_notifications_skip_the_local_site_by_deployment_id() {
        let local_registered = PeerInfo {
            deployment_id: "site-b".to_string(),
            ..peer("site-b", "http://site-b.example.com:9000")
        };
        let remote = PeerInfo {
            deployment_id: "site-a".to_string(),
            ..peer("site-a", "http://site-a.example.com:9000")
        };
        let acked = PeerInfo {
            deployment_id: "site-c".to_string(),
            ..peer("site-c", "http://site-c.example.com:9000")
        };
        let peers = BTreeMap::from([
            (local_registered.deployment_id.clone(), local_registered.clone()),
            (remote.deployment_id.clone(), remote),
            (acked.deployment_id.clone(), acked.clone()),
        ]);
        let acked_ids = BTreeSet::from([acked.deployment_id]);

        // The tick resolves the local peer from its own listen address.
        let local_from_tick = PeerInfo {
            deployment_id: "site-b".to_string(),
            ..peer("site-b", "http://127.0.0.1:9000")
        };
        let to_notify: Vec<&str> = pending_peers_awaiting_notification(&peers, &local_from_tick, &acked_ids)
            .iter()
            .map(|peer| peer.deployment_id.as_str())
            .collect();
        assert_eq!(to_notify, vec!["site-a"], "the local site and the acked peer are never dialed");

        // Identity stays consistent with what finalization waits for.
        assert_eq!(
            pending_remote_peer_ids(&peers, &local_from_tick),
            BTreeSet::from(["site-a".to_string(), "site-c".to_string()])
        );

        // A handler-resolved local peer (registered endpoint) agrees.
        let to_notify: Vec<&str> = pending_peers_awaiting_notification(&peers, &local_registered, &acked_ids)
            .iter()
            .map(|peer| peer.deployment_id.as_str())
            .collect();
        assert_eq!(to_notify, vec!["site-a"]);
    }
}
