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

mod console_sessions;
mod policy_binding;
mod policy_edit;
mod service_edit;
mod user_edit;
pub use policy_binding::{
    BindingChange, BindingTarget, PolicyBindingRecord, PreparedBindingChange, PreparedUserPolicyReplacement,
};
pub use policy_edit::{PolicyChange, PreparedPolicyChange};
pub use service_edit::{ImportedServiceAccount, LockedServiceAccount, PreparedServiceAccount, ServiceAccountVersion};
pub use user_edit::{PreparedUserAccess, PreparedUserChange, PreparedUserCreation, UserAccessRecord, UserChange};

use crate::error::Error as IamError;
use crate::error::is_err_no_such_account;
use crate::error::is_err_no_such_temp_account;
use crate::error::is_err_undecodable;
use crate::error::{Error, Result};
use crate::federation::OIDC_VIRTUAL_PARENT_CLAIM;
use crate::manager::extract_jwt_claims;
use crate::manager::get_default_policies;
use crate::manager::{IamCache, IamSyncMetricsSnapshot, UserPolicySnapshot};
use crate::store::MappedPolicy;
use crate::store::Store;
use crate::store::UserType;
use crate::store::{DeletedRecord, GroupChange, GroupInfo};
use crate::utils::{extract_claims, extract_claims_allow_expired, extract_claims_allow_missing_exp};
use crate::{
    notify_iam_delete_policy, notify_iam_delete_user, notify_iam_load_group, notify_iam_load_policy,
    notify_iam_load_policy_mapping, notify_iam_load_service_account, notify_iam_load_user,
};
use futures::future::BoxFuture;
use rustfs_credentials::{Credentials, EMBEDDED_POLICY_TYPE, INHERITED_POLICY_TYPE};
use rustfs_madmin::AddOrUpdateUserReq;
use rustfs_madmin::GroupDesc;
use rustfs_policy::arn::ARN;
use rustfs_policy::auth::{
    ACCOUNT_ON, UserIdentity, contains_reserved_chars, create_new_credentials_with_metadata, generate_credentials,
    is_access_key_valid, is_secret_key_valid,
};
use rustfs_policy::policy::Args;
use rustfs_policy::policy::opa;
use rustfs_policy::policy::{
    Policy, PolicyDoc, iam_policy_claim_name_sa, policy_needs_existing_object_tag_for_args,
    policy_needs_multipart_sse_conditions_for_args,
};
use serde_json::Value;
use std::borrow::Cow;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::OnceLock;
use subtle::ConstantTimeEq;
use time::OffsetDateTime;
use tracing::{error, info, warn};

#[cfg(not(test))]
const STS_INVALIDATION_RETRY_INITIAL_DELAY: std::time::Duration = std::time::Duration::from_secs(1);
#[cfg(test)]
const STS_INVALIDATION_RETRY_INITIAL_DELAY: std::time::Duration = std::time::Duration::from_millis(1);
const STS_INVALIDATION_MAX_ATTEMPTS: usize = 3;
#[cfg(not(test))]
const STS_INVALIDATION_ATTEMPT_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
#[cfg(test)]
const STS_INVALIDATION_ATTEMPT_TIMEOUT: std::time::Duration = std::time::Duration::from_millis(20);

/// Concurrent STS deletions inside a single revocation batch.
const STS_REVOCATION_BATCH_CONCURRENCY: usize = 16;
/// Process-wide ceiling on in-flight STS deletions across all batches, so
/// concurrent revocations cannot exhaust the runtime the peer notifications
/// each deletion waits on.
const STS_REVOCATION_GLOBAL_LIMIT: usize = 64;
static STS_REVOCATION_PERMITS: std::sync::LazyLock<tokio::sync::Semaphore> =
    std::sync::LazyLock::new(|| tokio::sync::Semaphore::new(STS_REVOCATION_GLOBAL_LIMIT));

pub const MAX_SVCSESSION_POLICY_SIZE: usize = 4096;
pub const SITE_REPLICATOR_SERVICE_ACCOUNT: &str = "site-replicator-0";

pub const STATUS_ENABLED: &str = "enabled";
pub const STATUS_DISABLED: &str = "disabled";

pub const POLICYNAME: &str = "policy";
/// Signed subset of the OIDC policy selection granted independently of IAM mappings.
pub const OIDC_EXPLICIT_POLICIES_CLAIM: &str = "x-rustfs-internal-oidc-explicit-policies";
pub const PLUGIN_ATTEMPT_CREDENTIAL_CLAIM: &str = "rustfs:plugin-attempt-v1";
/// The issuer binds a new attempt to an immutable delegation. This is not a grant.
pub const PLUGIN_ATTEMPT_DELEGATION_CLAIM: &str = "rustfs:plugin-delegation-v1";
pub const SESSION_POLICY_NAME: &str = "sessionPolicy";
pub const SESSION_POLICY_NAME_EXTRACTED: &str = "sessionPolicy-extracted";
const VERIFIED_FEDERATED_POLICY_CLAIM: &str = "x-rustfs-internal-federated-policy";
pub const FEDERATED_POLICY_BOUNDARY_CLAIM: &str = "x-rustfs-internal-federated-boundary";
pub(crate) const SITE_REPLICATOR_CLAIM: &str = "site-replicator";

#[derive(Clone)]
enum PolicyPluginState {
    Disabled,
    Initializing,
    Ready(opa::AuthZPlugin),
    Failed,
}

impl PolicyPluginState {
    fn prepared_iam_auth(&self) -> Option<PreparedIamAuth> {
        match self {
            Self::Ready(_) => Some(PreparedIamAuth {
                needs_existing_object_tag: true,
                mode: PreparedIamMode::Opa,
            }),
            Self::Initializing | Self::Failed => Some(PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::Deny,
            }),
            Self::Disabled => None,
        }
    }
}

async fn resolve_policy_plugin_state() -> PolicyPluginState {
    match opa::lookup_config().await {
        Ok(conf) if conf.enable() => {
            info!("OPA plugin enabled");
            PolicyPluginState::Ready(opa::AuthZPlugin::new(conf))
        }
        Ok(_) => PolicyPluginState::Failed,
        Err(e) => {
            error!(
                component = "iam",
                subsystem = "policy_plugin",
                result = "configuration_load_failed",
                error_kind = e.kind(),
                "OPA plugin configuration load failed"
            );
            PolicyPluginState::Failed
        }
    }
}

static POLICY_PLUGIN_STATE: OnceLock<arc_swap::ArcSwap<PolicyPluginState>> = OnceLock::new();

fn get_policy_plugin_state() -> &'static arc_swap::ArcSwap<PolicyPluginState> {
    POLICY_PLUGIN_STATE.get_or_init(|| {
        let configured = opa::is_configured();
        let initial = if configured {
            PolicyPluginState::Initializing
        } else {
            PolicyPluginState::Disabled
        };
        let state = arc_swap::ArcSwap::from_pointee(initial);
        if configured {
            tokio::spawn(async move {
                let next_state = resolve_policy_plugin_state().await;
                get_policy_plugin_state().store(Arc::new(next_state));
            });
        }
        state
    })
}

#[cfg(any(test, feature = "test-util"))]
pub struct PolicyPluginStateGuard {
    previous: Arc<PolicyPluginState>,
}

#[cfg(any(test, feature = "test-util"))]
impl Drop for PolicyPluginStateGuard {
    fn drop(&mut self) {
        get_policy_plugin_state().store(Arc::clone(&self.previous));
    }
}

pub type SecretKeyRotationResult = Result<(OffsetDateTime, rustfs_madmin::AccountStatus, usize)>;
pub type ServiceAccountWithClaimsResult = Result<(Credentials, OffsetDateTime, HashMap<String, Value>)>;

/// Display metadata for a service account, without credentials, groups or arbitrary claims.
/// `enabled` is the configured switch. An expired account remains administratively visible.
pub struct ServiceAccountSummary {
    pub access_key: String,
    pub parent_user: String,
    pub enabled: bool,
    pub implied_policy: bool,
    pub expiration: Option<OffsetDateTime>,
    pub name: Option<String>,
    pub description: Option<String>,
}

impl ServiceAccountSummary {
    fn project(key: &str, account: &Credentials, claims: &HashMap<String, Value>) -> Result<Self> {
        if key.is_empty()
            || account.access_key != key
            || account.parent_user.is_empty()
            || account.parent_user == key
            || claims.get("parent").and_then(Value::as_str) != Some(account.parent_user.as_str())
        {
            return Err(IamError::IAMActionNotAllowed);
        }
        let implied_policy = match claims
            .get(rustfs_credentials::IAM_POLICY_CLAIM_NAME_SA)
            .and_then(Value::as_str)
        {
            Some(INHERITED_POLICY_TYPE) if !claims_have_session_policy(claims) => true,
            Some(EMBEDDED_POLICY_TYPE)
                if claims
                    .get(SESSION_POLICY_NAME)
                    .and_then(Value::as_str)
                    .is_some_and(|s| !s.is_empty()) =>
            {
                false
            }
            _ => return Err(IamError::InvalidArgument),
        };
        Ok(Self {
            access_key: key.to_owned(),
            parent_user: account.parent_user.clone(),
            enabled: crate::manager::account_status_flag(&account.status) == ACCOUNT_ON,
            implied_policy,
            expiration: account.expiration,
            name: account.name.clone(),
            description: account.description.clone(),
        })
    }
}

#[derive(Clone)]
pub struct IamSys<T> {
    store: Arc<IamCache<T>>,
    roles_map: HashMap<ARN, String>,
}

/// An empty group whose storage generation matched under the group transaction
/// and object locks. Dropping it before commit leaves the group unchanged.
#[must_use]
pub struct GroupDeletion<'a, T> {
    iam: &'a IamSys<T>,
    group: &'a str,
    edit: Box<dyn crate::store::GroupEdit>,
}

impl<T: Store> GroupDeletion<'_, T> {
    /// Remove the checked group and its mapping, publishing the result before
    /// releasing its locks.
    ///
    /// # Errors
    /// Returns the underlying persistence error if either removal fails.
    pub async fn commit(self) -> Result<()> {
        self.iam.store.delete_group_and_publish(self.group, &*self.edit).await?;
        self.iam.notify_for_group(self.group).await;
        Ok(())
    }
}

/// The two stamps are captured under the same parent lock. Site peers share
/// the parent write timestamp, while each store owns its own STS generation.
pub struct StsPublication {
    pub updated_at: OffsetDateTime,
    pub parent_updated_at: Option<OffsetDateTime>,
}

enum SessionParent {
    Authenticated(String),
    Replicated(OffsetDateTime),
}

struct ResourcePolicyAuth {
    identity_policy: Policy,
    owner: bool,
    /// Unbounded root only: may bypass an explicit bucket-policy Deny for the bucket policy APIs,
    /// matching `decision.rs` `has_root_access` / `acts_for_root`.
    owner_can_bypass_policy_deny: bool,
    direct_owner: bool,
    parent_account: Option<String>,
    resource_deny_parent: Option<String>,
    resource_allow_parent: Option<String>,
    boundaries: Vec<Policy>,
    groups: Option<Vec<String>>,
}

/// Resource-policy identity preparation reused across multiple bucket checks in one request.
pub struct PreparedResourcePolicyAuth {
    auth: ResourcePolicyAuth,
    resolve_identity: bool,
}

impl PreparedResourcePolicyAuth {
    /// Direct root requests still evaluate bucket policies locally when OPA is enabled.
    pub fn requires_policy_plugin(&self) -> bool {
        !self.resolve_identity && !self.auth.direct_owner
    }
}

fn checked_resource_claim_policy_names(claims: &HashMap<String, Value>) -> Result<Vec<String>> {
    let Some(value) = claims.get(POLICYNAME) else {
        return Ok(Vec::new());
    };
    let value = value.as_str().ok_or(IamError::InvalidArgument)?;
    if value.trim().is_empty() {
        return Ok(Vec::new());
    }
    value
        .split(',')
        .map(str::trim)
        .map(|name| {
            if is_safe_claim_policy_name(name) {
                Ok(name.to_owned())
            } else {
                Err(IamError::InvalidArgument)
            }
        })
        .collect()
}

fn checked_resource_session_policy(claims: &HashMap<String, Value>) -> Result<Option<Policy>> {
    let encoded = claims
        .get(SESSION_POLICY_NAME)
        .map(|value| {
            value
                .as_str()
                .ok_or(IamError::InvalidArgument)
                .and_then(decode_session_policy)
        })
        .transpose()?;
    let extracted = claims
        .get(SESSION_POLICY_NAME_EXTRACTED)
        .map(|value| {
            let text = value.as_str().ok_or(IamError::InvalidArgument)?;
            if text.len() > MAX_SVCSESSION_POLICY_SIZE {
                return Err(IamError::PolicyTooLarge);
            }
            let policy = Policy::from_stored_json(text.as_bytes())?;
            policy.validate()?;
            if policy.version.is_empty() {
                return Err(IamError::InvalidArgument);
            }
            Ok(policy)
        })
        .transpose()?;
    if let (Some(encoded), Some(extracted)) = (&encoded, &extracted)
        && serde_json::to_value(encoded)? != serde_json::to_value(extracted)?
    {
        return Err(IamError::InvalidArgument);
    }
    Ok(encoded.or(extracted))
}

#[derive(Clone)]
enum PreparedSessionPolicy {
    None,
    DenyAll,
    Policy(Policy),
}

#[derive(Clone, Copy)]
enum PreparedServicePolicyMode {
    Inherited,
    SessionBound,
}

tokio::task_local! {
    static BUCKET_TAG_DELETION: ();
    static SCOPED_ROOT_CREDENTIALS: Option<Credentials>;
}

/// Scope authorization to the server's DeleteBucketTagging operation. The IAM action is shared
/// with PutBucketTagging, so policy arguments and client headers cannot identify this repair path.
pub async fn with_bucket_tag_deletion<F: std::future::Future>(operation: F) -> F::Output {
    BUCKET_TAG_DELETION.scope((), operation).await
}

/// Scope IAM root-credential lookup for the duration of `operation` to the
/// caller's request-scoped server context rather than the process-ambient root
/// credentials (rustfs/backlog#1469).
pub async fn with_scoped_root_credentials<F: std::future::Future>(
    root_credentials: Option<Credentials>,
    operation: F,
) -> F::Output {
    SCOPED_ROOT_CREDENTIALS.scope(root_credentials, operation).await
}

pub(crate) fn effective_root_credentials() -> Option<Credentials> {
    SCOPED_ROOT_CREDENTIALS
        .try_with(Clone::clone)
        .unwrap_or_else(|_| crate::root_credentials::credentials())
}

#[derive(Clone)]
enum PreparedIamMode {
    TerminalDeny,
    PluginAttemptSts {
        is_owner: bool,
        combined_policy: Policy,
        session_policy: PreparedSessionPolicy,
    },
    Opa,
    Owner,
    Deny,
    Regular {
        combined_policy: Policy,
    },
    Sts {
        is_owner: bool,
        combined_policy: Policy,
        session_policy: PreparedSessionPolicy,
    },
    ServiceAccount {
        is_owner: bool,
        bypass_parent_policy: bool,
        parent_user: String,
        combined_policy: Policy,
        federated_boundary: Option<Policy>,
        mode: PreparedServicePolicyMode,
        session_policy: PreparedSessionPolicy,
    },
}

#[derive(Clone)]
pub struct PreparedIamAuth {
    pub needs_existing_object_tag: bool,
    mode: PreparedIamMode,
}

impl PreparedIamAuth {
    pub fn uses_opa(&self) -> bool {
        matches!(self.mode, PreparedIamMode::Opa)
    }

    /// The effective identity decision, including session and federated intersections.
    /// None means request-dependent conditions can still change it.
    pub async fn probe_decision(&self, args: &Args<'_>) -> Option<bool> {
        use rustfs_policy::policy::probe::policy_probe_decision;
        fn intersection(left: Option<bool>, right: Option<bool>) -> Option<bool> {
            if left == Some(false) || right == Some(false) {
                Some(false)
            } else if left == Some(true) && right == Some(true) {
                Some(true)
            } else {
                None
            }
        }
        async fn session_decision(policy: &PreparedSessionPolicy, args: &Args<'_>) -> Option<bool> {
            match policy {
                PreparedSessionPolicy::None => Some(true),
                PreparedSessionPolicy::DenyAll => Some(false),
                PreparedSessionPolicy::Policy(policy) => {
                    let mut args = args.clone();
                    args.is_owner = false;
                    policy_probe_decision(policy, &args).await
                }
            }
        }
        match &self.mode {
            PreparedIamMode::Opa => None,
            PreparedIamMode::Owner => Some(true),
            PreparedIamMode::Deny | PreparedIamMode::TerminalDeny => Some(false),
            PreparedIamMode::Regular { combined_policy } => policy_probe_decision(combined_policy, args).await,
            PreparedIamMode::Sts {
                is_owner,
                combined_policy,
                session_policy,
            }
            | PreparedIamMode::PluginAttemptSts {
                is_owner,
                combined_policy,
                session_policy,
            } => {
                let parent = if *is_owner {
                    Some(true)
                } else {
                    policy_probe_decision(combined_policy, args).await
                };
                intersection(parent, session_decision(session_policy, args).await)
            }
            PreparedIamMode::ServiceAccount {
                combined_policy,
                federated_boundary,
                mode,
                session_policy,
                parent_user,
                is_owner,
                bypass_parent_policy,
            } => {
                let mut parent_args = args.clone();
                parent_args.account = parent_user;
                let parent = if *is_owner || *bypass_parent_policy {
                    Some(true)
                } else {
                    policy_probe_decision(combined_policy, &parent_args).await
                };
                let boundary = if let Some(policy) = federated_boundary {
                    let mut args = args.clone();
                    args.is_owner = false;
                    policy_probe_decision(policy, &args).await
                } else {
                    Some(true)
                };
                let combined = intersection(parent, boundary);
                if matches!(mode, PreparedServicePolicyMode::SessionBound) {
                    intersection(combined, session_decision(session_policy, args).await)
                } else {
                    combined
                }
            }
        }
    }

    /// These decisions deny every action without evaluating a policy statement.
    pub fn denies_all_without_policy_evaluation(&self) -> bool {
        matches!(self.mode, PreparedIamMode::Deny | PreparedIamMode::TerminalDeny)
    }

    /// Opaque providers decide exact queries through their existing authorization call.
    pub fn uses_policy_plugin(&self) -> bool {
        matches!(self.mode, PreparedIamMode::Opa)
    }

    /// Whether a relevant local policy still needs operation facts. An OPA provider has no
    /// local document to inspect; exact queries use its normal read-only evaluator instead.
    pub async fn has_unknown_probe_conditions(&self, args: &Args<'_>) -> bool {
        !self.uses_policy_plugin() && self.probe_decision(args).await.is_none()
    }

    /// Entry-point discoverability only; it does not authorize a resource or bypass a boundary.
    pub async fn action_potential(&self, args: &Args<'_>) -> bool {
        use rustfs_policy::policy::probe::policy_action_potential;
        async fn session_potential(session: &PreparedSessionPolicy, args: &Args<'_>) -> bool {
            match session {
                PreparedSessionPolicy::None => true,
                PreparedSessionPolicy::DenyAll => false,
                PreparedSessionPolicy::Policy(policy) => policy_action_potential(policy, args).await,
            }
        }
        match &self.mode {
            PreparedIamMode::Owner => true,
            PreparedIamMode::Opa => true,
            PreparedIamMode::Deny | PreparedIamMode::TerminalDeny => false,
            PreparedIamMode::Regular { combined_policy } => policy_action_potential(combined_policy, args).await,
            PreparedIamMode::Sts {
                is_owner,
                combined_policy,
                session_policy,
            }
            | PreparedIamMode::PluginAttemptSts {
                is_owner,
                combined_policy,
                session_policy,
            } => {
                (*is_owner || policy_action_potential(combined_policy, args).await)
                    && session_potential(session_policy, args).await
            }
            PreparedIamMode::ServiceAccount {
                is_owner,
                bypass_parent_policy,
                parent_user,
                combined_policy,
                federated_boundary,
                mode,
                session_policy,
            } => {
                let mut parent_args = args.clone();
                parent_args.account = parent_user;
                (*is_owner || *bypass_parent_policy || policy_action_potential(combined_policy, &parent_args).await)
                    && match federated_boundary {
                        Some(policy) => policy_action_potential(policy, args).await,
                        None => true,
                    }
                    && (!matches!(mode, PreparedServicePolicyMode::SessionBound) || session_potential(session_policy, args).await)
            }
        }
    }

    /// Whether ordinary S3 authorization may try a bucket policy after an implicit IAM denial.
    pub fn permits_bucket_policy_probe_fallback(&self) -> bool {
        !matches!(
            self.mode,
            PreparedIamMode::TerminalDeny | PreparedIamMode::PluginAttemptSts { .. } | PreparedIamMode::Opa
        )
    }

    /// Evaluate whether the already-prepared IAM context needs ExistingObjectTag
    /// conditions for the provided request args.
    pub async fn needs_existing_object_tag_for_args(&self, args: &Args<'_>) -> bool {
        match &self.mode {
            PreparedIamMode::Opa => true,
            PreparedIamMode::Owner | PreparedIamMode::Deny | PreparedIamMode::TerminalDeny => false,
            PreparedIamMode::Regular { combined_policy } => {
                policy_needs_existing_object_tag_for_args(combined_policy, args).await
            }
            PreparedIamMode::Sts {
                combined_policy,
                session_policy,
                ..
            }
            | PreparedIamMode::PluginAttemptSts {
                combined_policy,
                session_policy,
                ..
            } => {
                policy_needs_existing_object_tag_for_args(combined_policy, args).await
                    || prepared_session_policy_needs_existing_object_tag_for_args(session_policy, args).await
            }
            PreparedIamMode::ServiceAccount {
                combined_policy,
                federated_boundary,
                mode,
                session_policy,
                ..
            } => {
                policy_needs_existing_object_tag_for_args(combined_policy, args).await
                    || match federated_boundary {
                        Some(policy) => policy_needs_existing_object_tag_for_args(policy, args).await,
                        None => false,
                    }
                    || matches!(mode, PreparedServicePolicyMode::SessionBound)
                        && prepared_session_policy_needs_existing_object_tag_for_args(session_policy, args).await
            }
        }
    }

    /// Evaluate whether the already-prepared IAM context needs stored multipart
    /// SSE conditions for the provided request args.
    pub async fn needs_multipart_sse_conditions_for_args(&self, args: &Args<'_>) -> bool {
        match &self.mode {
            PreparedIamMode::Opa => true,
            PreparedIamMode::Owner | PreparedIamMode::Deny | PreparedIamMode::TerminalDeny => false,
            PreparedIamMode::Regular { combined_policy } => {
                policy_needs_multipart_sse_conditions_for_args(combined_policy, args).await
            }
            PreparedIamMode::Sts {
                combined_policy,
                session_policy,
                ..
            }
            | PreparedIamMode::PluginAttemptSts {
                combined_policy,
                session_policy,
                ..
            } => {
                policy_needs_multipart_sse_conditions_for_args(combined_policy, args).await
                    || prepared_session_policy_needs_multipart_sse_conditions_for_args(session_policy, args).await
            }
            PreparedIamMode::ServiceAccount {
                combined_policy,
                federated_boundary,
                mode,
                session_policy,
                ..
            } => {
                policy_needs_multipart_sse_conditions_for_args(combined_policy, args).await
                    || match federated_boundary {
                        Some(policy) => policy_needs_multipart_sse_conditions_for_args(policy, args).await,
                        None => false,
                    }
                    || matches!(mode, PreparedServicePolicyMode::SessionBound)
                        && prepared_session_policy_needs_multipart_sse_conditions_for_args(session_policy, args).await
            }
        }
    }

    /// Returns the resolved identity policy prepared for the current auth mode.
    ///
    /// This is intended for read-only views (for example `/accountinfo`) so
    /// callers can reuse the same policy resolution path as authorization.
    pub fn combined_policy_for_view(&self) -> Option<&Policy> {
        match &self.mode {
            PreparedIamMode::Regular { combined_policy } => Some(combined_policy),
            PreparedIamMode::Sts { combined_policy, .. } | PreparedIamMode::PluginAttemptSts { combined_policy, .. } => {
                Some(combined_policy)
            }
            PreparedIamMode::ServiceAccount { combined_policy, .. } => Some(combined_policy),
            PreparedIamMode::Opa | PreparedIamMode::Owner | PreparedIamMode::Deny | PreparedIamMode::TerminalDeny => None,
        }
    }
}

impl<T: Store> IamSys<T> {
    async fn active_plugin_attempt(&self, claims: &HashMap<String, Value>) -> bool {
        let Some(binding) = claims.get(PLUGIN_ATTEMPT_DELEGATION_CLAIM) else {
            // Previously issued, short-lived sessions have no delegation reference.
            // They remain subject to their original session and parent checks.
            return true;
        };
        let (Some(id), Some(parent)) = (binding.as_str(), claims.get("parent").and_then(Value::as_str)) else {
            return false;
        };
        let Ok(now) = u64::try_from(OffsetDateTime::now_utc().unix_timestamp()) else {
            return false;
        };
        crate::delegation::read_active(&self.store.api, parent, id, now).await.is_ok()
    }

    /// For the authenticated, explicitly configured broker handler only.
    pub fn read_active_plugin_delegation_for_broker<'a>(
        &'a self,
        id: &'a str,
        now: u64,
    ) -> BoxFuture<'a, std::result::Result<crate::delegation::Delegation, crate::delegation::DelegationError>> {
        Box::pin(async move { crate::delegation::read_active_for_broker(&self.store.api, id, now).await })
    }
    /// Bind a registration request to the actual signing secret and durable owner revision.
    /// Call before reading the request body; do not obtain a new snapshot on publication failure.
    ///
    /// # Errors
    /// Rejects missing, stale or non-regular signing authority and unavailable/corrupt storage.
    pub fn prepare_plugin_delegation_owner<'a>(
        &'a self,
        access_key: &'a str,
        signing_secret: &'a str,
    ) -> BoxFuture<'a, std::result::Result<crate::delegation::RegistrationOwner, crate::delegation::DelegationError>> {
        Box::pin(async move { crate::delegation::prepare_owner(&self.store.api, access_key, signing_secret).await })
    }
    /// Publish restrictions only while the request-bound owner snapshot remains current.
    /// Consumes the snapshot; failure requires a new authenticated request, never rebinding by name.
    /// Cancellation or storage failure can leave unreturned immutable records.
    ///
    /// # Errors
    /// Rejects invalid restrictions, changed owner snapshots, and unavailable/corrupt persistence.
    pub fn create_plugin_delegation(
        &self,
        owner: crate::delegation::RegistrationOwner,
        restrictions: crate::delegation::Restrictions,
        now: u64,
    ) -> BoxFuture<'_, std::result::Result<crate::delegation::Delegation, crate::delegation::DelegationError>> {
        Box::pin(async move { crate::delegation::create(&self.store.api, owner, restrictions, now).await })
    }
    pub fn revoke_plugin_delegation<'a>(
        &'a self,
        owner: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<(), crate::delegation::DelegationError>> {
        Box::pin(async move { crate::delegation::revoke(&self.store.api, owner, id).await })
    }
    pub fn read_active_plugin_delegation<'a>(
        &'a self,
        owner: &'a str,
        id: &'a str,
        now: u64,
    ) -> BoxFuture<'a, std::result::Result<crate::delegation::Delegation, crate::delegation::DelegationError>> {
        Box::pin(async move { crate::delegation::read_active(&self.store.api, owner, id, now).await })
    }
    /// Reads an owned delegation record for historical lookups, including expired or explicitly revoked records.
    /// Owner identity writes invalidate ownership even for historical lookups.
    pub fn read_owned_plugin_delegation<'a>(
        &'a self,
        owner: &'a str,
        id: &'a str,
    ) -> BoxFuture<'a, std::result::Result<crate::delegation::Delegation, crate::delegation::DelegationError>> {
        Box::pin(async move { crate::delegation::read_owned(&self.store.api, owner, id).await })
    }

    /// Create a new IamSys instance with the given IamCache store
    ///
    /// # Arguments
    /// * `store` - An Arc to the IamCache instance
    ///
    /// # Returns
    /// A new instance of IamSys
    pub fn new(store: Arc<IamCache<T>>) -> Self {
        get_policy_plugin_state();

        Self {
            store,
            roles_map: HashMap::new(),
        }
    }

    /// Check if the IamSys has a watcher configured
    ///
    /// # Returns
    /// `true` if a watcher is configured, `false` otherwise
    pub fn has_watcher(&self) -> bool {
        self.store.api.has_watcher()
    }

    pub fn sync_metrics_snapshot(&self) -> IamSyncMetricsSnapshot {
        self.store.sync_metrics_snapshot()
    }
}

impl IamSys<crate::store::object::ObjectStore> {
    /// Atomically rebind the IAM storage backend to a successor `ECStore`
    /// generation after a live pool topology hot-reload.
    pub fn rebind_store(&self, store: Arc<crate::IamStore>) {
        self.store.api.rebind_store(store);
    }
}

fn is_loadable_iam_record_name(name: &str) -> bool {
    !matches!(name, "" | "." | "..") && !name.contains(['/', '\\', '\0'])
}

impl<T> IamSys<T>
where
    T: Store,
{
    pub async fn set_policy_plugin_client(client: rustfs_policy::policy::opa::AuthZPlugin) {
        get_policy_plugin_state().store(Arc::new(PolicyPluginState::Ready(client)));
    }

    /// Test-only helper to install a policy plugin failure state and restore
    /// the previous state when dropped.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_policy_plugin_failed_for_test() -> PolicyPluginStateGuard {
        let previous = get_policy_plugin_state().swap(Arc::new(PolicyPluginState::Failed));
        PolicyPluginStateGuard { previous }
    }

    /// Test-only helper to install an active OPA client and restore the
    /// previous state when dropped.
    #[cfg(any(test, feature = "test-util"))]
    pub fn set_policy_plugin_client_for_test(client: rustfs_policy::policy::opa::AuthZPlugin) -> PolicyPluginStateGuard {
        let previous = get_policy_plugin_state().swap(Arc::new(PolicyPluginState::Ready(client)));
        PolicyPluginStateGuard { previous }
    }

    /// Restricted credentials require the built-in parent/session intersection.
    /// External authorization bypasses that path, so only Disabled is supported.
    pub async fn ensure_restricted_credential_vending() -> Result<()> {
        if matches!(**get_policy_plugin_state().load(), PolicyPluginState::Disabled) {
            Ok(())
        } else {
            Err(Error::IAMActionNotAllowed)
        }
    }

    /// Lock-free check for whether an external policy plugin (OPA) is active and ready.
    pub fn is_policy_plugin_ready() -> bool {
        matches!(**get_policy_plugin_state().load(), PolicyPluginState::Ready(_))
    }

    /// Lock-free check for whether `access_key` is a cached STS account.
    pub fn has_sts_account(&self, access_key: &str) -> bool {
        self.store.cache.snapshot().sts_accounts.contains_key(access_key)
    }

    pub async fn get_policy_plugin_client() -> Option<rustfs_policy::policy::opa::AuthZPlugin> {
        let guard = get_policy_plugin_state().load();
        match &**guard {
            PolicyPluginState::Ready(client) => Some(client.clone()),
            PolicyPluginState::Disabled | PolicyPluginState::Initializing | PolicyPluginState::Failed => None,
        }
    }

    async fn policy_plugin_state() -> PolicyPluginState {
        (**get_policy_plugin_state().load()).clone()
    }

    pub fn load_group<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.store.group_notification_handler(name).await })
    }

    pub fn load_groups<'a>(&'a self, m: &'a mut HashMap<String, GroupInfo>) -> BoxFuture<'a, Result<()>> {
        self.store.api.load_groups(m)
    }

    pub fn load_policy<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.store.policy_notification_handler(name).await })
    }

    pub fn load_policy_mapping<'a>(&'a self, name: &'a str, user_type: UserType, is_group: bool) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.store
                .policy_mapping_notification_handler(name, user_type, is_group)
                .await
        })
    }

    pub fn load_user<'a>(&'a self, name: &'a str, user_type: UserType) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.store.user_notification_handler(name, user_type).await })
    }

    pub fn load_users<'a>(&'a self, user_type: UserType, m: &'a mut HashMap<String, UserIdentity>) -> BoxFuture<'a, Result<()>> {
        self.store.api.load_users(user_type, m)
    }

    pub fn load_service_account<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move { self.store.user_notification_handler(name, UserType::Svc).await })
    }

    /// Returns when the policy was deleted. The other nodes of the site hear of it after that. The time is later than that
    /// of the removed document, also if that came from a site whose clock is ahead: a peer ignores the deletion otherwise.
    /// The same goes for the other deletions made here.
    pub fn delete_policy<'a>(&'a self, name: &'a str, notify: bool) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let deleted_at = self.remove_policy(name, notify, None).await?;
            Ok(deleted_at.unwrap_or_else(OffsetDateTime::now_utc))
        })
    }

    /// [`Self::delete_policy`] for a replicated deletion made at `deleted_at`. Returns whether the policy was deleted: it
    /// stays if it was edited after that.
    pub fn delete_policy_at<'a>(&'a self, name: &'a str, deleted_at: OffsetDateTime) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { Ok(self.remove_policy(name, true, Some(deleted_at)).await?.is_some()) })
    }

    fn remove_policy<'a>(
        &'a self,
        name: &'a str,
        notify: bool,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<Option<OffsetDateTime>>> {
        Box::pin(async move {
            for k in get_default_policies().keys() {
                if k == name {
                    return Err(Error::other("system policy can not be deleted"));
                }
            }

            let deleted = self.store.delete_policy_unless_newer(name, notify, source).await?;

            if deleted.is_none() || !notify || self.has_watcher() {
                return Ok(deleted);
            }

            for r in notify_iam_delete_policy(name).await {
                if let Some(err) = r.err {
                    warn!("notify delete_policy failed: {}", err);
                }
            }

            Ok(deleted)
        })
    }

    pub fn info_policy<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<rustfs_madmin::PolicyInfo>> {
        Box::pin(async move {
            let d = self.store.get_policy_doc(name).await?;
            let pdata = d.policy.to_export_value()?;

            Ok::<_, Error>(rustfs_madmin::PolicyInfo {
                policy_name: name.to_string(),
                policy: pdata,
                create_date: d.create_date,
                update_date: d.update_date,
            })
        })
    }

    pub fn load_mapped_policies<'a>(
        &'a self,
        user_type: UserType,
        is_group: bool,
        m: &'a mut HashMap<String, MappedPolicy>,
    ) -> BoxFuture<'a, Result<()>> {
        self.store.api.load_mapped_policies(user_type, is_group, m)
    }

    /// Names from one published IAM index, including the installed built-in
    /// policies. Listing must not load every policy document from storage.
    pub fn policy_names(&self) -> Result<Vec<String>> {
        if !self.is_ready() {
            return Err(IamError::IamSysNotInitialized);
        }
        Ok(self.store.cache.snapshot().policy_docs.keys().cloned().collect())
    }

    pub fn list_policies<'a>(&'a self, bucket_name: &'a str) -> BoxFuture<'a, Result<HashMap<String, Policy>>> {
        Box::pin(async move { self.store.list_policies(bucket_name).await })
    }

    /// Backward-compatible misspelling retained until the next breaking release.
    #[deprecated(
        since = "1.0.0",
        note = "use list_policies instead; this alias will be removed in the next breaking release"
    )]
    pub fn list_polices<'a>(&'a self, bucket_name: &'a str) -> BoxFuture<'a, Result<HashMap<String, Policy>>> {
        self.list_policies(bucket_name)
    }

    pub fn list_policy_docs<'a>(&'a self, bucket_name: &'a str) -> BoxFuture<'a, Result<HashMap<String, PolicyDoc>>> {
        Box::pin(async move { self.store.list_policy_docs(bucket_name).await })
    }

    pub fn set_policy<'a>(&'a self, name: &'a str, policy: Policy) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move { self.write_policy(name, policy, None).await })
    }

    /// [`Self::set_policy`] stamping the document with `updated_at` (a
    /// replicated edit's source time) instead of the local clock; see
    /// `IamCache::set_policy_at` (backlog#2291).
    pub fn set_policy_at<'a>(
        &'a self,
        name: &'a str,
        policy: Policy,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.write_policy(name, policy, Some(updated_at))
    }

    fn write_policy<'a>(
        &'a self,
        name: &'a str,
        policy: Policy,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            if name.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX) {
                return Err(IamError::InvalidArgument);
            }
            let updated_at = match source {
                Some(updated_at) => self.store.set_policy_at(name, policy, updated_at).await?,
                None => self.store.set_policy(name, policy).await?,
            };

            if !self.has_watcher() {
                for r in notify_iam_load_policy(name).await {
                    if let Some(err) = r.err {
                        warn!(peer = %r.host, error = %err, "notify load_policy failed");
                    }
                }
            }

            Ok(updated_at)
        })
    }

    pub fn get_role_policy<'a>(&'a self, arn_str: &'a str) -> BoxFuture<'a, Result<(ARN, String)>> {
        Box::pin(async move {
            let Some(arn) = ARN::parse(arn_str).ok() else {
                return Err(Error::other("Invalid ARN"));
            };

            let Some(policy) = self.roles_map.get(&arn) else {
                return Err(Error::other("No such role"));
            };

            Ok((arn, policy.clone()))
        })
    }

    /// Notes that `record` was deleted at `deleted_at`. If that is ahead of the clock here, a record that is made again under
    /// the same name gets a later time. Deletions that go through this instance are noted already.
    pub fn remember_deletion(&self, record: DeletedRecord, deleted_at: OffsetDateTime) {
        self.store.cache.remember_deletion(record, deleted_at);
    }

    /// Returns when the user was deleted. The other nodes of the site hear of it after that.
    pub fn delete_user<'a>(&'a self, name: &'a str, notify: bool) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let deleted_at = self.store.delete_user(name, UserType::Reg).await?;
            self.notify_for_deleted_user(name, notify).await;
            Ok(deleted_at)
        })
    }

    /// [`Self::delete_user`] for a replicated deletion made at `updated_at`; see `IamCache::delete_user_at`.
    pub fn delete_user_at<'a>(&'a self, name: &'a str, notify: bool, updated_at: OffsetDateTime) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let deleted = self.store.delete_user_at(name, UserType::Reg, updated_at).await?;
            if deleted {
                self.notify_for_deleted_user(name, notify).await;
            }
            Ok(deleted)
        })
    }

    /// Whether a regular policy mapping of `name` would be one without its user. The virtual parent of federated accounts
    /// has no identity of its own either, but can have policies. A record that this node cannot decode shows that the user
    /// exists.
    ///
    /// # Errors
    /// Fails if the store cannot tell.
    pub fn lacks_regular_user<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            if crate::manager::is_virtual_parent_id(name) {
                return Ok(false);
            }
            let known = match self.check_key(name).await {
                // The lookup takes a record that it cannot decrypt for a missing one.
                Ok((None, _)) => self.store.api.regular_user_revision(name).await.map(|user| user.is_some()),
                Ok(_) => Ok(true),
                Err(err) => Err(err),
            };
            match known {
                Ok(known) => Ok(!known),
                Err(err) if is_err_undecodable(&err) => Ok(false),
                Err(err) => Err(err),
            }
        })
    }

    /// See `IamCache::has_traces_of_user`.
    pub fn has_traces_of_user(&self, name: &str) -> bool {
        self.store.has_traces_of_user(name)
    }

    fn notify_for_deleted_user<'a>(&'a self, name: &'a str, notify: bool) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            if notify && !self.has_watcher() {
                for r in notify_iam_delete_user(name).await {
                    if let Some(err) = r.err {
                        warn!("notify delete_user failed: {}", err);
                    }
                }
            }
        })
    }

    /// Delete a single temporary/STS account by its access key.
    ///
    /// Unlike [`Self::delete_user`], which operates on regular (`UserType::Reg`)
    /// identities, this removes an STS credential (`UserType::Sts`) from both the
    /// in-memory cache and the backing store, immediately invalidating the
    /// associated session token. This is the primitive used by the admin
    /// `revoke-tokens` endpoint to revoke STS credentials for a parent user.
    pub fn delete_temp_account<'a>(&'a self, access_key: &'a str, notify: bool) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if !notify || self.has_watcher() {
                return self.store.delete_user(access_key, UserType::Sts).await.map(|_| ());
            }

            let runtime = tokio::runtime::Handle::try_current().map_err(Error::other)?;
            #[cfg(test)]
            let notification_probe = crate::LOAD_USER_NOTIFICATION_PROBE.try_with(Arc::clone).ok();
            #[cfg(test)]
            let notification_available = notification_probe.is_some() || crate::runtime_sources::notification_sys().is_some();
            #[cfg(not(test))]
            let notification_available = crate::runtime_sources::notification_sys().is_some();
            if !notification_available {
                return Err(Error::other("IAM peer notification system is unavailable"));
            }

            let store = Arc::clone(&self.store);
            let access_key = access_key.to_string();

            let operation = async move {
                store.delete_user(&access_key, UserType::Sts).await?;

                Self::notify_sts_removal(&access_key).await
            };

            #[cfg(test)]
            let task = runtime.spawn(async move {
                if let Some(probe) = notification_probe {
                    return crate::LOAD_USER_NOTIFICATION_PROBE.scope(probe, operation).await;
                }
                operation.await
            });
            #[cfg(not(test))]
            let task = runtime.spawn(operation);

            task.await.map_err(Error::other)?
        })
    }

    async fn notify_sts_removal(access_key: &str) -> Result<()> {
        let mut delay = STS_INVALIDATION_RETRY_INITIAL_DELAY;
        for attempt in 1..=STS_INVALIDATION_MAX_ATTEMPTS {
            let attempt_error =
                match tokio::time::timeout(STS_INVALIDATION_ATTEMPT_TIMEOUT, notify_iam_load_user(access_key, true)).await {
                    Ok(results) => results.into_iter().find_map(|result| result.err).map(Error::other),
                    Err(_) => Some(Error::other("peer STS invalidation timed out")),
                };
            let Some(err) = attempt_error else {
                return Ok(());
            };
            if attempt == STS_INVALIDATION_MAX_ATTEMPTS {
                return Err(Error::other(err));
            }
            tokio::time::sleep(delay).await;
            delay = delay.saturating_mul(2);
        }
        unreachable!("STS invalidation retry loop always returns")
    }

    /// Enumerate durable sessions rather than the asynchronously populated
    /// node cache. Report committed removals even if a peer cannot refresh.
    pub async fn revoke_parent_sessions_tracked(
        &self,
        parent: &str,
        matches_provider: impl Fn(&Credentials) -> bool + Send + Sync,
        removed: &mut Vec<String>,
    ) -> Result<usize> {
        use futures::StreamExt as _;
        removed.clear();
        if parent.is_empty() {
            return Err(Error::InvalidArgument);
        }
        let notify = !self.has_watcher();
        if notify && crate::runtime_sources::notification_sys().is_none() {
            return Err(Error::other("IAM peer notification system is unavailable"));
        }
        let mut sessions = HashMap::new();
        self.load_users(UserType::Sts, &mut sessions).await?;
        sessions.retain(|_, session| {
            let credentials = &session.credentials;
            credentials.parent_user == parent
                && credentials.is_temp()
                && !credentials.is_service_account()
                && matches_provider(credentials)
        });
        let mut stream = futures::stream::iter(sessions)
            .map(|(key, session)| async move {
                let _permit = STS_REVOCATION_PERMITS.acquire().await.map_err(Error::other)?;
                let deleted = self.store.remove_sts_if_current(&key, &session).await?;
                let result = if notify && deleted {
                    Self::notify_sts_removal(&key).await
                } else {
                    Ok(())
                };
                Ok::<_, Error>((key, deleted, result))
            })
            .buffer_unordered(STS_REVOCATION_BATCH_CONCURRENCY);
        let mut status = Ok(());
        while let Some(outcome) = stream.next().await {
            let result = outcome.and_then(|(key, deleted, result)| {
                if deleted {
                    removed.push(key);
                }
                result
            });
            status = status.and(result);
        }
        status.map(|()| removed.len())
    }

    /// Revoke a set of STS access keys, returning how many were deleted.
    ///
    /// An STS credential *is* the session in RustFS, so deleting it invalidates
    /// the session token immediately. Deletions run concurrently under both a
    /// per-batch and a process-wide cap, so a large fan-out cannot starve the
    /// peer-notification path that each individual deletion depends on.
    ///
    /// Every key is attempted even when one fails; the first error is returned
    /// afterwards so a single unreachable peer cannot silently skip the
    /// remaining revocations.
    ///
    /// The MinIO-compatible `revoke-tokens` endpoint keeps its own
    /// provider-filtered variant (`admin/handlers/idp_compat.rs`) because it
    /// injects the revoke closure for testing; both funnel into
    /// [`Self::delete_temp_account`].
    pub fn revoke_sts_accounts(&self, access_keys: Vec<String>) -> BoxFuture<'_, Result<usize>> {
        Box::pin(async move {
            use futures::StreamExt as _;

            let results = futures::stream::iter(access_keys)
                .map(|access_key| async move {
                    let _permit = STS_REVOCATION_PERMITS.acquire().await.map_err(Error::other)?;
                    self.delete_temp_account(&access_key, true).await
                })
                .buffer_unordered(STS_REVOCATION_BATCH_CONCURRENCY)
                .collect::<Vec<_>>()
                .await;

            let mut revoked = 0usize;
            let mut first_error = None;
            for result in results {
                match result {
                    Ok(()) => revoked += 1,
                    Err(err) => {
                        if first_error.is_none() {
                            first_error = Some(err);
                        }
                    }
                }
            }

            match first_error {
                Some(err) => Err(err),
                None => Ok(revoked),
            }
        })
    }

    /// Revoke every STS session minted from `parent_access_key`.
    ///
    /// Called after that identity's secret key changes: a session issued under
    /// the old secret must not outlive it. Returns the number of sessions
    /// revoked; zero is a normal result for an identity with no live sessions.
    pub fn revoke_sts_sessions_for_parent<'a>(&'a self, parent_access_key: &'a str) -> BoxFuture<'a, Result<usize>> {
        Box::pin(async move {
            let sessions = self.list_sts_accounts(parent_access_key).await?;
            if sessions.is_empty() {
                return Ok(0);
            }

            let access_keys = sessions.into_iter().map(|cred| cred.access_key).collect();
            self.revoke_sts_accounts(access_keys).await
        })
    }

    #[cfg(test)]
    fn load_user_notification_probe(
        failures_before_success: usize,
        block: bool,
        panic: bool,
    ) -> Arc<crate::LoadUserNotificationProbe> {
        Arc::new(crate::LoadUserNotificationProbe {
            observed: std::sync::Mutex::new(None),
            remaining_failures: std::sync::atomic::AtomicUsize::new(failures_before_success),
            attempts: std::sync::atomic::AtomicUsize::new(0),
            panic,
            started: tokio::sync::Notify::new(),
            release: block.then(tokio::sync::Notify::new),
            completed: tokio::sync::Notify::new(),
        })
    }

    async fn notify_for_user(&self, name: &str, is_temp: bool) {
        if self.has_watcher() {
            return;
        }

        // Fire-and-forget notification to peers - don't block auth operations
        // This is critical for cluster recovery: login should not wait for dead peers
        let name = name.to_string();
        tokio::spawn(async move {
            for r in notify_iam_load_user(&name, is_temp).await {
                if let Some(err) = r.err {
                    warn!("notify load_user failed (non-blocking): {}", err);
                }
            }
        });
    }

    async fn notify_for_service_account(&self, name: &str) {
        if self.has_watcher() {
            return;
        }

        // Fire-and-forget notification to peers - don't block service account operations
        let name = name.to_string();
        tokio::spawn(async move {
            for r in notify_iam_load_service_account(&name).await {
                if let Some(err) = r.err {
                    warn!("notify load_service_account failed (non-blocking): {}", err);
                }
            }
        });
    }

    pub fn current_policies<'a>(&'a self, name: &'a str) -> BoxFuture<'a, String> {
        Box::pin(async move { self.store.merge_policies(name).await.0 })
    }

    pub fn list_bucket_users<'a>(
        &'a self,
        bucket_name: &'a str,
    ) -> BoxFuture<'a, Result<HashMap<String, rustfs_madmin::UserInfo>>> {
        Box::pin(async move { self.store.get_bucket_users(bucket_name).await })
    }

    pub fn list_users(&self) -> BoxFuture<'_, Result<HashMap<String, rustfs_madmin::UserInfo>>> {
        Box::pin(async move { self.store.get_users().await })
    }

    pub fn set_temp_user<'a>(
        &'a self,
        name: &'a str,
        cred: &'a Credentials,
        policy_name: Option<&'a str>,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let updated_at = self.store.set_temp_user(name, cred, policy_name).await?;

            self.notify_for_user(&cred.access_key, true).await;

            Ok::<_, Error>(updated_at)
        })
    }

    /// Publish a SigV4-derived session only while its authenticated parent is
    /// unchanged. Bind the child to the generation read with the durable secret;
    /// a rotation racing publication invalidates even a child absent from its sweep.
    /// Canceling the caller does not cancel an admitted storage write or release
    /// its parent lock before publication completes.
    pub fn set_temp_user_from_parent<'a>(
        &'a self,
        cred: &'a Credentials,
        authenticated_parent: &'a Credentials,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move { Ok(self.publish_parent_session(cred, authenticated_parent).await?.updated_at) })
    }

    pub fn publish_parent_session<'a>(
        &'a self,
        cred: &'a Credentials,
        authenticated_parent: &'a Credentials,
    ) -> BoxFuture<'a, Result<StsPublication>> {
        if cred.parent_user != authenticated_parent.access_key {
            return Box::pin(async { Err(IamError::IAMActionNotAllowed) });
        }
        self.publish_session(cred, SessionParent::Authenticated(authenticated_parent.secret_key.clone()))
    }

    /// Accept a verified site-replication session only for the exact regular
    /// parent snapshot that issued it. Never adopt a delayed session into a
    /// newer local generation, even when the parent name is reused.
    pub async fn replicate_parent_session(&self, cred: &Credentials, parent_updated_at: OffsetDateTime) -> Result<()> {
        if cred.claims.as_ref().and_then(|c| c.get("parent")).and_then(Value::as_str) != Some(cred.parent_user.as_str())
            || !cred.is_temp()
            || !cred.is_valid()
            || cred.expiration.is_none()
            || cred.is_service_account()
            || crate::is_root_access_key(&cred.parent_user)
        {
            return Err(IamError::IAMActionNotAllowed);
        }
        self.publish_session(cred, SessionParent::Replicated(parent_updated_at))
            .await?;
        Ok(())
    }

    fn publish_session<'a>(&'a self, cred: &'a Credentials, source: SessionParent) -> BoxFuture<'a, Result<StsPublication>> {
        Box::pin(async move {
            let runtime = tokio::runtime::Handle::try_current().map_err(Error::other)?;
            let iam = self.clone();
            let cred = cred.clone();
            runtime
                .spawn(async move { iam.set_temp_user_from_parent_inner(&cred, source).await })
                .await
                .map_err(Error::other)?
        })
    }

    async fn set_temp_user_from_parent_inner(&self, cred: &Credentials, source: SessionParent) -> Result<StsPublication> {
        let parent_lock = self.store.cache.parent_mutation_lock(&cred.parent_user);
        let _parent_guard = parent_lock.lock().await;
        let (parent, generation, parent_updated_at) = if crate::is_root_access_key(&cred.parent_user) {
            (crate::root_credentials::credentials().ok_or(IamError::IAMActionNotAllowed)?, None, None)
        } else {
            let (identity, _) = self
                .store
                .api
                .regular_user_revision(&cred.parent_user)
                .await?
                .ok_or(IamError::IAMActionNotAllowed)?;
            (identity.credentials, identity.sts_generation, identity.update_at)
        };
        let matches = match source {
            SessionParent::Authenticated(secret_key) => bool::from(parent.secret_key.as_bytes().ct_eq(secret_key.as_bytes())),
            SessionParent::Replicated(stamp) => parent_updated_at == Some(stamp),
        };
        if !matches
            || parent.access_key != cred.parent_user
            || !parent.is_valid()
            || parent.is_temp()
            || parent.is_service_account()
        {
            return Err(IamError::IAMActionNotAllowed);
        }
        let updated_at = self
            .store
            .set_temp_user_with_generation(&cred.access_key, cred, None, generation)
            .await?;
        if !crate::is_root_access_key(&cred.parent_user)
            && !self.regular_parent_accepts_generation(&cred.parent_user, generation).await?
        {
            return Err(IamError::IAMActionNotAllowed);
        }
        self.notify_for_user(&cred.access_key, true).await;
        Ok(StsPublication {
            updated_at,
            parent_updated_at,
        })
    }

    pub fn is_temp_user<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(bool, String)>> {
        Box::pin(async move {
            let cache = self.store.cache.snapshot();
            let Some(u) = cache.users.get(name).or_else(|| cache.sts_accounts.get(name)) else {
                return Err(IamError::NoSuchUser(name.to_string()));
            };
            if u.credentials.is_temp() && !u.credentials.is_service_account() {
                Ok((true, u.credentials.parent_user.clone()))
            } else {
                Ok((false, String::new()))
            }
        })
    }
    pub fn is_service_account<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<(bool, String)>> {
        Box::pin(async move {
            let cache = self.store.cache.snapshot();
            let Some(u) = cache.users.get(name).or_else(|| cache.sts_accounts.get(name)) else {
                return Err(IamError::NoSuchUser(name.to_string()));
            };

            if u.credentials.is_service_account() {
                Ok((true, u.credentials.parent_user.clone()))
            } else {
                Ok((false, String::new()))
            }
        })
    }

    pub fn get_user_info<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<rustfs_madmin::UserInfo>> {
        Box::pin(async move { self.store.get_user_info(name).await })
    }

    /// Capture a regular IAM user's policy sources from one published cache state.
    ///
    /// # Errors
    ///
    /// Returns an error if the target is absent or is not a regular IAM user.
    pub fn user_policy_snapshot(&self, name: &str) -> Result<UserPolicySnapshot> {
        self.store.user_policy_snapshot(name)
    }

    pub fn set_user_status<'a>(
        &'a self,
        name: &'a str,
        status: rustfs_madmin::AccountStatus,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let updated_at = self.store.set_user_status(name, status).await?;
            self.notify_for_user(name, false).await;
            Ok::<_, Error>(updated_at)
        })
    }

    /// [`Self::set_user_status`] stamping the identity with `updated_at` (a
    /// replicated edit's source time) instead of the local clock (backlog#2291).
    pub fn set_user_status_at<'a>(
        &'a self,
        name: &'a str,
        status: rustfs_madmin::AccountStatus,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let updated_at = self.store.set_user_status_at(name, status, updated_at).await?;

            self.notify_for_user(name, false).await;

            Ok::<_, Error>(updated_at)
        })
    }

    pub fn new_service_account<'a>(
        &'a self,
        parent_user: &'a str,
        groups: Option<Vec<String>>,
        opts: NewServiceAccountOpts,
    ) -> BoxFuture<'a, Result<(Credentials, OffsetDateTime)>> {
        self.create_service_account(parent_user, groups, opts, None)
    }

    /// [`Self::new_service_account`] stamping the identity with `updated_at`
    /// (a replicated edit's source time) instead of the local clock
    /// (backlog#2291).
    pub fn new_service_account_at<'a>(
        &'a self,
        parent_user: &'a str,
        groups: Option<Vec<String>>,
        opts: NewServiceAccountOpts,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<(Credentials, OffsetDateTime)>> {
        self.create_service_account(parent_user, groups, opts, Some(updated_at))
    }

    fn create_service_account<'a>(
        &'a self,
        parent_user: &'a str,
        groups: Option<Vec<String>>,
        opts: NewServiceAccountOpts,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<(Credentials, OffsetDateTime)>> {
        Box::pin(async move {
            let cred = Self::service_account_credentials(parent_user, groups, opts)?;
            let create_at = self.store.create_service_account(cred.clone(), source).await?;

            self.notify_for_service_account(&cred.access_key).await;

            Ok::<_, Error>((cred, create_at))
        })
    }

    fn service_account_credentials(
        parent_user: &str,
        groups: Option<Vec<String>>,
        opts: NewServiceAccountOpts,
    ) -> Result<Credentials> {
        if !opts.access_key.is_empty()
            && (opts.access_key.trim() == "."
                || opts.access_key.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
                || opts.access_key.trim() == ".."
                || opts.access_key.chars().any(|ch| ch.is_control() || matches!(ch, '/' | '\\')))
        {
            return Err(IamError::InvalidArgument);
        }
        if parent_user.is_empty() {
            return Err(IamError::InvalidArgument);
        }
        if !opts.access_key.is_empty() && opts.secret_key.is_empty() {
            return Err(IamError::NoSecretKeyWithAccessKey);
        }

        if !opts.secret_key.is_empty() && opts.access_key.is_empty() {
            return Err(IamError::NoAccessKeyWithSecretKey);
        }

        if parent_user == opts.access_key {
            return Err(IamError::AccessKeyAlreadyExists);
        }

        if opts.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT && !opts.allow_site_replicator_account {
            return Err(IamError::IAMActionNotAllowed);
        }

        let policy_buf = if let Some(policy) = opts.session_policy {
            policy.validate()?;
            let buf = serde_json::to_vec(&policy)?;
            if buf.len() > MAX_SVCSESSION_POLICY_SIZE {
                return Err(IamError::PolicyTooLarge);
            }

            buf
        } else {
            Vec::new()
        };

        let mut m: HashMap<String, Value> = HashMap::new();
        m.insert("parent".to_owned(), Value::String(parent_user.to_owned()));
        if opts.access_key == SITE_REPLICATOR_SERVICE_ACCOUNT && opts.allow_site_replicator_account {
            m.insert(SITE_REPLICATOR_CLAIM.to_owned(), Value::Bool(true));
        }

        if !policy_buf.is_empty() {
            m.insert(
                SESSION_POLICY_NAME.to_owned(),
                Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(&policy_buf)),
            );
            m.insert(iam_policy_claim_name_sa(), Value::String(EMBEDDED_POLICY_TYPE.to_owned()));
        } else if let Some(encoded) = opts
            .claims
            .as_ref()
            .map(creator_session_policy_from_claims)
            .transpose()?
            .flatten()
        {
            // Promote a creator's session policy (copied from a bounded caller
            // or replayed by site replication) into an embedded service-account
            // policy so the new account cannot escape into inherited mode.
            m.insert(SESSION_POLICY_NAME.to_owned(), Value::String(encoded));
            m.insert(iam_policy_claim_name_sa(), Value::String(EMBEDDED_POLICY_TYPE.to_owned()));
        } else {
            m.insert(iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_owned()));
        }

        if let Some(claims) = opts.claims {
            for (k, v) in claims.iter() {
                if k != SESSION_POLICY_NAME_EXTRACTED
                    && k != rustfs_policy::policy::variables::MFA_VERIFIED_CLAIM
                    && !m.contains_key(k)
                {
                    m.insert(k.to_owned(), v.to_owned());
                }
            }
        }

        if let Some(expiration) = opts.expiration {
            m.insert("exp".to_string(), Value::Number(serde_json::Number::from(expiration.unix_timestamp())));
        }

        let (access_key, secret_key) = if !opts.access_key.is_empty() || !opts.secret_key.is_empty() {
            (opts.access_key, opts.secret_key)
        } else {
            generate_credentials()?
        };

        let mut cred = create_new_credentials_with_metadata(&access_key, &secret_key, &m, &secret_key)?;
        cred.parent_user = parent_user.to_owned();
        cred.groups = groups;
        // The status is part of the created identity: a replicated disabled
        // account must never exist enabled, not even between a create and a
        // follow-up status write (backlog#2289).
        cred.status = opts
            .status
            .as_deref()
            .map_or(ACCOUNT_ON, crate::manager::account_status_flag)
            .to_owned();
        cred.name = opts.name;
        cred.description = opts.description;

        Ok(cred)
    }

    pub fn update_service_account<'a>(
        &'a self,
        name: &'a str,
        opts: UpdateServiceAccountOpts,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.write_service_account(name, opts, None)
    }

    /// [`Self::update_service_account`] stamping the identity with
    /// `updated_at` (a replicated edit's source time) instead of the local
    /// clock (backlog#2291).
    pub fn update_service_account_at<'a>(
        &'a self,
        name: &'a str,
        opts: UpdateServiceAccountOpts,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.write_service_account(name, opts, Some(updated_at))
    }

    fn write_service_account<'a>(
        &'a self,
        name: &'a str,
        opts: UpdateServiceAccountOpts,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            if name == SITE_REPLICATOR_SERVICE_ACCOUNT && !opts.allow_site_replicator_account {
                return Err(IamError::IAMActionNotAllowed);
            }

            let updated_at = match source {
                Some(updated_at) => self.store.update_service_account_at(name, opts, updated_at).await?,
                None => self.store.update_service_account(name, opts).await?,
            };

            self.notify_for_service_account(name).await;

            Ok(updated_at)
        })
    }

    /// Replicated service-account upsert with the source site's write stamp. Replicated writes
    /// bypass the local past-expiration rejection so a late edit or disable converges on a peer.
    pub fn replicate_service_account_at<'a>(
        &'a self,
        name: &'a str,
        opts: UpdateServiceAccountOpts,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            if name == SITE_REPLICATOR_SERVICE_ACCOUNT && !opts.allow_site_replicator_account {
                return Err(IamError::IAMActionNotAllowed);
            }

            let updated_at = self.store.replicate_service_account_at(name, opts, updated_at).await?;

            self.notify_for_service_account(name).await;

            Ok(updated_at)
        })
    }

    /// Count the same parent-owned credentials as `list_service_accounts` without cloning key material.
    ///
    /// # Errors
    /// Returns an error for an empty parent or an unavailable IAM index.
    pub fn count_service_accounts(&self, parent: &str) -> Result<usize> {
        if parent.is_empty() {
            return Err(IamError::InvalidArgument);
        }
        if !self.is_ready() {
            return Err(IamError::IamSysNotInitialized);
        }
        Ok(self
            .store
            .cache
            .snapshot()
            .users
            .values()
            .filter(|entry| entry.credentials.parent_user == parent && entry.credentials.is_service_account())
            .count())
    }

    /// List one authorized parent's accounts from one published IAM index, without loading policies or copying key material.
    /// The index has no durable object revisions.
    ///
    /// # Errors
    /// Rejects empty parents, unavailable indexes and inconsistent identity or policy markers.
    pub fn service_account_summaries(&self, parent: &str) -> Result<Vec<ServiceAccountSummary>> {
        if parent.is_empty() {
            return Err(IamError::InvalidArgument);
        }
        if !self.is_ready() {
            return Err(IamError::IamSysNotInitialized);
        }
        let snapshot = self.store.cache.snapshot();
        snapshot
            .users
            .iter()
            .filter(|(_, user)| user.credentials.parent_user == parent && user.credentials.is_service_account())
            .map(|(key, user)| ServiceAccountSummary::project(key, &user.credentials, user.credentials.claims_or_empty()))
            .collect()
    }

    /// Read one stored identity, its raw object revision and only its own explicit session policy.
    /// Callers must authorize the returned parent before disclosing the result. Expired tokens may
    /// be inspected, but this read never authenticates a request.
    ///
    /// # Errors
    /// Only confirmed absence yields `None`. Storage, signature, parent and policy failures are errors.
    pub async fn service_account_detail(
        &self,
        access_key: &str,
        root: Option<&Credentials>,
    ) -> Result<Option<(ServiceAccountSummary, String, Option<Policy>)>> {
        if !self.is_ready() {
            return Err(IamError::IamSysNotInitialized);
        }
        let Some((identity, revision)) = self.store.service_account_revision(access_key).await? else {
            return Ok(None);
        };
        let (summary, policy) = Self::service_projection(access_key, identity, &revision, root)?;
        Ok(Some((summary, revision, policy)))
    }

    fn service_projection(
        access_key: &str,
        mut identity: UserIdentity,
        revision: &str,
        root: Option<&Credentials>,
    ) -> Result<(ServiceAccountSummary, Option<Policy>)> {
        let account = &mut identity.credentials;
        if account.session_token.is_empty() || account.secret_key.is_empty() || revision.is_empty() || revision == "*" {
            return Err(IamError::IAMActionNotAllowed);
        }
        // The revision lookup can hydrate legacy records from stored claims. Verify the same
        // record's token again, accepting only the account or the serving instance as signer.
        let verify = |key: &str| extract_claims_allow_expired::<HashMap<String, Value>>(&account.session_token, key);
        let claims = match verify(&account.secret_key) {
            Ok(token) => token.claims,
            Err(_) => {
                let root = root
                    .filter(|root| !root.secret_key.is_empty())
                    .ok_or(IamError::IAMActionNotAllowed)?;
                verify(&root.secret_key).map_err(|_| IamError::IAMActionNotAllowed)?.claims
            }
        };
        crate::manager::hydrate_expiration_from_claims(account, &claims);
        let summary = ServiceAccountSummary::project(access_key, account, &claims)?;
        let policy = if summary.implied_policy {
            None
        } else {
            let encoded = claims
                .get(SESSION_POLICY_NAME)
                .and_then(Value::as_str)
                .ok_or(IamError::InvalidArgument)?;
            Some(decode_session_policy(encoded).map_err(|_| IamError::InvalidArgument)?)
        };
        Ok((summary, policy))
    }

    pub fn list_service_accounts<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<Vec<Credentials>>> {
        Box::pin(async move { self.store.list_service_accounts(access_key).await })
    }

    pub fn list_temp_accounts<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<Vec<UserIdentity>>> {
        Box::pin(async move { self.store.list_temp_accounts(access_key).await })
    }

    /// Include service accounts that outlive the STS session used to issue them.
    pub fn has_oidc_provider_references(&self, provider: &str) -> bool {
        let snapshot = self.store.cache.snapshot();
        snapshot.sts_accounts.values().chain(snapshot.users.values()).any(|identity| {
            let credential = &identity.credentials;
            !credential.is_expired() && oidc_provider_matches(credential, provider)
        })
    }

    /// Revoke only the original OIDC sessions for this parent on a standalone server
    /// with site replication disabled.
    ///
    /// # Errors
    /// Returns an error on invalid selectors or a failure reading or deleting a session.
    pub fn revoke_local_oidc_sessions<'a>(&'a self, provider: &'a str, parent: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(self.store.revoke_local_oidc_sessions(provider, parent, None))
    }

    /// Like [`Self::revoke_local_oidc_sessions`], clearing `revoked` first and
    /// recording only STS access keys whose deletion completed in this call.
    ///
    /// # Errors
    /// Returns the original selector, read or delete error. Earlier successful
    /// deletions remain in `revoked` so the caller can publish them on failure.
    pub fn revoke_local_oidc_sessions_tracked<'a>(
        &'a self,
        provider: &'a str,
        parent: &'a str,
        revoked: &'a mut Vec<String>,
    ) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            revoked.clear();
            self.store.revoke_local_oidc_sessions(provider, parent, Some(revoked)).await
        })
    }

    pub fn list_sts_accounts<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<Vec<Credentials>>> {
        Box::pin(async move { self.store.list_sts_accounts(access_key).await })
    }

    /// List redacted STS credentials whose parent is in the authorized set.
    pub fn list_sts_accounts_for_parents(&self, parents: &HashSet<String>) -> Vec<Credentials> {
        self.store
            .list_sts_accounts_matching(|parent| !parent.is_empty() && parents.contains(parent))
    }

    /// List redacted service credentials whose parent is in the authorized set.
    pub fn list_service_accounts_for_parents(&self, parents: &HashSet<String>) -> Vec<Credentials> {
        self.store
            .list_service_accounts_matching(|parent| !parent.is_empty() && parents.contains(parent))
    }

    pub fn get_service_account<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<(Credentials, Option<Policy>)>> {
        Box::pin(async move {
            let (mut da, policy) = self.get_service_account_internal(access_key).await?;

            da.credentials.secret_key.clear();
            da.credentials.session_token.clear();

            Ok::<_, Error>((da.credentials, policy))
        })
    }

    pub fn get_site_replicator_service_account_secret<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<String>> {
        Box::pin(async move {
            if access_key != SITE_REPLICATOR_SERVICE_ACCOUNT {
                return Err(IamError::NoSuchServiceAccount(access_key.to_string()));
            }

            let (user, claims) = self.get_account_with_claims_allow_expired(access_key).await?;
            if !user.credentials.is_service_account()
                || !claims.get(SITE_REPLICATOR_CLAIM).and_then(Value::as_bool).unwrap_or(false)
            {
                return Err(IamError::NoSuchServiceAccount(access_key.to_string()));
            }

            Ok(user.credentials.secret_key)
        })
    }

    async fn get_service_account_internal(&self, access_key: &str) -> Result<(UserIdentity, Option<Policy>)> {
        let (sa, claims) = match self.get_account_with_claims_allow_expired(access_key).await {
            Ok(res) => res,
            Err(err) => {
                if is_err_no_such_account(&err) {
                    return Err(IamError::NoSuchServiceAccount(access_key.to_string()));
                }

                return Err(err);
            }
        };

        if !sa.credentials.is_service_account() {
            return Err(IamError::NoSuchServiceAccount(access_key.to_string()));
        }

        let op_pt = claims.get(&iam_policy_claim_name_sa());
        let op_sp = claims.get(SESSION_POLICY_NAME);
        if let (Some(pt), Some(sp)) = (op_pt, op_sp)
            && pt == EMBEDDED_POLICY_TYPE
        {
            let policy = Policy::from_stored_json(
                &base64_simd::URL_SAFE_NO_PAD.decode_to_vec(sp.as_str().unwrap_or_default().as_bytes())?,
            )?;
            return Ok((sa, Some(policy)));
        }

        Ok((sa, None))
    }

    /// Read stored service-account claims for administrative inspection and
    /// repair. Expired tokens are accepted after signature verification so an
    /// expired account remains readable and renewable; request authentication
    /// must use the strict claim paths instead.
    async fn get_account_with_claims_allow_expired(&self, access_key: &str) -> Result<(UserIdentity, HashMap<String, Value>)> {
        let Some(mut acc) = self.store.get_user(access_key).await else {
            return Err(IamError::NoSuchAccount(access_key.to_string()));
        };

        let m = crate::manager::extract_jwt_claims_allow_expired(&acc)?;
        if acc.credentials.is_service_account() {
            crate::manager::hydrate_expiration_from_claims(&mut acc.credentials, &m);
        }

        Ok((acc, m))
    }

    pub fn get_temporary_account<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<(Credentials, Option<Policy>)>> {
        Box::pin(async move {
            let (mut sa, policy) = match self.get_temp_account(access_key).await {
                Ok(res) => res,
                Err(err) if is_err_no_such_temp_account(&err) => {
                    if self.store.get_user(access_key).await.is_none() {
                        self.load_user(access_key, UserType::Sts).await?;
                    }
                    match self.get_temp_account(access_key).await {
                        Ok(res) => res,
                        Err(err) => return Err(err),
                    }
                }
                Err(err) => return Err(err),
            };
            sa.credentials.secret_key.clear();
            sa.credentials.session_token.clear();

            Ok((sa.credentials, policy))
        })
    }

    async fn get_temp_account(&self, access_key: &str) -> Result<(UserIdentity, Option<Policy>)> {
        let Some(sa) = self.store.get_user(access_key).await else {
            return Err(IamError::NoSuchTempAccount(access_key.to_string()));
        };
        if sa.credentials.is_service_account() || sa.credentials.session_token.is_empty() {
            return Err(IamError::NoSuchTempAccount(access_key.to_string()));
        }
        let claims = extract_jwt_claims(&sa)?;
        if !sa.credentials.is_temp() {
            return Err(IamError::NoSuchTempAccount(access_key.to_string()));
        }

        let op_pt = claims.get(&iam_policy_claim_name_sa());
        let op_sp = claims.get(SESSION_POLICY_NAME);
        if let (Some(pt), Some(sp)) = (op_pt, op_sp)
            && pt == EMBEDDED_POLICY_TYPE
        {
            let policy = Policy::from_stored_json(
                &base64_simd::URL_SAFE_NO_PAD.decode_to_vec(sp.as_str().unwrap_or_default().as_bytes())?,
            )?;
            return Ok((sa, Some(policy)));
        }

        Ok((sa, None))
    }

    pub fn get_claims_for_svc_acc<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<HashMap<String, Value>>> {
        Box::pin(async move {
            let Some(u) = self.store.get_user(access_key).await else {
                return Err(IamError::NoSuchServiceAccount(access_key.to_string()));
            };

            if !u.credentials.is_service_account() {
                return Err(IamError::NoSuchServiceAccount(access_key.to_string()));
            }

            crate::manager::extract_jwt_claims_allow_expired(&u)
        })
    }

    pub fn get_service_account_revision<'a>(
        &'a self,
        access_key: &'a str,
    ) -> BoxFuture<'a, Result<Option<(Credentials, String)>>> {
        Box::pin(async move {
            let Some((mut identity, revision)) = self.store.service_account_revision(access_key).await? else {
                return Ok(None);
            };
            identity.credentials.secret_key.clear();
            identity.credentials.session_token.clear();
            Ok::<_, Error>(Some((identity.credentials, revision)))
        })
    }

    pub fn delete_service_account<'a>(&'a self, access_key: &'a str, notify: bool) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            self.delete_service_account_with_revision(access_key, notify).await?;
            Ok::<_, Error>(())
        })
    }

    pub fn delete_service_account_if_revision<'a>(
        &'a self,
        access_key: &'a str,
        expected_parent: &'a str,
        expected_revision: &'a str,
        notify: bool,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let deleted_at = self
                .store
                .delete_service_account_matching_revision(access_key, expected_parent, expected_revision)
                .await?;

            if notify && !self.has_watcher() {
                for result in notify_iam_load_service_account(access_key).await {
                    if let Some(err) = result.err {
                        warn!("notify deleted service account failed: {}", err);
                    }
                }
            }

            Ok::<_, Error>(deleted_at)
        })
    }

    pub fn delete_service_account_with_revision<'a>(
        &'a self,
        access_key: &'a str,
        notify: bool,
    ) -> BoxFuture<'a, Result<Option<OffsetDateTime>>> {
        self.remove_service_account(access_key, notify, None)
    }

    /// [`Self::delete_service_account`] for a replicated deletion made at `deleted_at`. Returns whether the account is gone:
    /// it stays if it was edited after that.
    pub fn delete_service_account_at<'a>(
        &'a self,
        access_key: &'a str,
        deleted_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move {
            let deleted = self.remove_service_account(access_key, true, Some(deleted_at)).await?;
            Ok(deleted.is_some()
                || self
                    .store
                    .get_user(access_key)
                    .await
                    .is_none_or(|user| !user.credentials.is_service_account()))
        })
    }

    fn remove_service_account<'a>(
        &'a self,
        access_key: &'a str,
        notify: bool,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<Option<OffsetDateTime>>> {
        Box::pin(async move {
            if let Some(u) = self.store.get_user(access_key).await {
                if !u.credentials.is_service_account() {
                    return Ok(None);
                }
            } else {
                // Cache misses records created on peers or corrupt/undecryptable on-disk records.
                // Keep confirmed absence and unsupported mocks returning Ok(None) while letting
                // unrestricted admin cleanup remove corrupt records.
                match self.store.service_account_revision(access_key).await {
                    Ok(None) | Err(IamError::IamSysNotInitialized) => return Ok(None),
                    Err(IamError::InvalidArgument) => return Err(IamError::InvalidArgument),
                    Ok(Some(_)) | Err(_) => {}
                }
            }

            let deleted_at = match source {
                Some(deleted_at) => {
                    if !self.store.delete_user_at(access_key, UserType::Svc, deleted_at).await? {
                        return Ok(None);
                    }
                    deleted_at
                }
                None => self.store.delete_service_account_with_revision(access_key).await?,
            };

            if notify && !self.has_watcher() {
                for result in notify_iam_load_service_account(access_key).await {
                    if let Some(err) = result.err {
                        warn!("notify deleted service account failed: {}", err);
                    }
                }
            }

            Ok(Some(deleted_at))
        })
    }

    async fn notify_for_group(&self, group: &str) {
        if self.has_watcher() {
            return;
        }

        // Fire-and-forget notification to peers - don't block group operations
        let group = group.to_string();
        tokio::spawn(async move {
            for r in notify_iam_load_group(&group).await {
                if let Some(err) = r.err {
                    warn!("notify load_group failed (non-blocking): {}", err);
                }
            }
        });
    }

    pub fn create_user<'a>(&'a self, access_key: &'a str, args: &'a AddOrUpdateUserReq) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move { self.upsert_regular_user(access_key, args, None, true).await })
    }

    /// [`Self::create_user`] stamping the identity with `updated_at` (a
    /// replicated edit's source time) instead of the local clock (backlog#2291).
    /// Once admitted, persistence and session revocation continue if the caller
    /// stops waiting. A revocation error can follow a persisted secret change.
    pub fn create_user_at<'a>(
        &'a self,
        access_key: &'a str,
        args: &'a AddOrUpdateUserReq,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move { self.upsert_regular_user(access_key, args, Some(updated_at), true).await })
    }

    /// Create a regular user, or update its credentials without changing the stored account status.
    pub fn create_user_preserving_status<'a>(
        &'a self,
        access_key: &'a str,
        args: &'a AddOrUpdateUserReq,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move { self.upsert_regular_user(access_key, args, None, false).await })
    }

    async fn upsert_regular_user(
        &self,
        access_key: &str,
        args: &AddOrUpdateUserReq,
        source: Option<OffsetDateTime>,
        allow_status_change: bool,
    ) -> Result<OffsetDateTime> {
        let runtime = tokio::runtime::Handle::try_current().map_err(Error::other)?;
        let iam = self.clone();
        let access_key = access_key.to_string();
        let args = args.clone();
        #[cfg(test)]
        let notification_probe = crate::LOAD_USER_NOTIFICATION_PROBE.try_with(Arc::clone).ok();
        let operation = async move {
            iam.create_user_at_inner(&access_key, &args, source, allow_status_change)
                .await
        };
        #[cfg(test)]
        let task = runtime.spawn(async move {
            if let Some(probe) = notification_probe {
                return crate::LOAD_USER_NOTIFICATION_PROBE.scope(probe, operation).await;
            }
            operation.await
        });
        #[cfg(not(test))]
        let task = runtime.spawn(operation);
        task.await.map_err(Error::other)?
    }

    async fn create_user_at_inner(
        &self,
        access_key: &str,
        args: &AddOrUpdateUserReq,
        source: Option<OffsetDateTime>,
        allow_status_change: bool,
    ) -> Result<OffsetDateTime> {
        if !is_access_key_valid(access_key) {
            return Err(IamError::InvalidAccessKeyLength);
        }

        if contains_reserved_chars(access_key) || access_key.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX) {
            return Err(IamError::ContainsReservedChars);
        }

        if !is_secret_key_valid(&args.secret_key) {
            return Err(IamError::InvalidSecretKeyLength);
        }

        if args.policy.as_deref().is_some_and(|policy| !policy.is_empty()) {
            return Err(IamError::InvalidArgument);
        }

        let (updated_at, secret_changed, parent_guard) = self
            .store
            .add_user_at_with_secret_change(access_key, args, source, allow_status_change)
            .await?;
        if secret_changed {
            self.revoke_sts_sessions_for_parent(access_key).await?;
        }
        drop(parent_guard);
        self.load_user(access_key, UserType::Reg).await?;
        self.notify_for_user(access_key, false).await;

        Ok(updated_at)
    }

    pub fn set_user_secret_key<'a>(
        &'a self,
        access_key: &'a str,
        secret_key: &'a str,
    ) -> BoxFuture<'a, Result<(OffsetDateTime, rustfs_madmin::AccountStatus)>> {
        Box::pin(async move {
            self.rotate_user_secret_key(access_key, secret_key)
                .await
                .map(|(updated_at, status, _revoked)| (updated_at, status))
        })
    }

    /// Rotate a secret and revoke its STS sessions under one parent mutation lock.
    /// A revocation error is returned after the new secret has been persisted;
    /// callers must not report the rotation as fully completed in that case.
    /// An admitted rotation continues through revocation after caller cancellation.
    pub fn rotate_user_secret_key<'a>(
        &'a self,
        access_key: &'a str,
        secret_key: &'a str,
    ) -> BoxFuture<'a, SecretKeyRotationResult> {
        Box::pin(async move { self.rotate_user_secret_key_checked(access_key, secret_key, None, None).await })
    }

    /// Change an enabled regular user's secret only if the supplied current
    /// secret still matches under the parent mutation lock. Status and policies are kept.
    /// Persistence and revocation continue after caller cancellation.
    pub fn change_own_secret_key<'a>(
        &'a self,
        access_key: &'a str,
        expected_secret: &'a str,
        secret_key: &'a str,
    ) -> BoxFuture<'a, SecretKeyRotationResult> {
        Box::pin(async move {
            self.rotate_user_secret_key_checked(access_key, secret_key, Some(expected_secret), None)
                .await
        })
    }

    /// Change a local IAM password using an authenticated STS session and its parent password.
    ///
    /// The parent and session mutation locks protect revalidation through the secret write.
    /// Persistence and session revocation continue after request cancellation.
    /// A revocation failure is returned after the new secret has been persisted.
    ///
    /// # Errors
    /// Returns `IAMActionNotAllowed` for inactive sessions, parent mismatches, or an
    /// incorrect current password. Storage and revocation errors are propagated.
    pub fn change_own_secret_key_from_session<'a>(
        &'a self,
        access_key: &'a str,
        expected_secret: &'a str,
        secret_key: &'a str,
        session: &'a Credentials,
    ) -> BoxFuture<'a, SecretKeyRotationResult> {
        Box::pin(async move {
            self.rotate_user_secret_key_checked(access_key, secret_key, Some(expected_secret), Some(session))
                .await
        })
    }

    async fn rotate_user_secret_key_checked(
        &self,
        access_key: &str,
        secret_key: &str,
        expected_secret: Option<&str>,
        session: Option<&Credentials>,
    ) -> Result<(OffsetDateTime, rustfs_madmin::AccountStatus, usize)> {
        let runtime = tokio::runtime::Handle::try_current().map_err(Error::other)?;
        let iam = self.clone();
        let access_key = access_key.to_string();
        let secret_key = secret_key.to_string();
        let expected_secret = expected_secret.map(str::to_string);
        let session = session.cloned();
        #[cfg(test)]
        let notification_probe = crate::LOAD_USER_NOTIFICATION_PROBE.try_with(Arc::clone).ok();
        let operation = async move {
            iam.rotate_user_secret_key_inner(&access_key, &secret_key, expected_secret.as_deref(), session.as_ref())
                .await
        };
        #[cfg(test)]
        let task = runtime.spawn(async move {
            if let Some(probe) = notification_probe {
                return crate::LOAD_USER_NOTIFICATION_PROBE.scope(probe, operation).await;
            }
            operation.await
        });
        #[cfg(not(test))]
        let task = runtime.spawn(operation);
        task.await.map_err(Error::other)?
    }

    async fn rotate_user_secret_key_inner(
        &self,
        access_key: &str,
        secret_key: &str,
        expected_secret: Option<&str>,
        session: Option<&Credentials>,
    ) -> Result<(OffsetDateTime, rustfs_madmin::AccountStatus, usize)> {
        if !is_access_key_valid(access_key) {
            return Err(IamError::InvalidAccessKeyLength);
        }

        if !is_secret_key_valid(secret_key) {
            return Err(IamError::InvalidSecretKeyLength);
        }

        let (updated_at, status, parent_guard) = self
            .store
            .update_user_secret_key_with_guard(access_key, secret_key, expected_secret, session)
            .await?;
        let revoked = self.revoke_sts_sessions_for_parent(access_key).await?;
        drop(parent_guard);
        self.notify_for_user(access_key, false).await;
        Ok((updated_at, status, revoked))
    }

    /// Add SSH public key for a user (for SFTP authentication)
    pub fn add_user_ssh_public_key<'a>(&'a self, access_key: &'a str, public_key: &'a str) -> BoxFuture<'a, Result<()>> {
        Box::pin(async move {
            if !is_access_key_valid(access_key) {
                return Err(IamError::InvalidAccessKeyLength);
            }

            if public_key.is_empty() {
                return Err(IamError::InvalidArgument);
            }

            self.store.add_user_ssh_public_key(access_key, public_key).await
        })
    }

    pub fn check_key<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Result<(Option<UserIdentity>, bool)>> {
        Box::pin(async move {
            if let Some(sys_cred) = effective_root_credentials()
                && bool::from(sys_cred.access_key.as_bytes().ct_eq(access_key.as_bytes()))
            {
                return Ok((Some(UserIdentity::new(sys_cred)), true));
            }

            let identity = match self.store.get_user(access_key).await {
                Some(user) => user,
                None => {
                    self.store.load_user(access_key).await?;
                    let Some(user) = self.store.get_user(access_key).await else {
                        return Ok((None, false));
                    };
                    user
                }
            };
            let valid = identity.credentials.is_valid();
            if !self.sts_generation_is_current(&identity).await? {
                // Some signature resolvers deliberately ignore the status flag. Do not
                // return any key material for a revoked generation.
                return Ok((None, false));
            }
            Ok::<_, Error>((Some(identity), valid))
        })
    }

    async fn sts_generation_is_current(&self, identity: &UserIdentity) -> Result<bool> {
        let cred = &identity.credentials;
        if cred.session_token.is_empty() {
            return Ok(true);
        }
        if identity.sts_generation.is_none() {
            let root_cred = effective_root_credentials();
            if cred.is_service_account()
                || root_cred
                    .as_ref()
                    .is_some_and(|root| bool::from(root.access_key.as_bytes().ct_eq(cred.parent_user.as_bytes())))
            {
                return Ok(true);
            }
            // OIDC and broker-issued plugin attempts have separate parent authorities.
            // A freshly published identity may not yet have its decoded claims cached.
            if let Some(key) = root_cred.map(|root| root.secret_key)
                && let Ok(claims) = get_claims_from_token_with_secret(&cred.session_token, &key)
                && claims.get("parent").and_then(Value::as_str) == Some(cred.parent_user.as_str())
                && (is_verified_or_legacy_federated_session(&claims, &cred.parent_user)
                    || claims.get(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM) == Some(&Value::Bool(true)))
            {
                return Ok(true);
            }
        }
        self.regular_parent_accepts_generation(&cred.parent_user, identity.sts_generation)
            .await
    }

    async fn regular_parent_accepts_generation(&self, name: &str, generation: Option<[u8; 16]>) -> Result<bool> {
        let parent = self.store.api.regular_user_revision(name).await?;
        Ok(parent.is_some_and(|(parent, _)| parent.credentials.is_valid() && parent.sts_generation == generation))
    }

    /// Current built-in IAM groups for a user or a derived credential's parent.
    pub fn user_group_memberships(&self, name: &str) -> Vec<String> {
        self.store.user_group_memberships(name)
    }

    pub fn get_user<'a>(&'a self, access_key: &'a str) -> BoxFuture<'a, Option<UserIdentity>> {
        Box::pin(async move {
            match self.check_key(access_key).await {
                Ok((u, _)) => u,
                _ => None,
            }
        })
    }

    /// Create an enabled group only if absent, returning the committed record.
    pub fn create_group<'a>(&'a self, group: &'a str, users: Vec<String>) -> BoxFuture<'a, Result<GroupInfo>> {
        Box::pin(async move {
            crate::store::object::validate_iam_record_name(group)?;
            if group.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
                return Err(IamError::InvalidArgument);
            }
            if contains_reserved_chars(group) || group.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX) {
                return Err(IamError::GroupNameContainsReservedChars);
            }
            let created = self.store.create_group(group, users).await?;
            self.notify_for_group(group).await;
            Ok(created)
        })
    }

    pub fn add_users_to_group<'a>(&'a self, group: &'a str, users: Vec<String>) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.write_group_members(group, users, None)
    }

    /// [`Self::add_users_to_group`] stamping the group with `updated_at` (a
    /// replicated edit's source time) instead of the local clock (backlog#2291).
    /// A group with a later time keeps that.
    pub fn add_users_to_group_at<'a>(
        &'a self,
        group: &'a str,
        users: Vec<String>,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.write_group_members(group, users, Some(updated_at))
    }

    fn write_group_members<'a>(
        &'a self,
        group: &'a str,
        users: Vec<String>,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            if contains_reserved_chars(group) || group.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX) {
                return Err(IamError::GroupNameContainsReservedChars);
            }
            let updated_at = self.store.write_group_members(group, users, source).await?;

            self.notify_for_group(group).await;

            Ok(updated_at)
        })
    }

    /// Returns the time of the removal, or of the deletion of the group if no users are named. It is later than the last
    /// change of the group: a peer ignores it otherwise.
    pub fn remove_users_from_group<'a>(&'a self, group: &'a str, users: Vec<String>) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.take_users_from_group(group, users, None)
    }

    /// [`Self::remove_users_from_group`] stamping the group with `updated_at`
    /// (a replicated edit's source time) instead of the local clock
    /// (backlog#2291). A group with a later time keeps that.
    pub fn remove_users_from_group_at<'a>(
        &'a self,
        group: &'a str,
        users: Vec<String>,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.take_users_from_group(group, users, Some(updated_at))
    }

    fn take_users_from_group<'a>(
        &'a self,
        group: &'a str,
        users: Vec<String>,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let updated_at = self.store.take_users_from_group(group, users, source).await?;

            self.notify_for_group(group).await;

            Ok::<_, Error>(updated_at)
        })
    }

    /// Pin an existing empty group for a conditional removal. The caller can
    /// durably claim its request after validation without releasing the locks.
    ///
    /// # Errors
    /// Rejects absent, nonempty, unversioned or stale groups and storage errors.
    pub fn prepare_group_deletion<'a>(
        &'a self,
        group: &'a str,
        matches: impl FnOnce([u8; 16]) -> bool + Send + 'a,
    ) -> BoxFuture<'a, Result<GroupDeletion<'a, T>>> {
        Box::pin(async move {
            let edit = self.store.prepare_group_deletion(group, matches).await?;
            Ok(GroupDeletion { iam: self, group, edit })
        })
    }

    pub fn set_group_status<'a>(&'a self, group: &'a str, enable: bool) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.write_group_status(group, enable, None)
    }

    /// [`Self::set_group_status`] stamping the group with `updated_at` (a
    /// replicated edit's source time) instead of the local clock (backlog#2291).
    /// A group with a later time keeps that.
    pub fn set_group_status_at<'a>(
        &'a self,
        group: &'a str,
        enable: bool,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.write_group_status(group, enable, Some(updated_at))
    }

    fn write_group_status<'a>(
        &'a self,
        group: &'a str,
        enable: bool,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let updated_at = self.store.write_group_status(group, enable, source).await?;

            self.notify_for_group(group).await;

            Ok::<_, Error>(updated_at)
        })
    }
    pub fn get_group_description<'a>(&'a self, group: &'a str) -> BoxFuture<'a, Result<GroupDesc>> {
        Box::pin(async move { self.store.get_group_description(group).await })
    }

    /// Read status and members together with their durable revision. Policy
    /// bindings are independent. Legacy groups can have no usable revision.
    ///
    /// # Errors
    /// Returns an error if the group is missing or its records cannot be read.
    pub fn get_group_description_with_revision<'a>(
        &'a self,
        group: &'a str,
    ) -> BoxFuture<'a, Result<(GroupDesc, Option<[u8; 16]>)>> {
        Box::pin(async move { self.store.get_group_description_with_revision(group).await })
    }

    /// Change only an existing group whose locked storage revision matches.
    /// Removing the last member keeps the group. Re-read after an uncertain
    /// result because a cancelled request may already have committed.
    ///
    /// # Errors
    /// A stale revision returns [`Error::GroupRevisionMismatch`]. Missing groups,
    /// unavailable revisions, invalid members and storage failures are rejected.
    pub fn update_group_if_revision<'a>(
        &'a self,
        group: &'a str,
        matches: impl FnOnce([u8; 16]) -> bool + Send + 'a,
        change: GroupChange,
    ) -> BoxFuture<'a, Result<GroupInfo>> {
        Box::pin(async move {
            let updated = self.store.update_group_if_revision(group, matches, change).await?;
            self.notify_for_group(group).await;
            Ok(updated)
        })
    }

    /// The stored group record itself (see `IamCache::get_group_info`).
    pub fn get_group_info<'a>(&'a self, group: &'a str) -> BoxFuture<'a, Option<GroupInfo>> {
        Box::pin(async move { self.store.get_group_info(group).await })
    }

    /// The stored policy document, `Error::NoSuchPolicy` when absent.
    pub fn get_policy_doc<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<PolicyDoc>> {
        Box::pin(async move { self.store.get_policy_doc(name).await })
    }

    /// Whether `name` is a stored policy; see `IamCache::policy_exists`.
    pub fn policy_exists<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<bool>> {
        Box::pin(async move { self.store.policy_exists(name).await })
    }

    /// The stored mapping record for one user or group (see
    /// `IamCache::get_mapped_policy_record`).
    pub fn get_mapped_policy_record<'a>(
        &'a self,
        name: &'a str,
        user_type: UserType,
        is_group: bool,
    ) -> BoxFuture<'a, Option<MappedPolicy>> {
        Box::pin(async move { self.store.get_mapped_policy_record(name, user_type, is_group).await })
    }

    /// Read only list-visible group fields from one published index. A policy
    /// mapping alone is not a group and provides no trustworthy group status.
    pub fn group_statuses(&self) -> Result<std::collections::BTreeMap<String, String>> {
        if !self.is_ready() {
            return Err(IamError::IamSysNotInitialized);
        }
        Ok(self
            .store
            .cache
            .snapshot()
            .groups
            .iter()
            .map(|(name, group)| (name.clone(), group.status.clone()))
            .collect())
    }

    pub fn list_groups_load(&self) -> BoxFuture<'_, Result<Vec<String>>> {
        Box::pin(async move { self.store.update_groups().await })
    }

    pub fn list_groups(&self) -> BoxFuture<'_, Result<Vec<String>>> {
        Box::pin(async move { self.store.list_groups().await })
    }

    pub fn policy_db_set<'a>(
        &'a self,
        name: &'a str,
        user_type: UserType,
        is_group: bool,
        policy: &'a str,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move { self.write_policy_mapping(name, user_type, is_group, policy, None).await })
    }

    /// [`Self::policy_db_set`] stamping the mapping with `updated_at` (a
    /// replicated edit's source time) instead of the local clock (backlog#2291).
    pub fn policy_db_set_at<'a>(
        &'a self,
        name: &'a str,
        user_type: UserType,
        is_group: bool,
        policy: &'a str,
        updated_at: OffsetDateTime,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        self.write_policy_mapping(name, user_type, is_group, policy, Some(updated_at))
    }

    fn write_policy_mapping<'a>(
        &'a self,
        name: &'a str,
        user_type: UserType,
        is_group: bool,
        policy: &'a str,
        source: Option<OffsetDateTime>,
    ) -> BoxFuture<'a, Result<OffsetDateTime>> {
        Box::pin(async move {
            let updated_at = match source {
                Some(updated_at) => {
                    self.store
                        .policy_db_set_at(name, user_type, is_group, policy, updated_at)
                        .await?
                }
                None => self.store.policy_db_set(name, user_type, is_group, policy).await?,
            };

            if !self.has_watcher() {
                for r in notify_iam_load_policy_mapping(name, user_type.to_u64(), is_group).await {
                    if let Some(err) = r.err {
                        warn!(peer = %r.host, error = %err, "notify load_policy_mapping failed");
                    }
                }
            }

            Ok::<_, Error>(updated_at)
        })
    }

    pub fn policy_db_get<'a>(&'a self, name: &'a str, groups: &'a Option<Vec<String>>) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move { self.store.policy_db_get(name, groups).await })
    }

    /// Resolve STS policies while preserving whether an explicit identity mapping supplied them.
    pub fn sts_policy_db_get_with_identity_mapping<'a>(
        &'a self,
        name: &'a str,
        groups: &'a Option<Vec<String>>,
    ) -> BoxFuture<'a, Result<(Vec<String>, bool)>> {
        Box::pin(async move { self.store.sts_policy_db_get_with_identity_mapping(name, groups).await })
    }

    pub fn sts_policy_db_get<'a>(&'a self, name: &'a str, groups: &'a Option<Vec<String>>) -> BoxFuture<'a, Result<Vec<String>>> {
        Box::pin(async move { self.store.sts_policy_db_get(name, groups).await })
    }

    /// Check whether a policy name from a JWT claim is safe to resolve against the IAM store.
    ///
    /// Allowed characters: `[a-zA-Z0-9_:.-]`
    /// - Colons: K8s service account `sub` claims (`system:serviceaccount:ns:sa`)
    /// - Dots: OIDC group names from providers like Okta/Entra (`org.team.role`)
    ///
    /// Requirements:
    /// - At least one ASCII alphanumeric character (prevents meaningless names
    ///   like `.`, `..`, `-`, `___`, or `:.:`).
    /// - No characters outside the allowed set (helps mitigate path traversal
    ///   and injection when names are used in storage keys or log output).
    fn is_safe_claim_policy_name(policy: &str) -> bool {
        is_safe_claim_policy_name(policy)
    }

    // JWT policy claims carry canned policy names only; policy documents are resolved by IAM store.
    fn safe_claim_policy_names(claims: &HashMap<String, Value>, parent_user: &str) -> Vec<String> {
        let Some(claim_policies) = claims.get(POLICYNAME).and_then(|v| v.as_str()) else {
            return Vec::new();
        };

        claim_policies
            .split(',')
            .map(str::trim)
            .filter(|policy_name| {
                if policy_name.is_empty() {
                    return false;
                }
                if !Self::is_safe_claim_policy_name(policy_name) {
                    tracing::debug!(
                        parent_user = %parent_user,
                        "prepare_sts_auth: ignoring unsafe policy name in STS policy claim"
                    );
                    return false;
                }
                true
            })
            .map(ToOwned::to_owned)
            .collect()
    }

    async fn verified_federated_service_account_claims(
        &self,
        claims: &HashMap<String, Value>,
        parent_user: &str,
        groups: &Option<Vec<String>>,
    ) -> Result<Option<HashMap<String, Value>>> {
        let Some((resolved, _)) = self.verified_federated_policy(claims, parent_user, groups).await? else {
            return Ok(None);
        };

        let boundary = creator_session_policy_from_claims(claims)?;

        let mut verified_claims = HashMap::from([
            (VERIFIED_FEDERATED_POLICY_CLAIM.to_string(), Value::Bool(true)),
            (POLICYNAME.to_string(), Value::String(resolved)),
        ]);
        if claims.get(OIDC_VIRTUAL_PARENT_CLAIM).and_then(Value::as_str) == Some(parent_user) {
            verified_claims.insert(OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String(parent_user.to_string()));
        }
        if let Some(explicit) = claims.get(OIDC_EXPLICIT_POLICIES_CLAIM) {
            verified_claims.insert(OIDC_EXPLICIT_POLICIES_CLAIM.to_owned(), explicit.clone());
        }
        if let Some(boundary) = boundary {
            verified_claims.insert(FEDERATED_POLICY_BOUNDARY_CLAIM.to_string(), Value::String(boundary));
        }
        Ok(Some(verified_claims))
    }

    /// Check both delegated creation actions against one policy snapshot.
    ///
    /// # Errors
    /// Returns access denied for an invalid or unapproved target.
    pub async fn authorize_delegated_account(
        &self,
        target: &str,
        caller: &Credentials,
        conditions: &HashMap<String, Vec<String>>,
        authenticated_owner: bool,
    ) -> Result<()> {
        use rustfs_policy::policy::{
            SVC_TARGET_USER,
            action::{Action, AdminAction},
        };

        if target.is_empty() || crate::is_root_access_key(target) || target == caller.access_key || target == caller.parent_user {
            return Err(IamError::IAMActionNotAllowed);
        }
        // Bind the policy decision to the identity that will be written.
        if !conditions
            .get(SVC_TARGET_USER)
            .is_some_and(|values| values.len() == 1 && values[0] == target)
        {
            return Err(IamError::IAMActionNotAllowed);
        }
        let mut args = Args {
            account: &caller.access_key,
            groups: &caller.groups,
            action: Action::AdminAction(AdminAction::CreateServiceAccountAdminAction),
            bucket: "",
            conditions,
            is_owner: authenticated_owner,
            object: "",
            claims: caller.claims_or_empty(),
            deny_only: false,
        };
        // Both built-in decisions must use the same identity and policy revision.
        let prepared = self.prepare_auth(&args).await;
        if !self.eval_prepared(&prepared, &args).await {
            return Err(IamError::IAMActionNotAllowed);
        }
        args.action = Action::AdminAction(AdminAction::CreateServiceAccountForUserAdminAction);
        if !self.eval_prepared(&prepared, &args).await {
            return Err(IamError::IAMActionNotAllowed);
        }
        Ok(())
    }

    /// Issue a credential for a different local user. Both actions must allow the
    /// authenticated caller and the same resolved target. Once admitted, the
    /// write continues if the caller stops waiting.
    ///
    /// Returns an error if the caller lacks either grant, the target is missing
    /// or ineligible, the caller has been revoked, or the key cannot be saved.
    pub fn new_service_account_for_user<'a>(
        &'a self,
        target: &'a str,
        opts: NewServiceAccountOpts,
        caller: &'a Credentials,
        conditions: &'a HashMap<String, Vec<String>>,
        authenticated_owner: bool,
    ) -> BoxFuture<'a, ServiceAccountWithClaimsResult> {
        Box::pin(async move {
            self.authorize_delegated_account(target, caller, conditions, authenticated_owner)
                .await?;
            if self.check_key(target).await?.0.is_none() {
                return Err(IamError::NoSuchUser(target.to_owned()));
            }

            // A delegated credential belongs entirely to its local target. Only
            // its requested session policy and expiration constrain that identity.
            let opts = NewServiceAccountOpts {
                claims: None,
                allow_site_replicator_account: false,
                ..opts
            };
            let cred = Self::service_account_credentials(target, None, opts)?;
            let iam = self.clone();
            let caller = caller.clone();
            let runtime = tokio::runtime::Handle::try_current().map_err(Error::other)?;
            runtime
                .spawn(async move {
                    let updated_at = iam.store.add_delegated_service_account(&cred, &caller).await?;
                    iam.notify_for_service_account(&cred.access_key).await;
                    Ok((cred, updated_at, HashMap::new()))
                })
                .await
                .map_err(Error::other)?
        })
    }

    /// Create within the authenticated caller's scope and current parent revision.
    /// An admitted write owns its parent lock until publication even if the caller
    /// stops waiting; errors never publish a credential from a changed parent.
    pub fn new_service_account_from_caller<'a>(
        &'a self,
        parent_user: &'a str,
        groups: Option<Vec<String>>,
        opts: NewServiceAccountOpts,
        caller: &'a Credentials,
    ) -> BoxFuture<'a, ServiceAccountWithClaimsResult> {
        Box::pin(async move {
            let runtime = tokio::runtime::Handle::try_current().map_err(Error::other)?;
            let iam = self.clone();
            let parent_user = parent_user.to_string();
            let caller = caller.clone();
            runtime
                .spawn(async move {
                    iam.new_service_account_from_caller_inner(&parent_user, groups, opts, &caller)
                        .await
                })
                .await
                .map_err(Error::other)?
        })
    }

    async fn new_service_account_from_caller_inner(
        &self,
        parent_user: &str,
        groups: Option<Vec<String>>,
        opts: NewServiceAccountOpts,
        caller: &Credentials,
    ) -> Result<(Credentials, OffsetDateTime, HashMap<String, Value>)> {
        if parent_user != caller.access_key && parent_user != caller.parent_user {
            return Err(IamError::IAMActionNotAllowed);
        }

        let parent_lock = self.store.cache.parent_mutation_lock(parent_user);
        let _parent_guard = parent_lock.lock().await;
        let opts = self.caller_account_options(parent_user, opts, caller).await?;
        let replication_claims = opts.claims.clone().unwrap_or_default();
        let (credentials, updated_at) = self.new_service_account(parent_user, groups, opts).await?;
        Ok((credentials, updated_at, replication_claims))
    }

    async fn caller_account_options(
        &self,
        parent_user: &str,
        mut opts: NewServiceAccountOpts,
        caller: &Credentials,
    ) -> Result<NewServiceAccountOpts> {
        let federated_parent = if caller.is_service_account() {
            is_valid_verified_federated_policy(caller.claims_or_empty(), parent_user)
        } else {
            is_verified_or_legacy_federated_session(caller.claims_or_empty(), parent_user)
        };
        if !crate::is_root_access_key(parent_user) && !federated_parent {
            let Some(parent) = self.store.get_user(parent_user).await else {
                return Err(IamError::IAMActionNotAllowed);
            };
            if !parent.credentials.is_valid()
                || parent.credentials.is_temp()
                || parent.credentials.is_service_account()
                || (caller.access_key == parent_user
                    && !bool::from(parent.credentials.secret_key.as_bytes().ct_eq(caller.secret_key.as_bytes())))
            {
                return Err(IamError::IAMActionNotAllowed);
            }
        }

        if !federated_parent && caller.access_key != parent_user && !crate::is_root_access_key(&caller.access_key) {
            let Some(current) = self.store.get_user(&caller.access_key).await else {
                return Err(IamError::IAMActionNotAllowed);
            };
            if !self.sts_generation_is_current(&current).await?
                || !current.credentials.is_valid()
                || current.credentials.parent_user != parent_user
                || !bool::from(current.credentials.secret_key.as_bytes().ct_eq(caller.secret_key.as_bytes()))
            {
                return Err(IamError::IAMActionNotAllowed);
            }
        }

        let verified_federated_policy = if caller.is_service_account() {
            None
        } else {
            self.verified_federated_service_account_claims(caller.claims_or_empty(), &caller.parent_user, &caller.groups)
                .await
                .map_err(|_| IamError::IAMActionNotAllowed)?
        };
        // A non-federated caller bounded by a session policy passes that policy
        // down as the new account's embedded policy; it cannot replace it with
        // an arbitrary request policy, and a caller carrying a federated
        // boundary without a live federated policy resolution cannot drop it.
        if verified_federated_policy.is_none()
            && claims_have_policy_boundary(caller.claims_or_empty())
            && (opts.session_policy.is_some() || caller.claims_or_empty().contains_key(FEDERATED_POLICY_BOUNDARY_CLAIM))
        {
            return Err(IamError::IAMActionNotAllowed);
        }
        if let Some(source_claims) = caller.claims.as_ref() {
            merge_derived_service_account_claims(opts.claims.get_or_insert_default(), source_claims, verified_federated_policy)?;
        }

        Ok(opts)
    }

    async fn oidc_policy_names(
        &self,
        claims: &HashMap<String, Value>,
        parent_user: &str,
        groups: &Option<Vec<String>>,
    ) -> Result<Vec<String>> {
        let mapped_policy_names = self.store.policy_db_get(parent_user, groups).await?;
        let policy_names = if mapped_policy_names.is_empty() {
            Self::safe_claim_policy_names(claims, parent_user)
        } else {
            mapped_policy_names
        };
        if policy_names.is_empty() {
            return Err(IamError::InvalidArgument);
        }
        Ok(policy_names)
    }

    async fn resolve_oidc_policy(&self, names: &[String]) -> Result<(String, Policy)> {
        if names.is_empty() || names.iter().any(|name| !is_safe_claim_policy_name(name)) {
            return Err(IamError::InvalidArgument);
        }
        let policy = self.store.merge_policies_checked(names).await?;
        Ok((names.join(","), policy))
    }

    async fn verified_federated_policy(
        &self,
        claims: &HashMap<String, Value>,
        parent_user: &str,
        groups: &Option<Vec<String>>,
    ) -> Result<Option<(String, Policy)>> {
        if !is_rustfs_oidc_claims(claims) {
            return Ok(None);
        }
        if !is_verified_or_legacy_federated_session(claims, parent_user) {
            return Err(IamError::InvalidArgument);
        }

        let explicit = claims.get(OIDC_EXPLICIT_POLICIES_CLAIM);
        if explicit.is_none() {
            // Earlier grouped credentials cannot distinguish an explicit Deny from a detached grant.
            if claims.contains_key("groups") || groups.as_ref().is_some_and(|groups| !groups.is_empty()) {
                return Err(IamError::InvalidArgument);
            }
            if !is_verified_federated_session(claims, parent_user) && !has_verified_federated_policy(claims) {
                let names = self.oidc_policy_names(claims, parent_user, groups).await?;
                return self.resolve_oidc_policy(&names).await.map(Some);
            }
        }
        let issued: Vec<String> = claims
            .get(POLICYNAME)
            .and_then(Value::as_str)
            .ok_or(IamError::InvalidArgument)?
            .split(',')
            .map(str::trim)
            .map(str::to_owned)
            .collect();
        if issued.iter().any(|name| !is_safe_claim_policy_name(name)) {
            return Err(IamError::InvalidArgument);
        }
        let Some(explicit) = explicit else {
            return self.resolve_oidc_policy(&issued).await.map(Some);
        };
        if !is_verified_federated_session(claims, parent_user) {
            return Err(IamError::InvalidArgument);
        }
        let explicit: HashSet<&str> = explicit
            .as_array()
            .ok_or(IamError::InvalidArgument)?
            .iter()
            .map(|v| {
                v.as_str()
                    .filter(|name| issued.iter().any(|n| n == name))
                    .ok_or(IamError::InvalidArgument)
            })
            .collect::<Result<_>>()?;
        // Use the issuer's signed group list, including on replicated and derived credentials.
        let signed_groups: Option<Vec<String>> = claims
            .get("groups")
            .map(serde::Deserialize::deserialize)
            .transpose()
            .map_err(|_| IamError::InvalidArgument)?;
        if signed_groups.is_none() && groups.as_ref().is_some_and(|groups| !groups.is_empty()) {
            return Err(IamError::InvalidArgument);
        }
        let current = self.store.sts_policy_db_get(parent_user, &signed_groups).await?;
        let active: Vec<_> = issued
            .iter()
            .filter(|name| explicit.contains(name.as_str()) || current.contains(name))
            .cloned()
            .collect();
        let (resolved, mut policy) = self.resolve_oidc_policy(&active).await?;
        // Later attachments can restrict the credential, but cannot widen its issuance ceiling.
        let new: Vec<_> = current.into_iter().filter(|name| !issued.contains(name)).collect();
        if !new.is_empty() {
            let (_, restrictions) = self.resolve_oidc_policy(&new).await?;
            policy.statements.extend(
                restrictions
                    .statements
                    .into_iter()
                    .filter(|s| s.effect == rustfs_policy::policy::Effect::Deny),
            );
        }
        Ok(Some((resolved, policy)))
    }

    /// Compatibility wrapper for service-account authorization entry points.
    /// The canonical evaluation path is `prepare_service_account_auth + eval_prepared`.
    pub async fn is_allowed_service_account(&self, args: &Args<'_>, parent_user: &str) -> bool {
        let prepared = self.prepare_service_account_auth(args, parent_user).await;
        self.eval_prepared(&prepared, args).await
    }

    pub fn get_combined_policy<'a>(&'a self, policies: &'a [String]) -> BoxFuture<'a, Policy> {
        Box::pin(async move { self.store.merge_policies(&policies.join(",")).await.1 })
    }

    /// Prepare IAM authorization context once so callers can:
    /// 1) know whether policy evaluation may need `s3:ExistingObjectTag`, and
    /// 2) evaluate with final conditions without re-merging identity policies.
    pub async fn prepare_auth(&self, args: &Args<'_>) -> PreparedIamAuth {
        let session = {
            let snapshot = self.store.cache.snapshot();
            if snapshot.sts_accounts.is_empty() {
                None
            } else {
                snapshot.sts_accounts.get(args.account).cloned()
            }
        };
        if let Some(session) = session
            && !self.sts_generation_is_current(&session).await.unwrap_or(false)
        {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::TerminalDeny,
            };
        }
        let marked = args.claims.contains_key(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM);
        if args.is_owner && !marked {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::Owner,
            };
        }
        // One observed state decides this request's path. Marked credentials
        // never enter OPA, including after a restart or on another node.
        let state = Self::policy_plugin_state().await;
        if marked {
            if args.is_owner
                // Plugin-attempt sessions are confined to their allowlisted work;
                // they cannot use a default permission to manage the parent identity.
                || self_service_deny_check(args)
                || args.claims.get(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM) != Some(&Value::Bool(true))
                || !matches!(state, PolicyPluginState::Disabled)
                || !self.active_plugin_attempt(args.claims).await
            {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::TerminalDeny,
                };
            }
            let prepared = self.prepare_builtin_auth(args).await;
            let mode = match prepared.mode {
                PreparedIamMode::Sts {
                    is_owner,
                    combined_policy,
                    session_policy,
                } => PreparedIamMode::PluginAttemptSts {
                    is_owner,
                    combined_policy,
                    session_policy,
                },
                _ => PreparedIamMode::TerminalDeny,
            };
            return PreparedIamAuth {
                needs_existing_object_tag: prepared.needs_existing_object_tag,
                mode,
            };
        }
        if let Some(prepared) = state.prepared_iam_auth() {
            if matches!(prepared.mode, PreparedIamMode::Opa) && !self.external_auth_identity_is_active(args).await {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::TerminalDeny,
                };
            }
            return prepared;
        }
        self.prepare_builtin_auth(args).await
    }
    fn external_auth_identity_is_active<'a>(&'a self, args: &'a Args<'a>) -> BoxFuture<'a, bool> {
        Box::pin(async move {
            let Some(user) = self.store.get_user(args.account).await else {
                // Anonymous and external identities can be authorized by the plugin;
                // a derived credential that disappeared from IAM cannot.
                return !args.claims.contains_key("parent");
            };
            let credentials = &user.credentials;
            if !credentials.is_valid() {
                return false;
            }
            if !credentials.is_service_account() && !credentials.is_temp() {
                return true;
            }
            let parent = &credentials.parent_user;
            let federated = if credentials.is_service_account() {
                is_valid_verified_federated_policy(args.claims, parent)
            } else {
                is_verified_or_legacy_federated_session(args.claims, parent)
            };
            if federated || crate::is_root_access_key(parent) {
                return true;
            }
            matches!(self.check_key(parent).await, Ok((Some(_), true)))
        })
    }

    async fn prepare_builtin_auth(&self, args: &Args<'_>) -> PreparedIamAuth {
        enum BuiltinAccountKind {
            ServiceAccount(String),
            Temp(String),
            Regular,
        }

        let kind = {
            let cache = self.store.cache.snapshot();
            let Some(u) = cache.users.get(args.account).or_else(|| cache.sts_accounts.get(args.account)) else {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::Deny,
                };
            };
            if u.credentials.is_service_account() {
                BuiltinAccountKind::ServiceAccount(u.credentials.parent_user.clone())
            } else if u.credentials.is_temp() {
                BuiltinAccountKind::Temp(u.credentials.parent_user.clone())
            } else {
                BuiltinAccountKind::Regular
            }
        };

        match kind {
            BuiltinAccountKind::ServiceAccount(parent_user) => self.prepare_service_account_auth(args, &parent_user).await,
            BuiltinAccountKind::Temp(parent_user) => self.prepare_sts_auth(args, &parent_user).await,
            BuiltinAccountKind::Regular => self.prepare_regular_auth(args).await,
        }
    }

    pub async fn eval_prepared(&self, prepared: &PreparedIamAuth, args: &Args<'_>) -> bool {
        self.try_eval_prepared(prepared, args).await.unwrap_or(false)
    }

    /// Preserve resource lookup errors for callers that otherwise fall back to
    /// bucket policies on an IAM denial. An error must not become an implicit deny.
    pub async fn try_eval_prepared(&self, prepared: &PreparedIamAuth, args: &Args<'_>) -> Result<bool> {
        self.try_eval_prepared_with_bucket_tags(prepared, args, None).await
    }

    /// Preserve missing OPA decisions so an inventory cannot silently skip a bucket.
    /// Pass the snapshot's tags when projecting data from a particular revision.
    ///
    /// # Errors
    /// An OPA denial is terminal for the action and forbids bucket-policy fallback.
    /// Lookup and transport errors remain distinct from an authorization refusal.
    pub async fn try_eval_prepared_for_discovery(
        &self,
        prepared: &PreparedIamAuth,
        args: &Args<'_>,
        bucket_tags: Option<&HashMap<String, String>>,
    ) -> Result<bool> {
        if prepared.uses_opa() {
            return match self.opa_decision(args, bucket_tags).await? {
                Some(true) => Ok(true),
                Some(false) => Err(Error::IAMActionNotAllowed),
                None => Err(Error::other("OPA decision unavailable")),
            };
        }
        if prepared.denies_all_without_policy_evaluation()
            && !matches!(**get_policy_plugin_state().load(), PolicyPluginState::Disabled)
        {
            return Err(Error::IAMActionNotAllowed);
        }
        self.try_eval_prepared(prepared, args).await
    }

    /// Evaluate OPA with authoritative tags already read for this bucket, if supplied.
    /// A caller taking a conditional snapshot must supply facts from that same revision.
    pub async fn try_eval_prepared_with_bucket_tags(
        &self,
        prepared: &PreparedIamAuth,
        args: &Args<'_>,
        bucket_tags: Option<&HashMap<String, String>>,
    ) -> Result<bool> {
        Ok(match &prepared.mode {
            PreparedIamMode::TerminalDeny => return Err(Error::IAMActionNotAllowed),
            PreparedIamMode::PluginAttemptSts {
                is_owner,
                combined_policy,
                session_policy,
            } => {
                // A false IAM result permits bucket-policy fallback. Restricted
                // plugin credentials must instead terminate authorization.
                let session_allowed = evaluate_prepared_session_policy(session_policy, args).await == Some(true);
                if !session_allowed || !(*is_owner || combined_policy.is_allowed(args).await) {
                    return Err(Error::IAMActionNotAllowed);
                }
                true
            }
            PreparedIamMode::Opa => self.opa_decision(args, bucket_tags).await?.unwrap_or(false),
            PreparedIamMode::Owner => true,
            PreparedIamMode::Deny => false,
            PreparedIamMode::Regular { combined_policy } => combined_policy.is_allowed(args).await,
            PreparedIamMode::Sts {
                is_owner,
                combined_policy,
                session_policy,
            } => {
                let session_ok = evaluate_prepared_session_policy(session_policy, args).await;
                if session_ok == Some(false) && is_rustfs_oidc_claims(args.claims) {
                    return Err(Error::IAMActionNotAllowed);
                }
                session_ok != Some(false) && (*is_owner || derived_policy_allowed(combined_policy, args).await?)
            }
            PreparedIamMode::ServiceAccount {
                is_owner,
                bypass_parent_policy,
                parent_user,
                combined_policy,
                federated_boundary,
                mode,
                session_policy,
            } => {
                let mut parent_args = args.clone();
                parent_args.account = parent_user;
                let boundary_allowed = if let Some(policy) = federated_boundary {
                    let mut boundary_args = args.clone();
                    boundary_args.is_owner = false;
                    policy.is_allowed(&boundary_args).await
                } else {
                    true
                };

                if !boundary_allowed {
                    return Err(Error::IAMActionNotAllowed);
                }
                let parent_allowed =
                    *bypass_parent_policy || *is_owner || derived_policy_allowed(combined_policy, &parent_args).await?;
                match mode {
                    PreparedServicePolicyMode::Inherited => parent_allowed,
                    PreparedServicePolicyMode::SessionBound => {
                        let session_ok = evaluate_prepared_session_policy(session_policy, args).await;
                        if session_ok == Some(false) && is_rustfs_oidc_claims(args.claims) {
                            return Err(Error::IAMActionNotAllowed);
                        }
                        if let Some(ok) = session_ok {
                            return Ok(ok && parent_allowed);
                        }
                        parent_allowed
                    }
                }
            }
        })
    }

    fn opa_decision<'a>(
        &'a self,
        args: &'a Args<'a>,
        bucket_tags: Option<&'a HashMap<String, String>>,
    ) -> BoxFuture<'a, Result<Option<bool>>> {
        Box::pin(async move {
            let Some(opa_enable) = Self::get_policy_plugin_client().await else {
                tracing::warn!("eval_prepared: OPA mode requested but plugin is unavailable");
                return Ok(None);
            };
            let tags = if args.bucket.is_empty() {
                HashMap::new()
            } else if let Some(tags) = bucket_tags {
                tags.clone()
            } else {
                match self.store.api.load_bucket_tags(args.bucket).await {
                    Ok(tags) => tags,
                    Err(error)
                        if args.action
                            == rustfs_policy::policy::action::Action::S3Action(
                                rustfs_policy::policy::action::S3Action::PutBucketTaggingAction,
                            )
                            && BUCKET_TAG_DELETION.try_with(|()| true).unwrap_or(false)
                            && crate::storage_api::is_unreadable_bucket_tags(&error) =>
                    {
                        HashMap::new()
                    }
                    Err(error) => return Err(error),
                }
            };
            let conditions = opa_bucket_tag_conditions(args.conditions, tags);
            Ok(opa_enable
                .decision(&Args {
                    conditions: conditions.as_ref(),
                    ..args.clone()
                })
                .await)
        })
    }

    async fn prepare_regular_auth(&self, args: &Args<'_>) -> PreparedIamAuth {
        let Ok(policies) = self.store.policy_db_get(args.account, args.groups).await else {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::Deny,
            };
        };

        if policies.is_empty() {
            // The policy lookup also returns an empty set for an inactive user.
            // Only a live identity gets the default for its own credential changes.
            let mode = if self_service_deny_check(args)
                && self
                    .store
                    .get_user(args.account)
                    .await
                    .is_some_and(|u| u.credentials.is_valid())
            {
                PreparedIamMode::Regular {
                    combined_policy: Policy::default(),
                }
            } else {
                PreparedIamMode::Deny
            };
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode,
            };
        }

        let (resolved_policies, combined_policy) = self.store.merge_policies(&policies.join(",")).await;
        if args.deny_only {
            let resolved_policy_names: HashSet<&str> = resolved_policies
                .split(',')
                .filter(|policy_name| !policy_name.trim().is_empty())
                .collect();
            if policies
                .iter()
                .any(|policy_name| !resolved_policy_names.contains(policy_name.as_str()))
            {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::Deny,
                };
            }
        }
        PreparedIamAuth {
            needs_existing_object_tag: policy_needs_existing_object_tag_for_args(&combined_policy, args).await,
            mode: PreparedIamMode::Regular { combined_policy },
        }
    }

    pub(crate) async fn prepare_sts_auth(&self, args: &Args<'_>, parent_user: &str) -> PreparedIamAuth {
        let federated_policy = match self.verified_federated_policy(args.claims, parent_user, args.groups).await {
            Ok(policy) => policy,
            Err(_) => {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::TerminalDeny,
                };
            }
        };
        let is_owner = !is_rustfs_oidc_claims(args.claims) && crate::is_root_access_key(parent_user);
        let role_arn = args.get_role_arn();

        let (effective_groups, groups_source, mut policy_names) = if federated_policy.is_some() {
            (args.groups.clone(), "oidc_claims", Vec::new())
        } else if is_owner {
            (None, "owner", Vec::new())
        } else if let Some(arn_str) = role_arn {
            let Ok(arn) = ARN::parse(arn_str) else {
                tracing::warn!(
                    parent_user = %parent_user,
                    role_arn = %arn_str,
                    "prepare_sts_auth: invalid role ARN in STS claims"
                );
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::Deny,
                };
            };
            let p = MappedPolicy::new(self.roles_map.get(&arn).map_or_else(String::default, |v| v.clone()).as_str()).to_slice();
            (None, "role", p)
        } else {
            let (effective_groups, groups_source) = match args.groups.as_ref() {
                Some(g) if !g.is_empty() => (args.groups.clone(), "args"),
                _ => match self.store.get_user(parent_user).await {
                    Some(u) => (u.credentials.groups, "parent_user_credentials"),
                    None => {
                        tracing::warn!(
                            parent_user = %parent_user,
                            "prepare_sts_auth: groups fallback failed, parent user not found"
                        );
                        (None, "parent_user_credentials")
                    }
                },
            };
            let p = match self.store.policy_db_get(parent_user, &effective_groups).await {
                Ok(policies) => policies,
                Err(_) if self_service_deny_check(args) => {
                    return PreparedIamAuth {
                        needs_existing_object_tag: false,
                        mode: PreparedIamMode::Deny,
                    };
                }
                Err(_) => Vec::new(),
            };
            (effective_groups, groups_source, p)
        };

        if !is_owner && policy_names.is_empty() && !is_rustfs_oidc_claims(args.claims) {
            policy_names = Self::safe_claim_policy_names(args.claims, parent_user);
        }

        let mut combined_policy = Policy::default();
        if let Some((_, policy)) = federated_policy {
            combined_policy = policy;
        } else if !is_owner {
            if policy_names.is_empty() {
                if args.deny_only {
                    combined_policy = Policy::default();
                } else {
                    return PreparedIamAuth {
                        needs_existing_object_tag: false,
                        mode: PreparedIamMode::Deny,
                    };
                }
            } else {
                let requested_policies = policy_names.join(",");
                let (resolved_policies, c) = self.store.merge_policies(&requested_policies).await;
                if resolved_policies.is_empty() {
                    tracing::warn!(
                        parent_user = %parent_user,
                        requested_policies = %requested_policies,
                        "prepare_sts_auth: no STS policy names resolved"
                    );
                    if args.deny_only && !self_service_deny_check(args) {
                        combined_policy = Policy::default();
                    } else {
                        return PreparedIamAuth {
                            needs_existing_object_tag: false,
                            mode: PreparedIamMode::Deny,
                        };
                    }
                } else {
                    let resolved_policy_names = MappedPolicy::new(&resolved_policies).to_slice();
                    let has_unresolved_policy_names = policy_names
                        .iter()
                        .any(|policy_name| !resolved_policy_names.iter().any(|resolved| resolved == policy_name));
                    if has_unresolved_policy_names {
                        if self_service_deny_check(args) {
                            return PreparedIamAuth {
                                needs_existing_object_tag: false,
                                mode: PreparedIamMode::Deny,
                            };
                        }
                        tracing::debug!(
                            parent_user = %parent_user,
                            requested_policies = %requested_policies,
                            resolved_policies = %resolved_policies,
                            "prepare_sts_auth: some STS policy names were not resolved"
                        );
                    }
                    combined_policy = c;
                }
            }
        }

        let session_policy = prepare_session_policy(args, false);
        tracing::debug!(
            "prepare_sts_auth: action={:?}, is_owner={}, parent_user={}, groups_source={}, effective_groups={:?}",
            args.action,
            is_owner,
            parent_user,
            groups_source,
            effective_groups
        );
        PreparedIamAuth {
            needs_existing_object_tag: policy_needs_existing_object_tag_for_args(&combined_policy, args).await
                || prepared_session_policy_needs_existing_object_tag_for_args(&session_policy, args).await,
            mode: PreparedIamMode::Sts {
                is_owner,
                combined_policy,
                session_policy,
            },
        }
    }

    async fn prepare_service_account_auth(&self, args: &Args<'_>, parent_user: &str) -> PreparedIamAuth {
        let Some(p) = args.claims.get("parent") else {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::Deny,
            };
        };

        if p.as_str() != Some(parent_user) {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::Deny,
            };
        }

        let Some(sa) = args.claims.get(&iam_policy_claim_name_sa()) else {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::Deny,
            };
        };
        let Some(sa_str) = sa.as_str() else {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::Deny,
            };
        };

        let mode = if sa_str == INHERITED_POLICY_TYPE {
            PreparedServicePolicyMode::Inherited
        } else {
            PreparedServicePolicyMode::SessionBound
        };

        let session_policy = prepare_session_policy(args, true);
        let has_verified_federated_policy = args.claims.contains_key(VERIFIED_FEDERATED_POLICY_CLAIM);
        if is_rustfs_oidc_claims(args.claims) && !has_verified_federated_policy {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::TerminalDeny,
            };
        }
        let federated_boundary = if has_verified_federated_policy {
            if !is_valid_verified_federated_policy(args.claims, parent_user) {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::TerminalDeny,
                };
            }
            match federated_policy_boundary(args.claims) {
                Ok(boundary) => boundary,
                Err(_) => {
                    return PreparedIamAuth {
                        needs_existing_object_tag: false,
                        mode: PreparedIamMode::TerminalDeny,
                    };
                }
            }
        } else {
            None
        };
        let bypass_parent_policy = args.account == SITE_REPLICATOR_SERVICE_ACCOUNT
            && args
                .claims
                .get(SITE_REPLICATOR_CLAIM)
                .and_then(Value::as_bool)
                .unwrap_or(false)
            && matches!(mode, PreparedServicePolicyMode::SessionBound)
            && matches!(session_policy, PreparedSessionPolicy::Policy(_));

        let is_owner = !is_rustfs_oidc_claims(args.claims) && crate::is_root_access_key(parent_user);
        let role_arn = args.get_role_arn();

        let svc_policies = if is_owner || bypass_parent_policy || has_verified_federated_policy {
            Vec::new()
        } else if role_arn.is_some() {
            let Ok(arn) = ARN::parse(role_arn.unwrap_or_default()) else {
                tracing::warn!(
                    parent_user = %parent_user,
                    role_arn = ?role_arn,
                    "prepare_service_account_auth: invalid role ARN in service account claims"
                );
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::Deny,
                };
            };
            MappedPolicy::new(self.roles_map.get(&arn).map_or_else(String::default, |v| v.clone()).as_str()).to_slice()
        } else {
            let Ok(policies) = self.store.policy_db_get(parent_user, args.groups).await else {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::Deny,
                };
            };
            policies
        };

        if !is_owner && !bypass_parent_policy && !has_verified_federated_policy && svc_policies.is_empty() {
            return PreparedIamAuth {
                needs_existing_object_tag: false,
                mode: PreparedIamMode::Deny,
            };
        }

        let combined_policy = if is_owner || bypass_parent_policy {
            Policy::default()
        } else if has_verified_federated_policy {
            let Ok(Some((_, policy))) = self.verified_federated_policy(args.claims, parent_user, args.groups).await else {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::TerminalDeny,
                };
            };
            policy
        } else {
            let (a, c) = self.store.merge_policies(&svc_policies.join(",")).await;
            if a.is_empty() {
                return PreparedIamAuth {
                    needs_existing_object_tag: false,
                    mode: PreparedIamMode::Deny,
                };
            }
            c
        };
        let needs_existing_object_tag = policy_needs_existing_object_tag_for_args(&combined_policy, args).await
            || match &federated_boundary {
                Some(policy) => policy_needs_existing_object_tag_for_args(policy, args).await,
                None => false,
            }
            || matches!(mode, PreparedServicePolicyMode::SessionBound)
                && prepared_session_policy_needs_existing_object_tag_for_args(&session_policy, args).await;

        PreparedIamAuth {
            needs_existing_object_tag,
            mode: PreparedIamMode::ServiceAccount {
                is_owner,
                bypass_parent_policy,
                parent_user: parent_user.to_string(),
                combined_policy,
                federated_boundary,
                mode,
                session_policy,
            },
        }
    }

    /// Authorize one concrete S3 or S3 Vectors action using identity and resource policies.
    ///
    /// The caller supplies a verified access key and claims, current action conditions,
    /// and a successfully loaded bucket policy. `None` means the resource has no policy.
    /// Each additional action must be authorized separately.
    /// For this entry point, `args.is_owner` is a trusted fact from the owning
    /// server: the verified identity or its verified parent is that server's root.
    /// A derived identity still requires its current IAM record and all boundaries.
    /// Direct root requests have no token claims. Ordinary S3 entry points retain
    /// their existing interpretation of `Args::is_owner`.
    /// Explicit denials and applicable session/federation boundaries take precedence
    /// over either grant. OPA decisions and restricted plugin credentials cannot be
    /// supplemented by a resource grant. This method does not query ordinary S3 tags.
    ///
    /// # Errors
    /// Returns an error for invalid request shapes, inactive identities or parents,
    /// unreadable attached policies, malformed claims, and unavailable policy plugins.
    /// Provider request failures retain the existing OPA `Ok(false)` behavior.
    pub async fn is_allowed_with_resource_policy(
        &self,
        args: &Args<'_>,
        resource_policy: Option<&rustfs_policy::policy::BucketPolicy>,
    ) -> Result<bool> {
        self.evaluate_with_resource_policy(args, resource_policy, false, None).await
    }

    /// Reports whether one concrete action might be allowed somewhere in the
    /// bucket, including prefix-scoped object grants, while retaining explicit
    /// bucket-wide denies and identity/bucket-policy boundaries. Callers must
    /// still authorize an exact target before executing an operation.
    pub async fn is_allowed_potential_with_resource_policy(
        &self,
        args: &Args<'_>,
        resource_policy: Option<&rustfs_policy::policy::BucketPolicy>,
    ) -> Result<bool> {
        self.evaluate_with_resource_policy(args, resource_policy, true, None).await
    }

    /// Prepares identity and boundary context once for repeated resource-policy checks.
    pub async fn prepare_resource_policy_auth_for_args(&self, args: &Args<'_>) -> Result<PreparedResourcePolicyAuth> {
        let plugin = Self::policy_plugin_state().await;
        let resolve_identity = matches!(plugin, PolicyPluginState::Disabled);
        let auth = self.prepare_resource_policy_auth(args, resolve_identity).await?;
        Ok(PreparedResourcePolicyAuth { auth, resolve_identity })
    }

    /// Authorizes one concrete S3 or S3 Vectors action using previously prepared policy auth.
    pub async fn is_allowed_with_prepared_resource_policy(
        &self,
        prepared: &PreparedResourcePolicyAuth,
        args: &Args<'_>,
        resource_policy: Option<&rustfs_policy::policy::BucketPolicy>,
    ) -> Result<bool> {
        self.evaluate_with_resource_policy(args, resource_policy, false, Some(prepared))
            .await
    }

    /// Reports potential bucket access using previously prepared policy auth.
    pub async fn is_allowed_potential_with_prepared_resource_policy(
        &self,
        prepared: &PreparedResourcePolicyAuth,
        args: &Args<'_>,
        resource_policy: Option<&rustfs_policy::policy::BucketPolicy>,
    ) -> Result<bool> {
        self.evaluate_with_resource_policy(args, resource_policy, true, Some(prepared))
            .await
    }

    async fn evaluate_with_resource_policy(
        &self,
        args: &Args<'_>,
        resource_policy: Option<&rustfs_policy::policy::BucketPolicy>,
        potential: bool,
        prepared: Option<&PreparedResourcePolicyAuth>,
    ) -> Result<bool> {
        use rustfs_policy::policy::action::{Action, S3Action, S3VectorsAction};
        use rustfs_policy::policy::probe::{
            bucket_policy_action_potential, bucket_policy_blocks_action_potential, policy_action_potential,
            policy_blocks_action_potential,
        };
        use rustfs_policy::policy::{BucketPolicyArgs, Validator};

        let concrete_action = match args.action {
            Action::S3Action(action) => action != S3Action::AllActions,
            Action::S3VectorsAction(action) => action != S3VectorsAction::AllActions,
            _ => false,
        };
        if args.account.is_empty()
            || args.deny_only
            || !concrete_action
            || (potential && matches!(args.action, Action::S3VectorsAction(_)))
        {
            return Err(IamError::InvalidArgument);
        }
        let shape_args = Args {
            is_owner: false,
            deny_only: true,
            ..args.clone()
        };
        if !Policy::default().is_allowed(&shape_args).await {
            return Err(IamError::InvalidArgument);
        }
        if let Some(policy) = resource_policy
            && let Err(error) = policy.is_valid()
        {
            let tolerated = matches!(args.action, Action::S3Action(_))
                && matches!(
                    &error,
                    rustfs_policy::error::Error::PolicyError(rustfs_policy::policy::Error::KmsUnsupportedInBucketPolicy)
                );
            if !tolerated {
                return Err(error.into());
            }
            for statement in &policy.statements {
                if let Err(statement_error) = statement.is_valid()
                    && !matches!(
                        statement_error,
                        rustfs_policy::error::Error::PolicyError(rustfs_policy::policy::Error::KmsUnsupportedInBucketPolicy)
                    )
                {
                    return Err(statement_error.into());
                }
            }
        }

        let plugin = Self::policy_plugin_state().await;
        let marked = args.claims.contains_key(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM);
        if marked && (!matches!(plugin, PolicyPluginState::Disabled) || !self.active_plugin_attempt(args.claims).await) {
            return Err(IamError::IAMActionNotAllowed);
        }
        let resolve_identity = matches!(plugin, PolicyPluginState::Disabled);
        let fresh_auth = if prepared.is_some_and(|prepared| prepared.resolve_identity == resolve_identity) {
            None
        } else {
            Some(self.prepare_resource_policy_auth(args, resolve_identity).await?)
        };
        let auth = match prepared {
            Some(prepared) if prepared.resolve_identity == resolve_identity => &prepared.auth,
            _ => fresh_auth.as_ref().ok_or(IamError::IAMActionNotAllowed)?,
        };
        if !auth.direct_owner && matches!(plugin, PolicyPluginState::Initializing | PolicyPluginState::Failed) {
            return Err(IamError::IamSysNotInitialized);
        }
        let effective_args = Args {
            groups: &auth.groups,
            is_owner: false,
            ..args.clone()
        };
        // Per AWS S3, the owner (root or parent=root) may bypass an explicit bucket-policy
        // Deny only for the bucket policy APIs so a misconfigured policy stays recoverable.
        let owner_bypass_policy_deny = auth.owner_can_bypass_policy_deny
            && matches!(
                effective_args.action,
                Action::S3Action(
                    S3Action::GetBucketPolicyAction | S3Action::PutBucketPolicyAction | S3Action::DeleteBucketPolicyAction
                )
            );
        let bucket_args = BucketPolicyArgs {
            account: effective_args.account,
            groups: effective_args.groups,
            action: effective_args.action,
            bucket: effective_args.bucket,
            object: effective_args.object,
            conditions: effective_args.conditions,
            is_owner: true,
        };
        if let Some(policy) = resource_policy
            && !owner_bypass_policy_deny
        {
            if potential {
                if bucket_policy_blocks_action_potential(
                    policy,
                    &BucketPolicyArgs {
                        is_owner: false,
                        ..bucket_args.clone()
                    },
                )
                .await
                {
                    return Ok(false);
                }
                if let Some(parent) = auth.resource_deny_parent.as_deref()
                    && bucket_policy_blocks_action_potential(
                        policy,
                        &BucketPolicyArgs {
                            account: parent,
                            is_owner: false,
                            ..bucket_args.clone()
                        },
                    )
                    .await
                {
                    return Ok(false);
                }
            } else {
                if !policy.is_allowed(&bucket_args).await {
                    return Ok(false);
                }
                if let Some(parent) = auth.resource_deny_parent.as_deref()
                    && !policy
                        .is_allowed(&BucketPolicyArgs {
                            account: parent,
                            ..bucket_args.clone()
                        })
                        .await
                {
                    return Ok(false);
                }
            }
        }
        for boundary in &auth.boundaries {
            let boundary_allowed = if potential {
                policy_action_potential(boundary, &effective_args).await
            } else {
                boundary.is_allowed(&effective_args).await
            };
            if !boundary_allowed {
                return if marked {
                    Err(IamError::IAMActionNotAllowed)
                } else {
                    Ok(false)
                };
            }
        }

        if !auth.direct_owner {
            match plugin {
                PolicyPluginState::Ready(client) => {
                    if matches!(effective_args.action, Action::S3Action(_)) {
                        return Ok(self.opa_decision(&effective_args, None).await?.unwrap_or(false));
                    }
                    return Ok(client.is_allowed(&effective_args).await);
                }
                PolicyPluginState::Initializing | PolicyPluginState::Failed => return Err(IamError::IamSysNotInitialized),
                PolicyPluginState::Disabled => {}
            }
        }

        let identity_args = Args {
            account: auth.parent_account.as_deref().unwrap_or(effective_args.account),
            ..effective_args
        };
        if !potential
            && !auth
                .identity_policy
                .is_allowed(&Args {
                    deny_only: true,
                    ..identity_args.clone()
                })
                .await
        {
            return if marked {
                Err(IamError::IAMActionNotAllowed)
            } else {
                Ok(false)
            };
        }
        if potential && policy_blocks_action_potential(&auth.identity_policy, &identity_args).await {
            return if marked {
                Err(IamError::IAMActionNotAllowed)
            } else {
                Ok(false)
            };
        }
        let identity_allowed = auth.owner
            || if potential {
                policy_action_potential(&auth.identity_policy, &identity_args).await
            } else {
                auth.identity_policy.is_allowed(&identity_args).await
            };
        if marked && !identity_allowed {
            return Err(IamError::IAMActionNotAllowed);
        }
        if identity_allowed {
            return Ok(true);
        }
        let resource_allowed = match resource_policy {
            Some(policy) => {
                let allowed = if potential {
                    bucket_policy_action_potential(
                        policy,
                        &BucketPolicyArgs {
                            is_owner: false,
                            ..bucket_args.clone()
                        },
                    )
                    .await
                } else {
                    policy
                        .is_allowed(&BucketPolicyArgs {
                            is_owner: false,
                            ..bucket_args.clone()
                        })
                        .await
                };
                if allowed {
                    true
                } else if let Some(parent) = auth.resource_allow_parent.as_deref() {
                    let parent_args = BucketPolicyArgs {
                        account: parent,
                        is_owner: false,
                        ..bucket_args
                    };
                    if potential {
                        bucket_policy_action_potential(policy, &parent_args).await
                    } else {
                        policy.is_allowed(&parent_args).await
                    }
                } else {
                    false
                }
            }
            None => false,
        };
        Ok(resource_allowed)
    }

    /// Authorize one concrete S3 Express action using identity policies, optional directory bucket
    /// policy, and optional directory access point policy.
    ///
    /// Enforces the same security invariants as [`Self::is_allowed_with_resource_policy`]:
    /// - Explicit `Deny` in either the directory bucket policy or the access point policy is
    ///   evaluated for both the caller access key and `auth.resource_deny_parent` (so service
    ///   accounts and STS sessions cannot bypass parent-level explicit denies).
    /// - Session policies (`sessionPolicy`) and federated policy boundaries
    ///   (`FEDERATED_POLICY_BOUNDARY_CLAIM`) must allow before either an identity grant or a
    ///   directory bucket policy grant can authorize the request.
    /// - OPA policy plugin decisions and restricted plugin credentials cannot be bypassed by a
    ///   resource-policy grant.
    /// - Control-plane actions (`action != CreateSessionAction`) require an identity grant; a
    ///   directory bucket policy may only grant `CreateSessionAction` while enforcing explicit
    ///   `Deny` across all bucket-scoped actions.
    /// - When an access point policy is present, it must also delegate (`Allow`) to the caller or
    ///   its eligible parent user.
    pub async fn is_allowed_with_express_policies(
        &self,
        args: &Args<'_>,
        bucket_policy: Option<(&str, &rustfs_policy::policy::BucketPolicy)>,
        access_point_policy: Option<(&str, &rustfs_policy::policy::BucketPolicy)>,
    ) -> Result<bool> {
        use rustfs_policy::policy::action::{Action, S3ExpressAction};
        use rustfs_policy::policy::{BucketPolicyArgs, Validator};

        if args.account.is_empty()
            || args.deny_only
            || !matches!(args.action, Action::S3ExpressAction(action) if action != S3ExpressAction::AllActions)
        {
            return Err(IamError::InvalidArgument);
        }
        let shape_args = Args {
            is_owner: false,
            deny_only: true,
            ..args.clone()
        };
        if !Policy::default().is_allowed(&shape_args).await {
            return Err(IamError::InvalidArgument);
        }
        if let Some((_, policy)) = bucket_policy {
            policy.is_valid()?;
        }
        if let Some((_, policy)) = access_point_policy {
            policy.is_valid()?;
        }

        let plugin = Self::policy_plugin_state().await;
        let marked = args.claims.contains_key(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM);
        if marked && !matches!(plugin, PolicyPluginState::Disabled) {
            return Err(IamError::IAMActionNotAllowed);
        }
        let auth = self
            .prepare_resource_policy_auth(args, matches!(plugin, PolicyPluginState::Disabled))
            .await?;
        if !auth.direct_owner && matches!(plugin, PolicyPluginState::Initializing | PolicyPluginState::Failed) {
            return Err(IamError::IamSysNotInitialized);
        }
        let effective_args = Args {
            groups: &auth.groups,
            is_owner: false,
            ..args.clone()
        };

        for (target, policy) in bucket_policy.into_iter().chain(access_point_policy) {
            let deny_args = BucketPolicyArgs {
                account: effective_args.account,
                groups: effective_args.groups,
                action: effective_args.action,
                bucket: target,
                object: effective_args.object,
                conditions: effective_args.conditions,
                is_owner: true,
            };
            if !policy.is_allowed(&deny_args).await {
                return Ok(false);
            }
            if let Some(parent) = auth.resource_deny_parent.as_deref()
                && !policy
                    .is_allowed(&BucketPolicyArgs {
                        account: parent,
                        ..deny_args
                    })
                    .await
            {
                return Ok(false);
            }
        }

        for boundary in &auth.boundaries {
            if !boundary.is_allowed(&effective_args).await {
                return if marked {
                    Err(IamError::IAMActionNotAllowed)
                } else {
                    Ok(false)
                };
            }
        }

        if let Some((ap_target, ap_policy)) = access_point_policy {
            let ap_allow_args = BucketPolicyArgs {
                account: effective_args.account,
                groups: effective_args.groups,
                action: effective_args.action,
                bucket: ap_target,
                object: effective_args.object,
                conditions: effective_args.conditions,
                is_owner: false,
            };
            let ap_allowed = if ap_policy.is_allowed(&ap_allow_args).await {
                true
            } else if let Some(parent) = auth.resource_allow_parent.as_deref() {
                ap_policy
                    .is_allowed(&BucketPolicyArgs {
                        account: parent,
                        ..ap_allow_args
                    })
                    .await
            } else {
                false
            };
            if !ap_allowed {
                return Ok(false);
            }
        }

        if !auth.direct_owner {
            match plugin {
                PolicyPluginState::Ready(client) => return Ok(client.is_allowed(&effective_args).await),
                PolicyPluginState::Initializing | PolicyPluginState::Failed => return Err(IamError::IamSysNotInitialized),
                PolicyPluginState::Disabled => {}
            }
        }

        let identity_args = Args {
            account: auth.parent_account.as_deref().unwrap_or(effective_args.account),
            ..effective_args
        };
        if !auth
            .identity_policy
            .is_allowed(&Args {
                deny_only: true,
                ..identity_args.clone()
            })
            .await
        {
            return if marked {
                Err(IamError::IAMActionNotAllowed)
            } else {
                Ok(false)
            };
        }

        let identity_allowed = auth.owner || auth.identity_policy.is_allowed(&identity_args).await;
        if marked && !identity_allowed {
            return Err(IamError::IAMActionNotAllowed);
        }
        if identity_allowed {
            return Ok(true);
        }
        if args.action != Action::S3ExpressAction(S3ExpressAction::CreateSessionAction) {
            return Ok(false);
        }

        let bp_allowed = match bucket_policy {
            Some((bp_target, bp_policy)) => {
                let bp_allow_args = BucketPolicyArgs {
                    account: effective_args.account,
                    groups: effective_args.groups,
                    action: effective_args.action,
                    bucket: bp_target,
                    object: effective_args.object,
                    conditions: effective_args.conditions,
                    is_owner: false,
                };
                if bp_policy.is_allowed(&bp_allow_args).await {
                    true
                } else if let Some(parent) = auth.resource_allow_parent.as_deref() {
                    bp_policy
                        .is_allowed(&BucketPolicyArgs {
                            account: parent,
                            ..bp_allow_args
                        })
                        .await
                } else {
                    false
                }
            }
            None => false,
        };
        Ok(bp_allowed)
    }

    async fn prepare_resource_policy_auth(&self, args: &Args<'_>, resolve_identity: bool) -> Result<ResourcePolicyAuth> {
        let current_identity = self.store.get_user(args.account).await;
        let marked = args.claims.contains_key(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM);
        let derived_claims = args.claims.contains_key("parent")
            || args.claims.contains_key(SESSION_POLICY_NAME)
            || args.claims.contains_key(SESSION_POLICY_NAME_EXTRACTED)
            || args.claims.contains_key(VERIFIED_FEDERATED_POLICY_CLAIM)
            || args.claims.contains_key(FEDERATED_POLICY_BOUNDARY_CLAIM)
            || args.claims.contains_key(&iam_policy_claim_name_sa())
            || args.claims.contains_key(SITE_REPLICATOR_CLAIM)
            || args.claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM)
            || args.claims.contains_key(OIDC_EXPLICIT_POLICIES_CLAIM)
            || args.claims.contains_key("roleArn")
            || args.claims.get("iss").and_then(Value::as_str) == Some("rustfs-oidc")
            || is_rustfs_oidc_claims(args.claims);
        let direct_owner = args.is_owner
            && !marked
            && !derived_claims
            && current_identity.as_ref().is_none_or(|identity| {
                identity.credentials.parent_user.is_empty()
                    && !identity.credentials.is_service_account()
                    && identity.credentials.session_token.is_empty()
            });
        if direct_owner {
            return Ok(ResourcePolicyAuth {
                identity_policy: Policy::default(),
                owner: true,
                owner_can_bypass_policy_deny: true,
                direct_owner: true,
                parent_account: None,
                resource_deny_parent: None,
                resource_allow_parent: None,
                boundaries: Vec::new(),
                groups: self.resource_policy_groups(args.groups, args.account),
            });
        }
        let identity = match current_identity {
            Some(identity) => identity,
            None => {
                if is_loadable_iam_record_name(args.account) {
                    self.store.load_user(args.account).await?;
                }
                match self.store.get_user(args.account).await {
                    Some(identity) => identity,
                    None if !resolve_identity && !derived_claims => {
                        return Ok(ResourcePolicyAuth {
                            identity_policy: Policy::default(),
                            owner: false,
                            owner_can_bypass_policy_deny: false,
                            direct_owner: false,
                            parent_account: None,
                            resource_deny_parent: None,
                            resource_allow_parent: None,
                            boundaries: Vec::new(),
                            groups: self.resource_policy_groups(args.groups, args.account),
                        });
                    }
                    None => return Err(IamError::IAMActionNotAllowed),
                }
            }
        };
        if !identity.credentials.is_valid() {
            return Err(IamError::IAMActionNotAllowed);
        }
        let service_account = identity.credentials.is_service_account();
        let temporary = identity.credentials.is_temp() && !service_account;
        // A server-scoped root may differ from the process root and has no regular user record.
        if temporary
            && (!args.is_owner || identity.sts_generation.is_some())
            && !self.sts_generation_is_current(&identity).await?
        {
            return Err(IamError::IAMActionNotAllowed);
        }
        let credential = identity.credentials;
        if marked && (!temporary || args.claims.get(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM) != Some(&Value::Bool(true))) {
            return Err(IamError::IAMActionNotAllowed);
        }

        if !service_account && !temporary {
            if !credential.parent_user.is_empty() || args.claims.contains_key("parent") {
                return Err(IamError::InvalidArgument);
            }
            if args.is_owner {
                return Err(IamError::InvalidArgument);
            }
            let groups = self.resource_policy_groups(&credential.groups, args.account);
            let identity_policy = if resolve_identity {
                let names = self.store.policy_db_get_checked(args.account, &groups).await?;
                self.store.merge_policies_checked(&names).await?
            } else {
                Policy::default()
            };
            return Ok(ResourcePolicyAuth {
                identity_policy,
                owner: false,
                owner_can_bypass_policy_deny: false,
                direct_owner: false,
                parent_account: None,
                resource_deny_parent: None,
                resource_allow_parent: None,
                boundaries: Vec::new(),
                groups,
            });
        }

        let parent_user = credential.parent_user.as_str();
        if parent_user.is_empty() || args.claims.get("parent").and_then(Value::as_str) != Some(parent_user) {
            return Err(IamError::InvalidArgument);
        }
        let oidc = is_rustfs_oidc_claims(args.claims);
        if args.claims.get("iss").and_then(Value::as_str) == Some("rustfs-oidc") && !oidc {
            return Err(IamError::InvalidArgument);
        }
        if !service_account && args.claims.contains_key(VERIFIED_FEDERATED_POLICY_CLAIM) && !oidc {
            return Err(IamError::InvalidArgument);
        }
        let federated = if service_account {
            if args.claims.contains_key(VERIFIED_FEDERATED_POLICY_CLAIM) || oidc {
                if !is_valid_verified_federated_policy(args.claims, parent_user) {
                    return Err(IamError::InvalidArgument);
                }
                true
            } else {
                false
            }
        } else if oidc {
            if !is_verified_or_legacy_federated_session(args.claims, parent_user) {
                return Err(IamError::InvalidArgument);
            }
            true
        } else {
            false
        };
        let owner = args.is_owner && !federated;
        let parent = if federated || owner {
            None
        } else {
            Some(self.resource_policy_identity(parent_user).await?)
        };
        let claim_groups = parent
            .as_ref()
            .map_or(&credential.groups, |parent| &parent.credentials.groups);
        let groups = self.resource_policy_groups(claim_groups, parent_user);
        let mut boundaries = Vec::new();
        let session_bound = if service_account {
            match args.claims.get(&iam_policy_claim_name_sa()).and_then(Value::as_str) {
                Some(INHERITED_POLICY_TYPE) => false,
                Some(EMBEDDED_POLICY_TYPE) => true,
                _ => return Err(IamError::InvalidArgument),
            }
        } else {
            true
        };
        if session_bound {
            let session = checked_resource_session_policy(args.claims)?;
            if (service_account || marked) && session.is_none() {
                return Err(IamError::InvalidArgument);
            }
            boundaries.extend(session);
        }
        if service_account && federated {
            boundaries.extend(federated_policy_boundary(args.claims)?);
        }
        let bypass_parent_policy = service_account
            && args.account == SITE_REPLICATOR_SERVICE_ACCOUNT
            && args.claims.get(SITE_REPLICATOR_CLAIM).and_then(Value::as_bool) == Some(true)
            && session_bound;
        let claim_names = checked_resource_claim_policy_names(args.claims)?;
        if federated && (service_account || is_verified_federated_session(args.claims, parent_user)) && claim_names.is_empty() {
            return Err(IamError::InvalidArgument);
        }
        let role_arn = match args.claims.get("roleArn") {
            Some(Value::String(value)) => Some(ARN::parse(value).map_err(|_| IamError::InvalidArgument)?),
            Some(_) => return Err(IamError::InvalidArgument),
            None => None,
        };
        let role_arn_present = role_arn.is_some();
        let identity_policy = if !resolve_identity || owner || bypass_parent_policy {
            Policy::default()
        } else if federated {
            self.verified_federated_policy(args.claims, parent_user, &credential.groups)
                .await?
                .ok_or(IamError::InvalidArgument)?
                .1
        } else {
            let names = if let Some(arn) = role_arn {
                let mapped = self.roles_map.get(&arn).ok_or(IamError::IAMActionNotAllowed)?;
                let names = MappedPolicy::new(mapped).to_slice();
                if temporary && names.is_empty() { claim_names } else { names }
            } else {
                let mapped = self.store.policy_db_get_checked(parent_user, &groups).await?;
                if temporary && mapped.is_empty() { claim_names } else { mapped }
            };
            self.store.merge_policies_checked(&names).await?
        };
        let distinct_parent = (!parent_user.is_empty() && parent_user != args.account).then(|| parent_user.to_owned());
        // Only an unbounded root credential may bypass an explicit bucket-policy Deny for the
        // bucket policy APIs. Root-derived sessions bounded by a session policy or policy
        // boundary, and the site-replicator parent-policy bypass, must still honor it.
        let owner_can_bypass_policy_deny = owner && boundaries.is_empty();
        Ok(ResourcePolicyAuth {
            identity_policy,
            owner: owner || bypass_parent_policy,
            owner_can_bypass_policy_deny,
            direct_owner: false,
            parent_account: service_account.then(|| parent_user.to_owned()),
            resource_deny_parent: distinct_parent.clone(),
            resource_allow_parent: (!federated && !role_arn_present).then_some(distinct_parent).flatten(),
            boundaries,
            groups,
        })
    }

    async fn resource_policy_identity(&self, access_key: &str) -> Result<UserIdentity> {
        let identity = match self.store.get_user(access_key).await {
            Some(identity) => identity,
            None => {
                self.store.load_user(access_key).await?;
                self.store.get_user(access_key).await.ok_or(IamError::IAMActionNotAllowed)?
            }
        };
        if !identity.credentials.is_valid() {
            return Err(IamError::IAMActionNotAllowed);
        }
        Ok(identity)
    }

    fn resource_policy_groups(&self, credential_groups: &Option<Vec<String>>, membership_user: &str) -> Option<Vec<String>> {
        // Local membership is maintained independently of persisted credential claims.
        // Derived local identities call this with their current parent, so a group
        // removed after session issuance does not survive through copied STS groups.
        let mut groups = credential_groups.clone().unwrap_or_default();
        groups.extend(self.user_group_memberships(membership_user));
        groups.sort_unstable();
        groups.dedup();
        (!groups.is_empty()).then_some(groups)
    }

    pub async fn is_allowed(&self, args: &Args<'_>) -> bool {
        let prepared = self.prepare_auth(args).await;
        self.eval_prepared(&prepared, args).await
    }

    /// Check if the underlying store is ready
    pub fn is_ready(&self) -> bool {
        self.store.is_ready()
    }
}

fn opa_bucket_tag_conditions(
    conditions: &HashMap<String, Vec<String>>,
    tags: HashMap<String, String>,
) -> Cow<'_, HashMap<String, Vec<String>>> {
    // Conditions may originate in headers, claims or another resource's
    // authorization. Only the addressed bucket supplies this namespace.
    let is_bucket_tag = |key: &str| {
        let namespace = key.split('/').next().unwrap_or_default();
        namespace.eq_ignore_ascii_case("ExistingBucketTag") || namespace.eq_ignore_ascii_case("s3:ExistingBucketTag")
    };
    if tags.is_empty() && !conditions.keys().any(|key| is_bucket_tag(key)) {
        return Cow::Borrowed(conditions);
    }

    let mut conditions = conditions.clone();
    conditions.retain(|key, _| !is_bucket_tag(key));
    conditions.reserve(tags.len());
    for (key, value) in tags {
        conditions.insert(format!("ExistingBucketTag/{key}"), vec![value]);
    }
    Cow::Owned(conditions)
}

async fn prepared_session_policy_needs_existing_object_tag_for_args(policy: &PreparedSessionPolicy, args: &Args<'_>) -> bool {
    match policy {
        PreparedSessionPolicy::Policy(p) => policy_needs_existing_object_tag_for_args(p, args).await,
        PreparedSessionPolicy::None | PreparedSessionPolicy::DenyAll => false,
    }
}

async fn prepared_session_policy_needs_multipart_sse_conditions_for_args(
    policy: &PreparedSessionPolicy,
    args: &Args<'_>,
) -> bool {
    match policy {
        PreparedSessionPolicy::Policy(p) => policy_needs_multipart_sse_conditions_for_args(p, args).await,
        PreparedSessionPolicy::None | PreparedSessionPolicy::DenyAll => false,
    }
}

fn self_service_deny_check(args: &Args<'_>) -> bool {
    use rustfs_policy::policy::action::{Action, AdminAction};
    args.deny_only
        && matches!(
            args.action,
            Action::AdminAction(
                AdminAction::ChangeOwnPasswordAdminAction
                    | AdminAction::CreateUserAdminAction
                    | AdminAction::ManageOwnMFAAdminAction
                    | AdminAction::ListServiceAccountsAdminAction
                    | AdminAction::RemoveServiceAccountAdminAction
            )
        )
}

fn prepare_session_policy(args: &Args<'_>, empty_is_none: bool) -> PreparedSessionPolicy {
    let Some(policy_str) = extract_session_policy_text(args.claims) else {
        if self_service_deny_check(args)
            && (args.claims.contains_key(SESSION_POLICY_NAME) || args.claims.contains_key(SESSION_POLICY_NAME_EXTRACTED))
        {
            return PreparedSessionPolicy::DenyAll;
        }
        return PreparedSessionPolicy::None;
    };

    let Ok(sub_policy) = Policy::from_stored_json(policy_str.as_bytes()) else {
        return PreparedSessionPolicy::DenyAll;
    };

    if sub_policy.validate().is_err() {
        return PreparedSessionPolicy::DenyAll;
    }
    if empty_is_none {
        if sub_policy.version.is_empty() && sub_policy.statements.is_empty() && sub_policy.id.is_empty() {
            return PreparedSessionPolicy::None;
        }
        return PreparedSessionPolicy::Policy(sub_policy);
    }

    if sub_policy.version.is_empty() {
        return PreparedSessionPolicy::DenyAll;
    }

    PreparedSessionPolicy::Policy(sub_policy)
}

/// Whether `claims` carry a session policy (`sessionPolicy` or
/// `sessionPolicy-extracted`) that restricts the credential relative to its
/// parent identity.
pub fn claims_have_session_policy(claims: &HashMap<String, Value>) -> bool {
    claims.contains_key(SESSION_POLICY_NAME) || claims.contains_key(SESSION_POLICY_NAME_EXTRACTED)
}

/// Whether `claims` carry any per-credential policy restriction: either a
/// session policy or a persisted federated policy boundary.
pub fn claims_have_policy_boundary(claims: &HashMap<String, Value>) -> bool {
    claims_have_session_policy(claims) || claims.contains_key(FEDERATED_POLICY_BOUNDARY_CLAIM)
}

// These bytes come from an existing credential. New session policies are
// checked by the request parser before issuance.
fn validate_session_policy_bytes(bytes: &[u8]) -> Result<Policy> {
    if bytes.len() > MAX_SVCSESSION_POLICY_SIZE {
        return Err(IamError::PolicyTooLarge);
    }
    let policy = Policy::from_stored_json(bytes)?;
    policy.validate()?;
    if policy.version.is_empty() {
        return Err(IamError::InvalidArgument);
    }
    Ok(policy)
}

fn decode_session_policy(encoded: &str) -> Result<Policy> {
    let bytes = base64_simd::URL_SAFE_NO_PAD.decode_to_vec(encoded.as_bytes())?;
    validate_session_policy_bytes(&bytes)
}

fn validate_strict_session_policy_bytes(bytes: &[u8]) -> Result<Policy> {
    if bytes.len() > MAX_SVCSESSION_POLICY_SIZE {
        return Err(IamError::PolicyTooLarge);
    }
    let policy = Policy::parse_config(bytes)?;
    if policy.version.is_empty() {
        return Err(IamError::InvalidArgument);
    }
    Ok(policy)
}

fn decode_strict_session_policy(encoded: &str) -> Result<Policy> {
    let bytes = base64_simd::URL_SAFE_NO_PAD.decode_to_vec(encoded.as_bytes())?;
    validate_strict_session_policy_bytes(&bytes)
}

/// Strictly validate policy-carrying claims (`sessionPolicy`,
/// `sessionPolicy-extracted`, and `x-rustfs-internal-federated-boundary`)
/// supplied by untrusted callers such as IAM archive imports.
///
/// # Errors
/// Rejects malformed, oversized, versionless, or deprecated-operator policies
/// (such as `NullIfExists`) in any of those claims.
pub fn validate_strict_policy_claims(claims: &HashMap<String, Value>) -> Result<()> {
    for key in [SESSION_POLICY_NAME, FEDERATED_POLICY_BOUNDARY_CLAIM] {
        if let Some(value) = claims.get(key) {
            let encoded = value.as_str().ok_or(IamError::InvalidArgument)?;
            decode_strict_session_policy(encoded)?;
        }
    }

    if let Some(value) = claims.get(SESSION_POLICY_NAME_EXTRACTED) {
        let raw = value.as_str().ok_or(IamError::InvalidArgument)?;
        validate_strict_session_policy_bytes(raw.as_bytes())?;
    }

    Ok(())
}

fn creator_session_policy_from_claims(claims: &HashMap<String, Value>) -> Result<Option<String>> {
    match claims.get(SESSION_POLICY_NAME) {
        Some(Value::String(encoded)) => {
            decode_session_policy(encoded)?;
            return Ok(Some(encoded.clone()));
        }
        Some(_) => return Err(IamError::InvalidArgument),
        None => {}
    }

    match claims.get(SESSION_POLICY_NAME_EXTRACTED) {
        Some(Value::String(raw)) => {
            validate_session_policy_bytes(raw.as_bytes())?;
            Ok(Some(base64_simd::URL_SAFE_NO_PAD.encode_to_string(raw.as_bytes())))
        }
        Some(_) => Err(IamError::InvalidArgument),
        None => Ok(None),
    }
}

pub fn is_safe_claim_policy_name(policy: &str) -> bool {
    let mut has_alnum = false;
    for c in policy.bytes() {
        if c.is_ascii_alphanumeric() {
            has_alnum = true;
        } else if !matches!(c, b'_' | b'-' | b':' | b'.') {
            return false;
        }
    }
    has_alnum
}

/// Verified upstream issuer preserved separately from RustFS's session marker.
pub const OIDC_ISSUER_CLAIM: &str = "x-rustfs-internal-oidc-issuer";

pub fn is_rustfs_oidc_claims(claims: &HashMap<String, Value>) -> bool {
    claims.get("iss").and_then(Value::as_str) == Some("rustfs-oidc")
        && claims
            .get("oidc_provider")
            .and_then(Value::as_str)
            .is_some_and(|provider| !provider.is_empty())
        && claims
            .get("sub")
            .and_then(Value::as_str)
            .is_some_and(|subject| !subject.is_empty())
}

pub(crate) fn oidc_provider_matches(credential: &Credentials, provider: &str) -> bool {
    let claims = credential.claims_or_empty();
    is_rustfs_oidc_claims(claims) && claims.get("oidc_provider").and_then(Value::as_str) == Some(provider)
}

fn has_verified_federated_policy(claims: &HashMap<String, Value>) -> bool {
    claims
        .get(VERIFIED_FEDERATED_POLICY_CLAIM)
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

pub fn remove_verified_federated_policy(claims: &mut HashMap<String, Value>) -> bool {
    let removed = claims.remove(VERIFIED_FEDERATED_POLICY_CLAIM).is_some();
    claims.remove(FEDERATED_POLICY_BOUNDARY_CLAIM);
    claims.remove(OIDC_VIRTUAL_PARENT_CLAIM);
    claims.remove(OIDC_EXPLICIT_POLICIES_CLAIM);
    removed
}

fn merge_derived_service_account_claims(
    target_claims: &mut HashMap<String, Value>,
    source_claims: &HashMap<String, Value>,
    verified_federated_policy: Option<HashMap<String, Value>>,
) -> Result<()> {
    if verified_federated_policy.is_some() {
        // Only the parent's signed groups may participate in federated policy resolution.
        target_claims.remove("groups");
    }
    for (key, value) in source_claims {
        if key != "exp" && key != rustfs_policy::policy::variables::MFA_VERIFIED_CLAIM {
            target_claims.insert(key.clone(), value.clone());
        }
    }
    let inherited_verified_policy = remove_verified_federated_policy(target_claims);
    let Some(verified_policy) = verified_federated_policy else {
        return if inherited_verified_policy {
            Err(IamError::IAMActionNotAllowed)
        } else {
            Ok(())
        };
    };
    target_claims.remove(SESSION_POLICY_NAME);
    target_claims.remove(SESSION_POLICY_NAME_EXTRACTED);
    target_claims.extend(verified_policy);
    Ok(())
}

fn is_verified_federated_session(claims: &HashMap<String, Value>, parent_user: &str) -> bool {
    !parent_user.is_empty()
        && is_rustfs_oidc_claims(claims)
        && claims.get("parent").and_then(Value::as_str) == Some(parent_user)
        && claims.get(OIDC_VIRTUAL_PARENT_CLAIM).and_then(Value::as_str) == Some(parent_user)
}

fn is_verified_or_legacy_federated_session(claims: &HashMap<String, Value>, parent_user: &str) -> bool {
    is_verified_federated_session(claims, parent_user)
        || (!claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM)
            && !parent_user.is_empty()
            && is_rustfs_oidc_claims(claims)
            && claims.get("parent").and_then(Value::as_str) == Some(parent_user))
}

fn is_valid_verified_federated_policy(claims: &HashMap<String, Value>, parent_user: &str) -> bool {
    has_verified_federated_policy(claims)
        && is_verified_or_legacy_federated_session(claims, parent_user)
        && claims.get(POLICYNAME).and_then(Value::as_str).is_some_and(|policies| {
            policies
                .split(',')
                .map(str::trim)
                .all(|policy| !policy.is_empty() && is_safe_claim_policy_name(policy))
        })
}

/// Returns `true` when `claims` belong to a verified federated/OIDC service account
/// whose virtual `parent_user` does not exist in built-in IAM `users`.
pub fn is_verified_federated_service_account(claims: &HashMap<String, Value>, parent_user: &str) -> bool {
    is_valid_verified_federated_policy(claims, parent_user)
}

fn federated_policy_boundary(claims: &HashMap<String, Value>) -> Result<Option<Policy>> {
    let Some(boundary) = claims.get(FEDERATED_POLICY_BOUNDARY_CLAIM) else {
        return Ok(None);
    };
    boundary
        .as_str()
        .ok_or(IamError::InvalidArgument)
        .and_then(decode_session_policy)
        .map(Some)
}

fn extract_session_policy_text(claims: &HashMap<String, Value>) -> Option<String> {
    if let Some(policy_str) = claims.get(SESSION_POLICY_NAME_EXTRACTED).and_then(|v| v.as_str()) {
        return Some(policy_str.to_string());
    }

    let encoded = claims.get(SESSION_POLICY_NAME).and_then(|v| v.as_str())?;
    let bytes = base64_simd::URL_SAFE_NO_PAD.decode_to_vec(encoded.as_bytes()).ok()?;
    String::from_utf8(bytes).ok()
}

async fn derived_policy_allowed(policy: &Policy, args: &Args<'_>) -> Result<bool> {
    let allowed = policy.is_allowed(args).await;
    // A bucket policy may supplement a missing Allow, but not override a live OIDC Deny.
    if !allowed
        && is_rustfs_oidc_claims(args.claims)
        && (args.deny_only
            || !policy
                .is_allowed(&Args {
                    deny_only: true,
                    ..args.clone()
                })
                .await)
    {
        return Err(Error::IAMActionNotAllowed);
    }
    Ok(allowed)
}

async fn evaluate_prepared_session_policy(policy: &PreparedSessionPolicy, args: &Args<'_>) -> Option<bool> {
    match policy {
        PreparedSessionPolicy::None => None,
        PreparedSessionPolicy::DenyAll => Some(false),
        PreparedSessionPolicy::Policy(p) => {
            let mut session_policy_args = args.clone();
            session_policy_args.is_owner = false;
            // Self-service checks ask whether an explicit session-policy Deny
            // applies. They must not require an unrelated Allow statement.
            session_policy_args.deny_only = args.deny_only;
            Some(p.is_allowed(&session_policy_args).await)
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct NewServiceAccountOpts {
    pub session_policy: Option<Policy>,
    pub access_key: String,
    pub secret_key: String,
    pub name: Option<String>,
    pub description: Option<String>,
    pub expiration: Option<OffsetDateTime>,
    pub allow_site_replicator_account: bool,
    pub claims: Option<HashMap<String, Value>>,
    /// Status the account is created with (`enabled` / `disabled` or the
    /// stored `on` / `off` flags); `None` creates it enabled. Site
    /// replication passes the source account's status so a disabled account
    /// is never enabled on the peer, not even transiently (backlog#2289).
    pub status: Option<String>,
}

pub struct UpdateServiceAccountOpts {
    pub session_policy: Option<Policy>,
    pub secret_key: Option<String>,
    pub name: Option<String>,
    pub description: Option<String>,
    pub expiration: Option<OffsetDateTime>,
    pub status: Option<String>,
    /// Rebind the account to a different parent.
    ///
    /// Only site replication sets this, and only to repair an account left pointing at a
    /// parent that a root-credential change invalidated. Rebinding an arbitrary service
    /// account would let it inherit another user's policies, so it is gated behind
    /// `allow_site_replicator_account` in the same way the account itself is.
    pub parent_user: Option<String>,
    pub allow_site_replicator_account: bool,
}

fn extract_session_policy_claim(mut claims: HashMap<String, Value>) -> Result<HashMap<String, Value>> {
    if let Some(session_policy) = claims.get(SESSION_POLICY_NAME) {
        let policy_str = session_policy.as_str().unwrap_or_default();
        let policy = base64_simd::URL_SAFE_NO_PAD
            .decode_to_vec(policy_str.as_bytes())
            .map_err(|e| Error::other(format!("base64 decode err {e}")))?;
        claims.insert(
            SESSION_POLICY_NAME_EXTRACTED.to_string(),
            Value::String(String::from_utf8(policy).map_err(|e| Error::other(format!("utf8 decode err {e}")))?),
        );
    }
    Ok(claims)
}

pub fn get_claims_from_token_with_secret(token: &str, secret: &str) -> Result<HashMap<String, Value>> {
    let claims = extract_claims::<HashMap<String, Value>>(token, secret)
        .map_err(|e| Error::other(format!("extract claims err {e}")))?
        .claims;
    extract_session_policy_claim(claims)
}

pub fn get_claims_from_token_with_secret_allow_missing_exp(token: &str, secret: &str) -> Result<HashMap<String, Value>> {
    let claims = extract_claims_allow_missing_exp::<HashMap<String, Value>>(token, secret)
        .map_err(|e| Error::other(format!("extract claims err {e}")))?
        .claims;
    extract_session_policy_claim(claims)
}

/// Decode a signed service-account token for administrative inspection and
/// repair, including tokens whose `exp` claim has elapsed. Signature
/// verification is preserved; never use this helper to authenticate a request.
pub fn get_claims_from_token_with_secret_allow_expired(token: &str, secret: &str) -> Result<HashMap<String, Value>> {
    let claims = extract_claims_allow_expired::<HashMap<String, Value>>(token, secret)
        .map_err(|e| Error::other(format!("extract claims err {e}")))?
        .claims;
    extract_session_policy_claim(claims)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::{Cache, CacheEntity};
    use crate::error::Error;
    use crate::manager::get_default_policies;
    use crate::store::{GroupChange, GroupEdit, GroupInfo, GroupRecord, MappedPolicy, Store, UserType};
    use rustfs_credentials::{Credentials, init_global_action_credentials};
    use rustfs_policy::auth::{UserIdentity, get_new_credentials_with_metadata};
    use rustfs_policy::policy::Args;

    #[test]
    fn service_account_credentials_strip_the_session_only_mfa_claim() {
        use rustfs_policy::policy::variables::{MFA_VERIFIED_CLAIM, multi_factor_auth_present};

        let opts = NewServiceAccountOpts {
            session_policy: None,
            access_key: String::new(),
            secret_key: String::new(),
            name: None,
            description: None,
            expiration: None,
            allow_site_replicator_account: false,
            claims: Some(HashMap::from([
                (MFA_VERIFIED_CLAIM.to_string(), Value::Bool(true)),
                ("custom".to_string(), Value::String("value".to_string())),
            ])),
            status: None,
        };
        let created = IamSys::<StsTestMockStore>::service_account_credentials("parent-user", None, opts)
            .expect("service account credentials build");
        let claims = get_claims_from_token_with_secret_allow_missing_exp(&created.session_token, &created.secret_key)
            .expect("decode service account claims");
        assert!(!claims.contains_key(MFA_VERIFIED_CLAIM), "static accounts never persist the MFA marker");
        assert_eq!(claims.get("custom"), Some(&Value::String("value".to_string())));
        assert!(!multi_factor_auth_present(&claims));

        let mut target = HashMap::new();
        let source = HashMap::from([
            ("exp".to_string(), Value::Number(4_102_444_800u64.into())),
            (MFA_VERIFIED_CLAIM.to_string(), Value::Bool(true)),
            ("parent".to_string(), Value::String("parent-user".to_string())),
        ]);
        merge_derived_service_account_claims(&mut target, &source, None).expect("derived claims merge");
        assert!(!target.contains_key("exp"));
        assert!(
            !target.contains_key(MFA_VERIFIED_CLAIM),
            "derived service accounts drop the source MFA marker"
        );
        assert!(!multi_factor_auth_present(&target));
    }

    #[test]
    #[allow(deprecated)]
    fn deprecated_list_polices_api_is_available() {
        let _ = IamSys::<StsTestMockStore>::list_polices;
    }
    use rustfs_policy::policy::action::{Action, AdminAction, S3Action, StsAction};
    use rustfs_policy::policy::policy_uses_existing_object_tag_conditions;
    use serde_json::Value;
    use serial_test::serial;
    use std::{
        collections::{HashMap, HashSet},
        sync::{Arc, Mutex},
    };
    use time::OffsetDateTime;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::TcpListener;

    mod vector_resource_policy {
        use super::*;
        use futures::FutureExt;
        use rustfs_policy::policy::BucketPolicy;
        use rustfs_policy::policy::action::{S3Action, S3VectorsAction};
        use serde_json::json;

        const ACCOUNT: &str = "sts-empty-parent-policy-test";
        const POLICY: &str = "vector-resource-policy-test";

        async fn fixture<F, Fut>(run: F)
        where
            F: FnOnce(IamSys<StsTestMockStore>) -> Fut,
            Fut: std::future::Future<Output = ()>,
        {
            temp_env::async_with_vars(
                [
                    ("RUSTFS_SKIP_BACKGROUND_TASK", Some("1")),
                    ("NO_PROXY", Some("127.0.0.1,localhost")),
                    ("no_proxy", Some("127.0.0.1,localhost")),
                ],
                async {
                    let plugin_state = get_policy_plugin_state();
                    let previous = plugin_state.swap(Arc::new(PolicyPluginState::Disabled));
                    let result = std::panic::AssertUnwindSafe(async {
                        let store = StsTestMockStore::new(true);
                        let iam = IamSys::new(IamCache::new(store).await.expect("initialize Vector IAM fixture"));
                        run(iam).await;
                    })
                    .catch_unwind()
                    .await;
                    plugin_state.store(previous);
                    if let Err(payload) = result {
                        std::panic::resume_unwind(payload);
                    }
                },
            )
            .await;
        }

        fn policy(effect: &str, action: &str) -> Policy {
            Policy::parse_config(
                &serde_json::to_vec(&json!({
                    "Version":"2012-10-17",
                    "Statement":[{"Effect":effect,"Action":action,"Resource":"*"}]
                }))
                .expect("serialize fixture policy"),
            )
            .expect("parse fixture policy")
        }

        fn resource_policy(account: &str, effect: &str) -> BucketPolicy {
            serde_json::from_value(json!({
                "Version":"2012-10-17",
                "Statement":[{"Effect":effect,"Principal":{"AWS":account},
                    "Action":"s3vectors:*","Resource":"*"}]
            }))
            .expect("parse resource policy")
        }

        fn attach(iam: &IamSys<StsTestMockStore>, account: &str, document: Option<Policy>) {
            let now = OffsetDateTime::now_utc();
            if let Some(document) = document {
                iam.store
                    .cache
                    .add_or_update_policy_doc(POLICY, &PolicyDoc::new(document), now);
                iam.store
                    .cache
                    .add_or_update_user_policy(account, &MappedPolicy::new(POLICY), now);
            } else {
                iam.store
                    .cache
                    .add_or_update_user_policy(account, &MappedPolicy::default(), now);
            }
        }

        fn conditions() -> HashMap<String, Vec<String>> {
            HashMap::from([("RequestedRegion".to_owned(), vec!["us-east-1".to_owned()])])
        }

        fn args<'a>(
            account: &'a str,
            claims: &'a HashMap<String, Value>,
            conditions: &'a HashMap<String, Vec<String>>,
        ) -> Args<'a> {
            Args {
                account,
                groups: &None,
                action: Action::S3VectorsAction(S3VectorsAction::GetVectorsAction),
                bucket: "vector-bucket",
                object: "vector-index",
                conditions,
                is_owner: false,
                claims,
                deny_only: false,
            }
        }

        async fn issue_credential(
            iam: &IamSys<StsTestMockStore>,
            parent: &str,
            session: Option<Policy>,
            service_account: bool,
            additional_claims: HashMap<String, Value>,
        ) -> Credentials {
            let secret = "vector-fixture-signing-secret";
            let mut metadata = HashMap::from([
                ("parent".to_owned(), json!(parent)),
                (
                    "exp".to_owned(),
                    json!((OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp()),
                ),
            ]);
            if service_account {
                metadata.insert(
                    iam_policy_claim_name_sa(),
                    json!(if session.is_some() {
                        EMBEDDED_POLICY_TYPE
                    } else {
                        INHERITED_POLICY_TYPE
                    }),
                );
            }
            if let Some(session) = session {
                metadata.insert(
                    SESSION_POLICY_NAME.to_owned(),
                    json!(
                        base64_simd::URL_SAFE_NO_PAD
                            .encode_to_string(serde_json::to_vec(&session).expect("serialize signed session policy"))
                    ),
                );
            }
            metadata.extend(additional_claims);
            let mut credential = get_new_credentials_with_metadata(&metadata, secret).expect("issue signed test credential");
            credential.parent_user = parent.to_owned();
            credential.claims = Some(
                get_claims_from_token_with_secret(&credential.session_token, secret).expect("verify signed test credential"),
            );
            store_credential(iam, &credential).await;
            credential
        }

        async fn store_credential(iam: &IamSys<StsTestMockStore>, credential: &Credentials) {
            let identity = UserIdentity::from(credential.clone());
            let user_type = if credential.is_service_account() {
                UserType::Svc
            } else {
                UserType::Sts
            };
            iam.store
                .api
                .save_user_identity(&credential.access_key, user_type, identity.clone(), None)
                .await
                .expect("persist test credential");
            if user_type == UserType::Svc {
                iam.store
                    .cache
                    .add_or_update_user(&credential.access_key, &identity, OffsetDateTime::now_utc());
            } else {
                iam.store
                    .cache
                    .add_or_update_sts_account(&credential.access_key, &identity, OffsetDateTime::now_utc());
            }
        }

        #[tokio::test]
        #[serial]
        async fn identity_and_resource_matrix_includes_empty_attachments() {
            fixture(|iam| async move {
                let conditions = conditions();
                let claims = HashMap::new();
                let request = args(ACCOUNT, &claims, &conditions);
                for (identity, resource, expected) in [
                    (Some("Allow"), None, true),
                    (None, Some("Allow"), true),
                    (Some("Allow"), Some("Allow"), true),
                    (None, None, false),
                    (Some("Deny"), Some("Allow"), false),
                    (Some("Deny"), None, false),
                    (Some("Allow"), Some("Deny"), false),
                    (None, Some("Deny"), false),
                ] {
                    attach(&iam, ACCOUNT, identity.map(|effect| policy(effect, "s3vectors:*")));
                    let resource = resource.map(|effect| resource_policy(ACCOUNT, effect));
                    let result = iam.is_allowed_with_resource_policy(&request, resource.as_ref()).await;
                    assert!(
                        matches!(result, Ok(value) if value == expected),
                        "I={identity:?}, expected={expected}, got {result:?}"
                    );
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn s3_actions_combine_identity_and_bucket_policy_grants() {
            fixture(|iam| async move {
                let conditions = conditions();
                let claims = HashMap::new();
                let mut request = args(ACCOUNT, &claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                for (identity, resource, expected) in [
                    (Some("Allow"), None, true),
                    (None, Some("Allow"), true),
                    (Some("Allow"), Some("Allow"), true),
                    (None, None, false),
                    (Some("Deny"), Some("Allow"), false),
                    (Some("Deny"), None, false),
                    (Some("Allow"), Some("Deny"), false),
                    (None, Some("Deny"), false),
                ] {
                    attach(&iam, ACCOUNT, identity.map(|effect| policy(effect, "s3:ListBucket")));
                    let resource = resource.map(|effect| {
                        serde_json::from_value::<BucketPolicy>(json!({
                            "Version":"2012-10-17",
                            "Statement":[{"Effect":effect,"Principal":{"AWS":ACCOUNT},
                                "Action":"s3:ListBucket","Resource":"arn:aws:s3:::bucket"}]
                        }))
                        .expect("parse S3 bucket policy")
                    });
                    let result = iam.is_allowed_with_resource_policy(&request, resource.as_ref()).await;
                    assert!(
                        matches!(result, Ok(value) if value == expected),
                        "I={identity:?}, R={resource:?}, expected={expected}, got {result:?}"
                    );
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn s3_bucket_wide_object_denies_block_potential_grants() {
            fixture(|iam| async move {
                let conditions = conditions();
                let claims = HashMap::new();
                let mut request = args(ACCOUNT, &claims, &conditions);
                request.action = Action::S3Action(S3Action::PutObjectAction);
                request.bucket = "bucket";
                request.object = "";
                for (identity, resource, expected) in [
                    (
                        Some(json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::*"}]})),
                        Some(json!({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":{"AWS":ACCOUNT},"Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"}]})),
                        false,
                    ),
                    (
                        Some(json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/logs/*"}]})),
                        Some(json!({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Principal":{"AWS":ACCOUNT},"Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"}]})),
                        false,
                    ),
                    (
                        Some(json!({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"}]})),
                        Some(json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":ACCOUNT},"Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"}]})),
                        false,
                    ),
                    (
                        Some(json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/logs/*"}]})),
                        Some(json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":ACCOUNT},"Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/logs/*"}]})),
                        true,
                    ),
                ] {
                    let identity = identity.map(|value| {
                        Policy::parse_config(&serde_json::to_vec(&value).expect("serialize identity policy"))
                            .expect("parse identity policy")
                    });
                    attach(&iam, ACCOUNT, identity);
                    let resource = resource
                        .map(|value| serde_json::from_value::<BucketPolicy>(value).expect("parse bucket policy"));
                    let result = iam.is_allowed_potential_with_resource_policy(&request, resource.as_ref()).await;
                    assert!(
                        matches!(result, Ok(value) if value == expected),
                        "expected={expected}, got {result:?}"
                    );
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn sts_requires_full_session_allow_with_parent_or_resource_grant() {
            fixture(|iam| async move {
                let conditions = conditions();
                for parent_allow in [true, false] {
                    attach(&iam, ACCOUNT, parent_allow.then(|| policy("Allow", "s3vectors:*")));
                    for (session, expected) in [
                        (None, true),
                        (Some(policy("Allow", "s3vectors:GetVectors")), true),
                        (Some(policy("Deny", "s3vectors:GetVectors")), false),
                        (Some(policy("Allow", "s3vectors:GetIndex")), false),
                    ] {
                        let credential = issue_credential(&iam, ACCOUNT, session, false, HashMap::new()).await;
                        let request =
                            args(&credential.access_key, credential.claims.as_ref().expect("verified claims"), &conditions);
                        let resource = resource_policy(&credential.access_key, "Allow");
                        let result = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                        assert!(
                            matches!(result, Ok(value) if value == expected),
                            "parent_allow={parent_allow}, expected={expected}, got {result:?}"
                        );
                    }
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn service_account_inherited_and_embedded_boundaries() {
            fixture(|iam| async move {
                let conditions = conditions();
                for parent_allow in [true, false] {
                    attach(&iam, ACCOUNT, parent_allow.then(|| policy("Allow", "s3vectors:*")));
                    for (session, expected) in [
                        (None, true),
                        (Some(policy("Allow", "s3vectors:GetVectors")), true),
                        (Some(policy("Deny", "s3vectors:GetVectors")), false),
                        (Some(policy("Allow", "s3vectors:GetIndex")), false),
                    ] {
                        let credential = issue_credential(&iam, ACCOUNT, session, true, HashMap::new()).await;
                        let request =
                            args(&credential.access_key, credential.claims.as_ref().expect("verified claims"), &conditions);
                        let resource = resource_policy(&credential.access_key, "Allow");
                        let result = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                        assert!(
                            matches!(result, Ok(value) if value == expected),
                            "service parent_allow={parent_allow}, expected={expected}, got {result:?}"
                        );
                    }
                }
                let inherited = issue_credential(&iam, ACCOUNT, None, true, HashMap::new()).await;
                let mut claims = inherited.claims.clone().expect("verified inherited claims");
                claims.insert(SESSION_POLICY_NAME.to_owned(), json!("unused-inherited-field"));
                let request = args(&inherited.access_key, &claims, &conditions);
                let resource = resource_policy(&inherited.access_key, "Allow");
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, Some(&resource)).await, Ok(true)));
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn federation_boundary_remains_an_intersection() {
            fixture(|iam| async move {
                let conditions = conditions();
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:*")));
                for (action, expected) in [("s3vectors:GetVectors", true), ("s3vectors:GetIndex", false)] {
                    let boundary = policy("Allow", action);
                    let claims = HashMap::from([
                        ("iss".to_owned(), json!("rustfs-oidc")),
                        ("oidc_provider".to_owned(), json!("fixture-provider")),
                        ("sub".to_owned(), json!("fixture-subject")),
                        (OIDC_VIRTUAL_PARENT_CLAIM.to_owned(), json!("virtual-vector-parent")),
                        (VERIFIED_FEDERATED_POLICY_CLAIM.to_owned(), json!(true)),
                        (POLICYNAME.to_owned(), json!(POLICY)),
                        (
                            FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(),
                            json!(
                                base64_simd::URL_SAFE_NO_PAD
                                    .encode_to_string(serde_json::to_vec(&boundary).expect("serialize federation boundary"))
                            ),
                        ),
                    ]);
                    let credential = issue_credential(&iam, "virtual-vector-parent", None, true, claims).await;
                    let request = args(&credential.access_key, credential.claims.as_ref().expect("verified claims"), &conditions);
                    let resource = resource_policy(&credential.access_key, "Allow");
                    let result = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                    assert!(matches!(result, Ok(value) if value == expected), "federation {action}, got {result:?}");
                    let root_hint_request = Args {
                        is_owner: true,
                        ..request.clone()
                    };
                    let root_hint_result = iam.is_allowed_with_resource_policy(&root_hint_request, Some(&resource)).await;
                    assert!(
                        matches!(root_hint_result, Ok(value) if value == expected),
                        "federation root hint must retain the boundary: {root_hint_result:?}"
                    );
                    let mut malformed = credential.claims.clone().expect("verified claims");
                    malformed.insert(FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), json!(42));
                    assert!(
                        iam.is_allowed_with_resource_policy(
                            &args(&credential.access_key, &malformed, &conditions),
                            Some(&resource)
                        )
                        .await
                        .is_err()
                    );
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn malformed_session_and_missing_embedded_policy_return_errors() {
            fixture(|iam| async move {
                let conditions = conditions();
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:*")));
                let credential = issue_credential(&iam, ACCOUNT, None, false, HashMap::new()).await;
                let resource = resource_policy(&credential.access_key, "Allow");
                for (key, value) in [
                    (SESSION_POLICY_NAME, json!("%%%")),
                    (SESSION_POLICY_NAME, json!(42)),
                    (SESSION_POLICY_NAME_EXTRACTED, json!(false)),
                    (SESSION_POLICY_NAME_EXTRACTED, json!("{invalid}")),
                    (SESSION_POLICY_NAME_EXTRACTED, json!(r#"{"Statement":[]}"#)),
                ] {
                    let mut claims = credential.claims.clone().expect("verified claims");
                    claims.insert(key.to_owned(), value);
                    let result = iam
                        .is_allowed_with_resource_policy(&args(&credential.access_key, &claims, &conditions), Some(&resource))
                        .await;
                    assert!(result.is_err(), "present invalid {key} must return an error, got {result:?}");
                }
                let service = issue_credential(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:*")), true, HashMap::new()).await;
                let mut claims = service.claims.clone().expect("verified service claims");
                claims.remove(SESSION_POLICY_NAME);
                claims.remove(SESSION_POLICY_NAME_EXTRACTED);
                assert!(
                    iam.is_allowed_with_resource_policy(
                        &args(&service.access_key, &claims, &conditions),
                        Some(&resource_policy(&service.access_key, "Allow"))
                    )
                    .await
                    .is_err()
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn attached_policy_and_mapping_read_errors_cannot_be_supplemented() {
            fixture(|iam| async move {
                let conditions = conditions();
                let claims = HashMap::new();
                let request = args(ACCOUNT, &claims, &conditions);
                let resource = resource_policy(ACCOUNT, "Allow");
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:*")));
                iam.store.cache.add_or_update_user_policy(
                    ACCOUNT,
                    &MappedPolicy::new(&format!("{POLICY},unreadable-vector-policy")),
                    OffsetDateTime::now_utc(),
                );
                iam.store
                    .api
                    .fail_vector_policy_read
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let result = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                assert!(
                    matches!(result, Err(Error::Io(_))),
                    "attached document failure must retain its error, got {result:?}"
                );

                iam.store
                    .api
                    .fail_vector_policy_read
                    .store(false, std::sync::atomic::Ordering::SeqCst);
                iam.store.cache.add_or_update_user_policy(
                    ACCOUNT,
                    &MappedPolicy::new(&format!("{POLICY},missing-vector-policy")),
                    OffsetDateTime::now_utc(),
                );
                let missing = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                assert!(
                    matches!(missing, Err(Error::NoSuchPolicy)),
                    "missing attached policy must return its error: {missing:?}"
                );
                attach(&iam, ACCOUNT, None);
                iam.store.cache.delete_user_policy(ACCOUNT, OffsetDateTime::now_utc());
                iam.store
                    .api
                    .fail_vector_mapping_read
                    .store(true, std::sync::atomic::Ordering::SeqCst);
                let result = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                assert!(
                    matches!(result, Err(Error::Io(_))),
                    "mapping failure must retain its error, got {result:?}"
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn current_group_and_role_policies_are_evaluated_on_every_request() {
            fixture(|mut iam| async move {
                let conditions = conditions();
                let claims = HashMap::new();
                let request = args(ACCOUNT, &claims, &conditions);
                let now = OffsetDateTime::now_utc();
                iam.store
                    .cache
                    .add_or_update_group("vector-group", &GroupInfo::new(vec![ACCOUNT.to_owned()]), now);
                iam.store
                    .cache
                    .add_or_update_user_group_membership(ACCOUNT, &HashSet::from(["vector-group".to_owned()]), now);
                iam.store
                    .cache
                    .add_or_update_policy_doc(POLICY, &PolicyDoc::new(policy("Allow", "s3vectors:GetVectors")), now);
                iam.store
                    .cache
                    .add_or_update_group_policy("vector-group", &MappedPolicy::new(POLICY), now);
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));
                iam.store.cache.add_or_update_policy_doc(
                    POLICY,
                    &PolicyDoc::new(policy("Deny", "s3vectors:GetVectors")),
                    OffsetDateTime::now_utc(),
                );
                assert!(matches!(
                    iam.is_allowed_with_resource_policy(&request, Some(&resource_policy(ACCOUNT, "Allow")))
                        .await,
                    Ok(false)
                ));
                iam.store
                    .cache
                    .add_or_update_user_group_membership(ACCOUNT, &HashSet::new(), OffsetDateTime::now_utc());
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(false)));

                iam.store.cache.add_or_update_policy_doc(
                    POLICY,
                    &PolicyDoc::new(policy("Allow", "s3vectors:GetVectors")),
                    OffsetDateTime::now_utc(),
                );
                let role = "arn:rustfs:iam:us-east-1::role/vector-test";
                iam.roles_map
                    .insert(ARN::parse(role).expect("valid role ARN"), POLICY.to_owned());
                let session =
                    issue_credential(&iam, ACCOUNT, None, false, HashMap::from([("roleArn".to_owned(), json!(role))])).await;
                let request = args(&session.access_key, session.claims.as_ref().expect("verified role claims"), &conditions);
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));
                iam.store.cache.add_or_update_policy_doc(
                    POLICY,
                    &PolicyDoc::new(policy("Deny", "s3vectors:GetVectors")),
                    OffsetDateTime::now_utc(),
                );
                assert!(matches!(
                    iam.is_allowed_with_resource_policy(&request, Some(&resource_policy(&session.access_key, "Allow")))
                        .await,
                    Ok(false)
                ));
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn policy_read_cannot_overwrite_a_completed_policy_update() {
            fixture(|iam| async move {
                let iam = Arc::new(iam);
                let gate = Arc::new(tokio::sync::Barrier::new(2));
                *iam.store.api.vector_policy_load_gate.lock().expect("policy load gate") = Some(Arc::clone(&gate));
                {
                    let mut documents = iam.store.api.vector_policy_documents.lock().expect("fixture policy storage");
                    documents.insert("vector-loaded-policy".to_owned(), PolicyDoc::new(policy("Allow", "s3vectors:GetVectors")));
                    documents.insert("vector-pending-policy".to_owned(), PolicyDoc::new(policy("Allow", "s3:GetObject")));
                }
                iam.store.cache.add_or_update_user_policy(
                    ACCOUNT,
                    &MappedPolicy::new("vector-loaded-policy,vector-pending-policy"),
                    OffsetDateTime::now_utc(),
                );
                let pending_iam = Arc::clone(&iam);
                let pending = tokio::spawn(async move {
                    let conditions = conditions();
                    let claims = HashMap::new();
                    pending_iam
                        .is_allowed_with_resource_policy(&args(ACCOUNT, &claims, &conditions), None)
                        .await
                });
                tokio::time::timeout(std::time::Duration::from_secs(10), gate.wait())
                    .await
                    .expect("second document read started after the first Allow was read");
                iam.store
                    .set_policy_at("vector-loaded-policy", policy("Deny", "s3vectors:GetVectors"), OffsetDateTime::now_utc())
                    .await
                    .expect("persist and publish the replacement Deny policy");
                *iam.store.api.vector_policy_load_gate.lock().expect("policy load gate") = None;
                tokio::time::timeout(std::time::Duration::from_secs(10), gate.wait())
                    .await
                    .expect("release the pending read after policy publication");
                let initial = tokio::time::timeout(std::time::Duration::from_secs(10), pending)
                    .await
                    .expect("initial request finishes")
                    .expect("initial request task");
                assert!(matches!(initial, Ok(true)), "the initial request read the previous policy: {initial:?}");
                let conditions = conditions();
                let claims = HashMap::new();
                let next = iam
                    .is_allowed_with_resource_policy(&args(ACCOUNT, &claims, &conditions), None)
                    .await;
                assert!(
                    matches!(next, Ok(false)),
                    "the next request must retain the completed Deny update: {next:?}"
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn current_identity_and_parent_state_cannot_be_supplemented() {
            fixture(|iam| async move {
                let conditions = conditions();
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:*")));
                let credential =
                    issue_credential(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:*")), false, HashMap::new()).await;
                let resource = resource_policy(&credential.access_key, "Allow");
                let request = args(&credential.access_key, credential.claims.as_ref().expect("verified claims"), &conditions);
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, Some(&resource)).await, Ok(true)));
                let mut parent = iam.store.get_user(ACCOUNT).await.expect("current parent exists");
                parent.credentials.status = "off".to_owned();
                iam.store
                    .cache
                    .add_or_update_user(ACCOUNT, &parent, OffsetDateTime::now_utc());
                assert!(iam.is_allowed_with_resource_policy(&request, Some(&resource)).await.is_err());
                parent.credentials.status = ACCOUNT_ON.to_owned();
                iam.store
                    .cache
                    .add_or_update_user(ACCOUNT, &parent, OffsetDateTime::now_utc());
                let mut expired = UserIdentity::from(credential.clone());
                expired.credentials.expiration = Some(OffsetDateTime::now_utc() - time::Duration::hours(1));
                iam.store
                    .cache
                    .add_or_update_sts_account(&credential.access_key, &expired, OffsetDateTime::now_utc());
                assert!(iam.is_allowed_with_resource_policy(&request, Some(&resource)).await.is_err());
                assert!(
                    iam.is_allowed_with_resource_policy(
                        &args("missing-vector-user", &HashMap::new(), &conditions),
                        Some(&resource_policy("missing-vector-user", "Allow"))
                    )
                    .await
                    .is_err()
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn owner_and_root_sessions_preserve_resource_denials_and_request_shape() {
            fixture(|iam| async move {
                ensure_test_global_credentials();
                let root = crate::root_credentials::credentials().expect("test root credentials");
                let conditions = conditions();
                let claims = HashMap::new();
                let mut request = args(&root.access_key, &claims, &conditions);
                request.is_owner = true;
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));
                let deny = resource_policy(&root.access_key, "Deny");
                for action in [
                    S3VectorsAction::GetVectorBucketPolicyAction,
                    S3VectorsAction::PutVectorBucketPolicyAction,
                    S3VectorsAction::DeleteVectorBucketPolicyAction,
                ] {
                    request.action = Action::S3VectorsAction(action);
                    request.object = "";
                    assert!(matches!(iam.is_allowed_with_resource_policy(&request, Some(&deny)).await, Ok(false)));
                }
                request.bucket = "";
                assert!(matches!(
                    iam.is_allowed_with_resource_policy(&request, None).await,
                    Err(Error::InvalidArgument)
                ));
                let session =
                    issue_credential(&iam, &root.access_key, Some(policy("Allow", "s3vectors:GetIndex")), false, HashMap::new())
                        .await;
                let mut request = args(&session.access_key, session.claims.as_ref().expect("verified root session"), &conditions);
                request.is_owner = true;
                let resource = resource_policy(&session.access_key, "Allow");
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, Some(&resource)).await, Ok(false)));
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn potential_resource_policy_rejects_s3vectors_actions() {
            fixture(|iam| async move {
                ensure_test_global_credentials();
                let root = crate::root_credentials::credentials().expect("test root credentials");
                let conditions = conditions();
                let claims = HashMap::new();
                let mut request = args(&root.access_key, &claims, &conditions);
                request.is_owner = true;
                let allow = resource_policy(&root.access_key, "Allow");
                let direct = iam.is_allowed_potential_with_resource_policy(&request, Some(&allow)).await;
                assert!(
                    matches!(direct, Err(Error::InvalidArgument)),
                    "direct potential check must reject S3 Vectors actions: {direct:?}"
                );
                let prepared = iam
                    .prepare_resource_policy_auth_for_args(&request)
                    .await
                    .expect("prepare resource-policy auth");
                let prepared_result = iam
                    .is_allowed_potential_with_prepared_resource_policy(&prepared, &request, Some(&allow))
                    .await;
                assert!(
                    matches!(prepared_result, Err(Error::InvalidArgument)),
                    "prepared potential check must reject S3 Vectors actions: {prepared_result:?}"
                );
                let concrete = iam.is_allowed_with_resource_policy(&request, Some(&allow)).await;
                assert!(
                    matches!(concrete, Ok(true)),
                    "concrete S3 Vectors authorization remains supported: {concrete:?}"
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn owner_bucket_policy_actions_bypass_explicit_bucket_policy_deny() {
            fixture(|iam| async move {
                ensure_test_global_credentials();
                let root = crate::root_credentials::credentials().expect("test root credentials");
                let conditions = conditions();
                let claims = HashMap::new();
                let mut request = args(&root.access_key, &claims, &conditions);
                request.is_owner = true;
                request.bucket = "bucket";
                request.object = "";
                for (action, name) in [
                    (S3Action::GetBucketPolicyAction, "s3:GetBucketPolicy"),
                    (S3Action::PutBucketPolicyAction, "s3:PutBucketPolicy"),
                    (S3Action::DeleteBucketPolicyAction, "s3:DeleteBucketPolicy"),
                ] {
                    request.action = Action::S3Action(action);
                    let deny: BucketPolicy = serde_json::from_value(json!({
                        "Version":"2012-10-17",
                        "Statement":[{"Effect":"Deny","Principal":{"AWS":root.access_key.as_str()},
                            "Action":name,"Resource":"*"}]
                    }))
                    .expect("parse bucket policy Deny");
                    let concrete = iam.is_allowed_with_resource_policy(&request, Some(&deny)).await;
                    assert!(matches!(concrete, Ok(true)), "{name}: {concrete:?}");
                    let prepared = iam
                        .prepare_resource_policy_auth_for_args(&request)
                        .await
                        .expect("prepare resource-policy auth");
                    let prepared_result = iam
                        .is_allowed_with_prepared_resource_policy(&prepared, &request, Some(&deny))
                        .await;
                    assert!(matches!(prepared_result, Ok(true)), "{name} prepared: {prepared_result:?}");
                    let potential = iam.is_allowed_potential_with_resource_policy(&request, Some(&deny)).await;
                    assert!(matches!(potential, Ok(true)), "{name} potential: {potential:?}");
                }
                request.action = Action::S3Action(S3Action::PutObjectAction);
                let deny: BucketPolicy = serde_json::from_value(json!({
                    "Version":"2012-10-17",
                    "Statement":[{"Effect":"Deny","Principal":{"AWS":root.access_key.as_str()},
                        "Action":"s3:PutObject","Resource":"*"}]
                }))
                .expect("parse bucket policy Deny");
                let denied = iam.is_allowed_with_resource_policy(&request, Some(&deny)).await;
                assert!(
                    matches!(denied, Ok(false)),
                    "owner bypass must not extend to other S3 actions: {denied:?}"
                );
                let potential = iam.is_allowed_potential_with_resource_policy(&request, Some(&deny)).await;
                assert!(
                    matches!(potential, Ok(false)),
                    "owner bypass must not extend to other S3 actions in potential mode: {potential:?}"
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn bounded_root_sessions_and_site_replicator_do_not_bypass_bucket_policy_deny() {
            fixture(|iam| async move {
                ensure_test_global_credentials();
                let root = crate::root_credentials::credentials().expect("test root credentials");
                let conditions = conditions();
                let deny: BucketPolicy = serde_json::from_value(json!({
                    "Version":"2012-10-17",
                    "Statement":[{"Effect":"Deny","Principal":{"AWS":"*"},
                        "Action":"s3:GetBucketPolicy","Resource":"*"}]
                }))
                .expect("parse bucket policy Deny");
                let extracted = json!({
                    "Version": "2012-10-17",
                    "Statement": [{"Effect": "Allow", "Action": "s3:GetBucketPolicy", "Resource": "*"}]
                })
                .to_string();

                // A root-derived STS session or service account bounded by a session policy
                // must not take the unbounded-root bypass for the bucket policy APIs.
                let bounded = [
                    (
                        false,
                        None,
                        HashMap::from([(SESSION_POLICY_NAME_EXTRACTED.to_owned(), json!(extracted))]),
                    ),
                    (true, Some(policy("Allow", "s3:GetBucketPolicy")), HashMap::new()),
                ];
                for (service_account, session, extra_claims) in bounded {
                    let credential = issue_credential(&iam, &root.access_key, session, service_account, extra_claims).await;
                    let mut request = args(
                        &credential.access_key,
                        credential.claims.as_ref().expect("verified root-derived claims"),
                        &conditions,
                    );
                    request.is_owner = true;
                    request.bucket = "bucket";
                    request.object = "";
                    request.action = Action::S3Action(S3Action::GetBucketPolicyAction);
                    let concrete = iam.is_allowed_with_resource_policy(&request, Some(&deny)).await;
                    assert!(
                        matches!(concrete, Ok(false)),
                        "service_account={service_account}: a session-bounded root identity must honor the bucket-policy Deny: {concrete:?}"
                    );
                    let prepared = iam
                        .prepare_resource_policy_auth_for_args(&request)
                        .await
                        .expect("prepare resource-policy auth");
                    let prepared_result = iam
                        .is_allowed_with_prepared_resource_policy(&prepared, &request, Some(&deny))
                        .await;
                    assert!(
                        matches!(prepared_result, Ok(false)),
                        "service_account={service_account} prepared: {prepared_result:?}"
                    );
                }

                // The site-replicator service account bypasses its parent identity policy but
                // must still honor an explicit bucket-policy Deny.
                iam.store.cache.add_or_update_user(
                    &root.access_key,
                    &UserIdentity::from(root.clone()),
                    OffsetDateTime::now_utc(),
                );
                let mut replicator = issue_credential(
                    &iam,
                    &root.access_key,
                    Some(policy("Allow", "s3:GetBucketPolicy")),
                    true,
                    HashMap::from([(SITE_REPLICATOR_CLAIM.to_owned(), json!(true))]),
                )
                .await;
                replicator.access_key = SITE_REPLICATOR_SERVICE_ACCOUNT.to_owned();
                store_credential(&iam, &replicator).await;
                let mut request = args(
                    &replicator.access_key,
                    replicator.claims.as_ref().expect("verified site-replicator claims"),
                    &conditions,
                );
                request.is_owner = false;
                request.bucket = "bucket";
                request.object = "";
                request.action = Action::S3Action(S3Action::GetBucketPolicyAction);
                let concrete = iam.is_allowed_with_resource_policy(&request, Some(&deny)).await;
                assert!(
                    matches!(concrete, Ok(false)),
                    "the site-replicator identity must honor the bucket-policy Deny: {concrete:?}"
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn server_root_identity_uses_the_verified_owner_fact() {
            fixture(|iam| async move {
                ensure_test_global_credentials();
                let global = crate::root_credentials::credentials().expect("global test root");
                let server_root = "context-b-vector-root";
                assert_ne!(global.access_key, server_root);
                let conditions = conditions();
                let claims = HashMap::new();
                let mut request = args(server_root, &claims, &conditions);
                request.is_owner = true;
                assert!(iam.store.get_user(server_root).await.is_none());
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));
                assert!(matches!(
                    iam.is_allowed_with_resource_policy(&request, Some(&resource_policy(server_root, "Deny")))
                        .await,
                    Ok(false)
                ));
                get_policy_plugin_state().store(Arc::new(PolicyPluginState::Failed));
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));
                get_policy_plugin_state().store(Arc::new(PolicyPluginState::Disabled));
                request.is_owner = false;
                assert!(iam.is_allowed_with_resource_policy(&request, None).await.is_err());

                iam.store.cache.add_or_update_user(
                    &global.access_key,
                    &UserIdentity::from(global.clone()),
                    OffsetDateTime::now_utc(),
                );
                attach(&iam, &global.access_key, Some(policy("Deny", "s3vectors:GetVectors")));
                let request = args(&global.access_key, &claims, &conditions);
                let resource = resource_policy(&global.access_key, "Allow");
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, Some(&resource)).await, Ok(false)));
                let (plugin, receiver) = opa_response("200 OK", r#"{"result":false}"#).await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                let result = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                let input = receiver.await.expect("non-owner global name still reaches OPA");
                assert!(matches!(result, Ok(false)));
                assert_eq!(input["input"]["identity"]["account"], global.access_key);
                assert_eq!(input["input"]["identity"]["is_owner"], false);
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn server_root_derived_identities_retain_session_and_current_state() {
            fixture(|iam| async move {
                let conditions = conditions();
                let parent = "context-b-vector-root";
                assert!(iam.store.get_user(parent).await.is_none());
                for service in [false, true] {
                    for (session, expected) in [
                        (None, true),
                        (Some(policy("Allow", "s3vectors:GetVectors")), true),
                        (Some(policy("Allow", "s3vectors:GetIndex")), false),
                        (Some(policy("Deny", "s3vectors:GetVectors")), false),
                    ] {
                        let credential = issue_credential(&iam, parent, session, service, HashMap::new()).await;
                        let mut request = args(
                            &credential.access_key,
                            credential.claims.as_ref().expect("verified root-derived claims"),
                            &conditions,
                        );
                        request.is_owner = true;
                        let resource = resource_policy(&credential.access_key, "Allow");
                        let result = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                        assert!(
                            matches!(result, Ok(value) if value == expected),
                            "service={service}, expected={expected}, result={result:?}"
                        );
                        if expected {
                            assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));
                        }
                        let missing_claims = HashMap::new();
                        let missing_claims_request = Args {
                            claims: &missing_claims,
                            ..request.clone()
                        };
                        assert!(
                            iam.is_allowed_with_resource_policy(&missing_claims_request, Some(&resource))
                                .await
                                .is_err()
                        );
                        assert!(matches!(
                            iam.is_allowed_with_resource_policy(&request, Some(&resource_policy(&credential.access_key, "Deny")))
                                .await,
                            Ok(false)
                        ));
                        let mut disabled = credential.clone();
                        disabled.status = "off".to_owned();
                        store_credential(&iam, &disabled).await;
                        assert!(iam.is_allowed_with_resource_policy(&request, Some(&resource)).await.is_err());
                    }
                }
                let marked = HashMap::from([(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM.to_owned(), json!(true))]);
                for (session, expected) in [
                    (None, false),
                    (Some(policy("Allow", "s3vectors:GetVectors")), true),
                    (Some(policy("Allow", "s3vectors:GetIndex")), false),
                ] {
                    let credential = issue_credential(&iam, parent, session, false, marked.clone()).await;
                    let mut request = args(
                        &credential.access_key,
                        credential.claims.as_ref().expect("verified marked root claims"),
                        &conditions,
                    );
                    request.is_owner = true;
                    let result = iam
                        .is_allowed_with_resource_policy(&request, Some(&resource_policy(&credential.access_key, "Allow")))
                        .await;
                    if expected {
                        assert!(matches!(result, Ok(true)));
                    } else {
                        assert!(result.is_err(), "a root hint cannot replace the mandatory session policy: {result:?}");
                    }
                }
                let malformed_federation = HashMap::from([(VERIFIED_FEDERATED_POLICY_CLAIM.to_owned(), json!(true))]);
                let credential = issue_credential(&iam, parent, None, false, malformed_federation).await;
                let mut request = args(
                    &credential.access_key,
                    credential.claims.as_ref().expect("signed malformed federation claims"),
                    &conditions,
                );
                request.is_owner = true;
                assert!(
                    iam.is_allowed_with_resource_policy(&request, Some(&resource_policy(&credential.access_key, "Allow")))
                        .await
                        .is_err()
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn root_parent_derived_identities_keep_account_info_access() {
            fixture(|iam| async move {
                ensure_test_global_credentials();
                let root = crate::root_credentials::credentials().expect("test root credentials");
                let conditions = conditions();
                for (service, session, expected) in [
                    (false, Some(policy("Allow", "s3:ListBucket")), true),
                    (false, Some(policy("Deny", "s3:ListBucket")), false),
                    (true, Some(policy("Allow", "s3:ListBucket")), true),
                    (true, Some(policy("Deny", "s3:ListBucket")), false),
                ] {
                    let credential = issue_credential(&iam, &root.access_key, session, service, HashMap::new()).await;
                    let mut request =
                        args(&credential.access_key, credential.claims.as_ref().expect("verified claims"), &conditions);
                    request.action = Action::S3Action(S3Action::ListBucketAction);
                    request.bucket = "bucket";
                    request.object = "";
                    request.is_owner = true;
                    let result = iam.is_allowed_with_resource_policy(&request, None).await;
                    assert!(
                        matches!(result, Ok(value) if value == expected),
                        "service={service}, expected={expected}, got {result:?}"
                    );
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn keystone_and_external_identities_keep_account_info_and_opa_paths() {
            fixture(|iam| async move {
                let conditions = conditions();
                let admin_claims = HashMap::from([
                    ("keystone_scope".to_owned(), json!("system")),
                    ("keystone_roles".to_owned(), json!(["admin"])),
                ]);
                let mut request = args("keystone:admin-user", &admin_claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                request.is_owner = true;
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));

                *iam.store.api.bucket_tags.lock().expect("tag state") = Ok(HashMap::new());
                let (plugin, receiver) = opa_response("200 OK", r#"{"result":true}"#).await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                let user_claims = HashMap::from([
                    ("keystone_scope".to_owned(), json!("project")),
                    ("keystone_roles".to_owned(), json!(["member"])),
                ]);
                let mut request = args("keystone:user", &user_claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));
                let input = receiver.await.expect("external identity reaches OPA");
                assert_eq!(input["input"]["identity"]["account"], "keystone:user");
                assert_eq!(input["input"]["identity"]["is_owner"], false);
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn potential_mode_handles_bucket_arn_and_conditional_object_denies() {
            fixture(|iam| async move {
                let conditions = conditions();
                for (document, bucket, expected) in [
                    (
                        json!({"Version":"2012-10-17","Statement":[
                            {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"},
                            {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket"}
                        ]}),
                        "bucket",
                        true,
                    ),
                    (
                        json!({"Version":"2012-10-17","Statement":[
                            {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"},
                            {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*",
                             "Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}
                        ]}),
                        "bucket",
                        true,
                    ),
                    (
                        json!({"Version":"2012-10-17","Statement":[
                            {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"},
                            {"Effect":"Deny","Action":"s3:PutObject","NotResource":"arn:aws:s3:::bucket"}
                        ]}),
                        "bucket",
                        false,
                    ),
                    (
                        json!({"Version":"2012-10-17","Statement":[
                            {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/logs/*"},
                            {"Effect":"Deny","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/**"}
                        ]}),
                        "bucket",
                        false,
                    ),
                    (
                        json!({"Version":"2012-10-17","Statement":[
                            {"Effect":"Allow","Action":"s3:PutObject","NotResource":"arn:aws:s3:::prod-*"}
                        ]}),
                        "prod-data",
                        false,
                    ),
                ] {
                    let policy =
                        Policy::parse_config(serde_json::to_vec(&document).expect("serialize potential policy").as_slice())
                            .expect("parse potential policy");
                    attach(&iam, ACCOUNT, Some(policy));
                    let credential = issue_credential(&iam, ACCOUNT, None, false, HashMap::new()).await;
                    let mut request =
                        args(&credential.access_key, credential.claims.as_ref().expect("verified claims"), &conditions);
                    request.action = Action::S3Action(S3Action::PutObjectAction);
                    request.bucket = bucket;
                    request.object = "";
                    let result = iam.is_allowed_potential_with_resource_policy(&request, None).await;
                    assert!(
                        matches!(result, Ok(value) if value == expected),
                        "policy {document}, bucket {bucket}, expected {expected}, got {result:?}"
                    );
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn legacy_kms_bucket_policy_still_validates_following_statements() {
            fixture(|iam| async move {
                let conditions = conditions();
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3:ListBucket")));
                let claims = HashMap::new();
                let mut request = args(ACCOUNT, &claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                let invalid: BucketPolicy = serde_json::from_value(json!({
                    "Version":"2012-10-17",
                    "Statement":[
                        {"Effect":"Allow","Principal":{"AWS":ACCOUNT},"Action":"kms:Decrypt",
                         "Resource":"arn:aws:kms:us-east-1:123456789012:key/abc"},
                        {"Effect":"Allow","Principal":{"AWS":ACCOUNT},"Action":"s3:ListBucket",
                         "Resource":"arn:aws:s3:::bucket","NotResource":"arn:aws:s3:::other/*"}
                    ]
                }))
                .expect("parse legacy KMS bucket policy with malformed trailing statement");
                let result = iam.is_allowed_with_resource_policy(&request, Some(&invalid)).await;
                assert!(
                    result.is_err(),
                    "policy validation must not stop at the tolerated KMS statement: {result:?}"
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn legacy_kms_bucket_policy_does_not_hide_s3_access() {
            fixture(|iam| async move {
                let conditions = conditions();
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3:ListBucket")));
                let claims = HashMap::new();
                let mut request = args(ACCOUNT, &claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                let kms: BucketPolicy = serde_json::from_value(json!({
                    "Version":"2012-10-17",
                    "Statement":[{"Effect":"Allow","Principal":{"AWS":ACCOUNT},"Action":"kms:Decrypt",
                        "Resource":"arn:aws:kms:us-east-1:123456789012:key/abc"}]
                }))
                .expect("parse legacy KMS bucket policy");
                let result = iam.is_allowed_with_resource_policy(&request, Some(&kms)).await;
                assert!(matches!(result, Ok(true)), "legacy KMS statement must not hide S3 access: {result:?}");
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn server_root_derived_identities_still_require_opa() {
            fixture(|iam| async move {
                let conditions = conditions();
                let parent = "context-b-vector-root";
                for service in [false, true] {
                    let credential =
                        issue_credential(&iam, parent, Some(policy("Allow", "s3vectors:GetVectors")), service, HashMap::new())
                            .await;
                    let mut request = args(
                        &credential.access_key,
                        credential.claims.as_ref().expect("verified root-derived claims"),
                        &conditions,
                    );
                    request.is_owner = true;
                    for expected in [false, true] {
                        let body = if expected {
                            r#"{"result":true}"#
                        } else {
                            r#"{"result":false}"#
                        };
                        let (plugin, receiver) = opa_response("200 OK", body).await;
                        IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                        let result = iam
                            .is_allowed_with_resource_policy(&request, Some(&resource_policy(&credential.access_key, "Allow")))
                            .await;
                        let input = receiver.await.expect("derived root always reaches OPA");
                        assert!(matches!(result, Ok(value) if value == expected));
                        assert_eq!(input["input"]["identity"]["account"], credential.access_key);
                        assert_eq!(input["input"]["identity"]["is_owner"], false);
                    }
                    get_policy_plugin_state().store(Arc::new(PolicyPluginState::Failed));
                    assert!(matches!(
                        iam.is_allowed_with_resource_policy(&request, None).await,
                        Err(Error::IamSysNotInitialized)
                    ));
                    get_policy_plugin_state().store(Arc::new(PolicyPluginState::Disabled));
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn restricted_plugin_credentials_require_their_identity_and_session() {
            fixture(|iam| async move {
                let conditions = conditions();
                let marked = HashMap::from([(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM.to_owned(), json!(true))]);
                let credential =
                    issue_credential(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:GetVectors")), false, marked).await;
                let request = args(
                    &credential.access_key,
                    credential.claims.as_ref().expect("verified marked credential"),
                    &conditions,
                );
                let resource = resource_policy(&credential.access_key, "Allow");
                assert!(matches!(
                    iam.is_allowed_with_resource_policy(&request, Some(&resource)).await,
                    Err(Error::IAMActionNotAllowed)
                ));
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:GetVectors")));
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, Some(&resource)).await, Ok(true)));
                get_policy_plugin_state().store(Arc::new(PolicyPluginState::Failed));
                assert!(matches!(
                    iam.is_allowed_with_resource_policy(&request, Some(&resource)).await,
                    Err(Error::IAMActionNotAllowed)
                ));
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn vector_and_s3_actions_remain_independent() {
            fixture(|iam| async move {
                let conditions = conditions();
                let claims = HashMap::new();
                let request = args(ACCOUNT, &claims, &conditions);
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3:*")));
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(false)));
                attach(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:*")));
                assert!(matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)));
                for action in [S3Action::GetObjectAction, S3Action::PutObjectAction] {
                    let ordinary = Args {
                        action: Action::S3Action(action),
                        ..request.clone()
                    };
                    assert!(!iam.is_allowed(&ordinary).await, "Vector grant must not authorize {action:?}");
                    assert!(
                        matches!(iam.is_allowed_with_resource_policy(&ordinary, None).await, Ok(false)),
                        "Vector grant must not authorize {action:?} through the resource-policy path"
                    );
                }
                let wildcard = Args {
                    action: Action::S3VectorsAction(S3VectorsAction::AllActions),
                    ..request.clone()
                };
                assert!(matches!(
                    iam.is_allowed_with_resource_policy(&wildcard, None).await,
                    Err(Error::InvalidArgument)
                ));
                let deny_only = Args {
                    deny_only: true,
                    ..request
                };
                assert!(matches!(
                    iam.is_allowed_with_resource_policy(&deny_only, None).await,
                    Err(Error::InvalidArgument)
                ));
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn s3_express_policies_enforce_boundaries_parent_denies_and_ap_delegation() {
            use rustfs_policy::policy::action::S3ExpressAction;

            fixture(|iam| async move {
                let bucket_arn = "arn:aws:s3express:us-east-1:123456789012:bucket/dir--use1-az4--x-s3";
                let ap_arn = "arn:aws:s3express:us-east-1:123456789012:accesspoint/ap--use1-az4--xa-s3";
                let conditions = HashMap::from([
                    ("aws:RequestedRegion".to_owned(), vec!["us-east-1".to_owned()]),
                    ("aws:ResourceAccount".to_owned(), vec!["123456789012".to_owned()]),
                    ("s3express:SessionMode".to_owned(), vec!["ReadWrite".to_owned()]),
                ]);
                let make_express_policy = |effect: &str, principal: &str, action: &str, resource: &str| -> BucketPolicy {
                    serde_json::from_value(json!({
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": effect,
                            "Principal": { "AWS": [principal] },
                            "Action": [action],
                            "Resource": [resource]
                        }]
                    }))
                    .expect("valid express bucket/ap policy")
                };
                let make_iam_policy = |effect: &str, action: &str| -> Policy {
                    serde_json::from_value(json!({
                        "Version": "2012-10-17",
                        "Statement": [{
                            "Effect": effect,
                            "Action": [action],
                            "Resource": ["*"]
                        }]
                    }))
                    .expect("valid express iam policy")
                };
                fn make_args<'a>(
                    account: &'a str,
                    action: S3ExpressAction,
                    target: &'a str,
                    claims: &'a HashMap<String, Value>,
                    conditions: &'a HashMap<String, Vec<String>>,
                ) -> Args<'a> {
                    Args {
                        account,
                        groups: &None,
                        action: Action::S3ExpressAction(action),
                        bucket: target,
                        conditions,
                        is_owner: false,
                        object: "",
                        claims,
                        deny_only: false,
                    }
                }

                let bp_allow_all = make_express_policy("Allow", "*", "s3express:CreateSession", bucket_arn);

                // 1. Scoped SA and STS session whose sessionPolicy excludes CreateSession MUST NOT
                //    escape via a directory bucket policy Allow *.
                attach(&iam, ACCOUNT, Some(make_iam_policy("Allow", "s3express:*")));
                for is_sa in [true, false] {
                    let narrow = make_iam_policy("Allow", "s3express:ListAllMyDirectoryBuckets");
                    let cred_narrow = issue_credential(&iam, ACCOUNT, Some(narrow), is_sa, HashMap::new()).await;
                    let req_narrow = make_args(
                        &cred_narrow.access_key,
                        S3ExpressAction::CreateSessionAction,
                        bucket_arn,
                        cred_narrow.claims.as_ref().expect("claims"),
                        &conditions,
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_express_policies(&req_narrow, Some((bucket_arn, &bp_allow_all)), None)
                                .await,
                            Ok(false)
                        ),
                        "is_sa={is_sa} narrow sessionPolicy must not escape via bucket policy"
                    );

                    // Positive control: boundary permitting CreateSession succeeds.
                    let wide = make_iam_policy("Allow", "s3express:CreateSession");
                    let cred_wide = issue_credential(&iam, ACCOUNT, Some(wide), is_sa, HashMap::new()).await;
                    let req_wide = make_args(
                        &cred_wide.access_key,
                        S3ExpressAction::CreateSessionAction,
                        bucket_arn,
                        cred_wide.claims.as_ref().expect("claims"),
                        &conditions,
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_express_policies(&req_wide, Some((bucket_arn, &bp_allow_all)), None)
                                .await,
                            Ok(true)
                        ),
                        "is_sa={is_sa} matching sessionPolicy must succeed"
                    );
                }

                // 2. Bounded federated SA carrying FEDERATED_POLICY_BOUNDARY_CLAIM excluding
                //    CreateSession MUST NOT escape via a directory bucket policy Allow *.
                let fed_doc = PolicyDoc::new(make_iam_policy("Allow", "s3express:*"));
                iam.store
                    .cache
                    .add_or_update_policy_doc("fed-express-pol", &fed_doc, OffsetDateTime::now_utc());
                let fed_parent = "oidc-virtual-parent";
                for (boundary_action, expected) in [
                    ("s3express:ListAllMyDirectoryBuckets", false),
                    ("s3express:CreateSession", true),
                ] {
                    let boundary_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(
                        serde_json::to_vec(&make_iam_policy("Allow", boundary_action)).expect("encode boundary"),
                    );
                    let fed_claims = HashMap::from([
                        ("iss".to_owned(), json!("rustfs-oidc")),
                        ("oidc_provider".to_owned(), json!("test-idp")),
                        ("sub".to_owned(), json!("sub-1")),
                        (OIDC_VIRTUAL_PARENT_CLAIM.to_owned(), json!(fed_parent)),
                        (VERIFIED_FEDERATED_POLICY_CLAIM.to_owned(), json!(true)),
                        ("policy".to_owned(), json!("fed-express-pol")),
                        (FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), json!(boundary_b64)),
                    ]);
                    let fed_cred = issue_credential(&iam, fed_parent, None, true, fed_claims).await;
                    let req_fed = make_args(
                        &fed_cred.access_key,
                        S3ExpressAction::CreateSessionAction,
                        bucket_arn,
                        fed_cred.claims.as_ref().expect("fed claims"),
                        &conditions,
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_express_policies(&req_fed, Some((bucket_arn, &bp_allow_all)), None)
                                .await,
                            Ok(val) if val == expected
                        ),
                        "federated boundary {boundary_action} expected={expected}"
                    );
                }

                // 3. Inherited SA and STS session MUST NOT bypass explicit parent Principal Deny
                //    in either the directory bucket policy or the directory AP policy.
                let bp_deny_parent = make_express_policy("Deny", ACCOUNT, "s3express:*", bucket_arn);
                let ap_deny_parent = make_express_policy("Deny", ACCOUNT, "s3express:*", ap_arn);
                let ap_allow_parent = make_express_policy("Allow", ACCOUNT, "s3express:CreateSession", ap_arn);
                let ap_allow_other = make_express_policy("Allow", "some-other-user", "s3express:CreateSession", ap_arn);
                for is_sa in [true, false] {
                    let cred = issue_credential(&iam, ACCOUNT, None, is_sa, HashMap::new()).await;
                    let req_bucket = make_args(
                        &cred.access_key,
                        S3ExpressAction::CreateSessionAction,
                        bucket_arn,
                        cred.claims.as_ref().expect("claims"),
                        &conditions,
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_express_policies(&req_bucket, Some((bucket_arn, &bp_deny_parent)), None)
                                .await,
                            Ok(false)
                        ),
                        "is_sa={is_sa} must honor bucket policy Deny naming parent_user"
                    );

                    let req_ap = make_args(
                        &cred.access_key,
                        S3ExpressAction::CreateSessionAction,
                        ap_arn,
                        cred.claims.as_ref().expect("claims"),
                        &conditions,
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_express_policies(&req_ap, None, Some((ap_arn, &ap_deny_parent)))
                                .await,
                            Ok(false)
                        ),
                        "is_sa={is_sa} must honor AP policy Deny naming parent_user"
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_express_policies(&req_ap, None, Some((ap_arn, &ap_allow_other)))
                                .await,
                            Ok(false)
                        ),
                        "is_sa={is_sa} must require AP policy delegation when AP policy is present"
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_express_policies(&req_ap, None, Some((ap_arn, &ap_allow_parent)))
                                .await,
                            Ok(true)
                        ),
                        "is_sa={is_sa} succeeds when AP policy delegates to parent"
                    );
                }

                // 4. Control-plane action cannot be granted solely by a directory bucket policy.
                attach(&iam, ACCOUNT, None);
                let bp_allow_ctrl = make_express_policy("Allow", ACCOUNT, "s3express:GetBucketPolicy", bucket_arn);
                let empty_claims = HashMap::new();
                let req_ctrl = make_args(ACCOUNT, S3ExpressAction::GetBucketPolicyAction, bucket_arn, &empty_claims, &conditions);
                assert!(matches!(
                    iam.is_allowed_with_express_policies(&req_ctrl, Some((bucket_arn, &bp_allow_ctrl)), None)
                        .await,
                    Ok(false)
                ));
                let req_session =
                    make_args(ACCOUNT, S3ExpressAction::CreateSessionAction, bucket_arn, &empty_claims, &conditions);
                assert!(matches!(
                    iam.is_allowed_with_express_policies(&req_session, Some((bucket_arn, &bp_allow_all)), None)
                        .await,
                    Ok(true)
                ));
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn resource_policy_opa_path_loads_bucket_tags_and_fails_closed() {
            fixture(|iam| async move {
                let conditions = HashMap::from([
                    ("userid".to_owned(), vec!["tag-user".to_owned()]),
                    ("ExistingBucketTag/Department".to_owned(), vec!["forged".to_owned()]),
                    ("existingbuckettag/role".to_owned(), vec!["forged".to_owned()]),
                ]);
                let claims = HashMap::from([("keystone_scope".to_owned(), json!("project"))]);
                let mut request = args("keystone:tag-user", &claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "finance";
                request.object = "";
                *iam.store.api.bucket_tags.lock().expect("tag state") =
                    Ok(HashMap::from([("Department".to_owned(), "Finance".to_owned())]));
                let (plugin, receiver) = opa_response("200 OK", r#"{"result":true}"#).await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                assert!(
                    matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)),
                    "OPA resource-policy path must authorize with loaded bucket tags"
                );
                let input = receiver.await.expect("resource-policy OPA input");
                assert_eq!(
                    input["input"]["context"]["conditions"],
                    json!({"userid": ["tag-user"], "ExistingBucketTag/Department": ["Finance"]}),
                    "OPA resource-policy path must replace untrusted bucket tag conditions"
                );

                *iam.store.api.bucket_tags.lock().expect("tag state") = Err(Error::other("bucket metadata unavailable"));
                let result = iam.is_allowed_with_resource_policy(&request, None).await;
                assert!(
                    result.is_err(),
                    "OPA resource-policy path must propagate unreadable bucket tags: {result:?}"
                );
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn resource_policy_opa_path_rejects_disabled_and_derived_identities() {
            fixture(|iam| async move {
                let conditions = conditions();
                let (plugin, receiver) = opa_response("200 OK", r#"{"result":true}"#).await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;

                let disabled = UserIdentity::from(Credentials {
                    access_key: "disabled-resource-user".to_owned(),
                    secret_key: "disabled-resource-secret".to_owned(),
                    status: rustfs_policy::auth::ACCOUNT_OFF.to_owned(),
                    ..Default::default()
                });
                iam.store
                    .api
                    .save_user_identity("disabled-resource-user", UserType::Reg, disabled, None)
                    .await
                    .expect("persist disabled resource-policy user");
                let claims = HashMap::new();
                let mut request = args("disabled-resource-user", &claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                let result = iam.is_allowed_with_resource_policy(&request, None).await;
                assert!(
                    matches!(result, Err(Error::IAMActionNotAllowed)),
                    "disabled local user must not pass through OPA: {result:?}"
                );

                let sa_claim = iam_policy_claim_name_sa();
                for (account, claim, value) in [
                    ("missing-session-policy", "sessionPolicy", json!("opaque")),
                    ("missing-extracted-session", "sessionPolicy-extracted", json!("opaque")),
                    ("missing-federated", "x-rustfs-internal-federated-policy", json!(true)),
                    ("missing-federated-boundary", FEDERATED_POLICY_BOUNDARY_CLAIM, json!("opaque")),
                    ("missing-service-policy", sa_claim.as_str(), json!("opaque")),
                    ("missing-site-replicator", SITE_REPLICATOR_CLAIM, json!(true)),
                    ("missing-oidc-virtual-parent", OIDC_VIRTUAL_PARENT_CLAIM, json!("parent")),
                    ("missing-oidc-explicit", OIDC_EXPLICIT_POLICIES_CLAIM, json!([])),
                    ("missing-role", "roleArn", json!("arn:aws:sts::123456789012:role/test")),
                    ("missing-oidc", "iss", json!("rustfs-oidc")),
                ] {
                    let claims = HashMap::from([(claim.to_owned(), value)]);
                    let mut request = args(account, &claims, &conditions);
                    request.action = Action::S3Action(S3Action::ListBucketAction);
                    request.bucket = "bucket";
                    request.object = "";
                    let result = iam.is_allowed_with_resource_policy(&request, None).await;
                    assert!(
                        matches!(result, Err(Error::IAMActionNotAllowed)),
                        "{claim} on a missing identity must not pass through OPA: {result:?}"
                    );
                }

                let external_claims = HashMap::from([("keystone_scope".to_owned(), json!("project"))]);
                let mut request = args("keystone:allowed-user", &external_claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                *iam.store.api.bucket_tags.lock().expect("tag state") = Ok(HashMap::new());
                assert!(
                    matches!(iam.is_allowed_with_resource_policy(&request, None).await, Ok(true)),
                    "genuine external identity must still reach OPA"
                );
                receiver.await.expect("external identity reaches OPA");
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn only_direct_root_uses_local_bucket_checks_with_opa() {
            fixture(|iam| async move {
                ensure_test_global_credentials();
                let root = crate::root_credentials::credentials().expect("test root credentials");
                let session = issue_credential(&iam, &root.access_key, None, false, HashMap::new()).await;
                let (plugin, _receiver) = opa_response("200 OK", r#"{"result":true}"#).await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                let conditions = conditions();
                let claims = HashMap::new();
                let request = Args {
                    action: Action::S3Action(S3Action::ListBucketAction),
                    bucket: "bucket",
                    object: "",
                    is_owner: true,
                    ..args(&root.access_key, &claims, &conditions)
                };
                let prepared = iam
                    .prepare_resource_policy_auth_for_args(&request)
                    .await
                    .expect("prepare root");
                assert!(!prepared.requires_policy_plugin());
                let deny = serde_json::from_value::<BucketPolicy>(json!({
                    "Version":"2012-10-17",
                    "Statement":[{"Effect":"Deny","Principal":"*","Action":"s3:ListBucket","Resource":"arn:aws:s3:::bucket"}]
                }))
                .expect("parse bucket deny");
                assert!(
                    iam.is_allowed_with_prepared_resource_policy(&prepared, &request, None)
                        .await
                        .expect("root access")
                );
                assert!(
                    !iam.is_allowed_with_prepared_resource_policy(&prepared, &request, Some(&deny))
                        .await
                        .expect("bucket denial")
                );
                for (account, claims, is_owner) in [
                    (ACCOUNT, &claims, false),
                    (session.access_key.as_str(), session.claims.as_ref().expect("session claims"), true),
                ] {
                    let other = Args {
                        account,
                        claims,
                        is_owner,
                        ..request.clone()
                    };
                    assert!(
                        iam.prepare_resource_policy_auth_for_args(&other)
                            .await
                            .expect("prepare non-root")
                            .requires_policy_plugin()
                    );
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn prepared_resource_policy_auth_reuses_loaded_identity() {
            fixture(|iam| async move {
                let conditions = conditions();
                let claims = HashMap::from([("keystone_scope".to_owned(), json!("project"))]);
                let mut request = args("keystone:prepared-user", &claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                *iam.store.api.bucket_tags.lock().expect("tag state") = Ok(HashMap::new());
                let previous = IamSys::<StsTestMockStore>::policy_plugin_state().await;
                let (plugin, receiver) = opa_response("200 OK", r#"{"result":true}"#).await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                let prepared = iam
                    .prepare_resource_policy_auth_for_args(&request)
                    .await
                    .expect("prepare resource policy auth");
                let reads_after_prepare = iam.store.api.load_user_calls.load(std::sync::atomic::Ordering::SeqCst);
                let allowed = iam.is_allowed_with_prepared_resource_policy(&prepared, &request, None).await;
                let reads_after_check = iam.store.api.load_user_calls.load(std::sync::atomic::Ordering::SeqCst);
                let input = receiver.await.expect("prepared OPA input");
                get_policy_plugin_state().store(Arc::new(previous));
                assert_eq!(reads_after_prepare, 3, "one cache miss should probe the three user types once");
                assert!(matches!(allowed, Ok(true)), "prepared resource-policy auth must authorize through OPA");
                assert_eq!(
                    reads_after_check, reads_after_prepare,
                    "prepared resource-policy auth must not reload identity storage"
                );
                assert_eq!(input["input"]["identity"]["account"], "keystone:prepared-user");
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn resource_policy_opa_name_with_slash_passes_through() {
            fixture(|iam| async move {
                let conditions = conditions();
                let claims = HashMap::from([("keystone_scope".to_owned(), json!("project"))]);
                let mut request = args("keystone/oauth-user", &claims, &conditions);
                request.action = Action::S3Action(S3Action::ListBucketAction);
                request.bucket = "bucket";
                request.object = "";
                *iam.store.api.bucket_tags.lock().expect("tag state") = Ok(HashMap::new());
                let previous = IamSys::<StsTestMockStore>::policy_plugin_state().await;
                let (plugin, receiver) = opa_response("200 OK", r#"{"result":true}"#).await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                let allowed = iam.is_allowed_with_resource_policy(&request, None).await;
                let reads = iam.store.api.load_user_calls.load(std::sync::atomic::Ordering::SeqCst);
                let input = receiver.await.expect("slash-name OPA input");
                get_policy_plugin_state().store(Arc::new(previous));
                assert!(
                    matches!(allowed, Ok(true)),
                    "external OPA names containing '/' must not fail IAM record validation"
                );
                assert_eq!(input["input"]["identity"]["account"], "keystone/oauth-user");
                assert_eq!(reads, 0, "unloadable external names must skip IAM storage reads");
            })
            .await;
        }

        async fn opa_response(status: &str, body: &str) -> (opa::AuthZPlugin, tokio::task::JoinHandle<Value>) {
            use tokio::io::{AsyncBufReadExt, BufReader};
            let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind Vector OPA fixture");
            let url = format!("http://{}/decision", listener.local_addr().expect("fixture address"));
            let response = format!("HTTP/1.1 {status}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}", body.len());
            let receiver = tokio::spawn(async move {
                tokio::time::timeout(std::time::Duration::from_secs(10), async {
                    let (stream, _) = listener.accept().await.expect("accept Vector OPA request");
                    let mut stream = BufReader::new(stream);
                    let mut length = None;
                    loop {
                        let mut line = String::new();
                        assert!(stream.read_line(&mut line).await.expect("read OPA header") > 0);
                        if line == "\r\n" {
                            break;
                        }
                        if let Some((name, value)) = line.split_once(':')
                            && name.eq_ignore_ascii_case("content-length")
                        {
                            length = Some(value.trim().parse::<usize>().expect("OPA content length"));
                        }
                    }
                    let mut bytes = vec![0; length.expect("OPA body length")];
                    stream.read_exact(&mut bytes).await.expect("read OPA body");
                    stream
                        .get_mut()
                        .write_all(response.as_bytes())
                        .await
                        .expect("send OPA response");
                    serde_json::from_slice(&bytes).expect("OPA JSON input")
                })
                .await
                .expect("OPA fixture request completed")
            });
            (
                opa::AuthZPlugin::new(opa::Args {
                    url,
                    auth_token: String::new(),
                }),
                receiver,
            )
        }

        #[tokio::test]
        #[serial]
        async fn opa_uses_vector_facts_and_its_denials_cannot_be_supplemented() {
            fixture(|iam| async move {
                let mut conditions = conditions();
                conditions.insert("VectorBucketTag/team".to_owned(), vec!["science".to_owned()]);
                conditions.insert("ResourceTag/project".to_owned(), vec!["search".to_owned()]);
                let claims = HashMap::new();
                let request = args(ACCOUNT, &claims, &conditions);
                let resource = resource_policy(ACCOUNT, "Allow");
                for (status, body, expected) in [
                    ("200 OK", r#"{"result":true}"#, true),
                    ("200 OK", r#"{"result":false}"#, false),
                    ("503 Service Unavailable", "unavailable", false),
                    ("200 OK", "invalid-json", false),
                ] {
                    let (plugin, receiver) = opa_response(status, body).await;
                    IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                    let result = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                    assert!(matches!(result, Ok(value) if value == expected), "OPA {status}/{body}: {result:?}");
                    let input = receiver.await.expect("join OPA fixture");
                    assert_eq!(input["input"]["resource"]["bucket"], "vector-bucket");
                    assert_eq!(
                        input["input"]["resource"]["arn"],
                        "arn:aws:s3vectors:us-east-1::bucket/vector-bucket/index/vector-index"
                    );
                    assert_eq!(input["input"]["action"], "s3vectors:GetVectors");
                    assert_eq!(input["input"]["context"]["conditions"]["VectorBucketTag/team"], json!(["science"]));
                    assert_eq!(input["input"]["context"]["conditions"]["ResourceTag/project"], json!(["search"]));
                }
                for state in [PolicyPluginState::Initializing, PolicyPluginState::Failed] {
                    get_policy_plugin_state().store(Arc::new(state));
                    assert!(matches!(
                        iam.is_allowed_with_resource_policy(&request, Some(&resource)).await,
                        Err(Error::IamSysNotInitialized)
                    ));
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn opa_group_inputs_follow_current_membership_for_users_and_sessions() {
            fixture(|iam| async move {
                let conditions = conditions();
                let mut parent = iam.store.get_user(ACCOUNT).await.expect("fixture parent");
                parent.credentials.groups = Some(vec!["claim-group".to_owned()]);
                iam.store
                    .cache
                    .add_or_update_user(ACCOUNT, &parent, OffsetDateTime::now_utc());
                iam.store.cache.add_or_update_group(
                    "current-group",
                    &GroupInfo::new(vec![ACCOUNT.to_owned()]),
                    OffsetDateTime::now_utc(),
                );
                let mut session = issue_credential(&iam, ACCOUNT, None, false, HashMap::new()).await;
                session.groups = Some(vec!["stale-issued-group".to_owned()]);
                store_credential(&iam, &session).await;
                let empty_claims = HashMap::new();
                for (members, expected) in [
                    (HashSet::from(["current-group".to_owned()]), vec!["claim-group", "current-group"]),
                    (HashSet::new(), vec!["claim-group"]),
                ] {
                    iam.store
                        .cache
                        .add_or_update_user_group_membership(ACCOUNT, &members, OffsetDateTime::now_utc());
                    for credential in [&parent.credentials, &session] {
                        let request = Args {
                            groups: &credential.groups,
                            ..args(&credential.access_key, credential.claims.as_ref().unwrap_or(&empty_claims), &conditions)
                        };
                        let (plugin, receiver) = opa_response("200 OK", r#"{"result":true}"#).await;
                        IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                        let result = iam.is_allowed_with_resource_policy(&request, None).await;
                        let input = receiver.await.expect("OPA group input receiver");
                        assert!(matches!(result, Ok(true)), "OPA group request must be allowed: {result:?}");
                        assert_eq!(input["input"]["identity"]["account"], credential.access_key);
                        assert_eq!(input["input"]["identity"]["groups"], json!(expected));
                    }
                }
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn opa_allow_still_requires_session_and_resource_boundaries() {
            fixture(|iam| async move {
                let conditions = conditions();
                let session =
                    issue_credential(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:GetIndex")), false, HashMap::new()).await;
                let resource = resource_policy(&session.access_key, "Allow");
                let request = args(&session.access_key, session.claims.as_ref().expect("verified claims"), &conditions);
                let (plugin, receiver) = opa_response("200 OK", r#"{"result":true}"#).await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(plugin).await;
                let denied_session = iam.is_allowed_with_resource_policy(&request, Some(&resource)).await;
                let claims = HashMap::new();
                let request = args(ACCOUNT, &claims, &conditions);
                let denied_resource = iam
                    .is_allowed_with_resource_policy(&request, Some(&resource_policy(ACCOUNT, "Deny")))
                    .await;
                let allowed = iam.is_allowed_with_resource_policy(&request, None).await;
                receiver.await.expect("OPA fixture only receives the unrestricted request");
                assert!(
                    matches!(denied_session, Ok(false)),
                    "OPA allow must retain session boundary: {denied_session:?}"
                );
                assert!(
                    matches!(denied_resource, Ok(false)),
                    "OPA allow must retain resource deny: {denied_resource:?}"
                );
                assert!(matches!(allowed, Ok(true)), "OPA remains the identity authority: {allowed:?}");
            })
            .await;
        }

        #[tokio::test]
        #[serial]
        async fn derived_service_accounts_and_sts_sessions_bind_parent_resource_deny_and_allow() {
            fixture(|iam| async move {
                let conditions = conditions();
                for service in [false, true] {
                    attach(&iam, ACCOUNT, Some(policy("Allow", "s3vectors:*")));
                    let unrestricted = issue_credential(
                        &iam,
                        ACCOUNT,
                        Some(policy("Allow", "s3vectors:*")),
                        service,
                        HashMap::new(),
                    )
                    .await;
                    let request = args(
                        &unrestricted.access_key,
                        unrestricted.claims.as_ref().expect("verified claims"),
                        &conditions,
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_resource_policy(&request, Some(&resource_policy(ACCOUNT, "Deny")))
                                .await,
                            Ok(false)
                        ),
                        "service={service}: explicit resource-policy Deny on parent must bind derived credentials"
                    );

                    attach(&iam, ACCOUNT, None);
                    let allowed = iam
                        .is_allowed_with_resource_policy(&request, Some(&resource_policy(ACCOUNT, "Allow")))
                        .await;
                    assert!(
                        matches!(allowed, Ok(true)),
                        "service={service}: resource-policy Allow on parent must authorize session-allowed derived credentials, got {allowed:?}"
                    );

                    let narrowed = issue_credential(
                        &iam,
                        ACCOUNT,
                        Some(policy("Allow", "s3vectors:GetIndex")),
                        service,
                        HashMap::new(),
                    )
                    .await;
                    let narrowed_request = args(
                        &narrowed.access_key,
                        narrowed.claims.as_ref().expect("verified narrowed claims"),
                        &conditions,
                    );
                    assert!(
                        matches!(
                            iam.is_allowed_with_resource_policy(&narrowed_request, Some(&resource_policy(ACCOUNT, "Allow")))
                                .await,
                            Ok(false)
                        ),
                        "service={service}: session policy boundary must intersect parent resource-policy Allow"
                    );
                }
            })
            .await;
        }
    }

    #[test]
    fn test_combined_policy_for_view_returns_regular_policy() {
        let policy = Policy {
            version: "2012-10-17".to_string(),
            ..Default::default()
        };
        let prepared = PreparedIamAuth {
            needs_existing_object_tag: false,
            mode: PreparedIamMode::Regular { combined_policy: policy },
        };

        let resolved = prepared.combined_policy_for_view();
        assert_eq!(resolved.map(|p| p.version.as_str()), Some("2012-10-17"));
    }

    #[tokio::test]
    async fn permission_probe_potential_respects_session_and_federated_boundaries() {
        let write = Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"}]}"#).expect("write policy");
        let read = Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}"#).expect("read policy");
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = Args {
            account: "caller",
            groups: &None,
            action: Action::S3Action(rustfs_policy::policy::action::S3Action::PutObjectAction),
            bucket: "bucket",
            object: "",
            conditions: &conditions,
            claims: &claims,
            is_owner: false,
            deny_only: false,
        };
        let sts = PreparedIamAuth {
            needs_existing_object_tag: false,
            mode: PreparedIamMode::Sts {
                is_owner: false,
                combined_policy: write.clone(),
                session_policy: PreparedSessionPolicy::Policy(read.clone()),
            },
        };
        assert!(
            !sts.action_potential(&args).await,
            "read-only session cannot advertise a parent write grant"
        );
        let service = PreparedIamAuth {
            needs_existing_object_tag: false,
            mode: PreparedIamMode::ServiceAccount {
                is_owner: false,
                bypass_parent_policy: false,
                parent_user: "parent".into(),
                combined_policy: write,
                federated_boundary: Some(read),
                mode: PreparedServicePolicyMode::Inherited,
                session_policy: PreparedSessionPolicy::None,
            },
        };
        assert!(
            !service.action_potential(&args).await,
            "federated boundary cannot be omitted from discoverability"
        );
    }

    #[tokio::test]
    async fn permission_probe_detects_unknown_conditions_in_session_policy() {
        let write = Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*"}]}"#).expect("write policy");
        let session = Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*","Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}]}"#).expect("conditional session policy");
        let prepared = PreparedIamAuth {
            needs_existing_object_tag: false,
            mode: PreparedIamMode::Sts {
                is_owner: false,
                combined_policy: write,
                session_policy: PreparedSessionPolicy::Policy(session),
            },
        };
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = Args {
            account: "caller",
            groups: &None,
            action: Action::S3Action(rustfs_policy::policy::action::S3Action::PutObjectAction),
            bucket: "bucket",
            object: "object",
            conditions: &conditions,
            claims: &claims,
            is_owner: false,
            deny_only: false,
        };
        assert!(prepared.has_unknown_probe_conditions(&args).await);
    }

    #[tokio::test]
    async fn permission_probe_known_parent_denial_resolves_unknown_session_allow() {
        let read = Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}"#).expect("read policy");
        let unknown = Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*","Condition":{"Null":{"s3:x-amz-server-side-encryption":"true"}}}]}"#).expect("unknown session");
        let prepared = PreparedIamAuth {
            needs_existing_object_tag: false,
            mode: PreparedIamMode::Sts {
                is_owner: false,
                combined_policy: read,
                session_policy: PreparedSessionPolicy::Policy(unknown),
            },
        };
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = Args {
            account: "caller",
            groups: &None,
            action: Action::S3Action(rustfs_policy::policy::action::S3Action::PutObjectAction),
            bucket: "bucket",
            object: "object",
            conditions: &conditions,
            claims: &claims,
            is_owner: false,
            deny_only: false,
        };
        assert_eq!(prepared.probe_decision(&args).await, Some(false));
        assert!(!prepared.has_unknown_probe_conditions(&args).await);
    }

    #[tokio::test]
    async fn permission_probe_does_not_disable_opaque_policy_provider_authorization() {
        let prepared = PreparedIamAuth {
            needs_existing_object_tag: false,
            mode: PreparedIamMode::Opa,
        };
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let args = Args {
            account: "caller",
            groups: &None,
            action: Action::S3Action(rustfs_policy::policy::action::S3Action::PutObjectAction),
            bucket: "bucket",
            object: "object",
            conditions: &conditions,
            claims: &claims,
            is_owner: false,
            deny_only: false,
        };
        assert!(prepared.uses_policy_plugin());
        assert!(
            !prepared.has_unknown_probe_conditions(&args).await,
            "exact provider queries run the existing read-only evaluator"
        );
        assert!(prepared.action_potential(&args).await, "unknown targets keep an advisory entry hint");
    }

    #[test]
    fn test_combined_policy_for_view_returns_none_for_deny() {
        let prepared = PreparedIamAuth {
            needs_existing_object_tag: false,
            mode: PreparedIamMode::Deny,
        };

        assert!(prepared.combined_policy_for_view().is_none());
    }

    #[tokio::test]
    #[serial]
    async fn marked_signed_sts_denial_is_terminal_before_public_bucket_fallback() {
        let iam = IamSys::new(IamCache::new(StsTestMockStore::new(false)).await.unwrap());
        let previous = IamSys::<StsTestMockStore>::policy_plugin_state().await;
        let signing_key = "c07-test-token-signing-key";
        let mut metadata=HashMap::from([
            ("parent".into(),Value::String("sts-fallback-test-parent".into())),
            ("exp".into(),serde_json::json!((OffsetDateTime::now_utc()+time::Duration::hours(1)).unix_timestamp())),
            (SESSION_POLICY_NAME.into(),Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::mybucket/inside"]}]}"#))),
        ]);
        metadata.insert(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM.into(), Value::Bool(true));
        let mut marked = get_new_credentials_with_metadata(&metadata, signing_key).unwrap();
        marked.parent_user = "sts-fallback-test-parent".into();
        let marked_claims: HashMap<String, Value> = rustfs_policy::utils::extract_claims(&marked.session_token, signing_key)
            .expect("signed test credentials must decode")
            .claims;
        let marked_user = UserIdentity::from(marked.clone());
        iam.store
            .cache
            .add_or_update_sts_account(&marked.access_key, &marked_user, OffsetDateTime::now_utc());
        metadata.remove(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM);
        let mut ordinary = get_new_credentials_with_metadata(&metadata, signing_key).unwrap();
        ordinary.parent_user = marked.parent_user.clone();
        let ordinary_claims: HashMap<String, Value> = rustfs_policy::utils::extract_claims(&ordinary.session_token, signing_key)
            .expect("signed test credentials must decode")
            .claims;
        iam.store.cache.add_or_update_sts_account(
            &ordinary.access_key,
            &UserIdentity::from(ordinary.clone()),
            OffsetDateTime::now_utc(),
        );
        let groups = None;
        let conditions = HashMap::new();
        let args = Args {
            account: &marked.access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "mybucket",
            object: "outside",
            conditions: &conditions,
            is_owner: false,
            claims: &marked_claims,
            deny_only: false,
        };
        get_policy_plugin_state().store(Arc::new(PolicyPluginState::Disabled));
        let denied = iam.prepare_auth(&args).await;
        let disabled_terminal = matches!(iam.try_eval_prepared(&denied, &args).await, Err(Error::IAMActionNotAllowed));
        let inside = Args {
            object: "inside",
            ..args.clone()
        };
        let allowed = iam.prepare_auth(&inside).await;
        let inside_allowed = matches!(iam.try_eval_prepared(&allowed, &inside).await, Ok(true));
        let unmarked_args = Args {
            account: &ordinary.access_key,
            claims: &ordinary_claims,
            ..args.clone()
        };
        let unmarked = iam.prepare_auth(&unmarked_args).await;
        let ordinary_false = matches!(iam.try_eval_prepared(&unmarked, &unmarked_args).await, Ok(false));
        let public:rustfs_policy::policy::BucketPolicy=serde_json::from_value(serde_json::json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Principal":{"AWS":["*"]},"Action":["s3:GetObject"],"Resource":["arn:aws:s3:::mybucket/*"]}]})).unwrap();
        let public_allows = public
            .is_allowed(&rustfs_policy::policy::BucketPolicyArgs {
                account: &marked.access_key,
                groups: &groups,
                action: args.action,
                bucket: args.bucket,
                object: args.object,
                conditions: &conditions,
                is_owner: false,
            })
            .await;
        IamSys::<StsTestMockStore>::set_policy_plugin_client(opa::AuthZPlugin::new(opa::Args {
            url: "http://127.0.0.1:8181/allow".into(),
            auth_token: String::new(),
        }))
        .await;
        let opa_marked = iam.prepare_auth(&args).await;
        let ready_terminal = matches!(iam.try_eval_prepared(&opa_marked, &args).await, Err(Error::IAMActionNotAllowed));
        let opa_ordinary = iam.prepare_auth(&unmarked_args).await;
        let ordinary_keeps_opa = matches!(opa_ordinary.mode, PreparedIamMode::Opa);
        // The captured Disabled preparation stays on built-in intersection even
        // if an external policy client becomes ready before evaluation.
        let captured_still_terminal = matches!(iam.try_eval_prepared(&denied, &args).await, Err(Error::IAMActionNotAllowed));
        get_policy_plugin_state().store(Arc::new(PolicyPluginState::Initializing));
        let pending = iam.prepare_auth(&args).await;
        let initializing_terminal = matches!(iam.try_eval_prepared(&pending, &args).await, Err(Error::IAMActionNotAllowed));
        get_policy_plugin_state().store(Arc::new(PolicyPluginState::Failed));
        let failed = iam.prepare_auth(&args).await;
        let failed_terminal = matches!(iam.try_eval_prepared(&failed, &args).await, Err(Error::IAMActionNotAllowed));
        get_policy_plugin_state().store(Arc::new(previous));
        assert!(public_allows, "C07_PUBLIC_BUCKET_CONTROL: real public policy permits outside object");
        assert!(
            disabled_terminal && captured_still_terminal,
            "C07_SCOPE_TERMINAL_BOUND: bucket policy must not rescue restricted scope denial"
        );
        assert!(
            ready_terminal && initializing_terminal && failed_terminal,
            "C07_EXTERNAL_POLICY_BOUND: marked persisted STS cannot enter OPA"
        );
        assert!(
            inside_allowed && ordinary_false && ordinary_keeps_opa,
            "C07_UNMARKED_COMPAT: preserve ordinary STS and valid marked scope"
        );
    }

    #[tokio::test]
    async fn service_account_self_service_deny_check_allows_active_policyless_user_only() {
        let iam_sys = test_iam_sys().await;
        let now = OffsetDateTime::now_utc();
        let active_user = UserIdentity::from(Credentials {
            access_key: "policyless-enabled".to_string(),
            secret_key: "longenoughsecret".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        let inactive_user = UserIdentity::from(Credentials {
            access_key: "policyless-disabled".to_string(),
            secret_key: "longenoughsecret".to_string(),
            status: rustfs_policy::auth::ACCOUNT_OFF.to_string(),
            ..Default::default()
        });
        iam_sys.store.cache.with_write_lock(|cache| {
            cache.add_or_update_user("policyless-enabled", &active_user, now);
            cache.add_or_update_user("policyless-disabled", &inactive_user, now);
        });

        let groups = None;
        let claims = HashMap::new();
        let conditions = HashMap::new();
        for action in [
            AdminAction::ListServiceAccountsAdminAction,
            AdminAction::RemoveServiceAccountAdminAction,
        ] {
            let active_self_args = Args {
                account: "policyless-enabled",
                groups: &groups,
                action: Action::AdminAction(action),
                bucket: "",
                conditions: &conditions,
                is_owner: false,
                object: "",
                claims: &claims,
                deny_only: true,
            };
            assert!(
                iam_sys.is_allowed(&active_self_args).await,
                "active policyless user must retain self-service for {action:?}"
            );

            let active_full_args = Args {
                deny_only: false,
                ..active_self_args.clone()
            };
            assert!(
                !iam_sys.is_allowed(&active_full_args).await,
                "active policyless user must not satisfy deny_only=false for {action:?}"
            );

            let inactive_self_args = Args {
                account: "policyless-disabled",
                ..active_self_args
            };
            assert!(
                !iam_sys.is_allowed(&inactive_self_args).await,
                "inactive policyless user must be denied for {action:?}"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn plugin_attempt_sts_is_terminally_denied_for_service_account_self_service_checks() {
        ensure_test_global_credentials();
        let iam = IamSys::new(IamCache::new(StsTestMockStore::new(false)).await.unwrap());
        let previous = IamSys::<StsTestMockStore>::policy_plugin_state().await;
        let signing_key = crate::root_credentials::token_signing_key().expect("test signing key");
        let mut metadata = HashMap::from([
            ("parent".into(), Value::String("sts-fallback-test-parent".into())),
            (
                "exp".into(),
                serde_json::json!((OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp()),
            ),
            (
                SESSION_POLICY_NAME.into(),
                Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::mybucket/inside"]}]}"#,
                )),
            ),
        ]);
        metadata.insert(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM.into(), Value::Bool(true));
        let mut marked = get_new_credentials_with_metadata(&metadata, &signing_key).unwrap();
        marked.parent_user = "sts-fallback-test-parent".into();
        let marked_claims: HashMap<String, Value> = rustfs_policy::utils::extract_claims(&marked.session_token, &signing_key)
            .expect("signed test credentials must decode")
            .claims;
        iam.store.cache.add_or_update_sts_account(
            &marked.access_key,
            &UserIdentity::from(marked.clone()),
            OffsetDateTime::now_utc(),
        );

        metadata.remove(PLUGIN_ATTEMPT_CREDENTIAL_CLAIM);
        let mut ordinary = get_new_credentials_with_metadata(&metadata, &signing_key).unwrap();
        ordinary.parent_user = marked.parent_user.clone();
        let ordinary_claims: HashMap<String, Value> = rustfs_policy::utils::extract_claims(&ordinary.session_token, &signing_key)
            .expect("signed test credentials must decode")
            .claims;
        iam.store.cache.add_or_update_sts_account(
            &ordinary.access_key,
            &UserIdentity::from(ordinary.clone()),
            OffsetDateTime::now_utc(),
        );

        let groups = None;
        let conditions = HashMap::new();
        get_policy_plugin_state().store(Arc::new(PolicyPluginState::Disabled));
        let mut results = Vec::new();
        for action in [
            AdminAction::ListServiceAccountsAdminAction,
            AdminAction::RemoveServiceAccountAdminAction,
        ] {
            let marked_args = Args {
                account: &marked.access_key,
                groups: &groups,
                action: Action::AdminAction(action),
                bucket: "",
                conditions: &conditions,
                is_owner: false,
                object: "",
                claims: &marked_claims,
                deny_only: true,
            };
            let prepared_marked = iam.prepare_auth(&marked_args).await;
            let terminal = matches!(prepared_marked.mode, PreparedIamMode::TerminalDeny)
                && matches!(
                    iam.try_eval_prepared(&prepared_marked, &marked_args).await,
                    Err(Error::IAMActionNotAllowed)
                )
                && !iam.is_allowed(&marked_args).await;

            let ordinary_args = Args {
                account: &ordinary.access_key,
                claims: &ordinary_claims,
                ..marked_args.clone()
            };
            let ordinary_allowed = iam.is_allowed(&ordinary_args).await;
            results.push((action, terminal, ordinary_allowed));
        }
        get_policy_plugin_state().store(Arc::new(previous));

        for (action, terminal, ordinary_allowed) in results {
            assert!(
                terminal,
                "plugin-attempt STS with S3-only session policy must receive TerminalDeny on deny_only self-service check for {action:?}"
            );
            assert!(
                ordinary_allowed,
                "unmarked STS session whose parent has no explicit admin deny retains self-service fallback for {action:?}"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn restricted_vending_rejects_actual_external_policy_plugin_state() {
        let previous = IamSys::<StsTestMockStore>::policy_plugin_state().await;
        IamSys::<StsTestMockStore>::set_policy_plugin_client(opa::AuthZPlugin::new(opa::Args {
            url: "http://127.0.0.1:8181/v1/data/rustfs/authz/allow".into(),
            auth_token: String::new(),
        }))
        .await;
        let active_rejected = IamSys::<StsTestMockStore>::ensure_restricted_credential_vending()
            .await
            .is_err();
        get_policy_plugin_state().store(Arc::new(PolicyPluginState::Initializing));
        let initializing_rejected = IamSys::<StsTestMockStore>::ensure_restricted_credential_vending()
            .await
            .is_err();
        get_policy_plugin_state().store(Arc::new(PolicyPluginState::Failed));
        let failed_rejected = IamSys::<StsTestMockStore>::ensure_restricted_credential_vending()
            .await
            .is_err();
        get_policy_plugin_state().store(Arc::new(PolicyPluginState::Disabled));
        let disabled_allowed = IamSys::<StsTestMockStore>::ensure_restricted_credential_vending()
            .await
            .is_ok();
        get_policy_plugin_state().store(Arc::new(previous));
        assert!(
            active_rejected && initializing_rejected && failed_rejected,
            "C07_EXTERNAL_POLICY_BOUND: external authorization cannot bypass minted session scope"
        );
        assert!(disabled_allowed);
    }

    #[tokio::test]
    #[serial]
    async fn opa_cannot_authorize_disabled_parents_of_derived_credentials() {
        let iam = IamSys::new(IamCache::new(StsTestMockStore::new(false)).await.expect("initialize IAM"));
        let previous = IamSys::<StsTestMockStore>::policy_plugin_state().await;
        IamSys::<StsTestMockStore>::set_policy_plugin_client(opa::AuthZPlugin::new(opa::Args {
            url: "http://127.0.0.1:1/allow".to_string(),
            auth_token: String::new(),
        }))
        .await;
        let mut outcomes = Vec::new();
        for (service_account, spoofed_oidc_claims) in [(false, false), (true, false), (true, true)] {
            let parent = "opa-disabled-parent";
            let account = if service_account {
                "opa-service-child"
            } else {
                "opa-session-child"
            };
            let mut parent_identity = UserIdentity::new(Credentials {
                access_key: parent.to_string(),
                secret_key: "parent-secret".to_string(),
                status: ACCOUNT_ON.to_string(),
                ..Default::default()
            });
            let mut claims = HashMap::from([("parent".to_string(), Value::String(parent.to_string()))]);
            if service_account {
                claims.insert(iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string()));
            }
            if spoofed_oidc_claims {
                claims.extend([
                    ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
                    ("oidc_provider".to_string(), Value::String("custom-provider".to_string())),
                    ("sub".to_string(), Value::String("custom-subject".to_string())),
                ]);
            }
            let child = UserIdentity::new(Credentials {
                access_key: account.to_string(),
                secret_key: "child-secret".to_string(),
                session_token: "signed-session".to_string(),
                parent_user: parent.to_string(),
                status: ACCOUNT_ON.to_string(),
                claims: Some(claims.clone()),
                ..Default::default()
            });
            iam.store.cache.add_or_update_user(account, &child, OffsetDateTime::now_utc());
            let conditions = HashMap::new();
            let args = Args {
                account,
                groups: &None,
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "bucket",
                object: "object",
                conditions: &conditions,
                claims: &claims,
                is_owner: false,
                deny_only: false,
            };
            for enabled in [true, false, true] {
                parent_identity.credentials.status = if enabled { "on" } else { "off" }.to_string();
                iam.store
                    .cache
                    .add_or_update_user(parent, &parent_identity, OffsetDateTime::now_utc());
                let prepared = iam.prepare_auth(&args).await;
                let correct = if enabled {
                    matches!(prepared.mode, PreparedIamMode::Opa)
                } else {
                    matches!(iam.try_eval_prepared(&prepared, &args).await, Err(Error::IAMActionNotAllowed))
                };
                outcomes.push((service_account, spoofed_oidc_claims, enabled, correct));
            }
        }
        get_policy_plugin_state().store(Arc::new(previous));
        for (service_account, spoofed_oidc_claims, enabled, correct) in outcomes {
            assert!(
                correct,
                "service_account={service_account}, spoofed_oidc_claims={spoofed_oidc_claims}, parent_enabled={enabled}"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn test_prepare_auth_requests_existing_object_tags_in_opa_mode() {
        let store = StsTestMockStore::new(false);
        let iam_sys = IamSys::new(IamCache::new(store).await.expect("initialize IAM cache"));
        let previous_state = IamSys::<StsTestMockStore>::policy_plugin_state().await;
        IamSys::<StsTestMockStore>::set_policy_plugin_client(opa::AuthZPlugin::new(opa::Args {
            url: "http://127.0.0.1:8181/v1/data/rustfs/authz/allow".to_string(),
            auth_token: String::new(),
        }))
        .await;

        let claims = HashMap::new();
        let groups = None;
        let conditions = HashMap::new();
        let args = Args {
            account: "opa-tag-test-user",
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &conditions,
            is_owner: false,
            object: "tagged-object",
            claims: &claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_auth(&args).await;
        let needs_initial_tags = prepared.needs_existing_object_tag;
        let needs_secondary_tags = prepared.needs_existing_object_tag_for_args(&args).await;
        get_policy_plugin_state().store(Arc::new(previous_state));

        assert!(needs_initial_tags, "OPA mode must request existing object tags before evaluation");
        assert!(needs_secondary_tags, "OPA mode must request existing object tags for secondary actions");
    }

    #[tokio::test]
    async fn test_prepare_auth_denies_while_policy_plugin_is_unavailable() {
        let store = StsTestMockStore::new(false);
        let iam_sys = IamSys::new(IamCache::new(store).await.expect("initialize IAM cache"));
        let claims = HashMap::new();
        let groups = None;
        let conditions = HashMap::new();
        let args = Args {
            account: "opa-unavailable-test-user",
            groups: &groups,
            action: Action::S3Action(S3Action::ListAllMyBucketsAction),
            bucket: "",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        let mut outcomes = Vec::new();
        for state in [PolicyPluginState::Initializing, PolicyPluginState::Failed] {
            let prepared = state
                .prepared_iam_auth()
                .expect("unavailable policy plugin must prepare fail-closed IAM auth");
            outcomes.push((
                matches!(&prepared.mode, PreparedIamMode::Deny),
                iam_sys.eval_prepared(&prepared, &args).await,
            ));
        }

        assert_eq!(outcomes, [(true, false), (true, false)]);
        assert!(PolicyPluginState::Disabled.prepared_iam_auth().is_none());
    }

    #[tokio::test]
    #[serial]
    async fn test_policy_plugin_state_fails_after_opa_validation_returns_503() {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind OPA validation test listener");
        let url = format!(
            "http://{}/v1/data/rustfs/authz/allow",
            listener.local_addr().expect("read listener address")
        );
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.expect("accept OPA validation connection");
            let mut request = [0_u8; 1024];
            let bytes = stream.read(&mut request).await.expect("read OPA validation request");
            assert!(bytes > 0, "OPA validation should send an HTTP request");
            stream
                .write_all(b"HTTP/1.1 503 Service Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
                .await
                .expect("write OPA unavailable response");
        });

        let state = temp_env::async_with_vars(
            [
                ("RUSTFS_POLICY_PLUGIN_URL", Some(url.as_str())),
                ("RUSTFS_POLICY_PLUGIN_AUTH_TOKEN", None),
            ],
            resolve_policy_plugin_state(),
        )
        .await;
        server.await.expect("join OPA validation test server");

        assert!(matches!(state, PolicyPluginState::Failed));
    }

    #[test]
    fn opa_bucket_tag_conditions_reuse_clean_input() {
        let empty = HashMap::new();
        let clean = HashMap::from([
            ("userid".to_string(), vec!["tag-user".to_string()]),
            ("ExistingBucketTagger/role".to_string(), vec!["unrelated".to_string()]),
        ]);
        for conditions in [&empty, &clean] {
            let result = opa_bucket_tag_conditions(conditions, HashMap::new());
            assert_eq!(result.as_ref(), conditions);
            assert!(
                matches!(result, Cow::Borrowed(borrowed) if std::ptr::eq(borrowed, conditions)),
                "clean, untagged authorization must reuse the existing conditions"
            );
        }
        let result = opa_bucket_tag_conditions(&clean, HashMap::from([("department".to_string(), "finance".to_string())]));
        assert_eq!(result.get("ExistingBucketTag/department"), Some(&vec!["finance".to_string()]));
        assert_eq!(result.get("userid"), clean.get("userid"));
        assert!(!clean.contains_key("ExistingBucketTag/department"));
    }

    #[test]
    fn opa_bucket_tag_conditions_sanitize_before_enrichment() {
        let mut untrusted = HashMap::from([("userid".to_string(), vec!["tag-user".to_string()])]);
        for key in [
            "ExistingBucketTag",
            "s3:ExistingBucketTag",
            "ExistingBucketTag/Department",
            "existingbuckettag/department",
            "S3:EXISTINGBUCKETTAG/role",
        ] {
            untrusted.insert(key.to_string(), vec!["forged".to_string()]);
        }
        let original = untrusted.clone();
        for tags in [
            HashMap::new(),
            HashMap::from([
                ("Department".to_string(), "Finance".to_string()),
                ("note".to_string(), String::new()),
                ("team/name".to_string(), "reporting".to_string()),
            ]),
        ] {
            let mut expected = HashMap::from([("userid".to_string(), vec!["tag-user".to_string()])]);
            for (key, value) in &tags {
                expected.insert(format!("ExistingBucketTag/{key}"), vec![value.clone()]);
            }
            let result = opa_bucket_tag_conditions(&untrusted, tags);
            assert_eq!(result.as_ref(), &expected);
            assert_eq!(untrusted, original, "enrichment must not alter reusable request conditions");
        }
    }

    #[tokio::test]
    #[serial]
    async fn opa_bucket_tags_replace_untrusted_conditions_and_lookup_errors_deny() {
        use tokio::io::{AsyncBufReadExt, BufReader};

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind OPA input receiver");
        let url = format!("http://{}/decision", listener.local_addr().expect("receiver address"));
        let receiver = tokio::spawn(async move {
            let mut payloads = Vec::new();
            for decision_index in 0..8 {
                let (stream, _) = listener.accept().await.expect("accept OPA request");
                let mut stream = BufReader::new(stream);
                let mut length = None;
                loop {
                    let mut line = String::new();
                    assert!(stream.read_line(&mut line).await.expect("read HTTP header") > 0);
                    if line == "\r\n" {
                        break;
                    }
                    if let Some((name, value)) = line.split_once(':')
                        && name.eq_ignore_ascii_case("content-length")
                    {
                        length = Some(value.trim().parse::<usize>().expect("HTTP body length"));
                    }
                }
                let mut body = vec![0; length.expect("OPA JSON has a content length")];
                stream.read_exact(&mut body).await.expect("read complete OPA body");
                payloads.push(serde_json::from_slice::<serde_json::Value>(&body).expect("OPA JSON"));
                let decision = if decision_index == 6 {
                    "{\"result\":false}"
                } else {
                    "{\"result\":true}"
                };
                let response = format!(
                    "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{decision}",
                    decision.len()
                );
                stream.get_mut().write_all(response.as_bytes()).await.expect("send decision");
            }
            payloads
        });
        let (outcomes, error, denied) = temp_env::async_with_vars(
            [
                ("NO_PROXY", Some("127.0.0.1,localhost")),
                ("no_proxy", Some("127.0.0.1,localhost")),
            ],
            async {
                let store = StsTestMockStore::new(true);
                let iam = IamSys::new(IamCache::new(store.clone()).await.expect("initialize IAM cache"));
                let previous = IamSys::<StsTestMockStore>::policy_plugin_state().await;
                IamSys::<StsTestMockStore>::set_policy_plugin_client(opa::AuthZPlugin::new(opa::Args {
                    url,
                    auth_token: String::new(),
                }))
                .await;
                let groups = None;
                let claims = HashMap::new();
                let conditions = HashMap::from([
                    ("userid".to_string(), vec!["tag-user".to_string()]),
                    ("ExistingBucketTag/Department".to_string(), vec!["forged".to_string()]),
                    ("existingbuckettag/department".to_string(), vec!["forged".to_string()]),
                    ("S3:EXISTINGBUCKETTAG/role".to_string(), vec!["forged".to_string()]),
                ]);
                let mut args = Args {
                    account: "tag-user",
                    groups: &groups,
                    claims: &claims,
                    conditions: &conditions,
                    action: Action::S3Action(S3Action::GetBucketLocationAction),
                    bucket: "finance",
                    object: "",
                    is_owner: false,
                    deny_only: false,
                };
                let mut outcomes = Vec::new();
                for (bucket, tags) in [
                    (
                        "finance",
                        Ok(HashMap::from([
                            ("Department".to_string(), "Finance".to_string()),
                            ("note".to_string(), String::new()),
                        ])),
                    ),
                    ("untagged", Ok(HashMap::new())),
                    ("", Err(Error::other("bucketless decisions must not read metadata"))),
                ] {
                    args.bucket = bucket;
                    *store.bucket_tags.lock().expect("tag state") = tags;
                    outcomes.push(iam.is_allowed(&args).await);
                }
                let clean_conditions = HashMap::from([("userid".to_string(), vec!["tag-user".to_string()])]);
                args.conditions = &clean_conditions;
                for (bucket, tags) in [
                    ("untagged", Ok(HashMap::new())),
                    ("", Err(Error::other("bucketless decisions must not read metadata"))),
                ] {
                    args.bucket = bucket;
                    *store.bucket_tags.lock().expect("tag state") = tags;
                    outcomes.push(iam.is_allowed(&args).await);
                }
                args.bucket = "unavailable";
                let prepared = iam.prepare_auth(&args).await;
                let error = iam.try_eval_prepared(&prepared, &args).await;
                assert!(matches!(
                    iam.try_eval_prepared_for_discovery(&prepared, &args, None).await,
                    Err(Error::Io(_))
                ));
                let denied = !iam.eval_prepared(&prepared, &args).await;
                args.action = Action::S3Action(S3Action::PutBucketTaggingAction);
                assert!(
                    !with_bucket_tag_deletion(iam.is_allowed(&args)).await,
                    "storage failures must still prevent tag deletion"
                );
                for _ in 0..2 {
                    *store.bucket_tags.lock().expect("tag state") =
                        Err(Error::from(crate::IamStorageError::other(crate::storage_api::UnreadableBucketConfig {
                            bucket: args.bucket.to_owned(),
                            config_file: "tagging.xml".to_owned(),
                            raw_len: 42,
                        })));
                    assert!(!iam.is_allowed(&args).await, "ordinary PutBucketTagging must not bypass unreadable tags");
                    outcomes.push(with_bucket_tag_deletion(iam.is_allowed(&args)).await);
                }
                *store.bucket_tags.lock().expect("tag state") = Err(Error::other("snapshot must supply bucket tags"));
                let prepared = iam.prepare_auth(&args).await;
                assert!(prepared.uses_opa());
                let snapshot_tags = HashMap::from([("Department".to_owned(), "Operations".to_owned())]);
                assert!(
                    iam.try_eval_prepared_with_bucket_tags(&prepared, &args, Some(&snapshot_tags))
                        .await
                        .expect("snapshot tags replace the separate read")
                );
                get_policy_plugin_state().store(Arc::new(previous));
                (outcomes, error, denied)
            },
        )
        .await;
        assert_eq!(
            outcomes,
            [true, true, true, true, true, true, false],
            "OPA must still authorize deletion of unreadable tags"
        );
        assert!(
            matches!(error, Err(Error::Io(_))),
            "lookup failure must remain an error, not an implicit denial"
        );
        assert!(denied, "boolean IAM callers must fail closed on lookup errors");
        let payloads = tokio::time::timeout(std::time::Duration::from_secs(10), receiver)
            .await
            .expect("OPA input deadline")
            .expect("input receiver");
        assert_eq!(
            payloads[0]["input"]["context"]["conditions"],
            serde_json::json!({
                "userid": ["tag-user"], "ExistingBucketTag/Department": ["Finance"], "ExistingBucketTag/note": [""]
            })
        );
        for payload in &payloads[1..7] {
            assert_eq!(payload["input"]["context"]["conditions"], serde_json::json!({"userid": ["tag-user"]}));
        }
        assert_eq!(
            payloads[7]["input"]["context"]["conditions"],
            serde_json::json!({"userid": ["tag-user"], "ExistingBucketTag/Department": ["Operations"]})
        );
    }

    const CUSTOM_STS_CLAIM_POLICY: &str = "custom-sts-claim-getobject";
    const CUSTOM_STS_CLAIM_BUCKET: &str = "claim-bucket";
    const CUSTOM_STS_CLAIM_POLICY_JSON: &str = r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::claim-bucket/allowed/*"]
    }
  ]
}"#;

    /// Mock Store for STS tests: either group-attached policies via parent user, or no IAM policies.
    #[derive(Clone)]
    struct StsTestMockStore {
        /// When true, parent user has no groups and no mapped policies (empty `policy_db_get`).
        empty_policies: bool,
        bucket_tags: Arc<Mutex<Result<HashMap<String, String>>>>,
        policy_load_barrier: Option<Arc<tokio::sync::Barrier>>,
        fail_vector_policy_read: Arc<std::sync::atomic::AtomicBool>,
        fail_vector_mapping_read: Arc<std::sync::atomic::AtomicBool>,
        vector_policy_documents: Arc<Mutex<HashMap<String, PolicyDoc>>>,
        vector_policy_load_gate: Arc<Mutex<Option<Arc<tokio::sync::Barrier>>>>,
        saved_sts_users: Arc<Mutex<HashMap<String, UserIdentity>>>,
        load_user_calls: Arc<std::sync::atomic::AtomicUsize>,
        saved_svc_policies: Arc<Mutex<HashMap<String, MappedPolicy>>>,
        svc_revisions: Arc<Mutex<HashMap<String, u64>>>,
        saved_service_account_count: Arc<Mutex<usize>>,
        fail_delete: Arc<std::sync::atomic::AtomicBool>,
        deleted_mapped_policies: Arc<Mutex<Vec<(String, UserType)>>>,
        block_delete: Arc<std::sync::atomic::AtomicBool>,
        delete_started: Arc<tokio::sync::Notify>,
        release_delete: Arc<tokio::sync::Notify>,
        block_regular_save: Arc<std::sync::atomic::AtomicBool>,
        fail_regular_read: Arc<std::sync::atomic::AtomicBool>,
        regular_save_started: Arc<tokio::sync::Notify>,
        release_regular_save: Arc<tokio::sync::Notify>,
        block_derived_save: Arc<std::sync::atomic::AtomicBool>,
        derived_save_started: Arc<tokio::sync::Notify>,
        release_derived_save: Arc<tokio::sync::Notify>,
        block_group_save: Arc<std::sync::atomic::AtomicBool>,
        group_locks: Arc<Mutex<HashMap<String, Arc<tokio::sync::Mutex<()>>>>>,
        saved_groups: Arc<Mutex<HashMap<String, GroupInfo>>>,
        group_save_started: Arc<tokio::sync::Notify>,
        group_save_release: Arc<tokio::sync::Notify>,
    }

    struct MockGroupEdit {
        store: StsTestMockStore,
        name: String,
        _guard: tokio::sync::OwnedMutexGuard<()>,
    }

    #[async_trait::async_trait]
    impl GroupEdit for MockGroupEdit {
        async fn save(&self, group: &GroupInfo) -> Result<()> {
            self.store.save_group_info(&self.name, group.clone()).await
        }

        async fn delete_empty(&self) -> Result<()> {
            self.store.delete_mapped_policy(&self.name, UserType::Reg, true).await?;
            self.store.delete_group_info(&self.name).await
        }
    }

    impl StsTestMockStore {
        fn revision(identity: &UserIdentity) -> String {
            use std::hash::{DefaultHasher, Hash, Hasher};
            let mut hasher = DefaultHasher::new();
            serde_json::to_vec(identity)
                .expect("encode fixture identity")
                .hash(&mut hasher);
            hasher.finish().to_string()
        }

        fn hydrate_service_account(mut identity: UserIdentity) -> Result<Option<UserIdentity>> {
            let claims = match identity.credentials.claims.take() {
                Some(claims) => Some(claims),
                None if !identity.credentials.session_token.is_empty() => {
                    Some(crate::manager::extract_jwt_claims_allow_expired(&identity)?)
                }
                None => None,
            };
            if let Some(claims) = claims {
                crate::manager::hydrate_expiration_from_claims(&mut identity.credentials, &claims);
                identity.credentials.claims = Some(claims);
            }
            Ok(identity.credentials.is_service_account().then_some(identity))
        }

        fn new(empty_policies: bool) -> Self {
            Self {
                empty_policies,
                policy_load_barrier: None,
                fail_vector_policy_read: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                fail_vector_mapping_read: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                vector_policy_documents: Arc::new(Mutex::new(HashMap::new())),
                vector_policy_load_gate: Arc::new(Mutex::new(None)),
                bucket_tags: Arc::new(Mutex::new(Err(Error::other("bucket metadata unavailable")))),
                load_user_calls: Arc::new(std::sync::atomic::AtomicUsize::new(0)),
                saved_sts_users: Arc::new(Mutex::new({
                    let name = if empty_policies {
                        "sts-empty-parent-policy-test"
                    } else {
                        "sts-fallback-test-parent"
                    };
                    HashMap::from([(
                        name.to_owned(),
                        UserIdentity::new(Credentials {
                            access_key: name.to_owned(),
                            secret_key: "longenoughsecret".into(),
                            status: ACCOUNT_ON.into(),
                            groups: (!empty_policies).then(|| vec!["testgroup".into()]),
                            ..Default::default()
                        }),
                    )])
                })),
                saved_svc_policies: Arc::new(Mutex::new(HashMap::new())),
                svc_revisions: Arc::new(Mutex::new(HashMap::new())),
                saved_service_account_count: Arc::new(Mutex::new(0)),
                fail_delete: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                deleted_mapped_policies: Arc::new(Mutex::new(Vec::new())),
                block_delete: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                delete_started: Arc::new(tokio::sync::Notify::new()),
                release_delete: Arc::new(tokio::sync::Notify::new()),
                block_regular_save: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                fail_regular_read: Default::default(),
                regular_save_started: Arc::new(tokio::sync::Notify::new()),
                release_regular_save: Arc::new(tokio::sync::Notify::new()),
                block_derived_save: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                derived_save_started: Arc::new(tokio::sync::Notify::new()),
                release_derived_save: Arc::new(tokio::sync::Notify::new()),
                block_group_save: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                group_locks: Default::default(),
                saved_groups: Arc::new(Mutex::new(if empty_policies {
                    HashMap::new()
                } else {
                    HashMap::from([("testgroup".to_owned(), GroupInfo::new(vec!["sts-fallback-test-parent".to_owned()]))])
                })),
                group_save_started: Arc::new(tokio::sync::Notify::new()),
                group_save_release: Arc::new(tokio::sync::Notify::new()),
            }
        }

        fn saved_service_account_count(&self) -> usize {
            *self
                .saved_service_account_count
                .lock()
                .expect("saved_service_account_count mutex poisoned")
        }
    }

    #[async_trait::async_trait]
    impl Store for StsTestMockStore {
        async fn load_bucket_tags(&self, bucket: &str) -> Result<HashMap<String, String>> {
            let tags = self.bucket_tags.lock().expect("tag state");
            // Error::clone stringifies IO errors; retain the typed storage refusal
            // so this fixture exercises the same recovery decision as ObjectStore.
            if tags.as_ref().is_err_and(crate::storage_api::is_unreadable_bucket_tags) {
                return Err(Error::from(crate::storage_api::IamStorageError::other(
                    crate::storage_api::UnreadableBucketConfig {
                        bucket: bucket.to_string(),
                        config_file: "tagging.xml".to_string(),
                        raw_len: 42,
                    },
                )));
            }
            tags.clone()
        }

        fn has_watcher(&self) -> bool {
            false
        }

        async fn save_iam_config<Item: serde::Serialize + Send>(&self, _item: Item, _path: impl AsRef<str> + Send) -> Result<()> {
            Ok(())
        }

        async fn load_iam_config<Item: serde::de::DeserializeOwned>(&self, _path: impl AsRef<str> + Send) -> Result<Item> {
            Err(Error::ConfigNotFound)
        }

        async fn delete_iam_config(&self, _path: impl AsRef<str> + Send) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn save_user_identity(
            &self,
            name: &str,
            user_type: UserType,
            item: UserIdentity,
            _ttl: Option<usize>,
        ) -> Result<()> {
            if user_type == UserType::Reg && self.block_regular_save.load(std::sync::atomic::Ordering::SeqCst) {
                self.regular_save_started.notify_one();
                self.release_regular_save.notified().await;
            }
            if matches!(user_type, UserType::Svc | UserType::Sts)
                && self.block_derived_save.load(std::sync::atomic::Ordering::SeqCst)
            {
                self.derived_save_started.notify_one();
                self.release_derived_save.notified().await;
            }
            if user_type == UserType::Svc {
                *self
                    .saved_service_account_count
                    .lock()
                    .expect("saved_service_account_count mutex poisoned") += 1;
                let mut revisions = self.svc_revisions.lock().expect("svc_revisions mutex poisoned");
                let next = revisions.get(name).copied().unwrap_or(0) + 1;
                revisions.insert(name.to_string(), next);
            }
            self.saved_sts_users
                .lock()
                .expect("saved_sts_users mutex poisoned")
                .insert(name.to_string(), item);
            Ok(())
        }

        async fn delete_user_identity(&self, name: &str, _user_type: UserType) -> Result<()> {
            if self.block_delete.load(std::sync::atomic::Ordering::SeqCst) {
                self.delete_started.notify_one();
                self.release_delete.notified().await;
            }
            if self.fail_delete.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::Io(std::io::Error::other("delete temporary account failed")));
            }
            self.saved_sts_users
                .lock()
                .expect("saved_sts_users mutex poisoned")
                .remove(name);
            Ok(())
        }

        async fn service_account_revision(&self, name: &str) -> Result<Option<(UserIdentity, String)>> {
            let entry = {
                let saved = self.saved_sts_users.lock().expect("saved_sts_users mutex poisoned");
                let revisions = self.svc_revisions.lock().expect("svc_revisions mutex poisoned");
                saved
                    .get(name)
                    .map(|user| (user.clone(), revisions.get(name).copied().unwrap_or(0)))
            };
            let Some((user, rev)) = entry else {
                return Ok(None);
            };
            let raw_rev = format!("{}:{rev}", Self::revision(&user));
            Ok(Self::hydrate_service_account(user)?.map(|hydrated| (hydrated, raw_rev)))
        }

        async fn delete_service_account_revision(&self, name: &str, revision: &str) -> Result<()> {
            let mut saved = self.saved_sts_users.lock().expect("saved_sts_users mutex poisoned");
            let revisions = self.svc_revisions.lock().expect("svc_revisions mutex poisoned");
            let Some(current) = saved.get(name).cloned() else {
                return Err(Error::NoSuchServiceAccount(name.to_owned()));
            };
            let raw_rev = format!("{}:{}", Self::revision(&current), revisions.get(name).copied().unwrap_or(0));
            if Self::hydrate_service_account(current)?.is_none() {
                return Err(Error::NoSuchServiceAccount(name.to_owned()));
            }
            if raw_rev != revision {
                return Err(Error::IAMActionNotAllowed);
            }
            saved.remove(name);
            drop(revisions);
            drop(saved);
            self.saved_svc_policies
                .lock()
                .expect("saved_svc_policies mutex poisoned")
                .remove(name);
            Ok(())
        }

        async fn regular_user_revision(&self, name: &str) -> Result<Option<(UserIdentity, String)>> {
            if self.fail_regular_read.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::Io(std::io::Error::other("fixture parent read unavailable")));
            }
            let saved = self.saved_sts_users.lock().expect("saved identities");
            Ok(saved
                .get(name)
                .filter(|user| user.credentials.session_token.is_empty())
                .map(|user| (user.clone(), Self::revision(user))))
        }

        async fn save_regular_user_revision(&self, name: &str, user: &UserIdentity, revision: Option<&str>) -> Result<()> {
            if self.block_regular_save.load(std::sync::atomic::Ordering::SeqCst) {
                self.regular_save_started.notify_one();
                self.release_regular_save.notified().await;
            }
            let mut saved = self.saved_sts_users.lock().expect("saved identities");
            if saved.get(name).map(Self::revision).as_deref() != revision {
                return Err(Error::IAMActionNotAllowed);
            }
            saved.insert(name.to_owned(), user.clone());
            Ok(())
        }

        async fn load_user_identity(&self, name: &str, _user_type: UserType) -> Result<UserIdentity> {
            self.saved_sts_users
                .lock()
                .expect("saved_sts_users mutex poisoned")
                .get(name)
                .cloned()
                .ok_or_else(|| Error::NoSuchUser(name.to_string()))
        }

        async fn load_user(&self, name: &str, user_type: UserType, m: &mut HashMap<String, UserIdentity>) -> Result<()> {
            self.load_user_calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            if matches!(name, "deleted-notify-user" | "deleted-notify-sts") {
                return Err(Error::NoSuchUser(name.to_string()));
            }

            if user_type == UserType::Reg && name == "load-failure-user" {
                return Err(Error::Io(std::io::Error::other("load user failed")));
            }

            if user_type == UserType::Reg && name == "notify-user" {
                let user = UserIdentity::from(Credentials {
                    access_key: name.to_string(),
                    secret_key: "notify-user-secret".to_string(),
                    status: ACCOUNT_ON.to_string(),
                    ..Default::default()
                });
                m.insert(name.to_string(), user);
            }
            if let Some(user) = self.saved_sts_users.lock().expect("saved users").get(name) {
                let stored_type = if user.credentials.is_service_account() {
                    UserType::Svc
                } else if !user.credentials.session_token.is_empty() {
                    UserType::Sts
                } else {
                    UserType::Reg
                };
                if user_type == stored_type {
                    m.insert(name.to_string(), user.clone());
                }
            }
            Ok(())
        }

        async fn load_users(&self, _user_type: UserType, _m: &mut HashMap<String, UserIdentity>) -> Result<()> {
            Ok(())
        }

        async fn load_secret_key(&self, _name: &str, _user_type: UserType) -> Result<String> {
            Err(Error::InvalidArgument)
        }

        async fn begin_group_edit(&self, name: &str) -> Result<(Box<dyn GroupEdit>, Option<GroupInfo>)> {
            let lock = self
                .group_locks
                .lock()
                .expect("group locks")
                .entry(name.to_owned())
                .or_default()
                .clone();
            let guard = lock.lock_owned().await;
            Ok((
                Box::new(MockGroupEdit {
                    store: self.clone(),
                    name: name.to_owned(),
                    _guard: guard,
                }),
                self.saved_groups.lock().expect("saved groups").get(name).cloned(),
            ))
        }

        async fn group_record(&self, name: &str) -> Result<GroupRecord> {
            let group = self
                .saved_groups
                .lock()
                .expect("saved groups")
                .get(name)
                .cloned()
                .ok_or_else(|| Error::NoSuchGroup(name.to_owned()))?;
            Ok(GroupRecord { group, revision: None })
        }

        async fn begin_group_update(&self, name: &str) -> Result<(Box<dyn GroupEdit>, GroupRecord)> {
            let (edit, _) = self.begin_group_edit(name).await?;
            Ok((edit, self.group_record(name).await?))
        }

        async fn save_group_info(&self, name: &str, item: GroupInfo) -> Result<()> {
            if self.block_group_save.load(std::sync::atomic::Ordering::SeqCst) {
                self.group_save_started.notify_one();
                self.group_save_release.notified().await;
            }
            self.saved_groups.lock().expect("saved groups").insert(name.to_owned(), item);
            Ok(())
        }

        async fn delete_group_info(&self, name: &str) -> Result<()> {
            self.saved_groups.lock().expect("saved groups").remove(name);
            Ok(())
        }

        async fn load_group(&self, name: &str, m: &mut HashMap<String, GroupInfo>) -> Result<()> {
            if name == "notify-group" {
                m.insert(name.to_string(), GroupInfo::new(vec!["notify-user".to_string()]));
            }
            Ok(())
        }

        async fn load_groups(&self, _m: &mut HashMap<String, GroupInfo>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn save_policy_doc(&self, name: &str, item: rustfs_policy::policy::PolicyDoc) -> Result<()> {
            let mut documents = self.vector_policy_documents.lock().expect("Vector policy storage");
            if let Some(stored) = documents.get_mut(name) {
                *stored = item;
                Ok(())
            } else {
                Err(Error::InvalidArgument)
            }
        }

        async fn delete_policy_doc(&self, _name: &str) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_policy(&self, _name: &str) -> Result<rustfs_policy::policy::PolicyDoc> {
            Err(Error::InvalidArgument)
        }

        async fn load_policy_doc(&self, name: &str, docs: &mut HashMap<String, PolicyDoc>) -> Result<()> {
            if self.fail_vector_policy_read.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::Io(std::io::Error::other("Vector policy read failed")));
            }
            if name == "missing-vector-policy" {
                return Err(Error::NoSuchPolicy);
            }
            let document = self
                .vector_policy_documents
                .lock()
                .expect("Vector policy storage")
                .get(name)
                .cloned();
            if let Some(document) = document {
                let gate = if name == "vector-pending-policy" {
                    self.vector_policy_load_gate.lock().expect("Vector policy gate").clone()
                } else {
                    None
                };
                if let Some(gate) = gate {
                    gate.wait().await;
                    gate.wait().await;
                }
                docs.insert(name.to_owned(), document);
                return Ok(());
            }
            if let Some(barrier) = &self.policy_load_barrier {
                // merge_policies has already captured the cached policy documents.
                barrier.wait().await;
                barrier.wait().await;
                docs.insert(name.to_owned(), PolicyDoc::new(Policy::default()));
                return Ok(());
            }
            Err(Error::InvalidArgument)
        }

        async fn load_policy_docs(&self, _m: &mut HashMap<String, rustfs_policy::policy::PolicyDoc>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn save_mapped_policy(
            &self,
            name: &str,
            user_type: UserType,
            is_group: bool,
            item: MappedPolicy,
            _ttl: Option<usize>,
        ) -> Result<()> {
            if user_type == UserType::Svc && !is_group {
                self.saved_svc_policies
                    .lock()
                    .expect("saved_svc_policies mutex poisoned")
                    .insert(name.to_owned(), item);
                return Ok(());
            }
            Err(Error::InvalidArgument)
        }

        async fn delete_mapped_policy(&self, name: &str, user_type: UserType, is_group: bool) -> Result<()> {
            self.deleted_mapped_policies
                .lock()
                .expect("deleted_mapped_policies mutex poisoned")
                .push((name.to_string(), user_type));
            if is_group {
                return Ok(());
            }
            if user_type == UserType::Svc {
                self.saved_svc_policies
                    .lock()
                    .expect("saved_svc_policies mutex poisoned")
                    .remove(name);
                return Ok(());
            }
            Err(Error::InvalidArgument)
        }

        async fn load_mapped_policy(
            &self,
            name: &str,
            user_type: UserType,
            is_group: bool,
            m: &mut HashMap<String, MappedPolicy>,
        ) -> Result<()> {
            if self.fail_vector_mapping_read.load(std::sync::atomic::Ordering::SeqCst) {
                return Err(Error::Io(std::io::Error::other("Vector mapping read failed")));
            }
            if user_type == UserType::Svc && !is_group {
                if let Some(policy) = self
                    .saved_svc_policies
                    .lock()
                    .expect("saved_svc_policies mutex poisoned")
                    .get(name)
                    .cloned()
                {
                    m.insert(name.to_owned(), policy);
                } else {
                    return Err(Error::NoSuchPolicy);
                }
            }
            if user_type == UserType::Reg && !is_group && name == "notify-user" {
                m.insert(name.to_string(), MappedPolicy::new("readwrite"));
            }
            if user_type == UserType::Sts && !is_group && name == "notify-sts-parent" {
                m.insert(name.to_string(), MappedPolicy::new("readwrite"));
            }
            Ok(())
        }

        async fn load_mapped_policies(
            &self,
            _user_type: UserType,
            _is_group: bool,
            _m: &mut HashMap<String, MappedPolicy>,
        ) -> Result<()> {
            Ok(())
        }

        async fn load_all(&self, cache: &Cache) -> Result<()> {
            let mut policy_docs = get_default_policies();
            let custom_claim_policy =
                Policy::parse_config(CUSTOM_STS_CLAIM_POLICY_JSON.as_bytes()).expect("custom STS claim policy should parse");
            policy_docs.insert(CUSTOM_STS_CLAIM_POLICY.to_string(), PolicyDoc::new(custom_claim_policy));

            // Background reloads must observe the identities this mock persisted.
            // Keep the mock storage lock through publication, just as its writes
            // are serialized, instead of resetting live identities to seed data.
            let saved = self.saved_sts_users.lock().expect("saved users");
            let mut saved_users = HashMap::new();
            let mut saved_sessions = HashMap::new();
            for (key, identity) in saved.iter() {
                if !identity.credentials.session_token.is_empty() && !identity.credentials.is_service_account() {
                    saved_sessions.insert(key.clone(), identity.clone());
                } else {
                    saved_users.insert(key.clone(), identity.clone());
                }
            }

            if self.empty_policies {
                cache.with_write_lock(|cache| {
                    cache.replace_policy_docs(CacheEntity::new(policy_docs));
                    cache.replace_users(CacheEntity::new(saved_users));
                    cache.replace_groups(CacheEntity::default());
                    cache.replace_group_policies(CacheEntity::default());
                    cache.replace_user_policies(CacheEntity::default());
                    cache.replace_sts_accounts(CacheEntity::new(saved_sessions));
                    cache.replace_sts_policies(CacheEntity::default());
                    cache.build_user_group_memberships();
                });
                return Ok(());
            }

            const GROUP_NAME: &str = "testgroup";

            let groups = self.saved_groups.lock().expect("saved groups").clone();

            let group_policy = MappedPolicy::new("readwrite");
            let mut group_policies = HashMap::new();
            group_policies.insert(GROUP_NAME.to_string(), group_policy);

            cache.with_write_lock(|cache| {
                cache.replace_policy_docs(CacheEntity::new(policy_docs));
                cache.replace_users(CacheEntity::new(saved_users));
                cache.replace_groups(CacheEntity::new(groups));
                cache.replace_group_policies(CacheEntity::new(group_policies));
                cache.replace_user_policies(CacheEntity::default());
                cache.replace_sts_accounts(CacheEntity::new(saved_sessions));
                cache.replace_sts_policies(CacheEntity::default());
                cache.build_user_group_memberships();
            });

            Ok(())
        }
    }

    fn ensure_test_global_credentials() {
        if crate::root_credentials::credentials().is_none() {
            let _ = init_global_action_credentials(Some("TESTROOTACCESSKEY".to_string()), Some("TESTROOTSECRET123".to_string()));
        }
    }

    async fn test_iam_sys() -> IamSys<StsTestMockStore> {
        let store = StsTestMockStore::new(false);
        let cache = IamCache::new(store).await.expect("IAM cache should initialize");
        IamSys::new(cache)
    }

    #[tokio::test]
    #[serial]
    async fn iam_directory_reads_ready_group_and_policy_indexes() {
        let iam = test_iam_sys().await;
        assert_eq!(iam.group_statuses().unwrap()["testgroup"], STATUS_ENABLED);
        iam.set_group_status("testgroup", false).await.unwrap();
        assert_eq!(iam.group_statuses().unwrap()["testgroup"], STATUS_DISABLED);
        let policies = iam.policy_names().unwrap();
        assert!(policies.iter().any(|name| name == CUSTOM_STS_CLAIM_POLICY));
        for name in get_default_policies().keys() {
            assert!(policies.contains(name));
        }

        iam.store
            .state
            .store(crate::manager::IamState::Error as u8, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(iam.group_statuses(), Err(IamError::IamSysNotInitialized)));
        assert!(matches!(iam.policy_names(), Err(IamError::IamSysNotInitialized)));
    }

    async fn shared_iam_caches() -> (StsTestMockStore, Arc<IamCache<StsTestMockStore>>, Arc<IamCache<StsTestMockStore>>) {
        let store = StsTestMockStore::new(false);
        let (first, second) = temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], async {
            (
                IamCache::new(store.clone()).await.expect("first cache"),
                IamCache::new(store.clone()).await.expect("second cache"),
            )
        })
        .await;
        (store, first, second)
    }

    #[tokio::test]
    #[serial]
    async fn group_revision_missing_allows_reads_but_rejects_writes() {
        let iam = test_iam_sys().await;
        let group = "legacy-no-revision";
        iam.create_group(group, vec![]).await.expect("create group");
        let (description, revision) = iam
            .get_group_description_with_revision(group)
            .await
            .expect("read legacy group");
        assert_eq!(description.status, STATUS_ENABLED);
        assert!(revision.is_none());
        let result = iam
            .update_group_if_revision(group, |_| panic!("no revision to match"), GroupChange::SetEnabled(false))
            .await;
        assert!(matches!(result, Err(Error::GroupRevisionUnavailable)));
        assert!(matches!(
            iam.prepare_group_deletion(group, |_| panic!("no deletion revision to match"))
                .await,
            Err(Error::GroupRevisionUnavailable)
        ));
        assert_eq!(iam.get_group_description(group).await.unwrap().status, STATUS_ENABLED);
        assert_eq!(iam.store.api.group_record(group).await.unwrap().group.status, STATUS_ENABLED);
    }

    #[tokio::test]
    #[serial]
    async fn create_group_supports_empty_groups_and_never_changes_an_existing_group() {
        let iam = test_iam_sys().await;
        let group = "empty";
        let member = "sts-fallback-test-parent";
        let created = iam.create_group(group, vec![]).await.expect("create empty group");
        assert!(created.members.is_empty());
        assert_eq!(created.status, STATUS_ENABLED);
        assert!(created.update_at.is_some());
        let disabled_at = iam.set_group_status(group, false).await.expect("disable empty group");

        assert!(matches!(
            iam.create_group(group, vec![member.to_owned()]).await,
            Err(Error::GroupAlreadyExists)
        ));
        let unchanged = iam.get_group_info(group).await.expect("existing group");
        assert!(unchanged.members.is_empty());
        assert_eq!(unchanged.status, STATUS_DISABLED);
        assert_eq!(unchanged.update_at, Some(disabled_at));
        assert!(!iam.store.cache.snapshot().user_group_memberships[member].contains(group));

        iam.add_users_to_group(group, vec![member.to_owned()])
            .await
            .expect("legacy add");
        let updated = iam.get_group_info(group).await.expect("updated group");
        assert_eq!(updated.members, [member]);
        assert_eq!(updated.status, STATUS_DISABLED);
    }

    #[tokio::test]
    #[serial]
    async fn create_group_rejects_invalid_names_and_stale_or_missing_members_without_publication() {
        let iam = test_iam_sys().await;
        let store = &iam.store.api;
        let member = "sts-fallback-test-parent";
        let group = "invalid-members";
        for name in ["", ".", "..", "a/b", "a\\b", "a b", "a,b", "a=b", "g__XLDIR__"] {
            assert!(matches!(
                iam.create_group(name, vec![]).await,
                Err(Error::InvalidArgument | Error::GroupNameContainsReservedChars)
            ));
        }
        assert!(matches!(
            iam.create_group(group, vec![member.to_owned(), "missing".to_owned()]).await,
            Err(Error::NoSuchUser(name)) if name == "missing"
        ));
        store.saved_sts_users.lock().expect("identities").insert(
            "derived".to_owned(),
            UserIdentity::new(Credentials {
                access_key: "derived".to_owned(),
                parent_user: member.to_owned(),
                status: ACCOUNT_ON.into(),
                ..Default::default()
            }),
        );
        assert!(matches!(
            iam.create_group(group, vec![member.to_owned(), "derived".to_owned()]).await,
            Err(Error::IAMActionNotAllowed)
        ));
        store.fail_regular_read.store(true, std::sync::atomic::Ordering::SeqCst);
        assert!(matches!(iam.create_group(group, vec![member.to_owned()]).await, Err(Error::Io(_))));
        store.fail_regular_read.store(false, std::sync::atomic::Ordering::SeqCst);
        store.saved_sts_users.lock().expect("identities").remove(member);
        assert!(iam.store.cache.snapshot().users.contains_key(member));
        assert!(matches!(
            iam.create_group(group, vec![member.to_owned()]).await,
            Err(Error::NoSuchUser(name)) if name == member
        ));
        assert!(!store.saved_groups.lock().expect("durable groups").contains_key(group));
        assert!(iam.get_group_info(group).await.is_none());
        assert!(!iam.store.cache.snapshot().user_group_memberships[member].contains(group));
    }

    #[tokio::test]
    #[serial]
    async fn create_group_race_keeps_only_the_winners_members_across_caches() {
        let (store, first, second) = shared_iam_caches().await;
        let group = "shared-create";
        let winner = "sts-fallback-test-parent";
        let loser = "second-user";
        store.saved_sts_users.lock().expect("identities").insert(
            loser.to_owned(),
            UserIdentity::new(Credentials {
                access_key: loser.to_owned(),
                status: ACCOUNT_ON.into(),
                ..Default::default()
            }),
        );
        let first = IamSys::new(first);
        let second = IamSys::new(second);
        store.block_group_save.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut create = first.create_group(group, vec![winner.to_owned(), winner.to_owned()]);
        assert!(futures::poll!(&mut create).is_pending());
        let mut competing = second.create_group(group, vec![loser.to_owned()]);
        assert!(futures::poll!(&mut competing).is_pending(), "peer must wait for the first commit");
        assert!(first.get_group_info(group).await.is_none());
        store.block_group_save.store(false, std::sync::atomic::Ordering::SeqCst);
        store.group_save_release.notify_one();
        let created = create.await.expect("first create");
        assert_eq!(created.members, [winner]);
        assert!(matches!(competing.await, Err(Error::GroupAlreadyExists)));
        assert_eq!(store.saved_groups.lock().expect("durable groups")[group].members, [winner]);
        assert!(first.store.cache.snapshot().user_group_memberships[winner].contains(group));
        store.load_all(&second.store.cache).await.expect("reload peer");
        let reloaded = second.get_group_info(group).await.expect("committed group");
        assert_eq!(reloaded.members, [winner]);
        assert_eq!(reloaded.update_at, created.update_at);
        assert!(!second.store.cache.snapshot().user_group_memberships.contains_key(loser));
    }

    #[tokio::test]
    #[serial]
    async fn create_group_publishes_membership_before_user_deletion_scans_groups() {
        let store = StsTestMockStore::new(true);
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("empty IAM directory"));
        let member = "sts-empty-parent-policy-test";
        let group = "create-before-delete";
        store.block_group_save.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut create = iam.create_group(group, vec![member.to_owned(), member.to_owned()]);
        assert!(futures::poll!(&mut create).is_pending());
        assert!(futures::poll!(std::pin::pin!(store.group_save_started.notified())).is_ready());
        let mut delete = iam.delete_user(member, false);
        assert!(futures::poll!(&mut delete).is_pending(), "deletion passed an uncommitted membership");
        store.block_group_save.store(false, std::sync::atomic::Ordering::SeqCst);
        store.group_save_release.notify_one();
        assert_eq!(create.await.expect("commit membership").members, [member]);
        delete.await.expect("delete newly added member");
        assert!(!store.saved_sts_users.lock().expect("identities").contains_key(member));
        assert!(store.saved_groups.lock().expect("durable groups")[group].members.is_empty());
        assert!(iam.get_group_info(group).await.expect("group retained").members.is_empty());
        assert!(!iam.store.cache.snapshot().user_group_memberships.contains_key(member));
    }

    #[tokio::test]
    #[serial]
    async fn create_group_locks_members_in_name_order_before_the_group_and_observes_a_prior_delete() {
        let iam = test_iam_sys().await;
        let store = &iam.store.api;
        let member = "sts-fallback-test-parent";
        let first = "another-member";
        let group = "delete-before-create";
        store.saved_sts_users.lock().expect("identities").insert(
            first.to_owned(),
            UserIdentity::new(Credentials {
                access_key: first.to_owned(),
                status: ACCOUNT_ON.into(),
                ..Default::default()
            }),
        );
        store.block_delete.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut delete = iam.delete_user(member, false);
        assert!(futures::poll!(&mut delete).is_pending());
        assert!(futures::poll!(std::pin::pin!(store.delete_started.notified())).is_ready());
        let mut create = iam.create_group(group, vec![member.to_owned(), first.to_owned()]);
        assert!(futures::poll!(&mut create).is_pending(), "creation passed an in-flight deletion");
        assert!(iam.store.cache.parent_mutation_lock(first).try_lock().is_err());
        assert!(!store.group_locks.lock().expect("group locks").contains_key(group));
        store.block_delete.store(false, std::sync::atomic::Ordering::SeqCst);
        store.release_delete.notify_one();
        delete.await.expect("delete before membership validation");
        assert!(matches!(create.await, Err(Error::NoSuchUser(name)) if name == member));
        assert!(!store.saved_groups.lock().expect("durable groups").contains_key(group));
        assert!(iam.get_group_info(group).await.is_none());
        assert!(iam.store.cache.parent_mutation_lock(first).try_lock().is_ok());
    }

    #[tokio::test]
    #[serial]
    async fn group_edit_status_and_removal_survive_shared_backend_reload() {
        let (store, first, second) = shared_iam_caches().await;
        let group = "testgroup";
        let member = "sts-fallback-test-parent";
        second
            .add_users_to_group("unrelated", vec![member.to_owned()])
            .await
            .expect("seed unrelated membership");
        store.block_group_save.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut removal = Box::pin(first.remove_users_from_group(group, vec![member.to_owned()]));
        assert!(futures::poll!(&mut removal).is_pending());
        store.block_group_save.store(false, std::sync::atomic::Ordering::SeqCst);
        let mut status = Box::pin(second.set_group_status(group, false));
        assert!(futures::poll!(&mut status).is_pending(), "status must wait for the other writer");
        store.group_save_release.notify_one();
        removal.await.expect("commit removal");
        status.await.expect("commit status");

        store.load_all(&first.cache).await.expect("reload durable groups");
        for node in [&first, &second] {
            let state = node.cache.snapshot();
            assert!(state.groups[group].members.is_empty());
            assert_eq!(state.groups[group].status, "disabled");
            assert_eq!(state.user_group_memberships[member], HashSet::from(["unrelated".to_owned()]));
        }
    }

    #[tokio::test]
    #[serial]
    async fn group_edit_delete_orders_emptiness_check_with_add() {
        let (store, first, second) = shared_iam_caches().await;
        let group = "testgroup";
        let member = "sts-fallback-test-parent";
        second
            .remove_users_from_group(group, vec![member.to_owned()])
            .await
            .expect("empty group");
        store.block_group_save.store(true, std::sync::atomic::Ordering::SeqCst);
        let mut add = Box::pin(first.add_users_to_group(group, vec![member.to_owned()]));
        assert!(futures::poll!(&mut add).is_pending());
        let mut delete = Box::pin(second.remove_users_from_group(group, vec![]));
        assert!(futures::poll!(&mut delete).is_pending(), "delete must wait before checking emptiness");
        store.group_save_release.notify_one();
        add.await.expect("restore membership");
        assert!(matches!(delete.await, Err(Error::GroupNotEmpty)));
        assert!(store.deleted_mapped_policies.lock().expect("policy deletions").is_empty());
        store.block_group_save.store(false, std::sync::atomic::Ordering::SeqCst);
        second.set_group_status(group, false).await.expect("refresh from peer add");
        assert!(second.cache.snapshot().user_group_memberships[member].contains(group));
        first
            .remove_users_from_group(group, vec![member.to_owned()])
            .await
            .expect("empty group");
        second
            .remove_users_from_group(group, vec![])
            .await
            .expect("delete empty group");
        assert!(matches!(first.set_group_status(group, true).await, Err(Error::NoSuchGroup(_))));
        assert!(!second.cache.snapshot().user_group_memberships.contains_key(member));
        assert!(!store.saved_groups.lock().expect("durable groups").contains_key(group));
    }

    async fn assert_group_write_during_reload_is_published(remove: bool) {
        let iam_sys = Arc::new(temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], test_iam_sys()).await);
        let member = "sts-fallback-test-parent";
        let group = if remove { "testgroup" } else { "new-published-group" };
        let source_time = OffsetDateTime::now_utc() - time::Duration::hours(1);
        // The group that loses the member was last changed before that.
        if let Some(stored) = iam_sys.store.api.saved_groups.lock().expect("saved groups").get_mut(group) {
            stored.update_at = Some(source_time - time::Duration::hours(1));
        }
        iam_sys
            .store
            .api
            .block_group_save
            .store(true, std::sync::atomic::Ordering::SeqCst);
        let before = iam_sys.store.cache.snapshot();
        let writer_iam = iam_sys.clone();
        let writer = tokio::spawn(async move {
            if remove {
                writer_iam
                    .remove_users_from_group_at(group, vec![member.to_string()], source_time)
                    .await
            } else {
                writer_iam
                    .add_users_to_group_at(group, vec![member.to_string()], source_time)
                    .await
            }
        });
        tokio::time::timeout(std::time::Duration::from_secs(5), iam_sys.store.api.group_save_started.notified())
            .await
            .expect("group save should reach the barrier");
        // The pending store write has not changed the cache, so the production
        // full-reload snapshot guard permits this replacement.
        assert!(iam_sys.store.cache.with_write_lock(|cache| cache.matches_snapshot(&before)));
        iam_sys
            .store
            .api
            .load_all(&iam_sys.store.cache)
            .await
            .expect("reload while group save is pending");
        iam_sys.store.api.group_save_release.notify_one();
        assert_eq!(writer.await.expect("join group writer").expect("group write should succeed"), source_time);
        let info = iam_sys
            .get_group_info(group)
            .await
            .expect("successful group write must remain readable after reload");
        assert_eq!(info.update_at, Some(source_time), "source timestamp must remain on the record");
        assert_eq!(info.members, if remove { Vec::new() } else { vec![member.to_string()] });
        let groups = iam_sys.store.cache.snapshot().user_group_memberships.get(member).cloned();
        assert_eq!(
            groups.is_some_and(|groups| groups.contains(group)),
            !remove,
            "membership index must reflect the write"
        );
    }

    #[tokio::test]
    #[serial]
    async fn add_group_write_during_reload_publishes_after_store_save() {
        assert_group_write_during_reload_is_published(false).await;
    }

    #[tokio::test]
    #[serial]
    async fn remove_group_write_during_reload_publishes_after_store_save() {
        assert_group_write_during_reload_is_published(true).await;
    }

    /// Review finding on rustfs#7195: a replicated group edit carries a source
    /// stamp that may predate this node's cache load time. The stamp belongs on
    /// the record only; publishing the cache with it makes `LockedCache::exec`
    /// drop the write, so the group is written to the store but unreadable
    /// here and the receiver's next `set_group_status_at` fails with
    /// `NoSuchGroup`. Add, status and removal must all publish with the local
    /// clock while keeping the source stamp on `GroupInfo::update_at`.
    #[tokio::test]
    async fn group_writes_stamped_before_the_cache_load_time_still_publish() {
        let iam_sys = test_iam_sys().await;
        let member = "group-stamp-member";
        let identity = UserIdentity {
            version: 1,
            sts_generation: None,
            credentials: Credentials {
                access_key: member.to_string(),
                secret_key: "longenoughsecret".to_string(),
                status: "on".to_string(),
                ..Default::default()
            },
            update_at: Some(OffsetDateTime::now_utc()),
        };
        iam_sys.store.cache.with_write_lock(|cache| {
            cache.add_or_update_user(member, &identity, OffsetDateTime::now_utc());
            // The startup load publishes every entity with the load time.
            cache.replace_groups(CacheEntity::new(HashMap::new()));
            cache.replace_user_group_memberships(CacheEntity::new(HashMap::new()));
        });

        let group = "group-stamp";
        let source_time = OffsetDateTime::now_utc() - time::Duration::hours(1);
        let stamped = iam_sys
            .add_users_to_group_at(group, vec![member.to_string()], source_time)
            .await
            .expect("add members with a source stamp older than the cache load");
        assert_eq!(stamped, source_time, "the returned stamp is the source time");
        let info = iam_sys
            .get_group_info(group)
            .await
            .expect("the group must be readable right after the add");
        assert_eq!(info.members, vec![member.to_string()]);
        assert_eq!(info.update_at, Some(source_time), "the record keeps the source stamp");
        let memberships = iam_sys.store.cache.snapshot().user_group_memberships.get(member).cloned();
        assert!(
            memberships.is_some_and(|groups| groups.contains(group)),
            "the membership index is published too"
        );

        let disabled_at = source_time + time::Duration::seconds(1);
        iam_sys
            .set_group_status_at(group, false, disabled_at)
            .await
            .expect("status change with a source stamp older than the cache load");
        let info = iam_sys.get_group_info(group).await.expect("group after status change");
        assert_eq!(info.status, "disabled");
        assert_eq!(info.update_at, Some(disabled_at));

        let removed_at = source_time + time::Duration::seconds(2);
        iam_sys
            .remove_users_from_group_at(group, vec![member.to_string()], removed_at)
            .await
            .expect("removal with a source stamp older than the cache load");
        let info = iam_sys.get_group_info(group).await.expect("group after removal");
        assert!(info.members.is_empty(), "the removal must be visible in the cache");
        assert_eq!(info.update_at, Some(removed_at));
        let memberships = iam_sys.store.cache.snapshot().user_group_memberships.get(member).cloned();
        assert!(
            !memberships.is_some_and(|groups| groups.contains(group)),
            "the membership index follows the removal"
        );
    }

    fn service_account_opts(access_key: &str, secret_key: &str) -> NewServiceAccountOpts {
        NewServiceAccountOpts {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn service_account_views_keep_one_parent_and_read_one_durable_revision() {
        ensure_test_global_credentials();
        let (_, first, second) = shared_iam_caches().await;
        let reader = IamSys::new(first);
        let peer = IamSys::new(second);
        let key = "account-view-key";
        let restriction = Policy::parse_config(CUSTOM_STS_CLAIM_POLICY_JSON.as_bytes()).expect("session policy");
        let opts = NewServiceAccountOpts {
            name: Some("read key".into()),
            description: Some("configured description".into()),
            status: Some(STATUS_DISABLED.into()),
            session_policy: Some(restriction.clone()),
            ..service_account_opts(key, "first-view-secret")
        };
        reader
            .new_service_account("alice", None, opts)
            .await
            .expect("disabled account");
        reader
            .new_service_account("unrelated", None, service_account_opts("other-view-key", "other-view-secret"))
            .await
            .expect("unrelated account");
        let rows = reader.service_account_summaries("alice").expect("scoped listing");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].access_key, key);
        assert_eq!(rows[0].parent_user, "alice");
        assert_eq!(rows[0].name.as_deref(), Some("read key"));
        assert_eq!(rows[0].description.as_deref(), Some("configured description"));
        assert!(!rows[0].enabled);
        assert!(!rows[0].implied_policy);
        assert_eq!(reader.count_service_accounts("alice").expect("count"), rows.len());
        assert!(reader.service_account_summaries("").is_err());
        assert!(
            reader
                .service_account_detail("missing-view-key", None)
                .await
                .expect("missing")
                .is_none()
        );

        let (first, first_rev, policy) = reader
            .service_account_detail(key, None)
            .await
            .expect("detail")
            .expect("existing key");
        assert!(!first.enabled);
        assert_eq!(first.parent_user, "alice");
        assert_eq!(
            serde_json::to_value(policy.expect("explicit policy")).expect("policy"),
            serde_json::to_value(restriction).expect("original")
        );
        assert_eq!(
            first_rev,
            reader
                .get_service_account_revision(key)
                .await
                .expect("revision")
                .expect("record")
                .1
        );

        // A different node replaces the key without refreshing this node's directory.
        peer.store
            .delete_service_account_with_revision(key)
            .await
            .expect("delete old account");
        peer.new_service_account("bob", None, service_account_opts(key, "replacement-view-secret"))
            .await
            .expect("reassigned account");
        let (second, second_rev, policy) = reader
            .service_account_detail(key, None)
            .await
            .expect("new detail")
            .expect("replacement");
        assert_eq!(second.parent_user, "bob");
        assert_ne!(first_rev, second_rev);
        assert!(second.enabled && second.implied_policy);
        assert!(policy.is_none(), "inherited mode must not read or expose a parent policy");
    }

    #[tokio::test]
    async fn service_account_views_require_the_serving_signer_and_signed_parent_even_after_expiry() {
        ensure_test_global_credentials();
        let (store, first, _) = shared_iam_caches().await;
        let iam = IamSys::new(first);
        let key = "expired-view-key";
        let root = Credentials {
            secret_key: "scoped-serving-root-secret".into(),
            ..Default::default()
        };
        let mut claims = HashMap::from([
            ("parent".into(), Value::String("alice".into())),
            (iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.into())),
            ("exp".into(), Value::from(1)),
        ]);
        let mut account = create_new_credentials_with_metadata(key, "expired-view-secret", &claims, &root.secret_key)
            .expect("sign expired account for the serving instance");
        account.parent_user = "alice".into();
        // A historical record can have a token expiry but no stored bound.
        account.expiration = None;
        claims.remove("exp");
        account.claims = Some(claims);
        let mut identity = UserIdentity::new(account);
        store
            .save_user_identity(key, UserType::Svc, identity.clone(), None)
            .await
            .expect("persist legacy record");
        assert!(iam.service_account_detail(key, None).await.is_err());
        assert!(
            iam.service_account_detail(key, crate::root_credentials::credentials().as_ref())
                .await
                .is_err()
        );
        let (summary, _, _) = iam
            .service_account_detail(key, Some(&root))
            .await
            .expect("verified detail")
            .expect("expired key");
        assert_eq!(summary.expiration.map(OffsetDateTime::unix_timestamp), Some(1));
        assert!(summary.enabled, "expiry must not change the configured switch");

        identity.credentials.parent_user = "bob".into();
        identity
            .credentials
            .claims
            .as_mut()
            .expect("stored claims")
            .insert("parent".into(), Value::String("bob".into()));
        store
            .save_user_identity(key, UserType::Svc, identity, None)
            .await
            .expect("persist mismatched parent");
        assert!(iam.service_account_detail(key, Some(&root)).await.is_err());
    }

    #[tokio::test]
    async fn service_account_views_never_treat_unknown_or_broken_policy_as_inherited() {
        ensure_test_global_credentials();
        let (store, first, _) = shared_iam_caches().await;
        let iam = IamSys::new(first);
        let key = "bad-policy-view";
        for (kind, encoded) in [
            ("unexpected", None),
            (EMBEDDED_POLICY_TYPE, None),
            (EMBEDDED_POLICY_TYPE, Some("not-base64!")),
            (EMBEDDED_POLICY_TYPE, Some("e30")),
            (INHERITED_POLICY_TYPE, Some("e30")),
        ] {
            let mut claims = HashMap::from([
                ("parent".into(), Value::String("alice".into())),
                (iam_policy_claim_name_sa(), Value::String(kind.into())),
            ]);
            if let Some(encoded) = encoded {
                claims.insert(SESSION_POLICY_NAME.into(), Value::String(encoded.into()));
            }
            let secret = "policy-view-secret";
            let mut account = create_new_credentials_with_metadata(key, secret, &claims, secret).expect("sign fixture");
            account.parent_user = "alice".into();
            account.claims = Some(claims);
            let identity = UserIdentity::new(account);
            store
                .save_user_identity(key, UserType::Svc, identity.clone(), None)
                .await
                .expect("persist broken record");
            iam.store.cache.add_or_update_user(key, &identity, OffsetDateTime::now_utc());
            assert!(iam.service_account_detail(key, None).await.is_err());
            if kind == EMBEDDED_POLICY_TYPE && encoded.is_some() {
                let rows = iam
                    .service_account_summaries("alice")
                    .expect("listing does not decode policy documents");
                assert_eq!(rows.len(), 1);
                assert!(!rows[0].implied_policy);
            } else {
                assert!(iam.service_account_summaries("alice").is_err());
            }
        }
    }

    #[tokio::test]
    async fn service_account_preserves_long_secret_keys_after_rotation_and_reload() {
        ensure_test_global_credentials();
        let iam_sys = test_iam_sys().await;

        for length in [41, 90, 128, 256, 257, 4096] {
            let access_key = format!("long-secret-{length}");
            let secret_key = format!("{}a", "s".repeat(length - 1));
            let (created, _) = iam_sys
                .new_service_account("parent-user", None, service_account_opts(&access_key, &secret_key))
                .await
                .expect("create service account with a long secret");
            assert_eq!(created.secret_key, secret_key);
            get_claims_from_token_with_secret_allow_missing_exp(&created.session_token, &secret_key)
                .expect("the complete secret verifies the created session token");

            let rotated_secret = format!("{}b", "s".repeat(length - 1));
            iam_sys
                .update_service_account(
                    &access_key,
                    UpdateServiceAccountOpts {
                        secret_key: Some(rotated_secret.clone()),
                        session_policy: None,
                        status: None,
                        name: None,
                        description: None,
                        expiration: None,
                        parent_user: None,
                        allow_site_replicator_account: false,
                    },
                )
                .await
                .expect("rotate the complete long secret");

            let persisted = iam_sys
                .store
                .api
                .load_user_identity(&access_key, UserType::Svc)
                .await
                .expect("load the persisted service account identity");
            assert_eq!(persisted.credentials.secret_key, rotated_secret);
            get_claims_from_token_with_secret_allow_missing_exp(&persisted.credentials.session_token, &rotated_secret)
                .expect("the rotated secret verifies the persisted session token");
            assert!(
                get_claims_from_token_with_secret_allow_missing_exp(&persisted.credentials.session_token, &secret_key).is_err()
            );
            assert!(
                get_claims_from_token_with_secret_allow_missing_exp(&persisted.credentials.session_token, &rotated_secret[..40])
                    .is_err()
            );
        }
    }

    #[tokio::test]
    async fn service_account_rejects_storage_directory_suffix() {
        let iam = test_iam_sys().await;
        let key = format!("example{}", rustfs_utils::path::GLOBAL_DIR_SUFFIX);
        let err = iam
            .new_service_account("parent", None, service_account_opts(&key, "test-secret"))
            .await
            .expect_err("directory marker cannot identify an IAM account");
        assert_eq!(err, Error::InvalidArgument);
    }

    #[tokio::test]
    async fn new_service_account_rejects_parent_access_key() {
        ensure_test_global_credentials();

        let iam_sys = test_iam_sys().await;
        let access_key = "PARENTACCESSKEY123";

        let err = iam_sys
            .new_service_account(access_key, None, service_account_opts(access_key, "parentAccessKeySecret123"))
            .await
            .expect_err("a service account must not reuse its parent access key");

        assert_eq!(err, Error::AccessKeyAlreadyExists);
    }

    #[tokio::test]
    async fn service_account_mutations_return_the_persisted_replication_state() {
        ensure_test_global_credentials();

        let iam_sys = test_iam_sys().await;
        let access_key = "REPLICATEDSTATE123";
        iam_sys
            .new_service_account("parent-user", None, service_account_opts(access_key, "replicatedStateSecret123"))
            .await
            .expect("create service account");

        let session_policy = Policy::parse_config(CUSTOM_STS_CLAIM_POLICY_JSON.as_bytes()).expect("parse service-account policy");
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
                    allow_site_replicator_account: false,
                },
            )
            .await
            .expect("update service account");

        let (updated, session_policy) = iam_sys
            .get_service_account(access_key)
            .await
            .expect("updated service account");
        assert!(session_policy.is_some_and(|policy| !policy.statements.is_empty()));
        assert_eq!(
            updated
                .claims_or_empty()
                .get(&iam_policy_claim_name_sa())
                .and_then(Value::as_str),
            Some(EMBEDDED_POLICY_TYPE)
        );

        iam_sys
            .update_service_account(
                access_key,
                UpdateServiceAccountOpts {
                    session_policy: Some(Policy::default()),
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: None,
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
            )
            .await
            .expect("clear service account session policy");
        let (cleared, session_policy) = iam_sys
            .get_service_account(access_key)
            .await
            .expect("cleared service account");
        assert!(session_policy.is_none());
        assert_eq!(
            cleared
                .claims_or_empty()
                .get(&iam_policy_claim_name_sa())
                .and_then(Value::as_str),
            Some(INHERITED_POLICY_TYPE)
        );

        let deleted_at = iam_sys
            .delete_service_account_with_revision(access_key, false)
            .await
            .expect("delete service account")
            .expect("deleted revision");
        let (_, recreated_at) = iam_sys
            .new_service_account("parent-user", None, service_account_opts(access_key, "recreatedStateSecret123"))
            .await
            .expect("recreate service account");
        assert!(deleted_at <= recreated_at);
    }

    #[tokio::test]
    async fn service_account_if_revision_rejects_replacement_and_suppresses_notification() {
        ensure_test_global_credentials();

        let (store, node_a, node_b) = shared_iam_caches().await;
        let iam_a = IamSys::new(node_a);
        let iam_b = IamSys::new(node_b);
        let access_key = "SVCREVISIONRACEKEY1";

        iam_a
            .new_service_account("alice", None, service_account_opts(access_key, "aliceSecret123"))
            .await
            .expect("create initial service account");
        let (cred1, rev1) = iam_a
            .get_service_account_revision(access_key)
            .await
            .expect("lookup initial revision")
            .expect("service account exists");
        assert_eq!(cred1.parent_user, "alice");

        // Second node replaces the service account under the same key and attaches a mapped policy.
        iam_b
            .store
            .delete_service_account_with_revision(access_key)
            .await
            .expect("peer delete");
        iam_b
            .new_service_account("bob", None, service_account_opts(access_key, "bobSecret123"))
            .await
            .expect("peer recreate service account");
        store
            .save_mapped_policy(access_key, UserType::Svc, false, MappedPolicy::new("readonly"), None)
            .await
            .expect("peer attach mapped policy");

        let notifications = Arc::new(std::sync::Mutex::new(Vec::new()));
        let err = crate::LOAD_SERVICE_ACCOUNT_NOTIFICATION_PROBE
            .scope(
                Arc::clone(&notifications),
                iam_a.delete_service_account_if_revision(access_key, "alice", &rev1, true),
            )
            .await
            .expect_err("stale revision delete must be rejected");
        assert!(matches!(err, IamError::IAMActionNotAllowed), "got {err:?}");
        assert!(
            notifications.lock().expect("notifications mutex").is_empty(),
            "rejected delete must not emit notifications"
        );

        let (surviving, rev2) = iam_b
            .get_service_account_revision(access_key)
            .await
            .expect("lookup replacement")
            .expect("replacement identity must survive");
        assert_eq!(surviving.parent_user, "bob");
        let mut policies = HashMap::new();
        store
            .load_mapped_policy(access_key, UserType::Svc, false, &mut policies)
            .await
            .expect("replacement mapped policy must survive");
        assert_eq!(policies[access_key].policies, "readonly");

        crate::LOAD_SERVICE_ACCOUNT_NOTIFICATION_PROBE
            .scope(
                Arc::clone(&notifications),
                iam_b.delete_service_account_if_revision(access_key, "bob", &rev2, true),
            )
            .await
            .expect("matching revision delete should succeed");
        assert_eq!(notifications.lock().expect("notifications mutex").as_slice(), &[access_key]);
        assert!(
            iam_b
                .get_service_account_revision(access_key)
                .await
                .expect("verify deleted")
                .is_none()
        );
        assert!(matches!(
            store
                .load_mapped_policy(access_key, UserType::Svc, false, &mut HashMap::new())
                .await,
            Err(Error::NoSuchPolicy)
        ));
    }

    #[tokio::test]
    async fn duplicate_service_account_returns_access_key_already_exists() {
        ensure_test_global_credentials();

        let iam_sys = test_iam_sys().await;
        let access_key = "DUPLICATESERVICEKEY1";

        iam_sys
            .new_service_account("svc-parent-user", None, service_account_opts(access_key, "firstServiceSecret123"))
            .await
            .expect("initial service account should be created");

        let err = iam_sys
            .new_service_account("svc-parent-user", None, service_account_opts(access_key, "secondServiceSecret123"))
            .await
            .expect_err("duplicate service account should fail");

        assert_eq!(err, Error::AccessKeyAlreadyExists);
    }

    #[tokio::test]
    async fn service_account_creation_rejects_invalid_path_components_before_storage() {
        ensure_test_global_credentials();
        let iam_sys = test_iam_sys().await;
        for key in [
            "nul\0key",
            "slash/key",
            "back\\slash",
            ".",
            "..",
            " . ",
            "line\nkey",
            "del\u{7f}key",
            "c1\u{85}key",
        ] {
            let error = iam_sys
                .new_service_account("svc-parent-user", None, service_account_opts(key, "serviceAccountSecret123"))
                .await
                .expect_err("invalid access keys must not reach persistent storage");
            assert_eq!(error, Error::InvalidArgument, "{key:?}");
        }
        assert_eq!(iam_sys.store.api.saved_service_account_count(), 0);
        iam_sys
            .new_service_account("svc-parent-user", None, service_account_opts("valid-svc-key", "serviceAccountSecret123"))
            .await
            .expect("a valid service account remains creatable after rejected keys");
        assert_eq!(iam_sys.store.api.saved_service_account_count(), 1);
    }

    #[tokio::test]
    async fn temporary_account_lookup_rejects_service_account_credentials() {
        ensure_test_global_credentials();
        let iam_sys = test_iam_sys().await;
        for (key, expiration) in [
            ("expiring-service-key", Some(OffsetDateTime::now_utc() + time::Duration::hours(1))),
            ("permanent-service-key", None),
        ] {
            let mut opts = service_account_opts(key, "serviceAccountSecret123");
            opts.expiration = expiration;
            let (created, _) = iam_sys
                .new_service_account("svc-parent-user", None, opts)
                .await
                .expect("create a service account");
            assert!(created.is_temp(), "session-token shape alone cannot distinguish service accounts");
            let error = iam_sys
                .get_temporary_account(&created.access_key)
                .await
                .expect_err("temporary-account permission must not expose service accounts");
            assert!(matches!(error, Error::NoSuchTempAccount(_)));
            let (service, _) = iam_sys
                .get_service_account(&created.access_key)
                .await
                .expect("service-account lookup remains available");
            assert_eq!(service.access_key, created.access_key);
        }
    }

    #[tokio::test]
    async fn service_accounts_are_not_classified_or_listed_as_temp_users() {
        ensure_test_global_credentials();

        let iam_sys = test_iam_sys().await;
        let parent_user = "sts-fallback-test-parent";
        let (service_account, _) = iam_sys
            .new_service_account(parent_user, None, NewServiceAccountOpts::default())
            .await
            .expect("non-expiring service account should be created");
        let service_account = iam_sys
            .get_user(&service_account.access_key)
            .await
            .expect("created service account should be cached")
            .credentials;
        assert!(
            service_account.is_service_account(),
            "fixture must be a non-expiring service account with a session token"
        );
        assert!(
            service_account.is_temp(),
            "Credentials::is_temp still describes session-token shape; callers must pair it with is_service_account"
        );

        let (is_temp, resolved_parent) = iam_sys
            .is_temp_user(&service_account.access_key)
            .await
            .expect("service account temp classification should resolve");
        assert!(!is_temp, "service account must not be classified as a temporary user");
        assert!(resolved_parent.is_empty());
        let (manager_is_temp, manager_parent) = iam_sys
            .store
            .is_temp_user(&service_account.access_key)
            .await
            .expect("manager service account temp classification should resolve");
        assert!(!manager_is_temp, "manager is_temp_user must exclude service accounts");
        assert!(manager_parent.is_empty());
        let listed = iam_sys
            .list_temp_accounts(parent_user)
            .await
            .expect("parent temp account listing should resolve");
        assert!(listed.is_empty(), "service accounts must not be listed as temporary accounts");

        // Control: an actual STS temporary account under the same parent is still reported and listed.
        let token_secret = crate::root_credentials::token_signing_key()
            .expect("global action credentials should be initialized for STS token signing");
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String(parent_user.to_string()));
        claims.insert(
            "exp".to_string(),
            Value::Number(serde_json::Number::from(
                (OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp(),
            )),
        );
        let mut temp_cred = get_new_credentials_with_metadata(&claims, &token_secret).expect("STS credentials should be created");
        temp_cred.parent_user = parent_user.to_string();
        iam_sys
            .set_temp_user(&temp_cred.access_key, &temp_cred, None)
            .await
            .expect("STS credentials should be persisted in the temp-user cache");

        let (is_temp, resolved_parent) = iam_sys
            .is_temp_user(&temp_cred.access_key)
            .await
            .expect("STS temp classification should resolve");
        assert!(is_temp, "STS credentials must remain classified as temporary");
        assert_eq!(resolved_parent, parent_user);
        let listed = iam_sys
            .list_temp_accounts(parent_user)
            .await
            .expect("parent temp account listing should resolve");
        assert_eq!(listed.len(), 1, "only the STS temporary account should be listed");
        assert_eq!(listed[0].credentials.access_key, temp_cred.access_key);
    }

    #[tokio::test]
    async fn temporary_account_lookup_refreshes_uncached_sts_identity() {
        ensure_test_global_credentials();
        let (store, _first, second) = shared_iam_caches().await;
        let token_secret = crate::root_credentials::token_signing_key().expect("test token-signing key must be initialized");
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String("sts-refresh-parent".to_string()));
        claims.insert(
            "exp".to_string(),
            Value::Number(serde_json::Number::from(
                (OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp(),
            )),
        );
        let mut cred = get_new_credentials_with_metadata(&claims, &token_secret)
            .expect("STS credentials should be created for the refresh test");
        cred.parent_user = "sts-refresh-parent".to_string();
        store
            .saved_sts_users
            .lock()
            .expect("saved_sts_users mutex poisoned")
            .insert(cred.access_key.clone(), UserIdentity::from(cred.clone()));

        let fresh = IamSys::new(Arc::clone(&second));
        assert!(
            fresh.store.get_user(&cred.access_key).await.is_none(),
            "the second cache must start without the persisted STS identity"
        );
        let (loaded, policy) = fresh
            .get_temporary_account(&cred.access_key)
            .await
            .expect("temporary-account lookup must refresh an uncached STS identity");
        assert_eq!(loaded.access_key, cred.access_key);
        assert_eq!(loaded.parent_user, "sts-refresh-parent");
        assert!(loaded.secret_key.is_empty());
        assert!(loaded.session_token.is_empty());
        assert!(policy.is_none());
    }

    #[tokio::test]
    async fn temporary_account_lookup_returns_not_found_for_missing_identity() {
        ensure_test_global_credentials();
        let iam_sys = test_iam_sys().await;
        let error = iam_sys
            .get_temporary_account("deleted-notify-sts")
            .await
            .expect_err("a missing STS identity must remain not found after the cache refresh");
        assert!(matches!(error, Error::NoSuchTempAccount(_)));
    }

    fn rotation_test_session(parent: &str, key: &str) -> Credentials {
        Credentials {
            access_key: key.to_string(),
            secret_key: "derivedSessionSecret123".to_string(),
            session_token: "signed-session".to_string(),
            expiration: Some(OffsetDateTime::now_utc() + time::Duration::hours(1)),
            status: ACCOUNT_ON.to_string(),
            parent_user: parent.to_string(),
            ..Default::default()
        }
    }

    #[tokio::test]
    #[serial]
    async fn replicated_parent_session_requires_matching_snapshot_and_fences_rotation() {
        let issuer = test_iam_sys().await;
        let peer = test_iam_sys().await;
        let name = "replicated-session-parent";
        let mut args = AddOrUpdateUserReq {
            secret_key: "first-fixture-secret".into(),
            status: rustfs_madmin::AccountStatus::Enabled,
            policy: None,
        };
        let stamp = issuer.create_user(name, &args).await.expect("source parent");
        let parent = issuer.get_user(name).await.expect("parent");
        let mut session = rotation_test_session(name, "session-for-peer");
        session.claims = Some(HashMap::from([("parent".to_owned(), Value::from(name))]));
        let published = issuer
            .publish_parent_session(&session, &parent.credentials)
            .await
            .expect("publish");
        assert_eq!(published.parent_updated_at, Some(stamp));
        assert!(peer.replicate_parent_session(&session, stamp).await.is_err());
        peer.create_user_at(name, &args, stamp).await.expect("replicate parent");
        let local = peer.get_user(name).await.expect("peer parent");
        assert!(local.sts_generation.is_some());
        assert_ne!(local.sts_generation, parent.sts_generation);
        let mut wrong_parent = session.clone();
        wrong_parent.claims = Some(HashMap::from([("parent".to_owned(), Value::from("different"))]));
        assert!(peer.replicate_parent_session(&wrong_parent, stamp).await.is_err());
        let newer = stamp + time::Duration::seconds(1);
        assert!(peer.replicate_parent_session(&session, newer).await.is_err());
        peer.replicate_parent_session(&session, stamp)
            .await
            .expect("same source revision");
        let (stored, valid) = peer.check_key(&session.access_key).await.expect("replicated session");
        assert!(valid);
        assert_eq!(stored.expect("local identity").sts_generation, local.sts_generation);

        args.secret_key = "next-fixture-secret".into();
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(Arc::clone(&probe), peer.create_user_at(name, &args, newer))
            .await
            .expect("rotate peer");
        assert_eq!(probe.attempts.load(std::sync::atomic::Ordering::SeqCst), 1);
        assert!(!peer.check_key(&session.access_key).await.expect("old session").1);
        assert!(peer.replicate_parent_session(&session, stamp).await.is_err());
        assert!(!peer.check_key(&session.access_key).await.expect("delayed delivery").1);
    }

    #[tokio::test]
    async fn add_user_rejects_active_and_expired_derived_access_keys() {
        let iam = test_iam_sys().await;
        let args = AddOrUpdateUserReq {
            secret_key: "replacementSecret123".to_string(),
            policy: None,
            status: rustfs_madmin::AccountStatus::Enabled,
        };
        let virtual_parent = base64_simd::URL_SAFE_NO_PAD.encode_to_string([42; 32]);
        assert!(matches!(
            iam.create_user(&virtual_parent, &args).await,
            Err(IamError::AccessKeyAlreadyExists)
        ));
        for service in [false, true] {
            for expired in [false, true] {
                let key = format!("collision-{service}-{expired}");
                let mut child = rotation_test_session("existing-parent", &key);
                if expired {
                    child.expiration = Some(OffsetDateTime::UNIX_EPOCH);
                }
                if service {
                    child.claims = Some(HashMap::from([(
                        iam_policy_claim_name_sa(),
                        Value::String(INHERITED_POLICY_TYPE.to_string()),
                    )]));
                }
                // This fixture represents a persisted identity. The immediate
                // background reload must not erase a cache-only insertion.
                iam.store
                    .api
                    .save_user_identity(
                        &key,
                        if service { UserType::Svc } else { UserType::Sts },
                        UserIdentity::new(child.clone()),
                        None,
                    )
                    .await
                    .expect("persist derived identity");
                if service {
                    iam.store
                        .cache
                        .add_or_update_user(&key, &UserIdentity::new(child.clone()), OffsetDateTime::now_utc());
                } else {
                    iam.store
                        .cache
                        .add_or_update_sts_account(&key, &UserIdentity::new(child.clone()), OffsetDateTime::now_utc());
                }
                assert_eq!(
                    iam.create_user(&key, &args).await.expect_err("reject derived key"),
                    Error::AccessKeyAlreadyExists
                );
                assert_eq!(
                    iam.store
                        .get_user(&key)
                        .await
                        .expect("preserved cached identity")
                        .credentials
                        .secret_key,
                    child.secret_key
                );
                assert_eq!(
                    iam.store
                        .api
                        .saved_sts_users
                        .lock()
                        .expect("saved users")
                        .get(&key)
                        .expect("preserved persistent identity")
                        .credentials
                        .secret_key,
                    child.secret_key,
                    "a rejected collision must not overwrite the persisted derived identity"
                );
            }
        }
        iam.create_user("regular-update", &args).await.expect("create regular user");
        iam.create_user("regular-update", &args)
            .await
            .expect("regular user update remains supported");
    }

    #[tokio::test]
    async fn create_user_rejects_invalid_storage_component() {
        let iam = test_iam_sys().await;
        let args = AddOrUpdateUserReq {
            secret_key: "exampleSecret123".to_string(),
            policy: None,
            status: rustfs_madmin::AccountStatus::Enabled,
        };
        for key in ["bad\0key", "not/a/component", "not\\a\\component"] {
            assert!(matches!(iam.create_user(key, &args).await, Err(Error::InvalidArgument)));
        }
        iam.create_user("valid-key", &args).await.expect("ordinary key");
    }

    #[tokio::test]
    async fn add_user_secret_rotation_revokes_sessions_but_identical_secret_does_not() {
        let iam = test_iam_sys().await;
        let parent = "rotation-parent";
        let mut args = AddOrUpdateUserReq {
            secret_key: "originalParentSecret123".to_string(),
            policy: None,
            status: rustfs_madmin::AccountStatus::Enabled,
        };
        iam.create_user(parent, &args).await.expect("create parent");
        let authenticated = iam.get_user(parent).await.expect("parent").credentials;
        let child = rotation_test_session(parent, "rotation-session");
        iam.set_temp_user_from_parent(&child, &authenticated)
            .await
            .expect("mint session");
        iam.create_user(parent, &args).await.expect("same secret is idempotent");
        assert!(iam.get_user(&child.access_key).await.is_some());
        args.secret_key = "replacementParentSecret123".to_string();
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(probe, iam.create_user(parent, &args))
            .await
            .expect("rotate via add-user");
        assert!(iam.get_user(&child.access_key).await.is_none());
        assert!(
            !iam.store
                .api
                .saved_sts_users
                .lock()
                .expect("saved users")
                .contains_key(&child.access_key)
        );
        assert!(matches!(
            iam.set_temp_user_from_parent(&child, &authenticated).await,
            Err(Error::IAMActionNotAllowed)
        ));
    }

    #[tokio::test]
    async fn sts_generation_fences_peer_publication_across_rotation() {
        use std::sync::atomic::Ordering;
        let (store, a, b) = shared_iam_caches().await;
        let issuer = IamSys::new(a);
        let writer = IamSys::new(b);
        let name = "shared-rotation-parent";
        let args = AddOrUpdateUserReq {
            secret_key: "first-fixture-secret".into(),
            status: rustfs_madmin::AccountStatus::Enabled,
            policy: None,
        };
        issuer.create_user(name, &args).await.expect("create shared parent");
        let authenticated = issuer.get_user(name).await.expect("parent").credentials;
        let issued = rotation_test_session(name, "session-before-rotation");
        issuer
            .set_temp_user_from_parent(&issued, &authenticated)
            .await
            .expect("publish current generation");
        assert!(issuer.check_key(&issued.access_key).await.expect("current session").1);
        store.fail_regular_read.store(true, Ordering::SeqCst);
        assert!(issuer.check_key(&issued.access_key).await.is_err());
        assert!(
            issuer
                .set_temp_user_from_parent(&rotation_test_session(name, "unavailable-session"), &authenticated)
                .await
                .is_err()
        );
        store.fail_regular_read.store(false, Ordering::SeqCst);

        // Node A has validated the old durable parent, but has not committed this child.
        store.block_derived_save.store(true, Ordering::SeqCst);
        let pending = {
            let issuer = issuer.clone();
            let authenticated = authenticated.clone();
            tokio::spawn(async move {
                issuer
                    .set_temp_user_from_parent(&rotation_test_session(name, "pending-session"), &authenticated)
                    .await
            })
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), store.derived_save_started.notified())
            .await
            .expect("issuer reached durable child write");
        let (_, _, swept) = writer
            .rotate_user_secret_key(name, "second-fixture-secret")
            .await
            .expect("rotate on independent cache");
        assert_eq!(swept, 0, "writer has no cached children to sweep");
        store.block_derived_save.store(false, Ordering::SeqCst);
        store.release_derived_save.notify_one();
        assert!(matches!(pending.await.expect("publisher task"), Err(Error::IAMActionNotAllowed)));
        for key in [&issued.access_key[..], "pending-session"] {
            assert!(issuer.store.get_user(key).await.is_some(), "peer still caches child");
            assert!(matches!(issuer.check_key(key).await, Ok((None, false))));
            assert!(
                matches!(writer.check_key(key).await, Ok((None, false))),
                "cold lookup checks the persisted binding"
            );
            let args = Args {
                account: key,
                groups: &None,
                claims: &HashMap::new(),
                conditions: &HashMap::new(),
                action: Action::S3Action(S3Action::GetObjectAction),
                bucket: "fixture",
                object: "object",
                is_owner: false,
                deny_only: false,
            };
            assert!(matches!(issuer.prepare_auth(&args).await.mode, PreparedIamMode::TerminalDeny));
        }
        assert!(matches!(
            issuer
                .set_temp_user_from_parent(&rotation_test_session(name, "late-session"), &authenticated)
                .await,
            Err(Error::IAMActionNotAllowed)
        ));
        let fresh = writer.get_user(name).await.expect("new parent").credentials;
        let next = rotation_test_session(name, "new-generation-session");
        issuer
            .set_temp_user_from_parent(&next, &fresh)
            .await
            .expect("fresh parent accepted despite stale cache");
        assert!(issuer.check_key(&next.access_key).await.expect("fresh session").1);
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(probe, writer.create_user(name, &args))
            .await
            .expect("restore original secret via upsert");
        assert!(
            matches!(issuer.check_key(&issued.access_key).await, Ok((None, false))),
            "secret reuse cannot restore an old generation"
        );
    }

    #[tokio::test]
    async fn sts_generation_legacy_parent_is_valid_only_until_rotation() {
        let (_, a, b) = shared_iam_caches().await;
        let issuer = IamSys::new(a);
        let writer = IamSys::new(b);
        let name = "sts-fallback-test-parent";
        let legacy = rotation_test_session(name, "unversioned-session");
        issuer
            .set_temp_user(&legacy.access_key, &legacy, None)
            .await
            .expect("store pre-upgrade session");
        assert!(issuer.check_key(&legacy.access_key).await.expect("legacy parent and child").1);
        let claims = HashMap::from([("parent".to_owned(), Value::String(name.to_owned()))]);
        let request = Args {
            account: &legacy.access_key,
            groups: &None,
            action: Action::S3Action(S3Action::ListBucketAction),
            bucket: "bucket",
            object: "",
            conditions: &HashMap::new(),
            claims: &claims,
            is_owner: false,
            deny_only: false,
        };
        assert!(issuer.prepare_resource_policy_auth_for_args(&request).await.is_ok());
        writer
            .rotate_user_secret_key(name, "new-fixture-secret")
            .await
            .expect("upgrade parent generation atomically");
        assert!(issuer.prepare_resource_policy_auth_for_args(&request).await.is_err());
        assert!(matches!(issuer.check_key(&legacy.access_key).await, Ok((None, false))));
    }

    #[tokio::test]
    async fn own_secret_change_revalidates_the_presenting_session_under_the_parent_lock() {
        ensure_test_global_credentials();
        for mutation in ["revoke", "expire", "disable", "parent", "secret", "token", "generation"] {
            let store = StsTestMockStore::new(false);
            let iam = Arc::new(IamSys::new(IamCache::new(store.clone()).await.expect("IAM")));
            let parent = "session-change-parent";
            let password = "currentParentSecret123";
            iam.create_user(
                parent,
                &AddOrUpdateUserReq {
                    secret_key: password.to_string(),
                    policy: None,
                    status: rustfs_madmin::AccountStatus::Enabled,
                },
            )
            .await
            .expect("create parent");
            let session = rotation_test_session(parent, "password-session");
            let owner = iam.get_user(parent).await.expect("parent").credentials;
            iam.set_temp_user_from_parent(&session, &owner)
                .await
                .expect("publish session");

            let guard = iam.store.cache.parent_mutation_lock(parent).lock_owned().await;
            let pending = {
                let iam = Arc::clone(&iam);
                let session = session.clone();
                tokio::spawn(async move {
                    iam.change_own_secret_key_from_session(parent, password, "replacementParentSecret123", &session)
                        .await
                })
            };
            if mutation == "revoke" {
                iam.delete_temp_account(&session.access_key, false)
                    .await
                    .expect("revoke presenting session");
            } else {
                let mut saved = store.saved_sts_users.lock().expect("saved identities");
                let current = saved.get_mut(&session.access_key).expect("durable session");
                match mutation {
                    "expire" => current.credentials.expiration = Some(OffsetDateTime::UNIX_EPOCH),
                    "disable" => current.credentials.status = "off".to_string(),
                    "parent" => current.credentials.parent_user = "another-parent".to_string(),
                    "secret" => current.credentials.secret_key = "replacementSessionSecret123".to_string(),
                    "token" => current.credentials.session_token = "replacement-token".to_string(),
                    "generation" => {
                        assert!(current.sts_generation.take().is_some());
                    }
                    _ => unreachable!("known fixture mutation"),
                }
            }
            drop(guard);
            let error = tokio::time::timeout(std::time::Duration::from_secs(5), pending)
                .await
                .expect("queued rotation finishes")
                .expect("rotation task")
                .expect_err("stale session must fail");
            assert_eq!(error, Error::IAMActionNotAllowed, "{mutation}");
            let saved = store.saved_sts_users.lock().expect("saved identities");
            assert_eq!(saved.get(parent).expect("parent survives").credentials.secret_key, password, "{mutation}");
        }
    }

    #[tokio::test]
    async fn session_secret_change_uses_the_durable_parent_password_with_a_stale_cache() {
        let iam = test_iam_sys().await;
        let parent = "stale-password-parent";
        iam.create_user(
            parent,
            &AddOrUpdateUserReq {
                secret_key: "cachedParentSecret123".to_string(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .expect("create parent");
        let session = rotation_test_session(parent, "fresh-password-session");
        let owner = iam.get_user(parent).await.expect("cached parent").credentials;
        iam.set_temp_user_from_parent(&session, &owner)
            .await
            .expect("publish session");
        iam.store
            .api
            .saved_sts_users
            .lock()
            .expect("saved identities")
            .get_mut(parent)
            .expect("durable parent")
            .credentials
            .secret_key = "durableParentSecret123".to_string();
        assert_eq!(
            iam.store
                .get_user(parent)
                .await
                .expect("stale cached parent")
                .credentials
                .secret_key,
            "cachedParentSecret123"
        );
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(
                probe,
                iam.change_own_secret_key_from_session(parent, "durableParentSecret123", "replacementParentSecret123", &session),
            )
            .await
            .expect("durable current password authorizes the change");
        assert_eq!(
            iam.get_user(parent).await.expect("updated parent").credentials.secret_key,
            "replacementParentSecret123"
        );
    }

    #[tokio::test]
    async fn current_session_can_change_its_parent_secret_and_revoke_itself() {
        let iam = test_iam_sys().await;
        let parent = "current-session-parent";
        let password = "currentParentSecret123";
        iam.create_user(
            parent,
            &AddOrUpdateUserReq {
                secret_key: password.to_string(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .expect("create parent");
        let session = rotation_test_session(parent, "current-password-session");
        let owner = iam.get_user(parent).await.expect("parent").credentials;
        iam.set_temp_user_from_parent(&session, &owner)
            .await
            .expect("publish session");
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
        let (_, _, revoked) = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            crate::LOAD_USER_NOTIFICATION_PROBE.scope(
                probe,
                iam.change_own_secret_key_from_session(parent, password, "replacementParentSecret123", &session),
            ),
        )
        .await
        .expect("rotation must release its session lock before revocation")
        .expect("rotate current session");
        assert_eq!(revoked, 1);
        assert!(iam.get_user(&session.access_key).await.is_none());
        assert_eq!(
            iam.get_user(parent).await.expect("rotated parent").credentials.secret_key,
            "replacementParentSecret123"
        );
    }

    #[tokio::test]
    async fn self_secret_change_cannot_undo_concurrent_disable_rotation_or_deletion() {
        ensure_test_global_credentials();
        for mutation in ["disable", "rotate", "delete"] {
            let store = StsTestMockStore::new(false);
            let iam = Arc::new(IamSys::new(IamCache::new(store.clone()).await.expect("IAM")));
            let parent = "self-change-parent";
            let original = "originalParentSecret123";
            iam.create_user(
                parent,
                &AddOrUpdateUserReq {
                    secret_key: original.to_string(),
                    policy: None,
                    status: rustfs_madmin::AccountStatus::Enabled,
                },
            )
            .await
            .expect("create parent");
            if mutation == "delete" {
                store.block_delete.store(true, std::sync::atomic::Ordering::SeqCst);
            } else {
                store.block_regular_save.store(true, std::sync::atomic::Ordering::SeqCst);
            }
            let administrator = {
                let iam = Arc::clone(&iam);
                tokio::spawn(async move {
                    match mutation {
                        "delete" => iam.delete_user(parent, false).await.map(|_| ()),
                        "disable" => iam
                            .set_user_status(parent, rustfs_madmin::AccountStatus::Disabled)
                            .await
                            .map(|_| ()),
                        _ => iam.rotate_user_secret_key(parent, "administratorSecret123").await.map(|_| ()),
                    }
                })
            };
            let started = if mutation == "delete" {
                &store.delete_started
            } else {
                &store.regular_save_started
            };
            tokio::time::timeout(std::time::Duration::from_secs(5), started.notified())
                .await
                .expect("admin storage barrier");
            let stale_self = {
                let iam = Arc::clone(&iam);
                tokio::spawn(async move { iam.change_own_secret_key(parent, original, "attackerChosenSecret123").await })
            };
            assert!(iam.store.cache.parent_mutation_lock(parent).try_lock().is_err());
            store.block_delete.store(false, std::sync::atomic::Ordering::SeqCst);
            store.block_regular_save.store(false, std::sync::atomic::Ordering::SeqCst);
            if mutation == "delete" {
                store.release_delete.notify_one();
            } else {
                store.release_regular_save.notify_one();
            }
            tokio::time::timeout(std::time::Duration::from_secs(5), administrator)
                .await
                .expect("admin finishes")
                .expect("admin join")
                .expect("admin mutation");
            let error = tokio::time::timeout(std::time::Duration::from_secs(5), stale_self)
                .await
                .expect("self finishes")
                .expect("self join")
                .expect_err("stale self change must fail");
            assert_eq!(error, Error::IAMActionNotAllowed);
            let cached = iam.store.get_user(parent).await;
            let persisted = store.saved_sts_users.lock().expect("saved users").get(parent).cloned();
            for identity in [cached, persisted] {
                match mutation {
                    "delete" => assert!(identity.is_none(), "self request must not resurrect a removed identity"),
                    "disable" => {
                        let cred = identity.expect("disabled identity").credentials;
                        assert!(!cred.is_valid());
                        assert_eq!(cred.secret_key, original);
                    }
                    _ => assert_eq!(identity.expect("rotated identity").credentials.secret_key, "administratorSecret123"),
                }
            }
        }
        let iam = test_iam_sys().await;
        iam.create_user(
            "self-positive",
            &AddOrUpdateUserReq {
                secret_key: "originalParentSecret123".to_string(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .expect("create parent");
        let (_, status, _) = iam
            .change_own_secret_key("self-positive", "originalParentSecret123", "replacementParentSecret123")
            .await
            .expect("current enabled caller may rotate");
        assert_eq!(status, rustfs_madmin::AccountStatus::Enabled);
        assert_eq!(
            iam.get_user("self-positive")
                .await
                .expect("updated user")
                .credentials
                .secret_key,
            "replacementParentSecret123"
        );
    }

    #[tokio::test]
    async fn secret_rotation_and_add_user_finish_revocation_after_caller_cancellation() {
        ensure_test_global_credentials();
        for via_add_user in [false, true] {
            let store = StsTestMockStore::new(false);
            let iam = Arc::new(IamSys::new(IamCache::new(store.clone()).await.expect("IAM")));
            let parent = "cancel-rotation-parent";
            let mut args = AddOrUpdateUserReq {
                secret_key: "originalParentSecret123".to_string(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            };
            iam.create_user(parent, &args).await.expect("create parent");
            let authenticated = iam.get_user(parent).await.expect("parent").credentials;
            let session = rotation_test_session(parent, "cancel-rotation-session");
            iam.set_temp_user_from_parent(&session, &authenticated)
                .await
                .expect("mint session");
            args.secret_key = "replacementParentSecret123".to_string();
            store.block_delete.store(true, std::sync::atomic::Ordering::SeqCst);
            let rotation = {
                let iam = Arc::clone(&iam);
                tokio::spawn(async move {
                    let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
                    crate::LOAD_USER_NOTIFICATION_PROBE
                        .scope(probe, async {
                            if via_add_user {
                                iam.create_user(parent, &args).await.map(|_| ())
                            } else {
                                iam.rotate_user_secret_key(parent, &args.secret_key).await.map(|_| ())
                            }
                        })
                        .await
                })
            };
            tokio::time::timeout(std::time::Duration::from_secs(5), store.delete_started.notified())
                .await
                .expect("rotation reached revocation");
            rotation.abort();
            assert!(rotation.await.expect_err("caller canceled").is_cancelled());
            assert!(
                iam.store.cache.parent_mutation_lock(parent).try_lock().is_err(),
                "canceling the caller must not release the rotation lock"
            );
            store.block_delete.store(false, std::sync::atomic::Ordering::SeqCst);
            store.release_delete.notify_one();
            let parent_lock = iam.store.cache.parent_mutation_lock(parent);
            let completed = tokio::time::timeout(std::time::Duration::from_secs(5), parent_lock.lock())
                .await
                .expect("rotation must complete its sweep");
            assert!(iam.store.get_user(&session.access_key).await.is_none());
            assert!(
                !store
                    .saved_sts_users
                    .lock()
                    .expect("saved users")
                    .contains_key(&session.access_key)
            );
            assert_eq!(
                iam.store.get_user(parent).await.expect("parent").credentials.secret_key,
                "replacementParentSecret123"
            );
            drop(completed);
            assert!(matches!(
                iam.set_temp_user_from_parent(&session, &authenticated).await,
                Err(Error::IAMActionNotAllowed)
            ));
        }
    }

    #[tokio::test]
    async fn delegated_service_account_holds_both_parents_and_session_through_publication() {
        use std::sync::atomic::Ordering;
        ensure_test_global_credentials();
        let store = StsTestMockStore::new(false);
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("initialize IAM"));
        let caller_parent = "operator";
        let target = "backup";
        for user in [caller_parent, target] {
            iam.create_user(
                user,
                &AddOrUpdateUserReq {
                    secret_key: "originalSecret123".into(),
                    status: rustfs_madmin::AccountStatus::Enabled,
                    policy: None,
                },
            )
            .await
            .expect("create local user");
        }
        let session = rotation_test_session(caller_parent, "operator-console-session");
        let operator = iam.get_user(caller_parent).await.expect("operator").credentials;
        iam.set_temp_user_from_parent(&session, &operator)
            .await
            .expect("publish STS session");
        store.block_derived_save.store(true, Ordering::SeqCst);
        let pending = IamSys::<StsTestMockStore>::service_account_credentials(target, None, NewServiceAccountOpts::default())
            .expect("prepare credential");
        let creation = {
            let iam = iam.clone();
            let session = session.clone();
            tokio::spawn(async move { iam.store.add_delegated_service_account(&pending, &session).await })
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), store.derived_save_started.notified())
            .await
            .expect("credential write started");
        for principal in [caller_parent, target] {
            assert!(iam.store.cache.parent_mutation_lock(principal).try_lock().is_err());
        }
        assert!(
            iam.store
                .cache
                .sts_account_mutation_lock(&session.access_key)
                .try_lock()
                .is_err()
        );
        store.block_derived_save.store(false, Ordering::SeqCst);
        store.release_derived_save.notify_one();
        creation.await.expect("join writer").expect("publish credential");

        iam.set_user_status(target, rustfs_madmin::AccountStatus::Disabled)
            .await
            .expect("disable target");
        let pending = IamSys::<StsTestMockStore>::service_account_credentials(target, None, NewServiceAccountOpts::default())
            .expect("prepare credential for disabled user");
        assert!(matches!(
            iam.store.add_delegated_service_account(&pending, &session).await,
            Err(Error::IAMActionNotAllowed)
        ));
        assert_eq!(store.saved_service_account_count(), 1);
    }

    #[tokio::test]
    async fn revoked_sts_cannot_mint_service_account_between_rotation_and_sweep() {
        ensure_test_global_credentials();
        let store = StsTestMockStore::new(false);
        let iam = Arc::new(IamSys::new(IamCache::new(store.clone()).await.expect("IAM")));
        let parent = "sts-rotation-parent";
        iam.create_user(
            parent,
            &AddOrUpdateUserReq {
                secret_key: "originalParentSecret123".to_string(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .expect("create parent");
        let original_parent = iam.get_user(parent).await.expect("parent").credentials;
        let session = rotation_test_session(parent, "sts-rotation-session");
        iam.set_temp_user_from_parent(&session, &original_parent)
            .await
            .expect("mint STS");
        store.block_delete.store(true, std::sync::atomic::Ordering::SeqCst);
        let rotation = {
            let iam = Arc::clone(&iam);
            tokio::spawn(async move {
                let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
                crate::LOAD_USER_NOTIFICATION_PROBE
                    .scope(probe, iam.rotate_user_secret_key(parent, "replacementParentSecret123"))
                    .await
            })
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), store.delete_started.notified())
            .await
            .expect("sweep reached storage");
        assert!(
            iam.store.cache.parent_mutation_lock(parent).try_lock().is_err(),
            "rotation must retain its lock through the sweep"
        );
        let creation = {
            let iam = Arc::clone(&iam);
            tokio::spawn(async move {
                iam.new_service_account_from_caller(
                    parent,
                    None,
                    service_account_opts("escaped-service", "escapedServiceSecret123"),
                    &session,
                )
                .await
            })
        };
        store.block_delete.store(false, std::sync::atomic::Ordering::SeqCst);
        store.release_delete.notify_one();
        let (_, _, revoked) = tokio::time::timeout(std::time::Duration::from_secs(5), rotation)
            .await
            .expect("rotation timeout")
            .expect("rotation join")
            .expect("rotation");
        assert_eq!(revoked, 1);
        let result = tokio::time::timeout(std::time::Duration::from_secs(5), creation)
            .await
            .expect("creation timeout")
            .expect("creation join");
        assert!(matches!(result, Err(Error::IAMActionNotAllowed)));
        assert!(
            !store
                .saved_sts_users
                .lock()
                .expect("saved users")
                .contains_key("escaped-service")
        );
    }

    #[tokio::test]
    async fn derived_publication_is_ordered_with_parent_rotation_and_deletion() {
        ensure_test_global_credentials();
        for service in [false, true] {
            for (deleting, canceled) in [(false, false), (true, false), (false, true), (true, true)] {
                let store = StsTestMockStore::new(false);
                let iam = Arc::new(IamSys::new(IamCache::new(store.clone()).await.expect("IAM")));
                let parent = "concurrent-parent";
                iam.create_user(
                    parent,
                    &AddOrUpdateUserReq {
                        secret_key: "originalParentSecret123".to_string(),
                        policy: None,
                        status: rustfs_madmin::AccountStatus::Enabled,
                    },
                )
                .await
                .expect("create parent");
                let authenticated = iam.get_user(parent).await.expect("parent").credentials;
                let key = "concurrent-derived-key";
                store.block_derived_save.store(true, std::sync::atomic::Ordering::SeqCst);
                let creation = {
                    let iam = Arc::clone(&iam);
                    let authenticated = authenticated.clone();
                    tokio::spawn(async move {
                        if service {
                            iam.new_service_account_from_caller(
                                parent,
                                None,
                                service_account_opts(key, "derivedServiceSecret123"),
                                &authenticated,
                            )
                            .await
                            .map(|_| ())
                        } else {
                            iam.set_temp_user_from_parent(&rotation_test_session(parent, key), &authenticated)
                                .await
                                .map(|_| ())
                        }
                    })
                };
                tokio::time::timeout(std::time::Duration::from_secs(5), store.derived_save_started.notified())
                    .await
                    .expect("creation reached storage");
                let creation = if canceled {
                    creation.abort();
                    assert!(creation.await.expect_err("caller canceled").is_cancelled());
                    None
                } else {
                    Some(creation)
                };
                let parent_lock = iam.store.cache.parent_mutation_lock(parent);
                assert!(parent_lock.try_lock().is_err(), "publication must own the parent's mutation boundary");
                let mutation = {
                    let iam = Arc::clone(&iam);
                    tokio::spawn(async move {
                        if deleting {
                            iam.delete_user(parent, false).await.map(|_| ())
                        } else {
                            let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
                            crate::LOAD_USER_NOTIFICATION_PROBE
                                .scope(probe, iam.set_user_secret_key(parent, "replacementParentSecret123"))
                                .await
                                .map(|_| ())
                        }
                    })
                };
                store.block_derived_save.store(false, std::sync::atomic::Ordering::SeqCst);
                store.release_derived_save.notify_one();
                if let Some(creation) = creation {
                    tokio::time::timeout(std::time::Duration::from_secs(5), creation)
                        .await
                        .expect("creation timeout")
                        .expect("creation join")
                        .expect("creation");
                }
                tokio::time::timeout(std::time::Duration::from_secs(5), mutation)
                    .await
                    .expect("mutation timeout")
                    .expect("mutation join")
                    .expect("mutation");
                assert_eq!(
                    iam.get_user(key).await.is_some(),
                    service && !deleting,
                    "existing service keys survive rotation, but no derived keys survive parent deletion"
                );
                assert!(matches!(
                    iam.set_temp_user_from_parent(&rotation_test_session(parent, "late-session"), &authenticated)
                        .await,
                    Err(Error::IAMActionNotAllowed)
                ));
                assert!(matches!(
                    iam.new_service_account_from_caller(
                        parent,
                        None,
                        service_account_opts("late-service", "lateServiceSecret123"),
                        &authenticated
                    )
                    .await,
                    Err(Error::IAMActionNotAllowed)
                ));
                assert!(
                    !store
                        .saved_sts_users
                        .lock()
                        .expect("saved users")
                        .contains_key("late-session")
                );
                assert!(
                    !store
                        .saved_sts_users
                        .lock()
                        .expect("saved users")
                        .contains_key("late-service")
                );
            }
        }
    }

    #[tokio::test]
    async fn service_account_creation_rejects_regular_user_access_key() {
        ensure_test_global_credentials();

        let iam_sys = test_iam_sys().await;
        let access_key = "REGULARUSERACCESSKEY1";
        let user = AddOrUpdateUserReq {
            secret_key: "regularUserSecret123".to_string(),
            policy: None,
            status: rustfs_madmin::AccountStatus::Enabled,
        };

        iam_sys
            .store
            .add_user(access_key, &user)
            .await
            .expect("regular user should be created");

        let err = iam_sys
            .new_service_account("svc-parent-user", None, service_account_opts(access_key, "serviceAccountSecret123"))
            .await
            .expect_err("service-account creation must reject a regular-user access key");

        assert_eq!(err, Error::AccessKeyAlreadyExists);
        assert_eq!(iam_sys.store.api.saved_service_account_count(), 0);
        let existing = iam_sys.get_user(access_key).await.expect("regular user should remain cached");
        assert!(!existing.credentials.is_service_account());
        assert_eq!(existing.credentials.secret_key, user.secret_key);
    }

    #[tokio::test]
    async fn service_account_creation_rejects_sts_access_key() {
        ensure_test_global_credentials();

        let iam_sys = test_iam_sys().await;
        let access_key = "TEMPORARYSERVICEKEY12";
        let temp_cred = Credentials {
            access_key: access_key.to_string(),
            secret_key: "temporarySecretKey123".to_string(),
            session_token: "temporary-session-token".to_string(),
            expiration: Some(OffsetDateTime::now_utc() + time::Duration::hours(1)),
            status: ACCOUNT_ON.to_string(),
            parent_user: "sts-fallback-test-parent".to_string(),
            ..Default::default()
        };

        iam_sys
            .set_temp_user(access_key, &temp_cred, None)
            .await
            .expect("temporary credentials should be created");

        let err = iam_sys
            .new_service_account("svc-parent-user", None, service_account_opts(access_key, "serviceAccountSecret123"))
            .await
            .expect_err("service-account creation must reject a temporary access key");

        assert_eq!(err, Error::AccessKeyAlreadyExists);
        assert_eq!(iam_sys.store.api.saved_service_account_count(), 0);
        let existing = iam_sys
            .get_user(access_key)
            .await
            .expect("temporary account should remain cached");
        assert!(existing.credentials.is_temp());
        assert_eq!(existing.credentials.secret_key, temp_cred.secret_key);
    }

    #[tokio::test]
    async fn user_creation_rejects_service_account_access_key() {
        ensure_test_global_credentials();

        let iam_sys = test_iam_sys().await;
        let access_key = "SERVICEACCOUNTKEY123";

        iam_sys
            .new_service_account("svc-parent-user", None, service_account_opts(access_key, "serviceAccountSecret123"))
            .await
            .expect("service account should be created");

        let user = AddOrUpdateUserReq {
            secret_key: "regularUserSecret123".to_string(),
            policy: None,
            status: rustfs_madmin::AccountStatus::Enabled,
        };
        let err = iam_sys
            .create_user(access_key, &user)
            .await
            .expect_err("user creation must reject a service-account access key");

        assert_eq!(err, Error::AccessKeyAlreadyExists);
    }

    #[tokio::test]
    async fn test_new_service_account_without_expiration_omits_exp_claim() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let (cred, _) = iam_sys
            .new_service_account("svc-parent-user", None, NewServiceAccountOpts::default())
            .await
            .expect("service account should be created without expiration");

        assert!(cred.expiration.is_none());

        let claims = get_claims_from_token_with_secret_allow_missing_exp(&cred.session_token, &cred.secret_key)
            .expect("service account JWT without expiration should decode");
        assert!(
            !claims.contains_key("exp"),
            "service account without explicit expiration should not get a default JWT exp"
        );
    }

    #[tokio::test]
    async fn test_update_service_account_updates_exp_claim() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let initial_expiration = OffsetDateTime::now_utc() + time::Duration::hours(2);
        let (cred, _) = iam_sys
            .new_service_account(
                "svc-parent-user",
                None,
                NewServiceAccountOpts {
                    expiration: Some(initial_expiration),
                    ..Default::default()
                },
            )
            .await
            .expect("service account with explicit expiration should be created");

        let updated_expiration = OffsetDateTime::now_utc() + time::Duration::hours(4);
        iam_sys
            .update_service_account(
                &cred.access_key,
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: Some(updated_expiration),
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
            )
            .await
            .expect("service account expiration should update");

        let updated_user = iam_sys
            .get_user(&cred.access_key)
            .await
            .expect("updated service account should exist");
        assert_eq!(updated_user.credentials.expiration, Some(updated_expiration));

        let claims =
            get_claims_from_token_with_secret(&updated_user.credentials.session_token, &updated_user.credentials.secret_key)
                .expect("updated service account JWT should decode");
        assert_eq!(
            claims.get("exp").and_then(|v| v.as_i64()),
            Some(updated_expiration.unix_timestamp()),
            "updating service account expiration must rewrite the JWT exp claim"
        );
    }

    #[tokio::test]
    async fn test_update_service_account_adds_exp_claim_to_non_expiring_account() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let (cred, _) = iam_sys
            .new_service_account("svc-parent-user", None, NewServiceAccountOpts::default())
            .await
            .expect("service account without explicit expiration should be created");

        let updated_expiration = OffsetDateTime::now_utc() + time::Duration::hours(3);
        iam_sys
            .update_service_account(
                &cred.access_key,
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: Some(updated_expiration),
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
            )
            .await
            .expect("service account without expiration should accept a new expiration");

        let updated_user = iam_sys
            .get_user(&cred.access_key)
            .await
            .expect("updated service account should exist");
        assert_eq!(updated_user.credentials.expiration, Some(updated_expiration));

        let claims =
            get_claims_from_token_with_secret(&updated_user.credentials.session_token, &updated_user.credentials.secret_key)
                .expect("updated service account JWT should decode after adding expiration");
        assert_eq!(claims.get("exp").and_then(|v| v.as_i64()), Some(updated_expiration.unix_timestamp()));
    }

    #[tokio::test]
    async fn test_update_expired_service_account_repairs_metadata_and_renews_expiration() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store.clone()).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let (mut cred, _) = iam_sys
            .new_service_account("svc-parent-user", None, NewServiceAccountOpts::default())
            .await
            .expect("service account fixture should be created");
        let expired_at = OffsetDateTime::now_utc() - time::Duration::hours(1);
        let mut claims = get_claims_from_token_with_secret_allow_missing_exp(&cred.session_token, &cred.secret_key)
            .expect("fresh fixture service account token should decode");
        claims.insert("exp".to_string(), Value::Number(serde_json::Number::from(expired_at.unix_timestamp())));
        cred.expiration = Some(expired_at);
        cred.session_token =
            rustfs_policy::auth::jwt_sign(&claims, &cred.secret_key).expect("expired fixture service account token should sign");
        cred.claims = Some(claims);
        let expired_identity = UserIdentity::new(cred.clone());
        store
            .save_user_identity(&cred.access_key, UserType::Svc, expired_identity.clone(), None)
            .await
            .expect("expired service account fixture should persist");
        iam_sys
            .store
            .cache
            .add_or_update_user(&cred.access_key, &expired_identity, OffsetDateTime::now_utc());
        assert!(
            get_claims_from_token_with_secret(&cred.session_token, &cred.secret_key).is_err(),
            "fixture service account token must be expired"
        );
        let (looked_up, valid) = iam_sys
            .check_key(&cred.access_key)
            .await
            .expect("expired service account lookup should not fail");
        assert!(looked_up.is_some());
        assert!(!valid, "expired service account must fail authentication validation");
        let (readable, _) = iam_sys
            .get_service_account(&cred.access_key)
            .await
            .expect("expired service account should remain readable");
        assert_eq!(readable.expiration, Some(expired_at));
        assert_eq!(
            iam_sys
                .get_claims_for_svc_acc(&cred.access_key)
                .await
                .expect("expired service account claims should remain readable")
                .get("parent")
                .and_then(|parent| parent.as_str()),
            Some("svc-parent-user")
        );
        assert!(
            iam_sys
                .get_service_account_revision(&cred.access_key)
                .await
                .expect("expired service account revision should remain readable")
                .is_some()
        );

        iam_sys
            .update_service_account(
                &cred.access_key,
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: Some("repaired metadata".to_string()),
                    expiration: Some(expired_at),
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
            )
            .await
            .expect("expired service account should accept metadata repair without changing its expired expiration");
        let repaired = iam_sys
            .get_user(&cred.access_key)
            .await
            .expect("repaired service account should exist");
        assert_eq!(repaired.credentials.description.as_deref(), Some("repaired metadata"));
        assert_eq!(repaired.credentials.expiration, Some(expired_at));
        let (repaired_lookup, repaired_valid) = iam_sys
            .check_key(&cred.access_key)
            .await
            .expect("repaired expired service account lookup should not fail");
        assert!(repaired_lookup.is_some());
        assert!(!repaired_valid, "metadata repair without renewal must not authenticate");

        let renewed_expiration = OffsetDateTime::now_utc() + time::Duration::hours(2);
        iam_sys
            .update_service_account(
                &cred.access_key,
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: Some("renewed metadata".to_string()),
                    expiration: Some(renewed_expiration),
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
            )
            .await
            .expect("expired service account expiration should be renewable");
        let renewed = iam_sys
            .get_user(&cred.access_key)
            .await
            .expect("renewed service account should exist");
        assert_eq!(renewed.credentials.expiration, Some(renewed_expiration));
        assert_eq!(renewed.credentials.description.as_deref(), Some("renewed metadata"));
        let (renewed_lookup, renewed_valid) = iam_sys
            .check_key(&cred.access_key)
            .await
            .expect("renewed service account lookup should succeed");
        assert!(renewed_lookup.is_some());
        assert!(renewed_valid, "renewed service account must pass authentication validation");

        let claims = get_claims_from_token_with_secret(&renewed.credentials.session_token, &renewed.credentials.secret_key)
            .expect("renewed service account JWT should decode strictly");
        assert_eq!(
            claims.get("exp").and_then(|v| v.as_i64()),
            Some(renewed_expiration.unix_timestamp()),
            "renewing an expired service account must rewrite the JWT exp claim"
        );
        assert_eq!(claims.get("parent").and_then(|v| v.as_str()), Some("svc-parent-user"));
    }

    #[tokio::test]
    async fn test_update_service_account_rejects_non_future_expiration() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let (cred, _) = iam_sys
            .new_service_account("svc-parent-user", None, NewServiceAccountOpts::default())
            .await
            .expect("service account fixture should be created");
        let before = iam_sys
            .get_user(&cred.access_key)
            .await
            .expect("service account fixture should exist");
        let update_time = OffsetDateTime::now_utc();

        for expiration in [update_time - time::Duration::seconds(1), update_time] {
            let err = iam_sys
                .update_service_account_at(
                    &cred.access_key,
                    UpdateServiceAccountOpts {
                        session_policy: None,
                        secret_key: None,
                        name: None,
                        description: Some("must not persist".to_string()),
                        expiration: Some(expiration),
                        status: None,
                        parent_user: None,
                        allow_site_replicator_account: false,
                    },
                    update_time,
                )
                .await
                .expect_err("an update must reject an expiration that is not in the future");
            assert_eq!(err, Error::InvalidArgument);
            let after = iam_sys
                .get_user(&cred.access_key)
                .await
                .expect("service account fixture should still exist");
            assert_eq!(after.credentials.expiration, None);
            assert_eq!(after.credentials.description, before.credentials.description);
            assert_eq!(after.credentials.session_token, before.credentials.session_token);
        }

        let future_expiration = update_time + time::Duration::hours(1);
        iam_sys
            .update_service_account_at(
                &cred.access_key,
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: Some(future_expiration),
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
                update_time,
            )
            .await
            .expect("an expiration after the update timestamp should be accepted");
        let updated = iam_sys
            .get_user(&cred.access_key)
            .await
            .expect("updated service account should exist");
        assert_eq!(updated.credentials.expiration, Some(future_expiration));
    }

    #[tokio::test]
    async fn test_site_replicator_update_requires_explicit_internal_allowance() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let (cred, _) = iam_sys
            .new_service_account(
                "svc-parent-user",
                None,
                NewServiceAccountOpts {
                    access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                    secret_key: "siteReplicatorSecretKeyForTest1234567890".to_string(),
                    allow_site_replicator_account: true,
                    ..Default::default()
                },
            )
            .await
            .expect("internal site replicator account should be created with explicit allowance");

        assert!(
            iam_sys
                .update_service_account(
                    &cred.access_key,
                    UpdateServiceAccountOpts {
                        session_policy: None,
                        secret_key: None,
                        name: None,
                        description: None,
                        expiration: None,
                        status: Some(STATUS_ENABLED.to_string()),
                        parent_user: None,
                        allow_site_replicator_account: false,
                    },
                )
                .await
                .is_err(),
            "ordinary update must not mutate the internal site replicator account"
        );

        iam_sys
            .update_service_account(
                &cred.access_key,
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: None,
                    status: Some(STATUS_ENABLED.to_string()),
                    parent_user: None,
                    allow_site_replicator_account: true,
                },
            )
            .await
            .expect("internal update should be allowed explicitly");

        assert_eq!(
            iam_sys
                .get_site_replicator_service_account_secret(&cred.access_key)
                .await
                .expect("internal secret should be readable for canonical account"),
            cred.secret_key
        );
    }

    /// A root-credential change can leave `site-replicator-0` bound to a parent that no
    /// longer exists, and the repair must rebind in place: deleting first would leave the
    /// site with no replication account at all if the recreate failed. The parent also lives
    /// in the session token, so both copies have to move together or authorization denies
    /// the account.
    #[tokio::test]
    async fn test_site_replicator_parent_rebind_updates_credential_and_claim() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let (cred, _) = iam_sys
            .new_service_account(
                "stale-parent-user",
                None,
                NewServiceAccountOpts {
                    access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_string(),
                    secret_key: "siteReplicatorSecretKeyForTest1234567890".to_string(),
                    allow_site_replicator_account: true,
                    ..Default::default()
                },
            )
            .await
            .expect("site replicator account should be created");

        iam_sys
            .update_service_account(
                &cred.access_key,
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: None,
                    status: None,
                    parent_user: Some("current-parent-user".to_string()),
                    allow_site_replicator_account: true,
                },
            )
            .await
            .expect("site replication repair may rebind the parent");

        let (identity, claims) = iam_sys
            .get_account_with_claims_allow_expired(&cred.access_key)
            .await
            .expect("rebound account should still be readable");
        assert_eq!(identity.credentials.parent_user, "current-parent-user");
        assert_eq!(
            claims.get("parent").and_then(Value::as_str),
            Some("current-parent-user"),
            "the token claim must follow the credential or authorization denies the account"
        );
        assert_eq!(
            iam_sys
                .get_site_replicator_service_account_secret(&cred.access_key)
                .await
                .expect("secret survives a rebind"),
            cred.secret_key,
            "peers keep using the same secret, so a rebind must not rotate it"
        );
    }

    /// The rebind is a site-replication repair primitive, not a general capability: letting
    /// any caller re-parent a service account would let it inherit another user's policies.
    #[tokio::test]
    async fn test_parent_rebind_is_rejected_for_ordinary_service_accounts() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let (cred, _) = iam_sys
            .new_service_account(
                "ordinary-parent",
                None,
                NewServiceAccountOpts {
                    access_key: "ordinary-service-account".to_string(),
                    secret_key: "ordinaryServiceAccountSecret1234567890".to_string(),
                    ..Default::default()
                },
            )
            .await
            .expect("ordinary service account should be created");

        for allow in [false, true] {
            assert!(
                iam_sys
                    .update_service_account(
                        &cred.access_key,
                        UpdateServiceAccountOpts {
                            session_policy: None,
                            secret_key: None,
                            name: None,
                            description: None,
                            expiration: None,
                            status: None,
                            parent_user: Some("victim-user".to_string()),
                            allow_site_replicator_account: allow,
                        },
                    )
                    .await
                    .is_err(),
                "re-parenting an ordinary service account must be rejected (allow={allow})"
            );
        }
    }

    #[tokio::test]
    async fn test_created_access_token_authorizes_with_parent_policy() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-fallback-test-parent";
        let groups = Some(vec!["testgroup".to_string()]);
        let (cred, _) = iam_sys
            .new_service_account(
                parent_user,
                groups.clone(),
                NewServiceAccountOpts {
                    access_key: "ACCESSTOKENTESTUSER".to_string(),
                    secret_key: "accessTokenTestSecret".to_string(),
                    ..Default::default()
                },
            )
            .await
            .expect("access token should be created");

        let stored = iam_sys
            .get_user(&cred.access_key)
            .await
            .expect("created access token should be cached");
        assert!(stored.credentials.is_service_account());
        assert_eq!(stored.credentials.parent_user, parent_user);

        let claims = stored
            .credentials
            .claims
            .as_ref()
            .expect("created access token should have decoded JWT claims");
        assert_eq!(claims.get("parent").and_then(Value::as_str), Some(parent_user));
        assert_eq!(
            claims.get(&iam_policy_claim_name_sa()).and_then(Value::as_str),
            Some(INHERITED_POLICY_TYPE)
        );

        let (is_service_account, resolved_parent) = iam_sys
            .is_service_account(&cred.access_key)
            .await
            .expect("created access token should be recognized as a service account");
        assert!(is_service_account);
        assert_eq!(resolved_parent, parent_user);

        let (redacted, policy) = iam_sys
            .get_service_account(&cred.access_key)
            .await
            .expect("created access token should be readable");
        assert_eq!(redacted.access_key, cred.access_key);
        assert_eq!(redacted.parent_user, parent_user);
        assert!(redacted.secret_key.is_empty());
        assert!(redacted.session_token.is_empty());
        assert!(policy.is_none());

        let args = Args {
            account: &cred.access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::ListBucketAction),
            bucket: "mybucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_auth(&args).await;
        assert!(
            matches!(prepared.mode, PreparedIamMode::ServiceAccount { .. }),
            "created access token must use service-account authorization path"
        );
        assert!(
            iam_sys.eval_prepared(&prepared, &args).await,
            "created access token should be allowed through the parent's group policy"
        );
    }

    /// GHSA-m77q-r63m-pj89 (STS JWTs signed with the shared root secret —
    /// intentionally UNFIXED). This test characterizes the STS credential
    /// lifecycle: a session token signed with the active token-signing key
    /// decodes and authorizes through the STS path. It pins that the SAME key
    /// both signs and verifies STS tokens.
    ///
    /// MUST UPDATE WHEN GHSA-m77q IS FIXED: the fix introduces a dedicated STS
    /// signing key distinct from the root secret. The narrower pin that captures
    /// the advisory's exact signature (signing key == root secret) is
    /// `test_ghsa_m77q_sts_session_token_signed_with_root_secret`; keep both in
    /// lockstep and flip them red -> green together.
    /// Advisory: <https://github.com/rustfs/rustfs/security/advisories/GHSA-m77q-r63m-pj89>
    #[tokio::test]
    async fn test_created_sts_credentials_authorize_with_session_token_claims() {
        ensure_test_global_credentials();

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-fallback-test-parent";
        let token_secret = crate::root_credentials::token_signing_key()
            .unwrap_or_else(|| unreachable!("global action credentials should be initialized"));
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String(parent_user.to_string()));
        claims.insert(
            "exp".to_string(),
            Value::Number(serde_json::Number::from(
                (OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp(),
            )),
        );

        let mut cred = get_new_credentials_with_metadata(&claims, &token_secret).expect("STS credentials should be created");
        cred.parent_user = parent_user.to_string();

        iam_sys
            .set_temp_user(&cred.access_key, &cred, None)
            .await
            .expect("STS credentials should be persisted in the temp-user cache");

        let stored = iam_sys
            .get_user(&cred.access_key)
            .await
            .expect("created STS credentials should be cached");
        assert!(stored.credentials.is_temp());
        assert!(!stored.credentials.is_service_account());
        assert_eq!(stored.credentials.parent_user, parent_user);

        let (is_temp, resolved_parent) = iam_sys
            .is_temp_user(&cred.access_key)
            .await
            .expect("created STS credentials should be recognized as temp");
        assert!(is_temp);
        assert_eq!(resolved_parent, parent_user);

        let listed = iam_sys
            .list_sts_accounts(parent_user)
            .await
            .expect("created STS credentials should be listable by parent");
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].access_key, cred.access_key);
        assert_eq!(listed[0].parent_user, parent_user);
        assert!(listed[0].secret_key.is_empty());
        assert!(listed[0].session_token.is_empty());

        let temp_accounts = iam_sys
            .list_temp_accounts(parent_user)
            .await
            .expect("created STS credentials should be listable as temp accounts");
        assert_eq!(temp_accounts.len(), 1);
        assert_eq!(temp_accounts[0].credentials.access_key, cred.access_key);
        assert_eq!(temp_accounts[0].credentials.parent_user, parent_user);
        assert!(temp_accounts[0].credentials.secret_key.is_empty());
        assert!(temp_accounts[0].credentials.session_token.is_empty());

        let (redacted, policy) = iam_sys
            .get_temporary_account(&cred.access_key)
            .await
            .expect("created STS credentials should be readable");
        assert_eq!(redacted.access_key, cred.access_key);
        assert_eq!(redacted.parent_user, parent_user);
        assert!(redacted.secret_key.is_empty());
        assert!(redacted.session_token.is_empty());
        assert!(policy.is_none());

        let decoded_claims = get_claims_from_token_with_secret(&cred.session_token, &token_secret)
            .expect("created STS session token should decode with the active signing key");
        assert_eq!(decoded_claims.get("parent").and_then(Value::as_str), Some(parent_user));

        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: &cred.access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::ListBucketAction),
            bucket: "mybucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &decoded_claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_auth(&args).await;
        assert!(
            matches!(prepared.mode, PreparedIamMode::Sts { .. }),
            "created STS credentials must use STS authorization path"
        );
        assert!(
            iam_sys.eval_prepared(&prepared, &args).await,
            "created STS credentials should inherit the parent user's group policy"
        );
    }

    /// GHSA-m77q-r63m-pj89 flow-level pin (STS session tokens are signed with the
    /// shared root secret — intentionally UNFIXED). Anyone holding the root secret
    /// can forge STS session tokens because RustFS reuses the root secret as the
    /// STS token-signing key. This test PINS that vulnerable-by-design behavior end
    /// to end: (1) the token-signing key IS the root secret, (2) an AssumeRole-style
    /// session token issued with that key decodes with the ROOT secret and NOT with
    /// any other secret, and (3) it authorizes through the STS path.
    ///
    /// MUST UPDATE WHEN GHSA-m77q IS FIXED: the fix introduces a dedicated STS
    /// signing key distinct from the root secret. That makes assertion (1) and the
    /// "root secret decodes the token" assertion fail (red). Whoever fixes m77q must
    /// replace this pin with a regression asserting the NEW behavior — the root
    /// secret can no longer decode STS session tokens — i.e. red -> green.
    /// Advisory: <https://github.com/rustfs/rustfs/security/advisories/GHSA-m77q-r63m-pj89>
    #[tokio::test]
    async fn test_ghsa_m77q_sts_session_token_signed_with_root_secret() {
        ensure_test_global_credentials();

        let root = crate::root_credentials::credentials().expect("global action (root) credentials should be initialized");
        assert!(!root.secret_key.is_empty(), "root secret must be present for the STS signing-key pin");

        // (1) m77q signature: the STS token-signing key IS the root secret. A fix
        // that introduces a dedicated STS key makes this fail -> update red->green.
        assert_eq!(
            crate::root_credentials::token_signing_key().as_deref(),
            Some(root.secret_key.as_str()),
            "GHSA-m77q pin: STS tokens are signed with the root secret. If this fails, \
             m77q may have been fixed (dedicated STS key) — update this test red->green."
        );

        // AssumeRole-style issuance: mint a session token with the active signing key.
        // Use the mock store's registered STS parent (group `testgroup` -> readwrite)
        // so authorization resolves through the STS path; the m77q pin is about the
        // signing key, not the parent identity.
        let parent_user = "sts-fallback-test-parent";
        let signing_key = crate::root_credentials::token_signing_key().expect("STS token-signing key should be present");
        let mut claims = HashMap::new();
        claims.insert("parent".to_string(), Value::String(parent_user.to_string()));
        claims.insert(
            "exp".to_string(),
            Value::Number(serde_json::Number::from(
                (OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp(),
            )),
        );
        let mut cred = get_new_credentials_with_metadata(&claims, &signing_key).expect("STS credentials should be created");
        cred.parent_user = parent_user.to_string();

        // (2) The session token decodes with the ROOT secret specifically — the crux
        // of m77q — and rejects any non-root secret (HMAC verification fails).
        let decoded = get_claims_from_token_with_secret(&cred.session_token, &root.secret_key)
            .expect("GHSA-m77q pin: STS session token must decode with the ROOT secret");
        assert_eq!(decoded.get("parent").and_then(Value::as_str), Some(parent_user));
        assert!(
            get_claims_from_token_with_secret(&cred.session_token, "not-the-root-secret").is_err(),
            "GHSA-m77q pin: STS session token must NOT decode with a non-root secret"
        );

        // (3) The root-secret-signed STS credentials authorize end to end.
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);
        iam_sys
            .set_temp_user(&cred.access_key, &cred, None)
            .await
            .expect("STS credentials should be persisted in the temp-user cache");

        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: &cred.access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::ListBucketAction),
            bucket: "mybucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &decoded,
            deny_only: false,
        };
        let prepared = iam_sys.prepare_auth(&args).await;
        assert!(
            matches!(prepared.mode, PreparedIamMode::Sts { .. }),
            "root-secret-signed STS credentials must use the STS authorization path"
        );
        assert!(
            iam_sys.eval_prepared(&prepared, &args).await,
            "root-secret-signed STS credentials should authorize through the parent group policy (m77q)"
        );
    }

    /// Regression test: temp credentials without groups in args still receive group-attached
    /// policies via the parent user (groups fallback). Without the fallback, policy_db_get
    /// would get None for groups and the user would have no group policies, so the action
    /// would be denied.
    #[tokio::test]
    async fn test_sts_groups_fallback_temp_creds_receive_parent_group_policies() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-fallback-test-parent";
        let claims = HashMap::new();
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: parent_user,
            groups: &groups,
            action: Action::S3Action(S3Action::ListBucketAction),
            bucket: "mybucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        let allowed = iam_sys.eval_prepared(&prepared, &args).await;
        assert!(
            allowed,
            "STS temp credentials with no groups in args should still be allowed via parent user's group policy (readwrite)"
        );
    }

    #[tokio::test]
    async fn test_sts_claim_policy_resolves_custom_canned_policy() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-empty-parent-policy-test";
        let sts_access_key = "sts-custom-claim-policy-test-user";
        let sts_user = UserIdentity::from(Credentials {
            access_key: sts_access_key.to_string(),
            secret_key: "longenoughsecret".to_string(),
            session_token: "sts-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            parent_user: parent_user.to_string(),
            ..Default::default()
        });
        iam_sys
            .store
            .cache
            .add_or_update_sts_account(sts_access_key, &sts_user, OffsetDateTime::now_utc());

        let mut claims = HashMap::new();
        claims.insert(POLICYNAME.to_string(), Value::String(CUSTOM_STS_CLAIM_POLICY.to_string()));
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: sts_access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: CUSTOM_STS_CLAIM_BUCKET,
            conditions: &HashMap::new(),
            is_owner: false,
            object: "allowed/object.txt",
            claims: &claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Sts { .. }));
        assert!(
            iam_sys.eval_prepared(&prepared, &args).await,
            "STS temp credentials should resolve custom canned policy names carried in JWT policy claims"
        );
    }

    #[tokio::test]
    async fn delegated_service_account_requires_both_actions_in_one_policy_revision() {
        use rustfs_policy::policy::SVC_TARGET_USER;

        ensure_test_global_credentials();
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let mut store = StsTestMockStore::new(true);
        store.policy_load_barrier = Some(barrier.clone());
        let cache = temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], IamCache::new(store.clone()))
            .await
            .expect("initialize IAM");
        let iam = IamSys::new(cache);
        let operator = "backup-operator";
        let target = "backup-user";
        for name in [operator, target] {
            iam.create_user(
                name,
                &AddOrUpdateUserReq {
                    secret_key: "testSecret123".into(),
                    status: rustfs_madmin::AccountStatus::Enabled,
                    policy: None,
                },
            )
            .await
            .expect("create local user");
        }
        let caller = iam.get_user(operator).await.expect("operator exists").credentials;
        let set_grant = |action: &str| {
            let policy = serde_json::json!({"Version": "2012-10-17", "Statement": [{"Effect": "Allow", "Action": action}]});
            let policy = Policy::parse_config(policy.to_string().as_bytes()).expect("parse administrator policy");
            iam.store
                .cache
                .add_or_update_policy_doc("operator-grant", &PolicyDoc::new(policy), OffsetDateTime::now_utc());
        };
        set_grant("admin:CreateServiceAccount");
        iam.store.cache.add_or_update_user_policy(
            operator,
            &MappedPolicy::new("operator-grant,uncached-policy"),
            OffsetDateTime::now_utc(),
        );
        let conditions = HashMap::from([(SVC_TARGET_USER.to_owned(), vec![target.to_owned()])]);
        let create = iam.new_service_account_for_user(target, NewServiceAccountOpts::default(), &caller, &conditions, false);
        let replace = async {
            barrier.wait().await;
            set_grant("admin:CreateServiceAccountForUser");
            barrier.wait().await;
        };
        let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async { tokio::join!(create, replace) })
            .await
            .expect("finish lookup and concurrent policy replacement");
        assert!(matches!(result, Err(Error::IAMActionNotAllowed)));
        assert_eq!(store.saved_service_account_count(), 0);
    }

    #[tokio::test]
    async fn delegated_service_account_distinguishes_missing_target_from_storage_failure() {
        use rustfs_policy::policy::SVC_TARGET_USER;

        ensure_test_global_credentials();
        let store = StsTestMockStore::new(true);
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("initialize IAM"));
        let caller = crate::root_credentials::credentials().expect("root credentials");
        for target in ["missing-target", "load-failure-user"] {
            let conditions = HashMap::from([(SVC_TARGET_USER.to_owned(), vec![target.to_owned()])]);
            let error = iam
                .new_service_account_for_user(target, NewServiceAccountOpts::default(), &caller, &conditions, true)
                .await
                .expect_err("cannot publish without a target");
            match target {
                "missing-target" => assert!(matches!(error, Error::NoSuchUser(name) if name == target)),
                _ => assert!(matches!(error, Error::Io(_))),
            }
        }
        assert_eq!(store.saved_service_account_count(), 0);
    }

    #[tokio::test]
    async fn delegated_service_account_uses_local_target_permissions_and_requires_live_oidc_session() {
        use rustfs_policy::policy::{
            SVC_TARGET_USER,
            action::{Action, AdminAction, S3Action},
        };

        ensure_test_global_credentials();
        // This fixture seeds a policy mapping in memory. Its mock reload only
        // persists identities and would replace the mapping with its seed data.
        let cache =
            temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], IamCache::new(StsTestMockStore::new(true)))
                .await
                .expect("initialize IAM");
        let iam = IamSys::new(cache);
        let target = "backup-user";
        iam.create_user(
            target,
            &AddOrUpdateUserReq {
                secret_key: "backupUserSecret123".into(),
                status: rustfs_madmin::AccountStatus::Enabled,
                policy: None,
            },
        )
        .await
        .expect("create backup user");
        iam.store
            .cache
            .add_or_update_user_policy(target, &MappedPolicy::new("readonly"), OffsetDateTime::now_utc());

        let mut caller = rotation_test_session("oidc-admin-parent", "oidc-console-session");
        caller.claims = Some(HashMap::from([
            ("iss".into(), Value::from("rustfs-oidc")),
            ("oidc_provider".into(), Value::from("default")),
            ("sub".into(), Value::from("operator")),
            ("parent".into(), Value::from(caller.parent_user.clone())),
            (OIDC_VIRTUAL_PARENT_CLAIM.into(), Value::from(caller.parent_user.clone())),
            (POLICYNAME.into(), Value::from("consoleAdmin")),
            ("exp".into(), Value::from(caller.expiration.expect("session expiration").unix_timestamp())),
        ]));
        caller.session_token = rustfs_policy::auth::jwt_sign(
            caller.claims_or_empty(),
            &crate::root_credentials::token_signing_key().expect("fixture signing key"),
        )
        .expect("sign OIDC session");
        iam.set_temp_user(&caller.access_key, &caller, None)
            .await
            .expect("publish OIDC session");
        let conditions = HashMap::from([(SVC_TARGET_USER.to_owned(), vec![target.to_owned()])]);
        let (created, _, replicated_claims) = iam
            .new_service_account_for_user(target, NewServiceAccountOpts::default(), &caller, &conditions, false)
            .await
            .expect("delegate to local user");
        assert_eq!(created.parent_user, target);
        assert!(replicated_claims.is_empty());
        let key = iam
            .get_user(&created.access_key)
            .await
            .expect("published service account")
            .credentials;
        assert!(!is_rustfs_oidc_claims(key.claims_or_empty()));
        let mut args = Args {
            account: &key.access_key,
            groups: &key.groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "backups",
            object: "archive",
            conditions: &HashMap::new(),
            claims: key.claims_or_empty(),
            is_owner: false,
            deny_only: false,
        };
        assert!(iam.is_allowed(&args).await);
        args.action = Action::S3Action(S3Action::PutObjectAction);
        assert!(!iam.is_allowed(&args).await);
        args.action = Action::AdminAction(AdminAction::CreateServiceAccountForUserAdminAction);
        assert!(!iam.is_allowed(&args).await);

        iam.store
            .delete_user(&caller.access_key, UserType::Sts)
            .await
            .expect("revoke session");
        let pending = IamSys::<StsTestMockStore>::service_account_credentials(target, None, NewServiceAccountOpts::default())
            .expect("prepare credential");
        assert!(matches!(
            iam.store.add_delegated_service_account(&pending, &caller).await,
            Err(Error::IAMActionNotAllowed)
        ));
        assert!(iam.store.get_user(&pending.access_key).await.is_none());
    }

    #[tokio::test]
    async fn oidc_service_account_uses_verified_policy_and_persisted_boundary() {
        ensure_test_global_credentials();
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(true)).await.unwrap());
        let parent_user = "TwyekekG2eMes0qk9Tgh7KXEitwGi1z2W1f2KccrXGA";
        let mut oidc_claims = HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("default".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("parent".to_string(), Value::String(parent_user.to_string())),
            (OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String(parent_user.to_string())),
            (POLICYNAME.to_string(), Value::String("readwrite".to_string())),
        ]);
        oidc_claims.insert(
            SESSION_POLICY_NAME.to_string(),
            Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(CUSTOM_STS_CLAIM_POLICY_JSON.as_bytes())),
        );
        oidc_claims.insert("exp".to_string(), Value::Number(123456.into()));
        let caller = Credentials {
            access_key: "OIDCTEMPORARYCALLER1".to_string(),
            secret_key: "oidcTemporaryCallerSecret123".to_string(),
            session_token: "signed-session-token".to_string(),
            parent_user: parent_user.to_string(),
            claims: Some(oidc_claims),
            ..Default::default()
        };

        let (credential, _, replication_claims) = iam_sys
            .new_service_account_from_caller(
                parent_user,
                None,
                NewServiceAccountOpts {
                    access_key: "OIDCSERVICEACCOUNT01".to_string(),
                    secret_key: "oidcServiceAccountSecret123".to_string(),
                    ..Default::default()
                },
                &caller,
            )
            .await
            .expect("OIDC service account should be created");
        assert_eq!(replication_claims.get(VERIFIED_FEDERATED_POLICY_CLAIM), Some(&Value::Bool(true)));
        assert_eq!(
            replication_claims.get(OIDC_VIRTUAL_PARENT_CLAIM),
            Some(&Value::String(parent_user.to_string()))
        );
        assert!(replication_claims.contains_key(FEDERATED_POLICY_BOUNDARY_CLAIM));
        assert!(!replication_claims.contains_key("exp"));
        let claims = iam_sys
            .get_claims_for_svc_acc(&credential.access_key)
            .await
            .expect("stored service-account claims should decode");
        let groups = None;
        let conditions = HashMap::new();

        for (action, allowed) in [(S3Action::GetObjectAction, true), (S3Action::PutObjectAction, false)] {
            let args = Args {
                account: &credential.access_key,
                groups: &groups,
                action: Action::S3Action(action),
                bucket: CUSTOM_STS_CLAIM_BUCKET,
                conditions: &conditions,
                is_owner: false,
                object: "allowed/object.txt",
                claims: &claims,
                deny_only: false,
            };
            assert_eq!(
                iam_sys.is_allowed(&args).await,
                allowed,
                "service-account permissions must be the OIDC policy intersected with its session boundary"
            );
        }

        iam_sys.store.cache.delete_policy_doc("readwrite", OffsetDateTime::now_utc());
        let args = Args {
            account: &credential.access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: CUSTOM_STS_CLAIM_BUCKET,
            conditions: &conditions,
            is_owner: false,
            object: "allowed/object.txt",
            claims: &claims,
            deny_only: false,
        };
        assert!(
            !iam_sys.is_allowed(&args).await,
            "OIDC service accounts must resolve current policy documents instead of retaining a policy snapshot"
        );
    }

    /// Build a live, session-policy-bounded STS caller parented to root and
    /// register it in `iam_sys` so `new_service_account_from_caller` executes
    /// the full live-caller validation path.
    async fn register_session_policy_bounded_root_caller(
        iam_sys: &IamSys<StsTestMockStore>,
        access_key: &str,
        claims: HashMap<String, Value>,
    ) -> Credentials {
        let root = crate::root_credentials::credentials().expect("global action (root) credentials should be initialized");
        let expiration = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let caller = Credentials {
            access_key: access_key.to_string(),
            secret_key: "boundedSessionCallerSecret123".to_string(),
            session_token: "signed-session-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            expiration: Some(expiration),
            parent_user: root.access_key,
            claims: Some(claims),
            ..Default::default()
        };
        iam_sys
            .set_temp_user(&caller.access_key, &caller, None)
            .await
            .expect("register bounded STS caller");
        caller
    }

    #[tokio::test]
    async fn session_policy_bounded_caller_passes_its_policy_to_service_account() {
        ensure_test_global_credentials();
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(true)).await.expect("initialize IAM"));
        let root = crate::root_credentials::credentials().expect("root credentials");
        let encoded_policy = base64_simd::URL_SAFE_NO_PAD.encode_to_string(CUSTOM_STS_CLAIM_POLICY_JSON.as_bytes());
        let exp = (OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp();

        let cases = [
            (
                "BOUNDEDSESSIONCALLER1",
                "BOUNDEDSERVICEACCOUNT1",
                HashMap::from([
                    ("parent".to_string(), Value::String(root.access_key.clone())),
                    (SESSION_POLICY_NAME.to_string(), Value::String(encoded_policy)),
                    (
                        SESSION_POLICY_NAME_EXTRACTED.to_string(),
                        Value::String(CUSTOM_STS_CLAIM_POLICY_JSON.to_string()),
                    ),
                    ("exp".to_string(), Value::Number(exp.into())),
                ]),
            ),
            (
                "BOUNDEDEXTRACTEDCALLER1",
                "BOUNDEDSERVICEACCOUNT1B",
                HashMap::from([
                    ("parent".to_string(), Value::String(root.access_key.clone())),
                    (
                        SESSION_POLICY_NAME_EXTRACTED.to_string(),
                        Value::String(CUSTOM_STS_CLAIM_POLICY_JSON.to_string()),
                    ),
                    ("exp".to_string(), Value::Number(exp.into())),
                ]),
            ),
        ];

        for (caller_ak, svc_ak, caller_claims) in cases {
            let caller = register_session_policy_bounded_root_caller(&iam_sys, caller_ak, caller_claims).await;
            let parent_user = caller.parent_user.clone();

            let (credential, _, replication_claims) = iam_sys
                .new_service_account_from_caller(
                    &parent_user,
                    None,
                    NewServiceAccountOpts {
                        access_key: svc_ak.to_string(),
                        secret_key: "boundedServiceAccountSecret123".to_string(),
                        ..Default::default()
                    },
                    &caller,
                )
                .await
                .expect("service account without a request policy should be created");
            assert!(
                claims_have_session_policy(&replication_claims),
                "replication claims must retain the creator's session policy for {svc_ak}"
            );
            let claims = iam_sys
                .get_claims_for_svc_acc(&credential.access_key)
                .await
                .expect("stored service-account claims should decode");
            assert_eq!(
                claims.get(&iam_policy_claim_name_sa()),
                Some(&Value::String(EMBEDDED_POLICY_TYPE.to_string())),
                "creator's session policy must be embedded rather than inherited for {svc_ak}"
            );
            assert!(
                claims.contains_key(SESSION_POLICY_NAME),
                "stored service account must carry encoded sessionPolicy for {svc_ak}"
            );
            let groups = None;
            let conditions = HashMap::new();

            for (action, allowed) in [(S3Action::GetObjectAction, true), (S3Action::PutObjectAction, false)] {
                let args = Args {
                    account: &credential.access_key,
                    groups: &groups,
                    action: Action::S3Action(action),
                    bucket: CUSTOM_STS_CLAIM_BUCKET,
                    conditions: &conditions,
                    is_owner: false,
                    object: "allowed/object.txt",
                    claims: &claims,
                    deny_only: false,
                };
                assert_eq!(
                    iam_sys.is_allowed(&args).await,
                    allowed,
                    "service account created by bounded caller {caller_ak} must stay within its session policy"
                );
            }
        }
    }

    #[tokio::test]
    async fn session_policy_bounded_caller_cannot_choose_service_account_policy() {
        ensure_test_global_credentials();
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(true)).await.expect("initialize IAM"));
        let root = crate::root_credentials::credentials().expect("root credentials");
        let encoded_policy = base64_simd::URL_SAFE_NO_PAD.encode_to_string(CUSTOM_STS_CLAIM_POLICY_JSON.as_bytes());
        let exp = (OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp();
        let wider_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("wider policy should parse");

        let cases = [
            (
                "BOUNDEDSESSIONCALLER2",
                "BOUNDEDSERVICEACCOUNT2A",
                HashMap::from([
                    ("parent".to_string(), Value::String(root.access_key.clone())),
                    (SESSION_POLICY_NAME.to_string(), Value::String(encoded_policy.clone())),
                    ("exp".to_string(), Value::Number(exp.into())),
                ]),
                Some(wider_policy.clone()),
            ),
            (
                "BOUNDEDEXTRACTEDCALLER2",
                "BOUNDEDSERVICEACCOUNT2B",
                HashMap::from([
                    ("parent".to_string(), Value::String(root.access_key.clone())),
                    (
                        SESSION_POLICY_NAME_EXTRACTED.to_string(),
                        Value::String(CUSTOM_STS_CLAIM_POLICY_JSON.to_string()),
                    ),
                    ("exp".to_string(), Value::Number(exp.into())),
                ]),
                Some(wider_policy.clone()),
            ),
            (
                "BOUNDEDFEDERATEDCALLER2",
                "BOUNDEDSERVICEACCOUNT2C",
                HashMap::from([
                    ("parent".to_string(), Value::String(root.access_key.clone())),
                    (FEDERATED_POLICY_BOUNDARY_CLAIM.to_string(), Value::String(encoded_policy)),
                    ("exp".to_string(), Value::Number(exp.into())),
                ]),
                None,
            ),
        ];

        for (caller_ak, svc_ak, caller_claims, request_policy) in cases {
            let caller = register_session_policy_bounded_root_caller(&iam_sys, caller_ak, caller_claims).await;
            let parent_user = caller.parent_user.clone();

            let err = iam_sys
                .new_service_account_from_caller(
                    &parent_user,
                    None,
                    NewServiceAccountOpts {
                        access_key: svc_ak.to_string(),
                        secret_key: "boundedServiceAccountSecret123".to_string(),
                        session_policy: request_policy,
                        ..Default::default()
                    },
                    &caller,
                )
                .await
                .expect_err("a bounded caller must not bypass or replace its policy boundary");
            assert!(matches!(err, IamError::IAMActionNotAllowed), "for {caller_ak}: {err}");
            assert!(iam_sys.get_claims_for_svc_acc(svc_ak).await.is_err());
        }
    }

    #[test]
    fn service_account_credentials_rejects_malformed_creator_session_policy_claims() {
        ensure_test_global_credentials();
        for bad_claims in [
            HashMap::from([(SESSION_POLICY_NAME.to_string(), Value::Bool(true))]),
            HashMap::from([(SESSION_POLICY_NAME.to_string(), Value::String("not-valid-base64!!!".to_string()))]),
            HashMap::from([(SESSION_POLICY_NAME_EXTRACTED.to_string(), Value::Number(42.into()))]),
            HashMap::from([(SESSION_POLICY_NAME_EXTRACTED.to_string(), Value::String("{}".to_string()))]),
        ] {
            let result = IamSys::<StsTestMockStore>::service_account_credentials(
                "alice",
                None,
                NewServiceAccountOpts {
                    access_key: "MALFORMEDCREATORSA1".to_string(),
                    secret_key: "malformedCreatorSecret123".to_string(),
                    claims: Some(bad_claims),
                    ..Default::default()
                },
            );
            assert!(result.is_err(), "malformed creator sessionPolicy claims must fail closed");
        }
    }

    #[test]
    fn claims_have_policy_boundary_recognizes_session_and_federated_boundary_claims() {
        let empty = HashMap::new();
        assert!(!claims_have_session_policy(&empty));
        assert!(!claims_have_policy_boundary(&empty));

        let with_encoded = HashMap::from([(SESSION_POLICY_NAME.to_string(), Value::String("e30".to_string()))]);
        assert!(claims_have_session_policy(&with_encoded));
        assert!(claims_have_policy_boundary(&with_encoded));

        let with_extracted = HashMap::from([(SESSION_POLICY_NAME_EXTRACTED.to_string(), Value::String("{}".to_string()))]);
        assert!(claims_have_session_policy(&with_extracted));
        assert!(claims_have_policy_boundary(&with_extracted));

        let with_federated_boundary =
            HashMap::from([(FEDERATED_POLICY_BOUNDARY_CLAIM.to_string(), Value::String("e30".to_string()))]);
        assert!(!claims_have_session_policy(&with_federated_boundary));
        assert!(claims_have_policy_boundary(&with_federated_boundary));
    }

    #[tokio::test]
    async fn oidc_group_policy_applies_to_sts_and_service_account() {
        ensure_test_global_credentials();
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(false)).await.unwrap());
        let parent_user = "openid=group-policy-parent";
        let groups = Some(vec!["testgroup".to_string()]);
        let claims = HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("default".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("parent".to_string(), Value::String(parent_user.to_string())),
            (OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String(parent_user.to_string())),
            (POLICYNAME.to_string(), Value::String("readwrite,readonly".to_string())),
            (OIDC_EXPLICIT_POLICIES_CLAIM.to_string(), serde_json::json!(["readonly"])),
            ("groups".to_string(), serde_json::json!(["testgroup"])),
            (
                "exp".to_string(),
                serde_json::json!((OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp()),
            ),
        ]);
        let root = crate::root_credentials::credentials().expect("test root");
        let mut session = get_new_credentials_with_metadata(&claims, &root.secret_key).expect("issue OIDC STS session");
        session.parent_user = parent_user.to_owned();
        session.groups = groups.clone();
        session.claims = Some(claims.clone());
        iam_sys.store.cache.add_or_update_sts_account(
            &session.access_key,
            &UserIdentity::new(session.clone()),
            OffsetDateTime::now_utc(),
        );
        let conditions = HashMap::new();
        let sts_args = Args {
            account: &session.access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: "bucket",
            conditions: &conditions,
            is_owner: false,
            object: "object.txt",
            claims: &claims,
            deny_only: false,
        };
        let prepared = iam_sys.prepare_sts_auth(&sts_args, parent_user).await;
        assert!(
            iam_sys.eval_prepared(&prepared, &sts_args).await,
            "OIDC STS must include policies mapped from verified groups"
        );

        let (service_account, _, replication_claims) = iam_sys
            .new_service_account_from_caller(
                parent_user,
                groups.clone(),
                NewServiceAccountOpts {
                    access_key: "OIDCGROUPSERVICE01".to_string(),
                    secret_key: "oidcGroupServiceSecret123".to_string(),
                    ..Default::default()
                },
                &session,
            )
            .await
            .expect("group-authorized OIDC caller should create a service account");
        assert_eq!(replication_claims.get(VERIFIED_FEDERATED_POLICY_CLAIM), Some(&Value::Bool(true)));
        assert_eq!(
            replication_claims.get(OIDC_EXPLICIT_POLICIES_CLAIM),
            claims.get(OIDC_EXPLICIT_POLICIES_CLAIM)
        );

        let service_claims = iam_sys
            .get_claims_for_svc_acc(&service_account.access_key)
            .await
            .expect("service-account claims");
        let service_args = Args {
            account: &service_account.access_key,
            groups: &groups,
            claims: &service_claims,
            ..sts_args
        };
        assert!(
            iam_sys.is_allowed(&service_args).await,
            "OIDC service account must resolve the policy names selected at STS issuance"
        );

        let now = OffsetDateTime::now_utc();
        let deny_read = Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/*"}]}"#).expect("parse Deny");
        let allow_read = serde_json::from_value(serde_json::json!({
            "Version": "2012-10-17",
            "Statement": [{"Effect":"Allow", "Principal":"*", "Action":"s3:GetObject", "Resource":"arn:aws:s3:::bucket/*"}]
        }))
        .expect("bucket read grant");
        iam_sys
            .store
            .cache
            .add_or_update_policy_doc("deny-read", &PolicyDoc::new(deny_read), now);
        for (mapping, enabled, read, write) in [
            ("", true, true, false),
            ("readwrite", false, true, false),
            ("readwrite,deny-read", true, false, true),
            ("readwrite,missing-deny", true, false, false),
        ] {
            if mapping.is_empty() {
                iam_sys.store.cache.delete_group_policy("testgroup", now);
            } else {
                iam_sys
                    .store
                    .cache
                    .add_or_update_group_policy("testgroup", &MappedPolicy::new(mapping), now);
            }
            let mut group = GroupInfo::new(Vec::new());
            if !enabled {
                group.status = STATUS_DISABLED.to_owned();
            }
            iam_sys.store.cache.add_or_update_group("testgroup", &group, now);
            for (action, expected) in [(S3Action::GetObjectAction, read), (S3Action::PutObjectAction, write)] {
                let sts = Args {
                    action: Action::S3Action(action),
                    ..sts_args.clone()
                };
                let service = Args {
                    action: sts.action,
                    ..service_args.clone()
                };
                let prepared = iam_sys.prepare_sts_auth(&sts, parent_user).await;
                assert_eq!(
                    iam_sys.eval_prepared(&prepared, &sts).await,
                    expected,
                    "STS: {mapping}, enabled={enabled}"
                );
                assert_eq!(
                    iam_sys.is_allowed(&service).await,
                    expected,
                    "service account: {mapping}, enabled={enabled}"
                );
                for request in [&sts, &service] {
                    let prepared = iam_sys.prepare_resource_policy_auth_for_args(request).await;
                    if mapping == "readwrite,missing-deny" {
                        assert!(prepared.is_err(), "unresolved group policies must fail closed");
                        continue;
                    }
                    let prepared = prepared.expect("prepare account info authorization");
                    let grant = (action == S3Action::GetObjectAction).then_some(&allow_read);
                    assert_eq!(
                        iam_sys
                            .is_allowed_with_prepared_resource_policy(&prepared, request, grant)
                            .await
                            .unwrap(),
                        expected,
                        "resource policy: {mapping}, enabled={enabled}"
                    );
                    assert_eq!(
                        iam_sys
                            .is_allowed_potential_with_prepared_resource_policy(&prepared, request, grant)
                            .await
                            .unwrap(),
                        expected,
                        "potential: {mapping}, enabled={enabled}"
                    );
                }
                if mapping == "readwrite,deny-read" && action == S3Action::GetObjectAction {
                    let child = iam_sys.prepare_service_account_auth(&service, parent_user).await;
                    for (prepared, args) in [(&prepared, &sts), (&child, &service)] {
                        assert!(
                            matches!(iam_sys.try_eval_prepared(prepared, args).await, Err(Error::IAMActionNotAllowed)),
                            "a newly mapped Deny must stop bucket policy fallback"
                        );
                    }
                }
            }
        }
        iam_sys.store.cache.delete_group_policy("testgroup", now);
        for (source, account) in [(&claims, sts_args.account), (&service_claims, service_args.account)] {
            let mut legacy = source.clone();
            legacy.remove(OIDC_EXPLICIT_POLICIES_CLAIM);
            let args = Args {
                claims: &legacy,
                account,
                deny_only: true,
                ..sts_args.clone()
            };
            let prepared = if account == sts_args.account {
                iam_sys.prepare_sts_auth(&args, parent_user).await
            } else {
                iam_sys.prepare_service_account_auth(&args, parent_user).await
            };
            assert!(
                !iam_sys.eval_prepared(&prepared, &args).await,
                "ambiguous legacy grouped credentials must be reissued"
            );
            assert!(iam_sys.prepare_resource_policy_auth_for_args(&args).await.is_err());
        }
    }

    #[tokio::test]
    async fn verified_oidc_policy_names_do_not_drift_after_group_mapping_changes() {
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(false)).await.unwrap());
        let deny_delete = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:DeleteObject"],"Resource":["arn:aws:s3:::bucket/*"]}]}"#,
        )
        .expect("parse deny policy");
        let now = OffsetDateTime::now_utc();
        iam_sys
            .store
            .cache
            .add_or_update_policy_doc("deny-delete", &PolicyDoc::new(deny_delete), now);
        iam_sys
            .store
            .cache
            .add_or_update_group_policy("testgroup", &MappedPolicy::new("writeonly"), now);

        let parent_user = "openid=group-deny-parent";
        let claims = HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("default".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("parent".to_string(), Value::String(parent_user.to_string())),
            (OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String(parent_user.to_string())),
            (POLICYNAME.to_string(), Value::String("readonly,deny-delete".to_string())),
            (OIDC_EXPLICIT_POLICIES_CLAIM.to_string(), serde_json::json!(["readonly", "deny-delete"])),
            ("groups".to_string(), serde_json::json!(["testgroup"])),
        ]);
        let groups = Some(vec!["testgroup".to_string()]);
        let conditions = HashMap::new();

        for (action, allowed) in [
            (S3Action::GetObjectAction, true),
            (S3Action::PutObjectAction, false),
            (S3Action::DeleteObjectAction, false),
        ] {
            let args = Args {
                account: "OIDCGROUPCALLER02",
                groups: &groups,
                action: Action::S3Action(action),
                bucket: "bucket",
                conditions: &conditions,
                is_owner: false,
                object: "object.txt",
                claims: &claims,
                deny_only: false,
            };
            let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
            assert_eq!(
                iam_sys.eval_prepared(&prepared, &args).await,
                allowed,
                "verified OIDC sessions must retain the policy names selected at issuance"
            );
        }
    }

    #[tokio::test]
    async fn active_legacy_oidc_session_can_create_service_account_after_upgrade() {
        ensure_test_global_credentials();
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(true)).await.unwrap());
        let parent_user = "legacy-oidc-user";
        let legacy_claims = HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("default".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("parent".to_string(), Value::String(parent_user.to_string())),
            (POLICYNAME.to_string(), Value::String("readwrite".to_string())),
        ]);
        let caller = Credentials {
            access_key: "LEGACYOIDCCALLER01".to_string(),
            parent_user: parent_user.to_string(),
            claims: Some(legacy_claims),
            ..Default::default()
        };

        let (service_account, _, replication_claims) = iam_sys
            .new_service_account_from_caller(
                parent_user,
                None,
                NewServiceAccountOpts {
                    access_key: "LEGACYOIDCSERVICE01".to_string(),
                    secret_key: "legacyOidcServiceSecret123".to_string(),
                    ..Default::default()
                },
                &caller,
            )
            .await
            .expect("active pre-upgrade OIDC session should remain usable");
        assert!(!replication_claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM));
        assert_eq!(replication_claims.get(POLICYNAME), Some(&Value::String("readwrite".to_string())));

        let claims = iam_sys
            .get_claims_for_svc_acc(&service_account.access_key)
            .await
            .expect("legacy-derived service-account claims");
        let groups = None;
        let args = Args {
            account: &service_account.access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "object.txt",
            claims: &claims,
            deny_only: false,
        };
        assert!(iam_sys.is_allowed(&args).await);
    }

    #[tokio::test]
    async fn non_owner_import_cannot_preserve_verified_federated_policy() {
        ensure_test_global_credentials();

        let iam_sys = test_iam_sys().await;
        let parent_user = "sts-fallback-test-parent";
        iam_sys
            .store
            .cache
            .add_or_update_user_policy(parent_user, &MappedPolicy::new("readwrite"), OffsetDateTime::now_utc());
        let mut claims = HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("default".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("parent".to_string(), Value::String(parent_user.to_string())),
            (OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String(parent_user.to_string())),
            (POLICYNAME.to_string(), Value::String("readwrite".to_string())),
            (VERIFIED_FEDERATED_POLICY_CLAIM.to_string(), Value::Bool(true)),
            (
                FEDERATED_POLICY_BOUNDARY_CLAIM.to_string(),
                Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(CUSTOM_STS_CLAIM_POLICY_JSON.as_bytes())),
            ),
        ]);

        remove_verified_federated_policy(&mut claims);
        let (credential, _) = iam_sys
            .new_service_account(
                parent_user,
                None,
                NewServiceAccountOpts {
                    access_key: "IMPORTEDOIDCSERVICE1".to_string(),
                    secret_key: "importedOidcServiceSecret123".to_string(),
                    claims: Some(claims),
                    ..Default::default()
                },
            )
            .await
            .expect("sanitized service account should be persisted");
        let stored_claims = iam_sys
            .get_claims_for_svc_acc(&credential.access_key)
            .await
            .expect("stored service-account claims should decode");
        assert!(!stored_claims.contains_key(VERIFIED_FEDERATED_POLICY_CLAIM));
        assert!(!stored_claims.contains_key(FEDERATED_POLICY_BOUNDARY_CLAIM));
        assert!(!stored_claims.contains_key(OIDC_VIRTUAL_PARENT_CLAIM));

        let args = Args {
            account: &credential.access_key,
            groups: &None,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: CUSTOM_STS_CLAIM_BUCKET,
            conditions: &HashMap::new(),
            is_owner: false,
            object: "allowed/object.txt",
            claims: &stored_claims,
            deny_only: false,
        };
        assert!(!iam_sys.is_allowed(&args).await);
    }

    #[tokio::test]
    async fn oidc_service_account_rejects_mismatched_virtual_parent() {
        ensure_test_global_credentials();
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(true)).await.unwrap());
        let caller = Credentials {
            access_key: "OIDCTEMPORARYCALLER2".to_string(),
            parent_user: "openid=parent-b".to_string(),
            claims: Some(HashMap::from([
                ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
                ("oidc_provider".to_string(), Value::String("default".to_string())),
                ("sub".to_string(), Value::String("subject-123".to_string())),
                ("parent".to_string(), Value::String("openid=parent-b".to_string())),
                (OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String("openid=parent-a".to_string())),
                (POLICYNAME.to_string(), Value::String("readwrite".to_string())),
            ])),
            ..Default::default()
        };

        let result = iam_sys
            .new_service_account_from_caller(
                "openid=parent-b",
                None,
                NewServiceAccountOpts {
                    access_key: "OIDCSERVICEACCOUNT02".to_string(),
                    secret_key: "oidcServiceAccountSecret234".to_string(),
                    ..Default::default()
                },
                &caller,
            )
            .await;

        assert!(matches!(result, Err(IamError::IAMActionNotAllowed)));
    }

    #[tokio::test]
    async fn verified_oidc_sts_missing_policy_fails_closed_for_deny_only_checks() {
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(true)).await.unwrap());
        let parent_user = "openid=verified-parent";
        let claims = HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("default".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("parent".to_string(), Value::String(parent_user.to_string())),
            (OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String(parent_user.to_string())),
            (POLICYNAME.to_string(), Value::String("readwrite,missing-policy".to_string())),
        ]);
        let groups = None;
        let args = Args {
            account: "OIDCTEMPORARYCALLER3",
            groups: &groups,
            action: Action::AdminAction(AdminAction::ListServiceAccountsAdminAction),
            bucket: "",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: true,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;

        assert!(matches!(prepared.mode, PreparedIamMode::TerminalDeny));
        assert!(!iam_sys.eval_prepared(&prepared, &args).await);
    }

    #[tokio::test]
    async fn regular_deny_only_rejects_unresolved_mapped_policy() {
        let iam_sys = test_iam_sys().await;
        let user = "regular-unresolved-policy";
        let identity = UserIdentity::from(Credentials {
            access_key: user.to_string(),
            secret_key: "longenoughsecret".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        iam_sys.store.cache.with_write_lock(|cache| {
            let now = OffsetDateTime::now_utc();
            cache.add_or_update_user(user, &identity, now);
            cache.add_or_update_user_policy(user, &MappedPolicy::new("readwrite,missing-policy"), now);
        });

        let groups = None;
        let claims = HashMap::new();
        let conditions = HashMap::new();
        let args = Args {
            account: user,
            groups: &groups,
            action: Action::StsAction(StsAction::AssumeRoleAction),
            bucket: "",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: true,
        };

        let prepared = iam_sys.prepare_regular_auth(&args).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Deny));
        assert!(
            !iam_sys.eval_prepared(&prepared, &args).await,
            "deny-only evaluation must fail closed when a mapped policy document is unresolved"
        );
    }

    #[tokio::test]
    async fn regular_full_evaluation_keeps_resolved_part_of_partial_mapping() {
        let iam_sys = test_iam_sys().await;
        let user = "regular-partial-policy";
        let identity = UserIdentity::from(Credentials {
            access_key: user.to_string(),
            secret_key: "longenoughsecret".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        iam_sys.store.cache.with_write_lock(|cache| {
            let now = OffsetDateTime::now_utc();
            cache.add_or_update_user(user, &identity, now);
            cache.add_or_update_user_policy(user, &MappedPolicy::new("readwrite,missing-policy"), now);
        });

        let groups = None;
        let claims = HashMap::new();
        let conditions = HashMap::new();
        let args = Args {
            account: user,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &conditions,
            is_owner: false,
            object: "object",
            claims: &claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_regular_auth(&args).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Regular { .. }));
        assert!(
            iam_sys.eval_prepared(&prepared, &args).await,
            "full evaluation must preserve the historical partial-resolution behavior"
        );
    }

    #[tokio::test]
    async fn regular_deny_only_honors_group_derived_explicit_deny() {
        let iam_sys = test_iam_sys().await;
        let deny_policy =
            Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["sts:AssumeRole"]}]}"#)
                .expect("group deny policy should parse");
        let now = OffsetDateTime::now_utc();
        iam_sys
            .store
            .cache
            .add_or_update_policy_doc("deny-assume-role", &PolicyDoc::new(deny_policy), now);
        iam_sys
            .store
            .cache
            .add_or_update_group_policy("testgroup", &MappedPolicy::new("deny-assume-role"), now);

        let groups = Some(vec!["testgroup".to_string()]);
        let claims = HashMap::new();
        let conditions = HashMap::new();
        let args = Args {
            account: "sts-fallback-test-parent",
            groups: &groups,
            action: Action::StsAction(StsAction::AssumeRoleAction),
            bucket: "",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: true,
        };

        let prepared = iam_sys.prepare_regular_auth(&args).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Regular { .. }));
        assert!(
            !iam_sys.eval_prepared(&prepared, &args).await,
            "group-derived explicit Deny must remain authoritative"
        );
    }

    #[tokio::test]
    async fn regular_deny_only_rejects_unresolved_group_mapping() {
        let iam_sys = test_iam_sys().await;
        iam_sys.store.cache.add_or_update_group_policy(
            "testgroup",
            &MappedPolicy::new("readwrite,missing-policy"),
            OffsetDateTime::now_utc(),
        );

        let groups = Some(vec!["testgroup".to_string()]);
        let claims = HashMap::new();
        let conditions = HashMap::new();
        let args = Args {
            account: "sts-fallback-test-parent",
            groups: &groups,
            action: Action::StsAction(StsAction::AssumeRoleAction),
            bucket: "",
            conditions: &conditions,
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: true,
        };

        let prepared = iam_sys.prepare_regular_auth(&args).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Deny));
        assert!(
            !iam_sys.eval_prepared(&prepared, &args).await,
            "deny-only evaluation must fail closed for an unresolved group-derived mapping"
        );
    }

    #[tokio::test]
    async fn test_sts_claim_policy_ignores_unsafe_and_missing_policy_names() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-empty-parent-policy-test";
        let sts_access_key = "sts-mixed-claim-policy-test-user";
        let sts_user = UserIdentity::from(Credentials {
            access_key: sts_access_key.to_string(),
            secret_key: "longenoughsecret".to_string(),
            session_token: "sts-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            parent_user: parent_user.to_string(),
            ..Default::default()
        });
        iam_sys
            .store
            .cache
            .add_or_update_sts_account(sts_access_key, &sts_user, OffsetDateTime::now_utc());

        let mut claims = HashMap::new();
        claims.insert(
            POLICYNAME.to_string(),
            Value::String(format!("unsafe/policy, missing-sts-claim-policy, {CUSTOM_STS_CLAIM_POLICY}")),
        );
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: sts_access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: CUSTOM_STS_CLAIM_BUCKET,
            conditions: &HashMap::new(),
            is_owner: false,
            object: "allowed/object.txt",
            claims: &claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Sts { .. }));
        assert!(
            iam_sys.eval_prepared(&prepared, &args).await,
            "STS policy claims should ignore unsafe or unresolved names without dropping a resolvable canned policy"
        );
    }

    #[tokio::test]
    async fn test_sts_claim_policy_custom_canned_policy_does_not_grant_other_actions() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-empty-parent-policy-test";
        let sts_access_key = "sts-custom-claim-policy-deny-test-user";
        let sts_user = UserIdentity::from(Credentials {
            access_key: sts_access_key.to_string(),
            secret_key: "longenoughsecret".to_string(),
            session_token: "sts-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            parent_user: parent_user.to_string(),
            ..Default::default()
        });
        iam_sys
            .store
            .cache
            .add_or_update_sts_account(sts_access_key, &sts_user, OffsetDateTime::now_utc());

        let mut claims = HashMap::new();
        claims.insert(POLICYNAME.to_string(), Value::String(CUSTOM_STS_CLAIM_POLICY.to_string()));
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: sts_access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::PutObjectAction),
            bucket: CUSTOM_STS_CLAIM_BUCKET,
            conditions: &HashMap::new(),
            is_owner: false,
            object: "allowed/object.txt",
            claims: &claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Sts { .. }));
        assert!(
            !iam_sys.eval_prepared(&prepared, &args).await,
            "custom claim policy must not grant S3 actions outside the resolved canned policy"
        );
    }

    #[tokio::test]
    async fn test_sts_claim_policy_builtin_policy_remains_compatible() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-empty-parent-policy-test";
        let mut claims = HashMap::new();
        claims.insert(POLICYNAME.to_string(), Value::String("readwrite".to_string()));
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: "sts-builtin-claim-policy-test-user",
            groups: &groups,
            action: Action::S3Action(S3Action::ListBucketAction),
            bucket: "mybucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Sts { .. }));
        assert!(
            iam_sys.eval_prepared(&prepared, &args).await,
            "built-in policy names in STS JWT claims must keep working through the unified policy store path"
        );
    }

    #[tokio::test]
    async fn test_sts_claim_policy_missing_policy_denies() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-empty-parent-policy-test";
        let mut claims = HashMap::new();
        claims.insert(POLICYNAME.to_string(), Value::String("missing-sts-claim-policy".to_string()));
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: "sts-missing-claim-policy-test-user",
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: CUSTOM_STS_CLAIM_BUCKET,
            conditions: &HashMap::new(),
            is_owner: false,
            object: "allowed/object.txt",
            claims: &claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        assert!(matches!(prepared.mode, PreparedIamMode::Deny));
        assert!(
            !iam_sys.eval_prepared(&prepared, &args).await,
            "missing STS claim policy names must deny instead of silently allowing"
        );
    }

    /// Regression: `deny_only` with empty IAM policies must still evaluate `sessionPolicy-extracted`
    /// so session policy Deny cannot be bypassed (see PR #2250 review).
    #[tokio::test]
    async fn test_sts_deny_only_session_policy_deny_blocks_when_iam_policies_empty() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-empty-parent-policy-test";
        let session_policy_json = r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Deny",
      "Action": ["admin:CreateUser"],
      "Resource": ["arn:aws:s3:::*"]
    }
  ]
}"#;
        let mut claims = HashMap::new();
        claims.insert(SESSION_POLICY_NAME_EXTRACTED.to_string(), Value::String(session_policy_json.to_string()));
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: parent_user,
            groups: &groups,
            action: Action::AdminAction(AdminAction::CreateUserAdminAction),
            bucket: "",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: true,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        let allowed = iam_sys.eval_prepared(&prepared, &args).await;
        assert!(
            !allowed,
            "session policy Deny must be evaluated even when IAM policies are empty and deny_only is set"
        );
    }

    #[tokio::test]
    async fn test_sts_deny_only_session_policy_allow_when_no_deny_on_action() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-empty-parent-policy-test";
        let session_policy_json = r#"{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Action": ["s3:GetObject"],
      "Resource": ["arn:aws:s3:::bucket/*"]
    }
  ]
}"#;
        let mut claims = HashMap::new();
        claims.insert(SESSION_POLICY_NAME_EXTRACTED.to_string(), Value::String(session_policy_json.to_string()));
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: parent_user,
            groups: &groups,
            action: Action::AdminAction(AdminAction::CreateUserAdminAction),
            bucket: "",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: true,
        };

        let prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        let allowed = iam_sys.eval_prepared(&prepared, &args).await;
        assert!(
            allowed,
            "deny_only with no matching Deny in session policy should still allow self-service-style checks"
        );
    }

    /// Regression test for cross-node IAM notifications:
    /// `load_user` must populate user cache, and regular-user mapped policy must be written to
    /// `user_policies` (not `sts_policies`), otherwise list-users and bucket-scoped user listing
    /// may miss users on follower nodes.
    #[tokio::test]
    async fn test_load_user_notification_populates_user_and_policy_caches() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        iam_sys.load_user("notify-user", UserType::Reg).await.unwrap();

        let users = iam_sys.list_users().await.unwrap();
        assert!(
            users.contains_key("notify-user"),
            "regular user loaded via notification must appear in list_users cache view"
        );

        let bucket_users = iam_sys.list_bucket_users("notification-regression-bucket").await.unwrap();
        assert!(
            bucket_users.contains_key("notify-user"),
            "regular user mapped policy must be written to user_policies for bucket user listing"
        );
    }

    #[tokio::test]
    async fn bucket_user_listing_includes_group_only_policy_holders() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);
        let now = OffsetDateTime::now_utc();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:ListBucket"],"Resource":["arn:aws:s3:::group-bucket"]}]}"#,
        )
        .expect("parse group policy");
        iam_sys
            .store
            .cache
            .add_or_update_policy_doc("group-reader", &PolicyDoc::new(policy), now);
        iam_sys
            .store
            .cache
            .add_or_update_group_policy("dev-group", &MappedPolicy::new("group-reader"), now);
        let user = UserIdentity::new(Credentials {
            access_key: "group-only-user".to_string(),
            secret_key: "group-only-secret".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        iam_sys.store.cache.add_or_update_user("group-only-user", &user, now);
        iam_sys.store.cache.add_or_update_user_group_membership(
            "group-only-user",
            &HashSet::from(["dev-group".to_string()]),
            now,
        );

        let mut disabled_group = GroupInfo::new(Vec::new());
        disabled_group.status = STATUS_DISABLED.to_owned();
        iam_sys
            .store
            .cache
            .add_or_update_group("disabled-group", &disabled_group, now);
        iam_sys
            .store
            .cache
            .add_or_update_group_policy("disabled-group", &MappedPolicy::new("group-reader"), now);
        let disabled_user = UserIdentity::new(Credentials {
            access_key: "disabled-group-user".to_string(),
            secret_key: "disabled-group-secret".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        iam_sys
            .store
            .cache
            .add_or_update_user("disabled-group-user", &disabled_user, now);
        iam_sys.store.cache.add_or_update_user_group_membership(
            "disabled-group-user",
            &HashSet::from(["disabled-group".to_string()]),
            now,
        );

        let mut listed = iam_sys.list_bucket_users("group-bucket").await.expect("list bucket users");
        assert!(
            !listed.contains_key("disabled-group-user"),
            "a policy from a disabled group must not make a user a bucket policy holder: {listed:?}"
        );
        let listed = listed
            .remove("group-only-user")
            .expect("group-only policy holder must appear in bucket-scoped user listing");
        assert_eq!(listed.policy_name.as_deref(), Some("group-reader"));
        assert_eq!(listed.member_of, Some(vec!["dev-group".to_string()]));
        let other = iam_sys
            .list_bucket_users("other-bucket")
            .await
            .expect("list other bucket users");
        assert!(
            !other.contains_key("group-only-user"),
            "group policy scoped to another bucket must not match: {other:?}"
        );
    }

    #[tokio::test]
    async fn test_group_notification_populates_new_membership_entry() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        iam_sys.store.cache.with_write_lock(|cache| {
            cache.replace_user_group_memberships(CacheEntity::default());
        });

        iam_sys.load_group("notify-group").await.unwrap();

        let cache = iam_sys.store.cache.snapshot();
        let memberships = &cache.user_group_memberships;
        assert!(
            memberships
                .get("notify-user")
                .is_some_and(|groups| groups.contains("notify-group")),
            "group notification must create a reverse membership entry for first-time members"
        );
    }

    #[tokio::test]
    async fn test_sts_policy_mapping_notification_updates_sts_policy_cache() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        iam_sys
            .load_policy_mapping("notify-sts-parent", UserType::Sts, false)
            .await
            .unwrap();

        let cache = iam_sys.store.cache.snapshot();
        let sts_policies = &cache.sts_policies;
        assert!(
            sts_policies.contains_key("notify-sts-parent"),
            "STS policy mapping notifications must update sts_policies instead of deleting them"
        );
    }

    #[tokio::test]
    async fn test_sts_policy_lookup_loads_missing_mapping_without_regular_user() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let policies = iam_sys.sts_policy_db_get("notify-sts-parent", &None).await.unwrap();

        assert_eq!(policies, vec!["readwrite"]);
        assert!(iam_sys.store.cache.snapshot().sts_policies.contains_key("notify-sts-parent"));
    }

    #[tokio::test]
    async fn delete_temp_account_notifies_peers_as_sts_user() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);

        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(Arc::clone(&probe), async {
                iam_sys
                    .delete_temp_account("deleted-notify-sts", true)
                    .await
                    .expect("delete temporary account");
            })
            .await;
        assert_eq!(
            probe
                .observed
                .lock()
                .expect("notification probe mutex poisoned")
                .as_ref()
                .map(|(access_key, temp)| (access_key.as_str(), *temp)),
            Some(("deleted-notify-sts", true)),
            "peer notification must retain the STS access key and user type"
        );
    }

    #[tokio::test]
    async fn delete_temp_account_reports_peer_invalidation_failure() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(STS_INVALIDATION_MAX_ATTEMPTS, false, false);

        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(Arc::clone(&probe), async {
                let result = iam_sys.delete_temp_account("deleted-notify-sts", true).await;
                let err = result.expect_err("failed peer invalidation must fail STS revocation");
                assert!(err.to_string().contains("peer notification failed"));
            })
            .await;
        assert_eq!(
            probe
                .observed
                .lock()
                .expect("notification probe mutex poisoned")
                .as_ref()
                .map(|(access_key, temp)| (access_key.as_str(), *temp)),
            Some(("deleted-notify-sts", true)),
            "failed notification must retain the STS access key and user type"
        );
        assert_eq!(probe.attempts.load(std::sync::atomic::Ordering::SeqCst), STS_INVALIDATION_MAX_ATTEMPTS);
    }

    #[tokio::test]
    async fn transient_peer_invalidation_retries_after_local_delete() {
        const ACCESS_KEY: &str = "retryable-revoked-sts";

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);

        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(2, false, false);
        crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(Arc::clone(&probe), iam_sys.delete_temp_account(ACCESS_KEY, true))
            .await
            .expect("transient peer invalidation should converge within the retry budget");

        assert_eq!(
            probe.attempts.load(std::sync::atomic::Ordering::SeqCst),
            STS_INVALIDATION_MAX_ATTEMPTS,
            "peer invalidation must retry until it succeeds"
        );
        assert_eq!(
            probe
                .observed
                .lock()
                .expect("notification probe mutex poisoned")
                .as_ref()
                .map(|(access_key, temp)| (access_key.as_str(), *temp)),
            Some((ACCESS_KEY, true))
        );
    }

    #[tokio::test]
    async fn stalled_peer_invalidation_is_bounded_by_attempt_timeouts() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, true, false);

        let err = crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(Arc::clone(&probe), async {
                iam_sys
                    .delete_temp_account("stalled-peer-sts", true)
                    .await
                    .expect_err("stalled peer invalidation must fail after bounded attempts")
            })
            .await;

        assert!(err.to_string().contains("peer STS invalidation timed out"));
        assert_eq!(probe.attempts.load(std::sync::atomic::Ordering::SeqCst), STS_INVALIDATION_MAX_ATTEMPTS);
    }

    #[tokio::test]
    async fn oidc_revocation_keeps_only_completed_deletions_on_partial_failure() {
        use std::sync::atomic::Ordering;

        let store = StsTestMockStore::new(true);
        let keys = ["oidc-session-a", "oidc-session-b"];
        for key in keys {
            let session = UserIdentity::from(Credentials {
                access_key: key.into(),
                parent_user: "oidc-parent".into(),
                session_token: "test-session".into(),
                claims: Some(HashMap::from([
                    ("iss".into(), Value::from("rustfs-oidc")),
                    ("sub".into(), Value::from("external-subject")),
                    ("oidc_provider".into(), Value::from("corp")),
                ])),
                ..Default::default()
            });
            store
                .saved_sts_users
                .lock()
                .expect("seed sessions")
                .insert(key.into(), session);
        }
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("initialize IAM cache"));
        store.block_delete.store(true, Ordering::SeqCst);
        let mut revoked = Vec::new();
        let mut revoke = iam.revoke_local_oidc_sessions_tracked("corp", "oidc-parent", &mut revoked);
        // Fail the second deletion regardless of the cache's iteration order.
        for fail in [false, true] {
            assert!(futures::poll!(&mut revoke).is_pending());
            assert!(futures::poll!(std::pin::pin!(store.delete_started.notified())).is_ready());
            store.fail_delete.store(fail, Ordering::SeqCst);
            store.release_delete.notify_one();
        }
        assert!(matches!(revoke.await, Err(Error::Io(_))));
        assert_eq!(revoked.len(), 1);
        let saved = store.saved_sts_users.lock().expect("durable sessions");
        let cache = iam.store.cache.snapshot();
        for key in keys {
            let retained = key != revoked[0];
            assert_eq!(saved.contains_key(key), retained);
            assert_eq!(cache.sts_accounts.contains_key(key), retained);
        }
    }

    #[tokio::test]
    async fn delete_temp_account_reports_local_deletion_failure_without_notifying() {
        let store = StsTestMockStore::new(false);
        store.fail_delete.store(true, std::sync::atomic::Ordering::SeqCst);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);

        let err = crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(Arc::clone(&probe), async {
                iam_sys
                    .delete_temp_account("deleted-notify-sts", true)
                    .await
                    .expect_err("local deletion failure must fail STS revocation")
            })
            .await;

        assert!(err.to_string().contains("delete temporary account failed"));
        assert!(
            probe.observed.lock().expect("notification probe mutex poisoned").is_none(),
            "peer invalidation must not run after local deletion fails"
        );
    }

    #[tokio::test]
    async fn delete_temp_account_reports_notification_task_panic() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, true);

        let err = crate::LOAD_USER_NOTIFICATION_PROBE
            .scope(Arc::clone(&probe), async {
                iam_sys
                    .delete_temp_account("deleted-notify-sts", true)
                    .await
                    .expect_err("notification task panic must fail STS revocation")
            })
            .await;

        assert!(err.to_string().contains("panicked"));
    }

    #[tokio::test]
    async fn delete_temp_account_notification_survives_caller_cancellation() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = Arc::new(IamSys::new(cache_manager));
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, true, false);
        let call = {
            let iam_sys = Arc::clone(&iam_sys);
            crate::LOAD_USER_NOTIFICATION_PROBE.scope(Arc::clone(&probe), async move {
                iam_sys.delete_temp_account("deleted-notify-sts", true).await
            })
        };
        let call = tokio::spawn(call);
        probe.started.notified().await;

        call.abort();
        assert!(call.await.expect_err("caller task should be cancelled").is_cancelled());
        probe
            .release
            .as_ref()
            .expect("blocking probe must have a release signal")
            .notify_one();
        probe.completed.notified().await;

        assert_eq!(
            probe
                .observed
                .lock()
                .expect("notification probe mutex poisoned")
                .as_ref()
                .map(|(access_key, temp)| (access_key.as_str(), *temp)),
            Some(("deleted-notify-sts", true)),
            "background peer invalidation must complete with the STS access key and user type"
        );
    }

    #[tokio::test]
    async fn delete_temp_account_local_delete_survives_caller_cancellation() {
        const ACCESS_KEY: &str = "cancelled-during-local-delete";

        let store = StsTestMockStore::new(false);
        store.saved_sts_users.lock().expect("saved_sts_users mutex poisoned").insert(
            ACCESS_KEY.to_string(),
            UserIdentity::from(Credentials {
                access_key: ACCESS_KEY.to_string(),
                secret_key: "temporary-user-secret".to_string(),
                session_token: "session-token".to_string(),
                status: ACCOUNT_ON.to_string(),
                ..Default::default()
            }),
        );
        store.block_delete.store(true, std::sync::atomic::Ordering::SeqCst);
        let store_probe = store.clone();
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = Arc::new(IamSys::new(cache_manager));
        let probe = IamSys::<StsTestMockStore>::load_user_notification_probe(0, false, false);
        let call = {
            let iam_sys = Arc::clone(&iam_sys);
            crate::LOAD_USER_NOTIFICATION_PROBE
                .scope(Arc::clone(&probe), async move { iam_sys.delete_temp_account(ACCESS_KEY, true).await })
        };
        let call = tokio::spawn(call);
        store_probe.delete_started.notified().await;

        call.abort();
        assert!(call.await.expect_err("caller task should be cancelled").is_cancelled());
        store_probe.release_delete.notify_one();
        probe.completed.notified().await;

        assert!(
            !store_probe
                .saved_sts_users
                .lock()
                .expect("saved_sts_users mutex poisoned")
                .contains_key(ACCESS_KEY)
        );
    }

    #[test]
    fn notified_delete_without_tokio_runtime_returns_error() {
        let runtime = tokio::runtime::Runtime::new().expect("create test runtime");
        let iam_sys = runtime.block_on(async {
            let store = StsTestMockStore::new(false);
            let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
            IamSys::new(cache_manager)
        });
        drop(runtime);

        let result = futures::executor::block_on(iam_sys.delete_temp_account("deleted-notify-sts", true));
        let err = result.expect_err("notified deletion without a Tokio runtime must return an error");
        assert!(err.to_string().contains("Tokio"));
    }

    #[tokio::test]
    async fn notified_delete_without_notification_system_returns_error() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);

        let err = iam_sys
            .delete_temp_account("deleted-notify-sts", true)
            .await
            .expect_err("missing peer notification system must fail STS revocation");
        assert!(err.to_string().contains("peer notification system is unavailable"));
    }

    #[tokio::test]
    async fn missing_sts_notification_evicts_only_sts_cache_entry() {
        const ACCESS_KEY: &str = "deleted-notify-sts";
        const GROUP: &str = "deleted-notify-sts-group";

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);
        let regular_user = UserIdentity::from(Credentials {
            access_key: ACCESS_KEY.to_string(),
            secret_key: "regular-user-secret".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        let sts_user = UserIdentity::from(Credentials {
            access_key: ACCESS_KEY.to_string(),
            secret_key: "temporary-user-secret".to_string(),
            session_token: "session-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        let mapped_policy = MappedPolicy::new("readwrite");
        let membership = HashSet::from([GROUP.to_string()]);
        let group = GroupInfo::new(vec![ACCESS_KEY.to_string()]);
        iam_sys.store.cache.with_write_lock(|cache| {
            let now = OffsetDateTime::now_utc();
            cache.add_or_update_user(ACCESS_KEY, &regular_user, now);
            cache.add_or_update_user_policy(ACCESS_KEY, &mapped_policy, now);
            cache.add_or_update_group(GROUP, &group, now);
            cache.add_or_update_user_group_membership(ACCESS_KEY, &membership, now);
            cache.add_or_update_sts_account(ACCESS_KEY, &sts_user, now);
        });

        iam_sys
            .load_user(ACCESS_KEY, UserType::Sts)
            .await
            .expect("process missing STS user notification");

        let cache = iam_sys.store.cache.snapshot();
        assert!(!cache.sts_accounts.contains_key(ACCESS_KEY));
        assert!(
            cache.users.contains_key(ACCESS_KEY),
            "STS invalidation must not evict a same-name regular user"
        );
        assert!(cache.user_policies.contains_key(ACCESS_KEY));
        assert!(cache.user_group_memberships.contains_key(ACCESS_KEY));
        assert!(
            cache
                .groups
                .get(GROUP)
                .is_some_and(|group| group.members.contains(&ACCESS_KEY.to_string())),
            "STS invalidation must preserve same-name regular-user group membership"
        );
    }

    #[tokio::test]
    async fn delete_temp_account_preserves_same_name_regular_cache_state() {
        const ACCESS_KEY: &str = "deleted-notify-sts";

        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.expect("initialize IAM cache");
        let iam_sys = IamSys::new(cache_manager);
        let regular_user = UserIdentity::from(Credentials {
            access_key: ACCESS_KEY.to_string(),
            secret_key: "regular-user-secret".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        let sts_user = UserIdentity::from(Credentials {
            access_key: ACCESS_KEY.to_string(),
            secret_key: "temporary-user-secret".to_string(),
            session_token: "session-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });
        let mapped_policy = MappedPolicy::new("readwrite");
        iam_sys.store.cache.with_write_lock(|cache| {
            let now = OffsetDateTime::now_utc();
            cache.add_or_update_user(ACCESS_KEY, &regular_user, now);
            cache.add_or_update_user_policy(ACCESS_KEY, &mapped_policy, now);
            cache.add_or_update_sts_account(ACCESS_KEY, &sts_user, now);
        });

        iam_sys
            .delete_temp_account(ACCESS_KEY, false)
            .await
            .expect("delete temporary account without peer notification");

        let cache = iam_sys.store.cache.snapshot();
        assert!(!cache.sts_accounts.contains_key(ACCESS_KEY));
        assert!(cache.users.contains_key(ACCESS_KEY));
        assert!(cache.user_policies.contains_key(ACCESS_KEY));
        assert!(
            iam_sys
                .store
                .api
                .deleted_mapped_policies
                .lock()
                .expect("deleted_mapped_policies mutex poisoned")
                .is_empty(),
            "deleting one STS identity must not delete a parent-scoped STS policy mapping"
        );
    }

    #[tokio::test]
    async fn test_missing_user_notification_cleans_related_cache_state() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        const USER: &str = "deleted-notify-user";
        const GROUP: &str = "deleted-notify-group";
        const SVC_CHILD: &str = "deleted-notify-service-child";
        const STS_CHILD: &str = "deleted-notify-sts-child";
        const OTHER_USER: &str = "deleted-notify-other-user";

        let user = UserIdentity::from(Credentials {
            access_key: USER.to_string(),
            secret_key: "longenoughsecret".to_string(),
            status: ACCOUNT_ON.to_string(),
            ..Default::default()
        });

        let mut service_claims = HashMap::new();
        service_claims.insert(iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string()));
        let service_child = UserIdentity::from(Credentials {
            access_key: SVC_CHILD.to_string(),
            secret_key: "longenoughsecret".to_string(),
            status: ACCOUNT_ON.to_string(),
            parent_user: USER.to_string(),
            claims: Some(service_claims),
            ..Default::default()
        });

        let sts_child = UserIdentity::from(Credentials {
            access_key: STS_CHILD.to_string(),
            secret_key: "longenoughsecret".to_string(),
            session_token: "session-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            parent_user: USER.to_string(),
            ..Default::default()
        });

        let membership = HashSet::from([GROUP.to_string()]);
        let group = GroupInfo::new(vec![USER.to_string(), OTHER_USER.to_string()]);
        let mapped_policy = MappedPolicy::new("readwrite");

        iam_sys.store.cache.with_write_lock(|cache| {
            let now = OffsetDateTime::now_utc();
            cache.add_or_update_user(USER, &user, now);
            cache.add_or_update_user_policy(USER, &mapped_policy, now);
            cache.add_or_update_group(GROUP, &group, now);
            cache.add_or_update_user_group_membership(USER, &membership, now);
            cache.add_or_update_user(SVC_CHILD, &service_child, now);
            cache.add_or_update_sts_account(STS_CHILD, &sts_child, now);
        });

        iam_sys.load_user(USER, UserType::Reg).await.unwrap();

        let cache = iam_sys.store.cache.snapshot();
        assert!(!cache.users.contains_key(USER));
        assert!(!cache.user_policies.contains_key(USER));
        assert!(!cache.user_group_memberships.contains_key(USER));
        assert!(!cache.users.contains_key(SVC_CHILD));
        assert!(!cache.sts_accounts.contains_key(STS_CHILD));
        let group = cache.groups.get(GROUP).expect("group should remain after member removal");
        assert!(!group.members.contains(&USER.to_string()));
        assert!(group.members.contains(&OTHER_USER.to_string()));
    }

    #[tokio::test]
    async fn test_check_key_propagates_cache_miss_load_failure() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let result = iam_sys.check_key("load-failure-user").await;

        assert!(matches!(result, Err(Error::Io(_))));
    }

    #[tokio::test]
    async fn test_prepare_auth_eval_matches_prepare_sts_auth_for_parent_policy_fallback() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let parent_user = "sts-fallback-test-parent";
        let claims = HashMap::new();
        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: parent_user,
            groups: &groups,
            action: Action::S3Action(S3Action::ListBucketAction),
            bucket: "mybucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "",
            claims: &claims,
            deny_only: false,
        };

        let sts_prepared = iam_sys.prepare_sts_auth(&args, parent_user).await;
        let sts_eval = iam_sys.eval_prepared(&sts_prepared, &args).await;
        let prepared = iam_sys.prepare_auth(&args).await;
        let eval = iam_sys.eval_prepared(&prepared, &args).await;
        assert_eq!(sts_eval, eval, "prepare_auth must match explicit STS preparation for this identity");
    }

    #[tokio::test]
    async fn test_prepare_auth_detects_existing_object_tag_in_session_policy() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);
        let sts_access_key = "sts-session-tag-test-user";

        let sts_user = UserIdentity::from(Credentials {
            access_key: sts_access_key.to_string(),
            secret_key: "longenoughsecret".to_string(),
            session_token: "sts-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            parent_user: "sts-empty-parent-policy-test".to_string(),
            ..Default::default()
        });
        iam_sys
            .store
            .cache
            .add_or_update_sts_account(sts_access_key, &sts_user, OffsetDateTime::now_utc());

        let mut claims = HashMap::new();
        claims.insert(
            SESSION_POLICY_NAME_EXTRACTED.to_string(),
            Value::String(
                r#"{
  "Version":"2012-10-17",
  "Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}}]
}"#
                .to_string(),
            ),
        );

        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: sts_access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "obj",
            claims: &claims,
            deny_only: true,
        };

        let prepared = iam_sys.prepare_auth(&args).await;
        assert!(
            prepared.needs_existing_object_tag,
            "session policy with ExistingObjectTag must request object tag loading"
        );
    }

    #[test]
    fn test_policy_uses_existing_object_tag_matches_condition_keys_only() {
        let with_value_only = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Allow",
    "Action":["s3:GetObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringEquals":{"s3:prefix":"ExistingObjectTag/security"}}
  }]
}"#,
        )
        .expect("policy with value-only ExistingObjectTag text should parse");
        assert!(
            !policy_uses_existing_object_tag_conditions(&with_value_only),
            "ExistingObjectTag text in values should not trigger tag dependency"
        );

        let with_condition_key = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[{
    "Effect":"Allow",
    "Action":["s3:GetObject"],
    "Resource":["arn:aws:s3:::bucket/*"],
    "Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}
  }]
}"#,
        )
        .expect("policy with ExistingObjectTag condition key should parse");
        assert!(
            policy_uses_existing_object_tag_conditions(&with_condition_key),
            "ExistingObjectTag condition key must trigger tag dependency"
        );
    }

    #[test]
    fn test_policy_uses_existing_object_tag_when_only_secondary_action_has_tag_condition() {
        let split_action_policy = Policy::parse_config(
            br#"{
  "Version":"2012-10-17",
  "Statement":[
    {
      "Effect":"Allow",
      "Action":["s3:DeleteObject"],
      "Resource":["arn:aws:s3:::bucket/*"]
    },
    {
      "Effect":"Allow",
      "Action":["s3:DeleteObjectVersion"],
      "Resource":["arn:aws:s3:::bucket/*"],
      "Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}
    }
  ]
}"#,
        )
        .expect("split-action policy should parse");

        assert!(
            policy_uses_existing_object_tag_conditions(&split_action_policy),
            "full merged policy must still be detectable as containing ExistingObjectTag keys"
        );
    }

    #[tokio::test]
    async fn test_prepare_auth_detects_existing_object_tag_in_encoded_session_policy() {
        let store = StsTestMockStore::new(true);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);
        let sts_access_key = "sts-session-tag-encoded-test-user";

        let sts_user = UserIdentity::from(Credentials {
            access_key: sts_access_key.to_string(),
            secret_key: "longenoughsecret".to_string(),
            session_token: "sts-token".to_string(),
            status: ACCOUNT_ON.to_string(),
            parent_user: "sts-empty-parent-policy-test".to_string(),
            ..Default::default()
        });
        iam_sys
            .store
            .cache
            .add_or_update_sts_account(sts_access_key, &sts_user, OffsetDateTime::now_utc());

        let session_policy_json = r#"{
  "Version":"2012-10-17",
  "Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}}]
}"#;
        let mut claims = HashMap::new();
        claims.insert(
            SESSION_POLICY_NAME.to_string(),
            Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(session_policy_json.as_bytes())),
        );

        let groups: Option<Vec<String>> = None;
        let args = Args {
            account: sts_access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "obj",
            claims: &claims,
            deny_only: true,
        };

        let prepared = iam_sys.prepare_auth(&args).await;
        assert!(
            prepared.needs_existing_object_tag,
            "base64 sessionPolicy with ExistingObjectTag must request object tag loading"
        );
    }

    #[tokio::test]
    async fn legacy_null_if_exists_in_stored_session_claims() {
        let raw = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::bucket/*","Condition":{"NullIfExists":{"s3:if-none-match":"false"}}}]}"#;
        let encoded = base64_simd::URL_SAFE_NO_PAD.encode_to_string(raw.as_bytes());
        for (key, value) in [(SESSION_POLICY_NAME, encoded.as_str()), (SESSION_POLICY_NAME_EXTRACTED, raw)] {
            let claims = HashMap::from([(key.to_owned(), Value::String(value.to_owned()))]);
            let args = Args {
                account: "service-account",
                groups: &None,
                action: Action::S3Action(S3Action::PutObjectAction),
                bucket: "bucket",
                conditions: &HashMap::new(),
                is_owner: false,
                object: "obj",
                claims: &claims,
                deny_only: false,
            };
            let policy = checked_resource_session_policy(&claims).unwrap().unwrap();
            assert!(policy.is_allowed(&args).await);
            let prepared = prepare_session_policy(&args, true);
            assert_eq!(evaluate_prepared_session_policy(&prepared, &args).await, Some(true));
        }
        assert!(Policy::parse_config(raw.as_bytes()).is_err());
    }

    #[test]
    fn validate_strict_policy_claims_rejects_null_if_exists_and_accepts_valid_claims() {
        let legacy_raw = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"NullIfExists":{"s3:if-none-match":"false"}}}]}"#;
        let valid_raw = r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"Null":{"s3:if-none-match":"false"}}}]}"#;
        let legacy_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(legacy_raw.as_bytes());
        let valid_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(valid_raw.as_bytes());
        let empty_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(b"{}");

        for bad_claims in [
            HashMap::from([(SESSION_POLICY_NAME.to_owned(), Value::String(legacy_b64.clone()))]),
            HashMap::from([(SESSION_POLICY_NAME_EXTRACTED.to_owned(), Value::String(legacy_raw.to_owned()))]),
            HashMap::from([(FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), Value::String(legacy_b64.clone()))]),
            HashMap::from([
                (SESSION_POLICY_NAME.to_owned(), Value::String(valid_b64.clone())),
                (FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), Value::String(legacy_b64)),
            ]),
            HashMap::from([(SESSION_POLICY_NAME.to_owned(), Value::String(empty_b64.clone()))]),
            HashMap::from([(SESSION_POLICY_NAME_EXTRACTED.to_owned(), Value::String("{}".to_owned()))]),
            HashMap::from([(FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), Value::String(empty_b64))]),
            HashMap::from([(FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), Value::Bool(true))]),
        ] {
            assert!(
                validate_strict_policy_claims(&bad_claims).is_err(),
                "untrusted policy claims must reject NullIfExists or malformed policy: {bad_claims:?}"
            );
        }

        let valid_claims = HashMap::from([
            (SESSION_POLICY_NAME.to_owned(), Value::String(valid_b64.clone())),
            (SESSION_POLICY_NAME_EXTRACTED.to_owned(), Value::String(valid_raw.to_owned())),
            (FEDERATED_POLICY_BOUNDARY_CLAIM.to_owned(), Value::String(valid_b64)),
        ]);
        validate_strict_policy_claims(&valid_claims).expect("valid non-NullIfExists claims must pass");
    }

    /// A session policy that requires conditional writes must decode and gate
    /// PutObject on the `If-None-Match` header; an unknown condition key would fail
    /// to parse and deny the session everything.
    #[tokio::test]
    async fn session_policy_enforces_if_none_match_condition_key() {
        let session_policy_json = r#"{
  "Version":"2012-10-17",
  "Statement":[{"Effect":"Allow","Action":["s3:PutObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"Null":{"s3:if-none-match":"false"}}}]
}"#;
        let encoded = base64_simd::URL_SAFE_NO_PAD.encode_to_string(session_policy_json.as_bytes());
        decode_session_policy(&encoded).expect("session policy with s3:if-none-match must decode");

        let mut claims = HashMap::new();
        claims.insert(SESSION_POLICY_NAME.to_string(), Value::String(encoded));
        let groups: Option<Vec<String>> = None;
        let with_header = HashMap::from([("if-none-match".to_string(), vec!["*".to_string()])]);
        let without_header = HashMap::new();

        let mut outcomes = Vec::new();
        for conditions in [&with_header, &without_header] {
            let args = Args {
                account: "sts-conditional-write-user",
                groups: &groups,
                action: Action::S3Action(S3Action::PutObjectAction),
                bucket: "bucket",
                conditions,
                is_owner: false,
                object: "obj",
                claims: &claims,
                deny_only: false,
            };
            let prepared = prepare_session_policy(&args, false);
            assert!(matches!(prepared, PreparedSessionPolicy::Policy(_)));
            outcomes.push(evaluate_prepared_session_policy(&prepared, &args).await);
        }

        assert_eq!(outcomes, [Some(true), Some(false)]);
    }

    #[tokio::test]
    async fn test_prepare_auth_service_account_inherited_ignores_session_policy_tag_hint() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let service_account_access_key = "svc-inherited-tag-hint-test-user";
        let parent_user = "sts-fallback-test-parent";
        let mut service_account_claims = HashMap::new();
        service_account_claims.insert(iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string()));
        let service_identity = UserIdentity::from(Credentials {
            access_key: service_account_access_key.to_string(),
            secret_key: "longenoughsecret".to_string(),
            status: ACCOUNT_ON.to_string(),
            parent_user: parent_user.to_string(),
            claims: Some(service_account_claims),
            ..Default::default()
        });
        iam_sys
            .store
            .cache
            .add_or_update_user(service_account_access_key, &service_identity, OffsetDateTime::now_utc());

        let mut request_claims = HashMap::new();
        request_claims.insert("parent".to_string(), Value::String(parent_user.to_string()));
        request_claims.insert(iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string()));
        request_claims.insert(
            SESSION_POLICY_NAME_EXTRACTED.to_string(),
            Value::String(
                r#"{
  "Version":"2012-10-17",
  "Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::bucket/*"],"Condition":{"StringEquals":{"s3:ExistingObjectTag/security":"public"}}}]
}"#
                .to_string(),
            ),
        );

        let groups: Option<Vec<String>> = Some(vec!["testgroup".to_string()]);
        let args = Args {
            account: service_account_access_key,
            groups: &groups,
            action: Action::S3Action(S3Action::GetObjectAction),
            bucket: "bucket",
            conditions: &HashMap::new(),
            is_owner: false,
            object: "obj",
            claims: &request_claims,
            deny_only: false,
        };

        let prepared = iam_sys.prepare_auth(&args).await;
        assert!(
            !prepared.needs_existing_object_tag,
            "inherited service account should not require object tag fetch based on session policy hint"
        );
    }

    /// Regression test for rustfs#2392: `policy_db_get` must skip non-existent groups
    /// instead of aborting the entire policy resolution. When a JWT contains groups
    /// that exist in the IdP but not in IAM, policies from the remaining valid groups
    /// must still be returned.
    #[tokio::test]
    async fn test_policy_db_get_skips_nonexistent_groups() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        // "testgroup" exists with "readwrite" policy; "nonexistent-group" does not exist in IAM.
        let groups = Some(vec!["testgroup".to_string(), "nonexistent-group".to_string()]);

        let policies = iam_sys
            .policy_db_get("sts-fallback-test-parent", &groups)
            .await
            .expect("policy_db_get should not fail when some groups are missing");

        assert!(
            policies.iter().any(|p| p == "readwrite"),
            "policies from existing group 'testgroup' should be returned even when other groups are missing; got: {:?}",
            policies
        );
    }

    #[tokio::test]
    async fn test_info_policy_returns_policy_as_json_object() {
        let store = StsTestMockStore::new(false);
        let cache_manager = IamCache::new(store).await.unwrap();
        let iam_sys = IamSys::new(cache_manager);

        let policy_info = iam_sys
            .info_policy("readonly")
            .await
            .expect("info_policy should return existing default policy");

        assert!(
            policy_info.policy.is_object(),
            "policy field should be a JSON object for MinIO-compatible policy readback; got: {}",
            policy_info.policy
        );
        assert!(
            policy_info.policy.get("Version").is_some(),
            "policy object should contain Version field; got: {}",
            policy_info.policy
        );
        assert!(
            policy_info.policy.get("Statement").is_some(),
            "policy object should contain Statement field; got: {}",
            policy_info.policy
        );
    }

    #[test]
    fn test_is_safe_claim_policy_name_allows_k8s_sa_sub() {
        assert!(IamSys::<StsTestMockStore>::is_safe_claim_policy_name(
            "system:serviceaccount:my-namespace:my-sa"
        ));
    }

    #[test]
    fn test_is_safe_claim_policy_name_allows_dotted_names() {
        assert!(IamSys::<StsTestMockStore>::is_safe_claim_policy_name("org.team.policy-name"));
    }

    #[test]
    fn test_is_safe_claim_policy_name_allows_simple_names() {
        assert!(IamSys::<StsTestMockStore>::is_safe_claim_policy_name("readwrite"));
        assert!(IamSys::<StsTestMockStore>::is_safe_claim_policy_name("my-custom_policy"));
        assert!(IamSys::<StsTestMockStore>::is_safe_claim_policy_name("Policy123"));
    }

    #[test]
    fn test_is_safe_claim_policy_name_rejects_empty() {
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name(""));
    }

    #[test]
    fn test_is_safe_claim_policy_name_rejects_path_traversal() {
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("../etc/passwd"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("policy/name"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("policy\\name"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("..\\etc\\passwd"));
    }

    #[test]
    fn test_is_safe_claim_policy_name_rejects_whitespace() {
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("my policy"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("policy\tname"));
    }

    #[test]
    fn test_is_safe_claim_policy_name_rejects_special_chars() {
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("policy;drop"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("pol$icy"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("name{bad}"));
    }

    #[test]
    fn test_is_safe_claim_policy_name_rejects_no_alphanumeric() {
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("."));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name(".."));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name(":"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("..."));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name(".:.:"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("-"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("_"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("__"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("---"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("-_-"));
        assert!(!IamSys::<StsTestMockStore>::is_safe_claim_policy_name("-.:_"));
    }

    #[tokio::test]
    async fn verified_federated_policy_rejects_malformed_session_boundary() {
        let iam_sys = IamSys::new(
            IamCache::new(StsTestMockStore::new(true))
                .await
                .expect("IAM cache should initialize"),
        );
        let parent_user = "virtual-parent";
        let claims = HashMap::from([
            ("iss".to_string(), Value::String("rustfs-oidc".to_string())),
            ("oidc_provider".to_string(), Value::String("default".to_string())),
            ("sub".to_string(), Value::String("subject-123".to_string())),
            ("parent".to_string(), Value::String(parent_user.to_string())),
            (OIDC_VIRTUAL_PARENT_CLAIM.to_string(), Value::String(parent_user.to_string())),
            (POLICYNAME.to_string(), Value::String("readwrite".to_string())),
            (SESSION_POLICY_NAME.to_string(), Value::Bool(true)),
        ]);

        let result = iam_sys
            .verified_federated_service_account_claims(&claims, parent_user, &None)
            .await;

        assert!(matches!(result, Err(IamError::InvalidArgument)));
    }

    #[tokio::test]
    async fn create_user_rejects_non_empty_policy_field_fail_closed() {
        let iam_sys = IamSys::new(
            IamCache::new(StsTestMockStore::new(true))
                .await
                .expect("IAM cache should initialize"),
        );

        let err = iam_sys
            .create_user(
                "alice-policy-reject",
                &AddOrUpdateUserReq {
                    secret_key: "secret-key-123456".to_string(),
                    policy: Some("readwrite".to_string()),
                    status: rustfs_madmin::AccountStatus::Enabled,
                },
            )
            .await
            .expect_err("non-empty AddOrUpdateUserReq.policy must fail closed");
        assert!(matches!(err, IamError::InvalidArgument), "unexpected error: {err:?}");
        assert!(
            iam_sys.get_user("alice-policy-reject").await.is_none(),
            "rejected user creation must not leave a user in cache"
        );
    }

    #[tokio::test]
    async fn check_key_respects_scoped_root_credentials() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("ambient-root".to_string()),
            Some("ambient-root-secret".to_string()),
        );
        let ambient_root = crate::root_credentials::credentials().expect("global action credentials should be initialized");
        let iam_sys = IamSys::new(
            IamCache::new(StsTestMockStore::new(true))
                .await
                .expect("IAM cache should initialize"),
        );

        let scoped_root = Credentials {
            access_key: "scoped-server-b-root".to_string(),
            secret_key: "scoped-server-b-secret".to_string(),
            status: "on".to_string(),
            ..Default::default()
        };

        let (ambient_in_b, ambient_valid) =
            with_scoped_root_credentials(Some(scoped_root.clone()), iam_sys.check_key(&ambient_root.access_key))
                .await
                .expect("check_key should succeed cleanly");
        assert!(
            ambient_in_b.is_none() && !ambient_valid,
            "process-ambient root key must not authenticate inside a different scoped root context"
        );

        let (scoped_in_b, scoped_valid) =
            with_scoped_root_credentials(Some(scoped_root.clone()), iam_sys.check_key(&scoped_root.access_key))
                .await
                .expect("check_key should succeed cleanly");
        assert!(scoped_valid);
        assert_eq!(
            scoped_in_b.expect("scoped root must resolve").credentials.access_key,
            scoped_root.access_key
        );

        let (none_in_b, none_valid) = with_scoped_root_credentials(None, iam_sys.check_key(&ambient_root.access_key))
            .await
            .expect("check_key should succeed cleanly");
        assert!(
            none_in_b.is_none() && !none_valid,
            "empty scoped root credentials must fail closed instead of falling back to ambient root"
        );
    }

    #[tokio::test]
    async fn scoped_root_controls_service_account_parent_inheritance() {
        let _ = init_global_action_credentials(Some("ambient-policy-root".to_owned()), Some("ambient-policy-secret".to_owned()));
        let ambient_root = crate::root_credentials::credentials().expect("ambient root initialized");
        let scoped_root = Credentials {
            access_key: "scoped-policy-root-b".to_owned(),
            secret_key: "scoped-policy-secret-b".to_owned(),
            status: ACCOUNT_ON.to_owned(),
            ..Default::default()
        };
        let iam_sys = IamSys::new(IamCache::new(StsTestMockStore::new(true)).await.expect("initialize IAM"));
        let groups = None;
        let conditions = HashMap::new();
        with_scoped_root_credentials(Some(scoped_root.clone()), async {
            assert!(crate::is_root_access_key(&scoped_root.access_key));
            assert!(!crate::is_root_access_key(&ambient_root.access_key));
            for (parent, expected_owner) in [(&scoped_root.access_key, true), (&ambient_root.access_key, false)] {
                let claims = HashMap::from([
                    ("parent".to_owned(), Value::String(parent.clone())),
                    (iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_owned())),
                ]);
                let args = Args {
                    account: "derived-policy-caller",
                    groups: &groups,
                    action: Action::AdminAction(AdminAction::ConfigUpdateAdminAction),
                    bucket: "",
                    object: "",
                    conditions: &conditions,
                    is_owner: false,
                    claims: &claims,
                    deny_only: false,
                };
                let prepared = iam_sys.prepare_service_account_auth(&args, parent).await;
                assert_eq!(
                    matches!(prepared.mode, PreparedIamMode::ServiceAccount { is_owner: true, .. }),
                    expected_owner,
                    "only this server's root-derived account may inherit owner authority"
                );
            }
        })
        .await;
    }
}
