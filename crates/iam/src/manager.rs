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

mod policy_snapshot;

pub use policy_snapshot::UserPolicySnapshot;

use crate::error::{Error, Result, is_err_config_not_found, is_err_undecodable, undecodable};
use crate::is_iam_first_cluster_node_local;
use crate::sys::{
    get_claims_from_token_with_secret, get_claims_from_token_with_secret_allow_expired,
    get_claims_from_token_with_secret_allow_missing_exp,
};
use crate::{
    cache::{Cache, CacheEntity, CacheState, LockedCache, MutationLockState},
    error::{Error as IamError, is_err_no_such_group, is_err_no_such_policy, is_err_no_such_user},
    storage_api::local_edit_stamp,
    store::{
        DeletedRecord, GroupChange, GroupEdit, GroupInfo, MappedPolicy, RegularUserWrite, Store, UserType, WriteOrder,
        mapping_rank,
        object::{IAM_CONFIG_PREFIX, validate_iam_policy_name},
        order_edit, order_write,
    },
    sys::{
        MAX_SVCSESSION_POLICY_SIZE, SESSION_POLICY_NAME, SESSION_POLICY_NAME_EXTRACTED, SITE_REPLICATOR_CLAIM,
        SITE_REPLICATOR_SERVICE_ACCOUNT, STATUS_DISABLED, STATUS_ENABLED, UpdateServiceAccountOpts,
    },
};
use futures::future::join_all;
use rustfs_credentials::{Credentials, EMBEDDED_POLICY_TYPE, INHERITED_POLICY_TYPE};
use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq, GroupDesc};
use rustfs_policy::{
    arn::ARN,
    auth::{self, UserIdentity, is_secret_key_valid, jwt_sign},
    format::Format,
    policy::{Policy, PolicyDoc, canonical_policy_json, default::DEFAULT_POLICIES, iam_policy_claim_name_sa},
};
use rustfs_utils::{get_env_opt_str, path::path_join_buf};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::sync::atomic::{AtomicU8, AtomicU64};
use std::{
    collections::{BTreeSet, HashMap, HashSet},
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicI64, Ordering},
    },
    time::{Duration, Instant},
};
use time::OffsetDateTime;
use tokio::{
    select,
    sync::{
        OwnedMutexGuard, mpsc,
        mpsc::{Receiver, Sender},
    },
};
use tracing::warn;
use tracing::{debug, error};

const EVENT_USER_UPDATE_EXISTING: &str = "iam.user.update_existing";
const LOG_COMPONENT_IAM: &str = "iam";
pub(crate) const LOG_SUBSYSTEM_USERS: &str = "users";

const IAM_FORMAT_FILE: &str = "format.json";
const IAM_FORMAT_VERSION_1: i32 = 1;
#[cfg(not(test))]
const INITIAL_LOAD_RETRY_DELAY: Duration = Duration::from_secs(1);
#[cfg(test)]
const INITIAL_LOAD_RETRY_DELAY: Duration = Duration::from_millis(1);
#[cfg(not(test))]
const TEMP_USER_PERSISTENCE_VERIFY_RETRY_DELAY: Duration = Duration::from_millis(200);
#[cfg(test)]
const TEMP_USER_PERSISTENCE_VERIFY_RETRY_DELAY: Duration = Duration::from_millis(1);
const TEMP_USER_PERSISTENCE_VERIFY_MAX_RETRIES: usize = 5;

#[derive(Serialize, Deserialize)]
struct IAMFormat {
    version: i32,
}

impl IAMFormat {
    fn new_version_1() -> Self {
        IAMFormat {
            version: IAM_FORMAT_VERSION_1,
        }
    }
}

fn get_iam_format_file_path() -> String {
    path_join_buf(&[&IAM_CONFIG_PREFIX, IAM_FORMAT_FILE])
}

#[repr(u8)]
#[derive(Debug, PartialEq)]
pub enum IamState {
    Uninitialized = 0,
    Loading = 1,
    Ready = 2,
    Error = 3,
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static GROUP_REFRESH_BARRIER: Arc<(tokio::sync::Notify, tokio::sync::Notify)>;
}

pub struct IamCache<T> {
    pub cache: Cache,
    pub api: T,
    pub state: Arc<AtomicU8>,
    pub loading: Arc<AtomicBool>,
    pub roles: HashMap<ARN, Vec<String>>,
    pub send_chan: Sender<i64>,
    pub last_timestamp: AtomicI64,
    pub sync_failures: AtomicU64,
    pub sync_successes: AtomicU64,
    pub last_sync_duration_millis: AtomicU64,
}

#[derive(Debug, Clone, Copy, Default)]
pub struct IamSyncMetricsSnapshot {
    pub last_sync_duration_millis: u64,
    pub since_last_sync_millis: u64,
    pub sync_failures: u64,
    pub sync_successes: u64,
}

// A virtual OIDC parent has no durable regular identity to collide with.
pub(crate) fn is_virtual_parent_id(name: &str) -> bool {
    name.len() == 43
        && base64_simd::URL_SAFE_NO_PAD
            .decode_to_vec(name.as_bytes())
            .is_ok_and(|bytes| bytes.len() == 32)
}

pub(crate) fn external_derived_identity(identity: &UserIdentity, kind: UserType) -> bool {
    let parent = &identity.credentials.parent_user;
    let claims = identity.credentials.claims_or_empty();
    crate::is_root_access_key(parent)
        || is_virtual_parent_id(parent)
        || crate::sys::is_verified_federated_service_account(claims, parent)
        || (kind == UserType::Sts && crate::sys::is_rustfs_oidc_claims(claims))
}

impl<T> IamCache<T>
where
    T: Store,
{
    async fn verify_temp_user_persistence(&self, access_key: &str) -> Result<UserIdentity> {
        for attempt in 0..=TEMP_USER_PERSISTENCE_VERIFY_MAX_RETRIES {
            match self.api.load_user_identity(access_key, UserType::Sts).await {
                Ok(u) => return Ok(u),
                Err(err)
                    if attempt < TEMP_USER_PERSISTENCE_VERIFY_MAX_RETRIES
                        && (is_err_no_such_user(&err) || is_err_config_not_found(&err)) =>
                {
                    warn!(
                        access_key,
                        attempt = attempt + 1,
                        max_retries = TEMP_USER_PERSISTENCE_VERIFY_MAX_RETRIES,
                        error = ?err,
                        "temporary IAM user not yet visible after save; retrying persistence verification"
                    );
                    tokio::time::sleep(TEMP_USER_PERSISTENCE_VERIFY_RETRY_DELAY).await;
                }
                Err(err) => return Err(err),
            }
        }

        unreachable!("temp-user persistence verification loop should return on success or terminal error")
    }

    /// Create a new IAM system instance
    /// # Arguments
    /// * `api` - The storage backend implementing the Store trait
    ///
    /// # Returns
    /// An Arc-wrapped instance of IamSystem
    pub(crate) async fn new(api: T) -> Result<Arc<Self>> {
        let (sender, receiver) = mpsc::channel::<i64>(100);

        let sys = Arc::new(Self {
            api,
            cache: Cache::default(),
            state: Arc::new(AtomicU8::new(IamState::Uninitialized as u8)),
            loading: Arc::new(AtomicBool::new(false)),
            send_chan: sender,
            roles: HashMap::new(),
            last_timestamp: AtomicI64::new(0),
            sync_failures: AtomicU64::new(0),
            sync_successes: AtomicU64::new(0),
            last_sync_duration_millis: AtomicU64::new(0),
        });

        sys.clone().init(receiver).await?;
        Ok(sys)
    }

    /// Initialize the IAM system
    async fn init(self: Arc<Self>, receiver: Receiver<i64>) -> Result<()> {
        self.state.store(IamState::Loading as u8, Ordering::SeqCst);
        // Ensure the IAM format file is persisted first
        self.clone().save_iam_formatter().await?;

        // Critical: Load all existing users/policies into memory cache
        const MAX_RETRIES: usize = 3;
        let mut load_error = None;
        for attempt in 0..MAX_RETRIES {
            if let Err(e) = self.clone().load().await {
                if attempt == MAX_RETRIES - 1 {
                    self.state.store(IamState::Error as u8, Ordering::SeqCst);
                    warn!(
                        attempts = MAX_RETRIES,
                        error = ?e,
                        "IAM initial load failed"
                    );
                    load_error = Some(e);
                } else {
                    warn!(attempt = attempt + 1, max_attempts = MAX_RETRIES, "IAM load retry scheduled");
                    tokio::time::sleep(INITIAL_LOAD_RETRY_DELAY).await;
                }
            } else {
                break;
            }
        }

        if let Some(err) = load_error {
            return Err(err);
        }

        self.state.store(IamState::Ready as u8, Ordering::SeqCst);
        debug!(state = "ready", "IAM manager ready");

        // Background ticker for synchronization
        // Check if environment variable is set
        let skip_background_task = get_env_opt_str("RUSTFS_SKIP_BACKGROUND_TASK").is_some();

        if !skip_background_task {
            let total_drives = self.api.total_cluster_drives();
            let (period, first_delay) = if total_drives >= 256 {
                let jitter_secs = rand::random::<u64>() % 180;
                (Duration::from_secs(300), Duration::from_secs(180 + jitter_secs))
            } else {
                (Duration::from_secs(120), Duration::from_secs(120))
            };
            // Background thread starts periodic updates or receives signal updates.
            // Use `interval_at(now + first_delay, period)` so startup does not immediately
            // fire a duplicate `load_all()` on tick 0 right after `init()` just loaded.
            tokio::spawn({
                let s = Arc::clone(&self);
                async move {
                    let ticker = tokio::time::interval_at(tokio::time::Instant::now() + first_delay, period);
                    tokio::pin!(ticker, receiver);
                    loop {
                        select! {
                            _ = ticker.tick() => {
                                debug!(source = "ticker", "IAM reload tick");
                                if let Err(err) =s.clone().load().await{
                                    warn!(source = "ticker", error = ?err, "IAM reload failed");
                                }
                            },
                            i = receiver.recv() => {
                                debug!(source = "receiver", "IAM reload signal received");
                                match i {
                                    Some(t) => {
                                        let last = s.last_timestamp.load(Ordering::Relaxed);
                                        if last <= t {
                                            debug!(source = "receiver", "IAM reload accepted");
                                            if let Err(err) =s.clone().load().await{
                                                warn!(source = "receiver", error = ?err, "IAM reload failed");
                                            }
                                            ticker.reset();
                                        }
                                    },
                                    None => return,
                                }
                            }
                        }
                    }
                }
            });
        }

        Ok(())
    }

    /// Check if IAM system is ready
    pub fn is_ready(&self) -> bool {
        self.state.load(Ordering::SeqCst) == IamState::Ready as u8
    }

    async fn _notify(&self) {
        self.send_chan.send(OffsetDateTime::now_utc().unix_timestamp()).await.unwrap();
    }

    async fn load(self: Arc<Self>) -> Result<()> {
        let started_at = std::time::Instant::now();
        match self.api.load_all(&self.cache).await {
            Ok(()) => {
                self.last_timestamp
                    .store(OffsetDateTime::now_utc().unix_timestamp(), Ordering::Relaxed);
                self.sync_successes.fetch_add(1, Ordering::Relaxed);
                self.last_sync_duration_millis
                    .store(started_at.elapsed().as_millis().min(u128::from(u64::MAX)) as u64, Ordering::Relaxed);
                Ok(())
            }
            Err(err) => {
                self.sync_failures.fetch_add(1, Ordering::Relaxed);
                Err(err)
            }
        }
    }

    pub fn sync_metrics_snapshot(&self) -> IamSyncMetricsSnapshot {
        let now_secs = OffsetDateTime::now_utc().unix_timestamp();
        let last_sync_secs = self.last_timestamp.load(Ordering::Relaxed);
        let since_last_sync_millis = if last_sync_secs > 0 && now_secs >= last_sync_secs {
            ((now_secs - last_sync_secs) as u64).saturating_mul(1000)
        } else {
            0
        };

        IamSyncMetricsSnapshot {
            last_sync_duration_millis: self.last_sync_duration_millis.load(Ordering::Relaxed),
            since_last_sync_millis,
            sync_failures: self.sync_failures.load(Ordering::Relaxed),
            sync_successes: self.sync_successes.load(Ordering::Relaxed),
        }
    }

    pub async fn load_user(&self, access_key: &str) -> Result<()> {
        let sts_mutation_lock = self.cache.sts_account_mutation_lock(access_key);
        let _sts_mutation_guard = sts_mutation_lock.lock().await;
        let _policies = self.cache.policy_edit.read().await;
        let mut users_map: HashMap<String, UserIdentity> = HashMap::new();
        let mut user_policy_map = HashMap::new();
        let mut sts_users_map = HashMap::new();
        let mut sts_policy_map = HashMap::new();
        let mut policy_docs_map = HashMap::new();

        match self.api.load_user(access_key, UserType::Svc, &mut users_map).await {
            Ok(()) => {}
            Err(err) if is_err_no_such_user(&err) => {}
            Err(err) => return Err(err),
        }

        let parent_user = users_map.get(access_key).map(|svc| svc.credentials.parent_user.clone());

        if let Some(parent_user) = parent_user.as_deref() {
            match self.api.load_user(parent_user, UserType::Reg, &mut users_map).await {
                Ok(()) => {}
                Err(err) if is_err_no_such_user(&err) => {}
                Err(err) => return Err(err),
            }
            let _ = self
                .api
                .load_mapped_policy(parent_user, UserType::Reg, false, &mut user_policy_map)
                .await;
        } else {
            match self.api.load_user(access_key, UserType::Reg, &mut users_map).await {
                Ok(()) => {}
                Err(err) if is_err_no_such_user(&err) => {}
                Err(err) => return Err(err),
            }
            if users_map.contains_key(access_key) {
                let _ = self
                    .api
                    .load_mapped_policy(access_key, UserType::Reg, false, &mut user_policy_map)
                    .await;
            }

            match self.api.load_user(access_key, UserType::Sts, &mut sts_users_map).await {
                Ok(()) => {}
                Err(err) if is_err_no_such_user(&err) => {}
                Err(err) => return Err(err),
            }

            let has_sts_user = sts_users_map.get(access_key);

            if let Some(parent) = has_sts_user.map(|sts| sts.credentials.parent_user.clone()) {
                let _ = self
                    .api
                    .load_mapped_policy(&parent, UserType::Sts, false, &mut sts_policy_map)
                    .await;

                if let Some(plc) = sts_policy_map.get(&parent) {
                    for p in plc.to_slice().iter() {
                        if !policy_docs_map.contains_key(p) {
                            let _ = self.api.load_policy_doc(p, &mut policy_docs_map).await;
                        }
                    }
                }
            }
        }

        for plc in user_policy_map.values() {
            for p in plc.to_slice().iter() {
                if !policy_docs_map.contains_key(p) {
                    let _ = self.api.load_policy_doc(p, &mut policy_docs_map).await;
                }
            }
        }

        if users_map.is_empty()
            && user_policy_map.is_empty()
            && sts_users_map.is_empty()
            && sts_policy_map.is_empty()
            && policy_docs_map.is_empty()
        {
            return Ok(());
        }

        // An authentication lookup can reach storage before LoadUser.
        let owner = parent_user.as_deref().unwrap_or(access_key);
        self.publish_user_load(users_map.get(owner).map(|user| (owner, user)), |cache, now| {
            for (key, user) in users_map.iter() {
                cache.add_or_update_user(key, user, now);
            }
            for (key, user_policy) in user_policy_map.iter() {
                cache.add_or_update_user_policy(key, user_policy, now);
            }
            for (key, sts_user) in sts_users_map.iter() {
                cache.add_or_update_sts_account(key, sts_user, now);
            }
            for (key, sts_policy) in sts_policy_map.iter() {
                cache.add_or_update_sts_policy(key, sts_policy, now);
            }
            for (key, policy_doc) in policy_docs_map.iter() {
                cache.add_or_update_policy_doc(key, policy_doc, now);
            }
        })
        .await
    }

    #[tracing::instrument(level = "debug", skip(self))]
    async fn save_iam_formatter(self: Arc<Self>) -> Result<()> {
        let path = get_iam_format_file_path();

        let iam_fmt: Format = match self.api.load_iam_config(&path).await {
            Ok(v) => v,
            Err(err) => {
                if !is_err_config_not_found(&err) {
                    return Err(err);
                }

                Format::default()
            }
        };

        if iam_fmt.version >= IAM_FORMAT_VERSION_1 {
            return Ok(());
        }

        if !is_iam_first_cluster_node_local().await {
            return Ok(());
        }

        self.api.save_iam_config(IAMFormat::new_version_1(), path).await
    }
    /// Current built-in IAM group membership, independent of credential snapshots.
    pub fn user_group_memberships(&self, name: &str) -> Vec<String> {
        self.cache
            .snapshot()
            .user_group_memberships
            .get(name)
            .map(|groups| groups.iter().cloned().collect())
            .unwrap_or_default()
    }

    pub async fn get_user(&self, access_key: &str) -> Option<UserIdentity> {
        let cache = self.cache.snapshot();
        cache
            .users
            .get(access_key)
            .cloned()
            .or_else(|| cache.sts_accounts.get(access_key).cloned())
    }

    pub async fn get_mapped_policy(&self, name: &str, is_group: bool) -> Option<MappedPolicy> {
        let cache = self.cache.snapshot();
        if is_group {
            cache.group_policies.get(name).cloned()
        } else {
            cache.user_policies.get(name).cloned()
        }
    }

    /// The cached mapping record for one user or group, looked up in the same
    /// cache partition `policy_db_set` writes it to (group / STS / regular+service
    /// user). `None` when no mapping is stored.
    pub async fn get_mapped_policy_record(&self, name: &str, user_type: UserType, is_group: bool) -> Option<MappedPolicy> {
        let cache = self.cache.snapshot();
        if is_group {
            cache.group_policies.get(name).cloned()
        } else if user_type == UserType::Sts {
            cache.sts_policies.get(name).cloned()
        } else {
            cache.user_policies.get(name).cloned()
        }
    }

    /// The cached group record (members, status, own timestamp) without the
    /// mapped-policy overlay `get_group_description` applies. `None` when the
    /// group does not exist.
    pub async fn get_group_info(&self, name: &str) -> Option<GroupInfo> {
        self.cache.snapshot().groups.get(name).cloned()
    }

    pub async fn get_policy(&self, name: &str) -> Result<Policy> {
        if name.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let policies = MappedPolicy::new(name).to_slice();
        let cache = self.cache.snapshot();
        let policy_docs = Arc::clone(&cache.policy_docs);
        drop(cache);

        let mut to_merge = Vec::new();
        for policy in policies {
            if policy.is_empty() {
                continue;
            }

            let v = policy_docs.get(&policy).cloned().ok_or(Error::NoSuchPolicy)?;

            to_merge.push(v.policy);
        }

        if to_merge.is_empty() {
            return Err(Error::NoSuchPolicy);
        }

        Ok(Policy::merge_policies(to_merge))
    }

    pub async fn get_policy_doc(&self, name: &str) -> Result<PolicyDoc> {
        validate_iam_policy_name(name)?;

        self.cache
            .snapshot()
            .policy_docs
            .get(name)
            .cloned()
            .ok_or(Error::NoSuchPolicy)
    }

    /// Reports whether `name` is a stored policy, consulting storage on a cache miss.
    ///
    /// Unlike [`Self::merge_policies`], which drops names whose load fails, only a confirmed
    /// `NoSuchPolicy` yields `false`; storage and decode errors are returned so callers that skip
    /// absent policies can fail closed instead of mistaking an unreadable policy for a missing one.
    pub async fn policy_exists(&self, name: &str) -> Result<bool> {
        if name.is_empty() {
            return Err(Error::InvalidArgument);
        }
        if validate_iam_policy_name(name).is_err() {
            return Ok(false);
        }
        if self.cache.snapshot().policy_docs.contains_key(name) {
            return Ok(true);
        }

        let mut m = HashMap::new();
        match self.api.load_policy_doc(name, &mut m).await {
            Ok(()) => Ok(true),
            Err(err) if is_err_no_such_policy(&err) => Ok(false),
            Err(err) => Err(err),
        }
    }

    pub async fn delete_policy(&self, name: &str, is_from_notify: bool) -> Result<()> {
        self.delete_policy_unless_newer(name, is_from_notify, None).await.map(|_| ())
    }

    /// `source` is the time of a replicated deletion. Returns when the policy was deleted, or nothing if it stays because
    /// it was edited after that.
    pub(crate) async fn delete_policy_unless_newer(
        &self,
        name: &str,
        is_from_notify: bool,
        source: Option<OffsetDateTime>,
    ) -> Result<Option<OffsetDateTime>> {
        if !is_from_notify && self.api.distributed() {
            // A delayed eviction must preserve any replacement already stored
            // and acknowledged by a newer writer.
            self.policy_notification_handler(name).await?;
            return Ok(Some(OffsetDateTime::now_utc()));
        }
        validate_iam_policy_name(name)?;
        let _policies = self.cache.policy_edit.read().await;

        let _mutation_guard = if is_from_notify {
            Some(self.cache.policy_mutation_lock().lock().await)
        } else {
            None
        };
        let stored = self.cache.snapshot().policy_docs.get(name).and_then(|doc| doc.update_date);
        if source.is_some() && matches!(order_write(stored, source), WriteOrder::Superseded(_)) {
            return Ok(None);
        }

        let mut removed_at = None;
        if is_from_notify {
            let cache = self.cache.snapshot();
            let user_policy_cache = Arc::clone(&cache.user_policies);
            let group_policy_cache = Arc::clone(&cache.group_policies);
            let users_cache = Arc::clone(&cache.users);

            let mut users = Vec::new();
            let mut stale_user_policies = Vec::new();
            user_policy_cache.iter().for_each(|(k, v)| {
                if !users_cache.contains_key(k) {
                    stale_user_policies.push(k.to_owned());
                    return;
                }

                if v.policy_set().contains(name) {
                    users.push(k.to_owned());
                }
            });

            let mut groups = Vec::new();
            group_policy_cache.iter().for_each(|(k, v)| {
                if v.policy_set().contains(name) {
                    groups.push(k.to_owned());
                }
            });

            if !stale_user_policies.is_empty() {
                self.cache.with_write_lock(|cache| {
                    let now = OffsetDateTime::now_utc();
                    for user in stale_user_policies.iter() {
                        cache.delete_user_policy(user, now);
                    }
                });
            }

            if !users.is_empty() || !groups.is_empty() {
                return Err(Error::PolicyInUse);
            }

            let deleted = match source {
                Some(source) => self.api.delete_policy_doc_at(name, source).await,
                None => self.api.take_policy_doc(name).await.map(|changed_at| {
                    removed_at = changed_at;
                    true
                }),
            };
            if matches!(deleted, Ok(false)) {
                // Another node has stored a newer document that is not in this cache yet.
                return Ok(None);
            }
            if let Err(err) = deleted {
                // A real backend failure (disk IO, insufficient quorum, etc.) means the on-disk
                // policy was NOT removed: propagate the error so callers do not report a phantom
                // success and evict a policy that is still persisted (it would reappear on the
                // next full IAM reload).
                if !is_err_no_such_policy(&err) {
                    return Err(err);
                }

                // NoSuchPolicy means the doc is already gone on the backend; treat the delete as
                // idempotently successful and fall through to evict any stale cache entry below.
            }
        }

        // A peer that has the document keeps it unless the deletion is later.
        let deleted_at = source.unwrap_or_else(|| local_edit_stamp(stored.max(removed_at)));
        self.cache.delete_policy_doc(name, OffsetDateTime::now_utc());
        if is_from_notify {
            self.cache
                .remember_deletion(DeletedRecord::Policy(name.to_owned()), deleted_at);
        }

        Ok(Some(deleted_at))
    }

    pub async fn set_policy(&self, name: &str, policy: Policy) -> Result<OffsetDateTime> {
        self.write_policy(name, policy, None).await
    }

    /// [`Self::set_policy`] stamping the document with `updated_at` instead
    /// of the local clock.
    ///
    /// A site-replication receiver passes the edit's source time: the next
    /// incoming revision is judged against the stored `UpdateDate`, so a
    /// local stamp would reject a newer source edit that was merely delivered
    /// later (backlog#2291). The returned stamp is the one persisted.
    pub async fn set_policy_at(&self, name: &str, policy: Policy, updated_at: OffsetDateTime) -> Result<OffsetDateTime> {
        self.write_policy(name, policy, Some(updated_at)).await
    }

    async fn write_policy(&self, name: &str, policy: Policy, source: Option<OffsetDateTime>) -> Result<OffsetDateTime> {
        validate_iam_policy_name(name)?;
        let _policies = self.cache.policy_edit.read().await;
        if policy.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let _mutation_guard = self.cache.policy_mutation_lock().lock().await;
        let cached = self.cache.snapshot().policy_docs.get(name).cloned();
        let deleted_at = self.cache.deletion_ahead(&DeletedRecord::Policy(name.to_owned()));
        let policy_doc = self
            .api
            .edit_policy_doc(name, policy, source, deleted_at, cached.as_ref())
            .await?;

        self.cache
            .add_or_update_policy_doc(name, &policy_doc, OffsetDateTime::now_utc());

        Ok(policy_doc.update_date.unwrap_or_else(OffsetDateTime::now_utc))
    }

    pub async fn list_policies(&self, bucket_name: &str) -> Result<HashMap<String, Policy>> {
        let documents = self.cache.policy_edit.read().await;
        let mut m = HashMap::new();

        self.api.load_policy_docs(&mut m).await?;
        set_default_canned_policies(&mut m);

        let policy_docs_cache = CacheEntity::new(m.clone());

        self.cache
            .with_write_lock(|cache| cache.replace_policy_docs(policy_docs_cache));
        drop(documents);

        let items: Vec<_> = m.into_iter().map(|(k, v)| (k, v.policy)).collect();

        let futures: Vec<_> = items.iter().map(|(_, policy)| policy.match_resource(bucket_name)).collect();

        let results = join_all(futures).await;

        let filtered = items
            .into_iter()
            .zip(results)
            .filter_map(|((k, policy), matches)| {
                if bucket_name.is_empty() || matches {
                    Some((k, policy))
                } else {
                    None
                }
            })
            .collect();

        Ok(filtered)
    }

    /// Backward-compatible misspelling retained until the next breaking release.
    #[deprecated(
        since = "1.0.0",
        note = "use list_policies instead; this alias will be removed in the next breaking release"
    )]
    pub async fn list_polices(&self, bucket_name: &str) -> Result<HashMap<String, Policy>> {
        self.list_policies(bucket_name).await
    }

    /// Resolve every applicable mapping, including group cache misses when the user
    /// already has a direct policy. A failed read cannot become an implicit denial.
    pub(crate) async fn policy_db_get_checked(&self, name: &str, groups: &Option<Vec<String>>) -> Result<Vec<String>> {
        if name.is_empty() {
            return Err(Error::InvalidArgument);
        }
        let (mut policies, _) = self.policy_db_get_internal(name, false, false).await?;
        if let Some(groups) = groups {
            for group in groups {
                match self.policy_db_get_internal(group, true, false).await {
                    Ok((group_policies, _)) => policies.extend(group_policies),
                    Err(error) if is_err_no_such_group(&error) => {}
                    Err(error) => return Err(error),
                }
            }
        }
        policies.sort_unstable();
        policies.dedup();
        Ok(policies)
    }

    /// Resolve all named documents or return the original read/validation error.
    pub(crate) async fn merge_policies_checked(&self, names: &[String]) -> Result<Policy> {
        let documents = Arc::clone(&self.cache.snapshot().policy_docs);
        let mut loaded = HashMap::new();
        let mut policies = Vec::with_capacity(names.len());
        for name in names {
            if name.is_empty() {
                return Err(Error::InvalidArgument);
            }
            let document = match documents.get(name) {
                Some(document) => document.clone(),
                None => {
                    self.api.load_policy_doc(name, &mut loaded).await?;
                    loaded.get(name).cloned().ok_or(Error::NoSuchPolicy)?
                }
            };
            document.policy.validate()?;
            policies.push(document.policy);
        }
        // Loaded documents belong to this evaluation. A policy update published
        // while storage reads were pending must remain authoritative in the cache.
        Ok(Policy::merge_policies(policies))
    }

    pub async fn merge_policies(&self, name: &str) -> (String, Policy) {
        let mut policies = Vec::new();
        let mut to_merge = Vec::new();
        let mut miss_policies = Vec::new();
        let cache = self.cache.snapshot();
        let policy_docs = Arc::clone(&cache.policy_docs);
        drop(cache);

        for policy in name.split(',') {
            if policy.is_empty() {
                continue;
            }

            if let Some(v) = policy_docs.get(policy) {
                policies.push(policy.to_string());
                to_merge.push(v.policy.clone());
            } else {
                miss_policies.push(policy);
            }
        }

        if !miss_policies.is_empty() {
            let _policies = self.cache.policy_edit.read().await;
            let mut m = HashMap::new();
            for policy in miss_policies {
                let _ = self.api.load_policy_doc(policy, &mut m).await;
            }

            self.cache.with_write_lock(|cache| {
                let now = OffsetDateTime::now_utc();
                for (k, v) in m.iter() {
                    cache.add_or_update_policy_doc(k, v, now);
                    policies.push(k.clone());
                    to_merge.push(v.policy.clone());
                }
            });
        }

        let joined = if policies.len() == 1 {
            policies.pop().unwrap_or_default()
        } else {
            policies.join(",")
        };
        (joined, Policy::merge_policies(to_merge))
    }

    pub async fn list_policy_docs(&self, bucket_name: &str) -> Result<HashMap<String, PolicyDoc>> {
        let documents = self.cache.policy_edit.read().await;
        let mut m = HashMap::new();

        self.api.load_policy_docs(&mut m).await?;
        set_default_canned_policies(&mut m);

        let policy_docs_cache = CacheEntity::new(m.clone());

        self.cache
            .with_write_lock(|cache| cache.replace_policy_docs(policy_docs_cache));
        drop(documents);

        let items: Vec<_> = m.into_iter().collect();

        let futures: Vec<_> = items
            .iter()
            .map(|(_, policy_doc)| policy_doc.policy.match_resource(bucket_name))
            .collect();

        let results = join_all(futures).await;

        let filtered = items
            .into_iter()
            .zip(results)
            .filter_map(|((k, policy_doc), matches)| {
                if bucket_name.is_empty() || matches {
                    Some((k, policy_doc))
                } else {
                    None
                }
            })
            .collect();

        Ok(filtered)
    }

    pub async fn list_policy_docs_internal(&self, bucket_name: &str) -> Result<HashMap<String, PolicyDoc>> {
        let cache = self.cache.snapshot();
        let items: Vec<_> = cache.policy_docs.iter().map(|(k, v)| (k.clone(), v.clone())).collect();

        let futures: Vec<_> = items
            .iter()
            .map(|(_, policy_doc)| policy_doc.policy.match_resource(bucket_name))
            .collect();

        let results = join_all(futures).await;

        let ret = items
            .into_iter()
            .zip(results)
            .filter_map(|((k, policy_doc), matches)| {
                if bucket_name.is_empty() || matches {
                    Some((k, policy_doc))
                } else {
                    None
                }
            })
            .collect();

        Ok(ret)
    }

    pub async fn list_temp_accounts(&self, access_key: &str) -> Result<Vec<UserIdentity>> {
        let cache = self.cache.snapshot();
        let users = Arc::clone(&cache.users);
        let mut user_exists = false;
        let mut ret = Vec::new();

        for v in users.values() {
            let is_derived = v.credentials.is_service_account() || v.credentials.is_temp();

            if !is_derived && v.credentials.access_key.as_str() == access_key {
                user_exists = true;
            } else if is_derived && v.credentials.parent_user == access_key {
                user_exists = true;
                if v.credentials.is_temp() && !v.credentials.is_service_account() {
                    let mut u = v.clone();
                    u.credentials.secret_key = String::new();
                    u.credentials.session_token = String::new();

                    ret.push(u);
                }
            }
        }

        let sts_accounts = Arc::clone(&cache.sts_accounts);
        for v in sts_accounts.values() {
            if v.credentials.parent_user == access_key {
                user_exists = true;
                if v.credentials.is_temp() && !v.credentials.is_service_account() {
                    let mut u = v.clone();
                    u.credentials.secret_key = String::new();
                    u.credentials.session_token = String::new();

                    ret.push(u);
                }
            }
        }

        if !user_exists {
            return Err(Error::NoSuchUser(access_key.to_string()));
        }

        Ok(ret)
    }

    /// Callers must fence this local-only operation against topology and site changes.
    pub(crate) async fn revoke_local_oidc_sessions(
        &self,
        provider: &str,
        parent: &str,
        mut revoked: Option<&mut Vec<String>>,
    ) -> Result<()> {
        if provider.is_empty() || parent.is_empty() {
            return Err(Error::InvalidArgument);
        }
        // Retain the original immutable session set, not a list of reusable access keys.
        let sessions = Arc::clone(&self.cache.snapshot().sts_accounts);
        for (key, session) in sessions.iter() {
            let original = &session.credentials;
            if original.parent_user != parent
                || !original.is_temp()
                || original.is_service_account()
                || !crate::sys::oidc_provider_matches(original, provider)
            {
                continue;
            }
            let deleted = self.remove_sts_if_current(key, session).await?;
            if deleted && let Some(keys) = &mut revoked {
                keys.push(key.clone());
            }
        }
        Ok(())
    }

    pub(crate) async fn remove_sts_if_current(&self, key: &str, session: &UserIdentity) -> Result<bool> {
        let original = &session.credentials;
        let lock = self.cache.sts_account_mutation_lock(key);
        let _guard = lock.lock().await;
        // A successor with the same access key is never a member of the original batch.
        let current = match self.api.load_user_identity(key, UserType::Sts).await {
            Ok(user) => user,
            Err(error) if is_err_no_such_user(&error) => return Ok(false),
            Err(error) => return Err(error),
        };
        use subtle::ConstantTimeEq as _;
        if !bool::from(
            current
                .credentials
                .session_token
                .as_bytes()
                .ct_eq(original.session_token.as_bytes()),
        ) || !bool::from(
            current
                .credentials
                .secret_key
                .as_bytes()
                .ct_eq(original.secret_key.as_bytes()),
        ) || current.sts_generation != session.sts_generation
            || current.credentials.parent_user != original.parent_user
            || current.credentials.access_key != key
            || current.credentials.is_service_account()
        {
            return Ok(false);
        }
        let deleted = self.remove_identity_locked(key, UserType::Sts).await?;
        Ok(deleted)
    }

    pub async fn list_sts_accounts(&self, access_key: &str) -> Result<Vec<Credentials>> {
        Ok(self.list_sts_accounts_matching(|parent| !access_key.is_empty() && parent == access_key))
    }

    pub(crate) fn list_sts_accounts_matching(&self, matches_parent: impl Fn(&str) -> bool) -> Vec<Credentials> {
        let cache = self.cache.snapshot();
        let sts_accounts = Arc::clone(&cache.sts_accounts);
        sts_accounts
            .values()
            .filter_map(|x| {
                if matches_parent(&x.credentials.parent_user) && x.credentials.is_temp() && !x.credentials.is_service_account() {
                    let mut c = x.credentials.clone();
                    c.secret_key = String::new();
                    c.session_token = String::new();
                    return Some(c);
                }

                None
            })
            .collect()
    }

    pub async fn list_service_accounts(&self, access_key: &str) -> Result<Vec<Credentials>> {
        Ok(self.list_service_accounts_matching(|parent| !access_key.is_empty() && parent == access_key))
    }

    pub(crate) fn list_service_accounts_matching(&self, matches_parent: impl Fn(&str) -> bool) -> Vec<Credentials> {
        let cache = self.cache.snapshot();
        let users = Arc::clone(&cache.users);
        users
            .values()
            .filter_map(|x| {
                if matches_parent(&x.credentials.parent_user) && x.credentials.is_service_account() {
                    let mut c = x.credentials.clone();
                    c.secret_key = String::new();
                    c.session_token = String::new();
                    return Some(c);
                }

                None
            })
            .collect()
    }

    /// create a service account and update cache
    pub async fn add_service_account(&self, cred: Credentials) -> Result<OffsetDateTime> {
        self.create_service_account(cred, None).await
    }

    /// [`Self::add_service_account`] stamping the identity with `updated_at`
    /// instead of the local clock; see [`Self::set_policy_at`] (backlog#2291).
    pub async fn add_service_account_at(&self, cred: Credentials, updated_at: OffsetDateTime) -> Result<OffsetDateTime> {
        self.create_service_account(cred, Some(updated_at)).await
    }

    pub(crate) async fn create_service_account(
        &self,
        cred: Credentials,
        source: Option<OffsetDateTime>,
    ) -> Result<OffsetDateTime> {
        if cred.access_key.is_empty() || cred.parent_user.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let _mutation_guard = self.cache.service_account_mutation_lock().lock().await;
        self.save_new_service_account_locked(cred, source).await
    }

    /// Order a cross-user issue with changes to either identity. Parent locks
    /// are acquired by name, then the service-account lock, then the caller's
    /// STS lock, matching user updates. Hold them through durable publication.
    pub(crate) async fn add_delegated_service_account(&self, cred: &Credentials, caller: &Credentials) -> Result<OffsetDateTime> {
        use subtle::ConstantTimeEq;

        let target = cred.parent_user.as_str();
        let principal = if caller.parent_user.is_empty() {
            caller.access_key.as_str()
        } else {
            caller.parent_user.as_str()
        };
        if target == principal || target == caller.access_key || crate::is_root_access_key(target) {
            return Err(Error::IAMActionNotAllowed);
        }
        let mut parents = [principal, target];
        parents.sort_unstable();
        let _first = self.cache.parent_mutation_lock(parents[0]).lock_owned().await;
        let _second = self.cache.parent_mutation_lock(parents[1]).lock_owned().await;
        let _service = self.cache.service_account_mutation_lock().lock().await;
        let _session = if !caller.session_token.is_empty() && !caller.is_service_account() {
            Some(self.cache.sts_account_mutation_lock(&caller.access_key).lock_owned().await)
        } else {
            None
        };

        let active_local_user = |user: &UserIdentity| {
            user.credentials.is_valid() && user.credentials.parent_user.is_empty() && user.credentials.session_token.is_empty()
        };
        let snapshot = self.cache.snapshot();
        if !snapshot.users.get(target).is_some_and(active_local_user) {
            return Err(Error::IAMActionNotAllowed);
        }
        let root = crate::root_credentials::credentials().ok_or(Error::IAMActionNotAllowed)?;
        let current = if caller.access_key == root.access_key {
            &root
        } else {
            &snapshot
                .users
                .get(&caller.access_key)
                .or_else(|| snapshot.sts_accounts.get(&caller.access_key))
                .ok_or(Error::IAMActionNotAllowed)?
                .credentials
        };
        if !current.is_valid()
            || current.parent_user != caller.parent_user
            || !bool::from(current.secret_key.as_bytes().ct_eq(caller.secret_key.as_bytes()))
            || !bool::from(current.session_token.as_bytes().ct_eq(caller.session_token.as_bytes()))
        {
            return Err(Error::IAMActionNotAllowed);
        }
        if !caller.parent_user.is_empty()
            && principal != root.access_key
            && !crate::sys::is_rustfs_oidc_claims(caller.claims_or_empty())
            && !snapshot.users.get(principal).is_some_and(active_local_user)
        {
            return Err(Error::IAMActionNotAllowed);
        }
        drop(snapshot);
        self.save_new_service_account_locked(cred.clone(), None).await
    }

    /// The caller holds the service-account mutation lock through cache publication. An account made here is later than its
    /// parent, which may have been made again after a deletion that took the earlier accounts along.
    async fn save_new_service_account_locked(&self, cred: Credentials, source: Option<OffsetDateTime>) -> Result<OffsetDateTime> {
        let cache = self.cache.snapshot();
        if cache.users.contains_key(&cred.access_key) || cache.sts_accounts.contains_key(&cred.access_key) {
            return Err(Error::AccessKeyAlreadyExists);
        }
        let parent_at = cache.users.get(&cred.parent_user).and_then(|parent| parent.update_at);
        drop(cache);
        let updated_at = source.unwrap_or_else(|| {
            let deleted_at = self
                .cache
                .deletion_ahead(&DeletedRecord::ServiceAccount(cred.access_key.clone()));
            local_edit_stamp(parent_at.max(deleted_at))
        });

        let mut u = UserIdentity::new(cred);
        u.update_at = Some(updated_at);

        self.api
            .save_derived_identity(&u.credentials.access_key, UserType::Svc, u.clone(), &self.cache, None)
            .await?;

        self.update_user_with_claims(&u.credentials.access_key, u.clone(), true)?;

        Ok(updated_at)
    }

    pub async fn update_service_account(&self, name: &str, opts: UpdateServiceAccountOpts) -> Result<OffsetDateTime> {
        self.update_service_account_inner(name, opts, None, false).await
    }

    /// [`Self::update_service_account`] stamping the identity with
    /// `updated_at` instead of the local clock; see [`Self::set_policy_at`]
    /// (backlog#2291).
    pub async fn update_service_account_at(
        &self,
        name: &str,
        opts: UpdateServiceAccountOpts,
        updated_at: OffsetDateTime,
    ) -> Result<OffsetDateTime> {
        self.update_service_account_inner(name, opts, Some(updated_at), false).await
    }

    /// Replicated service-account upsert with the source site's write stamp. A peer may apply a
    /// later edit or disable to an account whose expiration has already elapsed (or replay a
    /// timestamp-less expired record stamped with the local clock), so replicated writes bypass
    /// the past-expiration rejection that guards local administrative updates.
    pub async fn replicate_service_account_at(
        &self,
        name: &str,
        opts: UpdateServiceAccountOpts,
        updated_at: OffsetDateTime,
    ) -> Result<OffsetDateTime> {
        self.update_service_account_inner(name, opts, Some(updated_at), true).await
    }

    async fn update_service_account_inner(
        &self,
        name: &str,
        opts: UpdateServiceAccountOpts,
        source: Option<OffsetDateTime>,
        allow_past_expiration: bool,
    ) -> Result<OffsetDateTime> {
        let _mutation_guard = self.cache.service_account_mutation_lock().lock().await;
        let cache = self.cache.snapshot();
        let Some(ui) = cache.users.get(name).cloned() else {
            return Err(Error::NoSuchServiceAccount(name.to_string()));
        };

        if !ui.credentials.is_service_account() {
            return Err(Error::NoSuchServiceAccount(name.to_string()));
        }
        drop(cache);
        let updated_at = match order_write(ui.update_at, source) {
            WriteOrder::Write(updated_at) => updated_at,
            WriteOrder::Superseded(stored) => return Ok(stored),
        };

        let u = Self::updated_service_account(name, ui.credentials.clone(), opts, updated_at, allow_past_expiration)?;
        if source.is_some() && ui.update_at == source && service_account_rank(&ui) > service_account_rank(&u) {
            return Ok(updated_at);
        }
        self.api
            .save_derived_identity(&u.credentials.access_key, UserType::Svc, u.clone(), &self.cache, Some(&ui))
            .await?;
        self.update_user_with_claims(&u.credentials.access_key, u.clone(), true)?;

        Ok(updated_at)
    }

    pub(crate) fn updated_service_account(
        name: &str,
        mut cr: Credentials,
        opts: UpdateServiceAccountOpts,
        updated_at: OffsetDateTime,
        allow_past_expiration: bool,
    ) -> Result<UserIdentity> {
        let current_secret_key = cr.secret_key.clone();

        if let Some(secret) = opts.secret_key {
            if !is_secret_key_valid(&secret) {
                return Err(Error::InvalidSecretKeyLength);
            }
            cr.secret_key = secret;
        }

        if let Some(parent_user) = opts.parent_user {
            // Same gate as the account itself: a rebind grants the account whatever the new
            // parent can do, so only the site-replication repair path may ask for one.
            if parent_user.is_empty() || !opts.allow_site_replicator_account || name != SITE_REPLICATOR_SERVICE_ACCOUNT {
                return Err(Error::IAMActionNotAllowed);
            }
            cr.parent_user = parent_user;
        }

        if opts.name.is_some() {
            cr.name = opts.name;
        }

        if opts.description.is_some() {
            cr.description = opts.description;
        }

        let normalized_expiration = match opts.expiration {
            Some(expiration) if expiration.unix_timestamp() == 0 => Some(None),
            Some(expiration) => {
                // An update may extend an account that already expired, but it
                // must not install a new expiration that is already in the past.
                // Compare against the write's logical timestamp so replicated
                // historical edits remain valid at their source time.
                let unchanged_expiration = cr
                    .expiration
                    .is_some_and(|current| current.unix_timestamp() == expiration.unix_timestamp());
                if !allow_past_expiration && !unchanged_expiration && expiration <= updated_at {
                    return Err(Error::InvalidArgument);
                }
                Some(Some(expiration))
            }
            None => None,
        };

        if let Some(expiration) = normalized_expiration {
            cr.expiration = expiration;
        }

        if let Some(status) = opts.status {
            cr.status = account_status_flag(&status).to_owned();
        }

        // Administrative updates must still repair expired accounts, whose
        // signed token carries a past `exp`. Signature verification remains.
        let mut m: HashMap<String, Value> =
            get_claims_from_token_with_secret_allow_expired(&cr.session_token, &current_secret_key)?;
        m.remove(SESSION_POLICY_NAME_EXTRACTED);
        // A service account is a static credential; never preserve a session-only MFA marker
        // when an update re-signs its token.
        m.remove(rustfs_policy::policy::variables::MFA_VERIFIED_CLAIM);

        let nosp = if let Some(policy) = &opts.session_policy {
            policy.version.is_empty() && policy.statements.is_empty()
        } else {
            false
        };

        if m.contains_key(SESSION_POLICY_NAME) && nosp {
            m.remove(SESSION_POLICY_NAME);
            m.insert(iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_owned()));
        }

        if let Some(session_policy) = &opts.session_policy {
            session_policy.validate()?;
            if !session_policy.version.is_empty() && !session_policy.statements.is_empty() {
                let policy_buf = serde_json::to_vec(&session_policy)?;
                if policy_buf.len() > MAX_SVCSESSION_POLICY_SIZE {
                    return Err(Error::PolicyTooLarge);
                }

                m.insert(
                    SESSION_POLICY_NAME.to_owned(),
                    Value::String(base64_simd::URL_SAFE_NO_PAD.encode_to_string(&policy_buf)),
                );
                m.insert(iam_policy_claim_name_sa(), Value::String(EMBEDDED_POLICY_TYPE.to_owned()));
            }
        }

        if let Some(expiration) = normalized_expiration {
            match expiration {
                Some(exp) => {
                    m.insert("exp".to_owned(), Value::Number(serde_json::Number::from(exp.unix_timestamp())));
                }
                None => {
                    m.remove("exp");
                }
            }
        }
        // Persist the stricter token bound as well as hydrating the cache below.
        hydrate_expiration_from_claims(&mut cr, &m);

        m.insert("accessKey".to_owned(), Value::String(name.to_owned()));
        if name == SITE_REPLICATOR_SERVICE_ACCOUNT && opts.allow_site_replicator_account {
            m.insert(SITE_REPLICATOR_CLAIM.to_owned(), Value::Bool(true));
        }
        // The parent lives in the token as well, and `prepare_service_account_auth` denies the
        // request when the two disagree — a rebind that updated only the credential would
        // lock the account out.
        m.insert("parent".to_owned(), Value::String(cr.parent_user.clone()));

        cr.session_token = jwt_sign(&m, &cr.secret_key)?;

        let mut u = UserIdentity::new(cr);
        u.update_at = Some(updated_at);
        Ok(u)
    }

    pub async fn policy_db_get(&self, name: &str, groups: &Option<Vec<String>>) -> Result<Vec<String>> {
        if name.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let (policies, _) = self.policy_db_get_internal(name, false, false).await?;
        self.policy_db_get_with_groups(policies, groups).await
    }

    pub async fn sts_policy_db_get(&self, name: &str, groups: &Option<Vec<String>>) -> Result<Vec<String>> {
        self.sts_policy_db_get_with_identity_mapping(name, groups)
            .await
            .map(|(policies, _)| policies)
    }

    /// Resolve STS policies and whether that same lookup found a nonempty identity mapping.
    pub async fn sts_policy_db_get_with_identity_mapping(
        &self,
        name: &str,
        groups: &Option<Vec<String>>,
    ) -> Result<(Vec<String>, bool)> {
        if name.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let cache = self.cache.snapshot();
        let sts_policies = Arc::clone(&cache.sts_policies);
        drop(cache);
        let mapped_policy = match sts_policies.get(name) {
            Some(policy) => policy.clone(),
            None => {
                let mut policies = HashMap::new();
                if let Err(err) = self.api.load_mapped_policy(name, UserType::Sts, false, &mut policies).await
                    && !is_err_no_such_policy(&err)
                {
                    return Err(err);
                }
                match policies.get(name) {
                    Some(policy) => {
                        self.cache.add_or_update_sts_policy(name, policy, OffsetDateTime::now_utc());
                        policy.clone()
                    }
                    None => MappedPolicy::default(),
                }
            }
        };

        let direct_policies = mapped_policy.to_slice();
        let has_identity_mapping = !direct_policies.is_empty();
        // An uncached group mapping can contain a Deny even when a direct policy exists.
        let policies = self.policy_db_get_with_groups(direct_policies, groups).await?;
        Ok((policies, has_identity_mapping))
    }

    async fn policy_db_get_with_groups(&self, mut policies: Vec<String>, groups: &Option<Vec<String>>) -> Result<Vec<String>> {
        if let Some(groups) = groups {
            for group in groups.iter() {
                // Always load uncached group policies from store even when a direct policy
                // already exists, because a group policy may contain an explicit Deny.
                let (gp, _) = match self.policy_db_get_internal(group, true, false).await {
                    Ok(result) => result,
                    Err(err) if is_err_no_such_group(&err) => continue,
                    Err(err) => return Err(err),
                };
                for policy in gp {
                    if !policies.contains(&policy) {
                        policies.push(policy);
                    }
                }
            }
        }

        Ok(policies)
    }

    async fn policy_db_get_internal(
        &self,
        name: &str,
        is_group: bool,
        _policy_present: bool,
    ) -> Result<(Vec<String>, OffsetDateTime)> {
        if is_group {
            let cache = self.cache.snapshot();
            let groups = Arc::clone(&cache.groups);
            drop(cache);

            let g = match groups.get(name) {
                Some(p) => p.clone(),
                None => {
                    let mut m = HashMap::new();
                    self.api.load_group(name, &mut m).await?;
                    if let Some(p) = m.get(name) {
                        self.cache.add_or_update_group(name, p, OffsetDateTime::now_utc());
                    }

                    m.get(name).cloned().ok_or_else(|| Error::NoSuchGroup(name.to_string()))?
                }
            };

            if g.status == STATUS_DISABLED {
                return Ok((Vec::new(), OffsetDateTime::now_utc()));
            }

            let cache = self.cache.snapshot();
            let group_policies = Arc::clone(&cache.group_policies);
            drop(cache);
            if let Some(policy) = group_policies.get(name) {
                return Ok((policy.to_slice(), policy.update_at));
            }

            let mut m = HashMap::new();
            if let Err(err) = self.api.load_mapped_policy(name, UserType::Reg, true, &mut m).await
                && !is_err_no_such_policy(&err)
            {
                return Err(err);
            }
            if let Some(p) = m.get(name) {
                self.cache.add_or_update_group_policy(name, p, OffsetDateTime::now_utc());
                return Ok((p.to_slice(), p.update_at));
            }

            return Ok((Vec::new(), OffsetDateTime::now_utc()));
        }

        let cache = self.cache.snapshot();
        let users = Arc::clone(&cache.users);
        let user_policies = Arc::clone(&cache.user_policies);
        let sts_policies = Arc::clone(&cache.sts_policies);
        let groups_cache = Arc::clone(&cache.groups);
        let group_policies = Arc::clone(&cache.group_policies);
        let user_group_memberships = Arc::clone(&cache.user_group_memberships);
        drop(cache);
        let u = users.get(name).cloned().unwrap_or_default();
        if !u.credentials.is_valid() {
            return Ok((Vec::new(), OffsetDateTime::now_utc()));
        }

        let mp = match user_policies.get(name) {
            Some(p) => p.clone(),
            None => {
                // A peer may be acknowledging a replacement or a clear. Drain
                // older cache fills before publishing its exact generation.
                let _documents = self.cache.policy_edit.read().await;
                let mut m = HashMap::new();
                if let Err(err) = self.api.load_mapped_policy(name, UserType::Reg, false, &mut m).await
                    && !is_err_no_such_policy(&err)
                {
                    return Err(err);
                }
                if let Some(p) = m.get(name) {
                    self.cache.add_or_update_user_policy(name, p, OffsetDateTime::now_utc());
                    p.clone()
                } else {
                    match sts_policies.get(name) {
                        Some(p) => p.clone(),
                        None => {
                            let mut m = HashMap::new();
                            if let Err(err) = self.api.load_mapped_policy(name, UserType::Sts, false, &mut m).await
                                && !is_err_no_such_policy(&err)
                            {
                                return Err(err);
                            }
                            if let Some(p) = m.get(name) {
                                self.cache.add_or_update_sts_policy(name, p, OffsetDateTime::now_utc());
                                p.clone()
                            } else {
                                MappedPolicy::default()
                            }
                        }
                    }
                }
            }
        };

        let mut policies: HashSet<String> = mp.to_slice().into_iter().collect();

        if let Some(groups) = u.credentials.groups.as_ref() {
            for group in groups.iter() {
                if groups_cache.get(group).filter(|v| v.status == STATUS_DISABLED).is_some() {
                    continue;
                }

                let mp = match group_policies.get(group) {
                    Some(p) => p.clone(),
                    None => {
                        let mut m = HashMap::new();
                        if let Err(err) = self.api.load_mapped_policy(group, UserType::Reg, true, &mut m).await
                            && !is_err_no_such_policy(&err)
                        {
                            return Err(err);
                        }
                        if let Some(p) = m.get(group) {
                            self.cache.add_or_update_group_policy(group, p, OffsetDateTime::now_utc());
                            p.clone()
                        } else {
                            MappedPolicy::default()
                        }
                    }
                };

                mp.to_slice().iter().for_each(|v| {
                    policies.insert(v.clone());
                });
            }
        }

        let update_at = mp.update_at;

        for group in user_group_memberships.get(name).cloned().unwrap_or_default().iter() {
            if groups_cache.get(group).filter(|v| v.status == STATUS_DISABLED).is_some() {
                continue;
            }

            let mp = match group_policies.get(group) {
                Some(p) => p.clone(),
                None => {
                    let mut m = HashMap::new();
                    if let Err(err) = self.api.load_mapped_policy(group, UserType::Reg, true, &mut m).await
                        && !is_err_no_such_policy(&err)
                    {
                        return Err(err);
                    }
                    if let Some(p) = m.get(group) {
                        self.cache.add_or_update_group_policy(group, p, OffsetDateTime::now_utc());
                        p.clone()
                    } else {
                        MappedPolicy::default()
                    }
                }
            };

            mp.to_slice().iter().for_each(|v| {
                policies.insert(v.clone());
            });
        }

        Ok((policies.into_iter().collect(), update_at))
    }
    pub async fn policy_db_set(&self, name: &str, user_type: UserType, is_group: bool, policy: &str) -> Result<OffsetDateTime> {
        self.write_policy_mapping(name, user_type, is_group, policy, None).await
    }

    /// [`Self::policy_db_set`] stamping the mapping with `updated_at` instead
    /// of the local clock; see [`Self::set_policy_at`] (backlog#2291).
    pub async fn policy_db_set_at(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        policy: &str,
        updated_at: OffsetDateTime,
    ) -> Result<OffsetDateTime> {
        self.write_policy_mapping(name, user_type, is_group, policy, Some(updated_at))
            .await
    }

    async fn write_policy_mapping(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        policy: &str,
        source: Option<OffsetDateTime>,
    ) -> Result<OffsetDateTime> {
        let _policies = self.cache.policy_edit.read().await;
        if name.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let _mutation_guard = self.cache.policy_mutation_lock().lock().await;
        let stored = match self.api.stored_mapping(name, user_type, is_group).await {
            Ok(stored) => stored,
            // A record that cannot be decoded has no time, so the cached one decides. If the read failed, nothing shows
            // whether a replicated edit is newer.
            Err(err) if source.is_none() || is_err_undecodable(&err) => None,
            Err(err) => return Err(err),
        };
        let cache = self.cache.snapshot();
        let mappings = if is_group {
            &cache.group_policies
        } else if user_type == UserType::Sts {
            &cache.sts_policies
        } else {
            &cache.user_policies
        };
        let cached = mappings.get(name).cloned();
        let stored = [stored, cached]
            .into_iter()
            .flatten()
            .reduce(|stored, cached| if cached.update_at > stored.update_at { cached } else { stored });
        // A mapping made here is also later than its owner, who may have been made again after a deletion that took the
        // earlier mapping along.
        let owner_at = if source.is_some() {
            None
        } else if is_group {
            cache.groups.get(name).and_then(|group| group.update_at)
        } else {
            cache.users.get(name).and_then(|user| user.update_at)
        };
        drop(cache);
        let replaced = stored.as_ref().map(|mapping| mapping.update_at).max(owner_at);
        let stored_wins = || {
            stored
                .as_ref()
                .is_some_and(|stored| mapping_rank(&stored.policies) > mapping_rank(policy))
        };
        let updated_at = match order_edit(replaced, source, stored_wins) {
            WriteOrder::Write(updated_at) => updated_at,
            WriteOrder::Superseded(stored) => return Ok(stored),
        };

        if policy.is_empty() {
            let result = if user_type == UserType::Reg {
                let mut mapping = MappedPolicy::new("");
                mapping.update_at = updated_at;
                self.api
                    .publish_mapping(name, user_type, is_group, mapping, &self.cache)
                    .await
            } else {
                self.api.delete_mapped_policy(name, user_type, is_group).await
            };
            if let Err(err) = result
                && !is_err_no_such_policy(&err)
            {
                return Err(err);
            }

            if is_group {
                self.cache.delete_group_policy(name, OffsetDateTime::now_utc());
            } else if user_type == UserType::Sts {
                self.cache.delete_sts_policy(name, OffsetDateTime::now_utc());
            } else {
                self.cache.delete_user_policy(name, OffsetDateTime::now_utc());
            }

            return Ok(updated_at);
        }

        let mut mp = MappedPolicy::new(policy);
        mp.update_at = updated_at;

        let cache = self.cache.snapshot();
        let policy_docs_cache = Arc::clone(&cache.policy_docs);
        drop(cache);
        for p in mp.to_slice() {
            if !policy_docs_cache.contains_key(&p) {
                return Err(Error::NoSuchPolicy);
            }
        }

        self.api
            .publish_mapping(name, user_type, is_group, mp.clone(), &self.cache)
            .await?;

        if is_group {
            self.cache.add_or_update_group_policy(name, &mp, OffsetDateTime::now_utc());
        } else if user_type == UserType::Sts {
            self.cache.add_or_update_sts_policy(name, &mp, OffsetDateTime::now_utc());
        } else {
            self.cache.add_or_update_user_policy(name, &mp, OffsetDateTime::now_utc());
        }

        Ok(updated_at)
    }

    pub async fn set_temp_user(&self, access_key: &str, cred: &Credentials, policy_name: Option<&str>) -> Result<OffsetDateTime> {
        self.set_temp_user_with_generation(access_key, cred, policy_name, None).await
    }

    pub(crate) async fn set_temp_user_with_generation(
        &self,
        access_key: &str,
        cred: &Credentials,
        policy_name: Option<&str>,
        generation: Option<[u8; 16]>,
    ) -> Result<OffsetDateTime> {
        if access_key.is_empty() || !cred.is_temp() || cred.is_expired() || cred.parent_user.is_empty() {
            error!(
                "set temp user invalid argument, access_key: {},  is_temp: {}, is_expired: {}, parent_user_empty: {}",
                access_key,
                cred.is_temp(),
                cred.is_expired(),
                cred.parent_user.is_empty()
            );
            return Err(Error::InvalidArgument);
        }

        let mutation_lock = self.cache.sts_account_mutation_lock(access_key);
        let _mutation_guard = mutation_lock.lock().await;
        let _policies = self.cache.policy_edit.read().await;

        let sts_policy_update = if let Some(policy) = policy_name {
            let mp = MappedPolicy::new(policy);
            let (_, combined_policy_stmt) = filter_policies(&self.cache, &mp.policies, "temp");
            if combined_policy_stmt.is_empty() {
                return Err(Error::other(format!("Required policy not found: {}", IamError::NoSuchPolicy)));
            }

            self.api
                .publish_mapping(&cred.parent_user, UserType::Sts, false, mp.clone(), &self.cache)
                .await?;

            Some(mp)
        } else {
            None
        };

        let mut to_save = UserIdentity::new(cred.clone());
        to_save.sts_generation = generation;
        self.api
            .save_derived_identity(access_key, UserType::Sts, to_save, &self.cache, None)
            .await?;
        // Cache the identity as the store loads it so the issuing node holds the decoded token
        // claims just like a node that loads the session from disk or a peer notification, while
        // strictly preserving the saved `sts_generation`.
        let mut u = self.verify_temp_user_persistence(access_key).await?;
        u.sts_generation = generation;

        let now = self.cache.with_write_lock(|cache| {
            let now = OffsetDateTime::now_utc();
            if let Some(mp) = &sts_policy_update {
                cache.add_or_update_sts_policy(&cred.parent_user, mp, now);
            }
            cache.add_or_update_sts_account(access_key, &u, now);
            now
        });

        Ok(now)
    }

    pub async fn get_user_info(&self, name: &str) -> Result<rustfs_madmin::UserInfo> {
        policy_snapshot::user_info(&self.cache.snapshot(), name)
    }

    // returns all users (not STS or service accounts)
    pub async fn get_users(&self) -> Result<HashMap<String, rustfs_madmin::UserInfo>> {
        let mut m = HashMap::new();

        let cache = self.cache.snapshot();
        let users = Arc::clone(&cache.users);
        let policies = Arc::clone(&cache.user_policies);
        let group_members = Arc::clone(&cache.user_group_memberships);

        for (k, v) in users.iter() {
            if v.credentials.is_temp() || v.credentials.is_service_account() {
                continue;
            }

            let mut u = rustfs_madmin::UserInfo {
                status: if v.credentials.is_valid() {
                    AccountStatus::Enabled
                } else {
                    AccountStatus::Disabled
                },
                updated_at: v.update_at,
                ..Default::default()
            };

            if let Some(p) = policies.get(k) {
                u.policy_name = Some(p.policies.clone());
                u.updated_at = Some(p.update_at);
            }

            if let Some(members) = group_members.get(k) {
                u.member_of = Some(members.iter().cloned().collect());
            }

            m.insert(k.clone(), u);
        }

        Ok(m)
    }
    pub async fn get_bucket_users(&self, bucket_name: &str) -> Result<HashMap<String, rustfs_madmin::UserInfo>> {
        let cache = self.cache.snapshot();
        let users = Arc::clone(&cache.users);
        let policies_cache = Arc::clone(&cache.user_policies);
        let group_members = Arc::clone(&cache.user_group_memberships);
        let group_policy_cache = Arc::clone(&cache.group_policies);
        let groups_cache = Arc::clone(&cache.groups);
        let policy_docs_cache = Arc::clone(&cache.policy_docs);
        drop(cache);

        let mut ret = HashMap::new();

        for (k, v) in users.iter() {
            if v.credentials.is_temp() || v.credentials.is_service_account() {
                continue;
            }

            let mut policies = Vec::new();
            if let Some(p) = policies_cache.get(k) {
                policies.push(p.policies.clone());
            }
            if let Some(groups) = group_members.get(k) {
                for group in groups {
                    if groups_cache.get(group).filter(|v| v.status == STATUS_DISABLED).is_some() {
                        continue;
                    }
                    if let Some(p) = group_policy_cache.get(group) {
                        policies.push(p.policies.clone());
                    }
                }
            }

            let matched_policies = filter_policies_from_docs(policy_docs_cache.as_ref(), &policies.join(","), bucket_name).0;
            if matched_policies.is_empty() {
                continue;
            }

            let mut u = rustfs_madmin::UserInfo {
                policy_name: Some(matched_policies),
                status: if v.credentials.is_valid() {
                    AccountStatus::Enabled
                } else {
                    AccountStatus::Disabled
                },
                updated_at: v.update_at,
                ..Default::default()
            };

            if let Some(members) = group_members.get(k) {
                u.member_of = Some(members.iter().cloned().collect());
            }

            ret.insert(k.clone(), u);
        }

        Ok(ret)
    }
    pub async fn get_users_with_mapped_policies(&self) -> HashMap<String, String> {
        let mut m = HashMap::new();

        let cache = self.cache.snapshot();
        cache.user_policies.iter().for_each(|(k, v)| {
            m.insert(k.clone(), v.policies.clone());
        });

        cache.sts_policies.iter().for_each(|(k, v)| {
            m.insert(k.clone(), v.policies.clone());
        });

        m
    }

    pub async fn add_user(&self, access_key: &str, args: &AddOrUpdateUserReq) -> Result<OffsetDateTime> {
        self.add_user_at_with_secret_change(access_key, args, None, true)
            .await
            .map(|(updated_at, _, _guard)| updated_at)
    }

    /// [`Self::add_user`] stamping the identity with `updated_at` instead of
    /// the local clock; see [`Self::set_policy_at`] (backlog#2291).
    pub async fn add_user_at(
        &self,
        access_key: &str,
        args: &AddOrUpdateUserReq,
        updated_at: OffsetDateTime,
    ) -> Result<OffsetDateTime> {
        self.add_user_at_with_secret_change(access_key, args, Some(updated_at), true)
            .await
            .map(|(updated_at, _, _guard)| updated_at)
    }

    /// Return whether this write replaced a different regular-user secret.
    /// `source` is the time of a replicated edit, `None` for an edit made here.
    pub(crate) async fn add_user_at_with_secret_change(
        &self,
        access_key: &str,
        args: &AddOrUpdateUserReq,
        source: Option<OffsetDateTime>,
        allow_status_change: bool,
    ) -> Result<(OffsetDateTime, bool, tokio::sync::OwnedMutexGuard<crate::cache::MutationLockState>)> {
        if is_virtual_parent_id(access_key) {
            return Err(Error::AccessKeyAlreadyExists);
        }
        // The access key is a single durable IAM path component. Reject
        // unrepresentable keys before allocating or waiting on mutation locks.
        if access_key.contains(['\0', '/', '\\']) || matches!(access_key, "" | "." | "..") {
            return Err(Error::InvalidArgument);
        }
        let parent_lock = self.cache.parent_mutation_lock(access_key);
        let parent_guard = parent_lock.lock_owned().await;
        let _service_guard = self.cache.service_account_mutation_lock().lock().await;
        let sts_lock = self.cache.sts_account_mutation_lock(access_key);
        let _sts_guard = sts_lock.lock().await;
        let cache = self.cache.snapshot();
        if cache.sts_accounts.contains_key(access_key) {
            return Err(Error::AccessKeyAlreadyExists);
        }
        let users = Arc::clone(&cache.users);
        if let Some(x) = users.get(access_key) {
            debug!(
                event = EVENT_USER_UPDATE_EXISTING,
                component = LOG_COMPONENT_IAM,
                subsystem = LOG_SUBSYSTEM_USERS,
                state = "existing",
                "Updating existing IAM user"
            );
            if x.credentials.is_temp() || x.credentials.is_service_account() {
                return Err(Error::AccessKeyAlreadyExists);
            }
        }
        let cached = users.get(access_key).cloned();
        drop(cache);
        drop(users);
        // A standalone cold cache can miss an existing account. Establish
        // absence before treating the upsert as a create, and require that
        // absence again at the conditional write.
        let observed = if self.api.distributed() {
            Some(cached)
        } else if self.api.owns_user_cascade() && cached.is_none() && self.api.regular_user_revision(access_key).await?.is_none()
        {
            Some(None)
        } else {
            None
        };

        let status = {
            match &args.status {
                AccountStatus::Enabled => auth::ACCOUNT_ON,
                _ => auth::ACCOUNT_OFF,
            }
        };
        let mut user_entry = UserIdentity::from(Credentials {
            access_key: access_key.to_string(),
            secret_key: args.secret_key.to_string(),
            status: status.to_owned(),
            ..Default::default()
        });
        user_entry.update_at = self.cache.deletion_ahead(&DeletedRecord::User(access_key.to_owned()));

        let (updated_at, secret_changed) = match self
            .api
            .upsert_observed_user(
                access_key,
                &mut user_entry,
                source,
                allow_status_change,
                observed.as_ref().map(Option::as_ref),
            )
            .await?
        {
            RegularUserWrite::Written {
                updated_at,
                secret_changed,
            } => (updated_at, secret_changed),
            RegularUserWrite::Superseded(stored) => return Ok((stored, false, parent_guard)),
        };

        if matches!(observed, Some(None)) {
            // Only a confirmed create can discard orphan grants. Publish
            // the new owner in the same cache transaction as their removal.
            self.cache.with_write_lock(|cache| {
                self.forget_regular_user(cache, access_key, updated_at);
                cache.add_or_update_user(access_key, &user_entry, updated_at);
            });
        } else {
            self.update_user_with_claims(access_key, user_entry, false)?;
        }

        Ok((updated_at, secret_changed, parent_guard))
    }

    pub async fn delete_user(&self, access_key: &str, utype: UserType) -> Result<OffsetDateTime> {
        let deleted_at = self.delete_user_with_revision(access_key, utype, None).await?;
        Ok(deleted_at.unwrap_or_else(OffsetDateTime::now_utc))
    }

    /// Whether anything is left of the regular user `name`: the user, its policies, memberships or accounts.
    pub fn has_traces_of_user(&self, name: &str) -> bool {
        let cache = self.cache.snapshot();
        if let Some(user) = cache.users.get(name) {
            return !user.credentials.is_temp() && !user.credentials.is_service_account();
        }
        let is_child = |user: &UserIdentity| {
            user.credentials.parent_user == name && user.credentials.access_key != SITE_REPLICATOR_SERVICE_ACCOUNT
        };
        cache.user_policies.contains_key(name)
            || cache
                .user_group_memberships
                .get(name)
                .is_some_and(|groups| !groups.is_empty())
            || cache.users.values().any(is_child)
            || cache.sts_accounts.values().any(is_child)
    }

    /// [`Self::delete_user`] stamping the groups that lose the user with `updated_at`, the source
    /// time of a replicated deletion. The local clock would make them newer than changes that the
    /// source made to the same groups after the deletion and that arrive next.
    ///
    /// Returns whether the user was deleted: it stays if it was edited after `updated_at`. Policies, memberships and
    /// accounts that an older change left without the user go as well.
    pub async fn delete_user_at(&self, access_key: &str, utype: UserType, updated_at: OffsetDateTime) -> Result<bool> {
        self.delete_user_with_revision(access_key, utype, Some(updated_at))
            .await
            .map(|deleted_at| deleted_at.is_some())
    }

    pub async fn service_account_revision(&self, access_key: &str) -> Result<Option<(UserIdentity, String)>> {
        if access_key.is_empty() {
            return Err(Error::InvalidArgument);
        }
        self.api.service_account_revision(access_key).await
    }

    pub async fn delete_service_account_matching_revision(
        &self,
        access_key: &str,
        expected_parent: &str,
        expected_revision: &str,
    ) -> Result<OffsetDateTime> {
        if access_key.is_empty() {
            return Err(Error::InvalidArgument);
        }
        if expected_parent.is_empty() || expected_revision.is_empty() || expected_revision == "*" {
            return Err(Error::IAMActionNotAllowed);
        }

        let _service_account_guard = self.cache.service_account_mutation_lock().lock().await;
        let removed_at = match self.api.service_account_revision(access_key).await? {
            None => return Err(Error::NoSuchServiceAccount(access_key.to_owned())),
            Some((current, current_rev)) => {
                if current.credentials.parent_user != expected_parent || current_rev != expected_revision {
                    return Err(Error::IAMActionNotAllowed);
                }
                current.update_at
            }
        };

        self.api
            .delete_service_account_revision(access_key, expected_revision)
            .await?;

        let deleted_at = local_edit_stamp(removed_at);
        self.forget_service_account(access_key, expected_parent, deleted_at);
        self.cache
            .remember_deletion(DeletedRecord::ServiceAccount(access_key.to_owned()), deleted_at);
        Ok(deleted_at)
    }

    pub(crate) fn forget_service_account(&self, access_key: &str, expected_parent: &str, deleted_at: OffsetDateTime) {
        self.cache.with_write_lock(|cache| {
            if cache
                .state()
                .users
                .get(access_key)
                .is_some_and(|u| u.credentials.is_service_account() && u.credentials.parent_user == expected_parent)
            {
                cache.delete_user_policy(access_key, deleted_at);
                cache.delete_user(access_key, deleted_at);
            }
        });
    }

    pub async fn delete_service_account_with_revision(&self, access_key: &str) -> Result<OffsetDateTime> {
        self.delete_user(access_key, UserType::Svc).await
    }

    async fn delete_user_with_revision(
        &self,
        access_key: &str,
        utype: UserType,
        source: Option<OffsetDateTime>,
    ) -> Result<Option<OffsetDateTime>> {
        if access_key.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let parent_lock = (utype == UserType::Reg).then(|| self.cache.parent_mutation_lock(access_key));
        let _parent_guard = match &parent_lock {
            Some(lock) => Some(lock.lock().await),
            None => None,
        };
        let sts_mutation_lock = (utype == UserType::Sts).then(|| self.cache.sts_account_mutation_lock(access_key));
        let _sts_mutation_guard = match &sts_mutation_lock {
            Some(lock) => Some(lock.lock().await),
            None => None,
        };
        let _service_account_guard = if matches!(utype, UserType::Svc | UserType::Reg) {
            Some(self.cache.service_account_mutation_lock().lock().await)
        } else {
            None
        };

        let cached = self.cache.snapshot();
        let stored = cached.users.get(access_key).and_then(|user| user.update_at);
        if source.is_some() && matches!(order_write(stored, source), WriteOrder::Superseded(_)) {
            return Ok(None);
        }
        // The last change of what this deletion removes, as far as this cache knows.
        let removed_at = if utype == UserType::Reg {
            last_change_of_user(&cached, access_key)
        } else {
            stored
        };
        drop(cached);

        if utype == UserType::Svc {
            let mut attempts = 0;
            let removed = loop {
                // Another node may have changed the account since it was read into this cache.
                match self.api.service_account_revision(access_key).await {
                    Ok(Some((current, revision))) => {
                        if matches!(order_write(current.update_at, source), WriteOrder::Superseded(_)) {
                            return Ok(None);
                        }
                        match self.api.delete_service_account_revision(access_key, &revision).await {
                            Ok(()) | Err(Error::NoSuchServiceAccount(_)) => break Some(current.update_at),
                            // It was changed once more. A deletion made here is meant for that account as well, and has to
                            // be later than this change.
                            Err(Error::IAMActionNotAllowed) if source.is_none() && attempts < 3 => attempts += 1,
                            Err(err) => return Err(err),
                        }
                    }
                    Ok(None) if source.is_some() => break Some(None),
                    // What is stored is no valid service account, so there is no time to compare. It goes without a
                    // condition: an error would hold up all that the source sends after this deletion.
                    Err(err) if source.is_some() && !is_err_undecodable(&err) && !matches!(err, Error::IAMActionNotAllowed) => {
                        return Err(err);
                    }
                    Ok(None) | Err(_) => break None,
                }
            };
            if let Some(changed_at) = removed {
                let deleted_at = source.unwrap_or_else(|| local_edit_stamp(removed_at.max(changed_at)));
                let now = OffsetDateTime::now_utc();
                self.cache.with_write_lock(|cache| {
                    cache.delete_user_policy(access_key, now);
                    cache.delete_user(access_key, now);
                });
                self.cache
                    .remember_deletion(DeletedRecord::ServiceAccount(access_key.to_owned()), deleted_at);
                return Ok(Some(deleted_at));
            }
        }

        if utype == UserType::Reg && self.api.owns_user_cascade() {
            let cached = self.cache.snapshot();
            let observed = cached.users.get(access_key).cloned();
            let member_of = cached.user_group_memberships.get(access_key).cloned().unwrap_or_default();
            drop(cached);
            let deleted_at = self
                .api
                .delete_shared_user_at(access_key, Some(observed.as_ref()), source, removed_at)
                .await?;
            let now = OffsetDateTime::now_utc();
            self.cache.with_write_lock(|cache| {
                self.forget_regular_user(cache, access_key, now);
                for name in &member_of {
                    if let Some(mut group) = cache.state().groups.get(name).cloned() {
                        group.update_at = group.update_at.max(Some(deleted_at));
                        cache.add_or_update_group(name, &group, now);
                    }
                }
            });
            self.cache
                .remember_deletion(DeletedRecord::User(access_key.to_owned()), deleted_at);
            return Ok(Some(deleted_at));
        }

        let deleted_at = source.unwrap_or_else(|| local_edit_stamp(removed_at));
        if utype == UserType::Reg {
            let cache = self.cache.snapshot();
            let member_of = cache.user_group_memberships.get(access_key).cloned();
            drop(cache);
            if let Some(member_of) = member_of {
                for member in member_of.iter() {
                    // The node that deleted the user has changed the group already and told this one. Writing it again
                    // would stamp it with the time of this node.
                    let mut stored = HashMap::new();
                    if self.api.load_group(member, &mut stored).await.is_ok()
                        && let Some(group) = stored.get(member)
                        && !group.members.iter().any(|name| name == access_key)
                    {
                        let updated_at = group.update_at.unwrap_or(deleted_at);
                        self.remove_members_from_group_at(member, vec![access_key.to_string()], true, updated_at)
                            .await?;
                        continue;
                    }
                    // Never backwards: a change older than the group's last one must stay stale.
                    let current = self.get_group_info(member).await.and_then(|group| group.update_at);
                    let updated_at = current.map_or(deleted_at, |current| current.max(deleted_at));
                    let _ = self
                        .remove_members_from_group_at(member, vec![access_key.to_string()], false, updated_at)
                        .await?;
                }
            }

            let mut service_accounts_to_delete = Vec::new();
            let mut temp_accounts_to_delete = HashSet::new();
            let cache = self.cache.snapshot();
            for v in cache.users.values() {
                let u = &v.credentials;
                if u.parent_user.as_str() == access_key {
                    if u.is_service_account() {
                        service_accounts_to_delete.push(u.access_key.clone());
                    }

                    if u.is_temp() && !u.is_service_account() {
                        temp_accounts_to_delete.insert(u.access_key.clone());
                    }
                }
            }
            for v in cache.sts_accounts.values() {
                let u = &v.credentials;
                if u.parent_user.as_str() == access_key {
                    temp_accounts_to_delete.insert(u.access_key.clone());
                }
            }
            drop(cache);

            for access_key in service_accounts_to_delete.iter() {
                let _ = self.api.delete_user_identity(access_key, UserType::Svc).await;
            }
            for access_key in temp_accounts_to_delete.iter() {
                let _ = self.api.delete_user_identity(access_key, UserType::Sts).await;
            }

            self.cache.with_write_lock(|cache| {
                let now = OffsetDateTime::now_utc();
                for access_key in service_accounts_to_delete.iter() {
                    cache.delete_user(access_key, now);
                }
                for access_key in temp_accounts_to_delete.iter() {
                    cache.delete_sts_account(access_key, now);
                    cache.delete_user(access_key, now);
                }
            });
        }

        if utype != UserType::Sts {
            let _ = self.api.delete_mapped_policy(access_key, utype, false).await;
        }

        if utype != UserType::Sts {
            self.cache.delete_user_policy(access_key, OffsetDateTime::now_utc());
        }

        self.remove_identity_locked(access_key, utype).await?;
        let record = match utype {
            UserType::Reg => DeletedRecord::User(access_key.to_owned()),
            UserType::Svc => DeletedRecord::ServiceAccount(access_key.to_owned()),
            UserType::Sts | UserType::None => return Ok(Some(deleted_at)),
        };
        self.cache.remember_deletion(record, deleted_at);
        Ok(Some(deleted_at))
    }

    /// Returns whether this call deleted the identity.
    async fn remove_identity_locked(&self, access_key: &str, utype: UserType) -> Result<bool> {
        // An already absent identity still needs cache cleanup, but this call did not delete it.
        let deleted = match self.api.delete_user_identity(access_key, utype).await {
            Ok(()) => true,
            Err(err) if is_err_no_such_user(&err) => false,
            Err(err) => return Err(err),
        };

        let deleted_at = OffsetDateTime::now_utc();
        self.cache.with_write_lock(|cache| {
            if utype == UserType::Sts {
                cache.delete_sts_account(access_key, deleted_at);
                if cache
                    .state()
                    .users
                    .get(access_key)
                    .is_some_and(|identity| identity.credentials.is_temp() && !identity.credentials.is_service_account())
                {
                    cache.delete_user(access_key, deleted_at);
                }
            } else {
                cache.delete_user(access_key, deleted_at);
            }
        });

        Ok(deleted)
    }

    pub async fn update_user_secret_key(&self, access_key: &str, secret_key: &str) -> Result<(OffsetDateTime, AccountStatus)> {
        self.update_user_secret_key_with_guard(access_key, secret_key, None, None)
            .await
            .map(|(updated_at, status, _guard)| (updated_at, status))
    }

    pub(crate) async fn update_user_secret_key_with_guard(
        &self,
        access_key: &str,
        secret_key: &str,
        expected_secret: Option<&str>,
        session: Option<&Credentials>,
    ) -> Result<(
        OffsetDateTime,
        AccountStatus,
        tokio::sync::OwnedMutexGuard<crate::cache::MutationLockState>,
    )> {
        if access_key.is_empty() || secret_key.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let parent_lock = self.cache.parent_mutation_lock(access_key);
        let parent_guard = parent_lock.lock_owned().await;
        let (u, revision) = match self.api.regular_user_revision(access_key).await? {
            Some(u) => u,
            None if expected_secret.is_some() => return Err(Error::IAMActionNotAllowed),
            None => return Err(Error::NoSuchUser(access_key.to_string())),
        };

        if let Some(expected) = expected_secret {
            use subtle::ConstantTimeEq as _;
            if !u.credentials.is_valid()
                || u.credentials.is_temp()
                || u.credentials.is_service_account()
                || !bool::from(u.credentials.secret_key.as_bytes().ct_eq(expected.as_bytes()))
            {
                return Err(Error::IAMActionNotAllowed);
            }
        }

        // Lock order is parent, then the presenting STS credential. Deletion and
        // session refresh use the same STS lock. Release it before the revocation sweep.
        let _session_guard = match session {
            Some(session) => {
                let guard = self.cache.sts_account_mutation_lock(&session.access_key).lock_owned().await;
                let current = self
                    .api
                    .load_user_identity(&session.access_key, UserType::Sts)
                    .await
                    .map_err(|error| {
                        if is_err_no_such_user(&error) {
                            Error::IAMActionNotAllowed
                        } else {
                            error
                        }
                    })?;
                let parent = if current.credentials.parent_user.is_empty() {
                    current.credentials.claims_or_empty().get("parent").and_then(Value::as_str)
                } else {
                    Some(current.credentials.parent_user.as_str())
                };
                use subtle::ConstantTimeEq as _;
                if !session.is_valid()
                    || !current.credentials.is_valid()
                    || !current.credentials.is_temp()
                    || current.credentials.is_service_account()
                    || current.credentials.access_key != session.access_key
                    || parent != Some(access_key)
                    || !bool::from(current.credentials.secret_key.as_bytes().ct_eq(session.secret_key.as_bytes()))
                    || !bool::from(
                        current
                            .credentials
                            .session_token
                            .as_bytes()
                            .ct_eq(session.session_token.as_bytes()),
                    )
                    || current.sts_generation != u.sts_generation
                {
                    return Err(Error::IAMActionNotAllowed);
                }
                Some(guard)
            }
            None => None,
        };

        let mut cred = u.credentials.clone();
        cred.secret_key = secret_key.to_string();

        // Status is captured from the same credential snapshot the new secret
        // is persisted with, so a caller replicating the rotation broadcasts
        // exactly what was written rather than re-reading racily.
        let status = if cred.is_valid() {
            AccountStatus::Enabled
        } else {
            AccountStatus::Disabled
        };
        let stored = u.update_at;
        let mut u = UserIdentity::from(cred);
        u.sts_generation = Some(rand::random());
        let updated_at = local_edit_stamp(stored);
        u.update_at = Some(updated_at);

        self.api.save_regular_user_revision(access_key, &u, Some(&revision)).await?;

        self.update_user_with_claims(access_key, u, false)?;
        Ok((updated_at, status, parent_guard))
    }

    /// Add SSH public key for a user (for SFTP authentication)
    pub async fn add_user_ssh_public_key(&self, access_key: &str, public_key: &str) -> Result<()> {
        if access_key.is_empty() || public_key.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let parent_lock = self.cache.parent_mutation_lock(access_key);
        let _parent_guard = parent_lock.lock().await;
        let (mut user_identity, revision) = self
            .api
            .regular_user_revision(access_key)
            .await?
            .ok_or_else(|| Error::NoSuchUser(access_key.to_string()))?;
        user_identity.add_ssh_public_key(public_key);

        self.api
            .save_regular_user_revision(access_key, &user_identity, Some(&revision))
            .await?;

        self.update_user_with_claims(access_key, user_identity, false)
    }

    pub async fn set_user_status(&self, access_key: &str, status: AccountStatus) -> Result<OffsetDateTime> {
        self.write_user_status(access_key, status, None).await
    }

    /// [`Self::set_user_status`] stamping the identity with `updated_at`
    /// instead of the local clock; see [`Self::set_policy_at`] (backlog#2291).
    pub async fn set_user_status_at(
        &self,
        access_key: &str,
        status: AccountStatus,
        updated_at: OffsetDateTime,
    ) -> Result<OffsetDateTime> {
        self.write_user_status(access_key, status, Some(updated_at)).await
    }

    async fn write_user_status(
        &self,
        access_key: &str,
        status: AccountStatus,
        source: Option<OffsetDateTime>,
    ) -> Result<OffsetDateTime> {
        if access_key.is_empty() {
            return Err(Error::InvalidArgument);
        }

        if !access_key.is_empty() && status != AccountStatus::Enabled && status != AccountStatus::Disabled {
            return Err(Error::InvalidArgument);
        }

        let parent_lock = self.cache.parent_mutation_lock(access_key);
        let _parent_guard = parent_lock.lock().await;
        let (u, revision) = self
            .api
            .regular_user_revision(access_key)
            .await?
            .ok_or_else(|| Error::NoSuchUser(access_key.to_string()))?;

        if u.credentials.is_temp() || u.credentials.is_service_account() {
            return Err(Error::IAMActionNotAllowed);
        }
        let status = {
            match status {
                AccountStatus::Enabled => auth::ACCOUNT_ON,
                _ => auth::ACCOUNT_OFF,
            }
        };
        let stays_disabled = || u.credentials.status != auth::ACCOUNT_ON && status == auth::ACCOUNT_ON;
        let updated_at = match order_edit(u.update_at, source, stays_disabled) {
            WriteOrder::Write(updated_at) => updated_at,
            WriteOrder::Superseded(stored) => return Ok(stored),
        };

        let mut user_entry = UserIdentity::from(Credentials {
            access_key: access_key.to_string(),
            secret_key: u.credentials.secret_key.clone(),
            status: status.to_owned(),
            ..Default::default()
        });
        user_entry.update_at = Some(updated_at);
        user_entry.sts_generation = u.sts_generation;

        self.api
            .save_regular_user_revision(access_key, &user_entry, Some(&revision))
            .await?;

        self.update_user_with_claims(access_key, user_entry, false)?;

        Ok(updated_at)
    }

    pub(crate) fn update_user_with_claims(&self, k: &str, u: UserIdentity, is_service_account: bool) -> Result<()> {
        let mut u = u;
        if is_service_account {
            if !u.credentials.session_token.is_empty() {
                let claims = extract_jwt_claims_allow_expired(&u)?;
                hydrate_expiration_from_claims(&mut u.credentials, &claims);
                u.credentials.claims = Some(claims);
            } else if let Some(claims) = u.credentials.claims.take() {
                hydrate_expiration_from_claims(&mut u.credentials, &claims);
                u.credentials.claims = Some(claims);
            }
        } else if !u.credentials.session_token.is_empty() {
            u.credentials.claims = Some(if u.credentials.expiration.is_none() {
                extract_jwt_claims_allow_missing_exp(&u)?
            } else {
                extract_jwt_claims(&u)?
            });
        }

        if u.credentials.is_temp() && !is_service_account {
            self.cache.add_or_update_sts_account(k, &u, OffsetDateTime::now_utc());
        } else {
            self.cache.add_or_update_user(k, &u, OffsetDateTime::now_utc());
        }

        Ok(())
    }

    pub async fn is_temp_user(&self, access_key: &str) -> Result<(bool, String)> {
        let u = match self.get_user(access_key).await {
            Some(u) => u,
            None => return Err(Error::NoSuchUser(access_key.to_string())),
        };

        if u.credentials.is_temp() && !u.credentials.is_service_account() {
            Ok((true, u.credentials.parent_user))
        } else {
            Ok((false, String::new()))
        }
    }

    fn unique_group_members(members: &mut Vec<String>) -> BTreeSet<String> {
        let mut parents = BTreeSet::new();
        members.retain(|member| parents.insert(member.clone()));
        parents
    }

    async fn lock_group_parents(&self, parents: BTreeSet<String>) -> Vec<OwnedMutexGuard<MutationLockState>> {
        // Deletion reads the membership index while holding the parent lock, then edits groups.
        // Lock unique parents in the same name order as delegated issuance and keep them through publication.
        let mut parent_guards = Vec::with_capacity(parents.len());
        for parent in parents {
            parent_guards.push(self.cache.parent_mutation_lock(&parent).lock_owned().await);
        }
        parent_guards
    }

    async fn validate_group_members(&self, members: &[String]) -> Result<()> {
        // A peer may have created or deleted a user since the last cache refresh.
        for member in members {
            let Some((user, _)) = self.api.regular_user_revision(member).await? else {
                return Err(Error::NoSuchUser(member.clone()));
            };
            if !user.credentials.session_token.is_empty() || !user.credentials.parent_user.is_empty() {
                return Err(Error::IAMActionNotAllowed);
            }
        }
        Ok(())
    }

    pub(crate) async fn create_group(&self, group: &str, mut members: Vec<String>) -> Result<GroupInfo> {
        let _parents = self.lock_group_parents(Self::unique_group_members(&mut members)).await;
        let (edit, current) = self.api.begin_group_edit(group).await?;
        if current.is_some() {
            return Err(Error::GroupAlreadyExists);
        }
        self.validate_group_members(&members).await?;
        let deleted_at = self.cache.deletion_ahead(&DeletedRecord::Group(group.to_owned()));
        let created = GroupInfo {
            update_at: Some(local_edit_stamp(deleted_at)),
            ..GroupInfo::new(members)
        };
        self.save_group_and_publish(group, &*edit, created).await
    }

    pub(crate) async fn update_group_if_revision(
        &self,
        group: &str,
        matches: impl FnOnce([u8; 16]) -> bool + Send,
        mut change: GroupChange,
    ) -> Result<GroupInfo> {
        let parents = match &mut change {
            GroupChange::AddMembers(members) | GroupChange::RemoveMembers(members) => {
                if members.is_empty() {
                    return Err(Error::InvalidArgument);
                }
                Self::unique_group_members(members)
            }
            GroupChange::ModifyMembers { add, remove } => {
                let count = add.len().checked_add(remove.len()).ok_or(Error::InvalidArgument)?;
                if !(1..=100).contains(&count) {
                    return Err(Error::InvalidArgument);
                }
                let parents: BTreeSet<_> = add.iter().chain(remove.iter()).cloned().collect();
                if parents.len() != count {
                    return Err(Error::InvalidArgument);
                }
                parents
            }
            GroupChange::SetEnabled(_) => BTreeSet::new(),
        };
        let _parents = self.lock_group_parents(parents).await;
        let (edit, record) = self.api.begin_group_update(group).await?;
        let revision = record.revision.ok_or(Error::GroupRevisionUnavailable)?;
        if !matches(revision) {
            return Err(Error::GroupRevisionMismatch);
        }

        let mut current = record.group;
        match change {
            GroupChange::AddMembers(members) => self.modify_group_members(&mut current, members, Vec::new()).await?,
            GroupChange::RemoveMembers(members) => self.modify_group_members(&mut current, Vec::new(), members).await?,
            GroupChange::ModifyMembers { add, remove } => self.modify_group_members(&mut current, add, remove).await?,
            GroupChange::SetEnabled(enable) => {
                current.status = if enable { STATUS_ENABLED } else { STATUS_DISABLED }.to_owned();
            }
        }
        current.update_at = Some(local_edit_stamp(current.update_at));
        self.save_group_and_publish(group, &*edit, current).await
    }

    async fn modify_group_members(&self, group: &mut GroupInfo, add: Vec<String>, remove: Vec<String>) -> Result<()> {
        self.validate_group_members(&add).await?;
        self.validate_group_members(&remove).await?;
        if !remove.is_empty() {
            let removed: HashSet<_> = remove.into_iter().collect();
            group.members.retain(|member| !removed.contains(member));
        }
        if !add.is_empty() {
            let existing: HashSet<_> = group.members.iter().cloned().collect();
            group.members.extend(add.into_iter().filter(|m| !existing.contains(m)));
        }
        Ok(())
    }

    pub async fn add_users_to_group(&self, group: &str, members: Vec<String>) -> Result<OffsetDateTime> {
        self.write_group_members(group, members, None).await
    }

    /// [`Self::add_users_to_group`] stamping the group with `updated_at`
    /// instead of the local clock; see [`Self::set_policy_at`] (backlog#2291).
    pub async fn add_users_to_group_at(
        &self,
        group: &str,
        members: Vec<String>,
        updated_at: OffsetDateTime,
    ) -> Result<OffsetDateTime> {
        self.write_group_members(group, members, Some(updated_at)).await
    }

    /// `source` is the time of a replicated edit, `None` for an edit made here. That one is later than the group that it
    /// changes, read under the lock of the group, also if that came from a site whose clock is ahead. It is also later than
    /// the deletion of an earlier user with the name of an added one, which took the memberships along.
    pub(crate) async fn write_group_members(
        &self,
        group: &str,
        members: Vec<String>,
        source: Option<OffsetDateTime>,
    ) -> Result<OffsetDateTime> {
        if group.is_empty() {
            return Err(Error::InvalidArgument);
        }

        // Validate after acquiring the same ordered parent locks as conditional
        // group additions. A concurrent deletion must see the membership or
        // finish before we check the published user and edit the group.
        let _parents = self.lock_group_parents(members.iter().cloned().collect()).await;
        let cache = self.cache.snapshot();
        let users_cache = Arc::clone(&cache.users);

        for member in members.iter() {
            if let Some(u) = users_cache.get(member) {
                if u.credentials.is_temp() || u.credentials.is_service_account() {
                    return Err(Error::IAMActionNotAllowed);
                }
            } else {
                return Err(Error::NoSuchUser(member.to_string()));
            }
        }

        // The group's own timestamp moves with every membership or status
        // change: site replication judges an incoming group item against it
        // (backlog#2291), so it must reflect the last change, not creation.
        // `updated_at` is the record's stamp only; the cache is published
        // with the local clock, because `LockedCache::exec` drops a write
        // whose time predates the entity's load time — a replicated edit
        // whose source time is older than this node's startup would
        // otherwise never reach the cache.
        drop(cache);
        let (edit, current) = self.api.begin_group_edit(group).await?;
        let updated_at = source.unwrap_or_else(|| {
            let replaced = current.as_ref().and_then(|group| group.update_at);
            let deleted_at = self.cache.deletion_ahead(&DeletedRecord::Group(group.to_owned()));
            let users = members.iter().map(|member| DeletedRecord::User(member.clone()));
            let users_deleted_at = users.filter_map(|user| self.cache.deletion_ahead(&user)).max();
            local_edit_stamp(replaced.max(deleted_at).max(users_deleted_at))
        });
        let gi = match current {
            Some(mut gi) => {
                let mut uniq_set: HashSet<String, std::collections::hash_map::RandomState> =
                    HashSet::from_iter(gi.members.iter().cloned());
                uniq_set.extend(members);

                gi.members = uniq_set.into_iter().collect();
                gi.update_at = Some(updated_at);
                gi
            }
            None => {
                let mut gi = GroupInfo::new(members);
                gi.update_at = Some(updated_at);
                gi
            }
        };
        self.save_group_and_publish(group, &*edit, gi).await?;

        Ok(updated_at)
    }

    pub async fn set_group_status(&self, name: &str, enable: bool) -> Result<OffsetDateTime> {
        self.write_group_status(name, enable, None).await
    }

    /// [`Self::set_group_status`] stamping the group with `updated_at` instead
    /// of the local clock; see [`Self::set_policy_at`] (backlog#2291).
    pub async fn set_group_status_at(&self, name: &str, enable: bool, updated_at: OffsetDateTime) -> Result<OffsetDateTime> {
        self.write_group_status(name, enable, Some(updated_at)).await
    }

    pub(crate) async fn write_group_status(
        &self,
        name: &str,
        enable: bool,
        source: Option<OffsetDateTime>,
    ) -> Result<OffsetDateTime> {
        if name.is_empty() {
            return Err(Error::InvalidArgument);
        }

        let (edit, current) = self.api.begin_group_edit(name).await?;
        let mut gi = current.ok_or_else(|| Error::NoSuchGroup(name.to_string()))?;

        if enable {
            gi.status = STATUS_ENABLED.to_owned();
        } else {
            gi.status = STATUS_DISABLED.to_owned();
        }
        let updated_at = source.unwrap_or_else(|| local_edit_stamp(gi.update_at));
        gi.update_at = Some(updated_at);

        self.save_group_and_publish(name, &*edit, gi).await?;

        Ok(updated_at)
    }

    pub async fn get_group_description(&self, name: &str) -> Result<GroupDesc> {
        let cache = self.cache.snapshot();
        let gi = cache
            .groups
            .get(name)
            .cloned()
            .ok_or_else(|| Error::NoSuchGroup(name.to_string()))?;

        let cached_mapped_policy = cache.group_policies.get(name).cloned();
        drop(cache);
        self.describe_group(name, gi, cached_mapped_policy).await
    }

    pub(crate) async fn get_group_description_with_revision(&self, name: &str) -> Result<(GroupDesc, Option<[u8; 16]>)> {
        let record = self.api.group_record(name).await?;
        let cached_policy = self.cache.snapshot().group_policies.get(name).cloned();
        let desc = self.describe_group(name, record.group, cached_policy).await?;
        Ok((desc, record.revision))
    }

    async fn describe_group(&self, name: &str, gi: GroupInfo, cached_mapped_policy: Option<MappedPolicy>) -> Result<GroupDesc> {
        let mapped_policy = if let Some(policy) = cached_mapped_policy {
            Some(policy)
        } else {
            let mut policies = HashMap::new();
            if let Err(err) = self.api.load_mapped_policy(name, UserType::Reg, true, &mut policies).await
                && !is_err_no_such_policy(&err)
            {
                return Err(err);
            }

            if let Some(policy) = policies.get(name).cloned() {
                self.cache
                    .add_or_update_group_policy(name, &policy, OffsetDateTime::now_utc());
                Some(policy)
            } else {
                None
            }
        };

        Ok(build_group_desc(name, gi, mapped_policy))
    }

    pub async fn list_groups(&self) -> Result<Vec<String>> {
        Ok(self.cache.snapshot().groups.keys().cloned().collect())
    }

    pub async fn update_groups(&self) -> Result<Vec<String>> {
        let epoch = self.cache.snapshot().activation_epoch;
        let mut groups_set = HashSet::new();
        let mut groups = HashMap::new();
        self.api.load_groups(&mut groups).await?;
        #[cfg(test)]
        if let Ok(barrier) = GROUP_REFRESH_BARRIER.try_with(Arc::clone) {
            barrier.0.notify_one();
            barrier.1.notified().await;
        }

        let mut group_policies = HashMap::new();

        self.api
            .load_mapped_policies(UserType::Reg, true, &mut group_policies)
            .await?;
        self.cache.with_write_lock(|cache| {
            if epoch != cache.state().activation_epoch {
                // Do not overwrite the newly published memberships with data
                // fetched before the creation. The list only needs names.
                groups_set.extend(cache.state().groups.keys().cloned());
                groups_set.extend(cache.state().group_policies.keys().cloned());
                return;
            }
            let now = OffsetDateTime::now_utc();
            for (group, gi) in groups.iter() {
                cache.add_or_update_group(group, gi, now);
                groups_set.insert(group.to_string());
            }
            for (group, gi) in group_policies.iter() {
                cache.add_or_update_group_policy(group, gi, now);
                groups_set.insert(group.to_string());
            }
        });

        Ok(groups_set.into_iter().collect())
    }

    pub async fn remove_members_from_group(
        &self,
        name: &str,
        members: Vec<String>,
        update_cache_only: bool,
    ) -> Result<OffsetDateTime> {
        self.drop_group_members(name, members, update_cache_only, None).await
    }

    /// [`Self::remove_members_from_group`] stamping the group with
    /// `updated_at` instead of the local clock; see [`Self::set_policy_at`]
    /// (backlog#2291).
    pub async fn remove_members_from_group_at(
        &self,
        name: &str,
        members: Vec<String>,
        update_cache_only: bool,
        updated_at: OffsetDateTime,
    ) -> Result<OffsetDateTime> {
        self.drop_group_members(name, members, update_cache_only, Some(updated_at))
            .await
    }

    async fn drop_group_members(
        &self,
        name: &str,
        members: Vec<String>,
        update_cache_only: bool,
        source: Option<OffsetDateTime>,
    ) -> Result<OffsetDateTime> {
        let removed: HashSet<_> = members.into_iter().collect();
        let remove = |mut gi: GroupInfo| {
            let updated_at = source.unwrap_or_else(|| local_edit_stamp(gi.update_at));
            gi.members.retain(|m| !removed.contains(m));
            gi.update_at = Some(updated_at);
            (gi, updated_at)
        };
        if update_cache_only {
            return self.cache.with_write_lock(|cache| {
                let gi = cache
                    .state()
                    .groups
                    .get(name)
                    .cloned()
                    .ok_or_else(|| Error::NoSuchGroup(name.to_string()))?;
                let (gi, updated_at) = remove(gi);
                self.publish_group_unlocked(cache, name, &gi);
                Ok(updated_at)
            });
        }
        let (edit, current) = self.api.begin_group_edit(name).await?;
        let (gi, updated_at) = remove(current.ok_or_else(|| Error::NoSuchGroup(name.to_string()))?);
        self.save_group_and_publish(name, &*edit, gi).await?;

        Ok(updated_at)
    }

    pub async fn remove_users_from_group(&self, group: &str, members: Vec<String>) -> Result<OffsetDateTime> {
        self.take_users_from_group(group, members, None).await
    }

    /// [`Self::remove_users_from_group`] stamping the group with `updated_at`
    /// instead of the local clock; a group delete (no members) leaves no
    /// record and returns the stamp unchanged (backlog#2291).
    pub async fn remove_users_from_group_at(
        &self,
        group: &str,
        members: Vec<String>,
        updated_at: OffsetDateTime,
    ) -> Result<OffsetDateTime> {
        self.take_users_from_group(group, members, Some(updated_at)).await
    }

    pub(crate) async fn take_users_from_group(
        &self,
        group: &str,
        members: Vec<String>,
        source: Option<OffsetDateTime>,
    ) -> Result<OffsetDateTime> {
        if group.is_empty() {
            return Err(Error::InvalidArgument);
        }

        // Like additions and conditional membership changes, serialize a
        // legacy removal with this user's direct-access transaction. The
        // deletion path already owns its parent and calls the inner helper.
        let _parents = self.lock_group_parents(members.iter().cloned().collect()).await;
        let cache = self.cache.snapshot();
        let users_cache = Arc::clone(&cache.users);
        drop(cache);

        for member in members.iter() {
            if let Some(u) = users_cache.get(member) {
                if u.credentials.is_temp() || u.credentials.is_service_account() {
                    return Err(Error::IAMActionNotAllowed);
                }
            } else {
                return Err(Error::NoSuchUser(member.to_string()));
            }
        }

        if !members.is_empty() {
            return self.drop_group_members(group, members, false, source).await;
        }
        let (edit, current) = self.api.begin_group_edit(group).await?;
        let gi = current.ok_or_else(|| Error::NoSuchGroup(group.to_string()))?;
        if !gi.members.is_empty() {
            return Err(Error::GroupNotEmpty);
        }
        let deleted_at = match source {
            Some(source) => source,
            None => {
                // The policy mapping goes with the group. One that cannot be read has no time and is deleted all the same.
                let mapped_at = self.api.mapping_updated_at(group, UserType::Reg, true).await;
                let cached_at = self
                    .cache
                    .snapshot()
                    .group_policies
                    .get(group)
                    .map(|mapping| mapping.update_at);
                local_edit_stamp(gi.update_at.max(mapped_at.unwrap_or_default()).max(cached_at))
            }
        };

        self.delete_group_and_publish(group, &*edit).await?;
        self.cache
            .remember_deletion(DeletedRecord::Group(group.to_owned()), deleted_at);
        Ok(deleted_at)
    }

    pub(crate) async fn prepare_group_deletion(
        &self,
        group: &str,
        matches: impl FnOnce([u8; 16]) -> bool + Send,
    ) -> Result<Box<dyn GroupEdit>> {
        let (edit, record) = self.api.begin_group_update(group).await?;
        let revision = record.revision.ok_or(Error::GroupRevisionUnavailable)?;
        if !matches(revision) {
            return Err(Error::GroupRevisionMismatch);
        }
        if !record.group.members.is_empty() {
            return Err(Error::GroupNotEmpty);
        }
        Ok(edit)
    }

    pub(crate) async fn delete_group_and_publish(&self, group: &str, edit: &dyn GroupEdit) -> Result<()> {
        edit.delete_empty().await?;
        self.cache.with_write_lock(|cache| {
            let now = OffsetDateTime::now_utc();
            Self::replace_cached_group_members(cache, group, &[], now);
            cache.delete_group(group, now);
            cache.delete_group_policy(group, now);
        });
        Ok(())
    }

    async fn save_group_and_publish(&self, group: &str, edit: &dyn GroupEdit, gi: GroupInfo) -> Result<GroupInfo> {
        edit.save_with_cache(&gi, &self.cache).await?;
        self.cache
            .with_write_lock(|cache| self.publish_group_unlocked(cache, group, &gi));
        Ok(gi)
    }

    fn publish_group_unlocked(&self, cache: &mut LockedCache, group: &str, gi: &GroupInfo) {
        let now = OffsetDateTime::now_utc();
        cache.add_or_update_group(group, gi, now);
        Self::replace_cached_group_members(cache, group, &gi.members, now);
    }

    fn replace_cached_group_members(cache: &mut LockedCache, group: &str, members: &[String], now: OffsetDateTime) {
        // This node may have missed peer edits, so reconcile against the complete record,
        // including memberships that were already stale before this edit began.
        let mut missing: HashSet<_> = members.iter().collect();
        let reverse = Arc::clone(&cache.state().user_group_memberships);
        for (user, groups) in reverse.iter() {
            if groups.contains(group) && !missing.remove(user) {
                let mut groups = groups.clone();
                groups.remove(group);
                if groups.is_empty() {
                    cache.delete_user_group_membership(user, now);
                } else {
                    cache.add_or_update_user_group_membership(user, &groups, now);
                }
            }
        }
        for user in missing {
            let mut groups = reverse.get(user).cloned().unwrap_or_default();
            groups.insert(group.to_owned());
            cache.add_or_update_user_group_membership(user, &groups, now);
        }
    }

    async fn publish_user_load(
        &self,
        owner: Option<(&str, &UserIdentity)>,
        publish: impl Fn(&mut LockedCache, OffsetDateTime),
    ) -> Result<()> {
        // A lazy lookup already holds the STS and policy gates. Recheck the
        // observed partitions at publication instead of reversing lock order.
        for _ in 0..2 {
            let replacement = if let Some((name, user)) = owner
                && self.api.owns_user_cascade()
                && self
                    .cache
                    .snapshot()
                    .users
                    .get(name)
                    .is_none_or(|old| old.sts_generation != user.sts_generation)
            {
                // Grants and service keys can arrive before the first LoadUser.
                Some((name, user, self.api.load_cached_owner_references(name, &self.cache).await?))
            } else {
                None
            };
            let published = self.cache.with_write_lock(|cache| {
                let now = OffsetDateTime::now_utc();
                if let Some((name, user, references)) = replacement {
                    let current = cache.state();
                    if (!references.services.is_empty() && !Arc::ptr_eq(&references.before.users, &current.users))
                        || references.before.user_group_memberships.get(name) != current.user_group_memberships.get(name)
                    {
                        return false;
                    }
                    self.reconcile_owner_references(cache, name, user, references, now);
                }
                publish(cache, now);
                true
            });
            if published {
                return Ok(());
            }
        }
        Err(Error::UserRevisionMismatch)
    }

    pub(crate) fn reconcile_owner_references(
        &self,
        snapshot: &mut LockedCache,
        name: &str,
        user: &UserIdentity,
        references: crate::store::CachedOwnerReferences,
        now: OffsetDateTime,
    ) {
        self.retain_cached_groups(snapshot, name, &references.groups, now);
        // The caller publishes any current direct mapping in the same update.
        snapshot.delete_user_policy(name, now);
        // A direct assignment miss can fall back to the legacy STS
        // mapping. Force its next lookup to consult current storage.
        snapshot.delete_sts_policy(name, now);
        for (key, current) in references.services {
            if let Some(child) = current {
                snapshot.add_or_update_user(&key, &child, now);
            } else {
                snapshot.delete_user(&key, now);
                snapshot.delete_user_policy(&key, now);
            }
        }
        // A reset invalidates the issuing generation even on a peer
        // whose session notification arrived after the parent's write.
        let sessions = snapshot.state().sts_accounts.clone();
        for (key, child) in sessions.iter() {
            if child.credentials.parent_user == name && user.sts_generation != child.sts_generation {
                snapshot.delete_sts_account(key, now);
            }
        }
    }

    pub(crate) fn forget_regular_user(&self, cache: &mut LockedCache, user: &str, now: OffsetDateTime) {
        if crate::is_root_access_key(user) || is_virtual_parent_id(user) {
            return;
        }
        let identities = Arc::clone(&cache.state().users);
        for (key, child) in identities.iter() {
            if child.credentials.parent_user == user
                && child.credentials.is_service_account()
                && !external_derived_identity(child, UserType::Svc)
            {
                cache.delete_user(key, now);
                cache.delete_user_policy(key, now);
            }
        }
        let sessions = Arc::clone(&cache.state().sts_accounts);
        for (key, child) in sessions.iter() {
            if child.credentials.parent_user == user && !external_derived_identity(child, UserType::Sts) {
                cache.delete_sts_account(key, now);
            }
        }
        self.retain_cached_groups(cache, user, &HashSet::new(), now);
        cache.delete_sts_policy(user, now);
        cache.delete_user_policy(user, now);
        cache.delete_user(user, now);
    }

    pub(crate) fn retain_cached_groups(
        &self,
        cache: &mut LockedCache,
        user: &str,
        retained: &HashSet<String>,
        now: OffsetDateTime,
    ) {
        let member_of = cache.state().user_group_memberships.get(user).cloned().unwrap_or_default();
        for group in member_of.difference(retained) {
            if let Some(group_info) = cache.state().groups.get(group).cloned() {
                let mut group_info = group_info;
                group_info.members.retain(|member| member != user);
                cache.add_or_update_group(group, &group_info, now);
            }
        }
        if retained.is_empty() {
            cache.delete_user_group_membership(user, now);
        } else if retained != &member_of {
            cache.add_or_update_user_group_membership(user, retained, now);
        }
    }

    pub async fn group_notification_handler(&self, group: &str) -> Result<()> {
        let _projection = self.cache.initial_access_projection().await?;
        let mut m = HashMap::new();
        if let Err(err) = self.api.load_group_no_lock(group, &mut m).await {
            if !is_err_no_such_group(&err) {
                return Err(err);
            }

            self.cache.with_write_lock(|cache| {
                let now = OffsetDateTime::now_utc();
                Self::replace_cached_group_members(cache, group, &[], now);
                cache.delete_group(group, now);
                cache.delete_group_policy(group, now);
            });

            return Ok(());
        }

        let gi = m[group].clone();

        self.cache
            .with_write_lock(|cache| self.publish_group_unlocked(cache, group, &gi));

        Ok(())
    }

    pub async fn policy_notification_handler(&self, policy: &str) -> Result<()> {
        validate_iam_policy_name(policy)?;
        let _policies = self.cache.policy_edit.read().await;
        let mut m = HashMap::new();
        let started = tracing::enabled!(target: "rustfs_diag_iam_policy", tracing::Level::DEBUG).then(Instant::now);
        debug!(target: "rustfs_diag_iam_policy", policy, "Policy metadata read started");
        let loaded = self.api.load_policy_doc_no_lock(policy, &mut m).await;
        if let Some(started) = started {
            let outcome = match &loaded {
                Ok(()) => "found",
                Err(err) if is_err_no_such_policy(err) => "not_found",
                Err(_) => "error",
            };
            debug!(target: "rustfs_diag_iam_policy", policy, elapsed_ms = started.elapsed().as_millis() as u64,
                outcome, "Policy metadata read finished");
        }
        if let Err(err) = loaded {
            if !is_err_no_such_policy(&err) {
                return Err(err);
            }

            self.cache.with_write_lock(|cache| {
                let now = OffsetDateTime::now_utc();
                cache.delete_policy_doc(policy, now);

                let user_policy_cache = Arc::clone(&cache.state().user_policies);
                let users_cache = Arc::clone(&cache.state().users);
                for (k, v) in user_policy_cache.iter() {
                    let mut set = v.policy_set();
                    if set.contains(policy) {
                        if !users_cache.contains_key(k) {
                            cache.delete_user_policy(k, now);
                            continue;
                        }

                        set.remove(policy);

                        let mp = MappedPolicy::new(&set.iter().cloned().collect::<Vec<_>>().join(","));

                        cache.add_or_update_user_policy(k, &mp, now);
                    }
                }

                let group_policy_cache = Arc::clone(&cache.state().group_policies);
                for (k, v) in group_policy_cache.iter() {
                    let mut set = v.policy_set();
                    if set.contains(policy) {
                        set.remove(policy);

                        let mp = MappedPolicy::new(&set.iter().cloned().collect::<Vec<_>>().join(","));
                        cache.add_or_update_group_policy(k, &mp, now);
                    }
                }
            });

            return Ok(());
        }

        self.cache.with_write_lock(|cache| {
            cache.add_or_update_policy_doc(policy, &m[policy], OffsetDateTime::now_utc());
        });

        Ok(())
    }

    pub async fn policy_mapping_notification_handler(&self, name: &str, user_type: UserType, is_group: bool) -> Result<()> {
        let _projection = self.cache.initial_access_projection().await?;
        let mut m = HashMap::new();
        if let Err(err) = self.api.load_mapped_policy_no_lock(name, user_type, is_group, &mut m).await {
            if !is_err_no_such_policy(&err) {
                return Err(err);
            }

            self.cache.with_write_lock(|cache| {
                let now = OffsetDateTime::now_utc();
                if is_group {
                    cache.delete_group_policy(name, now);
                } else if user_type == UserType::Sts {
                    cache.delete_sts_policy(name, now);
                } else {
                    cache.delete_user_policy(name, now);
                }
            });

            return Ok(());
        }

        let mp = m[name].clone();

        self.cache.with_write_lock(|cache| {
            let now = OffsetDateTime::now_utc();
            if is_group {
                cache.add_or_update_group_policy(name, &mp, now);
            } else if user_type == UserType::Sts {
                cache.add_or_update_sts_policy(name, &mp, now);
            } else {
                cache.add_or_update_user_policy(name, &mp, now);
            }
        });

        Ok(())
    }
    pub async fn user_notification_handler(&self, name: &str, user_type: UserType) -> Result<()> {
        let parent_lock = (user_type == UserType::Reg).then(|| self.cache.parent_mutation_lock(name));
        let _parent_guard = match &parent_lock {
            Some(lock) => Some(lock.lock().await),
            None => None,
        };
        let sts_mutation_lock = (user_type == UserType::Sts).then(|| self.cache.sts_account_mutation_lock(name));
        let _sts_mutation_guard = match &sts_mutation_lock {
            Some(lock) => Some(lock.lock().await),
            None => None,
        };
        let _service_account_guard = if user_type == UserType::Svc || (user_type == UserType::Reg && self.api.owns_user_cascade())
        {
            Some(self.cache.service_account_mutation_lock().lock().await)
        } else {
            None
        };
        let _projection = self.cache.initial_access_projection().await?;
        let mut m = HashMap::new();
        if let Err(err) = self.api.load_user_no_lock(name, user_type, &mut m).await {
            if !is_err_no_such_user(&err) {
                return Err(err);
            }

            if user_type == UserType::Reg && self.api.owns_user_cascade() {
                // The writer already applied its cascade under the old owner.
                // A delayed notification must never delete a new owner's keys.
                self.cache
                    .with_write_lock(|cache| self.forget_regular_user(cache, name, OffsetDateTime::now_utc()));
                return Ok(());
            }

            let mut service_accounts_to_delete = Vec::new();
            let mut temp_accounts_to_delete = HashSet::new();
            if user_type == UserType::Reg {
                let cache = self.cache.snapshot();
                for v in cache.users.values() {
                    let u = &v.credentials;
                    if u.parent_user.as_str() == name && u.is_service_account() {
                        service_accounts_to_delete.push(u.access_key.clone());
                    }
                }

                for u in cache.sts_accounts.values() {
                    let u = &u.credentials;
                    if u.parent_user.as_str() == name {
                        temp_accounts_to_delete.insert(u.access_key.clone());
                    }
                }
                drop(cache);

                for access_key in service_accounts_to_delete.iter() {
                    let _ = self.api.delete_user_identity(access_key, UserType::Svc).await;
                }
                for access_key in temp_accounts_to_delete.iter() {
                    let _ = self.api.delete_user_identity(access_key, UserType::Sts).await;
                }
            }

            self.cache.with_write_lock(|cache| {
                let now = OffsetDateTime::now_utc();
                match user_type {
                    UserType::Sts => cache.delete_sts_account(name, now),
                    UserType::Reg | UserType::Svc => cache.delete_user(name, now),
                    UserType::None => {}
                }
                if user_type != UserType::Sts {
                    self.retain_cached_groups(cache, name, &HashSet::new(), now);
                }
                if user_type == UserType::Reg {
                    for access_key in service_accounts_to_delete.iter() {
                        cache.delete_user(access_key, now);
                    }
                    for access_key in temp_accounts_to_delete.iter() {
                        cache.delete_sts_account(access_key, now);
                        cache.delete_user(access_key, now);
                    }
                }
                if user_type != UserType::Sts {
                    cache.delete_user_policy(name, now);
                }
            });

            return Ok(());
        }

        let u = m[name].clone();
        let mut user_policy_update = None;
        let mut sts_policy_update = None;

        match user_type {
            UserType::Sts => {
                let parent_user = u.credentials.parent_user.clone();
                let mut policies = HashMap::new();
                if let Err(err) = self
                    .api
                    .load_mapped_policy_no_lock(&parent_user, user_type, false, &mut policies)
                    .await
                {
                    if !is_err_no_such_policy(&err) {
                        return Err(err);
                    }
                } else if let Some(policy) = policies.get(&parent_user).cloned() {
                    sts_policy_update = Some((parent_user, policy));
                }
            }
            UserType::Reg => {
                let mut policies = HashMap::new();
                if let Err(err) = self
                    .api
                    .load_mapped_policy_no_lock(name, user_type, false, &mut policies)
                    .await
                {
                    if !is_err_no_such_policy(&err) {
                        return Err(err);
                    }
                } else if let Some(policy) = policies.get(name).cloned() {
                    user_policy_update = Some((name.to_string(), policy));
                }
            }

            UserType::Svc => {
                let parent_user = u.credentials.parent_user.clone();
                let cache = self.cache.snapshot();
                let parent_user_type = if cache.users.contains_key(&parent_user) {
                    UserType::Reg
                } else {
                    UserType::Sts
                };
                drop(cache);

                if parent_user_type == UserType::Reg {
                    let mut policies = HashMap::new();
                    if let Err(err) = self
                        .api
                        .load_mapped_policy_no_lock(&parent_user, UserType::Reg, false, &mut policies)
                        .await
                    {
                        if !is_err_no_such_policy(&err) {
                            return Err(err);
                        }
                    } else if let Some(policy) = policies.get(&parent_user).cloned() {
                        user_policy_update = Some((parent_user, policy));
                    }
                } else {
                    let mut policies = HashMap::new();
                    if let Err(err) = self
                        .api
                        .load_mapped_policy_no_lock(&parent_user, UserType::Sts, false, &mut policies)
                        .await
                    {
                        if !is_err_no_such_policy(&err) {
                            return Err(err);
                        }
                    } else if let Some(policy) = policies.get(&parent_user).cloned() {
                        sts_policy_update = Some((parent_user, policy));
                    }
                }
            }
            UserType::None => {}
        }

        self.publish_user_load((user_type == UserType::Reg).then_some((name, &u)), |cache, now| {
            match user_type {
                UserType::Sts => {
                    cache.add_or_update_sts_account(name, &u, now);
                }
                UserType::Reg | UserType::Svc => {
                    cache.add_or_update_user(name, &u, now);
                }
                UserType::None => {}
            }

            if let Some((name, policy)) = &user_policy_update {
                cache.add_or_update_user_policy(name, policy, now);
            }
            if let Some((name, policy)) = &sts_policy_update {
                cache.add_or_update_sts_policy(name, policy, now);
            }
        })
        .await
    }
}

/// The stored `status` flag for a service-account status given on the admin
/// or replication wire: the madmin `enabled` / `disabled` words and the stored
/// `on` / `off` flags are both accepted; anything else disables the account.
pub(crate) fn account_status_flag(status: &str) -> &'static str {
    match status {
        val if val == AccountStatus::Enabled.as_ref() => auth::ACCOUNT_ON,
        val if val == AccountStatus::Disabled.as_ref() => auth::ACCOUNT_OFF,
        auth::ACCOUNT_ON => auth::ACCOUNT_ON,
        auth::ACCOUNT_OFF => auth::ACCOUNT_OFF,
        _ => auth::ACCOUNT_OFF,
    }
}

pub fn get_default_policies() -> HashMap<String, PolicyDoc> {
    let default_policies = &DEFAULT_POLICIES;
    default_policies
        .iter()
        .map(|(n, p)| {
            (
                n.to_string(),
                PolicyDoc {
                    version: 1,
                    policy: p.clone(),
                    ..Default::default()
                },
            )
        })
        .collect()
}

/// Backward-compatible misspelling retained until the next breaking release.
#[deprecated(
    since = "1.0.0",
    note = "use get_default_policies instead; this alias will be removed in the next breaking release"
)]
pub fn get_default_policyes() -> HashMap<String, PolicyDoc> {
    get_default_policies()
}

fn set_default_canned_policies(policies: &mut HashMap<String, PolicyDoc>) {
    let default_policies = &DEFAULT_POLICIES;
    for (k, v) in default_policies.iter() {
        let name = k.to_string();
        policies.entry(name).or_insert_with(|| PolicyDoc::default_policy(v.clone()));
    }
}

pub fn get_token_signing_key() -> Option<String> {
    crate::root_credentials::token_signing_key()
}

pub fn extract_jwt_claims(u: &UserIdentity) -> Result<HashMap<String, Value>> {
    let Some(sys_key) = get_token_signing_key() else {
        return Err(Error::other("global active sk not init"));
    };

    let keys = vec![&sys_key, &u.credentials.secret_key];

    for key in keys {
        if let Ok(claims) = get_claims_from_token_with_secret(&u.credentials.session_token, key) {
            return Ok(claims);
        }
    }
    Err(Error::other("unable to extract claims"))
}

/// Parse the token's `exp` claim into the expiration bound it asserts.
///
/// An absent or `null` claim leaves the stored expiration untouched. Any other
/// value fails closed: RFC 7519 NumericDate accepts integer or fractional
/// seconds (fractional values are floored), while negative, out-of-range, or
/// malformed values map to the Unix epoch so the credential is expired.
fn claim_expiration_bound(claims: &HashMap<String, Value>) -> Option<OffsetDateTime> {
    let exp = claims.get("exp")?;
    if exp.is_null() {
        return None;
    }

    let unix_timestamp = match exp {
        Value::Number(number) => {
            if let Some(seconds) = number.as_i64() {
                seconds
            } else if let Some(seconds) = number.as_u64() {
                i64::try_from(seconds).unwrap_or(0)
            } else if let Some(seconds) = number.as_f64().filter(|seconds| seconds.is_finite()) {
                let floored = seconds.floor();
                if (0.0..=i64::MAX as f64).contains(&floored) {
                    floored as i64
                } else {
                    0
                }
            } else {
                0
            }
        }
        _ => 0,
    };
    let expiration = if unix_timestamp < 0 {
        OffsetDateTime::UNIX_EPOCH
    } else {
        OffsetDateTime::from_unix_timestamp(unix_timestamp).unwrap_or(OffsetDateTime::UNIX_EPOCH)
    };
    Some(expiration)
}

/// Apply a service account token's `exp` claim as an expiration bound so
/// `Credentials::is_expired()`/`check_key()` cannot accept a credential whose
/// stored expiration is missing or later than the signed token allows.
pub fn hydrate_expiration_from_claims(credentials: &mut Credentials, claims: &HashMap<String, Value>) {
    let Some(claim_expiration) = claim_expiration_bound(claims) else {
        return;
    };
    let expiration = match credentials.expiration {
        // Apply the stricter bound at whole-second precision; on a tie keep the
        // stored value so subsecond detail survives unchanged.
        Some(stored) if stored.unix_timestamp() <= claim_expiration.unix_timestamp() => stored,
        _ => claim_expiration,
    };
    credentials.expiration = Some(expiration);
}

pub fn extract_jwt_claims_allow_missing_exp(u: &UserIdentity) -> Result<HashMap<String, Value>> {
    let Some(sys_key) = get_token_signing_key() else {
        return Err(Error::other("global active sk not init"));
    };

    let keys = vec![&sys_key, &u.credentials.secret_key];

    for key in keys {
        if let Ok(claims) = get_claims_from_token_with_secret_allow_missing_exp(&u.credentials.session_token, key) {
            return Ok(claims);
        }
    }
    Err(Error::other("unable to extract claims"))
}

/// Extract claims for an already-expired internally held identity so metadata
/// repair can cache it without accepting the token for authentication.
pub fn extract_jwt_claims_allow_expired(u: &UserIdentity) -> Result<HashMap<String, Value>> {
    let Some(sys_key) = get_token_signing_key() else {
        return Err(Error::other("global active sk not init"));
    };

    let keys = vec![&sys_key, &u.credentials.secret_key];

    for key in keys {
        if let Ok(claims) = get_claims_from_token_with_secret_allow_expired(&u.credentials.session_token, key) {
            return Ok(claims);
        }
    }
    Err(undecodable("unable to extract claims"))
}

/// The last change among what goes with the regular user `name`: the user, its policy mapping, its groups and its service
/// accounts.
fn last_change_of_user(cache: &CacheState, name: &str) -> Option<OffsetDateTime> {
    let user = cache.users.get(name).and_then(|user| user.update_at);
    let mapping = cache.user_policies.get(name).map(|mapping| mapping.update_at);
    let groups = cache.user_group_memberships.get(name).into_iter().flatten();
    let groups = groups.filter_map(|group| cache.groups.get(group)?.update_at).max();
    let accounts = cache.users.values().filter(|user| user.credentials.parent_user == name);
    let accounts = accounts.filter_map(|account| account.update_at).max();
    user.max(mapping).max(groups).max(accounts)
}

/// What decides between two versions of a service account that have the same time. A disabled one wins.
fn service_account_rank(account: &UserIdentity) -> impl Ord {
    let credentials = &account.credentials;
    // Each site encodes the policy anew, with its sets in no fixed order.
    let policy = get_claims_from_token_with_secret_allow_expired(&credentials.session_token, &credentials.secret_key)
        .ok()
        .and_then(|claims| serde_json::from_str(claims.get(SESSION_POLICY_NAME_EXTRACTED)?.as_str()?).ok())
        .map(canonical_policy_json);
    (
        credentials.status != auth::ACCOUNT_ON,
        credentials.secret_key.clone(),
        policy,
        credentials.expiration.map(OffsetDateTime::unix_timestamp),
        credentials.name.clone().unwrap_or_default(),
        credentials.description.clone().unwrap_or_default(),
    )
}

fn filter_policies(cache: &Cache, policy_name: &str, bucket_name: &str) -> (String, Policy) {
    let cache = cache.snapshot();
    filter_policies_from_docs(cache.policy_docs.as_ref(), policy_name, bucket_name)
}

fn filter_policies_from_docs(policy_docs: &CacheEntity<PolicyDoc>, policy_name: &str, bucket_name: &str) -> (String, Policy) {
    let mp = MappedPolicy::new(policy_name).to_slice();

    let mut policies = Vec::new();
    let mut to_merge = Vec::new();
    for policy in mp {
        if policy.is_empty() {
            continue;
        }

        if let Some(p) = policy_docs.get(&policy)
            && (bucket_name.is_empty() || pollster::block_on(p.policy.match_resource(bucket_name)))
        {
            policies.push(policy);
            to_merge.push(p.policy.clone());
        }
    }

    (policies.join(","), Policy::merge_policies(to_merge))
}

fn build_group_desc(name: &str, group_info: GroupInfo, mapped_policy: Option<MappedPolicy>) -> GroupDesc {
    // A group without a mapped policy must report the group's own stored
    // timestamp, not the wall clock: this value feeds content-addressed
    // consumers (the site-replication repair plan hashes it), and a fresh
    // clock on every read makes equal states hash differently.
    let (policy, updated_at) = mapped_policy
        .map(|policy| (policy.policies, Some(policy.update_at)))
        .unwrap_or_else(|| (String::new(), group_info.update_at));

    GroupDesc {
        name: name.to_string(),
        policy,
        members: group_info.members,
        updated_at,
        status: group_info.status,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_policy::policy::{Policy, PolicyDoc};
    use serde_json::json;
    use std::{
        collections::HashMap,
        sync::{
            Arc, Mutex,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
    };
    use tokio::sync::Notify;

    #[test]
    fn test_build_group_desc_without_mapping_reports_the_stored_group_timestamp() {
        let stamp = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
        let group_info = GroupInfo {
            version: 1,
            status: "enabled".to_string(),
            members: vec!["alice".to_string()],
            update_at: Some(stamp),
        };

        let first = build_group_desc("team", group_info.clone(), None);
        let second = build_group_desc("team", group_info, None);

        assert_eq!(first.updated_at, Some(stamp));
        assert_eq!(first.updated_at, second.updated_at);
        assert!(first.policy.is_empty());
    }

    #[test]
    fn test_build_group_desc_with_mapping_reports_the_mapping_timestamp() {
        let group_stamp = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
        let mapping_stamp = OffsetDateTime::from_unix_timestamp(1_700_000_500).expect("valid timestamp");
        let group_info = GroupInfo {
            version: 1,
            status: "enabled".to_string(),
            members: vec![],
            update_at: Some(group_stamp),
        };
        let mapping = MappedPolicy {
            version: 1,
            policies: "readwrite".to_string(),
            update_at: mapping_stamp,
        };

        let desc = build_group_desc("team", group_info, Some(mapping));

        assert_eq!(desc.updated_at, Some(mapping_stamp));
        assert_eq!(desc.policy, "readwrite");
    }

    #[derive(Clone)]
    struct FailingInitialLoadStore;

    #[async_trait::async_trait]
    impl Store for FailingInitialLoadStore {
        fn has_watcher(&self) -> bool {
            false
        }

        async fn save_iam_config<Item: Serialize + Send>(&self, _item: Item, _path: impl AsRef<str> + Send) -> Result<()> {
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
            _name: &str,
            _user_type: UserType,
            _item: UserIdentity,
            _ttl: Option<usize>,
        ) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn delete_user_identity(&self, _name: &str, _user_type: UserType) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_user_identity(&self, _name: &str, _user_type: UserType) -> Result<UserIdentity> {
            Err(Error::InvalidArgument)
        }

        async fn load_user(&self, _name: &str, _user_type: UserType, _m: &mut HashMap<String, UserIdentity>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_users(&self, _user_type: UserType, _m: &mut HashMap<String, UserIdentity>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_secret_key(&self, _name: &str, _user_type: UserType) -> Result<String> {
            Err(Error::InvalidArgument)
        }

        async fn save_group_info(&self, _name: &str, _item: GroupInfo) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn delete_group_info(&self, _name: &str) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_group(&self, _name: &str, _m: &mut HashMap<String, GroupInfo>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_groups(&self, _m: &mut HashMap<String, GroupInfo>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn save_policy_doc(&self, _name: &str, _item: PolicyDoc) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn delete_policy_doc(&self, _name: &str) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_policy(&self, _name: &str) -> Result<PolicyDoc> {
            Err(Error::InvalidArgument)
        }

        async fn load_policy_doc(&self, _name: &str, _m: &mut HashMap<String, PolicyDoc>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_policy_docs(&self, _m: &mut HashMap<String, PolicyDoc>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn save_mapped_policy(
            &self,
            _name: &str,
            _user_type: UserType,
            _is_group: bool,
            _item: MappedPolicy,
            _ttl: Option<usize>,
        ) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn delete_mapped_policy(&self, _name: &str, _user_type: UserType, _is_group: bool) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_mapped_policy(
            &self,
            _name: &str,
            _user_type: UserType,
            _is_group: bool,
            _m: &mut HashMap<String, MappedPolicy>,
        ) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_mapped_policies(
            &self,
            _user_type: UserType,
            _is_group: bool,
            _m: &mut HashMap<String, MappedPolicy>,
        ) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_all(&self, _cache: &Cache) -> Result<()> {
            Err(Error::Io(std::io::Error::other("initial load failed")))
        }
    }

    #[derive(Clone)]
    struct DelayedTempUserVisibilityStore {
        saved_user: Arc<Mutex<Option<UserIdentity>>>,
        missing_on_delete: bool,
        load_attempts: Arc<AtomicUsize>,
        visible_after_attempt: usize,
        block_account_save: Arc<AtomicBool>,
        account_save_started: Arc<Notify>,
        release_account_save: Arc<Notify>,
        block_account_load: Arc<AtomicBool>,
        account_load_started: Arc<Notify>,
        release_account_load: Arc<Notify>,
    }

    impl DelayedTempUserVisibilityStore {
        fn new(visible_after_attempt: usize) -> Self {
            Self {
                saved_user: Arc::new(Mutex::new(None)),
                missing_on_delete: false,
                load_attempts: Arc::new(AtomicUsize::new(0)),
                visible_after_attempt,
                block_account_save: Arc::new(AtomicBool::new(false)),
                account_save_started: Arc::new(Notify::new()),
                release_account_save: Arc::new(Notify::new()),
                block_account_load: Arc::new(AtomicBool::new(false)),
                account_load_started: Arc::new(Notify::new()),
                release_account_load: Arc::new(Notify::new()),
            }
        }
    }

    #[async_trait::async_trait]
    impl Store for DelayedTempUserVisibilityStore {
        fn has_watcher(&self) -> bool {
            false
        }

        async fn save_iam_config<Item: Serialize + Send>(&self, _item: Item, _path: impl AsRef<str> + Send) -> Result<()> {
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
            _name: &str,
            user_type: UserType,
            item: UserIdentity,
            _ttl: Option<usize>,
        ) -> Result<()> {
            if matches!(user_type, UserType::Svc | UserType::Sts) && self.block_account_save.load(Ordering::SeqCst) {
                self.account_save_started.notify_one();
                self.release_account_save.notified().await;
            }
            *self.saved_user.lock().expect("saved_user mutex poisoned") = Some(item);
            Ok(())
        }

        async fn delete_user_identity(&self, name: &str, _user_type: UserType) -> Result<()> {
            *self.saved_user.lock().expect("saved_user mutex poisoned") = None;
            if self.missing_on_delete {
                return Err(Error::NoSuchUser(name.into()));
            }
            Ok(())
        }

        async fn load_user_identity(&self, name: &str, _user_type: UserType) -> Result<UserIdentity> {
            let attempt = self.load_attempts.fetch_add(1, Ordering::SeqCst) + 1;
            if attempt <= self.visible_after_attempt {
                return Err(Error::NoSuchUser(name.to_string()));
            }

            let mut loaded = self
                .saved_user
                .lock()
                .expect("saved_user mutex poisoned")
                .clone()
                .ok_or_else(|| Error::NoSuchUser(name.to_string()))?;
            // Mirror `ObjectStore::load_user_identity`, which decodes JWT claims from the session token.
            if let Ok(claims) = extract_jwt_claims(&loaded) {
                loaded.credentials.claims = Some(claims);
            }
            Ok(loaded)
        }

        async fn load_user(&self, name: &str, user_type: UserType, m: &mut HashMap<String, UserIdentity>) -> Result<()> {
            let loaded = self
                .saved_user
                .lock()
                .expect("saved_user mutex poisoned")
                .clone()
                .ok_or_else(|| Error::NoSuchUser(name.to_string()))?;
            let matches_user_type = match user_type {
                UserType::Sts => loaded.credentials.is_temp(),
                UserType::Svc => loaded.credentials.is_service_account(),
                UserType::Reg => !loaded.credentials.is_temp() && !loaded.credentials.is_service_account(),
                UserType::None => false,
            };
            if !matches_user_type {
                return Err(Error::NoSuchUser(name.to_string()));
            }
            if self.block_account_load.load(Ordering::SeqCst) {
                self.account_load_started.notify_one();
                self.release_account_load.notified().await;
            }
            m.insert(name.to_string(), loaded);
            Ok(())
        }

        async fn load_users(&self, _user_type: UserType, _m: &mut HashMap<String, UserIdentity>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_secret_key(&self, _name: &str, _user_type: UserType) -> Result<String> {
            Err(Error::InvalidArgument)
        }

        async fn save_group_info(&self, _name: &str, _item: GroupInfo) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn delete_group_info(&self, _name: &str) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_group(&self, _name: &str, _m: &mut HashMap<String, GroupInfo>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_groups(&self, _m: &mut HashMap<String, GroupInfo>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn save_policy_doc(&self, _name: &str, _item: PolicyDoc) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn delete_policy_doc(&self, _name: &str) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_policy(&self, _name: &str) -> Result<PolicyDoc> {
            Err(Error::InvalidArgument)
        }

        async fn load_policy_doc(&self, _name: &str, _m: &mut HashMap<String, PolicyDoc>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_policy_docs(&self, _m: &mut HashMap<String, PolicyDoc>) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn save_mapped_policy(
            &self,
            _name: &str,
            _user_type: UserType,
            _is_group: bool,
            _item: MappedPolicy,
            _ttl: Option<usize>,
        ) -> Result<()> {
            Ok(())
        }

        async fn delete_mapped_policy(&self, _name: &str, _user_type: UserType, _is_group: bool) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_mapped_policy(
            &self,
            _name: &str,
            _user_type: UserType,
            _is_group: bool,
            _m: &mut HashMap<String, MappedPolicy>,
        ) -> Result<()> {
            Err(Error::NoSuchPolicy)
        }

        async fn load_mapped_policies(
            &self,
            _user_type: UserType,
            _is_group: bool,
            _m: &mut HashMap<String, MappedPolicy>,
        ) -> Result<()> {
            Err(Error::InvalidArgument)
        }

        async fn load_all(&self, _cache: &Cache) -> Result<()> {
            Ok(())
        }
    }

    fn build_test_temp_credentials() -> Credentials {
        Credentials {
            access_key: "STSACCESS123".to_string(),
            secret_key: "test-secret-key".to_string(),
            session_token: "test-session-token".to_string(),
            expiration: Some(OffsetDateTime::now_utc() + time::Duration::hours(1)),
            status: STATUS_ENABLED.to_string(),
            parent_user: "parent-user".to_string(),
            groups: Some(vec!["console-admins".to_string()]),
            claims: None,
            name: None,
            description: None,
        }
    }

    fn build_test_iam_cache<T: Store>(api: T) -> IamCache<T> {
        let (sender, _receiver) = mpsc::channel::<i64>(1);
        IamCache {
            cache: Cache::default(),
            api,
            state: Arc::new(AtomicU8::new(IamState::Ready as u8)),
            loading: Arc::new(AtomicBool::new(false)),
            roles: HashMap::new(),
            send_chan: sender,
            last_timestamp: AtomicI64::new(0),
            sync_failures: AtomicU64::new(0),
            sync_successes: AtomicU64::new(0),
            last_sync_duration_millis: AtomicU64::new(0),
        }
    }

    #[tokio::test]
    async fn credential_boundary_existing_user_logs_omit_credentials() {
        use tracing::instrument::WithSubscriber;

        let cache = build_test_iam_cache(FailingInitialLoadStore);
        let identity = UserIdentity::new(Credentials {
            access_key: "LOGACCESS-PRIVATE-TAIL".to_string(),
            secret_key: "Qstored-secret-valueZ".to_string(),
            status: STATUS_ENABLED.to_string(),
            ..Default::default()
        });
        cache
            .cache
            .add_or_update_user(&identity.credentials.access_key, &identity, OffsetDateTime::now_utc());
        let log = tempfile::NamedTempFile::new().expect("capture file");
        let writer = log.reopen().expect("capture writer");
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::DEBUG)
            .with_ansi(false)
            .without_time()
            .with_writer(move || writer.try_clone().expect("clone capture writer"))
            .finish();
        let result = cache
            .add_user(
                &identity.credentials.access_key,
                &AddOrUpdateUserReq {
                    secret_key: "replacement-secret".to_string(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .with_subscriber(subscriber)
            .await;
        assert!(
            matches!(result, Err(Error::IAMActionNotAllowed)),
            "a store without conditional regular-user writes must reject the update"
        );
        let retained = cache.cache.snapshot();
        let retained = retained
            .users
            .get(&identity.credentials.access_key)
            .expect("existing user retained");
        assert_eq!(retained.credentials.secret_key, identity.credentials.secret_key);
        let captured = std::fs::read_to_string(log.path()).expect("read captured logs");
        assert!(
            captured.contains(EVENT_USER_UPDATE_EXISTING) || captured.contains("IAM user already exists"),
            "the existing-user diagnostic must be captured"
        );
        for forbidden in [
            &identity.credentials.access_key,
            &identity.credentials.secret_key,
            "Q***Z|20",
            "secret_key",
            "session_token",
            "credentials",
        ] {
            assert!(!captured.contains(forbidden), "credential material must not appear in logs: {forbidden}");
        }
    }

    #[tokio::test]
    async fn user_policy_snapshot_keeps_one_publication() {
        let iam = build_test_iam_cache(FailingInitialLoadStore);
        let user = UserIdentity::new(Credentials {
            access_key: "alice".to_owned(),
            secret_key: "alice-fixture-secret".to_owned(),
            status: STATUS_ENABLED.to_owned(),
            ..Default::default()
        });
        let now = OffsetDateTime::now_utc();
        let mut group = GroupInfo::new(vec!["alice".to_owned()]);
        let policy = PolicyDoc::new(Policy {
            version: "old".into(),
            ..Policy::default()
        });
        iam.cache.with_write_lock(|cache| {
            cache.add_or_update_user("alice", &user, now);
            cache.add_or_update_user_policy("alice", &MappedPolicy::new("direct"), now);
            cache.add_or_update_user_group_membership("alice", &HashSet::from(["team".to_owned()]), now);
            cache.add_or_update_group("team", &group, now);
            cache.add_or_update_group_policy("team", &MappedPolicy::new("shared"), now);
            cache.add_or_update_policy_doc("shared", &policy, now);
        });

        let before = iam.user_policy_snapshot("alice").expect("initial publication");
        group.status = STATUS_DISABLED.to_owned();
        let updated = PolicyDoc::new(Policy {
            version: "new".into(),
            ..Policy::default()
        });
        iam.cache.with_write_lock(|cache| {
            cache.add_or_update_user_policy("alice", &MappedPolicy::new("updated"), now);
            cache.add_or_update_group("team", &group, now);
            cache.add_or_update_policy_doc("shared", &updated, now);
        });
        let after = iam.user_policy_snapshot("alice").expect("new publication");

        assert_eq!(before.info.policy_name.as_deref(), Some("direct"));
        assert_eq!(before.active_group_policies("team").expect("enabled group"), ["shared"]);
        assert_eq!(before.policy_doc("shared").expect("original document").policy.version, "old");
        assert_eq!(after.info.policy_name.as_deref(), Some("updated"));
        assert!(after.active_group_policies("team").expect("disabled group").is_empty());
        assert_eq!(after.policy_doc("shared").expect("updated document").policy.version, "new");
    }

    #[tokio::test]
    async fn disabled_group_preserves_direct_and_other_group_policies() {
        for credential_groups in [false, true] {
            let iam = build_test_iam_cache(FailingInitialLoadStore);
            let groups = vec!["disabled".to_string(), "enabled".to_string()];
            let user = UserIdentity::new(Credentials {
                access_key: "alice".to_string(),
                secret_key: "alice-secret".to_string(),
                status: STATUS_ENABLED.to_string(),
                groups: credential_groups.then(|| groups.clone()),
                ..Default::default()
            });
            let now = OffsetDateTime::now_utc();
            iam.cache.add_or_update_user("alice", &user, now);
            iam.cache
                .add_or_update_user_policy("alice", &MappedPolicy::new("direct-deny"), now);
            if !credential_groups {
                iam.cache
                    .add_or_update_user_group_membership("alice", &groups.iter().cloned().collect(), now);
            }
            for (group, status, policy) in [
                ("disabled", STATUS_DISABLED, "disabled-grant"),
                ("enabled", STATUS_ENABLED, "other-group-deny"),
            ] {
                iam.cache.add_or_update_group(
                    group,
                    &GroupInfo {
                        status: status.to_string(),
                        members: vec!["alice".to_string()],
                        ..Default::default()
                    },
                    now,
                );
                iam.cache.add_or_update_group_policy(group, &MappedPolicy::new(policy), now);
            }
            let policies: HashSet<_> = iam
                .policy_db_get("alice", &None)
                .await
                .expect("user policy lookup")
                .into_iter()
                .collect();
            assert_eq!(policies, HashSet::from(["direct-deny".to_string(), "other-group-deny".to_string()]));
            assert!(
                iam.policy_db_get_internal("disabled", true, false)
                    .await
                    .expect("disabled group lookup")
                    .0
                    .is_empty()
            );
        }
    }

    #[tokio::test]
    async fn sts_policy_lookup_ignores_colliding_regular_user_mapping() {
        let iam = build_test_iam_cache(FailingInitialLoadStore);
        let parent = "TwyekekG2eMes0qk9Tgh7KXEitwGi1z2W1f2KccrXGA";
        let user = UserIdentity::new(Credentials {
            access_key: parent.to_string(),
            secret_key: "regular-user-secret".to_string(),
            status: STATUS_ENABLED.to_string(),
            ..Default::default()
        });
        let now = OffsetDateTime::now_utc();
        iam.cache.add_or_update_user(parent, &user, now);
        iam.cache
            .add_or_update_user_policy(parent, &MappedPolicy::new("regular-policy"), now);
        iam.cache
            .add_or_update_sts_policy(parent, &MappedPolicy::new("oidc-policy"), now);

        assert_eq!(
            iam.policy_db_get(parent, &None).await.expect("regular lookup should succeed"),
            vec!["regular-policy"]
        );
        assert_eq!(
            iam.sts_policy_db_get(parent, &None).await.expect("STS lookup should succeed"),
            vec!["oidc-policy"]
        );
    }

    #[tokio::test]
    async fn oidc_revocation_requires_the_same_provider_parent_and_stored_session() {
        let store = DelayedTempUserVisibilityStore::new(0);
        let cache = Arc::new(build_test_iam_cache(store.clone()));
        let iam = crate::sys::IamSys::new(cache.clone());
        let mut credential = build_test_temp_credentials();
        credential.claims = Some(HashMap::from([
            ("iss".into(), json!("rustfs-oidc")),
            ("sub".into(), json!("external-subject")),
            ("oidc_provider".into(), json!("corp")),
        ]));
        let user = UserIdentity::from(credential.clone());
        let parent = &credential.parent_user;
        cache
            .cache
            .add_or_update_sts_account(&credential.access_key, &user, OffsetDateTime::now_utc());
        *store.saved_user.lock().unwrap() = Some(user.clone());
        assert!(iam.has_oidc_provider_references("corp"));
        assert!(!iam.has_oidc_provider_references("corp-second"));
        let mut revoked = vec!["previous-call".to_owned()];
        for (provider, subject) in [("corp-second", parent.as_str()), ("corp", "another-principal")] {
            iam.revoke_local_oidc_sessions_tracked(provider, subject, &mut revoked)
                .await
                .expect("unmatched selector");
            assert!(revoked.is_empty());
        }
        assert_eq!(store.load_attempts.load(Ordering::SeqCst), 0);
        let mut successor = user.clone();
        successor.credentials.session_token = "successor-session".into();
        *store.saved_user.lock().unwrap() = Some(successor);
        iam.revoke_local_oidc_sessions_tracked("corp", parent, &mut revoked)
            .await
            .expect("skip replacement");
        assert!(revoked.is_empty());
        assert!(store.saved_user.lock().unwrap().is_some());
        assert!(iam.has_oidc_provider_references("corp"));
        *store.saved_user.lock().unwrap() = Some(user.clone());
        iam.revoke_local_oidc_sessions_tracked("corp", parent, &mut revoked)
            .await
            .expect("revoke original session");
        assert_eq!(revoked, [credential.access_key.as_str()]);
        assert!(store.saved_user.lock().unwrap().is_none());
        assert!(!iam.has_oidc_provider_references("corp"));
        assert!(iam.list_sts_accounts(parent).await.unwrap().is_empty());
        iam.revoke_local_oidc_sessions("corp", parent)
            .await
            .expect("idempotent legacy call");

        let mut missing = DelayedTempUserVisibilityStore::new(0);
        missing.missing_on_delete = true;
        *missing.saved_user.lock().expect("seed session") = Some(user.clone());
        let cache = Arc::new(build_test_iam_cache(missing));
        cache
            .cache
            .add_or_update_sts_account(&credential.access_key, &user, OffsetDateTime::now_utc());
        let iam = crate::sys::IamSys::new(cache);
        iam.revoke_local_oidc_sessions_tracked("corp", parent, &mut revoked)
            .await
            .expect("session already gone at delete");
        assert!(revoked.is_empty());
        assert!(!iam.has_oidc_provider_references("corp"));
    }

    #[tokio::test]
    async fn set_temp_user_retries_until_sts_identity_becomes_visible() {
        let store = DelayedTempUserVisibilityStore::new(2);
        let cache = build_test_iam_cache(store.clone());
        let cred = build_test_temp_credentials();

        let updated_at = cache
            .set_temp_user(&cred.access_key, &cred, None)
            .await
            .expect("temp user should succeed once persistence becomes visible");

        assert!(updated_at <= OffsetDateTime::now_utc());
        assert_eq!(store.load_attempts.load(Ordering::SeqCst), 3);

        let snapshot = cache.cache.snapshot();
        let sts_identity = snapshot
            .sts_accounts
            .get(&cred.access_key)
            .expect("verified temp user should be cached");
        assert_eq!(sts_identity.credentials.parent_user, cred.parent_user);
    }

    #[tokio::test]
    async fn set_temp_user_caches_claims_decoded_by_the_store() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let cache = build_test_iam_cache(DelayedTempUserVisibilityStore::new(0));
        let mut cred = build_test_temp_credentials();
        let claims = HashMap::from([
            ("sub".to_string(), json!("subject-123")),
            (
                "exp".to_string(),
                json!((OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp()),
            ),
        ]);
        cred.session_token = jwt_sign(&claims, &cred.secret_key).expect("sign session token");

        cache
            .set_temp_user(&cred.access_key, &cred, None)
            .await
            .expect("temp user should be stored");

        let listed = cache
            .list_sts_accounts(&cred.parent_user)
            .await
            .expect("temp user should be listable");
        assert_eq!(listed.len(), 1);
        assert!(listed[0].session_token.is_empty());
        assert_eq!(
            listed[0].claims.as_ref().and_then(|claims| claims.get("sub")),
            Some(&json!("subject-123")),
            "the issuing node must cache decoded JWT claims so listed STS sessions retain provider identity"
        );
    }

    #[tokio::test]
    async fn set_temp_user_with_generation_preserves_sts_generation_and_decoded_claims() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let store = DelayedTempUserVisibilityStore::new(0);
        let cache = build_test_iam_cache(store.clone());
        let mut cred = build_test_temp_credentials();
        let claims = HashMap::from([
            ("sub".to_string(), json!("oidc-subject-456")),
            (
                "exp".to_string(),
                json!((OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp()),
            ),
        ]);
        cred.session_token = jwt_sign(&claims, &cred.secret_key).expect("sign session token");
        let generation = [0x5Au8; 16];

        cache
            .set_temp_user_with_generation(&cred.access_key, &cred, None, Some(generation))
            .await
            .expect("temp user with generation should be stored");

        let persisted = store
            .saved_user
            .lock()
            .expect("saved_user mutex poisoned")
            .clone()
            .expect("persisted STS identity");
        assert_eq!(persisted.sts_generation, Some(generation));

        let snapshot = cache.cache.snapshot();
        let cached = snapshot.sts_accounts.get(&cred.access_key).expect("cached STS identity");
        assert_eq!(cached.sts_generation, Some(generation));
        assert_eq!(
            cached.credentials.claims.as_ref().and_then(|c| c.get("sub")),
            Some(&json!("oidc-subject-456"))
        );

        let listed = cache
            .list_sts_accounts(&cred.parent_user)
            .await
            .expect("temp user should be listable");
        assert_eq!(listed.len(), 1);
        assert!(listed[0].session_token.is_empty());
        assert_eq!(listed[0].claims.as_ref().and_then(|c| c.get("sub")), Some(&json!("oidc-subject-456")));
    }

    #[tokio::test]
    async fn set_temp_user_fails_when_sts_identity_never_becomes_visible() {
        let store = DelayedTempUserVisibilityStore::new(TEMP_USER_PERSISTENCE_VERIFY_MAX_RETRIES + 1);
        let cache = build_test_iam_cache(store.clone());
        let cred = build_test_temp_credentials();

        let err = cache
            .set_temp_user(&cred.access_key, &cred, None)
            .await
            .expect_err("temp user should fail when persistence never becomes visible");

        assert!(matches!(err, Error::NoSuchUser(user) if user == cred.access_key));
        assert_eq!(store.load_attempts.load(Ordering::SeqCst), TEMP_USER_PERSISTENCE_VERIFY_MAX_RETRIES + 1);

        let snapshot = cache.cache.snapshot();
        assert!(
            !snapshot.sts_accounts.contains_key(&cred.access_key),
            "cache must not publish a temp user that was not durably visible"
        );
    }

    #[test]
    fn update_user_with_claims_accepts_expired_service_account_token_without_stored_expiration() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let cache = build_test_iam_cache(FailingInitialLoadStore);
        let access_key = "EXPIREDSERVICE01";
        let secret_key = "expiredServiceSecret123";
        let expired_at = OffsetDateTime::now_utc() - time::Duration::hours(1);
        let metadata = HashMap::from([
            ("parent".to_string(), Value::String("parent-user".to_string())),
            (iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string())),
            ("exp".to_string(), Value::Number(expired_at.unix_timestamp().into())),
        ]);
        let credentials = Credentials {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            session_token: jwt_sign(&metadata, secret_key).expect("sign expired service account token"),
            status: auth::ACCOUNT_ON.to_string(),
            parent_user: "parent-user".to_string(),
            expiration: None,
            claims: None,
            ..Default::default()
        };

        cache
            .update_user_with_claims(access_key, UserIdentity::new(credentials), true)
            .expect("expired service account token with no stored expiration should cache");

        let snapshot = cache.cache.snapshot();
        let cached = snapshot.users.get(access_key).expect("cached service account");
        assert_eq!(
            cached.credentials.claims.as_ref().and_then(|claims| claims.get("parent")),
            Some(&json!("parent-user"))
        );
        assert_eq!(
            cached.credentials.expiration.map(|expiration| expiration.unix_timestamp()),
            Some(expired_at.unix_timestamp()),
            "the verified token exp backfills the missing expiration"
        );
        assert!(!cached.credentials.is_valid(), "a hydrated expired service account must not authenticate");
    }

    fn hydration_test_credentials(expiration: Option<OffsetDateTime>) -> Credentials {
        Credentials {
            access_key: "SERVICEACCOUNT01".to_string(),
            secret_key: "serviceAccountSecret123".to_string(),
            status: auth::ACCOUNT_ON.to_string(),
            parent_user: "parent-user".to_string(),
            expiration,
            ..Default::default()
        }
    }

    fn service_account_claims_with_exp(exp: Value) -> HashMap<String, Value> {
        HashMap::from([
            ("parent".to_string(), Value::String("parent-user".to_string())),
            (iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string())),
            ("exp".to_string(), exp),
        ])
    }

    fn service_account_credentials_with_expiration(
        access_key: &str,
        secret_key: &str,
        expiration: Option<OffsetDateTime>,
        claims: &HashMap<String, Value>,
    ) -> Credentials {
        Credentials {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            session_token: jwt_sign(claims, secret_key).expect("sign service account token"),
            status: auth::ACCOUNT_ON.to_string(),
            parent_user: "parent-user".to_string(),
            expiration,
            claims: None,
            ..Default::default()
        }
    }

    #[test]
    fn hydrate_expiration_clamps_desynced_future_stored_expiration_to_expired_claim() {
        let stored_expiration = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let expired_at = OffsetDateTime::now_utc() - time::Duration::hours(1);
        let mut credentials = hydration_test_credentials(Some(stored_expiration));
        assert!(credentials.is_valid(), "fixture future stored expiration is valid before hydration");

        hydrate_expiration_from_claims(
            &mut credentials,
            &HashMap::from([("exp".to_string(), json!(expired_at.unix_timestamp()))]),
        );

        assert_eq!(
            credentials.expiration.map(|expiration| expiration.unix_timestamp()),
            Some(expired_at.unix_timestamp())
        );
        assert!(!credentials.is_valid(), "the expired JWT exp must override a later stored expiration");
    }

    #[test]
    fn hydrate_expiration_floors_fractional_exp_claims() {
        let future_at = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let future_seconds = future_at.unix_timestamp();
        let future_exp = serde_json::Number::from_f64(future_seconds as f64 + 0.9).expect("finite fractional exp");
        let mut credentials = hydration_test_credentials(None);

        hydrate_expiration_from_claims(&mut credentials, &HashMap::from([("exp".to_string(), Value::Number(future_exp))]));

        assert_eq!(credentials.expiration.map(|expiration| expiration.unix_timestamp()), Some(future_seconds));
        assert!(
            credentials.is_valid(),
            "a future fractional exp must floor to its second and remain valid"
        );

        let past_at = OffsetDateTime::now_utc() - time::Duration::hours(1);
        let past_seconds = past_at.unix_timestamp();
        let past_exp = serde_json::Number::from_f64(past_seconds as f64 + 0.9).expect("finite fractional exp");
        let mut credentials = hydration_test_credentials(None);

        hydrate_expiration_from_claims(&mut credentials, &HashMap::from([("exp".to_string(), Value::Number(past_exp))]));

        assert_eq!(credentials.expiration.map(|expiration| expiration.unix_timestamp()), Some(past_seconds));
        assert!(!credentials.is_valid(), "an expired fractional exp must floor to an expired second");
    }

    #[test]
    fn hydrate_expiration_fails_closed_for_negative_and_out_of_range_exp() {
        for exp in [json!(-1), json!(i64::MAX), json!(u64::MAX), json!(-1.5), json!(1e30)] {
            let mut credentials = hydration_test_credentials(Some(OffsetDateTime::now_utc() + time::Duration::hours(1)));

            hydrate_expiration_from_claims(&mut credentials, &HashMap::from([("exp".to_string(), exp)]));

            assert_eq!(
                credentials.expiration,
                Some(OffsetDateTime::UNIX_EPOCH),
                "invalid exp must clamp to the Unix epoch"
            );
            assert!(!credentials.is_valid(), "a fail-closed expiration must reject authentication");
        }
    }

    #[test]
    fn hydrate_expiration_fails_closed_for_malformed_exp_claims() {
        for exp in [
            json!("1700000000"),
            json!(false),
            json!({"seconds": 1700000000u64}),
            json!([1700000000u64]),
        ] {
            let mut credentials = hydration_test_credentials(Some(OffsetDateTime::now_utc() + time::Duration::hours(1)));

            hydrate_expiration_from_claims(&mut credentials, &HashMap::from([("exp".to_string(), exp)]));

            assert_eq!(
                credentials.expiration,
                Some(OffsetDateTime::UNIX_EPOCH),
                "malformed exp must clamp to the Unix epoch"
            );
            assert!(!credentials.is_valid(), "a malformed exp must fail closed");
        }
    }

    #[test]
    fn hydrate_expiration_leaves_stored_expiration_for_absent_or_null_exp() {
        let stored = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let claims_without_exp = HashMap::from([("parent".to_string(), Value::String("parent-user".to_string()))]);
        let claims_with_null_exp = HashMap::from([("exp".to_string(), Value::Null)]);

        let mut credentials = hydration_test_credentials(Some(stored));
        hydrate_expiration_from_claims(&mut credentials, &claims_without_exp);
        assert_eq!(
            credentials.expiration,
            Some(stored),
            "an absent exp leaves the stored expiration untouched"
        );
        assert!(credentials.is_valid());

        let mut credentials = hydration_test_credentials(Some(stored));
        hydrate_expiration_from_claims(&mut credentials, &claims_with_null_exp);
        assert_eq!(credentials.expiration, Some(stored), "a null exp leaves the stored expiration untouched");
        assert!(credentials.is_valid());

        let mut credentials = hydration_test_credentials(None);
        hydrate_expiration_from_claims(&mut credentials, &claims_without_exp);
        assert_eq!(credentials.expiration, None, "an absent exp does not invent an expiration");

        let mut credentials = hydration_test_credentials(None);
        hydrate_expiration_from_claims(&mut credentials, &claims_with_null_exp);
        assert_eq!(credentials.expiration, None, "a null exp does not invent an expiration");
    }

    #[test]
    fn hydrate_expiration_keeps_stored_subsecond_value_on_equal_second_bound() {
        let stored = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let mut credentials = hydration_test_credentials(Some(stored));

        hydrate_expiration_from_claims(&mut credentials, &HashMap::from([("exp".to_string(), json!(stored.unix_timestamp()))]));

        assert_eq!(
            credentials.expiration,
            Some(stored),
            "equal whole-second bounds preserve the stored value"
        );
    }

    #[tokio::test]
    async fn check_key_rejects_service_account_with_desynced_or_malformed_exp() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let cache = Arc::new(build_test_iam_cache(FailingInitialLoadStore));
        let iam = crate::sys::IamSys::new(Arc::clone(&cache));
        let expired_at = OffsetDateTime::now_utc() - time::Duration::hours(1);
        let future_expiration = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let cases = [
            (
                "DESYNCEDSA0001",
                "desyncedServiceSecret01",
                json!(expired_at.unix_timestamp()),
                expired_at.unix_timestamp(),
            ),
            ("MALFORMEDSA001", "malformedServiceSecret1", json!("not-a-number"), 0),
            ("BOOLSA00000001", "boolExpServiceSecret1", json!(true), 0),
            ("OBJSA000000001", "objectExpServiceSecret", json!({"exp": 1}), 0),
            ("ARRAYSA0000001", "arrayExpServiceSecret1", json!([expired_at.unix_timestamp()]), 0),
        ];

        for (access_key, secret_key, exp, expected_timestamp) in cases {
            let credentials = service_account_credentials_with_expiration(
                access_key,
                secret_key,
                Some(future_expiration),
                &service_account_claims_with_exp(exp),
            );
            assert!(
                credentials.is_valid(),
                "{access_key}: fixture stored expiration is valid before hydration"
            );
            if let Err(error) = cache.update_user_with_claims(access_key, UserIdentity::new(credentials), true) {
                panic!("{access_key}: service account with invalid token exp should still cache fail-closed: {error}");
            }

            let snapshot = cache.cache.snapshot();
            let cached = snapshot.users.get(access_key).expect("cached service account");
            assert_eq!(
                cached.credentials.expiration.map(|expiration| expiration.unix_timestamp()),
                Some(expected_timestamp),
                "{access_key}: hydrated expiration"
            );
            assert!(!cached.credentials.is_valid(), "{access_key}: hydrated credential must not be valid");
            drop(snapshot);

            let (looked_up, valid) = iam
                .check_key(access_key)
                .await
                .expect("check_key should resolve cached service account");
            assert!(looked_up.is_some(), "{access_key}: service account should resolve");
            assert!(!valid, "{access_key}: expired or malformed token exp must reject check_key");
        }
    }

    #[tokio::test]
    async fn check_key_accepts_service_account_with_future_fractional_exp() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let cache = Arc::new(build_test_iam_cache(FailingInitialLoadStore));
        let iam = crate::sys::IamSys::new(Arc::clone(&cache));
        let access_key = "FLOATSA0000001";
        let secret_key = "floatExpServiceSecret1";
        let future_at = OffsetDateTime::now_utc() + time::Duration::hours(1);
        let future_seconds = future_at.unix_timestamp();
        let exp = serde_json::Number::from_f64(future_seconds as f64 + 0.75).expect("finite fractional exp");
        let credentials = service_account_credentials_with_expiration(
            access_key,
            secret_key,
            None,
            &service_account_claims_with_exp(Value::Number(exp)),
        );
        cache
            .update_user_with_claims(access_key, UserIdentity::new(credentials), true)
            .expect("service account with fractional exp should cache");

        let snapshot = cache.cache.snapshot();
        let cached = snapshot.users.get(access_key).expect("cached service account");
        assert_eq!(
            cached.credentials.expiration.map(|expiration| expiration.unix_timestamp()),
            Some(future_seconds),
            "a floating-point NumericDate exp must hydrate at its floored second"
        );
        assert!(cached.credentials.is_valid());
        drop(snapshot);

        let (looked_up, valid) = iam
            .check_key(access_key)
            .await
            .expect("check_key should resolve cached service account");
        assert!(looked_up.is_some());
        assert!(valid, "a future fractional exp must remain valid after hydration");
    }

    #[tokio::test]
    async fn service_account_notification_cannot_overwrite_concurrent_update() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let store = DelayedTempUserVisibilityStore::new(0);
        let cache = Arc::new(build_test_iam_cache(store.clone()));
        let access_key = "SERIALIZEDSERVICE01";
        let secret_key = "serializedServiceSecret123";
        let metadata = HashMap::from([
            ("parent".to_string(), Value::String("parent-user".to_string())),
            (iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string())),
        ]);
        let credentials = Credentials {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            session_token: jwt_sign(&metadata, secret_key).expect("sign service account token"),
            status: auth::ACCOUNT_ON.to_string(),
            parent_user: "parent-user".to_string(),
            claims: Some(metadata),
            description: Some("old".to_string()),
            ..Default::default()
        };
        cache.add_service_account(credentials).await.expect("seed service account");

        store.block_account_load.store(true, Ordering::SeqCst);
        let notification = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.user_notification_handler(access_key, UserType::Svc).await })
        };
        store.account_load_started.notified().await;

        let update = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move {
                cache
                    .update_service_account(
                        access_key,
                        UpdateServiceAccountOpts {
                            session_policy: None,
                            secret_key: None,
                            name: None,
                            description: Some("new".to_string()),
                            expiration: None,
                            status: None,
                            parent_user: None,
                            allow_site_replicator_account: false,
                        },
                    )
                    .await
            })
        };
        tokio::task::yield_now().await;
        assert!(!update.is_finished(), "update must wait for the in-flight cache refresh");

        store.release_account_load.notify_one();
        notification.await.expect("notification task").expect("notification refresh");
        update.await.expect("update task").expect("service account update");

        let snapshot = cache.cache.snapshot();
        assert_eq!(
            snapshot
                .users
                .get(access_key)
                .and_then(|identity| identity.credentials.description.as_deref()),
            Some("new")
        );
    }

    #[tokio::test]
    async fn concurrent_service_account_create_cannot_overwrite_first_writer() {
        let store = DelayedTempUserVisibilityStore::new(0);
        store.block_account_save.store(true, Ordering::SeqCst);
        let cache = Arc::new(build_test_iam_cache(store.clone()));
        let access_key = "SERIALIZEDSERVICE00";
        let credentials = |secret_key: &str| Credentials {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            status: auth::ACCOUNT_ON.to_string(),
            parent_user: "parent-user".to_string(),
            ..Default::default()
        };

        let first = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.add_service_account(credentials("firstServiceSecret123")).await })
        };
        store.account_save_started.notified().await;

        let second = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.add_service_account(credentials("secondServiceSecret234")).await })
        };
        tokio::task::yield_now().await;
        assert!(!second.is_finished(), "second create must wait for the first writer");

        store.block_account_save.store(false, Ordering::SeqCst);
        store.release_account_save.notify_waiters();
        first.await.expect("first create task").expect("first create");
        let err = second
            .await
            .expect("second create task")
            .expect_err("duplicate create must fail");

        assert_eq!(err, Error::AccessKeyAlreadyExists);
        assert_eq!(
            cache
                .cache
                .snapshot()
                .users
                .get(access_key)
                .map(|identity| identity.credentials.secret_key.as_str()),
            Some("firstServiceSecret123")
        );
    }

    #[tokio::test]
    async fn service_account_notification_cannot_restore_concurrent_delete() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTACCESSKEY".to_string()),
            Some("TESTROOTSECRET123".to_string()),
        );
        let store = DelayedTempUserVisibilityStore::new(0);
        let cache = Arc::new(build_test_iam_cache(store.clone()));
        let access_key = "SERIALIZEDSERVICE02";
        let secret_key = "serializedServiceSecret234";
        let metadata = HashMap::from([
            ("parent".to_string(), Value::String("parent-user".to_string())),
            (iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string())),
        ]);
        let credentials = Credentials {
            access_key: access_key.to_string(),
            secret_key: secret_key.to_string(),
            session_token: jwt_sign(&metadata, secret_key).expect("sign service account token"),
            status: auth::ACCOUNT_ON.to_string(),
            parent_user: "parent-user".to_string(),
            claims: Some(metadata),
            ..Default::default()
        };
        cache.add_service_account(credentials).await.expect("seed service account");

        store.block_account_load.store(true, Ordering::SeqCst);
        let notification = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.user_notification_handler(access_key, UserType::Svc).await })
        };
        store.account_load_started.notified().await;

        let delete = {
            let cache = Arc::clone(&cache);
            tokio::spawn(async move { cache.delete_service_account_with_revision(access_key).await })
        };
        tokio::task::yield_now().await;
        assert!(!delete.is_finished(), "delete must wait for the in-flight cache refresh");

        store.release_account_load.notify_one();
        notification.await.expect("notification task").expect("notification refresh");
        delete.await.expect("delete task").expect("service account delete");

        assert!(!cache.cache.snapshot().users.contains_key(access_key));
        assert!(store.saved_user.lock().expect("saved_user mutex poisoned").is_none());
    }

    #[tokio::test]
    async fn sts_notification_cannot_restore_concurrent_delete() {
        let store = DelayedTempUserVisibilityStore::new(0);
        let cache = Arc::new(build_test_iam_cache(store.clone()));
        let credentials = build_test_temp_credentials();
        let access_key = credentials.access_key.clone();
        cache
            .set_temp_user(&access_key, &credentials, None)
            .await
            .expect("seed temporary account");

        store.block_account_load.store(true, Ordering::SeqCst);
        let notification = {
            let cache = Arc::clone(&cache);
            let access_key = access_key.clone();
            tokio::spawn(async move { cache.user_notification_handler(&access_key, UserType::Sts).await })
        };
        store.account_load_started.notified().await;

        let delete_started = Arc::new(Notify::new());
        let delete = {
            let cache = Arc::clone(&cache);
            let access_key = access_key.clone();
            let delete_started = Arc::clone(&delete_started);
            tokio::spawn(async move {
                delete_started.notify_one();
                cache.delete_user(&access_key, UserType::Sts).await
            })
        };
        delete_started.notified().await;
        tokio::task::yield_now().await;
        let delete_waited_for_notification = !delete.is_finished();

        store.release_account_load.notify_one();
        notification.await.expect("notification task").expect("notification refresh");
        delete.await.expect("delete task").expect("temporary account delete");

        assert!(delete_waited_for_notification, "delete must wait for the in-flight STS cache refresh");
        assert!(!cache.cache.snapshot().sts_accounts.contains_key(&access_key));
        assert!(store.saved_user.lock().expect("saved_user mutex poisoned").is_none());
    }

    #[tokio::test]
    async fn sts_auth_reload_cannot_restore_concurrent_delete() {
        let store = DelayedTempUserVisibilityStore::new(0);
        let cache = Arc::new(build_test_iam_cache(store.clone()));
        let credentials = build_test_temp_credentials();
        let access_key = credentials.access_key.clone();
        cache
            .set_temp_user(&access_key, &credentials, None)
            .await
            .expect("seed temporary account");
        cache.cache.delete_sts_account(&access_key, OffsetDateTime::now_utc());

        store.block_account_load.store(true, Ordering::SeqCst);
        let reload = {
            let cache = Arc::clone(&cache);
            let access_key = access_key.clone();
            tokio::spawn(async move { cache.load_user(&access_key).await })
        };
        store.account_load_started.notified().await;

        let delete_started = Arc::new(Notify::new());
        let delete = {
            let cache = Arc::clone(&cache);
            let access_key = access_key.clone();
            let delete_started = Arc::clone(&delete_started);
            tokio::spawn(async move {
                delete_started.notify_one();
                cache.delete_user(&access_key, UserType::Sts).await
            })
        };
        delete_started.notified().await;
        tokio::task::yield_now().await;
        let delete_waited_for_reload = !delete.is_finished();

        store.release_account_load.notify_one();
        reload.await.expect("reload task").expect("authentication cache reload");
        delete.await.expect("delete task").expect("temporary account delete");

        assert!(delete_waited_for_reload, "delete must wait for the in-flight authentication reload");
        assert!(!cache.cache.snapshot().sts_accounts.contains_key(&access_key));
        assert!(store.saved_user.lock().expect("saved_user mutex poisoned").is_none());
    }

    #[tokio::test]
    async fn sts_create_cannot_restore_concurrent_delete() {
        let store = DelayedTempUserVisibilityStore::new(0);
        store.block_account_save.store(true, Ordering::SeqCst);
        let cache = Arc::new(build_test_iam_cache(store.clone()));
        let credentials = build_test_temp_credentials();
        let access_key = credentials.access_key.clone();

        let create = {
            let cache = Arc::clone(&cache);
            let access_key = access_key.clone();
            tokio::spawn(async move { cache.set_temp_user(&access_key, &credentials, None).await })
        };
        store.account_save_started.notified().await;

        let delete_started = Arc::new(Notify::new());
        let delete = {
            let cache = Arc::clone(&cache);
            let access_key = access_key.clone();
            let delete_started = Arc::clone(&delete_started);
            tokio::spawn(async move {
                delete_started.notify_one();
                cache.delete_user(&access_key, UserType::Sts).await
            })
        };
        delete_started.notified().await;
        tokio::task::yield_now().await;
        let delete_waited_for_create = !delete.is_finished();

        store.block_account_save.store(false, Ordering::SeqCst);
        store.release_account_save.notify_one();
        create.await.expect("create task").expect("temporary account create");
        delete.await.expect("delete task").expect("temporary account delete");

        assert!(delete_waited_for_create, "delete must wait for the in-flight STS create");
        assert!(!cache.cache.snapshot().sts_accounts.contains_key(&access_key));
        assert!(store.saved_user.lock().expect("saved_user mutex poisoned").is_none());
    }

    #[tokio::test]
    async fn sts_delete_preserves_service_account_cache_entry_while_removing_temp_entry() {
        let cache = build_test_iam_cache(DelayedTempUserVisibilityStore::new(0));
        let now = OffsetDateTime::now_utc();
        let service_account_key = "SVCPRESERVED001";
        let service_account = UserIdentity::new(Credentials {
            access_key: service_account_key.to_string(),
            secret_key: "service-account-secret".to_string(),
            session_token: "service-account-session-token".to_string(),
            status: auth::ACCOUNT_ON.to_string(),
            parent_user: "parent-user".to_string(),
            claims: Some(HashMap::from([
                ("parent".to_string(), Value::String("parent-user".to_string())),
                (iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_string())),
            ])),
            ..Default::default()
        });
        assert!(
            service_account.credentials.is_temp() && service_account.credentials.is_service_account(),
            "the fixture must be both temp-shaped and a service account to exercise the eviction guard"
        );
        cache.cache.add_or_update_user(service_account_key, &service_account, now);

        let temp_key = "STSPURGED0001";
        let temp_identity = UserIdentity::new(Credentials {
            access_key: temp_key.to_string(),
            secret_key: "temporary-account-secret".to_string(),
            session_token: "temporary-account-session-token".to_string(),
            status: auth::ACCOUNT_ON.to_string(),
            parent_user: "parent-user".to_string(),
            ..Default::default()
        });
        assert!(
            temp_identity.credentials.is_temp() && !temp_identity.credentials.is_service_account(),
            "the temporary account fixture must not look like a service account"
        );
        cache.cache.add_or_update_user(temp_key, &temp_identity, now);
        cache.cache.add_or_update_sts_account(temp_key, &temp_identity, now);

        cache
            .delete_user(service_account_key, UserType::Sts)
            .await
            .expect("STS eviction must tolerate a key that names a cached service account");
        cache
            .delete_user(temp_key, UserType::Sts)
            .await
            .expect("STS eviction must remove a genuine temporary account");

        let snapshot = cache.cache.snapshot();
        let preserved = snapshot
            .users
            .get(service_account_key)
            .expect("UserType::Sts deletion must preserve the cached service-account identity");
        assert_eq!(preserved.credentials.secret_key, service_account.credentials.secret_key);
        assert!(preserved.credentials.is_service_account());
        assert!(
            !snapshot.sts_accounts.contains_key(service_account_key),
            "the service account must never be moved into STS accounts"
        );
        assert!(
            !snapshot.users.contains_key(temp_key),
            "a genuine temporary account must still be removed from the user cache"
        );
        assert!(
            !snapshot.sts_accounts.contains_key(temp_key),
            "a genuine temporary account must still be removed from the STS cache"
        );
    }

    #[tokio::test]
    async fn test_init_keeps_error_state_when_initial_load_fails() {
        let (sender, receiver) = mpsc::channel::<i64>(1);
        let sys = Arc::new(IamCache {
            api: FailingInitialLoadStore,
            cache: Cache::default(),
            state: Arc::new(AtomicU8::new(IamState::Uninitialized as u8)),
            loading: Arc::new(AtomicBool::new(false)),
            send_chan: sender,
            roles: HashMap::new(),
            last_timestamp: AtomicI64::new(0),
            sync_failures: AtomicU64::new(0),
            sync_successes: AtomicU64::new(0),
            last_sync_duration_millis: AtomicU64::new(0),
        });

        let result = Arc::clone(&sys).init(receiver).await;

        assert!(matches!(result, Err(Error::Io(_))));
        assert!(!sys.is_ready());
        assert_eq!(sys.state.load(Ordering::SeqCst), IamState::Error as u8);
        assert_eq!(sys.sync_failures.load(Ordering::Relaxed), 3);
    }

    #[test]
    fn test_get_iam_format_file_path() {
        let path = get_iam_format_file_path();
        assert!(path.contains(IAM_FORMAT_FILE));
        assert!(path.contains(&*IAM_CONFIG_PREFIX));
        assert_eq!(path, format!("{}/{}", *IAM_CONFIG_PREFIX, IAM_FORMAT_FILE));
    }

    #[test]
    fn test_get_default_policies() {
        let policies = get_default_policies();

        // Should contain some default policies
        assert!(!policies.is_empty());

        // Check that all values are PolicyDoc
        for (name, policy_doc) in &policies {
            assert!(!name.is_empty());
            // PolicyDoc.version is i64, not String
            assert!(policy_doc.version >= 0);
        }
    }

    #[test]
    #[allow(deprecated)]
    fn deprecated_get_default_policyes_matches_current_api() {
        assert_eq!(get_default_policyes().len(), get_default_policies().len());
    }

    #[test]
    fn test_get_token_signing_key() {
        // This function returns the global action credential's secret key
        // In test environment, it might be None
        let key = get_token_signing_key();
        // Just verify it doesn't panic and returns an Option
        if let Some(k) = key {
            assert!(!k.is_empty());
        } // This is acceptable in test environment when None
    }

    #[test]
    fn test_extract_jwt_claims_basic() {
        let user_identity = UserIdentity {
            version: 1,
            sts_generation: None,
            credentials: Credentials {
                access_key: "test-access-key".to_string(),
                secret_key: "test-secret-key".to_string(),
                session_token: "invalid-token".to_string(), // Invalid token for testing error handling
                expiration: None,
                status: "enabled".to_string(),
                parent_user: "".to_string(),
                groups: None,
                claims: Some({
                    let mut claims = HashMap::new();
                    claims.insert("sub".to_string(), json!("test-user"));
                    claims.insert("aud".to_string(), json!("test-audience"));
                    claims
                }),
                name: None,
                description: None,
            },
            update_at: Some(OffsetDateTime::now_utc()),
        };

        let result = extract_jwt_claims(&user_identity);
        // In test environment without proper JWT setup, this should fail
        assert!(result.is_err());
    }

    #[test]
    fn test_extract_jwt_claims_no_claims() {
        let user_identity = UserIdentity {
            version: 1,
            sts_generation: None,
            credentials: Credentials {
                access_key: "test-access-key".to_string(),
                secret_key: "test-secret-key".to_string(),
                session_token: "".to_string(), // Empty token
                expiration: None,
                status: "enabled".to_string(),
                parent_user: "".to_string(),
                groups: None,
                claims: None,
                name: None,
                description: None,
            },
            update_at: Some(OffsetDateTime::now_utc()),
        };

        let result = extract_jwt_claims(&user_identity);
        // Should fail with empty session token
        assert!(result.is_err());
    }

    #[test]
    fn test_filter_policies_empty_bucket() {
        let cache = Cache::default();
        let policy_name = "test-policy";
        let bucket_name = "";

        let (name, policy) = filter_policies(&cache, policy_name, bucket_name);

        // When cache is empty, should return empty name and empty policy
        assert_eq!(name, "");
        assert!(policy.statements.is_empty());
    }

    #[test]
    fn test_filter_policies_with_bucket() {
        let cache = Cache::default();
        let policy_name = "test-policy";
        let bucket_name = "test-bucket";

        let (name, policy) = filter_policies(&cache, policy_name, bucket_name);

        // When cache is empty, should return empty name and empty policy regardless of bucket
        assert_eq!(name, "");
        assert!(policy.statements.is_empty());
    }

    #[test]
    fn test_mapped_policy_operations() {
        let policy_name = "test-policy";
        let mapped_policy = MappedPolicy::new(policy_name);

        // Test that MappedPolicy can be created
        let policies = mapped_policy.to_slice();
        assert!(!policies.is_empty());
        assert!(policies.iter().any(|p| p.contains(policy_name)));
    }

    #[test]
    fn test_user_identity_structure() {
        let credentials = Credentials {
            access_key: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: "".to_string(),
            expiration: None,
            status: "enabled".to_string(),
            parent_user: "parent-user".to_string(),
            groups: Some(vec!["group1".to_string(), "group2".to_string()]),
            claims: None,
            name: None,
            description: None,
        };

        let user_identity = UserIdentity {
            version: 1,
            credentials,
            sts_generation: None,
            update_at: Some(OffsetDateTime::now_utc()),
        };

        // Test basic structure
        assert_eq!(user_identity.version, 1);
        assert_eq!(user_identity.credentials.access_key, "AKIAIOSFODNN7EXAMPLE");
        assert_eq!(user_identity.credentials.secret_key, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY");
        assert_eq!(user_identity.credentials.status, "enabled");
        assert_eq!(user_identity.credentials.parent_user, "parent-user");
        assert_eq!(user_identity.credentials.groups, Some(vec!["group1".to_string(), "group2".to_string()]));
    }

    #[test]
    fn test_policy_structure() {
        let policy = Policy {
            id: Default::default(),
            version: "2012-10-17".to_string(),
            statements: vec![],
        };

        // Test basic structure
        assert_eq!(policy.version, "2012-10-17");
        assert_eq!(policy.statements.len(), 0);
        assert!(policy.is_empty());
    }

    #[test]
    fn test_policy_doc_structure() {
        let policy = Policy {
            id: Default::default(),
            version: "2012-10-17".to_string(),
            statements: vec![],
        };

        let policy_doc = PolicyDoc {
            version: 1,
            policy,
            create_date: Some(OffsetDateTime::now_utc()),
            update_date: Some(OffsetDateTime::now_utc()),
        };

        // Test basic structure
        assert_eq!(policy_doc.version, 1);
        assert_eq!(policy_doc.policy.version, "2012-10-17");
        assert!(policy_doc.policy.statements.is_empty());
    }

    #[test]
    fn test_group_info_basic() {
        // Test that GroupInfo can be created and used
        let group_info = GroupInfo {
            version: 1,
            status: STATUS_ENABLED.to_string(),
            members: vec!["user1".to_string(), "user2".to_string()],
            update_at: Some(OffsetDateTime::now_utc()),
        };

        assert_eq!(group_info.version, 1);
        assert_eq!(group_info.status, STATUS_ENABLED);
        assert_eq!(group_info.members.len(), 2);
        assert!(group_info.members.contains(&"user1".to_string()));
        assert!(group_info.members.contains(&"user2".to_string()));
    }

    #[test]
    fn test_update_service_account_opts() {
        let policy = Policy {
            id: Default::default(),
            version: "2012-10-17".to_string(),
            statements: vec![],
        };

        let opts = UpdateServiceAccountOpts {
            secret_key: Some("new-secret-key".to_string()),
            status: Some(STATUS_ENABLED.to_string()),
            name: Some("service-account-name".to_string()),
            description: Some("Updated service account".to_string()),
            expiration: None,
            session_policy: Some(policy),
            parent_user: None,
            allow_site_replicator_account: false,
        };

        assert_eq!(opts.secret_key, Some("new-secret-key".to_string()));
        assert_eq!(opts.status, Some(STATUS_ENABLED.to_string()));
        assert_eq!(opts.name, Some("service-account-name".to_string()));
        assert_eq!(opts.description, Some("Updated service account".to_string()));
        assert!(opts.session_policy.is_some());
        assert!(opts.expiration.is_none());
    }

    #[test]
    fn test_status_constants() {
        // Test that status constants are properly defined
        assert_eq!(STATUS_ENABLED, "enabled");
        assert_eq!(STATUS_DISABLED, "disabled");
    }

    #[test]
    fn test_session_policy_constants() {
        // Test session policy related constants - these are compile-time constants
        // so we just verify they exist and have expected values
        assert_eq!(SESSION_POLICY_NAME, "sessionPolicy");
        assert_eq!(SESSION_POLICY_NAME_EXTRACTED, "sessionPolicy-extracted");
        // MAX_SVCSESSION_POLICY_SIZE is a positive constant defined at compile time
        assert_eq!(MAX_SVCSESSION_POLICY_SIZE, 4096); // Verify the actual expected value
    }

    #[test]
    fn test_credentials_validation() {
        let credentials = Credentials {
            access_key: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: "".to_string(),
            expiration: None,
            status: "on".to_string(),
            parent_user: "".to_string(),
            groups: None,
            claims: None,
            name: None,
            description: None,
        };

        // Test validation methods
        assert!(credentials.is_valid());
        assert!(!credentials.is_expired());
        assert!(!credentials.is_temp());
        assert!(!credentials.is_service_account());
    }

    #[test]
    fn test_credentials_with_session_token() {
        let credentials = Credentials {
            access_key: "AKIAIOSFODNN7EXAMPLE".to_string(),
            secret_key: "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY".to_string(),
            session_token: "session-token".to_string(),
            expiration: Some(OffsetDateTime::now_utc() + time::Duration::hours(1)),
            status: "on".to_string(),
            parent_user: "".to_string(),
            groups: None,
            claims: None,
            name: None,
            description: None,
        };

        // Test temp credentials
        assert!(credentials.is_valid());
        assert!(!credentials.is_expired());
        assert!(credentials.is_temp());
    }

    #[test]
    fn test_policy_merge() {
        let policy1 = Policy {
            id: Default::default(),
            version: "2012-10-17".to_string(),
            statements: vec![],
        };

        let policy2 = Policy {
            id: Default::default(),
            version: "2012-10-17".to_string(),
            statements: vec![],
        };

        let merged = Policy::merge_policies(vec![policy1, policy2]);
        assert_eq!(merged.version, "2012-10-17");
        assert!(merged.statements.is_empty());
        assert!(merged.is_empty());
    }

    #[test]
    fn test_build_group_desc_preserves_policy_for_disabled_group() {
        let group_info = GroupInfo {
            status: STATUS_DISABLED.to_string(),
            members: vec!["alice".to_string()],
            ..Default::default()
        };
        let mapped_policy = MappedPolicy::new("readonly");

        let desc = build_group_desc("ops", group_info, Some(mapped_policy));

        assert_eq!(desc.name, "ops");
        assert_eq!(desc.status, STATUS_DISABLED);
        assert_eq!(desc.policy, "readonly");
        assert_eq!(desc.members, vec!["alice".to_string()]);
        assert!(desc.updated_at.is_some());
    }

    #[tokio::test]
    async fn delete_policy_propagates_backend_error_and_keeps_cache() {
        // Regression: on the admin delete path (is_from_notify = true), a real backend delete
        // failure (here Error::InvalidArgument, standing in for disk IO / insufficient quorum)
        // must propagate — NOT be swallowed as Ok(()) while evicting the still-persisted policy.
        let cache = build_test_iam_cache(FailingInitialLoadStore);

        let policy = Policy {
            id: Default::default(),
            version: "2012-10-17".to_string(),
            statements: vec![],
        };
        let policy_doc = PolicyDoc {
            version: 1,
            policy,
            create_date: Some(OffsetDateTime::now_utc()),
            update_date: Some(OffsetDateTime::now_utc()),
        };
        cache
            .cache
            .add_or_update_policy_doc("permissive-policy", &policy_doc, OffsetDateTime::now_utc());

        let result = cache.delete_policy("permissive-policy", true).await;

        // Pre-fix this returned Ok(()) (phantom success) and evicted the cache entry.
        assert!(
            result.is_err(),
            "delete_policy must surface a real backend delete failure instead of reporting success"
        );
        assert!(
            cache.cache.snapshot().policy_docs.contains_key("permissive-policy"),
            "cache must not evict a policy whose backend delete failed"
        );
    }

    #[tokio::test]
    async fn policy_db_get_loads_uncached_group_deny_policy_when_user_has_direct_policy() {
        #[derive(Clone)]
        struct UncachedGroupDenyStore {
            group_policy: MappedPolicy,
            group_info: GroupInfo,
        }

        #[async_trait::async_trait]
        impl Store for UncachedGroupDenyStore {
            fn has_watcher(&self) -> bool {
                false
            }
            async fn save_iam_config<Item: Serialize + Send>(&self, _: Item, _: impl AsRef<str> + Send) -> Result<()> {
                Ok(())
            }
            async fn load_iam_config<Item: serde::de::DeserializeOwned>(&self, _: impl AsRef<str> + Send) -> Result<Item> {
                Err(Error::ConfigNotFound)
            }
            async fn delete_iam_config(&self, _: impl AsRef<str> + Send) -> Result<()> {
                Ok(())
            }
            async fn save_user_identity(&self, _: &str, _: UserType, _: UserIdentity, _: Option<usize>) -> Result<()> {
                Ok(())
            }
            async fn delete_user_identity(&self, _: &str, _: UserType) -> Result<()> {
                Ok(())
            }
            async fn load_user_identity(&self, name: &str, _: UserType) -> Result<UserIdentity> {
                Err(Error::NoSuchUser(name.to_string()))
            }
            async fn load_user(&self, name: &str, _: UserType, _: &mut HashMap<String, UserIdentity>) -> Result<()> {
                Err(Error::NoSuchUser(name.to_string()))
            }
            async fn load_users(&self, _: UserType, _: &mut HashMap<String, UserIdentity>) -> Result<()> {
                Ok(())
            }
            async fn load_secret_key(&self, _: &str, _: UserType) -> Result<String> {
                Err(Error::ConfigNotFound)
            }
            async fn save_group_info(&self, _: &str, _: GroupInfo) -> Result<()> {
                Ok(())
            }
            async fn delete_group_info(&self, _: &str) -> Result<()> {
                Ok(())
            }
            async fn load_group(&self, name: &str, m: &mut HashMap<String, GroupInfo>) -> Result<()> {
                if name == "deny-group" {
                    m.insert(name.to_string(), self.group_info.clone());
                    Ok(())
                } else {
                    Err(Error::NoSuchGroup(name.to_string()))
                }
            }
            async fn load_groups(&self, _: &mut HashMap<String, GroupInfo>) -> Result<()> {
                Ok(())
            }
            async fn save_policy_doc(&self, _: &str, _: PolicyDoc) -> Result<()> {
                Ok(())
            }
            async fn delete_policy_doc(&self, _: &str) -> Result<()> {
                Ok(())
            }
            async fn load_policy(&self, _: &str) -> Result<PolicyDoc> {
                Err(Error::NoSuchPolicy)
            }
            async fn load_policy_doc(&self, _: &str, _: &mut HashMap<String, PolicyDoc>) -> Result<()> {
                Err(Error::NoSuchPolicy)
            }
            async fn load_policy_docs(&self, _: &mut HashMap<String, PolicyDoc>) -> Result<()> {
                Ok(())
            }
            async fn save_mapped_policy(&self, _: &str, _: UserType, _: bool, _: MappedPolicy, _: Option<usize>) -> Result<()> {
                Ok(())
            }
            async fn delete_mapped_policy(&self, _: &str, _: UserType, _: bool) -> Result<()> {
                Ok(())
            }
            async fn load_mapped_policy(
                &self,
                name: &str,
                _: UserType,
                is_group: bool,
                m: &mut HashMap<String, MappedPolicy>,
            ) -> Result<()> {
                if is_group && name == "deny-group" {
                    m.insert(name.to_string(), self.group_policy.clone());
                    Ok(())
                } else {
                    Err(Error::NoSuchPolicy)
                }
            }
            async fn load_mapped_policies(&self, _: UserType, _: bool, _: &mut HashMap<String, MappedPolicy>) -> Result<()> {
                Ok(())
            }
            async fn load_all(&self, _: &Cache) -> Result<()> {
                Ok(())
            }
        }

        let store = UncachedGroupDenyStore {
            group_policy: MappedPolicy::new("group-deny-policy"),
            group_info: GroupInfo {
                status: STATUS_ENABLED.to_string(),
                members: vec!["alice".to_string()],
                ..Default::default()
            },
        };
        let iam = build_test_iam_cache(store);
        let now = OffsetDateTime::now_utc();
        let allow_doc: Policy = serde_json::from_str(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("parse allow policy");
        let deny_doc: Policy = serde_json::from_str(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("parse deny policy");
        iam.cache.add_or_update_policy_doc(
            "direct-allow-policy",
            &PolicyDoc {
                version: 1,
                policy: allow_doc,
                create_date: Some(now),
                update_date: Some(now),
            },
            now,
        );
        iam.cache.add_or_update_policy_doc(
            "group-deny-policy",
            &PolicyDoc {
                version: 1,
                policy: deny_doc,
                create_date: Some(now),
                update_date: Some(now),
            },
            now,
        );
        let user = UserIdentity::new(Credentials {
            access_key: "alice".to_string(),
            secret_key: "alice-secret-key".to_string(),
            status: STATUS_ENABLED.to_string(),
            ..Default::default()
        });
        iam.cache.add_or_update_user("alice", &user, now);
        iam.cache
            .add_or_update_user_policy("alice", &MappedPolicy::new("direct-allow-policy"), now);
        // Intentionally leave `deny-group` and its mapped policy uncached.

        let resolved = iam
            .policy_db_get("alice", &Some(vec!["deny-group".to_string()]))
            .await
            .expect("policy_db_get should load uncached group policies");
        assert!(
            resolved.contains(&"group-deny-policy".to_string()),
            "policy_db_get must load uncached group Deny policy even when direct policy exists; got {resolved:?}"
        );
        assert!(resolved.contains(&"direct-allow-policy".to_string()));

        let (_, merged) = iam.merge_policies(&resolved.join(",")).await;
        let conditions = HashMap::new();
        let claims = HashMap::new();
        let allowed = merged
            .is_allowed(&rustfs_policy::policy::Args {
                account: "alice",
                groups: &Some(vec!["deny-group".to_string()]),
                action: rustfs_policy::policy::action::Action::S3Action(rustfs_policy::policy::action::S3Action::GetObjectAction),
                bucket: "demo",
                conditions: &conditions,
                is_owner: false,
                object: "secret.txt",
                claims: &claims,
                deny_only: false,
            })
            .await;
        assert!(!allowed, "uncached group Deny policy must override direct Allow policy");
    }

    #[tokio::test]
    async fn update_service_account_clears_expiration_on_epoch_zero_and_rejects_past_nonzero() {
        let _ = rustfs_credentials::init_global_action_credentials(
            Some("TESTROOTAK".to_string()),
            Some("TESTROOTSK123456".to_string()),
        );
        let store = DelayedTempUserVisibilityStore::new(0);
        let iam = build_test_iam_cache(store);
        let now = OffsetDateTime::now_utc();
        let future = now + time::Duration::hours(2);
        let secret = "serviceAccountSecretKey123";
        let claims = HashMap::from([
            ("parent".to_string(), Value::String("parent-user".to_string())),
            ("accessKey".to_string(), Value::String("svc-exp-key".to_string())),
            (iam_policy_claim_name_sa(), Value::String(INHERITED_POLICY_TYPE.to_owned())),
            ("exp".to_string(), Value::Number(serde_json::Number::from(future.unix_timestamp()))),
        ]);
        let session_token = jwt_sign(&claims, secret).expect("sign initial service account JWT");
        let cred = Credentials {
            access_key: "svc-exp-key".to_string(),
            secret_key: secret.to_string(),
            session_token,
            expiration: Some(future),
            status: STATUS_ENABLED.to_string(),
            parent_user: "parent-user".to_string(),
            claims: Some(claims),
            ..Default::default()
        };
        iam.cache.add_or_update_user("svc-exp-key", &UserIdentity::new(cred), now);

        let past_err = iam
            .update_service_account(
                "svc-exp-key",
                UpdateServiceAccountOpts {
                    session_policy: None,
                    secret_key: None,
                    name: None,
                    description: None,
                    expiration: Some(now - time::Duration::hours(1)),
                    status: None,
                    parent_user: None,
                    allow_site_replicator_account: false,
                },
            )
            .await;
        assert!(
            matches!(past_err, Err(Error::InvalidArgument)),
            "past non-zero expiration must be rejected with InvalidArgument, got {past_err:?}"
        );

        iam.update_service_account(
            "svc-exp-key",
            UpdateServiceAccountOpts {
                session_policy: None,
                secret_key: None,
                name: None,
                description: None,
                expiration: Some(OffsetDateTime::UNIX_EPOCH),
                status: None,
                parent_user: None,
                allow_site_replicator_account: false,
            },
        )
        .await
        .expect("epoch-0 sentinel should clear service account expiration");

        let updated = iam
            .cache
            .snapshot()
            .users
            .get("svc-exp-key")
            .cloned()
            .expect("updated service account should stay cached");
        assert_eq!(
            updated.credentials.expiration, None,
            "epoch-0 sentinel must clear cr.expiration instead of storing 1970-01-01"
        );
        assert!(
            !updated.credentials.is_expired(),
            "cleared expiration must not mark service account expired"
        );
        let decoded_claims = get_claims_from_token_with_secret_allow_missing_exp(&updated.credentials.session_token, secret)
            .expect("cleared service account JWT should decode without exp");
        assert!(
            !decoded_claims.contains_key("exp"),
            "epoch-0 sentinel must remove exp claim from JWT; got {decoded_claims:?}"
        );
    }
}
