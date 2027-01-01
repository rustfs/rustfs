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

pub(crate) mod initial_access;
pub(crate) mod policy_binding;
pub(crate) mod policy_edit;
pub(crate) mod references;
pub(crate) mod service_edit;
pub(crate) mod user_edit;

use super::{GroupEdit, GroupInfo, GroupRecord, MappedPolicy, Store, UserType};
use crate::error::{Error, Result, is_err_config_not_found, is_err_no_such_group, is_err_undecodable, undecodable};
use crate::storage_api::object_store::WriteCommitGuard;
use crate::{
    IAM_CONFIG_ROOT_PREFIX, IamStorageError, IamStore, classify_iam_system_path_failure_reason, delete_iam_config,
    read_iam_config_no_lock, read_iam_config_with_metadata, save_iam_config, save_iam_config_with_opts,
};
use crate::{
    cache::{Cache, CacheEntity},
    error::{is_err_no_such_policy, is_err_no_such_user},
    keyring,
    manager::{extract_jwt_claims, extract_jwt_claims_allow_expired, get_default_policies},
    root_credentials,
};
use arc_swap::ArcSwap;
use futures::future::join_all;
use rustfs_io_metrics::record_system_path_failure;
use rustfs_policy::{
    auth::UserIdentity,
    policy::{Policy, PolicyDoc},
};
use rustfs_utils::{
    MaskedAccessKey,
    path::{SLASH_SEPARATOR, path_join_buf},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::sync::{LazyLock, Mutex};
use std::time::{Duration, Instant};
use std::{collections::HashMap, sync::Arc};
use tokio::sync::mpsc::{self, Sender};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, warn};

use crate::storage_api::object_store::{
    HTTPPreconditions, ListOperations, NamespaceLocking, ObjectInfoOrErr as StorageObjectInfoOrErr, ObjectOperations,
    get_lock_acquire_timeout, read_config_preserve_empty_with_metadata_opts,
};

pub static IAM_CONFIG_PREFIX: LazyLock<String> = LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam"));
pub static IAM_CONFIG_USERS_PREFIX: LazyLock<String> = LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/users/"));
pub static IAM_CONFIG_SERVICE_ACCOUNTS_PREFIX: LazyLock<String> =
    LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/service-accounts/"));
pub static IAM_CONFIG_GROUPS_PREFIX: LazyLock<String> = LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/groups/"));
pub static IAM_CONFIG_POLICIES_PREFIX: LazyLock<String> = LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/policies/"));
pub static IAM_CONFIG_STS_PREFIX: LazyLock<String> = LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/sts/"));
pub static IAM_CONFIG_POLICY_DB_PREFIX: LazyLock<String> = LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/policydb/"));
pub static IAM_CONFIG_POLICY_DB_USERS_PREFIX: LazyLock<String> =
    LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/policydb/users/"));
pub static IAM_CONFIG_POLICY_DB_STS_USERS_PREFIX: LazyLock<String> =
    LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/policydb/sts-users/"));
pub static IAM_CONFIG_POLICY_DB_SERVICE_ACCOUNTS_PREFIX: LazyLock<String> =
    LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/policydb/service-accounts/"));
pub static IAM_CONFIG_POLICY_DB_GROUPS_PREFIX: LazyLock<String> =
    LazyLock::new(|| format!("{IAM_CONFIG_ROOT_PREFIX}/iam/policydb/groups/"));

type ObjectInfoOrErr = StorageObjectInfoOrErr<IamObjectInfo, IamStorageError>;
type IamObjectInfo = <IamStore as ObjectOperations>::ObjectInfo;
type IamObjectOptions = <IamStore as ObjectOperations>::ObjectOptions;

const IAM_IDENTITY_FILE: &str = "identity.json";
const IAM_POLICY_FILE: &str = "policy.json";
const IAM_GROUP_MEMBERS_FILE: &str = "members.json";
const BACKGROUND_WALKDIR_TIMEOUT: Duration = Duration::from_secs(60);

// Keep the epoch in the same atomic object as the owner credentials. Caches and
// older identity readers may ignore it, but cannot supply delegation authority.
#[derive(Serialize, Deserialize)]
struct DelegationOwnerIdentity {
    #[serde(flatten)]
    identity: UserIdentity,
    #[serde(
        default,
        skip_serializing_if = "Option::is_none",
        deserialize_with = "present_delegation_epoch"
    )]
    plugin_delegation_epoch: Option<String>,
}

fn present_delegation_epoch<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Option<String>, D::Error> {
    String::deserialize(deserializer).map(Some)
}

impl DelegationOwnerIdentity {
    fn new(identity: UserIdentity) -> Self {
        Self {
            identity,
            plugin_delegation_epoch: Some(format!("{:032x}", rand::random::<u128>())),
        }
    }
}

pub(crate) fn validate_iam_record_name(name: &str) -> Result<()> {
    if matches!(name, "" | "." | "..") || name.contains(['/', '\\', '\0']) {
        return Err(Error::InvalidArgument);
    }
    Ok(())
}

pub fn validate_iam_policy_name(name: &str) -> Result<()> {
    validate_iam_record_name(name)?;
    if name.contains(',') || name.chars().any(|ch| ch.is_whitespace() || ch.is_control()) {
        return Err(Error::InvalidArgument);
    }
    Ok(())
}

fn validate_regular_user_identity(name: &str, identity: &mut UserIdentity) -> Result<()> {
    // As in load_user_identity_with, legacy records may use the object name as their access key.
    if identity.credentials.access_key.is_empty() {
        identity.credentials.access_key = name.to_owned();
    }
    if identity.credentials.access_key != name
        || !matches!(identity.credentials.status.as_str(), "on" | "off")
        || !identity.credentials.session_token.is_empty()
        || !identity.credentials.parent_user.is_empty()
    {
        return Err(Error::IAMActionNotAllowed);
    }
    Ok(())
}

fn get_user_identity_path(user: &str, user_type: UserType) -> String {
    let base_path: &str = match user_type {
        UserType::Svc => &IAM_CONFIG_SERVICE_ACCOUNTS_PREFIX,
        UserType::Sts => &IAM_CONFIG_STS_PREFIX,
        _ => &IAM_CONFIG_USERS_PREFIX,
    };

    path_join_buf(&[base_path, user, IAM_IDENTITY_FILE])
}

fn get_group_info_path(group: &str) -> String {
    path_join_buf(&[&IAM_CONFIG_GROUPS_PREFIX, group, IAM_GROUP_MEMBERS_FILE])
}

fn get_policy_doc_path(name: &str) -> Result<String> {
    validate_iam_policy_name(name)?;
    Ok(path_join_buf(&[&IAM_CONFIG_POLICIES_PREFIX, name, IAM_POLICY_FILE]))
}

fn get_mapped_policy_path(name: &str, user_type: UserType, is_group: bool) -> String {
    if is_group {
        return path_join_buf(&[&IAM_CONFIG_POLICY_DB_GROUPS_PREFIX, format!("{name}.json").as_str()]);
    }
    match user_type {
        UserType::Svc => path_join_buf(&[&IAM_CONFIG_POLICY_DB_SERVICE_ACCOUNTS_PREFIX, format!("{name}.json").as_str()]),
        UserType::Sts => path_join_buf(&[&IAM_CONFIG_POLICY_DB_STS_USERS_PREFIX, format!("{name}.json").as_str()]),
        _ => path_join_buf(&[&IAM_CONFIG_POLICY_DB_USERS_PREFIX, format!("{name}.json").as_str()]),
    }
}

/// Lock semantics for IAM config reads.
///
/// Bootstrap/snapshot loads (`load_all`) must not require distributed
/// namespace locks: lock quorum is counted over cluster nodes, so during a
/// sequential restart the peers are unreachable and every locked read fails
/// with `QuorumNotReached` even though the storage read quorum is already
/// satisfiable (rustfs#4304). This mirrors the startup contract established
/// for pool metadata in rustfs#4056. Config objects are atomic whole-object
/// writes, so a lock-free read only ever observes an old or a new value;
/// staleness is bounded by the periodic IAM reload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum LoadMode {
    /// On-line load on behalf of a live request: takes namespace locks.
    Locked,
    /// Cache-refresh load (bootstrap/reload `load_all`, or a notification-path
    /// single-object refresh): bypasses namespace locks.
    BootstrapNoLock,
}

impl LoadMode {
    fn no_lock(self) -> bool {
        matches!(self, LoadMode::BootstrapNoLock)
    }

    fn read_opts(self) -> IamObjectOptions {
        IamObjectOptions {
            no_lock: self.no_lock(),
            ..Default::default()
        }
    }
}

#[derive(Debug)]
pub struct StringOrErr {
    pub item: Option<String>,
    pub err: Option<Error>,
}

const USERS_LIST_KEY: &str = "users/";
const SVC_ACC_LIST_KEY: &str = "service-accounts/";
const GROUPS_LIST_KEY: &str = "groups/";
const POLICIES_LIST_KEY: &str = "policies/";
const STS_LIST_KEY: &str = "sts/";
const POLICY_DB_USERS_LIST_KEY: &str = "policydb/users/";
const POLICY_DB_STS_USERS_LIST_KEY: &str = "policydb/sts-users/";
const POLICY_DB_GROUPS_LIST_KEY: &str = "policydb/groups/";
const KNOWN_IAM_TOP_DIRS: [&str; 6] = ["users", "groups", "policies", "service-accounts", "sts", "policydb"];
const IAM_LAZY_REWRITE_COOLDOWN: Duration = Duration::from_secs(60);

fn should_coalesce_iam_partition_walk(present_top_dirs: &std::collections::HashSet<String>, matching_partitions: usize) -> bool {
    matching_partitions > 1
        && !present_top_dirs.is_empty()
        && present_top_dirs.iter().all(|dir| KNOWN_IAM_TOP_DIRS.contains(&dir.as_str()))
}

fn route_coalesced_iam_item<'a>(item: &'a str, partitions: &[&'static str]) -> Option<(&'static str, &'a str)> {
    for &key in partitions {
        if let Some(rest) = item.strip_prefix(key) {
            return Some((key, rest));
        }
    }
    None
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DecryptSource {
    Plaintext,
    CurrentMasterKey,
    OldMasterKey,
    LegacySecretKey,
    LegacyAccessSecretKey,
}

#[derive(Debug)]
struct DecryptOutcome {
    plain: Vec<u8>,
    source: DecryptSource,
}

#[derive(Default, Clone, Copy, Debug)]
struct LazyRewriteEntry {
    in_flight: bool,
    cooldown_until: Option<Instant>,
}

static IAM_LAZY_REWRITE_TRACKER: LazyLock<Mutex<HashMap<String, LazyRewriteEntry>>> =
    LazyLock::new(|| Mutex::new(HashMap::new()));

/// Attempts to decrypt an at-rest IAM config blob using the same key sources as
/// the IAM load path: the RustFS master keys (`RUSTFS_IAM_MASTER_KEY[_OLD_KEYS]`)
/// and the MinIO-compatible legacy keys derived from the root credentials
/// (`secret_key` and `access_key:secret_key`).
///
/// Returns the plaintext when a key succeeds. When `data` is already plaintext
/// JSON it is returned unchanged. Returns `None` if no configured key can decrypt
/// it, so the caller can fall back to treating `data` as-is.
///
/// This is used by the MinIO -> RustFS migration path to decrypt IAM
/// identity/service-account files that MinIO encrypts at rest before normalizing
/// and re-persisting them under the RustFS system bucket.
pub fn try_decrypt_iam_blob(data: &[u8]) -> Option<Vec<u8>> {
    ObjectStore::decrypt_data_with_source(data).ok().map(|outcome| outcome.plain)
}

/// Encrypt a blob for at-rest storage using the IAM master key.
///
/// Shared with [`crate::mfa`], which stores TOTP secrets under the same key so
/// there is one at-rest scheme for every credential-equivalent secret the IAM
/// domain owns, and one key to rotate.
pub(crate) fn encrypt_iam_blob(plain: &[u8]) -> Result<Vec<u8>> {
    ObjectStore::encrypt_data_with_master_key(plain)
}

/// Decrypt a blob written by [`encrypt_iam_blob`], or read a legacy plaintext
/// one, using the same key sources as the IAM load path.
pub(crate) fn decrypt_iam_blob(data: &[u8]) -> Result<Vec<u8>> {
    ObjectStore::decrypt_data_with_source(data).map(|outcome| outcome.plain)
}

/// MFA enrollment uses the IAM master key. Never try a different instance's
/// process-wide root credentials when reading an administrative summary.
pub(crate) fn decrypt_mfa_summary_blob(data: &[u8]) -> Result<Vec<u8>> {
    ObjectStore::decrypt_data_with_keys(data, false).map(|outcome| outcome.plain)
}

#[derive(Clone)]
pub struct ObjectStore {
    object_api: Arc<ArcSwap<IamStore>>,
}

struct ObjectGroupEdit {
    api: Arc<IamStore>,
    path: String,
    policy_path: String,
    mode: GroupWriteMode,
    guard: WriteCommitGuard,
}

enum GroupWriteMode {
    CreateOnly,
    Legacy,
    Conditional(WriteCommitGuard),
}

impl ObjectGroupEdit {
    async fn acquire(api: Arc<IamStore>, name: &str) -> Result<Self> {
        // Every group writer takes .txn before the object lock. The target
        // guard for conditional edits also excludes background IAM rewrites.
        let path = get_group_info_path(name);
        let lock = api.new_ns_lock(ObjectStore::BUCKET_NAME, &format!("{path}.txn")).await?;
        let guard = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        Ok(Self {
            api,
            path,
            policy_path: get_mapped_policy_path(name, UserType::Reg, true),
            mode: GroupWriteMode::Legacy,
            guard,
        })
    }

    async fn lock_record(&mut self, name: &str) -> Result<GroupRecord> {
        let lock = self.api.new_ns_lock(ObjectStore::BUCKET_NAME, &self.path).await?;
        let target = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        let mut opts = self.fenced(IamObjectOptions::default())?;
        opts.add_write_commit_guard(&target);
        let record = ObjectStore::read_group_record(self.api.clone(), name, &opts).await?;
        self.mode = GroupWriteMode::Conditional(target);
        Ok(record)
    }

    fn fenced(&self, mut opts: IamObjectOptions) -> Result<IamObjectOptions> {
        if self.guard.is_lock_lost() {
            return Err(Error::other("group transaction lock lost"));
        }
        if let Some(signal) = self.guard.lock_lost_signal() {
            opts.add_namespace_lock_lost_signal(signal);
        }
        Ok(opts)
    }

    async fn save_referenced(&self, group: &GroupInfo, cache: Option<&Cache>) -> Result<()> {
        let parents = if references::distributed(&self.api) {
            self.lock_changed_members(group, cache).await?
        } else {
            Vec::new()
        };
        self.save_with_parents(group, &parents).await
    }

    async fn save_with_parents(&self, group: &GroupInfo, parents: &[WriteCommitGuard]) -> Result<()> {
        let data = ObjectStore::prepare_data_for_storage(&serde_json::to_vec(group)?)?;
        let mut opts = self.fenced(IamObjectOptions {
            max_parity: true,
            // Also guard against writers that do not participate in the group transaction.
            http_preconditions: matches!(self.mode, GroupWriteMode::CreateOnly).then(|| HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            }),
            ..Default::default()
        })?;
        if let GroupWriteMode::Conditional(target) = &self.mode {
            opts.add_write_commit_guard(target);
        }
        for guard in parents {
            references::fence(&mut opts, guard)?;
        }
        match save_iam_config_with_opts(self.api.clone(), &self.path, data, &opts).await {
            Err(IamStorageError::PreconditionFailed) if matches!(self.mode, GroupWriteMode::CreateOnly) => {
                Err(Error::GroupAlreadyExists)
            }
            result => result.map_err(Error::from),
        }
    }
}

#[async_trait::async_trait]
impl GroupEdit for ObjectGroupEdit {
    async fn save(&self, group: &GroupInfo) -> Result<()> {
        self.save_referenced(group, None).await
    }

    async fn save_with_cache(&self, group: &GroupInfo, cache: &Cache) -> Result<()> {
        self.save_referenced(group, Some(cache)).await
    }

    async fn delete_empty(&self) -> Result<()> {
        for path in [&self.policy_path, &self.path] {
            let mut opts = self.fenced(IamObjectOptions {
                delete_prefix: true,
                delete_prefix_object: true,
                ..Default::default()
            })?;
            if let GroupWriteMode::Conditional(target) = &self.mode {
                if target.is_lock_lost() {
                    return Err(Error::GroupRevisionUnavailable);
                }
                if path == &self.path {
                    // Reuse the exact object lock acquired before reading the
                    // generation. Never borrow that key for its policy mapping.
                    opts.add_write_commit_guard(target);
                } else if let Some(signal) = target.lock_lost_signal() {
                    opts.add_namespace_lock_lost_signal(signal);
                }
            }
            match self.api.delete_object(ObjectStore::BUCKET_NAME, path, opts).await {
                Ok(_) => (),
                Err(IamStorageError::FileNotFound | IamStorageError::ObjectNotFound(_, _)) => {
                    if path == &self.path && matches!(self.mode, GroupWriteMode::Conditional(_)) {
                        return Err(Error::GroupRevisionMismatch);
                    }
                }
                Err(err) => return Err(err.into()),
            }
        }
        Ok(())
    }
}

impl ObjectStore {
    const BUCKET_NAME: &'static str = ".rustfs.sys";

    pub fn new(object_api: Arc<IamStore>) -> Self {
        Self {
            object_api: Arc::new(ArcSwap::from(object_api)),
        }
    }

    #[inline]
    fn api(&self) -> Arc<IamStore> {
        self.object_api.load_full()
    }

    /// Atomically rebind this IAM store to a successor `ECStore` generation
    /// during a live pool topology hot-reload.
    pub fn rebind_store(&self, object_api: Arc<IamStore>) {
        self.object_api.store(object_api);
    }

    fn decrypt_data_with_source(data: &[u8]) -> Result<DecryptOutcome> {
        Self::decrypt_data_with_keys(data, true)
    }

    fn decrypt_data_with_keys(data: &[u8], allow_legacy_root: bool) -> Result<DecryptOutcome> {
        if Self::is_plaintext_json(data) {
            return Ok(DecryptOutcome {
                plain: data.to_vec(),
                source: DecryptSource::Plaintext,
            });
        }

        const STREAM_IO_HEADER_LEN: usize = 41;
        let cred = allow_legacy_root.then(root_credentials::credentials_or_default);
        let mut last_err = None;

        let mut try_decrypt_with_key = |key: &[u8], source: DecryptSource| -> Option<DecryptOutcome> {
            if data.len() >= STREAM_IO_HEADER_LEN
                && let Ok(plain) = rustfs_crypto::decrypt_stream_io(key, data)
            {
                return Some(DecryptOutcome { plain, source });
            }

            match rustfs_crypto::decrypt_data(key, data) {
                Ok(plain) => Some(DecryptOutcome { plain, source }),
                Err(err) => {
                    last_err = Some(err);
                    None
                }
            }
        };

        let (current_key, old_keys) = keyring::current_key_and_old_keys();
        if let Some(key) = current_key
            && let Some(outcome) = try_decrypt_with_key(&key, DecryptSource::CurrentMasterKey)
        {
            return Ok(outcome);
        }

        for key in old_keys {
            if let Some(outcome) = try_decrypt_with_key(&key, DecryptSource::OldMasterKey) {
                return Ok(outcome);
            }
        }

        if let Some(cred) = cred {
            let secret_key = cred.secret_key;
            let mut legacy_keys = Vec::new();
            if !secret_key.is_empty() {
                legacy_keys.push((secret_key.clone().into_bytes(), DecryptSource::LegacySecretKey));
            }
            if !cred.access_key.is_empty() && !secret_key.is_empty() {
                legacy_keys.push((
                    format!("{}:{secret_key}", cred.access_key).into_bytes(),
                    DecryptSource::LegacyAccessSecretKey,
                ));
            }

            for (key, source) in legacy_keys {
                if let Some(outcome) = try_decrypt_with_key(&key, source) {
                    return Ok(outcome);
                }
            }
        }

        Err(last_err.unwrap_or(rustfs_crypto::Error::ErrUnexpectedHeader).into())
    }

    fn encrypt_data_with_master_key(data: &[u8]) -> Result<Vec<u8>> {
        let Some(master_key) = keyring::encrypt_key() else {
            return Err(Error::other("iam master key is not configured"));
        };

        let encrypted = rustfs_crypto::encrypt_stream_io(&master_key, data)?;
        Ok(encrypted)
    }

    fn prepare_data_for_storage(data: &[u8]) -> Result<Vec<u8>> {
        if keyring::encrypt_key().is_some() {
            let encrypted = Self::encrypt_data_with_master_key(data)?;
            return Ok(encrypted);
        }

        Ok(data.to_vec())
    }

    fn should_lazy_rewrite(source: DecryptSource) -> bool {
        matches!(
            source,
            DecryptSource::Plaintext
                | DecryptSource::OldMasterKey
                | DecryptSource::LegacySecretKey
                | DecryptSource::LegacyAccessSecretKey
        )
    }

    fn begin_lazy_rewrite(path: &str) -> bool {
        let Ok(mut tracker) = IAM_LAZY_REWRITE_TRACKER.lock() else {
            return false;
        };

        let entry = tracker.entry(path.to_owned()).or_default();
        if entry.in_flight {
            return false;
        }
        if entry.cooldown_until.is_some_and(|deadline| deadline > Instant::now()) {
            return false;
        }

        entry.in_flight = true;
        entry.cooldown_until = None;
        true
    }

    fn complete_lazy_rewrite(path: &str, success: bool) {
        let Ok(mut tracker) = IAM_LAZY_REWRITE_TRACKER.lock() else {
            return;
        };

        if success {
            tracker.remove(path);
            return;
        }

        let entry = tracker.entry(path.to_owned()).or_default();
        entry.in_flight = false;
        entry.cooldown_until = Some(Instant::now() + IAM_LAZY_REWRITE_COOLDOWN);
    }

    fn maybe_schedule_lazy_rewrite(&self, path: &str, outcome: &DecryptOutcome, object_info: &IamObjectInfo) {
        if !Self::should_lazy_rewrite(outcome.source) {
            return;
        }
        if keyring::encrypt_key().is_none() {
            return;
        }

        let Some(etag) = object_info.etag.clone() else {
            return;
        };

        if !Self::begin_lazy_rewrite(path) {
            return;
        }

        let path = path.to_owned();
        let plain = outcome.plain.clone();
        let store = self.clone();
        tokio::spawn(async move {
            let result = store.lazy_rewrite_iam_config(path.as_str(), &plain, etag.as_str()).await;
            match result {
                Ok(_) => {
                    Self::complete_lazy_rewrite(path.as_str(), true);
                }
                Err(IamStorageError::PreconditionFailed) => {
                    Self::complete_lazy_rewrite(path.as_str(), false);
                    debug!(path = %path, state = "stale_etag", "IAM lazy rewrite skipped");
                }
                Err(err) => {
                    Self::complete_lazy_rewrite(path.as_str(), false);
                    warn!(path = %path, error = %err, state = "rewrite_failed", "IAM lazy rewrite failed");
                }
            }
        });
    }

    async fn lazy_rewrite_iam_config(&self, path: &str, plain: &[u8], etag: &str) -> std::result::Result<(), IamStorageError> {
        let encrypted = Self::encrypt_data_with_master_key(plain).map_err(IamStorageError::other)?;

        let mut opts = IamObjectOptions {
            max_parity: true,
            ..Default::default()
        };
        opts.http_preconditions = Some(HTTPPreconditions {
            if_match: Some(etag.to_owned()),
            ..Default::default()
        });

        save_iam_config_with_opts(self.api(), path, encrypted, &opts).await
    }

    fn is_plaintext_json(data: &[u8]) -> bool {
        std::str::from_utf8(data).is_ok() && serde_json::from_slice::<serde_json::Value>(data).is_ok()
    }

    #[cfg(test)]
    fn prepare_data_for_storage_for_test(data: &[u8]) -> Result<Vec<u8>> {
        Self::prepare_data_for_storage(data)
    }

    async fn load_iamconfig_bytes_with_metadata(
        &self,
        path: impl AsRef<str> + Send,
        mode: LoadMode,
    ) -> Result<(Vec<u8>, IamObjectInfo)> {
        let path_ref = path.as_ref();
        let (data, obj) = read_iam_config_with_metadata(self.api(), path_ref, &mode.read_opts()).await?;
        let outcome = Self::decrypt_data_with_source(&data)?;
        self.maybe_schedule_lazy_rewrite(path_ref, &outcome, &obj);

        Ok((outcome.plain, obj))
    }

    async fn list_iam_config_items(&self, prefix: &str, ctx: CancellationToken, sender: Sender<StringOrErr>) {
        // debug!("list iam config items, prefix: {}", &prefix);

        let store = self.api();

        let (tx, mut rx) = mpsc::channel::<ObjectInfoOrErr>(100);

        let path = prefix.to_owned();
        let sender_on_error = sender.clone();
        tokio::spawn(async move {
            let walk_opts =
                <IamStore as ListOperations>::WalkOptions::default().with_walkdir_timeouts(BACKGROUND_WALKDIR_TIMEOUT);
            if let Err(err) = store.walk(ctx.clone(), Self::BUCKET_NAME, &path, tx, walk_opts).await {
                let reason = classify_iam_system_path_failure_reason(&err);
                record_system_path_failure("iam_config", "walk", reason);
                error!(
                    path_kind = "iam_config",
                    operation = "walk",
                    reason,
                    bucket = Self::BUCKET_NAME,
                    prefix = %path,
                    error = %err,
                    "IAM config walk failed"
                );
                let _ = sender_on_error
                    .send(StringOrErr {
                        item: None,
                        err: Some(err.into()),
                    })
                    .await;
            }
        });

        let prefix = prefix.to_owned();
        tokio::spawn(async move {
            while let Some(v) = rx.recv().await {
                if let Some(err) = v.err {
                    let _ = sender
                        .send(StringOrErr {
                            item: None,
                            err: Some(err.into()),
                        })
                        .await;
                    return;
                }

                if let Some(info) = v.item {
                    let object_name = if cfg!(target_os = "windows") {
                        info.name.replace('\\', "/")
                    } else {
                        info.name
                    };
                    let name = object_name.trim_start_matches(&prefix).trim_end_matches(SLASH_SEPARATOR);
                    let _ = sender
                        .send(StringOrErr {
                            item: Some(name.to_owned()),
                            err: None,
                        })
                        .await;
                }
            }
        });
    }

    #[hotpath::measure]
    async fn list_all_iamconfig_items(&self) -> Result<HashMap<String, Vec<String>>> {
        let mut res = HashMap::new();
        let ctx = CancellationToken::new();
        const IAM_PARTITIONS: [&str; 8] = [
            USERS_LIST_KEY,
            GROUPS_LIST_KEY,
            POLICIES_LIST_KEY,
            SVC_ACC_LIST_KEY,
            STS_LIST_KEY,
            POLICY_DB_USERS_LIST_KEY,
            POLICY_DB_GROUPS_LIST_KEY,
            POLICY_DB_STS_USERS_LIST_KEY,
        ];

        // Preflight the immediate subdirectories under `config/iam/` with a single
        // non-recursive delimiter listing so empty partitions (and fresh boots with
        // 0 IAM entities) do not trigger 8 separate full-cluster walks across every
        // erasure set. Falls back to walking all 8 partitions if truncated.
        let iam_root_prefix = format!("{}/", *IAM_CONFIG_PREFIX);
        let present_top_dirs: Option<std::collections::HashSet<String>> = match self
            .api()
            .list_objects_v2(
                Self::BUCKET_NAME,
                &iam_root_prefix,
                None,
                Some(SLASH_SEPARATOR.to_owned()),
                1000,
                false,
                None,
                false,
            )
            .await
        {
            Ok(listed) if !listed.is_truncated => {
                let mut dirs = std::collections::HashSet::with_capacity(listed.prefixes.len());
                for prefix in listed.prefixes {
                    let normalized = prefix.replace('\\', "/");
                    let trimmed = normalized
                        .strip_prefix(&iam_root_prefix)
                        .unwrap_or(&normalized)
                        .trim_matches('/');
                    if let Some(top) = trimmed.split('/').next()
                        && !top.is_empty()
                    {
                        dirs.insert(top.to_owned());
                    }
                }
                Some(dirs)
            }
            Ok(_) => None,
            Err(err) => {
                let reason = classify_iam_system_path_failure_reason(&err);
                record_system_path_failure("iam_config", "list_prefixes", reason);
                warn!(
                    path_kind = "iam_config",
                    operation = "list_prefixes",
                    reason,
                    error = %err,
                    "IAM prefix preflight failed"
                );
                return Err(err.into());
            }
        };

        // Walk only cache partitions whose top-level directory exists. Other children
        // of config/iam (notably plugin delegations) have independent lifetimes and
        // cardinalities. When only known IAM partition directories are present and
        // multiple partitions need walking, coalesce them into a single walk of
        // `config/iam/` to avoid 6-8 sequential full-cluster scans on 4,096-drive
        // restarts (BUG-NEW-43).
        if let Some(present) = present_top_dirs.as_ref() {
            let matching_partitions: Vec<&str> = IAM_PARTITIONS
                .into_iter()
                .filter(|key| {
                    let top_dir = key.split('/').next().unwrap_or(key);
                    present.contains(top_dir)
                })
                .collect();
            if matching_partitions.is_empty() {
                ctx.cancel();
                return Ok(res);
            }
            if should_coalesce_iam_partition_walk(present, matching_partitions.len()) {
                let (tx, mut rx) = mpsc::channel::<StringOrErr>(100);
                self.list_iam_config_items(&iam_root_prefix, ctx.clone(), tx).await;
                while let Some(v) = rx.recv().await {
                    if let Some(err) = v.err {
                        warn!(
                            path_kind = "iam_config",
                            operation = "list_items",
                            reason = "walk_result",
                            error = %err,
                            "system path list failed"
                        );
                        record_system_path_failure("iam_config", "list_items", "walk_result");
                        ctx.cancel();
                        return Err(err);
                    }
                    if let Some(item) = v.item
                        && let Some((partition_key, rel)) = route_coalesced_iam_item(&item, &IAM_PARTITIONS)
                    {
                        res.entry(partition_key.to_owned()).or_default().push(rel.to_owned());
                    }
                }
                ctx.cancel();
                return Ok(res);
            }
        }

        for key in IAM_PARTITIONS {
            if let Some(present) = present_top_dirs.as_ref() {
                let top_dir = key.split('/').next().unwrap_or(key);
                if !present.contains(top_dir) {
                    continue;
                }
            }
            let (tx, mut rx) = mpsc::channel::<StringOrErr>(100);
            self.list_iam_config_items(&format!("{}/{key}", *IAM_CONFIG_PREFIX), ctx.clone(), tx)
                .await;
            while let Some(v) = rx.recv().await {
                if let Some(err) = v.err {
                    warn!(
                        path_kind = "iam_config",
                        operation = "list_items",
                        reason = "walk_result",
                        error = %err,
                        "system path list failed"
                    );
                    record_system_path_failure("iam_config", "list_items", "walk_result");
                    ctx.cancel();

                    return Err(err);
                }

                if let Some(item) = v.item {
                    res.entry(key.to_owned()).or_insert_with(Vec::new).push(item);
                }
            }
        }

        ctx.cancel();

        Ok(res)
    }

    #[hotpath::measure]
    async fn load_policy_doc_concurrent(&self, names: &[String], mode: LoadMode) -> Result<Vec<PolicyDoc>> {
        let mut futures = Vec::with_capacity(names.len());

        for name in names {
            let policy_name = rustfs_utils::path::dir(name);
            futures.push(async move {
                match self.load_policy_with(&policy_name, mode).await {
                    Ok(p) => Ok(p),
                    Err(err) => {
                        if !is_err_no_such_policy(&err) {
                            Err(Error::other(format!("load policy doc failed: {err}")))
                        } else {
                            Ok(PolicyDoc::default())
                        }
                    }
                }
            });
        }

        let results = join_all(futures).await;

        let mut policies = Vec::with_capacity(results.len());
        for r in results {
            match r {
                Ok(p) => policies.push(p),
                Err(e) => return Err(e),
            }
        }

        Ok(policies)
    }

    async fn load_user_concurrent(&self, names: &[String], user_type: UserType, mode: LoadMode) -> Result<Vec<UserIdentity>> {
        let mut futures = Vec::with_capacity(names.len());

        for name in names {
            let user_name = rustfs_utils::path::dir(name);
            futures.push(async move {
                match self.load_user_identity_with(&user_name, user_type, mode).await {
                    Ok(res) => Ok(res),
                    Err(err) => {
                        if !is_err_no_such_user(&err) {
                            Err(Error::other(format!("load user failed: {err}")))
                        } else {
                            Ok(UserIdentity::default())
                        }
                    }
                }
            });
        }

        let results = join_all(futures).await;

        let mut users = Vec::with_capacity(results.len());
        for r in results {
            match r {
                Ok(u) => users.push(u),
                Err(e) => return Err(e),
            }
        }
        Ok(users)
    }

    /// Parameterized core of [`Store::load_iam_config`]. `LoadMode::BootstrapNoLock`
    /// keeps the bootstrap snapshot load free of namespace locks (rustfs#4304).
    async fn load_iam_config_with<Item: DeserializeOwned>(&self, path: impl AsRef<str> + Send, mode: LoadMode) -> Result<Item> {
        let path_ref = path.as_ref();
        let (data, obj) = read_iam_config_with_metadata(self.api(), path_ref, &mode.read_opts()).await?;

        let outcome = match Self::decrypt_data_with_source(&data) {
            Ok(v) => v,
            Err(err) => {
                warn!(path = %path_ref, error = %err, "IAM config decrypt failed; keeping file");
                // keep the config file when decrypt failed - do not delete
                return Err(Error::ConfigNotFound);
            }
        };

        self.maybe_schedule_lazy_rewrite(path_ref, &outcome, &obj);

        serde_json::from_slice(&outcome.plain).map_err(undecodable)
    }

    fn decode_iam_config_strict<Item: DeserializeOwned>(data: &[u8]) -> Result<Item> {
        let outcome = Self::decrypt_data_with_source(data)?;
        serde_json::from_slice(&outcome.plain).map_err(undecodable)
    }

    async fn read_group_record(api: Arc<IamStore>, name: &str, opts: &IamObjectOptions) -> Result<GroupRecord> {
        let path = get_group_info_path(name);
        let (data, metadata) = read_config_preserve_empty_with_metadata_opts(api, &path, opts)
            .await
            .map_err(Error::from)
            .map_err(|err| match err {
                Error::ConfigNotFound => Error::NoSuchGroup(name.to_owned()),
                other => other,
            })?;
        Ok(GroupRecord {
            group: Self::decode_iam_config_strict(&data)?,
            revision: metadata.data_dir.filter(|id| !id.is_nil()).map(|id| id.into_bytes()),
        })
    }

    async fn read_iam_record_with_revision<Item: DeserializeOwned>(&self, path: &str) -> Result<Option<(Item, String)>> {
        let existing = read_config_preserve_empty_with_metadata_opts(self.api(), path, &LoadMode::Locked.read_opts()).await;
        match existing.map_err(Error::from) {
            Ok((data, metadata)) => {
                let record = Self::decode_iam_config_strict(&data)?;
                let etag = metadata
                    .etag
                    .filter(|tag| !tag.is_empty() && tag != "*")
                    .ok_or_else(|| Error::other("missing IAM identity revision"))?;
                Ok(Some((record, etag)))
            }
            Err(err) if is_err_config_not_found(&err) => Ok(None),
            Err(err) => Err(err),
        }
    }

    async fn read_regular_user_record<Item: DeserializeOwned>(&self, name: &str) -> Result<Option<(Item, String)>> {
        validate_iam_record_name(name)?;
        let path = get_user_identity_path(name, UserType::Reg);
        self.read_iam_record_with_revision(&path).await
    }

    async fn read_plugin_delegation_owner(&self, name: &str) -> Result<(DelegationOwnerIdentity, String)> {
        let (mut owner, revision) = self
            .read_regular_user_record::<DelegationOwnerIdentity>(name)
            .await?
            .ok_or(Error::ConfigNotFound)?;
        validate_regular_user_identity(name, &mut owner.identity)?;
        if !owner.identity.credentials.is_valid() || owner.identity.credentials.is_service_account() {
            return Err(Error::IAMActionNotAllowed);
        }
        if owner
            .plugin_delegation_epoch
            .as_ref()
            .is_some_and(|epoch| epoch.len() != 32 || !epoch.bytes().all(|byte| byte.is_ascii_hexdigit()))
        {
            return Err(Error::InvalidArgument);
        }
        Ok((owner, revision))
    }

    async fn save_regular_user_record(&self, name: &str, record: &DelegationOwnerIdentity, revision: Option<&str>) -> Result<()> {
        validate_iam_record_name(name)?;
        let path = get_user_identity_path(name, UserType::Reg);
        let mut opts = Self::record_write_options(revision)?;
        if revision.is_none() {
            // Serialize with removal of the previous owner. A failed cleanup
            // must never attach its second factor to a replacement account.
            let edit = self.lock_user(name).await?;
            if self.distributed() {
                self.ensure_no_references(name).await?;
            }
            self.finish_committed_removal(name, &edit).await?;
            self.ensure_user_unbound(name).await?;
            opts.add_write_commit_guard(&edit.guard);
        }
        if !self.save_record_if_current(&path, record, &opts).await? {
            return Err(IamStorageError::PreconditionFailed.into());
        }
        Ok(())
    }

    fn record_write_options(revision: Option<&str>) -> Result<IamObjectOptions> {
        let conditions = match revision {
            Some("" | "*") => return Err(Error::IAMActionNotAllowed),
            Some(tag) => HTTPPreconditions {
                if_match: Some(tag.into()),
                ..Default::default()
            },
            None => HTTPPreconditions {
                if_none_match: Some("*".into()),
                ..Default::default()
            },
        };
        Ok(IamObjectOptions {
            max_parity: true,
            http_preconditions: Some(conditions),
            ..Default::default()
        })
    }

    /// Compare and swap an encrypted IAM record. A lost race is distinct from
    /// a storage failure so callers can reapply edits to the latest revision.
    async fn save_record_if_current<Item: Serialize>(&self, path: &str, record: &Item, opts: &IamObjectOptions) -> Result<bool> {
        let data = Self::prepare_data_for_storage(&serde_json::to_vec(record)?)?;
        match save_iam_config_with_opts(self.api(), path, data, opts).await {
            Ok(_) => Ok(true),
            Err(IamStorageError::PreconditionFailed) => Ok(false),
            Err(err) => Err(err.into()),
        }
    }

    /// Serialize publication of a credential with the cutoff for its selector,
    /// including when login and logout are delivered to different nodes.
    pub(crate) async fn lock_console_selector(&self, selector: &str) -> Result<WriteCommitGuard> {
        validate_iam_record_name(selector)?;
        let path = format!("{IAM_CONFIG_ROOT_PREFIX}/iam/oidc-console/{selector}.txn");
        let lock = self.api().new_ns_lock(Self::BUCKET_NAME, &path).await?;
        WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)
    }

    pub(crate) async fn edit_console_index<T, R>(&self, shard: &str, edit: impl Fn(&mut T) -> Result<R>) -> Result<R>
    where
        T: Serialize + DeserializeOwned + Default,
    {
        validate_iam_record_name(shard)?;
        let path = format!("{IAM_CONFIG_ROOT_PREFIX}/iam/oidc-console/{shard}.json");
        for _ in 0..8 {
            let (mut record, revision) = match self.read_iam_record_with_revision::<T>(&path).await? {
                Some((record, revision)) => (record, Some(revision)),
                None => (T::default(), None),
            };
            let result = edit(&mut record)?;
            let opts = Self::record_write_options(revision.as_deref())?;
            if self.save_record_if_current(&path, &record, &opts).await? {
                return Ok(result);
            }
        }
        Err(Error::other("concurrent Console session updates exceeded retry limit"))
    }

    /// Parameterized core of [`Store::load_user_identity`].
    async fn load_user_identity_with(&self, name: &str, user_type: UserType, mode: LoadMode) -> Result<UserIdentity> {
        validate_iam_record_name(name)?;
        let mut u: UserIdentity = self
            .load_iam_config_with(get_user_identity_path(name, user_type), mode)
            .await
            .map_err(|err| {
                if is_err_config_not_found(&err) {
                    debug!(name = %MaskedAccessKey(name), user_type = ?user_type, "IAM user identity missing");
                    Error::NoSuchUser(name.to_owned())
                } else {
                    warn!(name = %MaskedAccessKey(name), user_type = ?user_type, error = ?err, "IAM user identity load failed");
                    err
                }
            })?;

        // Expired service accounts remain stored so they can be inspected,
        // repaired, or renewed; request authentication still rejects them
        // through `Credentials::is_valid`. Temporary identities are purged.
        if user_type != UserType::Svc && u.credentials.is_expired() {
            let _ = self.delete_iam_config(get_user_identity_path(name, user_type)).await;
            let _ = self.delete_iam_config(get_mapped_policy_path(name, user_type, false)).await;
            warn!(name = %MaskedAccessKey(name), user_type = ?user_type, "IAM user identity expired and was removed");
            return Err(Error::NoSuchUser(name.to_owned()));
        }

        if u.credentials.access_key.is_empty() {
            u.credentials.access_key = name.to_owned();
        }

        if !u.credentials.session_token.is_empty() {
            let claims_result = if user_type == UserType::Svc {
                extract_jwt_claims_allow_expired(&u)
            } else {
                extract_jwt_claims(&u)
            };

            match claims_result {
                Ok(claims) => {
                    if user_type == UserType::Svc {
                        crate::manager::hydrate_expiration_from_claims(&mut u.credentials, &claims);
                    }
                    u.credentials.claims = Some(claims);
                }
                Err(err) => {
                    if user_type != UserType::Svc && u.credentials.is_temp() {
                        let _ = self.delete_iam_config(get_user_identity_path(name, user_type)).await;
                        let _ = self.delete_iam_config(get_mapped_policy_path(name, user_type, false)).await;
                    }
                    warn!(name = %MaskedAccessKey(name), user_type = ?user_type, error = ?err, "IAM JWT claim extraction failed");
                    return Err(Error::NoSuchUser(name.to_owned()));
                }
            }
        }

        Ok(u)
    }

    /// Parameterized core of [`Store::load_user`].
    async fn load_user_with(
        &self,
        name: &str,
        user_type: UserType,
        m: &mut HashMap<String, UserIdentity>,
        mode: LoadMode,
    ) -> Result<()> {
        self.load_user_identity_with(name, user_type, mode).await.map(|u| {
            m.insert(name.to_owned(), u);
        })
    }

    /// Parameterized core of [`Store::load_group`].
    async fn load_group_with(&self, name: &str, m: &mut HashMap<String, GroupInfo>, mode: LoadMode) -> Result<()> {
        let u: GroupInfo = self
            .load_iam_config_with(get_group_info_path(name), mode)
            .await
            .map_err(|err| {
                if is_err_config_not_found(&err) {
                    Error::NoSuchGroup(name.to_string())
                } else {
                    err
                }
            })?;

        m.insert(name.to_owned(), u);
        Ok(())
    }

    /// Parameterized core of [`Store::load_policy`].
    async fn load_policy_with(&self, name: &str, mode: LoadMode) -> Result<PolicyDoc> {
        let path = get_policy_doc_path(name)?;
        let (data, obj) = self.load_iamconfig_bytes_with_metadata(path, mode).await.map_err(|err| {
            if is_err_config_not_found(&err) {
                Error::NoSuchPolicy
            } else {
                err
            }
        })?;

        let mut info = PolicyDoc::try_from(data)?;

        if info.version == 0 {
            info.create_date = obj.mod_time;
            info.update_date = obj.mod_time;
        }

        Ok(info)
    }

    /// Parameterized core of [`Store::load_mapped_policy`].
    async fn load_mapped_policy_with(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        m: &mut HashMap<String, MappedPolicy>,
        mode: LoadMode,
    ) -> Result<()> {
        let info = self.load_mapped_policy_internal(name, user_type, is_group, mode).await?;

        m.insert(name.to_owned(), info);

        Ok(())
    }

    async fn load_mapped_policy_internal(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        mode: LoadMode,
    ) -> Result<MappedPolicy> {
        let info: MappedPolicy = self
            .load_iam_config_with(get_mapped_policy_path(name, user_type, is_group), mode)
            .await
            .map_err(|err| {
                if is_err_config_not_found(&err) {
                    Error::NoSuchPolicy
                } else {
                    err
                }
            })?;

        // An empty regular mapping retains an object generation for conditional
        // edits. It grants nothing and must remain absent from the legacy cache.
        if user_type == UserType::Reg && info.policies.is_empty() {
            return Err(Error::NoSuchPolicy);
        }
        Ok(info)
    }

    async fn load_mapped_policy_concurrent(
        &self,
        names: &[String],
        user_type: UserType,
        is_group: bool,
        mode: LoadMode,
    ) -> Result<Vec<MappedPolicy>> {
        let mut futures = Vec::with_capacity(names.len());

        for name in names {
            let policy_name = name.strip_suffix(".json").unwrap_or(name);
            futures.push(async move {
                match self.load_mapped_policy_internal(policy_name, user_type, is_group, mode).await {
                    Ok(p) => Ok(p),
                    Err(err) => {
                        if !is_err_no_such_policy(&err) {
                            Err(Error::other(format!("load mapped policy failed: {err}")))
                        } else {
                            Ok(MappedPolicy::default())
                        }
                    }
                }
            });
        }

        let results = join_all(futures).await;

        let mut policies = Vec::with_capacity(results.len());
        for r in results {
            match r {
                Ok(p) => policies.push(p),
                Err(e) => return Err(e),
            }
        }

        Ok(policies)
    }

    /// Checks if the underlying ECStore is ready for metadata operations.
    /// This prevents silent failures during the storage boot-up phase.
    ///
    /// Performs a lightweight probe by attempting to read a known configuration object.
    /// If the object is not found, it indicates the storage metadata is not ready.
    /// The upper-level caller should handle retries if needed.
    async fn check_storage_readiness(&self) -> Result<()> {
        // Probe path for a fixed object under the IAM root prefix.
        // If it doesn't exist, the system bucket or metadata is not ready.
        let probe_path = format!("{}/format.json", *IAM_CONFIG_PREFIX);

        match read_iam_config_no_lock(self.api(), &probe_path).await {
            Ok(_) => Ok(()),
            Err(IamStorageError::ConfigNotFound) => Err(Error::other(format!(
                "Storage metadata not ready: probe object '{}' not found (expected IAM config to be initialized)",
                probe_path
            ))),
            Err(e) => Err(e.into()),
        }
    }
}

impl ObjectStore {
    pub(crate) async fn service_record(
        &self,
        name: &str,
        opts: &IamObjectOptions,
    ) -> Result<Option<service_edit::ServiceRecord>> {
        validate_iam_record_name(name)?;
        let path = get_user_identity_path(name, UserType::Svc);
        let (data, metadata) = match read_config_preserve_empty_with_metadata_opts(self.api(), &path, opts)
            .await
            .map_err(Error::from)
        {
            Ok(value) => value,
            Err(err) if is_err_config_not_found(&err) => return Ok(None),
            Err(err) => return Err(err),
        };
        let mut identity: UserIdentity = Self::decode_iam_config_strict(&data)?;
        let revision = metadata
            .etag
            .filter(|tag| !tag.is_empty() && tag != "*")
            .ok_or_else(|| Error::other("missing IAM identity revision"))?;
        let generation = metadata.data_dir.filter(|id| !id.is_nil()).map(|id| id.into_bytes());
        if identity.credentials.access_key.is_empty() {
            identity.credentials.access_key = name.to_owned();
        }
        let claims = match identity.credentials.claims.take() {
            Some(claims) => Some(claims),
            None if !identity.credentials.session_token.is_empty() => Some(extract_jwt_claims_allow_expired(&identity)?),
            None => None,
        };
        if let Some(claims) = claims {
            crate::manager::hydrate_expiration_from_claims(&mut identity.credentials, &claims);
            identity.credentials.claims = Some(claims);
        }
        let claim_parent_matches = identity
            .credentials
            .claims
            .as_ref()
            .and_then(|claims| claims.get("parent"))
            .is_none_or(|parent| parent.as_str() == Some(identity.credentials.parent_user.as_str()));
        if identity.credentials.access_key != name
            || !identity.credentials.is_service_account()
            || identity.credentials.parent_user.is_empty()
            || !claim_parent_matches
        {
            return Err(Error::IAMActionNotAllowed);
        }
        Ok(Some(service_edit::ServiceRecord {
            identity,
            revision,
            generation,
        }))
    }

    async fn delete_service_record(&self, name: &str, revision: &str, mut identity_opts: IamObjectOptions) -> Result<()> {
        validate_iam_record_name(name)?;
        if revision.is_empty() || revision == "*" {
            return Err(Error::IAMActionNotAllowed);
        }

        let policy_path = get_mapped_policy_path(name, UserType::Svc, false);
        let policy_revision =
            match read_config_preserve_empty_with_metadata_opts(self.api(), &policy_path, &LoadMode::Locked.read_opts())
                .await
                .map_err(Error::from)
            {
                Ok((_, metadata)) => metadata.etag.filter(|tag| !tag.is_empty() && tag != "*"),
                Err(err) if is_err_config_not_found(&err) => None,
                Err(err) => return Err(err),
            };

        // Conditionally delete the identity before touching any mapped policy. Keep `delete_prefix`
        // false so ECStore evaluates `If-Match` against the current identity object revision.
        let identity_path = get_user_identity_path(name, UserType::Svc);
        identity_opts.http_preconditions = Some(HTTPPreconditions {
            if_match: Some(revision.to_owned()),
            ..Default::default()
        });
        match self
            .api()
            .delete_object(Self::BUCKET_NAME, &identity_path, identity_opts)
            .await
        {
            Ok(_) => {}
            Err(IamStorageError::PreconditionFailed) => return Err(Error::IAMActionNotAllowed),
            Err(IamStorageError::FileNotFound | IamStorageError::ObjectNotFound(_, _)) => {
                return Err(Error::NoSuchServiceAccount(name.to_owned()));
            }
            Err(err) => return Err(err.into()),
        }

        if let Some(policy_etag) = policy_revision {
            let policy_opts = IamObjectOptions {
                http_preconditions: Some(HTTPPreconditions {
                    if_match: Some(policy_etag),
                    ..Default::default()
                }),
                ..Default::default()
            };
            match self.api().delete_object(Self::BUCKET_NAME, &policy_path, policy_opts).await {
                Ok(_)
                | Err(
                    IamStorageError::PreconditionFailed | IamStorageError::FileNotFound | IamStorageError::ObjectNotFound(_, _),
                ) => {}
                Err(err) => {
                    debug!(
                        name = %MaskedAccessKey(name),
                        error = ?err,
                        "Failed to clean up service account mapped policy after conditional delete"
                    );
                }
            }
        }

        Ok(())
    }
}

#[async_trait::async_trait]
impl Store for ObjectStore {
    async fn load_bucket_tags(&self, bucket: &str) -> Result<HashMap<String, String>> {
        Ok(self.api().get_bucket_tags_for_policy(bucket).await?)
    }

    fn has_watcher(&self) -> bool {
        false
    }

    fn distributed(&self) -> bool {
        references::distributed(&self.api())
    }
    async fn load_iam_config<Item: DeserializeOwned>(&self, path: impl AsRef<str> + Send) -> Result<Item> {
        self.load_iam_config_with(path, LoadMode::Locked).await
    }
    async fn load_iam_config_strict<Item: DeserializeOwned>(&self, path: impl AsRef<str> + Send) -> Result<Item> {
        let (data, _) =
            read_config_preserve_empty_with_metadata_opts(self.api(), path.as_ref(), &LoadMode::Locked.read_opts()).await?;
        Self::decode_iam_config_strict(&data)
    }
    /// Saves IAM configuration with a retry mechanism on failure.
    ///
    /// Attempts to save the IAM configuration up to 5 times if the storage layer is not ready,
    /// using exponential backoff between attempts (starting at 200ms, doubling each retry).
    ///
    /// # Arguments
    ///
    /// * `item` - The IAM configuration item to save, must implement `Serialize` and `Send`.
    /// * `path` - The path where the configuration will be saved.
    ///
    /// # Returns
    ///
    /// * `Result<()>` - `Ok(())` on success, or an `Error` if all attempts fail.
    #[tracing::instrument(skip(self, item, path))]
    async fn save_iam_config<Item: Serialize + Send>(&self, item: Item, path: impl AsRef<str> + Send) -> Result<()> {
        let mut data = serde_json::to_vec(&item)?;
        data = Self::prepare_data_for_storage(&data)?;

        let mut attempts = 0;
        let max_attempts = 5;
        let path_ref = path.as_ref();

        loop {
            match save_iam_config(self.api(), path_ref, data.clone()).await {
                Ok(_) => {
                    debug!("Successfully saved IAM config to {}", path_ref);
                    return Ok(());
                }
                Err(e) if attempts < max_attempts => {
                    attempts += 1;
                    // Exponential backoff: 200ms, 400ms, 800ms...
                    let wait_ms = 200 * (1 << attempts);
                    warn!(
                        "Storage layer not ready for IAM write (attempt {}/{}). Retrying in {}ms. Path: {}, Error: {:?}",
                        attempts, max_attempts, wait_ms, path_ref, e
                    );
                    tokio::time::sleep(std::time::Duration::from_millis(wait_ms)).await;
                }
                Err(e) => {
                    error!(path = %path_ref, error = ?e, "IAM config save failed");
                    return Err(e.into());
                }
            }
        }
    }
    async fn delete_iam_config(&self, path: impl AsRef<str> + Send) -> Result<()> {
        delete_iam_config(self.api(), path.as_ref()).await?;
        Ok(())
    }

    async fn save_derived_identity(
        &self,
        name: &str,
        kind: UserType,
        identity: UserIdentity,
        cache: &Cache,
        previous: Option<&UserIdentity>,
    ) -> Result<()> {
        if !self.distributed() {
            return self.save_user_identity(name, kind, identity, None).await;
        }
        self.save_derived_reference(name, kind, &identity, Some(cache), previous)
            .await
    }

    async fn save_user_identity(
        &self,
        name: &str,
        user_type: UserType,
        user_identity: UserIdentity,
        _ttl: Option<usize>,
    ) -> Result<()> {
        if user_type == UserType::None {
            return Err(Error::InvalidArgument);
        }
        if user_type == UserType::Reg {
            let mut identity = user_identity;
            let updated_at = identity.update_at;
            self.upsert_regular_user(name, &mut identity, updated_at, true).await?;
            return Ok(());
        }
        if self.distributed() {
            return self.save_derived_reference(name, user_type, &user_identity, None, None).await;
        }
        // Pre-check storage health
        self.check_storage_readiness().await?;

        let path = get_user_identity_path(name, user_type);
        debug!("Saving IAM identity to path: {}", path);

        self.save_iam_config(user_identity, path).await.map_err(|e| {
            error!(name, error = ?e, "IAM identity save failed");
            e
        })
    }
    async fn regular_user_revision(&self, name: &str) -> Result<Option<(UserIdentity, String)>> {
        let Some((mut identity, revision)) = self.read_regular_user_record::<UserIdentity>(name).await? else {
            return Ok(None);
        };
        validate_regular_user_identity(name, &mut identity)?;
        Ok(Some((identity, revision)))
    }

    async fn save_regular_user_revision(&self, name: &str, item: &UserIdentity, revision: Option<&str>) -> Result<()> {
        // Plugin consent is invalidated by every identity edit, independently of
        // the narrower STS secret-generation policy chosen by the caller.
        self.save_regular_user_record(name, &DelegationOwnerIdentity::new(item.clone()), revision)
            .await
    }

    async fn plugin_delegation_owner_revision(&self, name: &str) -> Result<(String, String)> {
        let (owner, revision) = self.read_plugin_delegation_owner(name).await?;
        Ok((owner.plugin_delegation_epoch.ok_or(Error::IAMActionNotAllowed)?, revision))
    }

    async fn authenticate_plugin_delegation_owner(&self, name: &str, signing_secret: &str) -> Result<(String, String)> {
        use subtle::ConstantTimeEq as _;

        let (owner, revision) = self.read_plugin_delegation_owner(name).await?;
        let secret = &owner.identity.credentials.secret_key;
        if !bool::from(secret.as_bytes().ct_eq(signing_secret.as_bytes())) {
            return Err(Error::IAMActionNotAllowed);
        }
        if let Some(epoch) = owner.plugin_delegation_epoch {
            return Ok((epoch, revision));
        }
        let owner = DelegationOwnerIdentity::new(owner.identity);
        let epoch = owner.plugin_delegation_epoch.clone().ok_or(Error::InvalidArgument)?;
        // Never overwrite a rotation, deletion, or another initializer observed
        // after the legacy read. A lost/failed CAS requires a fresh registration.
        #[cfg(test)]
        if let Ok(barrier) = OWNER_EPOCH_INIT_BARRIER.try_with(Arc::clone) {
            barrier.0.notify_one();
            barrier.1.notified().await;
        }
        self.save_regular_user_record(name, &owner, Some(&revision)).await?;
        #[cfg(test)]
        if let Ok(barrier) = OWNER_EPOCH_INIT_READBACK_BARRIER.try_with(Arc::clone) {
            barrier.0.notify_one();
            barrier.1.notified().await;
        }
        // Read back the revision of our own initialized epoch, never a newer
        // owner's epoch. The request retains this exact snapshot through publication.
        let (current_epoch, revision) = self.plugin_delegation_owner_revision(name).await?;
        if current_epoch != epoch {
            return Err(Error::IAMActionNotAllowed);
        }
        Ok((epoch, revision))
    }

    fn owns_user_cascade(&self) -> bool {
        true
    }

    async fn load_cached_owner_references(&self, name: &str, cache: &Cache) -> Result<super::CachedOwnerReferences> {
        self.cached_owner_references(name, &cache.snapshot()).await
    }

    async fn delete_shared_user_at(
        &self,
        name: &str,
        observed: Option<Option<&UserIdentity>>,
        source: Option<time::OffsetDateTime>,
        removed_at: Option<time::OffsetDateTime>,
    ) -> Result<(time::OffsetDateTime, time::OffsetDateTime)> {
        self.delete_referenced_user(name, observed, source, removed_at).await
    }

    async fn delete_user_identity(&self, name: &str, user_type: UserType) -> Result<()> {
        self.delete_iam_config(get_user_identity_path(name, user_type))
            .await
            .map_err(|err| map_delete_user_identity_error(name, err))?;
        Ok(())
    }

    async fn service_account_revision(&self, name: &str) -> Result<Option<(UserIdentity, String)>> {
        Ok(self
            .service_record(name, &LoadMode::Locked.read_opts())
            .await?
            .map(|record| (record.identity, record.revision)))
    }

    async fn delete_service_account_revision(&self, name: &str, revision: &str) -> Result<()> {
        self.delete_service_record(name, revision, IamObjectOptions::default()).await
    }

    async fn load_user_identity(&self, name: &str, user_type: UserType) -> Result<UserIdentity> {
        self.load_user_identity_with(name, user_type, LoadMode::Locked).await
    }
    async fn load_user(&self, name: &str, user_type: UserType, m: &mut HashMap<String, UserIdentity>) -> Result<()> {
        self.load_user_with(name, user_type, m, LoadMode::Locked).await
    }
    async fn load_users(&self, user_type: UserType, m: &mut HashMap<String, UserIdentity>) -> Result<()> {
        let base_prefix = match user_type {
            UserType::Reg => IAM_CONFIG_USERS_PREFIX.as_str(),
            UserType::Svc => IAM_CONFIG_SERVICE_ACCOUNTS_PREFIX.as_str(),
            UserType::Sts => IAM_CONFIG_STS_PREFIX.as_str(),
            UserType::None => "",
        };

        let ctx = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<StringOrErr>(100);

        self.list_iam_config_items(base_prefix, ctx.clone(), tx).await;

        while let Some(v) = rx.recv().await {
            if let Some(err) = v.err {
                warn!(error = ?err, "IAM config item listing failed");
                let _ = ctx.cancel();

                return Err(err);
            }

            if let Some(item) = v.item {
                let name = rustfs_utils::path::dir(&item);
                // Expired or concurrently revoked sessions can disappear
                // between listing and loading the identity.
                if let Err(err) = self.load_user(&name, user_type, m).await
                    && !(user_type == UserType::Sts && is_err_no_such_user(&err))
                {
                    return Err(err);
                }
            }
        }
        let _ = ctx.cancel();
        Ok(())
    }
    async fn load_secret_key(&self, name: &str, user_type: UserType) -> Result<String> {
        validate_iam_record_name(name)?;
        let u: UserIdentity = self
            .load_iam_config(get_user_identity_path(name, user_type))
            .await
            .map_err(|err| {
                if is_err_config_not_found(&err) {
                    Error::NoSuchUser(name.to_owned())
                } else {
                    err
                }
            })?;

        Ok(u.credentials.secret_key)
    }

    async fn begin_group_edit(&self, name: &str) -> Result<(Box<dyn GroupEdit>, Option<GroupInfo>)> {
        let mut edit = ObjectGroupEdit::acquire(self.api(), name).await?;
        let group = match Self::read_group_record(edit.api.clone(), name, &LoadMode::Locked.read_opts()).await {
            Ok(record) => Some(record.group),
            Err(Error::NoSuchGroup(_)) => {
                edit.mode = GroupWriteMode::CreateOnly;
                None
            }
            Err(err) => return Err(err),
        };
        Ok((Box::new(edit), group))
    }

    async fn group_record(&self, name: &str) -> Result<GroupRecord> {
        validate_iam_record_name(name)?;
        Self::read_group_record(self.api(), name, &LoadMode::Locked.read_opts()).await
    }

    async fn begin_group_update(&self, name: &str) -> Result<(Box<dyn GroupEdit>, GroupRecord)> {
        validate_iam_record_name(name)?;
        let mut edit = ObjectGroupEdit::acquire(self.api(), name).await?;
        let record = edit.lock_record(name).await?;
        Ok((Box::new(edit), record))
    }

    async fn save_group_info(&self, name: &str, item: GroupInfo) -> Result<()> {
        if self.distributed() {
            return self.begin_group_edit(name).await?.0.save(&item).await;
        }
        self.save_iam_config(item, get_group_info_path(name)).await
    }
    async fn delete_group_info(&self, name: &str) -> Result<()> {
        self.delete_iam_config(get_group_info_path(name)).await.map_err(|err| {
            if is_err_config_not_found(&err) {
                Error::NoSuchGroup(name.to_string())
            } else {
                err
            }
        })?;
        Ok(())
    }
    async fn load_group(&self, name: &str, m: &mut HashMap<String, GroupInfo>) -> Result<()> {
        self.load_group_with(name, m, LoadMode::Locked).await
    }
    async fn load_groups(&self, m: &mut HashMap<String, GroupInfo>) -> Result<()> {
        let ctx = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<StringOrErr>(100);

        self.list_iam_config_items(&IAM_CONFIG_GROUPS_PREFIX, ctx.clone(), tx).await;

        while let Some(v) = rx.recv().await {
            if let Some(err) = v.err {
                warn!(error = ?err, "IAM config item listing failed");
                let _ = ctx.cancel();

                return Err(err);
            }

            if let Some(item) = v.item {
                let name = rustfs_utils::path::dir(&item);
                if let Err(err) = self.load_group(&name, m).await
                    && !is_err_no_such_group(&err)
                {
                    return Err(err);
                }
            }
        }
        let _ = ctx.cancel();
        Ok(())
    }

    async fn save_policy_doc(&self, name: &str, policy_doc: PolicyDoc) -> Result<()> {
        let path = get_policy_doc_path(name)?;
        self.save_iam_config(policy_doc, path).await
    }
    async fn edit_policy_doc(
        &self,
        name: &str,
        policy: Policy,
        source: Option<time::OffsetDateTime>,
        deleted_at: Option<time::OffsetDateTime>,
        cached: Option<&PolicyDoc>,
    ) -> Result<PolicyDoc> {
        let edit = self.lock_policy(name).await?;
        let stored = match edit.current().await {
            Ok(record) => Some(record.doc),
            Err(Error::NoSuchPolicy) => None,
            Err(err) if source.is_none() || is_err_undecodable(&err) => cached.cloned(),
            Err(err) => return Err(err),
        };
        #[cfg(test)]
        if let Ok(barrier) = POLICY_EDIT_BARRIER.try_with(Arc::clone) {
            barrier.0.notify_one();
            barrier.1.notified().await;
        }
        let (doc, changed) = super::apply_policy_edit(stored, policy, source, deleted_at);
        if changed {
            edit.save(&doc, false, None).await?;
        }
        Ok(doc)
    }
    async fn delete_policy_doc_at(&self, name: &str, deleted_at: time::OffsetDateTime) -> Result<bool> {
        let edit = self.lock_policy(name).await?;
        let stored = match edit.current().await {
            Ok(record) => record.doc.update_date,
            // Another node may hold the key that this one lacks.
            Err(err) if is_err_undecodable(&err) && !self.distributed() => None,
            Err(err) => return Err(err),
        };
        if matches!(super::order_write(stored, Some(deleted_at)), super::WriteOrder::Superseded(_)) {
            return Ok(false);
        }
        if self.distributed() {
            self.ensure_policy_unbound(name).await?;
        }
        edit.delete(None).await?;
        Ok(true)
    }
    async fn take_policy_doc(&self, name: &str) -> Result<Option<time::OffsetDateTime>> {
        let edit = self.lock_policy(name).await?;
        let removed_at = match edit.current().await {
            Ok(record) => record.doc.update_date,
            // What a single node cannot read goes as well. Another node may hold the key that this one lacks.
            Err(err) if !self.distributed() && !matches!(err, Error::NoSuchPolicy) => None,
            Err(err) => return Err(err),
        };
        if self.distributed() {
            self.ensure_policy_unbound(name).await?;
        }
        edit.delete(None).await?;
        Ok(removed_at)
    }
    async fn delete_policy_doc(&self, name: &str) -> Result<()> {
        if self.distributed() {
            return self.take_policy_doc(name).await.map(|_| ());
        }
        let path = get_policy_doc_path(name)?;
        self.delete_iam_config(path).await.map_err(|err| {
            if is_err_config_not_found(&err) {
                Error::NoSuchPolicy
            } else {
                err
            }
        })?;
        Ok(())
    }
    async fn load_policy(&self, name: &str) -> Result<PolicyDoc> {
        self.load_policy_with(name, LoadMode::Locked).await
    }

    async fn load_policy_doc(&self, name: &str, m: &mut HashMap<String, PolicyDoc>) -> Result<()> {
        let info = self.load_policy(name).await?;
        m.insert(name.to_owned(), info);

        Ok(())
    }
    async fn load_policy_docs(&self, m: &mut HashMap<String, PolicyDoc>) -> Result<()> {
        let ctx = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<StringOrErr>(100);

        self.list_iam_config_items(&IAM_CONFIG_POLICIES_PREFIX, ctx.clone(), tx).await;

        while let Some(v) = rx.recv().await {
            if let Some(err) = v.err {
                warn!(error = ?err, "IAM config item listing failed");
                let _ = ctx.cancel();

                return Err(err);
            }

            if let Some(item) = v.item {
                let name = rustfs_utils::path::dir(&item);
                self.load_policy_doc(&name, m).await?;
            }
        }
        let _ = ctx.cancel();
        Ok(())
    }

    async fn stored_mapping(&self, name: &str, kind: UserType, group: bool) -> Result<Option<MappedPolicy>> {
        let path = get_mapped_policy_path(name, kind, group);
        match self.load_iam_config_strict::<MappedPolicy>(path).await {
            Ok(mapping) => Ok(Some(mapping)),
            Err(err) if is_err_config_not_found(&err) => Ok(None),
            Err(err) => Err(err),
        }
    }

    async fn publish_mapping(&self, name: &str, kind: UserType, group: bool, mapping: MappedPolicy, cache: &Cache) -> Result<()> {
        if self.distributed() {
            return self.save_mapping_reference(name, kind, group, &mapping, Some(cache)).await;
        }
        self.save_mapped_policy(name, kind, group, mapping, None).await
    }

    async fn save_mapped_policy(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        mapped_policy: MappedPolicy,
        _ttl: Option<usize>,
    ) -> Result<()> {
        if self.distributed() {
            return self
                .save_mapping_reference(name, user_type, is_group, &mapped_policy, None)
                .await;
        }
        self.save_iam_config(mapped_policy, get_mapped_policy_path(name, user_type, is_group))
            .await
    }
    async fn clear_regular_binding(&self, name: &str, is_group: bool, updated_at: time::OffsetDateTime) -> Result<()> {
        // Replacing, then clearing a direct assignment must not resurrect an
        // earlier empty etag. Principal deletion still removes the object.
        let mut empty = MappedPolicy::new("");
        empty.update_at = updated_at;
        self.save_mapped_policy(name, UserType::Reg, is_group, empty, None).await
    }

    async fn delete_mapped_policy(&self, name: &str, user_type: UserType, is_group: bool) -> Result<()> {
        self.delete_iam_config(get_mapped_policy_path(name, user_type, is_group))
            .await
            .map_err(|err| {
                if is_err_config_not_found(&err) {
                    Error::NoSuchPolicy
                } else {
                    err
                }
            })?;
        Ok(())
    }
    async fn load_mapped_policy(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        m: &mut HashMap<String, MappedPolicy>,
    ) -> Result<()> {
        self.load_mapped_policy_with(name, user_type, is_group, m, LoadMode::Locked)
            .await
    }
    async fn load_mapped_policies(
        &self,
        user_type: UserType,
        is_group: bool,
        m: &mut HashMap<String, MappedPolicy>,
    ) -> Result<()> {
        let base_path = {
            if is_group {
                IAM_CONFIG_POLICY_DB_GROUPS_PREFIX.as_str()
            } else {
                match user_type {
                    UserType::Svc => IAM_CONFIG_POLICY_DB_SERVICE_ACCOUNTS_PREFIX.as_str(),
                    UserType::Sts => IAM_CONFIG_POLICY_DB_STS_USERS_PREFIX.as_str(),
                    _ => IAM_CONFIG_POLICY_DB_USERS_PREFIX.as_str(),
                }
            }
        };
        let ctx = CancellationToken::new();
        let (tx, mut rx) = mpsc::channel::<StringOrErr>(100);

        self.list_iam_config_items(base_path, ctx.clone(), tx).await;

        while let Some(v) = rx.recv().await {
            if let Some(err) = v.err {
                warn!(error = ?err, "IAM config item listing failed");
                let _ = ctx.cancel();

                return Err(err);
            }

            if let Some(item) = v.item {
                let name = item.strip_suffix(".json").unwrap_or(&item);
                if let Err(err) = self.load_mapped_policy(name, user_type, is_group, m).await
                    && !is_err_no_such_policy(&err)
                {
                    return Err(err);
                }
            }
        }
        let _ = ctx.cancel(); // TODO: check if this is needed
        Ok(())
    }

    // Notification-path cache refreshes read lock-free (see the trait docs):
    // they are best-effort and stale-tolerant, so they must not fail on the
    // node-counted lock quorum. Deletions triggered by these refreshes keep
    // their locked write semantics.
    async fn load_user_no_lock(&self, name: &str, user_type: UserType, m: &mut HashMap<String, UserIdentity>) -> Result<()> {
        self.load_user_with(name, user_type, m, LoadMode::BootstrapNoLock).await
    }
    async fn load_group_no_lock(&self, name: &str, m: &mut HashMap<String, GroupInfo>) -> Result<()> {
        self.load_group_with(name, m, LoadMode::BootstrapNoLock).await
    }
    async fn load_policy_doc_no_lock(&self, name: &str, m: &mut HashMap<String, PolicyDoc>) -> Result<()> {
        let info = self.load_policy_with(name, LoadMode::BootstrapNoLock).await?;
        m.insert(name.to_owned(), info);

        Ok(())
    }
    async fn load_mapped_policy_no_lock(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        m: &mut HashMap<String, MappedPolicy>,
    ) -> Result<()> {
        self.load_mapped_policy_with(name, user_type, is_group, m, LoadMode::BootstrapNoLock)
            .await
    }

    fn total_cluster_drives(&self) -> usize {
        let store = self.api();
        let endpoints = store.instance_endpoints().unwrap_or_else(|| store.endpoints());
        endpoints.as_ref().iter().map(|pool| pool.endpoints.as_ref().len()).sum()
    }

    async fn load_all(&self, cache: &Cache) -> Result<()> {
        // Bulk snapshot load: must stay free of namespace locks so IAM
        // bootstrap only depends on the storage read quorum, never on the
        // node-counted lock quorum (rustfs#4304; startup contract rustfs#4056).
        const LOAD_ALL_MODE: LoadMode = LoadMode::BootstrapNoLock;

        let reload = cache.begin_reload().await;
        // An interrupted activation pins only its own object keys. Resolve it
        // before the regular, lock-free loader can observe a partial snapshot.
        let mut activation = cache.initial_access.write().await;
        if activation.is_none() {
            *activation = self.interrupted_activation().await?;
        }
        let recovering = activation.is_some();
        let committed = match activation.as_ref() {
            Some(pending) => pending.resolve().await?.is_some(),
            None => false,
        };
        // Ordinary no-lock notifications can still make progress throughout a
        // full reload. An active recovery keeps its object owners in the slot.
        drop(activation);
        let listed_config_items = self.list_all_iamconfig_items().await?;

        let mut policy_docs_cache = CacheEntity::new(get_default_policies());

        if let Some(policies_list) = listed_config_items.get(POLICIES_LIST_KEY) {
            // Load in fixed-size chunks so each policy is fetched exactly once.
            // The previous split_off loop re-passed the full remaining list to
            // load_policy_doc_concurrent every iteration — an O(n^2) redundant
            // load (backlog#806).
            for chunk in policies_list.chunks(32) {
                let policy_docs = self.load_policy_doc_concurrent(chunk, LOAD_ALL_MODE).await?;

                for (idx, p) in policy_docs.into_iter().enumerate() {
                    if p.policy.version.is_empty() {
                        continue;
                    }

                    let policy_name = rustfs_utils::path::dir(&chunk[idx]);
                    debug!(policy = %policy_name, "IAM policy loaded");
                    policy_docs_cache.insert(policy_name, p);
                }
            }
        }

        let mut user_items_cache = CacheEntity::default();

        // users
        if let Some(item_name_list) = listed_config_items.get(USERS_LIST_KEY) {
            // Load in fixed-size chunks so each user is fetched exactly once
            // (backlog#806 — the split_off loop was O(n^2)).
            for chunk in item_name_list.chunks(32) {
                let items = self.load_user_concurrent(chunk, UserType::Reg, LOAD_ALL_MODE).await?;

                for (idx, p) in items.into_iter().enumerate() {
                    if p.credentials.access_key.is_empty() {
                        continue;
                    }

                    let name = rustfs_utils::path::dir(&chunk[idx]);
                    debug!(user = %name, "IAM regular user loaded");
                    user_items_cache.insert(name, p);
                }
            }
        }

        // groups
        let mut groups_cache = CacheEntity::default();
        if let Some(item_name_list) = listed_config_items.get(GROUPS_LIST_KEY) {
            for item in item_name_list.iter() {
                let name = rustfs_utils::path::dir(item);
                debug!(group = %name, "IAM group loaded");
                if let Err(err) = self.load_group_with(&name, &mut groups_cache, LOAD_ALL_MODE).await {
                    return Err(Error::other(format!("load group failed: {err}")));
                };
            }
        }

        // user policies
        let mut user_policies_cache = CacheEntity::default();
        if let Some(item_name_list) = listed_config_items.get(POLICY_DB_USERS_LIST_KEY) {
            // Load in fixed-size chunks so each mapping is fetched exactly once
            // (backlog#806 — the split_off loop was O(n^2)).
            for chunk in item_name_list.chunks(32) {
                let items = self
                    .load_mapped_policy_concurrent(chunk, UserType::Reg, false, LOAD_ALL_MODE)
                    .await?;

                for (idx, p) in items.into_iter().enumerate() {
                    if p.policies.is_empty() {
                        continue;
                    }

                    let name = chunk[idx].strip_suffix(".json").unwrap_or(&chunk[idx]).to_owned();
                    debug!(user = %name, "IAM user policy loaded");
                    user_policies_cache.insert(name, p);
                }
            }
        }

        // group policy
        let mut group_policies_cache = CacheEntity::default();
        if let Some(item_name_list) = listed_config_items.get(POLICY_DB_GROUPS_LIST_KEY) {
            for item in item_name_list.iter() {
                let name = item.strip_suffix(".json").unwrap_or(item);

                debug!(group = %name, "IAM group policy loaded");
                if let Err(err) = self
                    .load_mapped_policy_with(name, UserType::Reg, true, &mut group_policies_cache, LOAD_ALL_MODE)
                    .await
                    && !is_err_no_such_policy(&err)
                {
                    return Err(Error::other(format!("load group policy failed: {err}")));
                };
            }
        }

        let mut sts_policies_cache = CacheEntity::default();

        // svc users
        if let Some(item_name_list) = listed_config_items.get(SVC_ACC_LIST_KEY) {
            let mut items_cache = HashMap::default();

            for item in item_name_list.iter() {
                let name = rustfs_utils::path::dir(item);
                debug!(user = %name, "IAM service user loaded");
                if let Err(err) = self
                    .load_user_with(&name, UserType::Svc, &mut items_cache, LOAD_ALL_MODE)
                    .await
                    && !is_err_no_such_user(&err)
                {
                    return Err(Error::other(format!("load svc user failed: {err}")));
                };
            }

            for v in items_cache.values() {
                let parent = v.credentials.parent_user.clone();
                if !user_items_cache.contains_key(&parent) {
                    debug!(user = %parent, "IAM STS parent policy loaded");
                    if let Err(err) = self
                        .load_mapped_policy_with(&parent, UserType::Sts, false, &mut sts_policies_cache, LOAD_ALL_MODE)
                        .await
                        && !is_err_no_such_policy(&err)
                    {
                        return Err(Error::other(format!("load_mapped_policy failed: {err}")));
                    }
                }
            }

            // Merge items_cache to user_items_cache
            user_items_cache.extend(items_cache);
        }

        let mut sts_items_cache = CacheEntity::default();
        // sts users
        if let Some(item_name_list) = listed_config_items.get(STS_LIST_KEY) {
            for item in item_name_list.iter() {
                debug!(path = %item, "IAM STS user path discovered");

                let name = rustfs_utils::path::dir(item);
                debug!(user = %name, "IAM STS user loaded");
                if let Err(err) = self
                    .load_user_with(&name, UserType::Sts, &mut sts_items_cache, LOAD_ALL_MODE)
                    .await
                {
                    debug!(user = %name, error = %err, "IAM STS user load failed");
                };
            }
        }

        // sts user policy
        if let Some(item_name_list) = listed_config_items.get(POLICY_DB_STS_USERS_LIST_KEY) {
            for item in item_name_list.iter() {
                let name = item.trim_end_matches(".json");
                debug!(user = %name, "IAM STS user policy loaded");
                if let Err(err) = self
                    .load_mapped_policy_with(name, UserType::Sts, false, &mut sts_policies_cache, LOAD_ALL_MODE)
                    .await
                {
                    debug!(user = %name, error = %err, "IAM STS user policy load failed");
                };
            }
        }

        #[cfg(test)]
        if let Ok(barrier) = LOAD_ALL_COMMIT_BARRIER.try_with(std::sync::Arc::clone) {
            barrier.0.notify_one();
            barrier.1.notified().await;
        }

        cache.with_write_lock(|cache| {
            reload.merge_partition(
                crate::cache::CachePartition::PolicyDocs,
                &mut policy_docs_cache,
                &cache.state().policy_docs,
            );
            reload.merge_partition(crate::cache::CachePartition::Groups, &mut groups_cache, &cache.state().groups);
            reload.merge_partition(
                crate::cache::CachePartition::UserPolicies,
                &mut user_policies_cache,
                &cache.state().user_policies,
            );
            reload.merge_partition(
                crate::cache::CachePartition::GroupPolicies,
                &mut group_policies_cache,
                &cache.state().group_policies,
            );
            reload.merge_partition(crate::cache::CachePartition::Users, &mut user_items_cache, &cache.state().users);
            reload.merge_partition(
                crate::cache::CachePartition::StsAccounts,
                &mut sts_items_cache,
                &cache.state().sts_accounts,
            );
            reload.merge_partition(
                crate::cache::CachePartition::StsPolicies,
                &mut sts_policies_cache,
                &cache.state().sts_policies,
            );
            cache.replace_policy_docs(policy_docs_cache);
            cache.replace_groups(groups_cache);
            cache.replace_user_policies(user_policies_cache);
            cache.replace_group_policies(group_policies_cache);
            cache.replace_users(user_items_cache);
            cache.replace_sts_accounts(sts_items_cache);
            cache.replace_sts_policies(sts_policies_cache);
            cache.build_user_group_memberships();
            if committed {
                cache.record_activation();
            }
        });
        if recovering {
            *cache.initial_access.write().await = None;
        }

        Ok(())
    }
}

fn map_delete_user_identity_error(name: &str, err: Error) -> Error {
    if is_err_config_not_found(&err) {
        Error::NoSuchUser(name.to_owned())
    } else {
        err
    }
}

#[cfg(test)]
tokio::task_local! {
    static LOAD_ALL_COMMIT_BARRIER: std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)>;
    static POLICY_EDIT_BARRIER: std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)>;
    static OWNER_EPOCH_INIT_BARRIER: std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)>;
    static OWNER_EPOCH_INIT_READBACK_BARRIER: std::sync::Arc<(tokio::sync::Notify, tokio::sync::Notify)>;
}

#[cfg(test)]
mod tests {
    mod peer_revision;

    use super::{DecryptSource, LoadMode, ObjectStore, map_delete_user_identity_error};
    use crate::error::Error;
    use crate::keyring;
    use rustfs_credentials::{Credentials, init_global_action_credentials};
    use serial_test::serial;
    use temp_env::with_vars;

    #[test]
    #[serial]
    fn test_load_all_clears_partitions_with_empty_prefix() {
        use crate::cache::Cache;
        use crate::store::{GroupInfo, MappedPolicy, Store, UserType};

        std::thread::Builder::new()
            .stack_size(8 * 1024 * 1024)
            .spawn(|| {
                let runtime = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .expect("build IAM reload test runtime");
                runtime.block_on(async {
                    let _credentials = test_cred();
                    let temp = tempfile::tempdir().expect("create IAM reload store directory");
                    let env = Box::pin(
                        rustfs_test_utils::TestECStoreEnv::builder()
                            .base_dir(temp.path())
                            .init_bucket_metadata(false)
                            .build(),
                    )
                    .await;
                    let store = ObjectStore::new(env.ecstore);
                    store
                        .save_iam_config("fixture", "config/iam/plugin-delegations/v1/fixture")
                        .await
                        .expect("seed unrelated partition");
                    let listed = store.list_all_iamconfig_items().await.expect("list IAM partitions");
                    assert!(!listed.contains_key("plugin-delegations/"));
                    store
                        .save_group_info("reload-group", GroupInfo::new(vec!["reload-user".to_string()]))
                        .await
                        .expect("seed group membership");
                    store
                        .save_mapped_policy("reload-user", UserType::Reg, false, MappedPolicy::new("readwrite"), None)
                        .await
                        .expect("seed user policy");
                    store
                        .save_mapped_policy("reload-group", UserType::Reg, true, MappedPolicy::new("readonly"), None)
                        .await
                        .expect("seed group policy");

                    let cache = Cache::default();
                    store.load_all(&cache).await.expect("load nonempty IAM partitions");
                    {
                        let snapshot = cache.snapshot();
                        assert!(snapshot.groups.contains_key("reload-group"));
                        assert_eq!(snapshot.user_policies["reload-user"].policies, "readwrite");
                        assert_eq!(snapshot.group_policies["reload-group"].policies, "readonly");
                        assert!(snapshot.user_group_memberships["reload-user"].contains("reload-group"));
                    }

                    // Mutate durable state without notifying this cache, as on
                    // a peer that missed the last mapping/group deletion.
                    store
                        .delete_mapped_policy("reload-user", UserType::Reg, false)
                        .await
                        .expect("remove last user mapping");
                    store
                        .delete_mapped_policy("reload-group", UserType::Reg, true)
                        .await
                        .expect("remove last group mapping");
                    store.delete_group_info("reload-group").await.expect("remove last group");
                    assert!(cache.snapshot().groups.contains_key("reload-group"));
                    // Simulate a missed peer revocation while STS publication
                    // and a separate user update overlap this full disk reload.
                    let stale = rustfs_policy::auth::UserIdentity {
                        version: 1,
                        ..Default::default()
                    };
                    cache.add_or_update_user("revoked-user", &stale, time::OffsetDateTime::now_utc());
                    let barrier = std::sync::Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
                    let loading = super::LOAD_ALL_COMMIT_BARRIER.scope(std::sync::Arc::clone(&barrier), store.load_all(&cache));
                    let concurrent = async {
                        barrier.0.notified().await;
                        cache.add_or_update_sts_account("new-session", &stale, time::OffsetDateTime::now_utc());
                        cache.add_or_update_user("new-service", &stale, time::OffsetDateTime::now_utc());
                        barrier.1.notify_one();
                    };
                    let (loaded, ()) = tokio::join!(loading, concurrent);
                    loaded.expect("reconcile revoked identities despite STS traffic");
                    let snapshot = cache.snapshot();
                    assert!(!snapshot.users.contains_key("revoked-user"));
                    assert!(snapshot.users.contains_key("new-service"));
                    assert!(snapshot.sts_accounts.contains_key("new-session"));
                    assert!(snapshot.groups.is_empty());
                    assert!(snapshot.user_policies.is_empty());
                    assert!(snapshot.group_policies.is_empty());
                    assert!(snapshot.user_group_memberships.is_empty());
                    assert!(!snapshot.policy_docs.is_empty(), "built-in policies must remain available");
                });
            })
            .expect("spawn IAM reload test thread")
            .join()
            .expect("IAM reload test should complete");
    }

    /// rustfs#4304 / startup contract rustfs#4056: the bulk snapshot load
    /// (`load_all`) must never depend on the node-counted namespace lock
    /// quorum, so its reads have to carry `no_lock = true` down to the
    /// storage layer.
    #[test]
    fn test_bootstrap_load_mode_bypasses_namespace_locks() {
        assert!(LoadMode::BootstrapNoLock.no_lock());
        assert!(LoadMode::BootstrapNoLock.read_opts().no_lock);
    }

    /// On-line single-object loads keep the locked read semantics.
    #[test]
    fn test_locked_load_mode_keeps_namespace_locks() {
        assert!(!LoadMode::Locked.no_lock());
        assert!(!LoadMode::Locked.read_opts().no_lock);
    }

    #[test]
    fn missing_user_identity_delete_maps_to_no_such_user() {
        let err = map_delete_user_identity_error("missing-sts", Error::ConfigNotFound);
        assert!(matches!(err, Error::NoSuchUser(name) if name == "missing-sts"));
    }

    #[tokio::test]
    #[serial]
    async fn ghsa_cxf5_identity_reads_require_a_single_record_name() {
        use crate::store::{Store, UserType};

        let (_temp, store) = plugin_delegation_store().await;
        for kind in [UserType::Reg, UserType::Svc, UserType::Sts] {
            for name in ["", ".", "..", "team/member", r"team\member", "team\0member"] {
                for mode in [LoadMode::Locked, LoadMode::BootstrapNoLock] {
                    assert!(matches!(
                        store.load_user_identity_with(name, kind, mode).await,
                        Err(Error::InvalidArgument)
                    ));
                }
                assert!(matches!(store.load_secret_key(name, kind).await, Err(Error::InvalidArgument)));
            }
        }

        let entry = plugin_delegation_identity();
        let name = &entry.credentials.access_key;
        store
            .save_iam_config(&entry, super::get_user_identity_path(name, UserType::Reg))
            .await
            .expect("seed valid identity");
        let loaded = store
            .load_user_identity(name, UserType::Reg)
            .await
            .expect("read valid identity");
        assert_eq!(loaded.credentials.access_key, *name);
        assert!(store.load_secret_key(name, UserType::Reg).await.is_ok());
    }

    #[tokio::test]
    #[serial]
    async fn ghsa_v9wq_policy_store_rejects_traversal_and_invalid_names() {
        use crate::store::Store;
        use rustfs_policy::policy::{Policy, PolicyDoc};

        let (_temp, store) = plugin_delegation_store().await;
        let sample_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("parse sample policy");
        let sample_doc = PolicyDoc::new(sample_policy);

        store
            .save_policy_doc("custom-target", sample_doc.clone())
            .await
            .expect("seed valid policy doc");

        for invalid in [
            "",
            ".",
            "..",
            "../policies/readwrite",
            "./readwrite",
            "readwrite/",
            "/readwrite",
            "policies/readwrite",
            "..\\policies\\readwrite",
            ".\\readwrite",
            "readwrite\\",
            "../policies/custom-target",
            "./custom-target",
            "custom-target/",
            "..\\policies\\custom-target",
            "policy\0name",
            "policy,name",
            "policy name",
            "policy\tname",
            "policy\nname",
            "policy\x7fname",
        ] {
            assert!(matches!(super::get_policy_doc_path(invalid), Err(Error::InvalidArgument)), "{invalid:?}");
            assert!(
                matches!(store.save_policy_doc(invalid, sample_doc.clone()).await, Err(Error::InvalidArgument)),
                "{invalid:?}"
            );
            assert!(
                matches!(store.delete_policy_doc(invalid).await, Err(Error::InvalidArgument)),
                "{invalid:?}"
            );
            for mode in [LoadMode::Locked, LoadMode::BootstrapNoLock] {
                assert!(
                    matches!(store.load_policy_with(invalid, mode).await, Err(Error::InvalidArgument)),
                    "{invalid:?} ({mode:?})"
                );
            }
        }

        let loaded = store.load_policy("custom-target").await.expect("seeded policy must survive");
        assert_eq!(
            serde_json::to_value(&loaded.policy).expect("loaded"),
            serde_json::to_value(&sample_doc.policy).expect("expected")
        );
    }

    #[tokio::test]
    #[serial]
    async fn restricted_user_upsert_checks_durable_status_before_replacing_credentials() {
        use crate::store::{Store, UserType};
        let _credentials = test_cred();
        let temp = tempfile::tempdir().expect("IAM fixture directory");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(temp.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        let store = ObjectStore::new(env.ecstore);
        let name = "status-fixture";
        let mut entry = super::UserIdentity::from(Credentials {
            access_key: name.into(),
            status: "off".into(),
            secret_key: "first-fixture".into(),
            ..Default::default()
        });
        assert!(
            !store
                .save_regular_user_preserving_status(name, &entry)
                .await
                .expect("create absent account")
        );
        let (original, revision) = store
            .regular_user_revision(name)
            .await
            .expect("read revision")
            .expect("created identity");
        assert!(store.save_regular_user_revision(name, &original, Some("*")).await.is_err());
        entry.credentials.status = "on".into();
        entry.credentials.secret_key = "second-fixture".into();
        assert!(matches!(
            store.save_regular_user_preserving_status(name, &entry).await,
            Err(Error::IAMActionNotAllowed)
        ));
        let persisted = store
            .load_user_identity(name, UserType::Reg)
            .await
            .expect("reload denied write");
        assert_eq!(persisted.credentials.status, "off");
        assert_eq!(persisted.credentials.secret_key, "first-fixture");
        entry.credentials.status = "off".into();
        assert!(
            store
                .save_regular_user_preserving_status(name, &entry)
                .await
                .expect("rotate while disabled")
        );
        assert!(
            store
                .save_regular_user_revision(name, &original, Some(&revision))
                .await
                .is_err(),
            "a stale writer cannot restore the old secret or its generation"
        );
        let persisted = store.load_user_identity(name, UserType::Reg).await.expect("reload rotation");
        assert!(persisted.sts_generation.is_some());
        assert_ne!(persisted.sts_generation, original.sts_generation);
        assert_eq!(persisted.credentials.status, "off");
        assert_eq!(persisted.credentials.secret_key, "second-fixture");
    }

    pub(super) async fn plugin_delegation_store() -> (tempfile::TempDir, ObjectStore) {
        let _credentials = test_cred();
        let temp = tempfile::tempdir().expect("delegation fixture directory");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(temp.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        (temp, ObjectStore::new(env.ecstore))
    }

    fn policy_fixture() -> rustfs_policy::policy::Policy {
        rustfs_policy::policy::Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:GetPolicy"}]}"#,
        )
        .unwrap()
    }

    #[tokio::test]
    #[serial]
    async fn policy_revision_rejects_v3_rewrites_existing_names_and_aba() {
        use crate::{
            manager::IamCache,
            sys::{IamSys, PolicyChange::*},
        };
        let (_temp, store) = plugin_delegation_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let id = "conditional-policy";
        assert!(matches!(
            iam.prepare_policy_change("readonly", Create(policy_fixture()), |_| true)
                .await,
            Err(Error::InvalidArgument)
        ));
        assert!(matches!(
            iam.prepare_policy_change(id, Update(policy_fixture()), |_| true).await,
            Err(Error::NoSuchPolicy)
        ));
        let create = iam
            .prepare_policy_change(id, Create(policy_fixture()), |_| panic!("no prior revision"))
            .await
            .unwrap();
        let mut changed = false;
        let first = create.commit_tracked(&mut changed).await.unwrap().unwrap();
        assert!(changed);
        assert_eq!(iam.policy_with_revision(id).await.unwrap().1, Some(first));
        assert!(iam.info_policy(id).await.is_ok());
        assert!(matches!(
            iam.prepare_policy_change(id, Create(policy_fixture()), |_| true).await,
            Err(Error::PolicyAlreadyExists)
        ));
        iam.set_policy(id, policy_fixture()).await.unwrap();
        let second = iam.policy_with_revision(id).await.unwrap().1.unwrap();
        assert_ne!(second, first);
        assert!(matches!(
            iam.prepare_policy_change(id, Update(policy_fixture()), |r| r == first).await,
            Err(Error::PolicyRevisionMismatch)
        ));
        let update = iam
            .prepare_policy_change(id, Update(policy_fixture()), |r| r == second)
            .await
            .unwrap();
        let third = update.commit().await.unwrap().unwrap();
        assert_ne!(third, second);
        let cold = IamSys::new(IamCache::new(store).await.unwrap());
        assert_eq!(cold.policy_with_revision(id).await.unwrap().1, Some(third));
        let delete = cold.prepare_policy_change(id, Delete, |r| r == third).await.unwrap();
        assert!(delete.commit().await.unwrap().is_none());
        assert!(matches!(cold.info_policy(id).await, Err(Error::NoSuchPolicy)));
        cold.set_policy(id, policy_fixture()).await.unwrap();
        assert!(matches!(
            cold.prepare_policy_change(id, Delete, |r| r == third).await,
            Err(Error::PolicyRevisionMismatch)
        ));
        assert_ne!(cold.policy_with_revision(id).await.unwrap().1, Some(third));
    }

    #[tokio::test]
    #[serial]
    async fn policy_revision_rechecks_all_persisted_bindings_and_fences_attachment() {
        use crate::{
            manager::IamCache,
            store::{MappedPolicy, Store, UserType},
            sys::{IamSys, PolicyChange::*},
        };
        use tokio::time::{Duration, timeout};
        let (_temp, store) = plugin_delegation_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let id = "policy-under-edit";
        iam.set_policy(id, policy_fixture()).await.unwrap();
        let revision = iam.policy_with_revision(id).await.unwrap().1.unwrap();
        for (kind, group) in [
            (UserType::Reg, false),
            (UserType::Reg, true),
            (UserType::Svc, false),
            (UserType::Sts, false),
        ] {
            // Deliberately bypass the cache; a cache-only check would miss these.
            store
                .save_mapped_policy("outside.json", kind, group, MappedPolicy::new(&format!("readonly,{id}")), None)
                .await
                .unwrap();
            assert!(matches!(
                iam.prepare_policy_change(id, Delete, |r| r == revision).await,
                Err(Error::PolicyInUse)
            ));
            assert_eq!(iam.policy_with_revision(id).await.unwrap().1, Some(revision));
            store.delete_mapped_policy("outside.json", kind, group).await.unwrap();
        }
        let edit = iam.prepare_policy_change(id, Delete, |r| r == revision).await.unwrap();
        let attach = iam.policy_db_set("late", UserType::Reg, false, id);
        let legacy = iam.set_policy(id, policy_fixture());
        let direct = store.save_policy_doc(id, rustfs_policy::policy::PolicyDoc::new(policy_fixture()));
        tokio::pin!(attach, legacy, direct);
        for pending in [&mut attach, &mut legacy] {
            assert!(timeout(Duration::from_millis(100), pending).await.is_err());
        }
        assert!(timeout(Duration::from_millis(100), &mut direct).await.is_err());
        timeout(Duration::from_secs(5), edit.commit())
            .await
            .expect("same object lock")
            .unwrap();
        assert!(matches!(timeout(Duration::from_secs(5), attach).await.unwrap(), Err(Error::NoSuchPolicy)));
        direct.await.unwrap();
        legacy.await.unwrap();
        assert_ne!(iam.policy_with_revision(id).await.unwrap().1, Some(revision));
    }

    #[tokio::test]
    #[serial]
    async fn policy_revision_rejects_dangling_and_unreadable_mappings_before_creation() {
        use crate::{
            manager::IamCache,
            store::{MappedPolicy, Store, UserType},
            sys::{IamSys, PolicyChange},
        };
        let (_temp, store) = plugin_delegation_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let id = "previously-deleted";
        store
            .save_mapped_policy("dangling", UserType::Reg, false, MappedPolicy::new(id), None)
            .await
            .unwrap();
        assert!(matches!(
            iam.prepare_policy_change(id, PolicyChange::Create(policy_fixture()), |_| false)
                .await,
            Err(Error::PolicyInUse)
        ));
        store
            .save_iam_config("not a mapping", super::get_mapped_policy_path("dangling", UserType::Reg, false))
            .await
            .unwrap();
        assert!(
            iam.prepare_policy_change(id, PolicyChange::Create(policy_fixture()), |_| false)
                .await
                .is_err()
        );
        assert!(matches!(iam.policy_with_revision(id).await, Err(Error::NoSuchPolicy)));
    }

    async fn initialized_user_store() -> (tempfile::TempDir, ObjectStore) {
        use crate::store::Store;

        let (temp, store) = plugin_delegation_store().await;
        store
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *super::IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format config before creating service accounts");
        (temp, store)
    }

    #[tokio::test]
    #[serial]
    async fn user_creation_has_one_winner_and_rejects_cold_or_derived_collisions() {
        use crate::{
            manager::IamCache,
            store::Store,
            sys::{IamSys, NewServiceAccountOpts},
        };
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        // This independent cache predates both durable identities.
        let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let id = "create-only";
        let create = |secret: &'static str| {
            let iam = &iam;
            async move { iam.prepare_user_creation(id, secret.to_owned()).await?.commit().await }
        };
        let (first, second) = tokio::join!(create("first-fixture"), create("second-fixture"));
        let (revision, winner) = match (first, second) {
            (Ok(revision), Err(Error::AccessKeyAlreadyExists)) => (revision, "first-fixture"),
            (Err(Error::AccessKeyAlreadyExists), Ok(revision)) => (revision, "second-fixture"),
            _ => panic!("expected one exclusive user creation"),
        };
        let identity = store.regular_user_revision(id).await.unwrap().unwrap().0;
        assert!(identity.sts_generation.is_some());
        assert!(identity.credentials.secret_key == winner);
        assert_eq!(iam.user_status_with_revision(id).await.unwrap().1, Some(revision));
        assert!(
            iam.get_user_info(id)
                .await
                .unwrap()
                .policy_name
                .is_none_or(|name| name.is_empty())
        );

        let child = "reserved-child";
        iam.new_service_account(
            id,
            None,
            NewServiceAccountOpts {
                access_key: child.into(),
                secret_key: "child-fixture".into(),
                ..Default::default()
            },
        )
        .await
        .unwrap();
        for name in [id, child, &"A".repeat(43)] {
            assert!(matches!(
                cold.prepare_user_creation(name, "never-used".into()).await,
                Err(Error::AccessKeyAlreadyExists)
            ));
        }
        assert!(store.regular_user_revision(child).await.unwrap().is_none());
        assert_eq!(cold.user_status_with_revision(id).await.unwrap().1, Some(revision));
        for invalid in ["", "ab", "has,comma", "has=equals", "path/component"] {
            assert!(cold.prepare_user_creation(invalid, "never-used".into()).await.is_err());
        }
        assert!(cold.prepare_user_creation("short-secret", "short".into()).await.is_err());
        assert!(matches!(
            cold.prepare_user_creation(&"x".repeat(251), "never-used".into()).await,
            Err(Error::InvalidArgument)
        ));
    }

    #[tokio::test]
    #[serial]
    async fn user_secret_rotation_fences_legacy_changes_and_preserves_status_assignments_and_children() {
        use crate::{
            manager::IamCache,
            store::{Store, UserType},
            sys::{IamSys, NewServiceAccountOpts, UserChange},
        };
        use rustfs_madmin::AccountStatus::Disabled;
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let id = "reset-only";
        let created = iam
            .prepare_user_creation(id, "old-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        iam.add_users_to_group("ops", vec![id.to_owned()]).await.unwrap();
        iam.policy_db_set(id, UserType::Reg, false, "readonly").await.unwrap();
        iam.new_service_account(id, None, NewServiceAccountOpts::default())
            .await
            .unwrap();
        iam.set_user_status(id, Disabled).await.unwrap();
        let (status, revision) = iam.user_status_with_revision(id).await.unwrap();
        assert_eq!(status, Disabled);
        let disabled = revision.unwrap();
        assert_ne!(created, disabled);
        let old = store.regular_user_revision(id).await.unwrap().unwrap().0;
        assert!(matches!(
            iam.reset_user_secret_if_revision(id, "never-used".into(), |r| r == created)
                .await,
            Err(Error::UserRevisionMismatch)
        ));
        assert_eq!(iam.user_status_with_revision(id).await.unwrap().1, Some(disabled));
        assert_eq!(
            iam.reset_user_secret_if_revision(id, "new-fixture".into(), |r| r == disabled)
                .await
                .unwrap(),
            Some(0)
        );
        let info = iam.get_user_info(id).await.unwrap();
        assert_eq!(info.status, Disabled);
        assert_eq!(info.member_of.unwrap(), ["ops"]);
        assert_eq!(info.policy_name.as_deref(), Some("readonly"));
        assert_eq!(iam.count_service_accounts(id).unwrap(), 1);
        let after = store.regular_user_revision(id).await.unwrap().unwrap().0;
        assert_ne!(old.sts_generation, after.sts_generation);
        assert!(after.credentials.secret_key == "new-fixture");
        let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let (status, revision) = cold.user_status_with_revision(id).await.unwrap();
        assert_eq!(status, Disabled);
        assert_ne!(revision, Some(disabled));
        assert!(matches!(
            cold.reset_user_secret_if_revision(id, "never-used".into(), |r| r == disabled)
                .await,
            Err(Error::UserRevisionMismatch)
        ));
        assert!(matches!(
            cold.prepare_user_change(id, UserChange::Delete, |r| r == disabled).await,
            Err(Error::UserRevisionMismatch)
        ));
    }

    #[tokio::test]
    #[serial]
    async fn reset_user_mfa_binds_both_generations_and_never_erases_a_later_enrollment() {
        use crate::{
            manager::IamCache,
            mfa::{
                MfaRecord, TotpSecret,
                store::{EnrollmentRevision, admin_enrollment_with_revision, record_path},
            },
            sys::{IamSys, UserChange},
        };
        let (_temp, store) = plugin_delegation_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let id = "reset-mfa";
        let api = store.api();
        let user = iam
            .prepare_user_creation(id, "test-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let absent = |owner, record| owner == user && record == EnrollmentRevision::Absent;
        iam.reset_user_mfa_if_revision(id, absent).await.unwrap();
        let now = time::OffsetDateTime::now_utc();
        let mut pending = MfaRecord::new(id, now);
        pending.begin_enrollment(&TotpSecret::generate(), now);
        let bytes = serde_json::to_vec(&pending).unwrap();
        let path = record_path(id);
        crate::save_iam_config(api.clone(), &path, bytes.clone()).await.unwrap();
        let (summary, first) = admin_enrollment_with_revision(api.clone(), id).await.unwrap();
        assert!(!summary.enabled);
        assert!(matches!(first, Some(EnrollmentRevision::Stored(_))));
        assert!(matches!(
            iam.reset_user_mfa_if_revision(id, absent).await,
            Err(Error::UserRevisionMismatch)
        ));
        // A legacy writer can replace a pending record without changing the
        // visible state or a single serialized byte.
        crate::save_iam_config(api.clone(), &path, bytes).await.unwrap();
        let (again, second) = admin_enrollment_with_revision(api.clone(), id).await.unwrap();
        assert_eq!(summary, again);
        assert_ne!(first, second);
        let same_record = |owner, record| owner == user && Some(record) == second;
        assert!(matches!(
            iam.reset_user_mfa_if_revision(id, |owner, record| owner == user && Some(record) == first)
                .await,
            Err(Error::UserRevisionMismatch)
        ));
        assert_eq!(admin_enrollment_with_revision(api.clone(), id).await.unwrap().1, second);
        let (one, two) = tokio::join!(
            iam.reset_user_mfa_if_revision(id, same_record),
            iam.reset_user_mfa_if_revision(id, same_record)
        );
        assert!(matches!(
            (one, two),
            (Ok(()), Err(Error::UserRevisionMismatch)) | (Err(Error::UserRevisionMismatch), Ok(()))
        ));
        assert!(matches!(
            admin_enrollment_with_revision(api.clone(), id).await.unwrap().1,
            Some(EnrollmentRevision::Absent)
        ));
        iam.prepare_user_change(id, UserChange::Delete, |revision| revision == user)
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let replacement = iam
            .prepare_user_creation(id, "test-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        assert_ne!(replacement, user);
        let cold = IamSys::new(IamCache::new(store).await.unwrap());
        assert!(matches!(
            cold.reset_user_mfa_if_revision(id, absent).await,
            Err(Error::UserRevisionMismatch)
        ));
        assert_eq!(cold.user_status_with_revision(id).await.unwrap().1, Some(replacement));
    }

    #[tokio::test]
    #[serial]
    async fn user_status_revision_preserves_children_assignments_and_sts_generation() {
        use crate::{
            manager::IamCache,
            store::{Store, UserType},
            sys::{IamSys, NewServiceAccountOpts, UserChange::*},
        };
        use rustfs_madmin::AccountStatus::{Disabled, Enabled};

        let (_temp, store) = initialized_user_store().await;
        let mut identity = plugin_delegation_identity();
        identity.sts_generation = Some([9; 16]);
        let id = identity.credentials.access_key.as_str();
        store.save_regular_user_revision(id, &identity, None).await.unwrap();
        let before = store.plugin_delegation_owner_revision(id).await.unwrap().0;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let first = iam.user_status_with_revision(id).await.unwrap().1.unwrap();
        iam.add_users_to_group("ops", vec![id.to_owned()]).await.unwrap();
        assert!(matches!(iam.prepare_user_change(id, Delete, |_| true).await, Err(Error::UserInUse)));
        iam.policy_db_set(id, UserType::Reg, false, "readonly").await.unwrap();
        iam.new_service_account(id, None, NewServiceAccountOpts::default())
            .await
            .unwrap();
        let edit = iam.prepare_user_change(id, Status(Disabled), |v| v == first).await.unwrap();
        let mut changed = false;
        let disabled = edit.commit_tracked(&mut changed).await.unwrap().unwrap();
        assert!(changed);
        assert_ne!(disabled, first);
        let info = iam.get_user_info(id).await.unwrap();
        assert_eq!(info.status, Disabled);
        assert_eq!(info.member_of.unwrap(), ["ops"]);
        assert_eq!(info.policy_name.as_deref(), Some("readonly"));
        assert_eq!(iam.count_service_accounts(id).unwrap(), 1);
        let persisted = store.regular_user_revision(id).await.unwrap().unwrap().0;
        assert_eq!(persisted.sts_generation, identity.sts_generation);
        assert_eq!(persisted.credentials.secret_key, identity.credentials.secret_key);
        assert!(matches!(
            iam.prepare_user_change(id, Status(Enabled), |v| v == first).await,
            Err(Error::UserRevisionMismatch)
        ));
        let no_op = iam
            .prepare_user_change(id, Status(Disabled), |v| v == disabled)
            .await
            .unwrap();
        assert_eq!(no_op.commit_tracked(&mut changed).await.unwrap(), Some(disabled));
        assert!(!changed);
        let edit = iam.prepare_user_change(id, Status(Enabled), |v| v == disabled).await.unwrap();
        let enabled = edit.commit().await.unwrap().unwrap();
        assert_ne!(enabled, disabled);
        assert_ne!(enabled, first);
        assert_ne!(before, store.plugin_delegation_owner_revision(id).await.unwrap().0);
        iam.remove_users_from_group("ops", vec![id.to_owned()]).await.unwrap();
        iam.policy_db_set(id, UserType::Reg, false, "").await.unwrap();
        let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        assert_eq!(cold.user_status_with_revision(id).await.unwrap(), (Enabled, Some(enabled)));
        assert!(matches!(cold.prepare_user_change(id, Delete, |_| true).await, Err(Error::UserInUse)));
    }

    #[tokio::test]
    #[serial]
    async fn user_deletion_serializes_legacy_group_add_and_rejects_recreated_identity() {
        use crate::{
            manager::IamCache,
            store::{Store, UserType},
            sys::{IamSys, UserChange::*},
        };
        use rustfs_madmin::AccountStatus::Disabled;
        use tokio::time::{Duration, timeout};

        let (_temp, store) = plugin_delegation_store().await;
        let identity = plugin_delegation_identity();
        let id = identity.credentials.access_key.as_str();
        store.save_regular_user_revision(id, &identity, None).await.unwrap();
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let first = iam.user_status_with_revision(id).await.unwrap().1.unwrap();
        iam.policy_db_set(id, UserType::Reg, false, "readonly").await.unwrap();
        assert!(matches!(iam.prepare_user_change(id, Delete, |_| true).await, Err(Error::UserInUse)));
        iam.policy_db_set(id, UserType::Reg, false, "").await.unwrap();
        iam.set_user_status(id, Disabled).await.unwrap();
        assert!(matches!(
            iam.prepare_user_change(id, Delete, |v| v == first).await,
            Err(Error::UserRevisionMismatch)
        ));
        let second = iam.user_status_with_revision(id).await.unwrap().1.unwrap();
        let edit = iam.prepare_user_change(id, Delete, |v| v == second).await.unwrap();

        // A legacy addition used to validate only the cache before writing
        // the group, so it could publish the membership after deletion.
        let mut add = iam.add_users_to_group("concurrent", vec![id.to_owned(), id.to_owned()]);
        assert!(futures::poll!(&mut add).is_pending());
        assert_eq!(edit.commit().await.unwrap(), None);
        assert!(matches!(timeout(Duration::from_secs(5), add).await.unwrap(), Err(Error::NoSuchUser(_))));
        assert!(iam.get_user_info(id).await.is_err());
        assert!(store.regular_user_revision(id).await.unwrap().is_none());
        assert!(store.group_record("concurrent").await.is_err());

        store.save_regular_user_revision(id, &identity, None).await.unwrap();
        let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let third = cold.user_status_with_revision(id).await.unwrap().1.unwrap();
        assert_ne!(third, first);
        assert_ne!(third, second);
        for action in [Delete, Status(Disabled)] {
            assert!(matches!(
                cold.prepare_user_change(id, action, |v| v == first || v == second).await,
                Err(Error::UserRevisionMismatch)
            ));
        }
        assert!(cold.get_user_info(id).await.unwrap().policy_name.is_none());
    }

    #[tokio::test]
    #[serial]
    async fn binding_revision_keeps_empty_assignment_generations_across_legacy_writes_and_reload() {
        use crate::{
            manager::IamCache,
            store::{Store, UserType},
            sys::{BindingChange::*, IamSys},
        };

        let (_temp, store) = plugin_delegation_store().await;
        let mut identity = plugin_delegation_identity();
        let id = "binding.json";
        identity.credentials.access_key = id.to_owned();
        store.save_regular_user_revision(id, &identity, None).await.unwrap();
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        iam.create_group(id, vec![]).await.unwrap();
        // Not older than the assignment that it replaces, or the write would be ignored.
        let fixed = time::OffsetDateTime::now_utc() + time::Duration::days(1);
        for group in [false, true] {
            let empty = iam.policy_binding_record(id, group).await.unwrap();
            assert!(empty.mapping_revision.is_none() && empty.policies.is_empty());
            let target = iam.lock_binding_target(id, group).await.unwrap();
            let edit = target
                .prepare(Attach, &["readonly".into()], |row| {
                    row.principal_revision == empty.principal_revision && row.mapping_revision.is_none()
                })
                .await
                .unwrap();
            let mut changed = false;
            let attached = edit.commit_tracked(&mut changed).await.unwrap();
            assert!(changed);
            assert_eq!(attached.policies, ["readonly"]);
            let replay = iam
                .lock_binding_target(id, group)
                .await
                .unwrap()
                .prepare(Attach, &["readonly".into()], |_| true)
                .await
                .unwrap()
                .commit_tracked(&mut changed)
                .await
                .unwrap();
            assert!(!changed);
            assert_eq!(replay.mapping_revision, attached.mapping_revision);
            iam.policy_db_set_at(id, UserType::Reg, group, "readonly", fixed)
                .await
                .unwrap();
            let first = iam.policy_binding_record(id, group).await.unwrap();
            iam.policy_db_set_at(id, UserType::Reg, group, "readonly", fixed)
                .await
                .unwrap();
            let second = iam.policy_binding_record(id, group).await.unwrap();
            assert_ne!(first.mapping_revision, second.mapping_revision);
            let target = iam.lock_binding_target(id, group).await.unwrap();
            assert!(matches!(
                target
                    .prepare(Detach, &["readonly".into()], |r| r.mapping_revision == first.mapping_revision)
                    .await,
                Err(Error::PolicyRevisionMismatch)
            ));
            let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
            assert_eq!(
                cold.get_mapped_policy_record(id, UserType::Reg, group)
                    .await
                    .unwrap()
                    .policies,
                "readonly"
            );
            assert!(cold.get_mapped_policy_record("binding", UserType::Reg, group).await.is_none());

            iam.policy_db_set(id, UserType::Reg, group, "").await.unwrap();
            let cleared = iam.policy_binding_record(id, group).await.unwrap();
            assert!(cleared.policies.is_empty() && cleared.mapping_revision.is_some());
            assert_ne!(cleared.mapping_revision, second.mapping_revision);
            let target = iam.lock_binding_target(id, group).await.unwrap();
            assert!(matches!(
                target
                    .prepare(Attach, &["readonly".into()], |r| r.mapping_revision == empty.mapping_revision)
                    .await,
                Err(Error::PolicyRevisionMismatch)
            ));
            let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
            assert!(cold.get_mapped_policy_record(id, UserType::Reg, group).await.is_none());
            assert_eq!(
                cold.policy_binding_record(id, group).await.unwrap().mapping_revision,
                cleared.mapping_revision
            );
            let mut all = std::collections::HashMap::new();
            store.load_mapped_policies(UserType::Reg, group, &mut all).await.unwrap();
            assert!(!all.contains_key(id));
        }
    }

    #[test]
    #[serial]
    fn binding_revision_excludes_recreated_identities_and_external_mappings() {
        rustfs_test_utils::run_cascade_test(check_binding_revisions_after_recreation);
    }

    async fn check_binding_revisions_after_recreation() {
        use crate::{
            manager::IamCache,
            store::{Store, UserType},
            sys::{BindingChange::*, IamSys},
        };

        let (_temp, store) = plugin_delegation_store().await;
        let identity = plugin_delegation_identity();
        let id = &identity.credentials.access_key;
        store.save_regular_user_revision(id, &identity, None).await.unwrap();
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        iam.create_group(id, vec![]).await.unwrap();
        iam.policy_db_set(id, UserType::Sts, false, "writeonly").await.unwrap();
        iam.policy_db_set("external", UserType::Sts, false, "readonly").await.unwrap();
        let external = iam.lock_binding_target("external", false).await.unwrap();
        assert!(matches!(
            external.prepare(Attach, &["readwrite".into()], |_| true).await,
            Err(Error::NoSuchUser(_))
        ));
        for group in [false, true] {
            let old = iam.policy_binding_record(id, group).await.unwrap();
            assert!(old.policies.is_empty());
            if group {
                iam.remove_users_from_group(id, vec![]).await.unwrap();
                iam.create_group(id, vec![]).await.unwrap();
            } else {
                iam.delete_user(id, false).await.unwrap();
                store.save_regular_user_revision(id, &identity, None).await.unwrap();
            }
            let target = iam.lock_binding_target(id, group).await.unwrap();
            assert!(matches!(
                target
                    .prepare(Attach, &["readonly".into()], |r| r.principal_revision == old.principal_revision)
                    .await,
                Err(Error::PolicyRevisionMismatch)
            ));
            assert!(iam.policy_binding_record(id, group).await.unwrap().policies.is_empty());
        }
        assert_eq!(
            iam.get_mapped_policy_record("external", UserType::Sts, false)
                .await
                .unwrap()
                .policies,
            "readonly"
        );
    }

    #[tokio::test]
    #[serial]
    async fn binding_revision_serializes_legacy_changes_and_never_applies_a_partial_set() {
        use crate::{
            manager::IamCache,
            store::{MappedPolicy, Store, UserType},
            sys::{BindingChange::*, IamSys, PolicyChange},
        };
        use tokio::time::{Duration, timeout};

        let (_temp, store) = plugin_delegation_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let group = "binding-race";
        iam.create_group(group, vec![]).await.unwrap();
        iam.set_group_status(group, false).await.unwrap();
        iam.set_policy("custom", policy_fixture()).await.unwrap();
        for invalid in [
            vec![],
            vec!["readonly".into(), "missing".into()],
            vec!["readonly".into(); 2],
            vec!["bad,name".into()],
        ] {
            let target = iam.lock_binding_target(group, true).await.unwrap();
            assert!(target.prepare(Attach, &invalid, |_| true).await.is_err());
            assert!(
                iam.policy_binding_record(group, true)
                    .await
                    .unwrap()
                    .mapping_revision
                    .is_none()
            );
        }
        let target = iam.lock_binding_target(group, true).await.unwrap();
        let edit = target
            .prepare(Attach, &["readonly".into(), "custom".into()], |_| true)
            .await
            .unwrap();
        {
            let direct = store.save_mapped_policy(group, UserType::Reg, true, MappedPolicy::new("writeonly"), None);
            let v3 = iam.policy_db_set(group, UserType::Reg, true, "writeonly");
            let legacy_delta = iam.lock_binding_target(group, true);
            let remove = iam.remove_users_from_group(group, vec![]);
            let document = iam.prepare_policy_change("custom", PolicyChange::Delete, |_| true);
            tokio::pin!(direct, v3, legacy_delta, remove, document);
            let budget = Duration::from_millis(60);
            assert!(timeout(budget, &mut legacy_delta).await.is_err());
            assert!(timeout(budget, &mut direct).await.is_err());
            assert!(timeout(budget, &mut v3).await.is_err());
            assert!(timeout(budget, &mut remove).await.is_err());
            assert!(timeout(budget, &mut document).await.is_err());
            let committed = timeout(Duration::from_secs(5), edit.commit()).await.unwrap().unwrap();
            assert_eq!(committed.policies, ["custom", "readonly"]);
            // Cancel the parked contenders before reading the same objects.
        }
        let cached = iam.get_mapped_policy_record(group, UserType::Reg, true).await.unwrap();
        assert_eq!(cached.policies, "custom,readonly");
        assert_eq!(iam.get_group_description(group).await.unwrap().status, "disabled");
    }

    #[tokio::test]
    #[serial]
    async fn create_group_rejects_a_concurrent_direct_object_write() {
        use crate::store::{GroupInfo, Store};

        let (_temp, store) = plugin_delegation_store().await;
        let group = "direct-write";
        let (edit, initial) = store.begin_group_edit(group).await.expect("start creation");
        assert!(initial.is_none());
        store
            .save_group_info(group, GroupInfo::new(vec!["winner".into()]))
            .await
            .expect("write outside the transaction");
        assert!(matches!(
            edit.save(&GroupInfo::new(vec!["loser".into()])).await,
            Err(Error::GroupAlreadyExists)
        ));
        drop(edit);
        let (_, stored) = store.begin_group_edit(group).await.expect("read winning record");
        assert_eq!(stored.expect("group still present").members, ["winner"]);
    }

    #[tokio::test]
    #[serial]
    async fn group_revision_pins_members_and_status_across_legacy_changes_and_recreation() {
        use crate::store::{GroupChange::*, MappedPolicy, Store, UserType};
        use crate::{manager::IamCache, sys::IamSys};

        let (_temp, store) = plugin_delegation_store().await;
        let user = plugin_delegation_identity();
        let member = user.credentials.access_key.clone();
        store.save_regular_user_revision(&member, &user, None).await.unwrap();
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let group = "revision";
        assert!(matches!(
            iam.update_group_if_revision(group, |_| true, SetEnabled(false)).await,
            Err(Error::NoSuchGroup(_))
        ));
        iam.create_group(group, vec![]).await.unwrap();
        let (_, before) = iam.get_group_description_with_revision(group).await.unwrap();
        let original = before.unwrap();
        store
            .save_mapped_policy(group, UserType::Reg, true, MappedPolicy::new("readonly"), None)
            .await
            .unwrap();
        let (desc, revision) = iam.get_group_description_with_revision(group).await.unwrap();
        assert_eq!(desc.policy, "readonly");
        assert_eq!(revision, Some(original));

        let peer = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        peer.set_group_status(group, false).await.unwrap();
        let (desc, revision) = iam.get_group_description_with_revision(group).await.unwrap();
        assert_eq!(desc.status, "disabled");
        assert_ne!(revision, Some(original));
        assert!(matches!(
            iam.update_group_if_revision(group, |r| r == original, SetEnabled(true)).await,
            Err(Error::GroupRevisionMismatch)
        ));
        let disabled = revision.unwrap();
        for invalid in [
            AddMembers(vec![]),
            RemoveMembers(vec![]),
            AddMembers(vec![member.clone(), "../invalid".into()]),
            AddMembers(vec![member.clone(), "missing".into()]),
        ] {
            assert!(iam.update_group_if_revision(group, |r| r == disabled, invalid).await.is_err());
        }
        assert_eq!(store.group_record(group).await.unwrap().revision, Some(disabled));
        assert!(iam.user_group_memberships(&member).is_empty());
        let added = iam
            .update_group_if_revision(group, |r| r == disabled, AddMembers(vec![member.clone(); 2]))
            .await
            .unwrap();
        assert_eq!(added.members, std::slice::from_ref(&member));
        assert_eq!(added.status, "disabled");
        assert_eq!(iam.user_group_memberships(&member), [group]);
        let bound = store.group_record(group).await.unwrap().revision.unwrap();
        for invalid in ["../invalid", "missing"] {
            let remove = RemoveMembers(vec![member.clone(), invalid.into()]);
            assert!(iam.update_group_if_revision(group, |r| r == bound, remove).await.is_err());
        }
        assert_eq!(iam.user_group_memberships(&member), [group]);
        assert_eq!(store.group_record(group).await.unwrap().revision, Some(bound));
        let empty = iam
            .update_group_if_revision(group, |r| r == bound, RemoveMembers(vec![member.clone(); 2]))
            .await
            .unwrap();
        assert!(empty.members.is_empty());
        assert_eq!(empty.status, "disabled");
        assert!(iam.user_group_memberships(&member).is_empty());
        let revision = store.group_record(group).await.unwrap().revision.unwrap();
        assert_ne!(revision, disabled);
        let restored = iam
            .update_group_if_revision(group, |r| r == revision, SetEnabled(true))
            .await
            .unwrap();
        assert_eq!(restored.status, "enabled");

        let prior = store.group_record(group).await.unwrap().revision.unwrap();
        peer.remove_users_from_group(group, vec![]).await.unwrap();
        assert!(matches!(iam.get_group_description_with_revision(group).await, Err(Error::NoSuchGroup(_))));
        // Recreate with the identical timestamp and contents to expose content-ETag ABA.
        store.save_group_info(group, restored).await.unwrap();
        assert!(matches!(
            iam.update_group_if_revision(group, |r| r == prior, SetEnabled(false)).await,
            Err(Error::GroupRevisionMismatch)
        ));
        assert_eq!(store.group_record(group).await.unwrap().group.status, "enabled");
    }

    #[tokio::test]
    #[serial]
    async fn modify_group_members_locks_both_directions_and_keeps_an_empty_disabled_group() {
        use crate::store::{GroupChange::ModifyMembers, Store};
        use crate::{manager::IamCache, sys::IamSys};

        let (_temp, store) = plugin_delegation_store().await;
        let users: Vec<_> = (0..100).map(|i| format!("delta-{i:02}")).collect();
        let mut user = plugin_delegation_identity();
        for name in &users {
            user.credentials.access_key.clone_from(name);
            store
                .save_regular_user_revision(name, &user, None)
                .await
                .expect("save regular user");
        }
        let cache = IamCache::new(store.clone()).await.expect("create group cache");
        let removed = cache.cache.parent_mutation_lock(&users[0]);
        let added = cache.cache.parent_mutation_lock(&users[99]);
        let iam = IamSys::new(cache);
        let group = "delta-limit";
        iam.create_group(group, users[..99].to_vec()).await.expect("seed group");
        iam.set_group_status(group, false).await.expect("disable group");
        let before = store.group_record(group).await.expect("read disabled group").revision;
        let changed = iam
            .update_group_if_revision(
                group,
                |revision| {
                    assert!(removed.try_lock().is_err());
                    assert!(added.try_lock().is_err());
                    Some(revision) == before
                },
                ModifyMembers {
                    add: users[99..].to_vec(),
                    remove: users[..99].to_vec(),
                },
            )
            .await
            .expect("100 member changes share one revision");
        assert_eq!(changed.members, users[99..]);
        assert_eq!(changed.status, "disabled");
        let after = store.group_record(group).await.expect("read committed delta");
        assert_ne!(after.revision, before);
        assert_eq!(after.group.members, changed.members);
        assert_eq!(after.group.status, "disabled");
        assert_eq!(iam.get_group_info(group).await.expect("cached delta").members, changed.members);
        assert!(users[..99].iter().all(|name| iam.user_group_memberships(name).is_empty()));
        assert_eq!(iam.user_group_memberships(&users[99]), [group]);

        let remove_last = || ModifyMembers {
            add: vec![],
            remove: users[99..].to_vec(),
        };
        assert!(matches!(
            iam.update_group_if_revision(group, |r| Some(r) == before, remove_last())
                .await,
            Err(Error::GroupRevisionMismatch)
        ));
        assert_eq!(store.group_record(group).await.expect("stale edit rejected").revision, after.revision);
        assert_eq!(iam.user_group_memberships(&users[99]), [group]);
        iam.update_group_if_revision(group, |r| Some(r) == after.revision, remove_last())
            .await
            .expect("one-member delta");
        let empty = store.group_record(group).await.expect("group survives last removal");
        assert!(empty.group.members.is_empty());
        assert_eq!(empty.group.status, "disabled");
        assert!(iam.user_group_memberships(&users[99]).is_empty());

        let add_one = |user: &String| ModifyMembers {
            add: vec![user.clone()],
            remove: vec![],
        };
        let (left, right) = tokio::join!(
            iam.update_group_if_revision(group, |r| Some(r) == empty.revision, add_one(&users[0])),
            iam.update_group_if_revision(group, |r| Some(r) == empty.revision, add_one(&users[1])),
        );
        let (winner, loser) = match (left, right) {
            (Ok(_), Err(Error::GroupRevisionMismatch)) => (&users[0], &users[1]),
            (Err(Error::GroupRevisionMismatch), Ok(_)) => (&users[1], &users[0]),
            _ => panic!("only one delta may consume the same group revision"),
        };
        let stored = store.group_record(group).await.expect("read winning edit");
        assert_eq!(stored.group.members, std::slice::from_ref(winner));
        assert_eq!(stored.group.status, "disabled");
        assert_eq!(iam.user_group_memberships(winner), [group]);
        assert!(iam.user_group_memberships(loser).is_empty());
    }

    #[tokio::test]
    #[serial]
    async fn modify_group_members_rejects_invalid_deltas_without_publishing_either_half() {
        use crate::store::{GroupChange::ModifyMembers, Store};
        use crate::{manager::IamCache, sys::IamSys};

        let (_temp, store) = plugin_delegation_store().await;
        let (old, new) = ("delta-old".to_owned(), "delta-new".to_owned());
        let mut user = plugin_delegation_identity();
        for name in [&old, &new] {
            user.credentials.access_key.clone_from(name);
            store
                .save_regular_user_revision(name, &user, None)
                .await
                .expect("seed regular user");
        }
        user.credentials.access_key = "derived".into();
        user.credentials.parent_user.clone_from(&old);
        store
            .save_regular_user_revision("derived", &user, None)
            .await
            .expect("seed derived identity");
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create group cache"));
        let group = "delta-failures";
        iam.create_group(group, vec![old.clone()]).await.expect("seed group");
        let revision = store.group_record(group).await.expect("read group").revision;
        for (add, remove) in [
            (vec![], vec![]),
            (vec![new.clone(); 2], vec![]),
            (vec![], vec![old.clone(); 2]),
            (vec![new.clone()], vec![new.clone()]),
            ((0..100).map(|i| format!("user-{i}")).collect(), vec![old.clone()]),
        ] {
            assert!(matches!(
                iam.update_group_if_revision(
                    group,
                    |_| panic!("invalid delta reached revision check"),
                    ModifyMembers { add, remove }
                )
                .await,
                Err(Error::InvalidArgument)
            ));
        }
        for invalid in ["missing", "../invalid", "derived"] {
            for (add, remove) in [
                (vec![new.clone(), invalid.into()], vec![old.clone()]),
                (vec![new.clone()], vec![old.clone(), invalid.into()]),
            ] {
                assert!(matches!(
                    iam.update_group_if_revision(group, |r| Some(r) == revision, ModifyMembers { add, remove })
                        .await,
                    Err(Error::NoSuchUser(_) | Error::InvalidArgument | Error::IAMActionNotAllowed)
                ));
            }
        }
        let stored = store.group_record(group).await.expect("group still present");
        assert_eq!(stored.revision, revision);
        assert_eq!(stored.group.members, std::slice::from_ref(&old));
        assert_eq!(iam.get_group_info(group).await.expect("unchanged cache").members, stored.group.members);
        assert_eq!(iam.user_group_memberships(&old), [group]);
        assert!(iam.user_group_memberships(&new).is_empty());
    }

    #[tokio::test]
    #[serial]
    async fn delete_group_if_revision_checks_disk_members_and_recreation_before_removing_mappings() {
        use crate::store::{Store, UserType};
        use crate::{manager::IamCache, sys::IamSys};

        let (_temp, store) = plugin_delegation_store().await;
        let user = plugin_delegation_identity();
        let member = user.credentials.access_key.clone();
        store
            .save_regular_user_revision(&member, &user, None)
            .await
            .expect("seed member");
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("initial cache"));
        let group = "delete-revision";
        assert!(matches!(iam.prepare_group_deletion(group, |_| true).await, Err(Error::NoSuchGroup(_))));
        iam.create_group(group, vec![]).await.expect("create empty group");
        iam.policy_db_set(group, UserType::Reg, true, "readonly")
            .await
            .expect("attach policy");
        let initial = store
            .group_record(group)
            .await
            .expect("group record")
            .revision
            .expect("group revision");

        // A different cache performs the legacy update. Neither an old empty
        // cache nor a current token for a nonempty record can delete it.
        let peer = IamSys::new(IamCache::new(store.clone()).await.expect("peer cache"));
        peer.add_users_to_group(group, vec![member.clone()])
            .await
            .expect("legacy member addition");
        let updated = store.group_record(group).await.expect("updated group");
        assert_ne!(updated.revision, Some(initial));
        assert!(matches!(
            iam.prepare_group_deletion(group, |r| r == initial).await,
            Err(Error::GroupRevisionMismatch)
        ));
        assert!(matches!(
            iam.prepare_group_deletion(group, |r| Some(r) == updated.revision).await,
            Err(Error::GroupNotEmpty)
        ));
        let (unchanged, revision) = iam.get_group_description_with_revision(group).await.expect("group unchanged");
        assert_eq!(unchanged.members, std::slice::from_ref(&member));
        assert_eq!(unchanged.policy, "readonly");
        assert_eq!(revision, updated.revision);

        peer.remove_users_from_group(group, vec![member])
            .await
            .expect("empty without deleting");
        let empty = store
            .group_record(group)
            .await
            .expect("empty group")
            .revision
            .expect("empty revision");
        let prepared = iam
            .prepare_group_deletion(group, |r| r == empty)
            .await
            .expect("prepare removal");
        drop(prepared);
        assert_eq!(store.group_record(group).await.expect("abandoned preflight").revision, Some(empty));
        iam.prepare_group_deletion(group, |r| r == empty)
            .await
            .expect("match generation")
            .commit()
            .await
            .expect("remove empty group");
        assert!(matches!(store.group_record(group).await, Err(Error::NoSuchGroup(_))));
        assert!(iam.get_group_info(group).await.is_none());
        assert!(iam.get_mapped_policy_record(group, UserType::Reg, true).await.is_none());
        let cold = IamSys::new(IamCache::new(store.clone()).await.expect("reload group and policy records"));
        assert!(cold.get_group_info(group).await.is_none());
        assert!(cold.get_mapped_policy_record(group, UserType::Reg, true).await.is_none());
        cold.create_group(group, vec![]).await.expect("create successor");
        assert!(matches!(
            iam.prepare_group_deletion(group, |r| r == empty).await,
            Err(Error::GroupRevisionMismatch)
        ));
        let (recreated, revision) = cold
            .get_group_description_with_revision(group)
            .await
            .expect("successor exists");
        assert!(recreated.policy.is_empty() && recreated.members.is_empty());
        assert_ne!(revision, Some(empty));
    }

    #[tokio::test]
    #[serial]
    async fn delete_group_if_revision_holds_legacy_and_direct_writers_until_commit() {
        use crate::store::{GroupInfo, Store};
        use crate::{manager::IamCache, sys::IamSys};
        use tokio::time::{Duration, timeout};

        let (_temp, store) = plugin_delegation_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("initial cache"));
        let group = "pinned-delete";
        iam.create_group(group, vec![]).await.expect("create group");
        let revision = store.group_record(group).await.expect("group record").revision;
        let removal = iam
            .prepare_group_deletion(group, |r| Some(r) == revision)
            .await
            .expect("pin group");
        let legacy = iam.set_group_status(group, false);
        let rewrite = store.save_group_info(group, GroupInfo::new(vec![]));
        tokio::pin!(legacy, rewrite);
        assert!(timeout(Duration::from_millis(100), &mut legacy).await.is_err());
        assert!(timeout(Duration::from_millis(100), &mut rewrite).await.is_err());
        // Neither writer is being polled here. The deletion must reuse its
        // own lock instead of waiting for another writer on the same object.
        timeout(Duration::from_secs(5), removal.commit())
            .await
            .expect("no recursive object locking")
            .expect("commit deletion");
        assert!(iam.get_group_info(group).await.is_none());
        timeout(Duration::from_secs(5), rewrite)
            .await
            .expect("release direct writer")
            .expect("direct replacement");
        timeout(Duration::from_secs(5), legacy)
            .await
            .expect("release legacy writer")
            .expect("update replacement");
        let current = store.group_record(group).await.expect("replacement exists");
        assert_ne!(current.revision, revision);
        assert_eq!(current.group.status, "disabled");
        assert!(matches!(
            iam.prepare_group_deletion(group, |r| Some(r) == revision).await,
            Err(Error::GroupRevisionMismatch)
        ));
    }

    #[tokio::test]
    #[serial]
    async fn group_revision_serializes_with_legacy_writes_and_direct_rewrites() {
        use crate::store::{GroupChange, GroupInfo, Store};
        use crate::{manager::IamCache, sys::IamSys};
        use tokio::time::{Duration, timeout};

        let (_temp, store) = plugin_delegation_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let group = "locked-revision";
        let created = iam.create_group(group, vec![]).await.unwrap();
        let (edit, record) = store.begin_group_update(group).await.unwrap();
        let original = record.revision.unwrap();
        let legacy = iam.set_group_status(group, false);
        let rewrite = store.save_group_info(group, created);
        tokio::pin!(legacy, rewrite);
        // A direct rewrite bypasses .txn. Both writers must wait for the guarded commit.
        assert!(timeout(Duration::from_millis(100), &mut legacy).await.is_err());
        assert!(timeout(Duration::from_millis(100), &mut rewrite).await.is_err());
        edit.save(&GroupInfo::new(vec![])).await.unwrap();
        drop(edit);
        timeout(Duration::from_secs(5), rewrite).await.unwrap().unwrap();
        timeout(Duration::from_secs(5), legacy).await.unwrap().unwrap();
        let latest = store.group_record(group).await.unwrap();
        assert_eq!(latest.group.status, "disabled");
        assert_ne!(latest.revision, Some(original));
        assert!(matches!(
            iam.update_group_if_revision(group, |r| r == original, GroupChange::SetEnabled(true))
                .await,
            Err(Error::GroupRevisionMismatch)
        ));
        let revision = latest.revision.unwrap();
        let (first, second) = tokio::join!(
            iam.update_group_if_revision(group, |r| r == revision, GroupChange::SetEnabled(true)),
            iam.update_group_if_revision(group, |r| r == revision, GroupChange::SetEnabled(true)),
        );
        assert!(matches!(
            (first, second),
            (Ok(_), Err(Error::GroupRevisionMismatch)) | (Err(Error::GroupRevisionMismatch), Ok(_))
        ));
        assert_eq!(store.group_record(group).await.unwrap().group.status, "enabled");
    }

    fn plugin_delegation_identity() -> super::UserIdentity {
        let mut identity = super::UserIdentity::from(Credentials {
            access_key: "delegation-owner".into(),
            secret_key: "original-fixture-secret".into(),
            status: "on".into(),
            ..Default::default()
        });
        identity.update_at = Some(time::OffsetDateTime::UNIX_EPOCH);
        identity
    }

    fn plugin_delegation_restrictions() -> crate::delegation::Restrictions {
        crate::delegation::Restrictions {
            version: None,
            output_bucket: None,
            deployment: "fixture-runner".into(),
            bucket: "fixture-bucket".into(),
            input_prefix: "inputs/".into(),
            output_prefix: "outputs/".into(),
            expires_at_unix_seconds: 200,
        }
    }

    async fn register_plugin_delegation(
        store: &ObjectStore,
        credentials: &Credentials,
    ) -> std::result::Result<crate::delegation::Delegation, crate::delegation::DelegationError> {
        let owner = crate::delegation::prepare_owner(store, &credentials.access_key, &credentials.secret_key).await?;
        crate::delegation::create(store, owner, plugin_delegation_restrictions(), 100).await
    }

    #[tokio::test]
    #[serial]
    async fn plugin_delegation_owner_changes_reject_stale_peer_cache() {
        use crate::{delegation, manager::IamCache, store::Store, store::UserType, sys::IamSys};
        temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], async {
            let (_temp, store) = plugin_delegation_store().await;
            let identity = plugin_delegation_identity();
            let name = &identity.credentials.access_key;
            store
                .save_user_identity(name, UserType::Reg, identity.clone(), None)
                .await
                .expect("persist original owner");
            let local = IamCache::new(store.clone()).await.expect("local IAM cache");
            let peer_cache = IamCache::new(store.clone()).await.expect("peer IAM cache");
            let peer = IamSys::new(peer_cache.clone());
            let owner = peer
                .prepare_plugin_delegation_owner(name, &identity.credentials.secret_key)
                .await
                .expect("authenticate registration request");
            let record = peer
                .create_plugin_delegation(owner, plugin_delegation_restrictions(), 100)
                .await
                .expect("register an ordinary owner's delegation");
            assert!(peer.read_active_plugin_delegation_for_broker(&record.id, 101).await.is_ok());
            assert!(peer.read_active_plugin_delegation(name, &record.id, 101).await.is_ok());

            local
                .update_user_secret_key(name, "replacement-fixture-secret")
                .await
                .expect("reset owner secret on another node");
            assert_eq!(
                peer.get_user(name).await.expect("stale peer owner").credentials.secret_key,
                identity.credentials.secret_key,
                "no notification or local sweep refreshed the peer"
            );
            assert!(matches!(
                peer.read_active_plugin_delegation_for_broker(&record.id, 101).await,
                Err(delegation::DelegationError::Revoked)
            ));
            assert!(peer.read_active_plugin_delegation(name, &record.id, 101).await.is_err());
            assert!(peer.read_owned_plugin_delegation(name, &record.id).await.is_err());
            local
                .update_user_secret_key(name, &identity.credentials.secret_key)
                .await
                .expect("restore old secret");
            assert!(peer.read_active_plugin_delegation_for_broker(&record.id, 101).await.is_err());

            let before_delete = register_plugin_delegation(&store, &identity.credentials)
                .await
                .expect("new delegation after rotation");
            local.delete_user(name, UserType::Reg).await.expect("remove owner");
            assert!(peer.get_user(name).await.is_some(), "peer still has the deleted owner");
            assert!(
                peer.read_active_plugin_delegation_for_broker(&before_delete.id, 101)
                    .await
                    .is_err()
            );
            store
                .save_user_identity(name, UserType::Reg, identity.clone(), None)
                .await
                .expect("recreate the exact same name, secret and timestamp");
            assert!(
                peer.read_active_plugin_delegation_for_broker(&before_delete.id, 101)
                    .await
                    .is_err()
            );
            assert!(peer.read_owned_plugin_delegation(name, &before_delete.id).await.is_err());
            let replacement = register_plugin_delegation(&store, &identity.credentials)
                .await
                .expect("replacement owner can explicitly register a new delegation");
            assert!(
                peer.read_active_plugin_delegation_for_broker(&replacement.id, 101)
                    .await
                    .is_ok()
            );
            assert!(
                !store
                    .save_regular_user_preserving_status(name, &identity)
                    .await
                    .expect("same-secret conditional identity update")
            );
            assert!(
                peer.read_active_plugin_delegation_for_broker(&replacement.id, 101)
                    .await
                    .is_err()
            );
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn plugin_delegation_epoch_is_independent_of_sts_generation() {
        use crate::{delegation, manager::IamCache, store::Store, store::UserType};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

        temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], async {
            let (_temp, store) = plugin_delegation_store().await;
            for generation in [None, Some([7; 16])] {
                let mut identity = plugin_delegation_identity();
                identity.credentials.access_key = if generation.is_some() {
                    "tracked-owner"
                } else {
                    "legacy-owner"
                }
                .into();
                identity.sts_generation = generation;
                let name = &identity.credentials.access_key;
                store
                    .save_iam_config(&identity, super::get_user_identity_path(name, UserType::Reg))
                    .await
                    .expect("owner without plugin epoch");
                let (before_init, initial_revision) = store
                    .regular_user_revision(name)
                    .await
                    .expect("read owner revision")
                    .expect("persisted owner");
                let record = register_plugin_delegation(&store, &identity.credentials)
                    .await
                    .expect("initialize only plugin epoch");
                let (initialized, _) = store
                    .regular_user_revision(name)
                    .await
                    .expect("initialized owner")
                    .expect("owner");
                assert_eq!(
                    initialized.sts_generation, generation,
                    "plugin initialization preserves legacy and tracked STS"
                );
                assert!(
                    store
                        .save_regular_user_revision(name, &before_init, Some(&initial_revision))
                        .await
                        .is_err(),
                    "epoch initialization consumes the same identity revision as other edits"
                );
                assert!(
                    delegation::read_active_for_broker(&store, &record.id, 101).await.is_ok(),
                    "failed CAS preserves consent"
                );

                let cache = IamCache::new(store.clone()).await.expect("IAM cache");
                for edit in ["upsert", "preserving-status", "save-identity", "ssh", "status"] {
                    let record = register_plugin_delegation(&store, &identity.credentials)
                        .await
                        .expect("register before identity edit");
                    let (before, revision) = store
                        .regular_user_revision(name)
                        .await
                        .expect("pre-edit revision")
                        .expect("owner");
                    let epoch = store.plugin_delegation_owner_revision(name).await.expect("pre-edit epoch").0;
                    match edit {
                        "upsert" => {
                            cache
                                .add_user(
                                    name,
                                    &AddOrUpdateUserReq {
                                        secret_key: identity.credentials.secret_key.clone(),
                                        policy: None,
                                        status: AccountStatus::Enabled,
                                    },
                                )
                                .await
                                .expect("same-secret manager upsert");
                        }
                        "preserving-status" => {
                            assert!(
                                !store
                                    .save_regular_user_preserving_status(name, &before)
                                    .await
                                    .expect("same-secret restricted upsert")
                            );
                        }
                        "save-identity" => {
                            store
                                .save_user_identity(name, UserType::Reg, before.clone(), None)
                                .await
                                .expect("same-secret direct save");
                        }
                        "ssh" => {
                            cache
                                .add_user_ssh_public_key(name, "ssh-ed25519 fixture-public-key")
                                .await
                                .expect("SSH edit");
                        }
                        "status" => {
                            cache
                                .set_user_status(name, AccountStatus::Disabled)
                                .await
                                .expect("disable owner");
                            assert!(delegation::read_active_for_broker(&store, &record.id, 101).await.is_err());
                            cache
                                .set_user_status(name, AccountStatus::Enabled)
                                .await
                                .expect("re-enable owner");
                        }
                        _ => unreachable!("fixed identity edit matrix"),
                    }
                    let (after, _) = store
                        .regular_user_revision(name)
                        .await
                        .expect("post-edit revision")
                        .expect("owner");
                    assert_eq!(after.sts_generation, generation, "{edit} must not rotate STS for an unchanged secret");
                    assert_ne!(
                        store.plugin_delegation_owner_revision(name).await.expect("post-edit epoch").0,
                        epoch,
                        "{edit}"
                    );
                    assert!(
                        matches!(
                            delegation::read_active_for_broker(&store, &record.id, 101).await,
                            Err(delegation::DelegationError::Revoked)
                        ),
                        "{edit}"
                    );
                    assert!(
                        store
                            .save_regular_user_revision(name, &before, Some(&revision))
                            .await
                            .is_err(),
                        "stale {edit} write"
                    );
                    assert_eq!(
                        store
                            .regular_user_revision(name)
                            .await
                            .expect("owner after stale write")
                            .expect("owner")
                            .0
                            .sts_generation,
                        generation
                    );
                }
            }
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn plugin_delegation_registration_rechecks_snapshot_after_publication() {
        use crate::{delegation, store::Store, store::UserType};

        let (_temp, store) = plugin_delegation_store().await;
        let identity = plugin_delegation_identity();
        let name = &identity.credentials.access_key;
        for edit in ["rotate", "recreate-same-secret", "rotate-restore", "same-epoch-revision"] {
            store
                .save_user_identity(name, UserType::Reg, identity.clone(), None)
                .await
                .expect("current owner");
            let owner = delegation::prepare_owner(&store, name, &identity.credentials.secret_key)
                .await
                .expect("request snapshot");
            let barrier = std::sync::Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
            let registering = delegation::REGISTRATION_PUBLICATION_BARRIER
                .scope(barrier.clone(), delegation::create(&store, owner, plugin_delegation_restrictions(), 100));
            let editing = async {
                barrier.0.notified().await;
                if edit == "same-epoch-revision" {
                    let path = super::get_user_identity_path(name, UserType::Reg);
                    let mut record: serde_json::Value = store.load_iam_config_strict(&path).await.expect("atomic owner record");
                    record["fixture_revision"] = serde_json::json!(1);
                    store
                        .save_iam_config(record, &path)
                        .await
                        .expect("same-epoch storage revision change");
                } else {
                    let mut next = identity.clone();
                    if edit == "recreate-same-secret" {
                        store
                            .delete_user_identity(name, UserType::Reg)
                            .await
                            .expect("delete original owner");
                    } else {
                        next.credentials.secret_key = "new-publication-fixture-secret".into();
                    }
                    store
                        .save_user_identity(name, UserType::Reg, next, None)
                        .await
                        .expect("edit during record publication");
                    if edit == "rotate-restore" {
                        store
                            .save_user_identity(name, UserType::Reg, identity.clone(), None)
                            .await
                            .expect("restore old secret, not its epoch");
                    }
                }
                barrier.1.notify_one();
            };
            let (result, ()) =
                tokio::time::timeout(std::time::Duration::from_secs(30), async { tokio::join!(registering, editing) })
                    .await
                    .expect("bounded publication interleaving");
            assert!(
                matches!(result, Err(delegation::DelegationError::Revoked)),
                "{edit} cannot rebind an in-flight request"
            );
        }
        assert!(
            register_plugin_delegation(&store, &identity.credentials).await.is_ok(),
            "a fresh request using the current reused secret may register"
        );
    }

    #[tokio::test]
    #[serial]
    async fn plugin_delegation_owner_binding_is_required_and_strict() {
        use crate::{delegation, store::Store, store::UserType};
        let (_temp, store) = plugin_delegation_store().await;
        let identity = plugin_delegation_identity();
        let name = &identity.credentials.access_key;
        let path = super::get_user_identity_path(name, UserType::Reg);
        store
            .save_iam_config(&identity, &path)
            .await
            .expect("legacy owner without epoch");
        assert!(store.plugin_delegation_owner_revision(name).await.is_err());
        assert!(matches!(
            delegation::prepare_owner(&store, name, "stale-legacy-fixture-secret").await,
            Err(delegation::DelegationError::OwnerRejected)
        ));
        assert!(
            store.plugin_delegation_owner_revision(name).await.is_err(),
            "stale authentication cannot initialize legacy consent"
        );
        let record = register_plugin_delegation(&store, &identity.credentials)
            .await
            .expect("registration conditionally upgrades a legacy identity");
        let epoch = store.plugin_delegation_owner_revision(name).await.expect("persisted epoch");
        assert_eq!(
            store
                .authenticate_plugin_delegation_owner(name, &identity.credentials.secret_key)
                .await
                .expect("stable epoch"),
            epoch
        );
        delegation::revoke(&store, name, &record.id)
            .await
            .expect("explicit revocation");
        assert!(matches!(
            delegation::read_active_for_broker(&store, &record.id, 101).await,
            Err(delegation::DelegationError::Revoked)
        ));
        assert!(
            delegation::read_owned(&store, name, &record.id).await.is_ok(),
            "tombstones retain history"
        );

        let record = register_plugin_delegation(&store, &identity.credentials)
            .await
            .expect("new delegation");
        let binding_path = format!("config/iam/plugin-delegations/v1/{}/owner.json", record.id);
        store
            .save_iam_config(serde_json::json!({}), &binding_path)
            .await
            .expect("malformed binding fixture");
        assert!(matches!(
            delegation::read_active_for_broker(&store, &record.id, 101).await,
            Err(delegation::DelegationError::Unavailable)
        ));
        store
            .delete_iam_config(&binding_path)
            .await
            .expect("unbound legacy record fixture");
        assert!(matches!(
            delegation::read_active_for_broker(&store, &record.id, 101).await,
            Err(delegation::DelegationError::Revoked)
        ));
        assert!(delegation::read_owned(&store, name, &record.id).await.is_err());

        let record = register_plugin_delegation(&store, &identity.credentials)
            .await
            .expect("bound delegation before corrupt owner fixture");
        let mut corrupt = serde_json::to_value(&identity).expect("identity JSON");
        corrupt["plugin_delegation_epoch"] = serde_json::Value::Null;
        store.save_iam_config(corrupt, &path).await.expect("null owner epoch fixture");
        assert!(matches!(
            delegation::read_active_for_broker(&store, &record.id, 101).await,
            Err(delegation::DelegationError::Unavailable)
        ));
        assert!(register_plugin_delegation(&store, &identity.credentials).await.is_err());
        assert!(
            store
                .regular_user_revision(name)
                .await
                .expect("plugin corruption must not change STS identity decoding")
                .expect("regular owner")
                .0
                .sts_generation
                .is_none()
        );
        let mut disabled = identity.clone();
        disabled.credentials.status = "off".into();
        store
            .save_user_identity(name, UserType::Reg, disabled, None)
            .await
            .expect("disabled owner");
        assert!(register_plugin_delegation(&store, &identity.credentials).await.is_err());
    }

    #[tokio::test]
    #[serial]
    async fn plugin_delegation_legacy_epoch_initialization_preserves_concurrent_owner_edit() {
        use crate::{delegation, store::Store, store::UserType};
        let (_temp, store) = plugin_delegation_store().await;
        let mut identity = plugin_delegation_identity();
        let name = identity.credentials.access_key.clone();
        store
            .save_iam_config(&identity, super::get_user_identity_path(&name, UserType::Reg))
            .await
            .expect("legacy owner");
        let barrier = std::sync::Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let authenticated = identity.credentials.clone();
        let registering =
            super::OWNER_EPOCH_INIT_BARRIER.scope(barrier.clone(), register_plugin_delegation(&store, &authenticated));
        let editing = async {
            barrier.0.notified().await;
            identity.credentials.secret_key = "concurrent-fixture-secret".into();
            store
                .save_user_identity(&name, UserType::Reg, identity.clone(), None)
                .await
                .expect("concurrent owner edit");
            barrier.1.notify_one();
        };
        let (registered, ()) =
            tokio::time::timeout(std::time::Duration::from_secs(30), async { tokio::join!(registering, editing) })
                .await
                .expect("bounded initialization interleaving");
        assert!(matches!(registered, Err(delegation::DelegationError::Unavailable)));
        assert_eq!(
            store
                .load_user_identity(&name, UserType::Reg)
                .await
                .expect("authoritative owner")
                .credentials
                .secret_key,
            identity.credentials.secret_key,
            "failed legacy CAS must not restore old credentials"
        );
    }

    #[tokio::test]
    #[serial]
    async fn plugin_delegation_legacy_epoch_readback_does_not_adopt_replacement_owner() {
        use crate::{delegation, store::Store, store::UserType};

        let (_temp, store) = plugin_delegation_store().await;
        let identity = plugin_delegation_identity();
        let name = &identity.credentials.access_key;
        for edit in ["rotate", "recreate-same-secret", "rotate-restore"] {
            store
                .save_iam_config(&identity, super::get_user_identity_path(name, UserType::Reg))
                .await
                .expect("legacy owner without epoch");
            let barrier = std::sync::Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
            let registering = super::OWNER_EPOCH_INIT_READBACK_BARRIER
                .scope(barrier.clone(), register_plugin_delegation(&store, &identity.credentials));
            let editing = async {
                barrier.0.notified().await;
                let mut next = identity.clone();
                if edit == "recreate-same-secret" {
                    store
                        .delete_user_identity(name, UserType::Reg)
                        .await
                        .expect("delete initialized owner");
                } else {
                    next.credentials.secret_key = "replacement-initialization-fixture-secret".into();
                }
                store
                    .save_user_identity(name, UserType::Reg, next, None)
                    .await
                    .expect("replace initialized epoch before readback");
                if edit == "rotate-restore" {
                    store
                        .save_user_identity(name, UserType::Reg, identity.clone(), None)
                        .await
                        .expect("restore secret with a different epoch");
                }
                barrier.1.notify_one();
            };
            let (registered, ()) =
                tokio::time::timeout(std::time::Duration::from_secs(30), async { tokio::join!(registering, editing) })
                    .await
                    .expect("bounded legacy readback interleaving");
            assert!(
                matches!(registered, Err(delegation::DelegationError::OwnerRejected)),
                "{edit} must not adopt the replacement epoch"
            );
        }
    }

    fn test_cred() -> Credentials {
        if let Some(cred) = crate::root_credentials::credentials() {
            return cred;
        }
        let _ = init_global_action_credentials(Some("COMPATTESTAK".to_string()), Some("COMPATTESTSK1234567890".to_string()));
        crate::root_credentials::credentials_or_default()
    }

    #[test]
    fn test_decrypt_data_accepts_plaintext_json() {
        let raw = br#"{"Version":1,"policy":"readonly"}"#;
        let out = ObjectStore::decrypt_data_with_source(raw).expect("plaintext json should pass through");
        assert_eq!(out.plain, raw);
        assert_eq!(out.source, DecryptSource::Plaintext);
    }

    #[test]
    fn test_decrypt_data_accepts_rustfs_legacy_secret_encryption() {
        let cred = test_cred();
        let plain = br#"{"accessKey":"ak","secretKey":"sk"}"#;
        let encrypted = rustfs_crypto::encrypt_data(cred.secret_key.as_bytes(), plain).expect("encrypt with rustfs secret");
        let out = ObjectStore::decrypt_data_with_source(&encrypted).expect("decrypt rustfs legacy encryption");
        assert_eq!(out.plain, plain);
    }

    #[test]
    #[serial]
    fn mfa_summary_does_not_try_the_process_root_credential() {
        let cred = test_cred();
        let plain = br#"{"version":1}"#;
        let encrypted = rustfs_crypto::encrypt_data(cred.secret_key.as_bytes(), plain).expect("legacy fixture");
        with_vars(
            [
                (keyring::ENV_IAM_MASTER_KEY, None::<&str>),
                (keyring::ENV_IAM_MASTER_KEY_OLD_KEYS, None),
            ],
            || {
                assert!(super::decrypt_iam_blob(&encrypted).is_ok());
                assert!(super::decrypt_mfa_summary_blob(&encrypted).is_err());
            },
        );
    }

    #[test]
    fn test_decrypt_data_accepts_access_secret_encryption() {
        let cred = test_cred();
        let plain = br#"{"Version":1,"updatedAt":"2025-03-07T12:00:00Z"}"#;
        let root_cred = format!("{}:{}", cred.access_key, cred.secret_key);
        let encrypted = rustfs_crypto::encrypt_stream_io(root_cred.as_bytes(), plain).expect("encrypt with stream_io");
        let out = ObjectStore::decrypt_data_with_source(&encrypted).expect("decrypt stream_io");
        assert_eq!(out.plain, plain);
    }

    // Public helper used by the MinIO -> RustFS migration path (see
    // ecstore::bucket::migration::try_migrate_iam_config).
    #[test]
    fn test_try_decrypt_iam_blob_passes_plaintext_through() {
        let raw = br#"{"Version":1,"policy":"readonly"}"#;
        let out = super::try_decrypt_iam_blob(raw).expect("plaintext json should pass through");
        assert_eq!(out, raw);
    }

    #[test]
    fn test_try_decrypt_iam_blob_decrypts_legacy_secret_encryption() {
        // Mirrors a MinIO IAM identity file encrypted at rest with the root secret key.
        let cred = test_cred();
        let plain = br#"{"accessKey":"ak","secretKey":"sk"}"#;
        let encrypted = rustfs_crypto::encrypt_data(cred.secret_key.as_bytes(), plain).expect("encrypt with rustfs secret");
        let out = super::try_decrypt_iam_blob(&encrypted).expect("legacy-encrypted blob should decrypt");
        assert_eq!(out, plain);
    }

    #[test]
    fn test_try_decrypt_iam_blob_returns_none_on_undecryptable() {
        // A blob that is neither plaintext JSON nor decryptable with any known key
        // must return None so the migration falls back to the raw bytes (skip).
        let garbage = [0x00u8, 0x01, 0x02, 0x03, 0x04, 0x05];
        assert!(super::try_decrypt_iam_blob(&garbage).is_none());
    }

    #[test]
    fn test_decrypt_data_corrupt_stream_io_fails() {
        let cred = test_cred();
        let plain = br#"{"Version":1}"#;
        let root_cred = format!("{}:{}", cred.access_key, cred.secret_key);
        let mut encrypted = rustfs_crypto::encrypt_stream_io(root_cred.as_bytes(), plain).expect("encrypt with stream_io");
        if encrypted.len() > 50 {
            encrypted[50] ^= 0xFF; // corrupt one byte
        }
        let result = ObjectStore::decrypt_data_with_source(&encrypted);
        assert!(result.is_err(), "corrupt stream_io data should fail decrypt");
    }

    #[test]
    fn strict_revocation_load_keeps_real_crypto_failure_distinct_from_absence() {
        let cred = test_cred();
        let key = format!("{}:{}", cred.access_key, cred.secret_key);
        let plain = br#"{"version":1,"id":"revoked"}"#;
        let mut encrypted = rustfs_crypto::encrypt_stream_io(key.as_bytes(), plain).expect("real stored ciphertext");
        // Exercise the exact decoder used after the actual object read.
        assert!(ObjectStore::decode_iam_config_strict::<serde_json::Value>(&encrypted).is_ok());
        encrypted[50] ^= 0xFF;
        let error = ObjectStore::decode_iam_config_strict::<serde_json::Value>(&encrypted)
            .expect_err("corrupt tombstone must not become missing");
        assert!(
            matches!(error, Error::CryptoError(_)),
            "C07_REVOCATION_FAIL_CLOSED: preserve actual crypto error"
        );
        assert!(
            !crate::error::is_err_config_not_found(&error),
            "C07_REVOCATION_FAIL_CLOSED: corrupted revocation is not absence"
        );
        // The preserve-empty reader keeps an existing zero-byte object as
        // Ok(empty); ecstore's read_config_preserve_empty_distinguishes_empty_object
        // covers that storage boundary. Its payload must fail here, not become
        // ConfigNotFound and reactivate a revoked delegation.
        let empty =
            ObjectStore::decode_iam_config_strict::<serde_json::Value>(&[]).expect_err("an existing empty tombstone is corrupt");
        assert!(
            !crate::error::is_err_config_not_found(&empty),
            "C07_REVOCATION_FAIL_CLOSED: empty existing revocation is not absence"
        );
        let invalid_json =
            ObjectStore::decode_iam_config_strict::<serde_json::Value>(br#"{"version": }"#).expect_err("invalid stored JSON");
        assert!(!crate::error::is_err_config_not_found(&invalid_json));
    }

    #[test]
    fn test_decrypt_data_short_data_fails() {
        let short = &[0x00u8; 40]; // less than 41-byte stream_io header, not valid JSON
        let result = ObjectStore::decrypt_data_with_source(short);
        assert!(result.is_err(), "short non-JSON data should fail decrypt");
    }

    #[test]
    #[serial]
    fn test_prepare_data_defaults_to_plaintext_without_iam_master_key() {
        let plain = br#"{"Version":1,"policy":"readonly"}"#;

        with_vars(
            [
                (keyring::ENV_IAM_MASTER_KEY, None::<&str>),
                (keyring::ENV_IAM_MASTER_KEY_OLD_KEYS, None::<&str>),
            ],
            || {
                let stored = ObjectStore::prepare_data_for_storage_for_test(plain).expect("store bytes should build");
                assert_eq!(stored, plain);

                let decrypted = ObjectStore::decrypt_data_with_source(&stored).expect("plaintext should load");
                assert_eq!(plain, decrypted.plain.as_slice());
                assert_eq!(decrypted.source, DecryptSource::Plaintext);
            },
        );
    }

    #[test]
    #[serial]
    fn test_prepare_data_uses_iam_master_key_roundtrip() {
        let _ = test_cred();
        let plain = br#"{"Version":1,"policy":"master-key"}"#;
        let master_key = "iam-master-key-roundtrip";

        with_vars(
            [
                (keyring::ENV_IAM_MASTER_KEY, Some(master_key)),
                (keyring::ENV_IAM_MASTER_KEY_OLD_KEYS, None),
            ],
            || {
                let encrypted = ObjectStore::prepare_data_for_storage_for_test(plain).expect("encrypt with iam master key");

                let by_master =
                    rustfs_crypto::decrypt_stream_io(master_key.as_bytes(), &encrypted).expect("decrypt via master key");
                assert_eq!(by_master, plain);

                let by_object_store = ObjectStore::decrypt_data_with_source(&encrypted).expect("decrypt via object store");
                assert_eq!(by_object_store.plain, plain);
                assert_eq!(by_object_store.source, DecryptSource::CurrentMasterKey);
                assert_eq!(super::decrypt_mfa_summary_blob(&encrypted).unwrap(), plain);
            },
        );
    }

    #[test]
    #[serial]
    fn test_decrypt_data_uses_iam_old_keys_fallback_during_rotation() {
        let _ = test_cred();
        let plain = br#"{"Version":1,"policy":"rotation-fallback"}"#;
        let current_key = "iam-master-key-new";
        let old_key_used_for_data = "iam-master-key-old-2";
        let old_keys = format!("iam-master-key-old-1,{old_key_used_for_data}");

        let encrypted = rustfs_crypto::encrypt_stream_io(old_key_used_for_data.as_bytes(), plain)
            .expect("encrypt with old iam key for rotation simulation");

        assert!(
            rustfs_crypto::decrypt_stream_io(current_key.as_bytes(), &encrypted).is_err(),
            "current master key should not decrypt old-key encrypted data in this test"
        );

        with_vars(
            [
                (keyring::ENV_IAM_MASTER_KEY, Some(current_key)),
                (keyring::ENV_IAM_MASTER_KEY_OLD_KEYS, Some(old_keys.as_str())),
            ],
            || {
                let decrypted = ObjectStore::decrypt_data_with_source(&encrypted).expect("decrypt via old-key fallback");
                assert_eq!(decrypted.plain, plain);
                assert_eq!(decrypted.source, DecryptSource::OldMasterKey);
                assert_eq!(super::decrypt_mfa_summary_blob(&encrypted).unwrap(), plain);
            },
        );
    }

    fn test_service_account_identity(access_key: &str, parent_user: &str, secret_key: &str) -> crate::store::UserIdentity {
        let claims = std::collections::HashMap::from([
            ("accessKey".to_owned(), serde_json::Value::String(access_key.to_owned())),
            ("parent".to_owned(), serde_json::Value::String(parent_user.to_owned())),
            (
                rustfs_policy::policy::iam_policy_claim_name_sa(),
                serde_json::Value::String(rustfs_credentials::INHERITED_POLICY_TYPE.to_owned()),
            ),
        ]);
        let session_token = rustfs_policy::auth::jwt_sign(&claims, secret_key).expect("sign service account token");
        // Omit in-memory `claims` just like persisted records written by `new_service_account`.
        crate::store::UserIdentity::new(Credentials {
            access_key: access_key.to_owned(),
            secret_key: secret_key.to_owned(),
            session_token,
            parent_user: parent_user.to_owned(),
            status: rustfs_policy::auth::ACCOUNT_ON.to_owned(),
            claims: None,
            ..Default::default()
        })
    }

    fn test_expired_service_account_identity(
        access_key: &str,
        parent_user: &str,
        secret_key: &str,
        expired_at: time::OffsetDateTime,
        stored_expiration: Option<time::OffsetDateTime>,
    ) -> crate::store::UserIdentity {
        let claims = std::collections::HashMap::from([
            ("accessKey".to_owned(), serde_json::Value::String(access_key.to_owned())),
            ("parent".to_owned(), serde_json::Value::String(parent_user.to_owned())),
            ("exp".to_owned(), serde_json::Value::from(expired_at.unix_timestamp())),
            (
                rustfs_policy::policy::iam_policy_claim_name_sa(),
                serde_json::Value::String(rustfs_credentials::INHERITED_POLICY_TYPE.to_owned()),
            ),
        ]);
        let session_token = rustfs_policy::auth::jwt_sign(&claims, secret_key).expect("sign expired service account token");
        crate::store::UserIdentity::new(Credentials {
            access_key: access_key.to_owned(),
            secret_key: secret_key.to_owned(),
            session_token,
            expiration: stored_expiration,
            parent_user: parent_user.to_owned(),
            status: rustfs_policy::auth::ACCOUNT_ON.to_owned(),
            claims: None,
            ..Default::default()
        })
    }

    #[tokio::test]
    #[serial]
    async fn expired_service_account_survives_reload_and_peer_notification() {
        use crate::manager::IamCache;
        use crate::store::{MappedPolicy, Store, UserType};
        use crate::sys::IamSys;
        use std::collections::HashMap;

        let _credentials = test_cred();
        let temp = tempfile::tempdir().expect("expired service account fixture directory");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(temp.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        let store = ObjectStore::new(env.ecstore.clone());
        store
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *super::IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format config");
        let access_key = "sa-expired-reload";
        let legacy_access_key = "sa-expired-legacy-no-expiration";
        let expired_at = time::OffsetDateTime::now_utc() - time::Duration::hours(1);
        store
            .save_user_identity(
                access_key,
                UserType::Svc,
                test_expired_service_account_identity(
                    access_key,
                    "alice",
                    "expiredServiceSecret123",
                    expired_at,
                    Some(expired_at),
                ),
                None,
            )
            .await
            .expect("persist expired service account");
        store
            .save_user_identity(
                legacy_access_key,
                UserType::Svc,
                test_expired_service_account_identity(
                    legacy_access_key,
                    "alice",
                    "expiredLegacyServiceSecret123",
                    expired_at,
                    None,
                ),
                None,
            )
            .await
            .expect("persist legacy service account without stored expiration");
        store
            .save_mapped_policy(access_key, UserType::Svc, false, MappedPolicy::new("readonly"), None)
            .await
            .expect("persist expired service account policy");

        let loaded = store
            .load_user_identity(access_key, UserType::Svc)
            .await
            .expect("expired service account identity should load");
        assert_eq!(loaded.credentials.expiration, Some(expired_at));
        assert_eq!(
            loaded
                .credentials
                .claims
                .as_ref()
                .and_then(|claims| claims.get("parent"))
                .and_then(|parent| parent.as_str()),
            Some("alice")
        );
        let loaded_legacy = store
            .load_user_identity(legacy_access_key, UserType::Svc)
            .await
            .expect("legacy expired service account identity should load");
        assert_eq!(
            loaded_legacy
                .credentials
                .expiration
                .map(|expiration| expiration.unix_timestamp()),
            Some(expired_at.unix_timestamp()),
            "the verified token exp backfills the missing stored expiration"
        );
        let (revision_identity, _) = store
            .service_account_revision(access_key)
            .await
            .expect("expired service account revision should load")
            .expect("expired service account should exist");
        assert_eq!(revision_identity.credentials.expiration, Some(expired_at));

        let iam = temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], async {
            let cache = IamCache::new(store.clone()).await.expect("initialize IAM cache");
            IamSys::new(cache)
        })
        .await;
        assert!(
            iam.get_user(access_key).await.is_some(),
            "initial load_all must retain the expired service account"
        );
        let (legacy_cached, legacy_valid) = iam
            .check_key(legacy_access_key)
            .await
            .expect("legacy expired service account key lookup should resolve");
        assert!(legacy_cached.is_some());
        assert!(
            !legacy_valid,
            "a legacy service account with no stored expiration must fail key validation when its signed token exp is past"
        );
        iam.load_service_account(access_key)
            .await
            .expect("peer notification reload should retain the expired service account");
        let (cached, valid) = iam
            .check_key(access_key)
            .await
            .expect("expired service account key lookup should resolve");
        assert!(cached.is_some());
        assert!(!valid, "retained expired service account must fail key validation");
        assert!(
            iam.get_service_account(access_key).await.is_ok(),
            "retained expired service account must remain inspectable"
        );
        assert!(
            store
                .service_account_revision(access_key)
                .await
                .expect("check retained revision")
                .is_some(),
            "reload and notification must not delete the stored service account"
        );
        let mut policies = HashMap::new();
        store
            .load_mapped_policy(access_key, UserType::Svc, false, &mut policies)
            .await
            .expect("expired service account policy must survive reload");
        assert_eq!(policies[access_key].policies, "readonly");

        let cache = crate::cache::Cache::default();
        store.load_all(&cache).await.expect("load_all expired service account");
        assert!(
            cache.snapshot().users.contains_key(access_key),
            "load_all must retain expired service accounts"
        );
    }

    #[tokio::test]
    #[serial]
    async fn iam_import_service_account_rejects_reparenting_without_deleting_the_previous_identity() {
        use crate::{
            manager::IamCache,
            sys::{IamSys, ImportedServiceAccount, NewServiceAccountOpts},
        };
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let root = test_cred();
        let key = "import-service";
        let parent = "import-parent";
        iam.prepare_user_creation(parent, "import-user-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let options = || NewServiceAccountOpts {
            access_key: key.into(),
            secret_key: "import-svc-fixture".into(),
            status: Some("off".into()),
            ..Default::default()
        };
        let restore = |owner: &str| ImportedServiceAccount::prepare(owner, None, options()).unwrap();
        restore(parent).commit(&iam, &root).await.unwrap();
        let original = iam.service_account_version(key, &root).await.unwrap().unwrap();
        assert_eq!(original.summary.parent_user, parent);
        assert!(!original.summary.enabled);
        let mut invalid = options();
        invalid.secret_key.clear();
        assert!(ImportedServiceAccount::prepare(parent, None, invalid).is_err());
        let mut changed = true;
        assert!(
            restore(&root.access_key)
                .commit_tracked(&iam, &root, &mut changed)
                .await
                .is_err()
        );
        assert!(!changed);
        let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let preserved = cold.service_account_version(key, &root).await.unwrap().unwrap();
        assert_eq!(preserved.generation, original.generation);
        assert_eq!(preserved.summary.parent_user, parent);
        restore(parent).commit_tracked(&iam, &root, &mut changed).await.unwrap();
        assert!(changed);
        let updated = cold.service_account_version(key, &root).await.unwrap().unwrap();
        assert_ne!(updated.generation, original.generation);
        assert!(!updated.summary.enabled);
    }

    #[tokio::test]
    #[serial]
    async fn service_account_edit_preserves_cold_generations_and_rejects_legacy_or_recreated_targets() {
        use crate::{
            manager::IamCache,
            store::{Store, UserType},
            sys::{IamSys, NewServiceAccountOpts, UpdateServiceAccountOpts},
        };
        let (_temp, store) = initialized_user_store().await;
        let root = test_cred();
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let key = "service-generation";
        let parent = root.access_key.as_str();
        let create = || NewServiceAccountOpts {
            access_key: key.into(),
            secret_key: "service-fixture".into(),
            ..Default::default()
        };
        let change = || UpdateServiceAccountOpts {
            name: Some("renamed".into()),
            description: None,
            expiration: None,
            status: None,
            secret_key: None,
            session_policy: None,
            parent_user: None,
            allow_site_replicator_account: false,
        };
        let locked = iam.lock_service_account(key, &root, Some(parent)).await.unwrap();
        assert!(locked.current(&root).unwrap().is_none());
        let (first, generation) = locked.create(create()).await.unwrap().commit().await.unwrap().unwrap();
        assert_eq!(first.parent_user, parent);
        assert!(first.enabled && first.implied_policy);
        assert_eq!(
            cold.service_account_version(key, &root).await.unwrap().unwrap().generation,
            Some(generation)
        );
        assert!(matches!(
            cold.lock_service_account(key, &root, Some(parent))
                .await
                .unwrap()
                .create(create())
                .await,
            Err(Error::AccessKeyAlreadyExists)
        ));
        let locked = iam.lock_service_account(key, &root, None).await.unwrap();
        assert_eq!(locked.current(&root).unwrap().unwrap().access_key, key);
        let edit = locked.change(Some(change()), |seen| seen == generation).unwrap();
        let mut legacy = iam.update_service_account(key, change());
        assert!(
            tokio::time::timeout(std::time::Duration::from_millis(50), &mut legacy)
                .await
                .is_err()
        );
        let (new, version) = edit.commit().await.unwrap().unwrap();
        assert_eq!(new.name.as_deref(), Some("renamed"));
        assert_ne!(generation, version);
        legacy.await.unwrap();
        let changed = iam
            .service_account_version(key, &root)
            .await
            .unwrap()
            .unwrap()
            .generation
            .unwrap();
        assert_ne!(changed, version);
        for stale in [generation, version] {
            assert!(matches!(
                iam.lock_service_account(key, &root, None)
                    .await
                    .unwrap()
                    .change(None, |seen| seen == stale),
                Err(Error::UserRevisionMismatch)
            ));
        }
        // Persist byte-identical contents through the old writer. A content
        // hash alone cannot distinguish this replacement from the previous key.
        let (same, hash) = store.service_account_revision(key).await.unwrap().unwrap();
        let deletion = iam
            .lock_service_account(key, &root, None)
            .await
            .unwrap()
            .change(None, |seen| seen == changed)
            .unwrap();
        let mut deleted = false;
        assert!(deletion.commit_tracked(&mut deleted).await.unwrap().is_none());
        assert!(deleted);
        assert!(store.service_account_revision(key).await.unwrap().is_none());
        assert!(iam.get_user(key).await.is_none());
        store.save_user_identity(key, UserType::Svc, same, None).await.unwrap();
        let restored = cold.service_account_version(key, &root).await.unwrap().unwrap();
        assert_eq!(restored.summary.parent_user, parent);
        assert_ne!(restored.generation, Some(changed));
        // Storage-level encryption may also randomize the raw content etag.
        assert!(!hash.is_empty() && !restored.revision.is_empty());
        assert!(matches!(
            cold.lock_service_account(key, &root, None)
                .await
                .unwrap()
                .change(Some(change()), |seen| seen == changed),
            Err(Error::UserRevisionMismatch)
        ));
        assert!(store.service_account_revision(key).await.unwrap().is_some());
    }

    #[tokio::test]
    #[serial]
    async fn service_account_edit_checks_reserved_names_live_caller_and_delegated_scope() {
        use crate::{
            manager::IamCache,
            store::Store,
            sys::{IamSys, NewServiceAccountOpts, SITE_REPLICATOR_SERVICE_ACCOUNT},
        };
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let root = test_cred();
        let parent = "delegated-parent";
        let key = "delegated-service";
        iam.prepare_user_creation(parent, "owned-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        for reserved in [SITE_REPLICATOR_SERVICE_ACCOUNT, root.access_key.as_str()] {
            assert!(matches!(
                iam.lock_service_account(reserved, &root, None).await,
                Err(Error::IAMActionNotAllowed)
            ));
        }
        let mut caller = iam.get_user(parent).await.unwrap().credentials;
        caller.secret_key = "different-fixture".into();
        assert!(matches!(
            iam.lock_service_account(key, &caller, Some(parent)).await,
            Err(Error::IAMActionNotAllowed)
        ));
        assert!(matches!(
            iam.lock_service_account(key, &root, Some("missing")).await,
            Err(Error::IAMActionNotAllowed)
        ));
        let mut owner = root.clone();
        owner.groups = Some(vec!["caller-only".into()]);
        let change = iam.lock_service_account(key, &owner, Some(parent)).await.unwrap();
        let edit = change
            .create(NewServiceAccountOpts {
                access_key: key.into(),
                secret_key: "fixture-secret".into(),
                ..Default::default()
            })
            .await
            .unwrap();
        edit.commit().await.unwrap();
        let (account, _) = store.service_account_revision(key).await.unwrap().unwrap();
        assert!(account.credentials.groups.is_none());
        assert_eq!(account.credentials.parent_user, parent);
        assert!(matches!(
            iam.lock_service_account(parent, &root, Some(&root.access_key))
                .await
                .unwrap()
                .create(NewServiceAccountOpts {
                    access_key: parent.into(),
                    secret_key: "occupied-fixture".into(),
                    ..Default::default()
                })
                .await,
            Err(Error::AccessKeyAlreadyExists)
        ));
    }

    #[tokio::test]
    #[serial]
    async fn service_account_conditional_delete_preserves_replacement_account_and_policy() {
        use crate::cache::Cache;
        use crate::store::{MappedPolicy, Store, UserType};
        use std::collections::HashMap;

        let _credentials = test_cred();
        let temp = tempfile::tempdir().expect("service account fixture directory");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(temp.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        let store = ObjectStore::new(env.ecstore);
        store
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *super::IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format config");
        let key_with_policy = "sa-cond-with-policy";
        let key_without_policy = "sa-cond-no-policy";

        for (access_key, seed_initial_policy) in [(key_with_policy, true), (key_without_policy, false)] {
            let initial = test_service_account_identity(access_key, "alice", "initialServiceSecret123");
            store
                .save_user_identity(access_key, UserType::Svc, initial, None)
                .await
                .expect("save initial service account");
            if seed_initial_policy {
                store
                    .save_mapped_policy(access_key, UserType::Svc, false, MappedPolicy::new("writeonly"), None)
                    .await
                    .expect("save initial service account mapped policy");
            }

            let (loaded, rev1) = store
                .service_account_revision(access_key)
                .await
                .expect("read initial revision")
                .expect("service account should exist");
            assert_eq!(loaded.credentials.parent_user, "alice");

            // Simulate a second node replacing the service account and attaching a policy before delete.
            let replacement = test_service_account_identity(access_key, "bob", "replacementServiceSecret123");
            store
                .save_user_identity(access_key, UserType::Svc, replacement, None)
                .await
                .expect("replace service account");
            store
                .save_mapped_policy(access_key, UserType::Svc, false, MappedPolicy::new("readonly"), None)
                .await
                .expect("save replacement mapped policy");

            let err = store
                .delete_service_account_revision(access_key, &rev1)
                .await
                .expect_err("stale revision delete must be rejected");
            assert!(matches!(err, Error::IAMActionNotAllowed), "got {err:?}");

            // Both the replacement identity and its mapped policy must survive intact.
            let (after_mismatch, rev2) = store
                .service_account_revision(access_key)
                .await
                .expect("reload replacement")
                .expect("replacement identity must survive");
            assert_eq!(after_mismatch.credentials.parent_user, "bob");
            let mut policies = HashMap::new();
            store
                .load_mapped_policy(access_key, UserType::Svc, false, &mut policies)
                .await
                .expect("replacement mapped policy must survive");
            assert_eq!(policies[access_key].policies, "readonly");

            // Deleting with the current revision removes the replacement identity and its policy cleanly.
            store
                .delete_service_account_revision(access_key, &rev2)
                .await
                .expect("current revision delete should succeed");
            assert!(
                store
                    .service_account_revision(access_key)
                    .await
                    .expect("check deleted service account")
                    .is_none()
            );
            let mut after_delete_policies = HashMap::new();
            let err = store
                .load_mapped_policy(access_key, UserType::Svc, false, &mut after_delete_policies)
                .await
                .expect_err("mapped policy must be deleted");
            assert!(crate::error::is_err_no_such_policy(&err), "got {err:?}");
        }

        let cache = Cache::default();
        store.load_all(&cache).await.expect("load_all after conditional deletes");
        assert!(cache.snapshot().users.is_empty(), "no ghost service accounts after delete");
    }

    #[tokio::test]
    #[serial]
    async fn service_account_owner_delete_mismatch_emits_no_notification_and_admin_cleans_corrupt_record() {
        use crate::LOAD_SERVICE_ACCOUNT_NOTIFICATION_PROBE;
        use crate::manager::IamCache;
        use crate::store::{MappedPolicy, Store, UserType};
        use crate::sys::IamSys;
        use std::collections::HashMap;
        use std::sync::{Arc, Mutex};

        let _credentials = test_cred();
        let temp = tempfile::tempdir().expect("iam service account directory");
        let env = Box::pin(
            rustfs_test_utils::TestECStoreEnv::builder()
                .base_dir(temp.path())
                .init_bucket_metadata(false)
                .build(),
        )
        .await;
        let store = ObjectStore::new(env.ecstore.clone());
        store
            .save_iam_config(serde_json::json!({"version": 1}), format!("{}/format.json", *super::IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format config");

        let iam = temp_env::async_with_vars([("RUSTFS_SKIP_BACKGROUND_TASK", Some("1"))], async {
            let cache = IamCache::new(store.clone()).await.expect("initialize IAM cache");
            IamSys::new(cache)
        })
        .await;

        let access_key = "sa-iam-mismatch";
        store
            .save_user_identity(
                access_key,
                UserType::Svc,
                test_service_account_identity(access_key, "alice", "aliceServiceSecret123"),
                None,
            )
            .await
            .expect("persist alice service account");

        let (cred1, rev1) = iam
            .get_service_account_revision(access_key)
            .await
            .expect("lookup initial revision")
            .expect("service account exists");
        assert_eq!(cred1.parent_user, "alice");

        // Second node replaces the service account and writes a mapped policy.
        store
            .save_user_identity(
                access_key,
                UserType::Svc,
                test_service_account_identity(access_key, "bob", "bobServiceSecret123"),
                None,
            )
            .await
            .expect("replace service account in storage");
        store
            .save_mapped_policy(access_key, UserType::Svc, false, MappedPolicy::new("readonly"), None)
            .await
            .expect("persist replacement policy");

        let notifications = Arc::new(Mutex::new(Vec::new()));
        let err = LOAD_SERVICE_ACCOUNT_NOTIFICATION_PROBE
            .scope(
                Arc::clone(&notifications),
                iam.delete_service_account_if_revision(access_key, "alice", &rev1, true),
            )
            .await
            .expect_err("stale owner delete must be rejected");
        assert!(matches!(err, Error::IAMActionNotAllowed), "got {err:?}");
        assert!(
            notifications.lock().expect("notifications lock").is_empty(),
            "rejected conditional delete must not emit peer notifications"
        );

        let (surviving, rev2) = iam
            .get_service_account_revision(access_key)
            .await
            .expect("load surviving service account")
            .expect("replacement must survive");
        assert_eq!(surviving.parent_user, "bob");
        let mut policies = HashMap::new();
        store
            .load_mapped_policy(access_key, UserType::Svc, false, &mut policies)
            .await
            .expect("replacement mapped policy must survive");
        assert_eq!(policies[access_key].policies, "readonly");

        // Matching revision succeeds and emits exactly one notification.
        LOAD_SERVICE_ACCOUNT_NOTIFICATION_PROBE
            .scope(
                Arc::clone(&notifications),
                iam.delete_service_account_if_revision(access_key, "bob", &rev2, true),
            )
            .await
            .expect("current owner revision delete should succeed");
        assert_eq!(notifications.lock().expect("notifications lock").as_slice(), &[access_key]);
        assert!(
            iam.get_service_account_revision(access_key)
                .await
                .expect("check removed service account")
                .is_none()
        );

        // Corrupt on-disk service-account record must fail revision read, but unrestricted admin delete cleans it up.
        let corrupt_key = "corrupt-sa-record";
        crate::save_iam_config(
            env.ecstore.clone(),
            &super::get_user_identity_path(corrupt_key, UserType::Svc),
            b"{corrupt-service-account".to_vec(),
        )
        .await
        .expect("seed corrupt service account bytes");
        store
            .save_mapped_policy(corrupt_key, UserType::Svc, false, MappedPolicy::new("readonly"), None)
            .await
            .expect("seed corrupt service account policy");

        assert!(
            iam.get_service_account_revision(corrupt_key).await.is_err(),
            "corrupt record must fail strict revision read"
        );
        let deleted = iam
            .delete_service_account_with_revision(corrupt_key, true)
            .await
            .expect("unrestricted admin delete should clean up corrupt record");
        assert!(deleted.is_some());
        assert!(
            store
                .service_account_revision(corrupt_key)
                .await
                .expect("check cleaned corrupt record")
                .is_none()
        );
        let mut leftover_policies = HashMap::new();
        assert!(crate::error::is_err_no_such_policy(
            &store
                .load_mapped_policy(corrupt_key, UserType::Svc, false, &mut leftover_policies)
                .await
                .expect_err("corrupt mapped policy must be removed")
        ));

        // The same for a deletion that another site sends: one that fails would be sent again and again. A record that
        // can be decoded but is no service account, or whose token was signed with a lost key, is not different.
        let mut unsigned = test_service_account_identity(corrupt_key, "alice", "aliceServiceSecret123");
        unsigned.credentials.secret_key = "otherServiceSecret123".to_owned();
        let unsigned = serde_json::to_vec(&unsigned).expect("encode service account");
        let orphan = test_service_account_identity(corrupt_key, "", "aliceServiceSecret123");
        let orphan = serde_json::to_vec(&orphan).expect("encode service account");
        for record in [
            b"{corrupt-service-account".as_slice(),
            br#"{"version":1}"#,
            &unsigned,
            &orphan,
        ] {
            crate::save_iam_config(
                env.ecstore.clone(),
                &super::get_user_identity_path(corrupt_key, UserType::Svc),
                record.to_vec(),
            )
            .await
            .expect("seed corrupt service account bytes");
            store
                .save_mapped_policy(corrupt_key, UserType::Svc, false, MappedPolicy::new("readonly"), None)
                .await
                .expect("seed corrupt service account policy");
            assert!(store.service_account_revision(corrupt_key).await.is_err());
            assert!(
                iam.delete_service_account_at(corrupt_key, time::OffsetDateTime::now_utc())
                    .await
                    .expect("a replicated deletion should clean up the corrupt record")
            );
            assert!(
                store
                    .service_account_revision(corrupt_key)
                    .await
                    .expect("check cleaned corrupt record")
                    .is_none()
            );
            assert!(crate::error::is_err_no_such_policy(
                &store
                    .load_mapped_policy(corrupt_key, UserType::Svc, false, &mut leftover_policies)
                    .await
                    .expect_err("corrupt mapped policy must be removed")
            ));
        }
    }

    #[test]
    fn coalesced_iam_partition_walk_routes_known_partitions_and_defers_foreign_dirs() {
        let known_only: std::collections::HashSet<String> = ["users", "policies", "policydb", "service-accounts"]
            .into_iter()
            .map(str::to_owned)
            .collect();
        assert!(super::should_coalesce_iam_partition_walk(&known_only, 6));
        assert!(!super::should_coalesce_iam_partition_walk(&known_only, 1));

        let with_foreign: std::collections::HashSet<String> =
            ["users", "policies", "delegations"].into_iter().map(str::to_owned).collect();
        assert!(!super::should_coalesce_iam_partition_walk(&with_foreign, 2));

        const PARTITIONS: [&str; 8] = [
            super::USERS_LIST_KEY,
            super::GROUPS_LIST_KEY,
            super::POLICIES_LIST_KEY,
            super::SVC_ACC_LIST_KEY,
            super::STS_LIST_KEY,
            super::POLICY_DB_USERS_LIST_KEY,
            super::POLICY_DB_GROUPS_LIST_KEY,
            super::POLICY_DB_STS_USERS_LIST_KEY,
        ];
        assert_eq!(
            super::route_coalesced_iam_item("users/alice/identity.json", &PARTITIONS),
            Some((super::USERS_LIST_KEY, "alice/identity.json"))
        );
        assert_eq!(
            super::route_coalesced_iam_item("policydb/users/alice.json", &PARTITIONS),
            Some((super::POLICY_DB_USERS_LIST_KEY, "alice.json"))
        );
        assert_eq!(
            super::route_coalesced_iam_item("service-accounts/sa1/identity.json", &PARTITIONS),
            Some((super::SVC_ACC_LIST_KEY, "sa1/identity.json"))
        );
        assert_eq!(super::route_coalesced_iam_item("policydb/service-accounts/sa1.json", &PARTITIONS), None);
    }
}
