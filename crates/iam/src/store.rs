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

pub mod object;

use crate::cache::Cache;
use crate::error::Result;
use crate::storage_api::local_edit_stamp;
use rustfs_policy::{
    auth::{ACCOUNT_OFF, UserIdentity},
    policy::{Policy, PolicyDoc, canonical_policy_json},
};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::collections::{BTreeSet, HashMap, HashSet};
use time::OffsetDateTime;

pub(crate) enum WriteOrder {
    Write(OffsetDateTime),
    /// A replicated edit is older than the record, which stays. Holds the time of the record.
    Superseded(OffsetDateTime),
}

/// Decides, under the lock of the record, whether a write goes ahead and with which stamp. The sites agree on a record
/// by its time: a replicated edit (`source`) was judged before the lock was held, and an edit made here has to be later
/// than what it replaces, also if that came from a site whose clock is ahead.
pub(crate) fn order_write(stored: Option<OffsetDateTime>, source: Option<OffsetDateTime>) -> WriteOrder {
    match (stored, source) {
        (Some(stored), Some(source)) if source < stored => WriteOrder::Superseded(stored),
        (_, Some(source)) => WriteOrder::Write(source),
        (stored, None) => WriteOrder::Write(local_edit_stamp(stored)),
    }
}

/// [`order_write`] for a record that sites always send whole, like a policy. Two sites can give different edits of it the same
/// time, see [`local_edit_stamp`], and each of them receives the edit of the other one. Then `stored_wins` tells whether the
/// stored content comes out ahead, by a rule that has the same result on every site. What takes rights away wins.
///
/// This is not for the fields of a user or service account. A change can name some of them and dates the whole record, so a
/// site that missed an earlier change has an old secret under the same time, and has to take the one that arrives. Their
/// status is the exception: of two with the same time, disabled stays.
pub(crate) fn order_edit(
    stored: Option<OffsetDateTime>,
    source: Option<OffsetDateTime>,
    stored_wins: impl FnOnce() -> bool,
) -> WriteOrder {
    let order = order_write(stored, source);
    if let WriteOrder::Write(at) = order
        && source.is_some()
        && stored == source
        && stored_wins()
    {
        return WriteOrder::Superseded(at);
    }
    order
}

/// The time of the groups that lose a member because a user was deleted at `deleted_at`. That is ahead of the clock if a record
/// of the user came from a site whose clock is. The groups must not follow it, or the peers ignore what administrators remove
/// from them until then. The second of leeway gives the groups the same time on sites whose clocks differ slightly.
pub(crate) fn member_loss_stamp(deleted_at: OffsetDateTime) -> OffsetDateTime {
    deleted_at.min(OffsetDateTime::now_utc() + time::Duration::SECOND)
}

/// What decides between two policy mappings that have the same time: the greater one stays. None at all wins.
pub fn mapping_rank(policies: &str) -> (bool, BTreeSet<&str>) {
    let names: BTreeSet<&str> = policies.split(',').map(str::trim).filter(|name| !name.is_empty()).collect();
    (names.is_empty(), names)
}

fn policy_rank(policy: &Policy) -> Option<Vec<u8>> {
    serde_json::to_value(policy).ok().map(canonical_policy_json)
}

/// A record whose name can be used again after it was deleted.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum DeletedRecord {
    Policy(String),
    User(String),
    ServiceAccount(String),
    Group(String),
}

/// The document that is stored after an edit of `stored`, and whether that has to be written. An edit made here is later than
/// `deleted_at`, the time at which an earlier policy of this name was deleted.
pub(crate) fn apply_policy_edit(
    stored: Option<PolicyDoc>,
    policy: Policy,
    source: Option<OffsetDateTime>,
    deleted_at: Option<OffsetDateTime>,
) -> (PolicyDoc, bool) {
    let deleted_at = deleted_at.filter(|_| source.is_none());
    let Some(mut doc) = stored else {
        return (PolicyDoc::new_at(policy, source.unwrap_or_else(|| local_edit_stamp(deleted_at))), true);
    };
    match order_edit(doc.update_date.max(deleted_at), source, || {
        policy_rank(&doc.policy) > policy_rank(&policy)
    }) {
        WriteOrder::Write(updated_at) => {
            doc.update_at(policy, updated_at);
            (doc, true)
        }
        WriteOrder::Superseded(_) => (doc, false),
    }
}

/// What became of a write of a regular user.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RegularUserWrite {
    Written {
        updated_at: OffsetDateTime,
        secret_changed: bool,
    },
    /// The record is newer than the replicated edit and stays. Holds the time of the record.
    Superseded(OffsetDateTime),
}

/// A backend-owned transaction for one named group. Persistence must fail if its lock is lost.
#[async_trait::async_trait]
pub trait GroupEdit: Send + Sync {
    async fn save(&self, group: &GroupInfo) -> Result<()>;
    /// Verify changed memberships against their observed owners before saving.
    async fn save_with_cache(&self, group: &GroupInfo, _cache: &Cache) -> Result<()> {
        self.save(group).await
    }
    /// Remove the policy mapping, then the group record, after the caller verified emptiness.
    async fn delete_empty(&self) -> Result<()>;
}

/// A single operation on an existing group. Empty membership changes are invalid.
pub enum GroupChange {
    AddMembers(Vec<String>),
    RemoveMembers(Vec<String>),
    /// Apply one batch item atomically. Its two lists must contain 1–100 distinct users in total.
    ModifyMembers {
        add: Vec<String>,
        remove: Vec<String>,
    },
    SetEnabled(bool),
}

/// Group data and the storage generation read from the same object. A legacy
/// record without a generation can be displayed, but not conditionally changed.
pub struct GroupRecord {
    pub group: GroupInfo,
    pub revision: Option<[u8; 16]>,
}

/// Current storage state of the cached references to one regular user.
pub struct CachedOwnerReferences {
    pub(crate) before: crate::cache::CacheState,
    pub(crate) groups: HashSet<String>,
    pub(crate) services: Vec<(String, Option<UserIdentity>)>,
}

#[async_trait::async_trait]
pub trait Store: Clone + Send + Sync + 'static {
    fn has_watcher(&self) -> bool;

    /// Shared stores coordinate account and reference edits across IAM instances.
    fn distributed(&self) -> bool {
        false
    }
    async fn save_iam_config<Item: Serialize + Send>(&self, item: Item, path: impl AsRef<str> + Send) -> Result<()>;
    async fn load_iam_config<Item: DeserializeOwned>(&self, path: impl AsRef<str> + Send) -> Result<Item>;
    /// Only confirmed storage absence may return ConfigNotFound. Corrupt or
    /// undecryptable objects must remain errors, especially for revocations.
    async fn load_iam_config_strict<Item: DeserializeOwned>(&self, _path: impl AsRef<str> + Send) -> Result<Item> {
        Err(crate::error::Error::IamSysNotInitialized)
    }
    async fn delete_iam_config(&self, path: impl AsRef<str> + Send) -> Result<()>;

    async fn save_user_identity(&self, name: &str, user_type: UserType, item: UserIdentity, ttl: Option<usize>) -> Result<()>;
    /// Publish a service or temporary identity, checking the observed parent
    /// and any prior service identity before a shared backend accepts the write.
    async fn save_derived_identity(
        &self,
        name: &str,
        kind: UserType,
        identity: UserIdentity,
        _cache: &Cache,
        _previous: Option<&UserIdentity>,
    ) -> Result<()> {
        self.save_user_identity(name, kind, identity, None).await
    }
    /// Read the authoritative identity and its opaque storage revision. Only confirmed absence yields None.
    async fn regular_user_revision(&self, _name: &str) -> Result<Option<(UserIdentity, String)>> {
        Err(crate::error::Error::IAMActionNotAllowed)
    }
    /// Commit only against the revision just read, or create only if absent. Never retry a stale edit.
    /// Delegation-capable backends also replace the separate plugin owner epoch atomically,
    /// without changing the caller-selected STS generation.
    async fn save_regular_user_revision(&self, _name: &str, _item: &UserIdentity, _revision: Option<&str>) -> Result<()> {
        Err(crate::error::Error::IAMActionNotAllowed)
    }
    /// Persist the secret and its generation in a single conditional write. A same-secret
    /// upsert preserves sessions, including those predating generation tracking.
    ///
    /// `source` is the time of a replicated edit, `None` for an edit made here. The record on disk decides about the
    /// order, and `item` gets the resulting stamp. An edit made here is also later than the time that `item` comes with: an
    /// earlier user of this name may have been deleted then.
    async fn upsert_regular_user(
        &self,
        name: &str,
        item: &mut UserIdentity,
        source: Option<OffsetDateTime>,
        allow_status_change: bool,
    ) -> Result<RegularUserWrite> {
        self.upsert_observed_user(name, item, source, allow_status_change, None).await
    }

    /// An observed absence permits creation only. A cached owner that has
    /// since been removed or replaced cannot authorize a stale legacy update.
    async fn upsert_observed_user(
        &self,
        name: &str,
        item: &mut UserIdentity,
        source: Option<OffsetDateTime>,
        allow_status_change: bool,
        observed: Option<Option<&UserIdentity>>,
    ) -> Result<RegularUserWrite> {
        let current = self.regular_user_revision(name).await?;
        let previous = current.as_ref().map(|(user, _)| user);
        let stored_at = previous.and_then(|user| user.update_at);
        let deleted_at = item.update_at.filter(|_| source.is_none());
        let updated_at = match order_write(stored_at.max(deleted_at), source) {
            WriteOrder::Write(updated_at) => updated_at,
            WriteOrder::Superseded(stored) => return Ok(RegularUserWrite::Superseded(stored)),
        };
        if let Some(observed) = observed {
            match (observed, previous) {
                (None, Some(_)) => return Err(crate::error::Error::AccessKeyAlreadyExists),
                (Some(old), Some(now)) if old.sts_generation == now.sts_generation => {}
                (None, None) => {}
                _ => return Err(crate::error::Error::UserRevisionMismatch),
            }
        }
        item.update_at = Some(updated_at);
        if previous.is_some_and(|user| !allow_status_change && user.credentials.status != item.credentials.status) {
            return Err(crate::error::Error::IAMActionNotAllowed);
        }
        // With equal times the record that arrives is taken, see `order_edit`. Only a disabled user stays disabled.
        if source.is_some() && stored_at == source && previous.is_some_and(|user| user.credentials.status == ACCOUNT_OFF) {
            item.credentials.status = ACCOUNT_OFF.to_owned();
        }
        let changed = previous.is_some_and(|user| user.credentials.secret_key != item.credentials.secret_key);
        item.sts_generation = match previous {
            Some(user) if !changed => user.sts_generation,
            _ => Some(rand::random()),
        };
        self.save_regular_user_revision(name, item, current.as_ref().map(|(_, revision)| revision.as_str()))
            .await?;
        Ok(RegularUserWrite::Written {
            updated_at,
            secret_changed: changed,
        })
    }

    /// Create a regular identity or replace one without changing its durable status.
    async fn save_regular_user_preserving_status(&self, name: &str, item: &UserIdentity) -> Result<bool> {
        let written = self
            .upsert_regular_user(name, &mut item.clone(), item.update_at, false)
            .await?;
        Ok(matches!(
            written,
            RegularUserWrite::Written {
                secret_changed: true,
                ..
            }
        ))
    }
    /// Backends that own the durable cascade must also handle single-node
    /// deletions themselves. Notifications may only invalidate local state.
    fn owns_user_cascade(&self) -> bool {
        self.distributed()
    }

    /// Resolve cached memberships and service accounts when a peer learns
    /// about a replacement before receiving the prior deletion.
    async fn load_cached_owner_references(&self, _name: &str, _cache: &Cache) -> Result<CachedOwnerReferences> {
        Err(crate::error::Error::IAMActionNotAllowed)
    }

    /// Cascade a legacy regular user deletion under the owner lock. A checked
    /// cache miss (Some(None)) must never authorize deletion of a live owner.
    /// A retry after a partial commit may finish only the same generation.
    async fn delete_shared_user(&self, name: &str, observed: Option<Option<&UserIdentity>>) -> Result<()> {
        self.delete_shared_user_at(name, observed, None, None).await.map(|_| ())
    }

    /// [`Self::delete_shared_user`] that returns the time of the deletion, and the time that the groups got which lose the
    /// user. A group with a later time keeps that.
    ///
    /// For a replicated deletion the first is `source`, the time at its source. A deletion made here is later than all
    /// records that it removes, also than `removed_at`, the last change of those that the caller knows. A peer keeps what is
    /// newer than the deletion. The groups take the time of the deletion as far as [`member_loss_stamp`] lets them: the local
    /// clock would make them newer than changes that the source made to them after the deletion and that arrive next.
    async fn delete_shared_user_at(
        &self,
        _name: &str,
        _observed: Option<Option<&UserIdentity>>,
        _source: Option<OffsetDateTime>,
        _removed_at: Option<OffsetDateTime>,
    ) -> Result<(OffsetDateTime, OffsetDateTime)> {
        Err(crate::error::Error::IAMActionNotAllowed)
    }

    async fn delete_user_identity(&self, name: &str, user_type: UserType) -> Result<()>;
    /// Read the authoritative service-account identity and its opaque storage revision.
    /// Only confirmed absence yields `None`; corrupt, undecryptable, or malformed records remain errors.
    async fn service_account_revision(&self, _name: &str) -> Result<Option<(UserIdentity, String)>> {
        Err(crate::error::Error::IamSysNotInitialized)
    }
    /// Delete a service account only if its authoritative identity still matches `revision`,
    /// deleting any pre-existing mapped policy afterward only if its revision still matches.
    async fn delete_service_account_revision(&self, _name: &str, _revision: &str) -> Result<()> {
        Err(crate::error::Error::IamSysNotInitialized)
    }
    async fn load_user_identity(&self, name: &str, user_type: UserType) -> Result<UserIdentity>;

    /// Read an enabled regular owner's (plugin epoch, identity revision) from authoritative storage.
    /// Never initialize or rebind missing state here. Every regular identity write replaces the epoch,
    /// independently of STS generation. Backends without this contract reject delegation.
    async fn plugin_delegation_owner_revision(&self, _name: &str) -> Result<(String, String)> {
        Err(crate::error::Error::IamSysNotInitialized)
    }

    /// Authenticate the actual request signing secret against the authoritative regular owner,
    /// then return its (plugin epoch, identity revision) from the same atomic record.
    /// May initialize a missing legacy epoch using exact-revision CAS, preserving STS generation.
    /// Never adopt a different epoch after that CAS or retry against a concurrent identity edit.
    async fn authenticate_plugin_delegation_owner(&self, _name: &str, _signing_secret: &str) -> Result<(String, String)> {
        Err(crate::error::Error::IamSysNotInitialized)
    }

    async fn load_user(&self, name: &str, user_type: UserType, m: &mut HashMap<String, UserIdentity>) -> Result<()>;
    async fn load_users(&self, user_type: UserType, m: &mut HashMap<String, UserIdentity>) -> Result<()>;
    async fn load_secret_key(&self, name: &str, user_type: UserType) -> Result<String>;

    /// Serialize edits to this group across all writers sharing the backend, then read its
    /// durable state. Only confirmed absence yields `None`. Keep the returned guard through
    /// save/delete and local cache publication; dropping it releases the transaction lock.
    async fn begin_group_edit(&self, _name: &str) -> Result<(Box<dyn GroupEdit>, Option<GroupInfo>)> {
        Err(crate::error::Error::other("backend does not support serialized group edits"))
    }
    /// Load a group and its durable revision together. Policy bindings live in a separate record.
    async fn group_record(&self, _name: &str) -> Result<GroupRecord> {
        Err(crate::error::Error::other("backend does not support group revisions"))
    }
    /// Exclude both group edits and direct object rewrites from this read through publication.
    async fn begin_group_update(&self, _name: &str) -> Result<(Box<dyn GroupEdit>, GroupRecord)> {
        Err(crate::error::Error::other("backend does not support conditional group edits"))
    }
    async fn save_group_info(&self, name: &str, item: GroupInfo) -> Result<()>;
    async fn delete_group_info(&self, name: &str) -> Result<()>;
    async fn load_group(&self, name: &str, m: &mut HashMap<String, GroupInfo>) -> Result<()>;
    async fn load_groups(&self, m: &mut HashMap<String, GroupInfo>) -> Result<()>;

    async fn save_policy_doc(&self, name: &str, item: PolicyDoc) -> Result<()>;
    /// Write `policy` unless the stored document is newer than the replicated edit `source`, and return the document that
    /// is stored then. A shared backend decides under a lock that all its nodes take. `cached` stands in for a stored
    /// document that cannot be decoded, and for an edit made here also for one that cannot be read. See [`apply_policy_edit`]
    /// for `deleted_at`.
    async fn edit_policy_doc(
        &self,
        name: &str,
        policy: Policy,
        source: Option<OffsetDateTime>,
        deleted_at: Option<OffsetDateTime>,
        cached: Option<&PolicyDoc>,
    ) -> Result<PolicyDoc> {
        let stored = self.load_policy(name).await.ok().or_else(|| cached.cloned());
        let (doc, changed) = apply_policy_edit(stored, policy, source, deleted_at);
        if changed {
            self.save_policy_doc(name, doc.clone()).await?;
        }
        Ok(doc)
    }
    async fn delete_policy_doc(&self, name: &str) -> Result<()>;
    /// [`Self::delete_policy_doc`] that returns when the removed document was last changed. A shared backend reads that under
    /// the lock that it deletes under.
    async fn take_policy_doc(&self, name: &str) -> Result<Option<OffsetDateTime>> {
        let removed_at = self.load_policy(name).await.ok().and_then(|doc| doc.update_date);
        self.delete_policy_doc(name).await.map(|()| removed_at)
    }
    /// [`Self::delete_policy_doc`] for a replicated deletion made at `deleted_at`. `false` if the stored document is newer
    /// and stays, decided in the same way as in [`Self::edit_policy_doc`].
    async fn delete_policy_doc_at(&self, name: &str, deleted_at: OffsetDateTime) -> Result<bool> {
        let stored = self.load_policy(name).await?;
        if matches!(order_write(stored.update_date, Some(deleted_at)), WriteOrder::Superseded(_)) {
            return Ok(false);
        }
        self.delete_policy_doc(name).await.map(|()| true)
    }
    async fn load_policy(&self, name: &str) -> Result<PolicyDoc>;
    async fn load_policy_doc(&self, name: &str, m: &mut HashMap<String, PolicyDoc>) -> Result<()>;
    async fn load_policy_docs(&self, m: &mut HashMap<String, PolicyDoc>) -> Result<()>;

    async fn save_mapped_policy(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        item: MappedPolicy,
        ttl: Option<usize>,
    ) -> Result<()>;
    /// The stored mapping. That includes a detached one: its empty record grants nothing, but keeps the time that an older
    /// attachment is judged by.
    async fn stored_mapping(&self, name: &str, kind: UserType, group: bool) -> Result<Option<MappedPolicy>> {
        let mut stored = HashMap::new();
        match self.load_mapped_policy(name, kind, group, &mut stored).await {
            Ok(()) => Ok(stored.remove(name)),
            Err(err) if crate::error::is_err_no_such_policy(&err) => Ok(None),
            Err(err) => Err(err),
        }
    }
    /// When [`Self::stored_mapping`] was last changed.
    async fn mapping_updated_at(&self, name: &str, kind: UserType, group: bool) -> Result<Option<OffsetDateTime>> {
        let stored = self.stored_mapping(name, kind, group).await?;
        Ok(stored.map(|mapping| mapping.update_at))
    }
    /// Check the cached owner and assignment against durable state on shared storage.
    async fn publish_mapping(
        &self,
        name: &str,
        kind: UserType,
        group: bool,
        mapping: MappedPolicy,
        _cache: &Cache,
    ) -> Result<()> {
        if kind == UserType::Reg && mapping.policies.is_empty() {
            self.clear_regular_binding(name, group, mapping.update_at).await
        } else {
            self.save_mapped_policy(name, kind, group, mapping, None).await
        }
    }

    /// Remove a direct assignment without removing the principal itself.
    async fn clear_regular_binding(&self, name: &str, is_group: bool, _updated_at: OffsetDateTime) -> Result<()> {
        self.delete_mapped_policy(name, UserType::Reg, is_group).await
    }
    async fn delete_mapped_policy(&self, name: &str, user_type: UserType, is_group: bool) -> Result<()>;
    async fn load_mapped_policy(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        m: &mut HashMap<String, MappedPolicy>,
    ) -> Result<()>;
    async fn load_mapped_policies(
        &self,
        user_type: UserType,
        is_group: bool,
        m: &mut HashMap<String, MappedPolicy>,
    ) -> Result<()>;

    async fn load_all(&self, cache: &Cache) -> Result<()>;

    /// Total drives in the underlying storage cluster (0 for in-memory/test stores).
    fn total_cluster_drives(&self) -> usize {
        0
    }

    /// Stored, case-sensitive bucket tags for OPA. A confirmed missing or untagged
    /// bucket has an empty map; unavailable metadata must return an error.
    async fn load_bucket_tags(&self, _bucket: &str) -> Result<HashMap<String, String>> {
        Err(crate::error::Error::other("bucket tag lookup is unavailable for this IAM store"))
    }

    // Lock-free variants used by the cross-node notification handlers.
    //
    // Notification-path cache refreshes are asynchronous, best-effort, and
    // already tolerate stale values (the periodic reload converges them), so
    // they must not depend on the node-counted namespace-lock quorum — the
    // same rationale as the lock-free bootstrap `load_all` (rustfs#4304;
    // MinIO's readConfig takes no distributed lock either). The defaults
    // forward to the locked variants so existing `Store` implementations
    // (including test mocks) keep their behavior; `ObjectStore` overrides
    // them with lock-free reads.
    async fn load_user_no_lock(&self, name: &str, user_type: UserType, m: &mut HashMap<String, UserIdentity>) -> Result<()> {
        self.load_user(name, user_type, m).await
    }
    async fn load_group_no_lock(&self, name: &str, m: &mut HashMap<String, GroupInfo>) -> Result<()> {
        self.load_group(name, m).await
    }
    async fn load_policy_doc_no_lock(&self, name: &str, m: &mut HashMap<String, PolicyDoc>) -> Result<()> {
        self.load_policy_doc(name, m).await
    }
    async fn load_mapped_policy_no_lock(
        &self,
        name: &str,
        user_type: UserType,
        is_group: bool,
        m: &mut HashMap<String, MappedPolicy>,
    ) -> Result<()> {
        self.load_mapped_policy(name, user_type, is_group, m).await
    }
}

#[derive(Debug, PartialEq, Eq, Clone, Copy)]
pub enum UserType {
    Svc,
    Sts,
    Reg,
    None,
}

impl UserType {
    pub fn prefix(&self) -> &'static str {
        match self {
            UserType::Svc => "service-accounts/",
            UserType::Sts => "sts/",
            UserType::Reg => "users/",
            UserType::None => "",
        }
    }
    pub fn to_u64(&self) -> u64 {
        match self {
            UserType::Svc => 1,
            UserType::Sts => 2,
            UserType::Reg => 3,
            UserType::None => 0,
        }
    }

    pub fn from_u64(u64: u64) -> Option<Self> {
        match u64 {
            1 => Some(UserType::Svc),
            2 => Some(UserType::Sts),
            3 => Some(UserType::Reg),
            0 => Some(UserType::None),
            _ => None,
        }
    }
}

/// Encode a [`UserType`] as the site-replication wire value for
/// `SRPolicyMapping.userType` / `SRCredInfo.iamUserType`.
///
/// The wire uses MinIO's `IAMUserType` table (cmd/iam.go):
///
/// | wire | MinIO meaning |
/// |------|---------------|
/// | -1   | unknown       |
/// | 0    | regUser       |
/// | 1    | stsUser       |
/// | 2    | svcUser       |
///
/// This is deliberately distinct from the internal encoding
/// [`UserType::to_u64`]/[`UserType::from_u64`] (None=0, Svc=1, Sts=2, Reg=3),
/// which is used by intra-cluster node RPC and must never change (a rolling
/// restart mixes old and new nodes on that RPC). Do not "unify" the two
/// tables: internal values on the SR wire mislabel users on MinIO peers.
///
/// Group mappings always encode as 0: MinIO routes group mappings by the
/// `isGroup` flag (userType is effectively ignored), and pre-fix RustFS peers
/// sent 0 for groups, so 0 is the one value every peer generation accepts.
pub fn sr_wire_user_type(user_type: UserType, is_group: bool) -> i64 {
    if is_group {
        return 0;
    }
    match user_type {
        UserType::Reg | UserType::None => 0,
        UserType::Sts => 1,
        UserType::Svc => 2,
    }
}

/// Decode a site-replication wire `userType` value (see [`sr_wire_user_type`]
/// for the table) into a [`UserType`].
///
/// - `-1` (MinIO unknown, sent for group mappings) maps to [`UserType::None`];
///   `policy_db_set` routes group items by `is_group`, and for non-group items
///   `None` shares the users prefix with `Reg`.
/// - `3` is a permanent alias for [`UserType::Reg`]: pre-fix RustFS peers sent
///   the internal encoding (`Reg.to_u64() == 3`) on the wire. Keep it forever
///   for mixed-version site replication; do not remove.
/// - Anything else is unknown and rejected (`None`), so callers fail closed.
pub fn user_type_from_sr_wire(v: i64) -> Option<UserType> {
    match v {
        -1 => Some(UserType::None),
        0 => Some(UserType::Reg),
        1 => Some(UserType::Sts),
        2 => Some(UserType::Svc),
        3 => Some(UserType::Reg),
        _ => None,
    }
}

#[derive(Serialize, Deserialize, Clone)]
pub struct MappedPolicy {
    pub version: i64,
    /// policy, legacy: policies. Serialize as policy.
    #[serde(rename = "policy", alias = "policies")]
    pub policies: String,
    /// updatedAt (RFC3339), legacy: update_at. Serialize as updatedAt.
    #[serde(rename = "updatedAt", alias = "update_at", with = "rustfs_policy::serde_datetime")]
    pub update_at: OffsetDateTime,
}

impl Default for MappedPolicy {
    fn default() -> Self {
        Self {
            version: 0,
            policies: "".to_owned(),
            update_at: OffsetDateTime::now_utc(),
        }
    }
}

impl MappedPolicy {
    pub fn new(policy: &str) -> Self {
        Self {
            version: 1,
            policies: policy.to_owned(),
            update_at: OffsetDateTime::now_utc(),
        }
    }

    pub fn to_slice(&self) -> Vec<String> {
        self.policies
            .split(",")
            .filter(|v| !v.trim().is_empty())
            .map(|v| v.to_string())
            .collect()
    }

    pub fn policy_set(&self) -> HashSet<String> {
        self.policies
            .split(",")
            .filter(|v| !v.trim().is_empty())
            .map(|v| v.to_string())
            .collect()
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, Default)]
pub struct GroupInfo {
    pub version: i64,
    pub status: String,
    pub members: Vec<String>,
    /// updatedAt (RFC3339), legacy: update_at. Serialize as updatedAt.
    #[serde(
        rename = "updatedAt",
        alias = "update_at",
        default,
        with = "rustfs_policy::serde_datetime::option"
    )]
    pub update_at: Option<OffsetDateTime>,
}

impl GroupInfo {
    pub fn new(members: Vec<String>) -> Self {
        Self {
            version: 1,
            status: "enabled".to_owned(),
            members,
            update_at: Some(OffsetDateTime::now_utc()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{GroupInfo, MappedPolicy, UserType, sr_wire_user_type, user_type_from_sr_wire};

    /// Site-replication inbound decode of `SRPolicyMapping.userType` must
    /// follow MinIO IAMUserType wire semantics (cmd/iam.go): stsUser = 1.
    /// The internal `UserType::from_u64` table maps 1 to Svc — reusing it at
    /// the SR boundary lands federated STS mappings under the wrong prefix
    /// and silently drops their effect.
    #[test]
    fn sr_inbound_decodes_minio_sts_wire_value_as_sts() {
        assert_eq!(user_type_from_sr_wire(1), Some(UserType::Sts));
    }

    /// Wire-constant contract: literal MinIO IAMUserType values (cmd/iam.go).
    /// WARNING: these literals are the cross-vendor wire format. Never "tidy"
    /// them to match `UserType::to_u64`/`from_u64` — that internal table
    /// (None=0, Svc=1, Sts=2, Reg=3) belongs to intra-cluster node RPC only.
    #[test]
    fn sr_wire_decode_matches_minio_iam_user_type_table() {
        assert_eq!(user_type_from_sr_wire(-1), Some(UserType::None)); // MinIO unknown (group mappings)
        assert_eq!(user_type_from_sr_wire(0), Some(UserType::Reg)); // MinIO regUser
        assert_eq!(user_type_from_sr_wire(1), Some(UserType::Sts)); // MinIO stsUser
        assert_eq!(user_type_from_sr_wire(2), Some(UserType::Svc)); // MinIO svcUser
        // Permanent alias: pre-fix RustFS peers sent internal Reg=3 on the wire.
        assert_eq!(user_type_from_sr_wire(3), Some(UserType::Reg));
        // Unknown values fail closed.
        assert_eq!(user_type_from_sr_wire(4), None);
        assert_eq!(user_type_from_sr_wire(-2), None);
    }

    /// Wire-constant contract for the outbound direction.
    #[test]
    fn sr_wire_encode_matches_minio_iam_user_type_table() {
        assert_eq!(sr_wire_user_type(UserType::Reg, false), 0); // MinIO regUser
        assert_eq!(sr_wire_user_type(UserType::Sts, false), 1); // MinIO stsUser
        assert_eq!(sr_wire_user_type(UserType::Svc, false), 2); // MinIO svcUser
        assert_eq!(sr_wire_user_type(UserType::None, false), 0);
        // Group mappings always go out as 0 — the value both MinIO (routes by
        // isGroup) and pre-fix RustFS peers accept.
        for ut in [UserType::Reg, UserType::Sts, UserType::Svc, UserType::None] {
            assert_eq!(sr_wire_user_type(ut, true), 0);
        }
    }

    /// Mixed-version matrix: every value a peer generation can emit decodes to
    /// a `UserType` the receiver stores correctly.
    #[test]
    fn sr_wire_round_trip_covers_old_rustfs_and_minio_peers() {
        // Old RustFS outbound: user mappings as internal Reg=3, groups as 0.
        assert_eq!(user_type_from_sr_wire(3), Some(UserType::Reg));
        assert_eq!(user_type_from_sr_wire(0), Some(UserType::Reg));
        // New RustFS outbound decodes on its own kind (self round-trip).
        for (ut, is_group) in [
            (UserType::Reg, false),
            (UserType::Sts, false),
            (UserType::Svc, false),
            (UserType::None, true),
        ] {
            assert!(user_type_from_sr_wire(sr_wire_user_type(ut, is_group)).is_some());
        }
        // Internal RPC encoding is untouched (rolling-restart contract).
        assert_eq!(UserType::None.to_u64(), 0);
        assert_eq!(UserType::Svc.to_u64(), 1);
        assert_eq!(UserType::Sts.to_u64(), 2);
        assert_eq!(UserType::Reg.to_u64(), 3);
        assert_eq!(UserType::from_u64(1), Some(UserType::Svc));
    }

    /// uses RFC3339 for updatedAt. MappedPolicy must serialize as RFC3339.
    #[test]
    fn test_mapped_policy_timestamps_serialize_as_rfc3339() {
        let mp = MappedPolicy::new("readwrite");
        let json = serde_json::to_string(&mp).expect("serialize");
        assert!(json.contains('T'), "MappedPolicy updatedAt should be RFC3339; got: {}", json);
        assert!(
            json.contains('Z') || json.contains("+00:00"),
            "MappedPolicy updatedAt should be RFC3339; got: {}",
            json
        );
    }

    /// Deserialize MappedPolicy from JSON (RFC3339 updatedAt).
    #[test]
    fn test_mapped_policy_deserialize_minio_style_rfc3339() {
        let minio_style = r#"{"version":1,"policy":"readwrite","updatedAt":"2025-03-07T12:00:00Z"}"#;
        let mp: MappedPolicy = serde_json::from_str(minio_style).expect("deserialize");
        assert_eq!(mp.policies, "readwrite");
    }

    /// GroupInfo updatedAt: uses RFC3339.
    #[test]
    fn test_group_info_timestamps_serialize_as_rfc3339() {
        let g = GroupInfo::new(vec!["u1".to_string()]);
        let json = serde_json::to_string(&g).expect("serialize");
        assert!(json.contains('T'), "GroupInfo updatedAt should be RFC3339; got: {}", json);
    }

    /// Deserialize GroupInfo from JSON (RFC3339 updatedAt).
    #[test]
    fn test_group_info_deserialize_minio_style_rfc3339() {
        let minio_style = r#"{"version":1,"status":"enabled","members":["u1"],"updatedAt":"2025-03-07T12:00:00Z"}"#;
        let g: GroupInfo = serde_json::from_str(minio_style).expect("deserialize");
        assert_eq!(g.members, ["u1"]);
        assert!(g.update_at.is_some());
    }
}
