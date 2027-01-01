// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A reference is published under the namespace lock of the referenced
//! identity. Group edits take their transaction first. Multiple identities
//! and policy documents are always locked in name order.

use super::{
    Cache, Error, GroupInfo, HTTPPreconditions, IAM_CONFIG_GROUPS_PREFIX, IAM_CONFIG_SERVICE_ACCOUNTS_PREFIX,
    IAM_CONFIG_STS_PREFIX, IAM_GROUP_MEMBERS_FILE, IAM_IDENTITY_FILE, IamObjectOptions, IamStorageError, IamStore, LoadMode,
    MappedPolicy, ObjectStore, Result, UserIdentity, UserType, WriteCommitGuard, get_mapped_policy_path, get_user_identity_path,
    read_config_preserve_empty_with_metadata_opts, save_iam_config_with_opts, validate_iam_record_name,
};
use super::{IamObjectInfo, NamespaceLocking, ObjectOperations, get_lock_acquire_timeout, user_edit::UserEdit};
use crate::cache::CacheState;
use crate::error::is_err_undecodable;
use crate::mfa::store::{EnrollmentRevision, admin_enrollment_with_revision, read_enrollment_with_opts, record_path};
use crate::storage_api::local_edit_stamp;
use crate::store::{CachedOwnerReferences, Store as _, member_loss_stamp};
use crate::sys::SITE_REPLICATOR_SERVICE_ACCOUNT;
use rustfs_policy::policy::default::DEFAULT_POLICIES;
use std::collections::{BTreeSet, HashSet};
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, DropGuard};

const EVENT_USER_REMOVAL: &str = "iam.user.removal";

#[cfg(test)]
pub(crate) struct OwnerReadPause {
    pub read: tokio::sync::oneshot::Sender<()>,
    pub resume: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(test)]
tokio::task_local! {
    pub(crate) static FAIL_MFA_CLEANUP: bool;
    pub(crate) static PAUSE_OWNER_READ: std::cell::Cell<Option<OwnerReadPause>>;
}

pub(crate) fn distributed(api: &IamStore) -> bool {
    api.instance_endpoint_snapshot().is_some_and(|pools| {
        pools
            .0
            .iter()
            .any(|pool| pool.endpoints.as_ref().iter().any(|endpoint| !endpoint.is_local))
    })
}

pub(crate) fn fence(opts: &mut IamObjectOptions, guard: &WriteCommitGuard) -> Result<()> {
    if guard.is_lock_lost() {
        return Err(Error::other("IAM reference lock lost"));
    }
    opts.add_namespace_lock_lost_signal(
        guard
            .lock_lost_signal()
            .ok_or_else(|| Error::other("missing IAM reference fence"))?,
    );
    Ok(())
}

// Keep the bounded store walk live only while the caller needs more
// records. A failed check or an early rejection must cancel its producer.
struct ReferenceWalk {
    entries: mpsc::Receiver<super::StringOrErr>,
    leaf: &'static str,
    _stop: DropGuard,
}

impl ReferenceWalk {
    async fn next(&mut self) -> Result<Option<String>> {
        let Some(item) = self.entries.recv().await else {
            return Ok(None);
        };
        if let Some(err) = item.err {
            return Err(err);
        }
        let item = item.item.ok_or_else(|| Error::other("missing IAM reference path"))?;
        let (name, file) = item.split_once('/').ok_or(Error::InvalidArgument)?;
        validate_iam_record_name(name)?;
        if file != self.leaf {
            return Err(Error::InvalidArgument);
        }
        Ok(Some(name.to_owned()))
    }
}

// A rewrite with identical bytes can reuse the ETag. A cascade must also
// match the physical generation obtained while checking ownership.
#[derive(PartialEq, Eq)]
struct ReferenceRevision {
    generation: [u8; 16],
    etag: String,
}

impl ReferenceRevision {
    fn read(info: IamObjectInfo) -> Result<Self> {
        let generation = info
            .data_dir
            .filter(|id| !id.is_nil())
            .ok_or(Error::UserRevisionMismatch)?
            .into_bytes();
        let etag = info
            .etag
            .filter(|tag| !tag.is_empty() && tag != "*")
            .ok_or(Error::UserRevisionMismatch)?;
        Ok(Self { generation, etag })
    }

    fn require(self, opts: &mut IamObjectOptions) {
        opts.http_preconditions = Some(HTTPPreconditions {
            if_match: Some(self.etag),
            ..Default::default()
        });
    }
}

// A missing regular identity alone cannot authorize removal of a second
// factor. Keep only the two physical generations until both deletes commit.
#[derive(serde::Deserialize, serde::Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct MfaRemoval {
    version: u8,
    user: String,
    identity: [u8; 16],
    enrollment: [u8; 16],
}

impl MfaRemoval {
    fn path(name: &str) -> String {
        format!("{}/mfa/{name}/user-removal.json", super::IAM_CONFIG_ROOT_PREFIX)
    }

    fn validate(&self, name: &str) -> Result<()> {
        if self.version != 1 || self.user != name || self.identity == [0; 16] || self.enrollment == [0; 16] {
            return Err(Error::UserRevisionMismatch);
        }
        Ok(())
    }

    fn matches(&self, identity: Option<[u8; 16]>, enrollment: EnrollmentRevision) -> bool {
        match identity {
            Some(current) => current == self.identity && enrollment == EnrollmentRevision::Stored(self.enrollment),
            None => matches!(enrollment, EnrollmentRevision::Absent) || enrollment == EnrollmentRevision::Stored(self.enrollment),
        }
    }
}

impl ObjectStore {
    // A peer may have missed a legacy removal before a username was reused.
    // Check only its cached grants. Never take a group lock after the parent:
    // membership changes already hold the same parent through publication.
    pub(crate) async fn cached_owner_references(&self, name: &str, cache: &CacheState) -> Result<CachedOwnerReferences> {
        let opts = LoadMode::BootstrapNoLock.read_opts();
        let mut groups = HashSet::new();
        for group in cache.user_group_memberships.get(name).into_iter().flatten() {
            match Self::read_group_record(self.api(), group, &opts).await {
                Ok(record) if record.group.members.iter().any(|member| member == name) => {
                    groups.insert(group.clone());
                }
                Ok(_) | Err(Error::NoSuchGroup(_)) => {}
                Err(error) => return Err(error),
            }
        }
        let mut services = Vec::new();
        for (key, identity) in cache.users.iter() {
            if identity.credentials.parent_user == name && identity.credentials.is_service_account() {
                let current = self
                    .service_record(key, &opts)
                    .await?
                    .filter(|record| record.identity.credentials.parent_user == name)
                    .map(|record| record.identity);
                services.push((key.clone(), current));
            }
        }
        #[cfg(test)]
        if let Ok(Some(pause)) = PAUSE_OWNER_READ.try_with(std::cell::Cell::take) {
            pause.read.send(()).expect("signal completed reference reads");
            pause.resume.await.expect("resume reference publication");
        }
        Ok(CachedOwnerReferences {
            before: cache.clone(),
            groups,
            services,
        })
    }

    // No-lock reads avoid reversing the order of a group transaction or a
    // derived identity write. Hold the parent lock for the definitive check.
    async fn reference_items(&self, prefix: &str, leaf: &'static str) -> ReferenceWalk {
        let cancel = CancellationToken::new();
        let stop = cancel.clone().drop_guard();
        let (tx, entries) = mpsc::channel(100);
        self.list_iam_config_items(prefix, cancel, tx).await;
        ReferenceWalk {
            entries,
            leaf,
            _stop: stop,
        }
    }

    pub(crate) async fn durable_memberships(&self, name: &str) -> Result<Vec<String>> {
        self.dated_memberships(name).await.map(|(groups, _)| groups)
    }

    // Also returns when one of these groups was last changed.
    async fn dated_memberships(&self, name: &str) -> Result<(Vec<String>, Option<time::OffsetDateTime>)> {
        let mut groups = Vec::new();
        let mut changed_at = None;
        let opts = LoadMode::BootstrapNoLock.read_opts();
        let mut walk = self.reference_items(&IAM_CONFIG_GROUPS_PREFIX, IAM_GROUP_MEMBERS_FILE).await;
        while let Some(group) = walk.next().await? {
            let record = Self::read_group_record(self.api(), &group, &opts).await?;
            if record.group.members.iter().any(|member| member == name) {
                changed_at = changed_at.max(record.group.update_at);
                groups.push(group);
            }
        }
        groups.sort_unstable();
        Ok((groups, changed_at))
    }

    pub(crate) async fn ensure_no_references(&self, name: &str) -> Result<()> {
        self.ensure_no_derived_user(name).await?;
        if !self.durable_memberships(name).await?.is_empty() {
            return Err(Error::UserInUse);
        }
        for kind in [UserType::Svc, UserType::Sts] {
            self.visit_child_revisions(name, kind, |_, _, _| Err(Error::UserInUse))
                .await?;
        }
        Ok(())
    }

    // No child can be issued under this parent while the caller holds its
    // identity lock. An independent child removal can still race a listing.
    async fn visit_child_revisions(
        &self,
        name: &str,
        kind: UserType,
        mut visit: impl FnMut(String, &UserIdentity, ReferenceRevision) -> Result<()> + Send,
    ) -> Result<()> {
        let prefix = match kind {
            UserType::Svc => &*IAM_CONFIG_SERVICE_ACCOUNTS_PREFIX,
            UserType::Sts => &*IAM_CONFIG_STS_PREFIX,
            _ => return Err(Error::InvalidArgument),
        };
        let opts = LoadMode::BootstrapNoLock.read_opts();
        let mut walk = self.reference_items(prefix, IAM_IDENTITY_FILE).await;
        while let Some(key) = walk.next().await? {
            let path = get_user_identity_path(&key, kind);
            let (bytes, metadata) = match read_config_preserve_empty_with_metadata_opts(self.api(), &path, &opts).await {
                Ok(value) => value,
                Err(IamStorageError::ConfigNotFound) => continue,
                Err(error) => return Err(error.into()),
            };
            let mut identity: UserIdentity = Self::decode_iam_config_strict(&bytes)?;
            let credentials = &identity.credentials;
            if !credentials.access_key.is_empty() && credentials.access_key != key {
                return Err(Error::InvalidArgument);
            }
            if credentials.parent_user != name || (kind == UserType::Sts && credentials.is_expired()) {
                continue;
            }
            // On disk the claims may be carried only in the signed token.
            if credentials.claims.is_none() && !credentials.session_token.is_empty() {
                identity.credentials.claims = Some(super::extract_jwt_claims_allow_expired(&identity)?);
            }
            if crate::manager::external_derived_identity(&identity, kind) {
                continue;
            }
            if identity
                .credentials
                .claims_or_empty()
                .get("parent")
                .is_some_and(|value| value.as_str() != Some(name))
            {
                return Err(Error::UserRevisionMismatch);
            }
            visit(key, &identity, ReferenceRevision::read(metadata)?)?;
        }
        Ok(())
    }

    // Borrow the exact target lock for the check and the delete. Never use
    // an owner lock to bypass locking another object. Shared writes retain
    // every participating lease signal, including the service identity's.
    async fn lock_removal_target(
        &self,
        path: &str,
        parents: &[&WriteCommitGuard],
    ) -> Result<(IamObjectOptions, WriteCommitGuard)> {
        let api = self.api();
        let lock = api.new_ns_lock(Self::BUCKET_NAME, path).await?;
        let target = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        let mut opts = IamObjectOptions::default();
        let shared = distributed(&api);
        for guard in parents.iter().copied().chain(std::iter::once(&target)) {
            if guard.is_lock_lost() || (shared && guard.lock_lost_signal().is_none()) {
                return Err(Error::UserRevisionMismatch);
            }
            opts.add_write_commit_guard(guard);
        }
        Ok((opts, target))
    }

    async fn remove_mapping(&self, name: &str, kind: UserType, parents: &[&WriteCommitGuard]) -> Result<()> {
        let path = get_mapped_policy_path(name, kind, false);
        let (mut opts, _target) = self.lock_removal_target(&path, parents).await?;
        let (bytes, metadata) = match read_config_preserve_empty_with_metadata_opts(self.api(), &path, &opts).await {
            Ok(record) => record,
            Err(IamStorageError::ConfigNotFound) => return Ok(()),
            Err(error) => return Err(error.into()),
        };
        Self::decode_iam_config_strict::<MappedPolicy>(&bytes)?;
        ReferenceRevision::read(metadata)?.require(&mut opts);
        Box::pin(self.api().delete_object(Self::BUCKET_NAME, &path, opts)).await?;
        Ok(())
    }

    // `made_until` limits the removal to children that are not newer. The
    // replication account belongs to the site and is not removed that way.
    pub(crate) async fn remove_children(
        &self,
        name: &str,
        kind: UserType,
        owner: &UserEdit,
        site: Option<&WriteCommitGuard>,
        made_until: Option<time::OffsetDateTime>,
    ) -> Result<usize> {
        // Finish validating the walk before removing anything. Only retain
        // matching revisions, never all of the cluster's session keys.
        let mut children = Vec::new();
        self.visit_child_revisions(name, kind, |key, identity, revision| {
            if made_until.is_none_or(|until| identity.update_at <= Some(until) && key != SITE_REPLICATOR_SERVICE_ACCOUNT) {
                children.push((key, revision));
            }
            Ok(())
        })
        .await?;
        let mut removed = 0;
        for (key, revision) in children {
            let path = get_user_identity_path(&key, kind);
            let (mut opts, target) = self.lock_removal_target(&path, &[&owner.guard]).await?;
            if let Some(site) = site {
                fence(&mut opts, site)?;
            }
            let (bytes, metadata) = match read_config_preserve_empty_with_metadata_opts(self.api(), &path, &opts).await {
                Ok(record) => record,
                Err(IamStorageError::ConfigNotFound) => continue,
                Err(error) => return Err(error.into()),
            };
            if ReferenceRevision::read(metadata)? != revision {
                return Err(Error::UserRevisionMismatch);
            }
            if kind == UserType::Svc {
                let identity = Self::decode_iam_config_strict::<UserIdentity>(&bytes)?;
                if identity.credentials.parent_user != name {
                    return Err(Error::UserRevisionMismatch);
                }
                // Retire the binding while the exact service record still
                // proves ownership. A failed cleanup remains retryable.
                self.remove_mapping(&key, kind, &[&owner.guard, &target]).await?;
            }
            revision.require(&mut opts);
            Box::pin(self.api().delete_object(Self::BUCKET_NAME, &path, opts)).await?;
            removed += 1;
        }
        Ok(removed)
    }

    // Without the user, `made_until` is the time of the deletion. An account that
    // is newer belongs to a user that is made again, and stays. A mapping never
    // does: it would keep the name in use.
    async fn retire_user_grants(
        &self,
        name: &str,
        owner: &UserEdit,
        transactions: super::initial_access::GroupTransactions,
        groups_at: time::OffsetDateTime,
        made_until: Option<time::OffsetDateTime>,
    ) -> Result<()> {
        let parents = if distributed(&self.api()) {
            std::slice::from_ref(&owner.guard)
        } else {
            &[]
        };
        for (group, mut edit) in transactions.0 {
            let mut current = edit.lock_record(&group).await?.group;
            current.members.retain(|member| member != name);
            // Never backwards: a change older than the last one of the group must stay stale.
            current.update_at = current.update_at.max(Some(groups_at));
            owner.ensure_live()?;
            edit.save_with_parents(&current, parents).await?;
        }
        for kind in [UserType::Svc, UserType::Sts] {
            Box::pin(self.remove_children(name, kind, owner, None, made_until)).await?;
        }
        // STS policies use the parent key, not the individual session key.
        for kind in [UserType::Reg, UserType::Sts] {
            self.remove_mapping(name, kind, &[&owner.guard]).await?;
        }
        Ok(())
    }

    // The intent has its own namespace lock. Fence its conditional writes
    // with both owners without borrowing either lock for the intent path.
    fn intent_options(&self, owner: &UserEdit, factor: &WriteCommitGuard) -> Result<IamObjectOptions> {
        owner.ensure_live()?;
        if factor.is_lock_lost() {
            return Err(Error::UserRevisionMismatch);
        }
        let mut opts = IamObjectOptions::default();
        if distributed(&self.api()) {
            owner.fence(&mut opts)?;
            fence(&mut opts, factor)?;
        }
        Ok(opts)
    }

    async fn clear_removal_intent(&self, path: &str, tag: String, owner: &UserEdit, factor: &WriteCommitGuard) -> Result<()> {
        let mut opts = self.intent_options(owner, factor)?;
        opts.http_preconditions = Some(HTTPPreconditions {
            if_match: Some(tag),
            ..Default::default()
        });
        self.api().delete_object(Self::BUCKET_NAME, path, opts).await?;
        Ok(())
    }

    // With the identity absent, both creation paths can finish a committed
    // deletion. An orphan factor alone never authorizes a reset.
    pub(crate) async fn finish_committed_removal(&self, name: &str, owner: &UserEdit) -> Result<()> {
        let path = MfaRemoval::path(name);
        let Some((intent, tag)) = self.read_iam_record_with_revision::<MfaRemoval>(&path).await? else {
            return Ok(());
        };
        intent.validate(name)?;
        match owner.current(name).await {
            Ok(_) => return Err(Error::AccessKeyAlreadyExists),
            Err(Error::NoSuchUser(_)) => {}
            Err(error) => return Err(error),
        }
        self.ensure_no_derived_user(name).await?;
        let (opts, target) = self.lock_removal_target(&record_path(name), &[&owner.guard]).await?;
        let (_, enrollment) = read_enrollment_with_opts(self.api(), name, &opts).await?;
        let enrollment = enrollment.ok_or(Error::UserRevisionMismatch)?;
        if !intent.matches(None, enrollment) {
            return Err(Error::UserInUse);
        }
        self.finish_mfa_removal(name, owner, &target, opts, enrollment, tag).await
    }

    pub(super) async fn delete_referenced_user(
        &self,
        name: &str,
        observed: Option<Option<&UserIdentity>>,
        source: Option<time::OffsetDateTime>,
        removed_at: Option<time::OffsetDateTime>,
    ) -> Result<(time::OffsetDateTime, time::OffsetDateTime)> {
        validate_iam_record_name(name)?;
        if crate::is_root_access_key(name) || crate::manager::is_virtual_parent_id(name) {
            return Err(Error::IAMActionNotAllowed);
        }
        let (revision, stale) = match self.user_record(name).await {
            Ok((current, Some(revision))) => {
                if let Some(cached) = observed {
                    check_observed_parent(cached, &current)?;
                }
                // Status edits change the physical revision but preserve the
                // STS generation. Ignore old evidence even on a second retry.
                let stale = observed.flatten().is_some_and(|prior| {
                    prior.update_at != current.update_at || prior.credentials.status != current.credentials.status
                });
                (Some(revision), stale)
            }
            Ok((_, None)) => return Err(Error::UserRevisionMismatch),
            Err(Error::NoSuchUser(_)) => (None, false),
            Err(error) => return Err(error),
        };

        // Group writers acquire .txn before the parent. Discover candidates
        // optimistically, then verify the entire set under that same order.
        let groups = self.durable_memberships(name).await?;
        let (_, enrollment) = admin_enrollment_with_revision(self.api(), name).await?;
        let enrollment = enrollment.ok_or(Error::UserRevisionMismatch)?;
        let transactions = self.lock_initial_groups(&groups).await?;
        let owner = self.lock_user(name).await?;
        // Nothing here can change any more: the locks of the groups and of the user are held.
        let changed_at = match owner.current(name).await {
            Ok((identity, current)) if Some(current) == revision => identity.update_at,
            Err(Error::NoSuchUser(_)) if revision.is_none() => None,
            Ok(_) | Err(Error::NoSuchUser(_)) => return Err(Error::UserRevisionMismatch),
            Err(error) => return Err(error),
        };
        let (members_of, grouped_at) = self.dated_memberships(name).await?;
        if members_of != groups {
            return Err(Error::UserRevisionMismatch);
        }
        let mapped_at = match self.mapping_updated_at(name, UserType::Reg, false).await {
            Ok(mapped_at) => mapped_at,
            // It has no time and is removed all the same.
            Err(error) if is_err_undecodable(&error) => None,
            Err(error) => return Err(error),
        };
        let removed_at = removed_at.max(changed_at).max(grouped_at).max(mapped_at);
        let deleted_at = source.unwrap_or_else(|| local_edit_stamp(removed_at));
        let groups_at = member_loss_stamp(deleted_at);
        let path = record_path(name);
        let (mfa_opts, mfa_target) = self.lock_removal_target(&path, &[&owner.guard]).await?;
        let (_, current) = read_enrollment_with_opts(self.api(), name, &mfa_opts).await?;
        if current != Some(enrollment) {
            return Err(Error::UserRevisionMismatch);
        }
        let intent_path = MfaRemoval::path(name);
        let mut intent_tag = None;
        if let Some((intent, tag)) = self.read_iam_record_with_revision::<MfaRemoval>(&intent_path).await? {
            intent.validate(name)?;
            if !intent.matches(revision, enrollment) {
                // A surviving account can be edited or verify its factor
                // after an interrupted removal. Discard only obsolete evidence
                // and reject this attempt before touching any current grants.
                if revision.is_some() {
                    self.clear_removal_intent(&intent_path, tag, &owner, &mfa_target).await?;
                }
                return Err(Error::UserRevisionMismatch);
            }
            intent_tag = Some(tag);
        }
        if stale {
            return Err(Error::UserRevisionMismatch);
        }
        if let Some(identity) = revision {
            Box::pin(self.retire_user_grants(name, &owner, transactions, groups_at, None)).await?;
            if let EnrollmentRevision::Stored(enrollment) = enrollment {
                if intent_tag.is_none() {
                    let intent = MfaRemoval {
                        version: 1,
                        user: name.to_owned(),
                        identity,
                        enrollment,
                    };
                    let mut opts = self.intent_options(&owner, &mfa_target)?;
                    opts.max_parity = true;
                    opts.http_preconditions = Some(HTTPPreconditions {
                        if_none_match: Some("*".to_owned()),
                        ..Default::default()
                    });
                    let data = Self::prepare_data_for_storage(&serde_json::to_vec(&intent)?)?;
                    save_iam_config_with_opts(self.api(), &intent_path, data, &opts).await?;
                    let (stored, tag) = self
                        .read_iam_record_with_revision::<MfaRemoval>(&intent_path)
                        .await?
                        .ok_or(Error::UserRevisionMismatch)?;
                    if stored != intent {
                        return Err(Error::UserRevisionMismatch);
                    }
                    intent_tag = Some(tag);
                }
                // Confirm the exact owner after publishing its durable intent.
                if owner.current(name).await?.1 != identity {
                    return Err(Error::UserRevisionMismatch);
                }
            }
            if mfa_target.is_lock_lost() {
                return Err(Error::UserRevisionMismatch);
            }
            Box::pin(owner.delete(distributed(&self.api()).then_some(&mfa_target))).await?;
        } else {
            if enrollment != EnrollmentRevision::Absent {
                // A cold replay may finish only a proven deletion, never infer
                // ownership from a matching name or an old in-memory identity.
                if intent_tag.is_none() {
                    return Err(Error::UserRevisionMismatch);
                }
                self.ensure_no_derived_user(name).await?;
            }
            // An older change that was under way can end after the deletion.
            Box::pin(self.retire_user_grants(name, &owner, transactions, groups_at, Some(deleted_at))).await?;
        }
        if let Some(tag) = intent_tag {
            // A successful identity delete commits revocation. Its readback
            // guards only the factor cleanup, which must not run on I/O loss.
            let cleanup = match owner.current(name).await {
                Err(Error::NoSuchUser(_)) => {
                    self.finish_mfa_removal(name, &owner, &mfa_target, mfa_opts, enrollment, tag)
                        .await
                }
                Ok(_) => return Err(Error::UserRevisionMismatch),
                Err(error @ Error::Io(_)) => Err(error),
                Err(error) => return Err(error),
            };
            if let Err(error) = cleanup {
                if revision.is_none() {
                    return Err(error);
                }
                // Preserve the intent for replay without skipping cache
                // invalidation, peer notification or session revocation.
                tracing::warn!(
                    event = EVENT_USER_REMOVAL,
                    component = crate::LOG_COMPONENT_IAM,
                    subsystem = crate::manager::LOG_SUBSYSTEM_USERS,
                    state = "cleanup_pending",
                    "IAM user removed with pending MFA cleanup"
                );
            }
        }
        Ok((deleted_at, groups_at))
    }

    async fn finish_mfa_removal(
        &self,
        name: &str,
        owner: &UserEdit,
        target: &WriteCommitGuard,
        mut opts: IamObjectOptions,
        enrollment: EnrollmentRevision,
        tag: String,
    ) -> Result<()> {
        // Both exact locks remain held until the factor and its intent are gone.
        #[cfg(test)]
        if FAIL_MFA_CLEANUP.try_with(|before_factor| *before_factor).unwrap_or(false) {
            return Err(Error::other("injected factor deletion failure"));
        }
        if enrollment != EnrollmentRevision::Absent {
            opts.delete_prefix = true;
            opts.delete_prefix_object = true;
            self.api().delete_object(Self::BUCKET_NAME, &record_path(name), opts).await?;
        }
        #[cfg(test)]
        if FAIL_MFA_CLEANUP.try_with(|before_factor| !before_factor).unwrap_or(false) {
            return Err(Error::other("injected intent deletion failure"));
        }
        self.clear_removal_intent(&MfaRemoval::path(name), tag, owner, target).await
    }

    pub(crate) async fn lock_policy_references(&self, policies: &[String]) -> Result<Vec<WriteCommitGuard>> {
        // Acquire each mutable policy once, in the same order on every node.
        let names = policies
            .iter()
            .map(String::as_str)
            .filter(|name| !DEFAULT_POLICIES.iter().any(|(id, _)| id == name))
            .collect::<BTreeSet<_>>();
        let mut guards = Vec::with_capacity(names.len());
        for name in names {
            let edit = self.lock_policy(name).await?;
            edit.current().await?;
            guards.push(edit.guard);
        }
        Ok(guards)
    }
}

fn check_observed_parent(observed: Option<&UserIdentity>, current: &UserIdentity) -> Result<()> {
    let observed = observed.ok_or(Error::UserRevisionMismatch)?;
    if observed.sts_generation != current.sts_generation
        || (!observed.credentials.access_key.is_empty() && observed.credentials.access_key != current.credentials.access_key)
        || !observed.credentials.parent_user.is_empty()
        || !observed.credentials.session_token.is_empty()
    {
        return Err(Error::UserRevisionMismatch);
    }
    Ok(())
}

impl ObjectStore {
    async fn lock_parent_reference(
        &self,
        name: &str,
        observed: Option<Option<&UserIdentity>>,
        required: bool,
    ) -> Result<(WriteCommitGuard, Option<UserIdentity>)> {
        let edit = self.lock_user(name).await?;
        let current = match edit.current(name).await {
            Ok((current, _)) => {
                // A stale cache must not grant a replacement user the old
                // identity's children, memberships, or direct policy set.
                // Only an uncached storage call may skip the observation.
                if let Some(observed) = observed {
                    check_observed_parent(observed, &current)?;
                }
                Some(current)
            }
            Err(Error::NoSuchUser(_)) if !required && observed.flatten().is_none() => None,
            Err(error) => return Err(error),
        };
        Ok((edit.guard, current))
    }

    async fn save_reference(
        &self,
        path: &str,
        item: &impl serde::Serialize,
        guards: &[WriteCommitGuard],
        preconditions: Option<HTTPPreconditions>,
    ) -> Result<()> {
        let bytes = Self::prepare_data_for_storage(&serde_json::to_vec(item)?)?;
        let mut opts = IamObjectOptions {
            max_parity: true,
            http_preconditions: preconditions,
            ..Default::default()
        };
        for guard in guards {
            fence(&mut opts, guard)?;
        }
        match save_iam_config_with_opts(self.api(), path, bytes, &opts).await {
            Err(IamStorageError::PreconditionFailed)
                if opts.http_preconditions.as_ref().is_some_and(|p| p.if_none_match.is_some()) =>
            {
                Err(Error::AccessKeyAlreadyExists)
            }
            Err(IamStorageError::PreconditionFailed) => Err(Error::UserRevisionMismatch),
            other => other.map_err(Error::from),
        }
    }

    pub(super) async fn save_derived_reference(
        &self,
        name: &str,
        kind: UserType,
        identity: &UserIdentity,
        cache: Option<&Cache>,
        previous: Option<&UserIdentity>,
    ) -> Result<()> {
        let parent = identity.credentials.parent_user.as_str();
        if !matches!(kind, UserType::Svc | UserType::Sts)
            || parent.is_empty()
            || parent == name
            || name != identity.credentials.access_key
        {
            return Err(Error::InvalidArgument);
        }
        let observed = cache.map(|cache| cache.snapshot());
        self.check_storage_readiness().await?;
        let mut names = BTreeSet::from([name]);
        if !crate::manager::external_derived_identity(identity, kind) {
            names.insert(parent);
        }
        let mut guards = Vec::with_capacity(names.len());
        for key in names {
            if key == name {
                let own = self.lock_user(name).await?;
                match own.current(name).await {
                    Err(Error::NoSuchUser(_)) => {}
                    Ok(_) => return Err(Error::AccessKeyAlreadyExists),
                    Err(error) => return Err(error),
                }
                guards.push(own.guard);
            } else {
                let cached = observed.as_ref().map(|state| state.users.get(parent));
                let (guard, current) = self.lock_parent_reference(parent, cached, true).await?;
                let current = current.ok_or(Error::UserRevisionMismatch)?;
                if (previous.is_none() && !current.credentials.is_valid())
                    || (kind == UserType::Sts
                        && identity.sts_generation.is_some()
                        && current.sts_generation != identity.sts_generation)
                {
                    return Err(Error::UserRevisionMismatch);
                }
                guards.push(guard);
            }
        }

        // The regular-name lock spans both derived namespaces. A stale peer
        // cannot turn a service-account create into an overwrite or collide
        // with a session created on another node.
        let other = if kind == UserType::Svc { UserType::Sts } else { UserType::Svc };
        if self
            .read_iam_record_with_revision::<UserIdentity>(&get_user_identity_path(name, other))
            .await?
            .is_some()
        {
            return Err(Error::AccessKeyAlreadyExists);
        }
        let path = get_user_identity_path(name, kind);
        let conditions = if let Some(previous) = previous {
            let record = self.service_snapshot(name).await?.ok_or(Error::UserRevisionMismatch)?;
            let current = record.identity;
            if current.update_at != previous.update_at
                || current.credentials.parent_user != previous.credentials.parent_user
                || current.credentials.session_token != previous.credentials.session_token
                || current.credentials.secret_key != previous.credentials.secret_key
            {
                return Err(Error::UserRevisionMismatch);
            }
            HTTPPreconditions {
                if_match: Some(record.revision),
                ..Default::default()
            }
        } else {
            if kind == UserType::Sts
                && let Some((existing, _)) = self.read_iam_record_with_revision::<UserIdentity>(&path).await?
            {
                if existing.credentials.parent_user == parent
                    && existing.credentials.access_key == name
                    && existing.credentials.session_token == identity.credentials.session_token
                    && existing.credentials.secret_key == identity.credentials.secret_key
                    && existing.sts_generation == identity.sts_generation
                {
                    return Ok(());
                }
                return Err(Error::AccessKeyAlreadyExists);
            }
            HTTPPreconditions {
                if_none_match: Some("*".to_owned()),
                ..Default::default()
            }
        };
        self.save_reference(&path, identity, &guards, Some(conditions)).await
    }

    pub(super) async fn save_mapping_reference(
        &self,
        name: &str,
        kind: UserType,
        group: bool,
        mapping: &MappedPolicy,
        cache: Option<&Cache>,
    ) -> Result<()> {
        let mut guards = Vec::new();
        let regular = matches!(kind, UserType::Reg | UserType::None);
        let path = get_mapped_policy_path(name, kind, group);
        if !group
            && (regular || kind == UserType::Sts)
            && !crate::is_root_access_key(name)
            && !crate::manager::is_virtual_parent_id(name)
        {
            let observed = cache.map(|cache| cache.snapshot());
            let parent = observed.as_ref().map(|state| state.users.get(name));
            guards.push(self.lock_parent_reference(name, parent, regular).await?.0);
            if regular && let Some(state) = observed {
                let before = state
                    .user_policies
                    .get(name)
                    .map(MappedPolicy::policy_set)
                    .unwrap_or_default();
                let stored =
                    match read_config_preserve_empty_with_metadata_opts(self.api(), &path, &LoadMode::Locked.read_opts()).await {
                        Ok((bytes, _)) => Self::decode_iam_config_strict::<MappedPolicy>(&bytes)?.policy_set(),
                        Err(IamStorageError::ConfigNotFound) => Default::default(),
                        Err(error) => return Err(error.into()),
                    };
                if stored != before {
                    return Err(Error::UserRevisionMismatch);
                }
            }
        }
        guards.extend(self.lock_policy_references(&mapping.to_slice()).await?);
        self.save_reference(&path, mapping, &guards, None).await
    }
}

impl super::ObjectGroupEdit {
    pub(super) async fn lock_changed_members(&self, group: &GroupInfo, cache: Option<&Cache>) -> Result<Vec<WriteCommitGuard>> {
        let opts = LoadMode::BootstrapNoLock.read_opts();
        let before = match read_config_preserve_empty_with_metadata_opts(self.api.clone(), &self.path, &opts).await {
            Ok((data, _)) => ObjectStore::decode_iam_config_strict::<GroupInfo>(&data)?.members,
            Err(super::IamStorageError::ConfigNotFound) => Vec::new(),
            Err(error) => return Err(error.into()),
        };
        let previous: BTreeSet<_> = before.iter().collect();
        let next: BTreeSet<_> = group.members.iter().collect();
        let store = ObjectStore::new(self.api.clone());
        let mut guards = Vec::new();
        let observed = cache.map(|cache| cache.snapshot());
        for member in previous.symmetric_difference(&next) {
            let user = observed.as_ref().map(|state| state.users.get(*member));
            guards.push(store.lock_parent_reference(member, user, next.contains(member)).await?.0);
        }
        Ok(guards)
    }
}
