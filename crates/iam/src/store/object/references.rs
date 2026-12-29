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
use super::{ObjectOperations, user_edit::UserEdit};
use crate::cache::CacheState;
use rustfs_policy::policy::default::DEFAULT_POLICIES;
use std::collections::{BTreeSet, HashSet};
use tokio::sync::mpsc;
use tokio_util::sync::{CancellationToken, DropGuard};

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

pub(crate) struct CachedOwnerReferences {
    pub(crate) groups: HashSet<String>,
    pub(crate) services: Vec<(String, Option<UserIdentity>)>,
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
        Ok(CachedOwnerReferences { groups, services })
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
        let mut groups = Vec::new();
        let opts = LoadMode::BootstrapNoLock.read_opts();
        let mut walk = self.reference_items(&IAM_CONFIG_GROUPS_PREFIX, IAM_GROUP_MEMBERS_FILE).await;
        while let Some(group) = walk.next().await? {
            let record = Self::read_group_record(self.api(), &group, &opts).await?;
            if record.group.members.iter().any(|member| member == name) {
                groups.push(group);
            }
        }
        groups.sort_unstable();
        Ok(groups)
    }

    pub(crate) async fn ensure_no_references(&self, name: &str) -> Result<()> {
        self.ensure_no_derived_user(name).await?;
        if !self.durable_memberships(name).await?.is_empty() {
            return Err(Error::UserInUse);
        }
        for kind in [UserType::Svc, UserType::Sts] {
            self.visit_child_revisions(name, kind, |_, _| Err(Error::UserInUse)).await?;
        }
        Ok(())
    }

    // No child can be issued under this parent while the caller holds its
    // identity lock. An independent child removal can still race a listing.
    async fn visit_child_revisions(
        &self,
        name: &str,
        kind: UserType,
        mut visit: impl FnMut(String, String) -> Result<()> + Send,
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
            let identity: UserIdentity = Self::decode_iam_config_strict(&bytes)?;
            let credentials = identity.credentials;
            if !credentials.access_key.is_empty() && credentials.access_key != key {
                return Err(Error::InvalidArgument);
            }
            if credentials.parent_user == name && (kind == UserType::Svc || !credentials.is_expired()) {
                let etag = metadata
                    .etag
                    .filter(|tag| !tag.is_empty() && tag != "*")
                    .ok_or(Error::UserRevisionMismatch)?;
                visit(key, etag)?;
            }
        }
        Ok(())
    }

    pub(crate) async fn remove_children(
        &self,
        name: &str,
        kind: UserType,
        owner: &UserEdit,
        site: Option<&WriteCommitGuard>,
    ) -> Result<usize> {
        // Finish validating the walk before removing anything. Only retain
        // matching revisions, never all of the cluster's session keys.
        let mut children = Vec::new();
        self.visit_child_revisions(name, kind, |key, etag| {
            children.push((key, etag));
            Ok(())
        })
        .await?;
        let mut removed = 0;
        for (key, etag) in children {
            let policy_path = get_mapped_policy_path(&key, kind, false);
            let policy_etag = match read_config_preserve_empty_with_metadata_opts(
                self.api(),
                &policy_path,
                &LoadMode::BootstrapNoLock.read_opts(),
            )
            .await
            {
                Ok((_, metadata)) => metadata.etag.filter(|tag| !tag.is_empty() && tag != "*"),
                Err(IamStorageError::ConfigNotFound) => None,
                Err(error) => return Err(error.into()),
            };
            let mut opts = IamObjectOptions {
                http_preconditions: Some(HTTPPreconditions {
                    if_match: Some(etag),
                    ..Default::default()
                }),
                ..Default::default()
            };
            owner.fence(&mut opts)?;
            if let Some(site) = site {
                fence(&mut opts, site)?;
            }
            let path = get_user_identity_path(&key, kind);
            let deleted_identity = match Box::pin(self.api().delete_object(Self::BUCKET_NAME, &path, opts)).await {
                Ok(_) => {
                    removed += 1;
                    true
                }
                Err(IamStorageError::FileNotFound | IamStorageError::ObjectNotFound(_, _)) => false,
                Err(error) => return Err(error.into()),
            };
            if deleted_identity && let Some(policy_etag) = policy_etag {
                let mut policy_opts = IamObjectOptions {
                    http_preconditions: Some(HTTPPreconditions {
                        if_match: Some(policy_etag),
                        ..Default::default()
                    }),
                    ..Default::default()
                };
                owner.fence(&mut policy_opts)?;
                if let Some(site) = site {
                    fence(&mut policy_opts, site)?;
                }
                match Box::pin(self.api().delete_object(Self::BUCKET_NAME, &policy_path, policy_opts)).await {
                    Ok(_)
                    | Err(
                        IamStorageError::PreconditionFailed
                        | IamStorageError::FileNotFound
                        | IamStorageError::ObjectNotFound(_, _),
                    ) => {}
                    Err(error) => return Err(error.into()),
                }
            }
        }
        Ok(removed)
    }

    pub(super) async fn delete_referenced_user(&self, name: &str, observed: Option<Option<&UserIdentity>>) -> Result<()> {
        validate_iam_record_name(name)?;
        let revision = match self.user_record(name).await {
            Ok((current, Some(revision))) => {
                match observed {
                    Some(None) => return Err(Error::UserRevisionMismatch),
                    Some(Some(owner)) if owner.sts_generation != current.sts_generation => {
                        return Err(Error::UserRevisionMismatch);
                    }
                    _ => {}
                }
                revision
            }
            Ok((_, None)) => return Err(Error::UserRevisionMismatch),
            Err(Error::NoSuchUser(_)) => return Ok(()),
            Err(error) => return Err(error),
        };

        // Group writers acquire .txn before the parent. Discover candidates
        // optimistically, then verify the entire set under that same order.
        let groups = self.durable_memberships(name).await?;
        let transactions = self.lock_initial_groups(&groups).await?;
        let owner = self.lock_user(name).await?;
        if owner.current(name).await?.1 != revision || self.durable_memberships(name).await? != groups {
            return Err(Error::UserRevisionMismatch);
        }
        for (group, edit) in transactions.0 {
            let mut current = Self::read_group_record(self.api(), &group, &LoadMode::Locked.read_opts())
                .await?
                .group;
            current.members.retain(|member| member != name);
            current.update_at = Some(time::OffsetDateTime::now_utc());
            edit.save_with_parents(&current, std::slice::from_ref(&owner.guard)).await?;
        }
        for kind in [UserType::Svc, UserType::Sts] {
            Box::pin(self.remove_children(name, kind, &owner, None)).await?;
        }
        for path in [
            get_mapped_policy_path(name, UserType::Reg, false),
            get_mapped_policy_path(name, UserType::Sts, false),
            crate::mfa::store::record_path(name),
        ] {
            let mut opts = IamObjectOptions {
                delete_prefix: true,
                delete_prefix_object: true,
                ..Default::default()
            };
            owner.fence(&mut opts)?;
            match Box::pin(self.api().delete_object(Self::BUCKET_NAME, &path, opts)).await {
                Ok(_) | Err(IamStorageError::FileNotFound | IamStorageError::ObjectNotFound(_, _)) => {}
                Err(error) => return Err(error.into()),
            }
        }
        Box::pin(owner.delete(None)).await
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
                match observed {
                    Some(None) => return Err(Error::UserRevisionMismatch),
                    Some(Some(user))
                        if user.sts_generation != current.sts_generation
                            || !user.credentials.parent_user.is_empty()
                            || !user.credentials.session_token.is_empty() =>
                    {
                        return Err(Error::UserRevisionMismatch);
                    }
                    _ => {}
                }
                Some(current)
            }
            Err(Error::NoSuchUser(_)) if !required && !matches!(observed, Some(Some(_))) => None,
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
        let observed = cache.map(|cache| cache.snapshot().users.get(parent).cloned());
        self.check_storage_readiness().await?;
        let mut names = BTreeSet::from([name]);
        let claims = identity.credentials.claims_or_empty();
        let external = crate::is_root_access_key(parent)
            || crate::manager::is_virtual_parent_id(parent)
            || crate::sys::is_verified_federated_service_account(claims, parent)
            || (kind == UserType::Sts && crate::sys::is_rustfs_oidc_claims(claims));
        if !external {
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
                let (guard, current) = self
                    .lock_parent_reference(parent, observed.as_ref().map(Option::as_ref), true)
                    .await?;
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
