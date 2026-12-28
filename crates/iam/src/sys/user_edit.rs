// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional mutations of local IAM users only. No endpoint may
//! turn a stale edit into an upsert or a best-effort cascade.

mod access;
pub use access::{PreparedUserAccess, UserAccessRecord};

use super::{Credentials, Error, IamSys, OffsetDateTime, Result, SITE_REPLICATOR_SERVICE_ACCOUNT, UserIdentity};
use crate::cache::MutationLockState;
use crate::store::object::{ObjectStore, initial_access::Activation, user_edit::UserEdit, validate_iam_record_name};
use rustfs_madmin::AccountStatus;
use rustfs_policy::auth::{ACCOUNT_OFF, ACCOUNT_ON, contains_reserved_chars, is_access_key_valid, is_secret_key_valid};
use std::collections::BTreeSet;
use tokio::sync::{MutexGuard, OwnedMutexGuard, RwLockWriteGuard};

pub enum UserChange {
    Status(AccountStatus),
    Delete,
}

#[must_use]
pub struct PreparedUserChange<'a> {
    iam: &'a IamSys<ObjectStore>,
    name: &'a str,
    change: UserChange,
    current: UserIdentity,
    revision: [u8; 16],
    edit: UserEdit,
    _policies: Option<RwLockWriteGuard<'a, ()>>,
    _service: Option<MutexGuard<'a, ()>>,
    _parent: OwnedMutexGuard<MutationLockState>,
}

#[must_use]
pub struct PreparedUserCreation<'a> {
    iam: &'a IamSys<ObjectStore>,
    name: &'a str,
    identity: UserIdentity,
    edit: UserEdit,
    access: Option<Activation>,
    _policies: RwLockWriteGuard<'a, ()>,
    _sts: OwnedMutexGuard<MutationLockState>,
    _service: MutexGuard<'a, ()>,
    _parent: OwnedMutexGuard<MutationLockState>,
}

fn validate_target(name: &str) -> Result<()> {
    validate_iam_record_name(name)?;
    if name == SITE_REPLICATOR_SERVICE_ACCOUNT || crate::is_root_access_key(name) {
        return Err(Error::IAMActionNotAllowed);
    }
    Ok(())
}

impl IamSys<ObjectStore> {
    /// Process-local publication count for readers spanning independent IAM
    /// partitions. Only compare values from the same live IAM instance.
    pub fn activation_epoch(&self) -> u64 {
        self.store.cache.snapshot().activation_epoch
    }

    async fn ensure_unbound_user(&self, name: &str) -> Result<()> {
        let cache = &self.store.cache;
        let state = cache.snapshot();
        if state
            .user_group_memberships
            .get(name)
            .is_some_and(|groups| !groups.is_empty())
            || state
                .user_policies
                .get(name)
                .is_some_and(|mapping| !mapping.policies.is_empty())
            || state.users.values().chain(state.sts_accounts.values()).any(|child| {
                let cred = &child.credentials;
                cred.parent_user == name && (cred.is_service_account() || !cred.is_expired())
            })
        {
            return Err(Error::UserInUse);
        }
        drop(state);
        self.store.api.ensure_user_unbound(name).await
    }

    /// Prepare a create-only identity under the same lock order as the legacy
    /// upsert. A stale binding, child or enrollment must not be inherited.
    ///
    /// # Errors
    /// Rejects invalid, reserved, occupied and still referenced names.
    pub async fn prepare_user_creation<'a>(&'a self, name: &'a str, secret_key: String) -> Result<PreparedUserCreation<'a>> {
        self.prepare_user_with_access(name, secret_key, &[], &[]).await
    }

    /// Stage all local assignments before creating a standalone regular user.
    /// The caller must pin a single server with site replication inactive.
    ///
    /// # Errors
    /// Fails before admission for duplicate, invalid, unknown or occupied targets.
    pub async fn prepare_user_with_access<'a>(
        &'a self,
        name: &'a str,
        secret_key: String,
        groups: &[String],
        policies: &[String],
    ) -> Result<PreparedUserCreation<'a>> {
        validate_target(name)?;
        let groups = selected_names(groups, false)?;
        let policies = selected_names(policies, true)?;
        if !is_access_key_valid(name)
            || name.len() > 250
            || contains_reserved_chars(name)
            || name.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
            || !is_secret_key_valid(&secret_key)
        {
            return Err(Error::InvalidArgument);
        }
        if crate::manager::is_virtual_parent_id(name) {
            return Err(Error::AccessKeyAlreadyExists);
        }
        let cache = &self.store.cache;
        let parent = cache.parent_mutation_lock(name).lock_owned().await;
        let service = cache.service_account_mutation_lock().lock().await;
        let sts = cache.sts_account_mutation_lock(name).lock_owned().await;
        // Group policy writers take .txn before the document gate. Acquire
        // every transaction in name order, then the object locks below.
        let transactions = self.store.api.lock_initial_groups(&groups).await?;
        let documents = cache.policy_edit.write().await;
        let state = cache.snapshot();
        if state.users.contains_key(name) || state.sts_accounts.contains_key(name) {
            return Err(Error::AccessKeyAlreadyExists);
        }
        drop(state);
        self.store.api.ensure_no_derived_user(name).await?;
        let edit = self.store.api.lock_user(name).await?;
        match edit.current(name).await {
            Err(Error::NoSuchUser(_)) => {}
            Err(err) => return Err(err),
            Ok(_) => return Err(Error::AccessKeyAlreadyExists),
        }
        self.ensure_unbound_user(name).await?;
        let mut identity = UserIdentity::new(Credentials {
            access_key: name.to_owned(),
            secret_key,
            status: ACCOUNT_ON.to_owned(),
            ..Default::default()
        });
        let generation = rand::random();
        identity.sts_generation = Some(generation);
        let access = if groups.is_empty() && policies.is_empty() {
            None
        } else {
            self.validate_binding_policies(&policies).await?;
            Some(
                self.store
                    .api
                    .prepare_initial_access(name, generation, edit.clone(), transactions, &policies)
                    .await?,
            )
        };
        Ok(PreparedUserCreation {
            iam: self,
            name,
            identity,
            edit,
            access,
            _policies: documents,
            _sts: sts,
            _service: service,
            _parent: parent,
        })
    }

    /// Rotate the exact regular identity while preserving its status and access.
    /// A missing count means the new generation was saved but session cleanup
    /// could not be confirmed. The caller must supervise this through completion.
    ///
    /// # Errors
    /// Rejects invalid, reserved, missing and changed users, or a failed save.
    pub async fn reset_user_secret_if_revision(
        &self,
        name: &str,
        secret_key: String,
        matches: impl FnOnce([u8; 16]) -> bool + Send,
    ) -> Result<Option<usize>> {
        validate_target(name)?;
        if !is_access_key_valid(name) || !is_secret_key_valid(&secret_key) {
            return Err(Error::InvalidArgument);
        }
        let cache = &self.store.cache;
        let _parent = cache.parent_mutation_lock(name).lock_owned().await;
        let edit = self.store.api.lock_user(name).await?;
        let (mut current, revision) = edit.current(name).await?;
        if !matches(revision) {
            return Err(Error::UserRevisionMismatch);
        }
        current.credentials.secret_key = secret_key;
        current.sts_generation = Some(rand::random());
        current.update_at = Some(OffsetDateTime::now_utc());
        edit.save(&current, false).await?;
        cache.add_or_update_user(name, &current, OffsetDateTime::now_utc());
        drop(edit);
        Ok(self.revoke_sts_sessions_for_parent(name).await.ok())
    }

    /// Read the status and generation from one identity object. Missing
    /// generations on old objects never authorize a conditional mutation.
    ///
    /// # Errors
    /// Returns errors for unknown, non-local or unreadable identities.
    pub async fn user_status_with_revision(&self, name: &str) -> Result<(AccountStatus, Option<[u8; 16]>)> {
        let (identity, revision) = self.store.api.user_record(name).await?;
        let status = if identity.credentials.is_valid() {
            AccountStatus::Enabled
        } else {
            AccountStatus::Disabled
        };
        Ok((status, revision))
    }

    /// Reset exactly the observed user's MFA record. The caller must pin a
    /// standalone server with site replication inactive.
    ///
    /// # Errors
    /// Refuses unknown, protected, stale or unversioned targets.
    pub async fn reset_user_mfa_if_revision(
        &self,
        name: &str,
        matches: impl FnOnce([u8; 16], crate::mfa::store::EnrollmentRevision) -> bool + Send,
    ) -> Result<()> {
        validate_target(name)?;
        let _parent = self.store.cache.parent_mutation_lock(name).lock_owned().await;
        let edit = self.store.api.lock_user(name).await?;
        edit.reset_mfa(name, matches).await
    }

    /// Prepare under the legacy parent lock, then take the child-account and
    /// policy gates for deletion before locking the exact user object. Called
    /// with a standalone deployment's topology and site lifecycle pinned.
    ///
    /// # Errors
    /// Rejects reserved, unknown, changed or still referenced identities.
    pub async fn prepare_user_change<'a>(
        &'a self,
        name: &'a str,
        change: UserChange,
        matches: impl FnOnce([u8; 16]) -> bool + Send,
    ) -> Result<PreparedUserChange<'a>> {
        validate_target(name)?;
        let cache = &self.store.cache;
        let parent = cache.parent_mutation_lock(name).lock_owned().await;
        let (service, policies) = if matches!(change, UserChange::Delete) {
            let service = cache.service_account_mutation_lock().lock().await;
            (Some(service), Some(cache.policy_edit.write().await))
        } else {
            (None, None)
        };
        let edit = self.store.api.lock_user(name).await?;
        let (current, revision) = edit.current(name).await?;
        if !matches(revision) {
            return Err(Error::UserRevisionMismatch);
        }
        if matches!(change, UserChange::Delete) {
            self.ensure_unbound_user(name).await?;
        }
        Ok(PreparedUserChange {
            iam: self,
            name,
            change,
            current,
            revision,
            edit,
            _policies: policies,
            _service: service,
            _parent: parent,
        })
    }
}

fn selected_names(names: &[String], policies: bool) -> Result<Vec<String>> {
    if names.len() > 100 {
        return Err(Error::InvalidArgument);
    }
    let mut selected = BTreeSet::new();
    for name in names {
        validate_iam_record_name(name)?;
        if name.len() > 255
            || name.trim() != name
            || name.chars().any(char::is_control)
            || (policies && name.contains(','))
            || !selected.insert(name.clone())
        {
            return Err(Error::InvalidArgument);
        }
    }
    Ok(selected.into_iter().collect())
}

impl PreparedUserCreation<'_> {
    /// Publish the new local identity and return its actual object generation.
    ///
    /// # Errors
    /// Fails if creation lost its lock, collided, failed to persist or cannot be confirmed.
    pub async fn commit(self) -> Result<[u8; 16]> {
        if let Some(plan) = self.access {
            let store = &self.iam.store;
            let _reload = store.cache.pause_reload().await;
            let mut recovery = store.cache.initial_access.write().await;
            if recovery.is_some() {
                return Err(Error::other("user activation recovery pending"));
            }
            plan.record_intent().await?;
            // Move the lock owners, never the secret, into the cache before
            // the first side effect. An aborted future cannot release them.
            let activation = recovery.insert(plan);
            let write = activation.write(&self.identity).await;
            let revision = activation.resolve().await?;
            if revision.is_some() {
                store.cache.with_write_lock(|cache| {
                    let now = OffsetDateTime::now_utc();
                    // Only this new account changed membership. Avoid a full
                    // reverse-index scan for every selected group.
                    let mut memberships = std::collections::HashSet::new();
                    for (name, group) in activation.groups() {
                        cache.add_or_update_group(name, group, now);
                        memberships.insert(name.to_owned());
                    }
                    if !memberships.is_empty() {
                        cache.add_or_update_user_group_membership(self.name, &memberships, now);
                    }
                    if let Some(mapping) = activation.mapping() {
                        cache.add_or_update_user_policy(self.name, mapping, now);
                    }
                    cache.add_or_update_user(self.name, &self.identity, now);
                    cache.record_activation();
                });
            }
            *recovery = None;
            return revision.ok_or_else(|| write.err().unwrap_or_else(|| Error::other("unconfirmed user activation")));
        }
        self.edit.save(&self.identity, true).await?;
        self.iam
            .store
            .cache
            .add_or_update_user(self.name, &self.identity, OffsetDateTime::now_utc());
        let (published, revision) = self.edit.current(self.name).await?;
        if published.sts_generation != self.identity.sts_generation {
            return Err(Error::other("unconfirmed user creation"));
        }
        Ok(revision)
    }
}

impl PreparedUserChange<'_> {
    /// Publish a single identity change before releasing its guards. A
    /// deletion has no successor generation. An unchanged status is a no-op.
    ///
    /// # Errors
    /// Returns the underlying persistence or readback failure.
    pub async fn commit(self) -> Result<Option<[u8; 16]>> {
        self.commit_tracked(&mut false).await
    }

    /// Report the write independently of the result of any later readback.
    ///
    /// # Errors
    /// Returns the same errors as `commit`. A failed readback does not undo a write.
    pub async fn commit_tracked(mut self, changed: &mut bool) -> Result<Option<[u8; 16]>> {
        *changed = false;
        let cache = &self.iam.store.cache;
        let status = match self.change {
            UserChange::Status(AccountStatus::Enabled) => ACCOUNT_ON,
            UserChange::Status(AccountStatus::Disabled) => ACCOUNT_OFF,
            UserChange::Delete => {
                self.edit.delete().await?;
                *changed = true;
                cache.with_write_lock(|snapshot| {
                    let now = OffsetDateTime::now_utc();
                    snapshot.delete_user_policy(self.name, now);
                    snapshot.delete_user(self.name, now);
                });
                return Ok(None);
            }
        };
        if self.current.credentials.status == status {
            return Ok(Some(self.revision));
        }
        self.current.credentials.status = status.to_owned();
        self.current.update_at = Some(OffsetDateTime::now_utc());
        self.edit.save(&self.current, false).await?;
        *changed = true;
        cache.add_or_update_user(self.name, &self.current, OffsetDateTime::now_utc());
        let (published, revision) = self.edit.current(self.name).await?;
        if revision == self.revision || published.credentials.status != status {
            return Err(Error::other("unconfirmed user status"));
        }
        Ok(Some(revision))
    }
}
