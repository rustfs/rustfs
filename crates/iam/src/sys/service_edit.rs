// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Standalone service-account edits. Order the parent, derived credential and
//! object guards like the regular-user and delegated-creation paths. Keep the
//! guards until the durable identity and the live IAM cache agree.

use super::{
    Credentials, Error, IamCache, IamSys, NewServiceAccountOpts, OffsetDateTime, Policy, Result, SITE_REPLICATOR_SERVICE_ACCOUNT,
    ServiceAccountSummary, UpdateServiceAccountOpts, UserIdentity, effective_root_credentials, is_rustfs_oidc_claims,
};
use crate::cache::MutationLockState;
use crate::store::object::{
    ObjectStore,
    service_edit::{ServiceEdit, ServiceRecord},
    validate_iam_record_name,
};
use std::collections::BTreeSet;
use subtle::ConstantTimeEq;
use tokio::sync::{MutexGuard, OwnedMutexGuard};

/// Non-secret fields read from a single physical service identity.
pub struct ServiceAccountVersion {
    pub summary: ServiceAccountSummary,
    pub policy: Option<Policy>,
    pub revision: String,
    pub generation: Option<[u8; 16]>,
}

#[must_use]
pub struct LockedServiceAccount<'a> {
    iam: &'a IamSys<ObjectStore>,
    name: &'a str,
    parent: Option<&'a str>,
    caller: &'a Credentials,
    current: Option<ServiceRecord>,
    edit: ServiceEdit<'a>,
    _sessions: Vec<OwnedMutexGuard<MutationLockState>>,
    _service: MutexGuard<'a, ()>,
    _parents: Vec<OwnedMutexGuard<MutationLockState>>,
}

#[must_use]
pub struct PreparedServiceAccount<'a> {
    locked: LockedServiceAccount<'a>,
    next: Option<UserIdentity>,
}

/// Validated import material. Keep the identity private until its owner and
/// physical record have been checked under the account mutation guards.
#[must_use]
pub struct ImportedServiceAccount(UserIdentity);

impl ImportedServiceAccount {
    /// Prepare the exact identity for a restore without writing IAM data.
    ///
    /// # Errors
    /// Rejects generated, reserved or malformed credentials and invalid policy claims.
    pub fn prepare(parent: &str, groups: Option<Vec<String>>, opts: NewServiceAccountOpts) -> Result<Self> {
        if opts.allow_site_replicator_account || opts.access_key.is_empty() || opts.secret_key.is_empty() {
            return Err(Error::InvalidArgument);
        }
        if let Some(claims) = opts.claims.as_ref() {
            super::validate_strict_policy_claims(claims)?;
        }
        let credentials = IamSys::<ObjectStore>::service_account_credentials(parent, groups, opts)?;
        Ok(Self(UserIdentity::new(credentials)))
    }

    /// Restore a service identity in a single conditional write. The caller
    /// must check ImportIAM and the archive's parent scope before admission.
    ///
    /// # Errors
    /// A different owner, a concurrent replacement or a stale caller rejects the write.
    pub async fn commit(self, iam: &IamSys<ObjectStore>, caller: &Credentials) -> Result<()> {
        self.commit_tracked(iam, caller, &mut false).await
    }

    /// Report the write independently of the result of any later readback.
    ///
    /// # Errors
    /// Returns the same errors as `commit`. A failed readback does not undo a write.
    pub async fn commit_tracked(self, iam: &IamSys<ObjectStore>, caller: &Credentials, changed: &mut bool) -> Result<()> {
        *changed = false;
        let mut next = self.0;
        let name = next.credentials.access_key.clone();
        let parent = next.credentials.parent_user.clone();
        let locked = iam.lock_service_identity(&name, caller, Some(&parent), true).await?;
        if let Some(current) = &locked.current
            && (current.identity.credentials.parent_user != parent || current.generation.is_none())
        {
            return Err(Error::IAMActionNotAllowed);
        }
        iam.store.api.ensure_service_name_available(&name).await?;
        next.update_at = Some(OffsetDateTime::now_utc());
        PreparedServiceAccount {
            locked,
            next: Some(next),
        }
        .commit_tracked(changed)
        .await?;
        Ok(())
    }
}

impl IamSys<ObjectStore> {
    /// Read an independently authorized account, including legacy records that
    /// still lack a physical generation. Such records remain read-only.
    ///
    /// # Errors
    /// Storage failures, malformed records and invalid signatures fail closed.
    pub async fn service_account_version(&self, name: &str, root: &Credentials) -> Result<Option<ServiceAccountVersion>> {
        if !self.is_ready() {
            return Err(Error::IamSysNotInitialized);
        }
        let Some(record) = self.store.api.service_snapshot(name).await? else { return Ok(None) };
        let (summary, policy) = Self::service_projection(name, record.identity, &record.revision, Some(root))?;
        Ok(Some(ServiceAccountVersion {
            summary,
            policy,
            revision: record.revision,
            generation: record.generation,
        }))
    }

    /// Serialize a local IAM write with regular-user creation/deletion and
    /// service/STS replacement. The caller pins the deployment and enforces
    /// action and parent scope before admitting the change.
    ///
    /// # Errors
    /// Rejects reserved targets, stale callers, unavailable locks or storage.
    pub async fn lock_service_account<'a>(
        &'a self,
        name: &'a str,
        caller: &'a Credentials,
        create_parent: Option<&'a str>,
    ) -> Result<LockedServiceAccount<'a>> {
        self.lock_service_identity(name, caller, create_parent, false).await
    }

    async fn lock_service_identity<'a>(
        &'a self,
        name: &'a str,
        caller: &'a Credentials,
        create_parent: Option<&'a str>,
        restore: bool,
    ) -> Result<LockedServiceAccount<'a>> {
        validate_iam_record_name(name)?;
        let root = effective_root_credentials().ok_or(Error::IAMActionNotAllowed)?;
        if name == SITE_REPLICATOR_SERVICE_ACCOUNT || name == root.access_key {
            return Err(Error::IAMActionNotAllowed);
        }
        let principal = if caller.parent_user.is_empty() {
            caller.access_key.as_str()
        } else {
            caller.parent_user.as_str()
        };
        let mut parents = BTreeSet::from([principal]);
        let mut sessions = BTreeSet::new();
        if let Some(parent) = create_parent {
            if parent.is_empty() || crate::manager::is_virtual_parent_id(name) {
                return Err(Error::InvalidArgument);
            }
            parents.extend([parent, name]);
            sessions.insert(name);
        }
        if !caller.session_token.is_empty() && !caller.is_service_account() {
            sessions.insert(caller.access_key.as_str());
        }
        let cache = &self.store.cache;
        let mut parent_guards = Vec::with_capacity(parents.len());
        for key in parents {
            parent_guards.push(cache.parent_mutation_lock(key).lock_owned().await);
        }
        let service = cache.service_account_mutation_lock().lock().await;
        let mut session_guards = Vec::with_capacity(sessions.len());
        for key in sessions {
            session_guards.push(cache.sts_account_mutation_lock(key).lock_owned().await);
        }
        let active_local = |user: &UserIdentity| {
            user.credentials.is_valid() && user.credentials.parent_user.is_empty() && user.credentials.session_token.is_empty()
        };
        let identity = {
            let state = cache.snapshot();
            if !caller.parent_user.is_empty()
                && principal != root.access_key
                && !is_rustfs_oidc_claims(caller.claims_or_empty())
                && !state.users.get(principal).is_some_and(active_local)
            {
                return Err(Error::IAMActionNotAllowed);
            }
            if let Some(target) = create_parent
                && target != principal
                && (target == root.access_key
                    || !state.users.get(target).is_some_and(|user| {
                        // A backup may contain disabled parents. Restoring their
                        // children must neither enable them nor rebind a child.
                        (restore || user.credentials.is_valid())
                            && user.credentials.parent_user.is_empty()
                            && user.credentials.session_token.is_empty()
                    }))
            {
                return Err(Error::IAMActionNotAllowed);
            }
            if caller.access_key == root.access_key {
                None
            } else {
                Some(
                    state
                        .users
                        .get(&caller.access_key)
                        .or_else(|| state.sts_accounts.get(&caller.access_key))
                        .ok_or(Error::IAMActionNotAllowed)?
                        .clone(),
                )
            }
        };
        let current = identity.as_ref().map_or(&root, |entry| &entry.credentials);
        if !current.is_valid()
            || current.parent_user != caller.parent_user
            || !bool::from(current.secret_key.as_bytes().ct_eq(caller.secret_key.as_bytes()))
            || !bool::from(current.session_token.as_bytes().ct_eq(caller.session_token.as_bytes()))
        {
            return Err(Error::IAMActionNotAllowed);
        }
        if let Some(entry) = identity
            && !self.sts_generation_is_current(&entry).await?
        {
            return Err(Error::IAMActionNotAllowed);
        }
        let edit = self.store.api.lock_service(name).await?;
        let current = edit.current().await?;
        Ok(LockedServiceAccount {
            iam: self,
            name,
            parent: create_parent,
            caller,
            current,
            edit,
            _sessions: session_guards,
            _service: service,
            _parents: parent_guards,
        })
    }
}

impl<'a> LockedServiceAccount<'a> {
    /// Project only verified, non-secret fields for parent and duration checks.
    ///
    /// # Errors
    /// Invalid records or signatures never become authorization inputs.
    pub fn current(&self, root: &Credentials) -> Result<Option<ServiceAccountSummary>> {
        self.current
            .as_ref()
            .map(|record| {
                IamSys::<ObjectStore>::service_projection(self.name, record.identity.clone(), &record.revision, Some(root))
                    .map(|(summary, _)| summary)
            })
            .transpose()
    }

    /// Prepare a create-only record. A local delegated target receives none of
    /// the caller's groups or identity claims. Self-creation retains all bounds.
    ///
    /// # Errors
    /// Occupied names, invalid parents and invalid credential options are rejected.
    pub async fn create(self, mut opts: NewServiceAccountOpts) -> Result<PreparedServiceAccount<'a>> {
        let parent = self.parent.ok_or(Error::IAMActionNotAllowed)?;
        if opts.access_key != self.name || opts.allow_site_replicator_account || opts.claims.is_some() {
            return Err(Error::InvalidArgument);
        }
        let cache = self.iam.store.cache.snapshot();
        if self.current.is_some() || cache.users.contains_key(self.name) || cache.sts_accounts.contains_key(self.name) {
            return Err(Error::AccessKeyAlreadyExists);
        }
        drop(cache);
        self.iam.store.api.ensure_service_name_available(self.name).await?;
        let groups = if parent == self.caller.access_key || parent == self.caller.parent_user {
            opts = self.iam.caller_account_options(parent, opts, self.caller).await?;
            self.caller.groups.clone()
        } else {
            None
        };
        let credentials = IamSys::<ObjectStore>::service_account_credentials(parent, groups, opts)?;
        let mut identity = UserIdentity::new(credentials);
        identity.update_at = Some(OffsetDateTime::now_utc());
        Ok(PreparedServiceAccount {
            locked: self,
            next: Some(identity),
        })
    }

    /// Prepare an exact-generation update, or a delete when no options are
    /// supplied. Neither an upsert nor a parent rebind is allowed here.
    ///
    /// # Errors
    /// Missing records, stale versions, invalid policies and secrets fail before admission.
    pub fn change(
        self,
        opts: Option<UpdateServiceAccountOpts>,
        matches: impl FnOnce([u8; 16]) -> bool,
    ) -> Result<PreparedServiceAccount<'a>> {
        if self.parent.is_some() {
            return Err(Error::IAMActionNotAllowed);
        }
        let current = self
            .current
            .as_ref()
            .ok_or_else(|| Error::NoSuchServiceAccount(self.name.to_owned()))?;
        if !matches(
            current
                .generation
                .ok_or_else(|| Error::other("missing service account generation"))?,
        ) {
            return Err(Error::UserRevisionMismatch);
        }
        let next = opts
            .map(|opts| {
                if opts.parent_user.is_some() || opts.allow_site_replicator_account {
                    return Err(Error::IAMActionNotAllowed);
                }
                IamCache::<ObjectStore>::updated_service_account(
                    self.name,
                    current.identity.credentials.clone(),
                    opts,
                    OffsetDateTime::now_utc(),
                    false,
                )
            })
            .transpose()?;
        Ok(PreparedServiceAccount { locked: self, next })
    }
}

impl PreparedServiceAccount<'_> {
    /// Commit once. Callers must drive an admitted change to completion even
    /// after an HTTP disconnect. The result contains no credentials.
    ///
    /// # Errors
    /// A lost guard, failed commit or unconfirmed readback returns an error.
    pub async fn commit(self) -> Result<Option<(ServiceAccountSummary, [u8; 16])>> {
        self.commit_tracked(&mut false).await
    }

    /// Report the write independently of the result of any later readback.
    ///
    /// # Errors
    /// Returns the same errors as `commit`. A failed readback does not undo a write.
    pub async fn commit_tracked(self, changed: &mut bool) -> Result<Option<(ServiceAccountSummary, [u8; 16])>> {
        *changed = false;
        let LockedServiceAccount {
            iam,
            name,
            current,
            edit,
            ..
        } = &self.locked;
        if let Some(next) = self.next {
            edit.save(&next, current.as_ref().map(|record| record.revision.clone()))
                .await?;
            *changed = true;
            iam.store.update_user_with_claims(name, next, true)?;
            let record = edit
                .current()
                .await?
                .ok_or_else(|| Error::other("missing service account readback"))?;
            let generation = record
                .generation
                .ok_or_else(|| Error::other("missing service account generation"))?;
            let (summary, _) = IamSys::<ObjectStore>::service_projection(name, record.identity, &record.revision, None)?;
            Ok(Some((summary, generation)))
        } else {
            let record = current.as_ref().ok_or(Error::IAMActionNotAllowed)?;
            edit.delete(&record.revision).await?;
            *changed = true;
            iam.store
                .forget_service_account(name, &record.identity.credentials.parent_user, OffsetDateTime::now_utc());
            Ok(None)
        }
    }
}
