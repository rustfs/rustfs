// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional edits of one local user's direct policies and memberships.

use super::{
    AccountStatus, Activation, Error, IamSys, MutationLockState, ObjectStore, OffsetDateTime, OwnedMutexGuard, Result,
    RwLockWriteGuard, selected_names, validate_target,
};
use crate::sys::PolicyBindingRecord;
use std::collections::{BTreeSet, HashSet};

pub struct UserAccessRecord {
    pub status: AccountStatus,
    pub direct: PolicyBindingRecord,
    pub groups: Vec<String>,
}

#[must_use]
pub struct PreparedUserAccess<'a> {
    iam: &'a IamSys<ObjectStore>,
    name: &'a str,
    next: UserAccessRecord,
    plan: Option<Activation>,
    _documents: RwLockWriteGuard<'a, ()>,
    _parent: OwnedMutexGuard<MutationLockState>,
}

pub(in crate::sys) fn local_user(name: &str) -> Result<()> {
    validate_target(name)?;
    if name.len() > 250 || crate::manager::is_virtual_parent_id(name) {
        return Err(Error::InvalidArgument);
    }
    Ok(())
}

impl IamSys<ObjectStore> {
    async fn current_access(&self, name: &str) -> Result<UserAccessRecord> {
        let direct = self.policy_binding_record(name, false).await?;
        let (status, revision) = self.user_status_with_revision(name).await?;
        if revision != Some(direct.principal_revision) {
            return Err(Error::UserRevisionMismatch);
        }
        let mut groups = self.user_group_memberships(name);
        groups.sort_unstable();
        Ok(UserAccessRecord { status, direct, groups })
    }

    /// Read one regular account, its direct assignments and all its memberships.
    /// Callers must independently authorize both access projections.
    ///
    /// # Errors
    /// Returns an error for a nonlocal, changing, absent or unversioned account.
    pub async fn user_access_record(&self, name: &str) -> Result<UserAccessRecord> {
        local_user(name)?;
        let cache = &self.store.cache;
        let _parent = cache.parent_mutation_lock(name).lock_owned().await;
        let _documents = cache.policy_edit.read().await;
        self.current_access(name).await
    }

    /// Pin a standalone user's current access under the legacy writer locks and
    /// check the expected version before preparing any assignment.
    ///
    /// # Errors
    /// Stale identities, overlapping lists, missing references and unavailable
    /// generations fail before a durable intent can be admitted.
    pub async fn prepare_user_access<'a>(
        &'a self,
        name: &'a str,
        additions: &[String],
        removals: &[String],
        policies: Option<&[String]>,
        matches: impl FnOnce(&UserAccessRecord) -> bool + Send,
    ) -> Result<PreparedUserAccess<'a>> {
        local_user(name)?;
        let add = selected_names(additions, false)?;
        let remove: BTreeSet<_> = selected_names(removals, false)?.into_iter().collect();
        let policies = policies.map(|items| selected_names(items, true)).transpose()?;
        if add.len() + remove.len() > 100
            || add.iter().any(|group| remove.contains(group))
            || (add.is_empty() && remove.is_empty() && policies.is_none())
        {
            return Err(Error::InvalidArgument);
        }
        let mut names: Vec<_> = add.iter().chain(&remove).cloned().collect();
        names.sort_unstable();
        let cache = &self.store.cache;
        let parent = cache.parent_mutation_lock(name).lock_owned().await;
        let transactions = self.store.api.lock_initial_groups(&names).await?;
        let documents = cache.policy_edit.write().await;
        let mut next = self.current_access(name).await?;
        if !matches(&next) {
            return Err(Error::UserRevisionMismatch);
        }
        if let Some(policies) = &policies {
            self.validate_binding_policies(policies).await?;
        }
        let plan = self
            .store
            .api
            .prepare_access_update(name, &next, transactions, &remove, policies.as_deref())
            .await?;
        let mut groups: BTreeSet<_> = next.groups.into_iter().collect();
        groups.extend(add);
        groups.retain(|group| !remove.contains(group));
        next.groups = groups.into_iter().collect();
        if let Some(policies) = policies {
            next.direct.policies = policies;
        }
        Ok(PreparedUserAccess {
            iam: self,
            name,
            next,
            plan,
            _documents: documents,
            _parent: parent,
        })
    }
}

impl PreparedUserAccess<'_> {
    /// Commit direct access without rewriting the account. A failed write is
    /// resolved from its durable marker before any cache entries are published.
    ///
    /// # Errors
    /// Returns persistence and recovery failures. An unresolved activation
    /// retains its object guards for the next IAM reload.
    pub async fn commit(self) -> Result<UserAccessRecord> {
        self.commit_tracked(&mut false).await
    }

    /// Report the write independently of the result of any later readback.
    ///
    /// # Errors
    /// Returns the same errors as `commit`. A failed readback does not undo a write.
    pub async fn commit_tracked(mut self, changed: &mut bool) -> Result<UserAccessRecord> {
        *changed = false;
        let Some(plan) = self.plan else { return Ok(self.next) };
        let cache = &self.iam.store.cache;
        let _reload = cache.pause_reload().await;
        let mut recovery = cache.initial_access.write().await;
        if recovery.is_some() {
            return Err(Error::other("user access recovery pending"));
        }
        plan.record_intent().await?;
        let activation = recovery.insert(plan);
        let write = activation.write_update().await;
        // An unresolved activation can already have changed access. A
        // confirmed rollback, unlike a failed readback, needs no notification.
        let resolved = activation.resolve().await;
        *changed = !matches!(resolved, Ok(None));
        let revision = resolved?;
        if revision.is_some() {
            if let Some(mapping_revision) = activation.updated_mapping_revision() {
                self.next.direct.mapping_revision = Some(mapping_revision);
            }
            let memberships: HashSet<_> = self.next.groups.iter().cloned().collect();
            cache.with_write_lock(|view| {
                let now = OffsetDateTime::now_utc();
                for (name, group) in activation.groups() {
                    view.add_or_update_group(name, group, now);
                }
                if memberships.is_empty() {
                    view.delete_user_group_membership(self.name, now);
                } else {
                    view.add_or_update_user_group_membership(self.name, &memberships, now);
                }
                if let Some(mapping) = activation.mapping() {
                    if mapping.policies.is_empty() {
                        view.delete_user_policy(self.name, now);
                    } else {
                        view.add_or_update_user_policy(self.name, mapping, now);
                    }
                }
                view.record_activation();
            });
        }
        *recovery = None;
        if revision.is_none() {
            return Err(write.err().unwrap_or_else(|| Error::other("unconfirmed user access update")));
        }
        Ok(self.next)
    }
}
