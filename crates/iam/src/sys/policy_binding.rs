// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Direct assignments only. A user never inherits an editable binding from a
//! group, a service account or an external identity with a matching name.

use super::{Error, IamSys, MappedPolicy, OffsetDateTime, Result, UserAccessRecord, user_edit::access::local_user};
use crate::cache::MutationLockState;
use crate::storage_api::object_store::WriteCommitGuard;
use crate::store::object::{ObjectStore, policy_binding::BindingEdit, validate_iam_record_name};
use rustfs_madmin::AccountStatus;
use rustfs_policy::policy::default::DEFAULT_POLICIES;
use std::collections::BTreeSet;
use tokio::sync::{OwnedMutexGuard, RwLockWriteGuard};

pub use crate::store::object::policy_binding::PolicyBindingRecord;

#[derive(Clone, Copy, PartialEq, Eq)]
pub enum BindingChange {
    Attach,
    Detach,
    Replace,
}

/// Keep the legacy read-modify-write and the conditional edit in the same
/// order as user deletion and group creation. Release before replication.
#[must_use]
pub struct BindingTarget<'a> {
    iam: &'a IamSys<ObjectStore>,
    name: String,
    group: Option<WriteCommitGuard>,
    _parent: Option<OwnedMutexGuard<MutationLockState>>,
}

#[must_use]
pub struct PreparedBindingChange<'a> {
    target: BindingTarget<'a>,
    _documents: RwLockWriteGuard<'a, ()>,
    edit: BindingEdit,
    current: PolicyBindingRecord,
    next: Vec<String>,
}

impl IamSys<ObjectStore> {
    pub(super) async fn validate_binding_policies<'a>(
        &self,
        policies: impl IntoIterator<Item = &'a String> + Send,
    ) -> Result<()> {
        let store = &self.store;
        // Match the legacy mapping precondition, including built-in policies.
        // Check the persisted document as well as the currently published one.
        for policy in policies {
            validate_iam_record_name(policy)?;
            if !store.cache.snapshot().policy_docs.contains_key(policy) {
                return Err(Error::NoSuchPolicy);
            }
            if !DEFAULT_POLICIES.iter().any(|(id, _)| *id == policy.as_str()) {
                store.api.policy_record(policy).await?;
            }
        }
        Ok(())
    }

    /// Read a standalone principal and direct assignment. Never infer local
    /// account ownership from the mapping or an STS parent alone.
    ///
    /// # Errors
    /// Returns missing, nonlocal, unreadable or unversioned records.
    pub async fn policy_binding_record(&self, name: &str, group: bool) -> Result<PolicyBindingRecord> {
        let deleted_at = self.store.cache.owner_deletion_ahead(name, group);
        self.store.api.binding_record(name, group, None, None, deleted_at).await
    }

    /// Pin an assignment target before reading a legacy binding or checking
    /// the version supplied by a conditional writer.
    ///
    /// # Errors
    /// Rejects invalid names and unavailable group transactions.
    pub async fn lock_binding_target(&self, name: &str, group: bool) -> Result<BindingTarget<'_>> {
        validate_iam_record_name(name)?;
        let (group, parent) = if group {
            (Some(self.store.api.binding_group_guard(name).await?), None)
        } else {
            (None, Some(self.store.cache.parent_mutation_lock(name).lock_owned().await))
        };
        Ok(BindingTarget {
            iam: self,
            name: name.to_owned(),
            group,
            _parent: parent,
        })
    }
}

impl<'a> BindingTarget<'a> {
    /// Validate all targets before a receipt is admitted. Distributed
    /// edits must also pin their policy references and the site lease.
    ///
    /// # Errors
    /// Rejects unknown targets, missing policies, stale or malformed edits.
    pub async fn prepare(
        self,
        change: BindingChange,
        policies: &[String],
        matches: impl FnOnce(&PolicyBindingRecord) -> bool + Send,
    ) -> Result<PreparedBindingChange<'a>> {
        let store = &self.iam.store;
        let group = self.group.is_some();
        let name = self.name.as_str();
        if name.len() > 250 || policies.len() > 100 || (policies.is_empty() && change != BindingChange::Replace) {
            return Err(Error::InvalidArgument);
        }
        let mut selected = BTreeSet::new();
        for policy in policies {
            validate_iam_record_name(policy)?;
            if policy.len() > 255
                || policy.contains(',')
                || policy.trim() != policy
                || policy.chars().any(char::is_control)
                || !selected.insert(policy.clone())
            {
                return Err(Error::InvalidArgument);
            }
        }

        // Always take the document gate before any identity or mapping
        // object lock. A concurrent policy deletion checks those same mappings.
        let documents = store.cache.policy_edit.write().await;
        let edit = store.api.lock_binding(name, group).await?;
        let current = store
            .api
            .binding_record(
                name,
                group,
                Some(&edit),
                self.group.as_ref(),
                store.cache.owner_deletion_ahead(name, group),
            )
            .await?;
        if !matches(&current) {
            return Err(Error::PolicyRevisionMismatch);
        }
        let mut next: BTreeSet<_> = current.policies.iter().cloned().collect();
        match change {
            BindingChange::Attach => next.extend(selected),
            BindingChange::Detach => next.retain(|policy| !selected.contains(policy)),
            BindingChange::Replace => next = selected,
        }
        self.iam.validate_binding_policies(&next).await?;
        Ok(PreparedBindingChange {
            target: self,
            _documents: documents,
            edit,
            current,
            next: next.into_iter().collect(),
        })
    }
}

impl PreparedBindingChange<'_> {
    /// Pin all remaining policy documents before admitting a distributed
    /// user edit. Group transactions require a separate publication path.
    ///
    /// # Errors
    /// Rejects groups, missing policies and missing or lost leases.
    pub async fn fence_user(&mut self, site: &WriteCommitGuard) -> Result<()> {
        if self.target.group.is_some() || site.is_lock_lost() || site.lock_lost_signal().is_none() {
            return Err(Error::IAMActionNotAllowed);
        }
        local_user(&self.target.name)?;
        self.edit.fences = self.target.iam.store.api.lock_policy_references(&self.next).await?;
        self.edit.fences.push(site.clone());
        self.edit.ensure_live()
    }

    /// Commit only the mapping under the original locks. An empty set has its
    /// own storage generation but is absent from all authorization caches.
    ///
    /// # Errors
    /// Storage, lost lock or unconfirmed publication errors are propagated.
    pub async fn commit(self) -> Result<PolicyBindingRecord> {
        self.commit_tracked(&mut false).await
    }

    /// Report the write independently of the result of any later readback.
    ///
    /// # Errors
    /// Returns the same errors as `commit`. A failed readback does not undo a write.
    pub async fn commit_tracked(self, changed: &mut bool) -> Result<PolicyBindingRecord> {
        *changed = false;
        self.edit.ensure_live()?;
        if self.current.policies == self.next {
            return Ok(self.current);
        }
        let store = &self.target.iam.store;
        let name = self.target.name.as_str();
        let transaction = self.target.group.as_ref();
        let group = transaction.is_some();
        let mapping = MappedPolicy {
            update_at: self.current.edit_at,
            ..MappedPolicy::new(&self.next.join(","))
        };
        store.api.save_binding(name, group, &mapping, &self.edit, transaction).await?;
        *changed = true;
        let now = OffsetDateTime::now_utc();
        match (group, self.next.is_empty()) {
            (true, true) => store.cache.delete_group_policy(name, now),
            (false, true) => store.cache.delete_user_policy(name, now),
            (true, false) => store.cache.add_or_update_group_policy(name, &mapping, now),
            (false, false) => store.cache.add_or_update_user_policy(name, &mapping, now),
        }
        let result = store
            .api
            .binding_record(name, group, Some(&self.edit), transaction, None)
            .await?;
        self.edit.ensure_live()?;
        if result.principal_revision != self.current.principal_revision
            || result.mapping_revision == self.current.mapping_revision
            || result.mapping_revision.is_none()
            || result.policies != self.next
        {
            return Err(Error::other("unconfirmed direct policy binding"));
        }
        Ok(result)
    }
}

/// A policy-only replacement holds the owner, mapping, and every selected
/// document until publication. Group edits also lock the owner before saving.
#[must_use]
pub struct PreparedUserPolicyReplacement<'a> {
    change: PreparedBindingChange<'a>,
    status: AccountStatus,
    groups: Vec<String>,
}

impl IamSys<ObjectStore> {
    async fn locked_access_details(&self, name: &str, edit: &BindingEdit) -> Result<(AccountStatus, Vec<String>)> {
        let api = &self.store.api;
        let (identity, _) = api.locked_regular_user(name, edit).await?;
        let status = if identity.credentials.is_valid() {
            AccountStatus::Enabled
        } else {
            AccountStatus::Disabled
        };
        let groups = api.durable_memberships(name).await?;
        edit.ensure_live()?;
        Ok((status, groups))
    }

    /// Read a regular account's identity, direct policy set and persisted
    /// group membership while holding the shared parent mutation fence.
    ///
    /// # Errors
    /// Rejects nonlocal, absent, unversioned or unreadable principals.
    pub async fn distributed_user_access_record(&self, name: &str) -> Result<UserAccessRecord> {
        local_user(name)?;
        let api = &self.store.api;
        let _parent = self.store.cache.parent_mutation_lock(name).lock_owned().await;
        let _documents = self.store.cache.policy_edit.read().await;
        let edit = api.lock_binding(name, false).await?;
        let deleted_at = self.store.cache.owner_deletion_ahead(name, false);
        let direct = api.binding_record(name, false, Some(&edit), None, deleted_at).await?;
        let (status, groups) = self.locked_access_details(name, &edit).await?;
        Ok(UserAccessRecord { status, direct, groups })
    }

    /// Check the complete access revision but replace only the direct policies.
    ///
    /// # Errors
    /// Fails for stale access, invalid references or missing durable documents.
    pub async fn prepare_user_policy_replacement<'a>(
        &'a self,
        name: &str,
        policies: &[String],
        matches: impl FnOnce(&UserAccessRecord) -> bool + Send,
    ) -> Result<PreparedUserPolicyReplacement<'a>> {
        local_user(name)?;
        let mut change = self
            .lock_binding_target(name, false)
            .await?
            .prepare(BindingChange::Replace, policies, |_| true)
            .await?;
        let (status, groups) = self.locked_access_details(name, &change.edit).await?;
        let record = UserAccessRecord {
            status,
            direct: change.current,
            groups,
        };
        if !matches(&record) {
            return Err(Error::UserRevisionMismatch);
        }
        change.current = record.direct;
        change.edit.fences = self.store.api.lock_policy_references(&change.next).await?;
        Ok(PreparedUserPolicyReplacement {
            change,
            status: record.status,
            groups: record.groups,
        })
    }
}

impl PreparedUserPolicyReplacement<'_> {
    /// Commit only the direct mapping, keeping the account generation intact.
    ///
    /// # Errors
    /// Refuses a missing site lease or a failed or unconfirmed publication.
    pub async fn commit_fenced(mut self, changed: &mut bool, site: &WriteCommitGuard) -> Result<UserAccessRecord> {
        *changed = false;
        if site.is_lock_lost() || site.lock_lost_signal().is_none() {
            return Err(Error::other("missing site fence"));
        }
        self.change.edit.ensure_live()?;
        self.change.edit.fences.push(site.clone());
        let direct = self.change.commit_tracked(changed).await?;
        if site.is_lock_lost() {
            return Err(Error::other("site lock lost"));
        }
        Ok(UserAccessRecord {
            status: self.status,
            direct,
            groups: self.groups,
        })
    }
}
