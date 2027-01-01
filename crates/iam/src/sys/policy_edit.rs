// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Local policy edits. The caller pins the topology and excludes site
//! replication for the whole transaction, including any request receipt.

use super::{Error, IamSys, OffsetDateTime, Policy, PolicyDoc, Result};
use crate::storage_api::local_edit_stamp;
use crate::storage_api::object_store::WriteCommitGuard;
use crate::store::DeletedRecord;
use crate::store::object::{ObjectStore, policy_edit::PolicyEdit};
use rustfs_policy::policy::default::DEFAULT_POLICIES;
use tokio::sync::RwLockWriteGuard;

pub enum PolicyChange {
    Create(Policy),
    Update(Policy),
    Delete,
}

/// The checked document and all locks required to commit it exactly once.
#[must_use]
pub struct PreparedPolicyChange<'a> {
    iam: &'a IamSys<ObjectStore>,
    name: &'a str,
    document: Option<PolicyDoc>,
    create: bool,
    edit: PolicyEdit,
    _mappings: RwLockWriteGuard<'a, ()>,
}

impl IamSys<ObjectStore> {
    /// Read the document and its storage generation from a single object.
    /// Legacy documents without a generation remain readable.
    ///
    /// # Errors
    /// Returns an error for missing or unreadable policy documents.
    pub async fn policy_with_revision(&self, name: &str) -> Result<(Policy, Option<[u8; 16]>)> {
        let record = self.store.api.policy_record(name).await?;
        Ok((record.doc.policy, record.revision))
    }

    /// Publish exactly the stored policy revision under the same lock as a
    /// conditional editor. Never substitute a default policy for a missing one.
    ///
    /// # Errors
    /// A missing or stale document, invalid target or lost lock fails the acknowledgement.
    pub async fn refresh_policy_revision(&self, name: &str, expected: [u8; 16]) -> Result<()> {
        if DEFAULT_POLICIES.iter().any(|(reserved, _)| *reserved == name) {
            return Err(Error::InvalidArgument);
        }
        let cache = &self.store.cache;
        let _documents = cache.policy_edit.write().await;
        let edit = self.store.api.lock_policy(name).await?;
        let record = edit.current().await?;
        if record.revision != Some(expected) {
            return Err(Error::PolicyRevisionMismatch);
        }
        edit.ensure_live()?;
        cache.add_or_update_policy_doc(name, &record.doc, OffsetDateTime::now_utc());
        edit.ensure_live()
    }

    /// Evict a deleted policy only while its storage key is still absent.
    /// Delayed acknowledgements must not evict a recreated policy.
    ///
    /// # Errors
    /// Rejects reserved names, unreadable storage and any live generation.
    pub async fn refresh_policy_absence(&self, name: &str) -> Result<()> {
        if DEFAULT_POLICIES.iter().any(|(reserved, _)| *reserved == name) {
            return Err(Error::InvalidArgument);
        }
        let cache = &self.store.cache;
        let _documents = cache.policy_edit.write().await;
        let edit = self.store.api.lock_policy(name).await?;
        match edit.current().await {
            Err(Error::NoSuchPolicy) => {}
            Err(error) => return Err(error),
            Ok(_) => return Err(Error::PolicyRevisionMismatch),
        }
        edit.ensure_live()?;
        cache.delete_policy_doc(name, OffsetDateTime::now_utc());
        edit.ensure_live()
    }

    /// Prepare a change without publishing it. The
    /// predicate is evaluated only for a stored update or deletion target.
    ///
    /// # Errors
    /// Rejects reserved names, invalid documents, missing or stale generations,
    /// duplicate creates and identity mappings that would outlive the policy.
    pub async fn prepare_policy_change<'a>(
        &'a self,
        name: &'a str,
        change: PolicyChange,
        matches: impl FnOnce([u8; 16]) -> bool + Send,
    ) -> Result<PreparedPolicyChange<'a>> {
        if name.contains(',')
            || name.trim() != name
            || name.chars().any(char::is_control)
            || name.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
            || DEFAULT_POLICIES.iter().any(|(reserved, _)| *reserved == name)
        {
            return Err(Error::InvalidArgument);
        }
        if let PolicyChange::Create(policy) | PolicyChange::Update(policy) = &change {
            if policy.is_empty() || policy.version.is_empty() {
                return Err(Error::InvalidArgument);
            }
            policy.validate()?;
        }

        let mappings = self.store.cache.policy_edit.write().await;
        let edit = self.store.api.lock_policy(name).await?;
        let create = matches!(change, PolicyChange::Create(_));
        let document = match (change, edit.current().await) {
            (PolicyChange::Create(_), Ok(_)) => return Err(Error::PolicyAlreadyExists),
            (PolicyChange::Create(policy), Err(Error::NoSuchPolicy)) => {
                let deleted_at = self.store.cache.deletion_ahead(&DeletedRecord::Policy(name.to_owned()));
                Some(PolicyDoc::new_at(policy, local_edit_stamp(deleted_at)))
            }
            (_, Err(error)) => return Err(error),
            (change, Ok(record)) => {
                let revision = record.revision.ok_or_else(|| Error::other("missing policy revision"))?;
                if !matches(revision) {
                    return Err(Error::PolicyRevisionMismatch);
                }
                if let PolicyChange::Update(policy) = change {
                    let mut doc = record.doc;
                    if doc.version == i64::MAX {
                        return Err(Error::other("invalid policy version"));
                    }
                    let edited_at = local_edit_stamp(doc.update_date);
                    doc.update_at(policy, edited_at);
                    Some(doc)
                } else {
                    None
                }
            }
        };
        // A dangling mapping must not silently grant access when an old name
        // is recreated. Updates intentionally preserve existing assignments.
        if create || document.is_none() {
            let cache = self.store.cache.snapshot();
            if cache
                .user_policies
                .values()
                .chain(cache.group_policies.values())
                .chain(cache.sts_policies.values())
                .any(|mapping| mapping.policies.split(',').any(|id| id.trim() == name))
                || self.roles_map.values().any(|ids| ids.split(',').any(|id| id.trim() == name))
                || self.store.roles.values().flatten().any(|id| id == name)
            {
                return Err(Error::PolicyInUse);
            }
            drop(cache);
            self.store.api.ensure_policy_unbound(name).await?;
        }
        Ok(PreparedPolicyChange {
            iam: self,
            name,
            document,
            create,
            edit,
            _mappings: mappings,
        })
    }
}

impl PreparedPolicyChange<'_> {
    /// Persist and publish the edit before releasing either guard. A deletion
    /// returns no revision. Read back writes under the same object lock.
    ///
    /// # Errors
    /// Returns storage failures, including an unconfirmed new generation.
    pub async fn commit(self) -> Result<Option<[u8; 16]>> {
        self.commit_tracked(&mut false).await
    }

    /// Report the write independently of the result of any later readback.
    ///
    /// # Errors
    /// Returns the same errors as `commit`. A failed readback does not undo a write.
    pub async fn commit_tracked(self, changed: &mut bool) -> Result<Option<[u8; 16]>> {
        self.commit_inner(changed, None).await
    }

    /// Commit an edit while the caller holds the site state lock.
    ///
    /// # Errors
    /// Refuses a missing or lost distributed lease. A failed
    /// readback may follow a successful write, reported through `changed`.
    pub async fn commit_fenced(self, changed: &mut bool, site: &WriteCommitGuard) -> Result<Option<[u8; 16]>> {
        self.commit_inner(changed, Some(site)).await
    }

    async fn commit_inner(self, changed: &mut bool, site: Option<&WriteCommitGuard>) -> Result<Option<[u8; 16]>> {
        *changed = false;
        let cache = &self.iam.store.cache;
        if let Some(doc) = self.document {
            self.edit.save(&doc, self.create, site).await?;
            *changed = true;
            cache.add_or_update_policy_doc(self.name, &doc, OffsetDateTime::now_utc());
            let record = self.edit.current().await?;
            self.edit.ensure_live()?;
            let revision = record
                .revision
                .ok_or_else(|| Error::other("missing committed policy revision"))?;
            if site.is_some_and(WriteCommitGuard::is_lock_lost) {
                return Err(Error::other("site lock lost"));
            }
            Ok(Some(revision))
        } else {
            self.edit.delete(site).await?;
            *changed = true;
            cache.delete_policy_doc(self.name, OffsetDateTime::now_utc());
            self.edit.ensure_live()?;
            if site.is_some_and(WriteCommitGuard::is_lock_lost) {
                return Err(Error::other("site lock lost"));
            }
            Ok(None)
        }
    }
}
