// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional mutations of existing, local IAM users only. No endpoint may
//! turn a stale edit into an upsert or a best-effort cascade.

use super::{Error, IamSys, OffsetDateTime, Result, SITE_REPLICATOR_SERVICE_ACCOUNT, UserIdentity};
use crate::cache::MutationLockState;
use crate::store::object::{ObjectStore, user_edit::UserEdit, validate_iam_record_name};
use rustfs_madmin::AccountStatus;
use rustfs_policy::auth::{ACCOUNT_OFF, ACCOUNT_ON};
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

impl IamSys<ObjectStore> {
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
        validate_iam_record_name(name)?;
        if name == SITE_REPLICATOR_SERVICE_ACCOUNT || crate::is_root_access_key(name) {
            return Err(Error::IAMActionNotAllowed);
        }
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
            self.store.api.ensure_user_unbound(name).await?;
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

impl PreparedUserChange<'_> {
    /// Publish a single identity change before releasing its guards. A
    /// deletion has no successor generation. An unchanged status is a no-op.
    ///
    /// # Errors
    /// Returns the underlying persistence or readback failure.
    pub async fn commit(mut self) -> Result<Option<[u8; 16]>> {
        let cache = &self.iam.store.cache;
        let status = match self.change {
            UserChange::Status(AccountStatus::Enabled) => ACCOUNT_ON,
            UserChange::Status(AccountStatus::Disabled) => ACCOUNT_OFF,
            UserChange::Delete => {
                self.edit.delete().await?;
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
        self.edit.save(&self.current).await?;
        cache.add_or_update_user(self.name, &self.current, OffsetDateTime::now_utc());
        let (published, revision) = self.edit.current(self.name).await?;
        if revision == self.revision || published.credentials.status != status {
            return Err(Error::other("unconfirmed user status"));
        }
        Ok(Some(revision))
    }
}
