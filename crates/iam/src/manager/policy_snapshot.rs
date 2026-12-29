// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only IAM policy sources from one in-memory publication.

use super::IamCache;
use crate::cache::{CacheEntity, CacheState};
use crate::error::{Error, Result};
use crate::store::{GroupInfo, MappedPolicy, Store};
use crate::sys::{STATUS_DISABLED, STATUS_ENABLED};
use rustfs_madmin::{AccountStatus, UserInfo};
use rustfs_policy::policy::PolicyDoc;
use std::sync::Arc;

pub(super) fn user_info(cache: &CacheState, name: &str) -> Result<UserInfo> {
    let u = match cache.users.get(name) {
        Some(u) => u,
        None => return Err(Error::NoSuchUser(name.to_string())),
    };

    if u.credentials.is_temp() || u.credentials.is_service_account() {
        return Err(Error::IAMActionNotAllowed);
    }

    let mut uinfo = rustfs_madmin::UserInfo {
        status: if u.credentials.is_valid() {
            AccountStatus::Enabled
        } else {
            AccountStatus::Disabled
        },
        updated_at: u.update_at,
        ..Default::default()
    };

    if let Some(p) = cache.user_policies.get(name) {
        uinfo.policy_name = Some(p.policies.clone());
        uinfo.updated_at = Some(p.update_at);
    }

    if let Some(members) = cache.user_group_memberships.get(name) {
        uinfo.member_of = Some(members.iter().cloned().collect());
    }

    Ok(uinfo)
}

/// A read-only user and the policy indexes published alongside it.
/// It provides no credentials or mutation precondition.
pub struct UserPolicySnapshot {
    pub info: UserInfo,
    groups: Arc<CacheEntity<GroupInfo>>,
    group_policies: Arc<CacheEntity<MappedPolicy>>,
    policy_docs: Arc<CacheEntity<PolicyDoc>>,
}

impl UserPolicySnapshot {
    /// Read a member group's bindings, excluding groups disabled for IAM evaluation.
    ///
    /// # Errors
    ///
    /// Returns an error when the group is missing from this publication or has an invalid status.
    pub fn active_group_policies(&self, name: &str) -> Result<Vec<String>> {
        let group = self.groups.get(name).ok_or_else(|| Error::NoSuchGroup(name.to_owned()))?;
        match group.status.as_str() {
            STATUS_ENABLED => Ok(self.group_policies.get(name).map_or_else(Vec::new, MappedPolicy::to_slice)),
            STATUS_DISABLED => Ok(Vec::new()),
            _ => Err(Error::InvalidArgument),
        }
    }

    /// Read a policy document from this publication, if present.
    pub fn policy_doc(&self, name: &str) -> Option<&PolicyDoc> {
        self.policy_docs.get(name)
    }
}

impl<T: Store> IamCache<T> {
    pub(crate) fn user_policy_snapshot(&self, name: &str) -> Result<UserPolicySnapshot> {
        let cache = self.cache.snapshot();
        Ok(UserPolicySnapshot {
            info: user_info(&cache, name)?,
            groups: Arc::clone(&cache.groups),
            group_policies: Arc::clone(&cache.group_policies),
            policy_docs: Arc::clone(&cache.policy_docs),
        })
    }
}
