// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Publication acknowledgements read authoritative IAM records. A peer never
//! replays the mutation, including when confirming a deletion.

use super::{Error, IamSys, ObjectStore, OffsetDateTime, Result, validate_target};

impl IamSys<ObjectStore> {
    /// Publish a regular user only if storage still matches the committed
    /// generation. An absent generation means the caller observed a deletion.
    ///
    /// # Errors
    /// Fails on a changed or malformed identity, a conflicting account, or an
    /// unreadable binding. A deletion acknowledgement never deletes storage.
    pub async fn refresh_user_revision(&self, name: &str, expected: Option<[u8; 16]>) -> Result<()> {
        self.publish_regular_user(name, expected, None).await
    }

    /// Publish a direct assignment and its owner from one locked snapshot.
    /// A missing mapping and a persisted empty mapping are different revisions.
    ///
    /// # Errors
    /// Rejects a replacement account, a changed mapping, or unavailable storage.
    pub async fn refresh_user_access_revision(&self, name: &str, principal: [u8; 16], mapping: Option<[u8; 16]>) -> Result<()> {
        self.publish_regular_user(name, Some(principal), Some(mapping)).await
    }

    async fn publish_regular_user(
        &self,
        name: &str,
        expected: Option<[u8; 16]>,
        expected_mapping: Option<Option<[u8; 16]>>,
    ) -> Result<()> {
        validate_target(name)?;
        let cache = &self.store.cache;
        let _parent = cache.parent_mutation_lock(name).lock_owned().await;
        let _service = cache.service_account_mutation_lock().lock().await;
        let _sts = cache.sts_account_mutation_lock(name).lock_owned().await;
        let _documents = cache.policy_edit.write().await;
        // An in-flight mapping notification may have read the old record.
        // Drain those readers before taking the authoritative snapshot.
        let _reload = cache.pause_reload().await;
        let projection = cache.initial_access.write().await;
        if projection.is_some() {
            return Err(Error::other("user activation recovery pending"));
        }
        let api = &self.store.api;
        let edit = api.lock_binding(name, false).await?;
        api.ensure_no_derived_user(name).await?;
        let identity = match api.locked_regular_user(name, &edit).await {
            Ok((identity, revision)) if expected == Some(revision) => Some(identity),
            Err(Error::NoSuchUser(_)) if expected.is_none() => None,
            Ok(_) | Err(Error::NoSuchUser(_)) => return Err(Error::UserRevisionMismatch),
            Err(error) => return Err(error),
        };
        let stored = api.mapping_with_generation(name, false, Some(&edit), None).await?;
        if expected_mapping.is_some_and(|target| target != stored.as_ref().map(|(_, revision)| *revision)) {
            return Err(Error::UserRevisionMismatch);
        }
        let mapping = stored.filter(|(mapping, _)| !mapping.policies.is_empty());
        if identity.is_none() && mapping.is_some() {
            return Err(Error::UserInUse);
        }
        let before = cache.snapshot();
        if before.sts_accounts.contains_key(name) || before.users.get(name).is_some_and(|u| u.credentials.is_service_account()) {
            return Err(Error::AccessKeyAlreadyExists);
        }
        let references = if identity.as_ref().is_some_and(|user| {
            expected_mapping.is_none()
                || before
                    .users
                    .get(name)
                    .is_none_or(|cached| cached.sts_generation != user.sts_generation)
        }) {
            Some(api.cached_owner_references(name, &before).await?)
        } else {
            None
        };
        drop(before);
        edit.ensure_live()?;
        cache.with_write_lock(|snapshot| {
            let now = OffsetDateTime::now_utc();
            let Some(user) = &identity else {
                self.store.forget_regular_user(snapshot, name, now);
                return;
            };
            if let Some(references) = references {
                self.store.retain_cached_groups(snapshot, name, &references.groups, now);
                // A direct assignment miss can fall back to the legacy STS
                // mapping. Force its next lookup to consult current storage.
                snapshot.delete_sts_policy(name, now);
                for (key, current) in references.services {
                    if let Some(child) = current {
                        snapshot.add_or_update_user(&key, &child, now);
                    } else {
                        snapshot.delete_user(&key, now);
                        snapshot.delete_user_policy(&key, now);
                    }
                }
                // A reset invalidates the issuing generation even on a peer
                // whose session notification arrived after the parent's write.
                let sessions = snapshot.state().sts_accounts.clone();
                for (key, child) in sessions.iter() {
                    if child.credentials.parent_user == name && user.sts_generation != child.sts_generation {
                        snapshot.delete_sts_account(key, now);
                    }
                }
            }
            snapshot.add_or_update_user(name, user, now);
            match &mapping {
                Some((assignment, _)) => snapshot.add_or_update_user_policy(name, assignment, now),
                None => snapshot.delete_user_policy(name, now),
            }
        });
        edit.ensure_live()
    }
}
