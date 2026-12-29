// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A standalone creation has one commit point, the create-only write of the
//! regular identity. A short-lived intent records how to undo just our own
//! additions if the process exits before that write. It carries no credential.

mod update;

use super::{
    Error, GroupEdit, GroupInfo, GroupWriteMode, HTTPPreconditions, IAM_CONFIG_PREFIX, IamObjectOptions, IamStorageError,
    IamStore, LoadMode, MappedPolicy, NamespaceLocking, ObjectGroupEdit, ObjectStore, Result, UserIdentity, UserType,
    WriteCommitGuard, delete_iam_config, get_lock_acquire_timeout, get_mapped_policy_path,
    read_config_preserve_empty_with_metadata_opts, save_iam_config_with_opts, user_edit::UserEdit, validate_iam_record_name,
};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;

fn path() -> String {
    format!("{}/initial-access.json", *IAM_CONFIG_PREFIX)
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Intent {
    user: String,
    generation: [u8; 16],
    groups: Vec<OriginalGroup>,
    policies: Option<MappedPolicy>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    replacement: Option<update::Replacement>,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct OriginalGroup {
    name: String,
    updated_at: Option<OffsetDateTime>,
    digest: [u8; 32],
}

fn digest(group: &GroupInfo) -> Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(group)?).into())
}

pub(crate) struct GroupTransactions(pub(super) Vec<(String, ObjectGroupEdit)>);

struct Assignment {
    edit: ObjectGroupEdit,
    group: GroupInfo,
}

struct Mapping {
    path: String,
    guard: WriteCommitGuard,
}

impl Mapping {
    fn opts(&self) -> Result<IamObjectOptions> {
        if self.guard.is_lock_lost() {
            return Err(Error::other("initial policy assignment lock lost"));
        }
        let mut opts = IamObjectOptions {
            max_parity: true,
            ..Default::default()
        };
        opts.add_write_commit_guard(&self.guard);
        Ok(opts)
    }

    async fn read(&self, api: Arc<IamStore>) -> Result<Option<MappedPolicy>> {
        match read_config_preserve_empty_with_metadata_opts(api, &self.path, &self.opts()?).await {
            Ok((bytes, _)) => Ok(Some(ObjectStore::decode_iam_config_strict(&bytes)?)),
            Err(IamStorageError::ConfigNotFound) => Ok(None),
            Err(err) => Err(err.into()),
        }
    }

    async fn save(&self, api: Arc<IamStore>, mapping: &MappedPolicy) -> Result<()> {
        let data = ObjectStore::prepare_data_for_storage(&serde_json::to_vec(mapping)?)?;
        save_iam_config_with_opts(api, &self.path, data, &self.opts()?).await?;
        Ok(())
    }
}

/// If recovery encounters a storage error these owners stay pinned in the IAM
/// instance. The next reload resolves the same intent before exposing a view.
pub(crate) struct Activation {
    api: Arc<IamStore>,
    intent: Intent,
    user: UserEdit,
    groups: Vec<Assignment>,
    mapping: Option<Mapping>,
}

impl ObjectStore {
    pub(crate) async fn lock_initial_groups(&self, names: &[String]) -> Result<GroupTransactions> {
        let mut edits = Vec::with_capacity(names.len());
        for name in names {
            validate_iam_record_name(name)?;
            edits.push((name.clone(), ObjectGroupEdit::acquire(self.api(), name).await?));
        }
        Ok(GroupTransactions(edits))
    }

    async fn lock_initial_mapping(&self, user: &str) -> Result<Mapping> {
        let path = get_mapped_policy_path(user, UserType::Reg, false);
        let lock = self.api().new_ns_lock(Self::BUCKET_NAME, &path).await?;
        let guard = WriteCommitGuard::acquire(&lock, get_lock_acquire_timeout())
            .await
            .map_err(Error::other)?;
        Ok(Mapping { path, guard })
    }

    pub(crate) async fn prepare_initial_access(
        &self,
        user: &str,
        generation: [u8; 16],
        edit: UserEdit,
        groups: GroupTransactions,
        policies: &[String],
    ) -> Result<Activation> {
        let mut originals = Vec::with_capacity(groups.0.len());
        let mut assignments = Vec::with_capacity(groups.0.len());
        let now = OffsetDateTime::now_utc();
        for (name, mut edit) in groups.0 {
            let mut group = edit.lock_record(&name).await?.group;
            if group.members.iter().any(|member| member == user) {
                return Err(Error::UserInUse);
            }
            originals.push(OriginalGroup {
                name,
                updated_at: group.update_at,
                digest: digest(&group)?,
            });
            group.members.push(user.to_owned());
            group.update_at = Some(now);
            assignments.push(Assignment { edit, group });
        }
        let mapping = if policies.is_empty() {
            None
        } else {
            let mapping = self.lock_initial_mapping(user).await?;
            if mapping
                .read(self.api())
                .await?
                .is_some_and(|current| !current.policies.is_empty())
            {
                return Err(Error::UserInUse);
            }
            Some(mapping)
        };
        let intent = Intent {
            user: user.to_owned(),
            generation,
            groups: originals,
            replacement: None,
            policies: (!policies.is_empty()).then(|| MappedPolicy::new(&policies.join(","))),
        };
        Ok(Activation {
            api: self.api(),
            intent,
            user: edit,
            groups: assignments,
            mapping,
        })
    }

    /// The ordinary bootstrap path remains namespace-lock free. Only a durable
    /// intent left by an interrupted standalone writer needs exclusive repair.
    pub(super) async fn interrupted_activation(&self) -> Result<Option<Activation>> {
        let opts = LoadMode::BootstrapNoLock.read_opts();
        let data = match read_config_preserve_empty_with_metadata_opts(self.api(), &path(), &opts).await {
            Ok((data, _)) => data,
            Err(IamStorageError::ConfigNotFound) => return Ok(None),
            Err(err) => return Err(err.into()),
        };
        // Do not make distributed startup depend on lock quorum or try to
        // recover a standalone intent against a different storage topology.
        if self.api().setup_is_dist_erasure().await {
            return Err(Error::other("standalone initial access recovery required"));
        }
        let intent: Intent = Self::decode_iam_config_strict(&data)?;
        validate_iam_record_name(&intent.user)?;
        let names: Vec<_> = intent.groups.iter().map(|g| g.name.clone()).collect();
        if names.len() > 100 || !names.windows(2).all(|pair| pair[0] < pair[1]) || (names.is_empty() && intent.policies.is_none())
        {
            return Err(Error::InvalidArgument);
        }
        let transactions = self.lock_initial_groups(&names).await?;
        let user = self.lock_user(&intent.user).await?;
        let mut groups = Vec::with_capacity(names.len());
        for (name, mut edit) in transactions.0 {
            let group = edit.lock_record(&name).await?.group;
            groups.push(Assignment { edit, group });
        }
        let mapping = if intent.policies.is_some() {
            Some(self.lock_initial_mapping(&intent.user).await?)
        } else {
            None
        };
        Ok(Some(Activation {
            api: self.api(),
            intent,
            user,
            groups,
            mapping,
        }))
    }
}

impl Activation {
    pub(crate) async fn record_intent(&self) -> Result<()> {
        let opts = IamObjectOptions {
            max_parity: true,
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_owned()),
                ..Default::default()
            }),
            ..Default::default()
        };
        let data = ObjectStore::prepare_data_for_storage(&serde_json::to_vec(&self.intent)?)?;
        save_iam_config_with_opts(self.api.clone(), &path(), data, &opts).await?;
        Ok(())
    }

    async fn write_assignments(&self) -> Result<()> {
        for item in &self.groups {
            item.edit.save(&item.group).await?;
        }
        if let (Some(mapping), Some(policies)) = (&self.mapping, &self.intent.policies) {
            mapping.save(self.api.clone(), policies).await?;
        }
        Ok(())
    }

    pub(crate) async fn write(&self, identity: &UserIdentity) -> Result<()> {
        self.write_assignments().await?;
        self.user
            .save_with_assignments(identity, true, &self.assignment_locks()?)
            .await
    }

    fn assignment_locks(&self) -> Result<Vec<&WriteCommitGuard>> {
        let mut locks = Vec::with_capacity(self.groups.len() * 2 + 1);
        for item in &self.groups {
            let GroupWriteMode::Conditional(target) = &item.edit.mode else {
                return Err(Error::GroupRevisionUnavailable);
            };
            locks.extend([&item.edit.guard, target]);
        }
        if let Some(mapping) = &self.mapping {
            locks.push(&mapping.guard);
        }
        if locks.iter().any(|guard| guard.is_lock_lost()) {
            return Err(Error::other("initial assignment lock lost"));
        }
        Ok(locks)
    }

    /// Never undo an ambiguous identity write. The generation proves whether
    /// this is our commit, including when the final write response was lost.
    pub(crate) async fn resolve(&self) -> Result<Option<[u8; 16]>> {
        self.assignment_locks()?;
        if let Some(replacement) = &self.intent.replacement {
            return self.resolve_update(replacement).await;
        }
        let revision = match self.user.current(&self.intent.user).await {
            Ok((user, revision)) if user.sts_generation == Some(self.intent.generation) => Some(revision),
            Ok(_) => return Err(Error::other("unexpected initial access owner")),
            Err(Error::NoSuchUser(_)) => None,
            Err(err) => return Err(err),
        };
        for (item, original) in self.groups.iter().zip(&self.intent.groups) {
            let GroupWriteMode::Conditional(target) = &item.edit.mode else {
                return Err(Error::GroupRevisionUnavailable);
            };
            let mut opts = item.edit.fenced(IamObjectOptions::default())?;
            opts.add_write_commit_guard(target);
            let mut current = ObjectStore::read_group_record(self.api.clone(), &original.name, &opts)
                .await?
                .group;
            let added = current.members.last() == Some(&self.intent.user);
            if added {
                current.members.pop();
                current.update_at = original.updated_at;
            }
            if digest(&current)? != original.digest || (revision.is_some() && !added) {
                return Err(Error::other("unexpected initial membership"));
            }
            if added && revision.is_none() {
                item.edit.save(&current).await?;
            }
        }
        if let (Some(mapping), Some(policies)) = (&self.mapping, &self.intent.policies) {
            let current = mapping.read(self.api.clone()).await?.unwrap_or_default();
            if current.policies == policies.policies {
                if revision.is_none() {
                    // Use the existing empty generation marker. Neither current
                    // nor legacy readers expose it as a direct assignment.
                    mapping.save(self.api.clone(), &MappedPolicy::new("")).await?;
                }
            } else if revision.is_some() || !current.policies.is_empty() {
                return Err(Error::other("unexpected initial policy assignment"));
            }
        }
        match delete_iam_config(self.api.clone(), &path()).await {
            Ok(()) | Err(IamStorageError::ConfigNotFound) => Ok(revision),
            Err(err) => Err(err.into()),
        }
    }

    pub(crate) fn groups(&self) -> impl Iterator<Item = (&str, &GroupInfo)> {
        self.intent
            .groups
            .iter()
            .zip(&self.groups)
            .map(|(original, item)| (original.name.as_str(), &item.group))
    }

    pub(crate) fn mapping(&self) -> Option<&MappedPolicy> {
        self.intent.policies.as_ref()
    }
}

#[cfg(test)]
mod tests {
    mod update;
    use super::super::tests::plugin_delegation_store;
    use super::*;
    use crate::{
        cache::Cache,
        manager::IamCache,
        store::{GroupInfo, Store},
        sys::{IamSys, STATUS_DISABLED},
    };
    use rustfs_credentials::Credentials;
    use serial_test::serial;
    use tokio::time::{Duration, timeout};

    async fn prepared(store: &ObjectStore, user: &str) -> Activation {
        let transactions = store.lock_initial_groups(&["first".into(), "second".into()]).await.unwrap();
        let edit = store.lock_user(user).await.unwrap();
        store
            .prepare_initial_access(user, [9; 16], edit, transactions, &["readonly".to_owned()])
            .await
            .unwrap()
    }

    fn identity(user: &str) -> UserIdentity {
        let mut identity = UserIdentity::new(Credentials {
            access_key: user.to_owned(),
            secret_key: "fixture-secret".into(),
            status: "on".into(),
            ..Default::default()
        });
        identity.sts_generation = Some([9; 16]);
        identity
    }

    async fn seed(store: &ObjectStore) {
        let mut first = GroupInfo::new(vec!["existing".into()]);
        first.status = STATUS_DISABLED.to_owned();
        store.save_group_info("first", first).await.unwrap();
        store.save_group_info("second", GroupInfo::new(Vec::new())).await.unwrap();
    }

    #[tokio::test]
    #[serial]
    async fn initial_access_preflight_and_publication_preserve_existing_group_state() {
        let (_temp, store) = plugin_delegation_store().await;
        seed(&store).await;
        let cache = IamCache::new(store.clone()).await.unwrap();
        let iam = IamSys::new(cache.clone());
        let user = "initial-user";
        let prepare = |groups: Vec<String>, policies: Vec<String>| {
            let iam = &iam;
            async move {
                iam.prepare_user_with_access(user, "fixture-secret".into(), &groups, &policies)
                    .await
            }
        };
        let revision = store.group_record("first").await.unwrap().revision;
        for (groups, policies) in [
            (vec!["first".into(), "missing".into()], vec!["readonly".into()]),
            (vec!["first".into()], vec!["readonly".into(), "missing".into()]),
            (vec!["first".into(), "first".into()], vec![]),
            (vec![], vec!["readonly".into(), "readonly".into()]),
            (vec![], vec!["readonly,readwrite".into()]),
        ] {
            assert!(prepare(groups, policies).await.is_err());
        }
        assert_eq!(store.group_record("first").await.unwrap().revision, revision);
        assert!(store.interrupted_activation().await.unwrap().is_none());
        assert!(iam.get_user(user).await.is_none());
        let before = cache.cache.snapshot();
        let change = prepare(vec!["second".into(), "first".into()], vec!["readonly".into()])
            .await
            .unwrap();
        let legacy = iam.set_group_status("first", false);
        tokio::pin!(legacy);
        assert!(timeout(Duration::from_millis(50), &mut legacy).await.is_err());
        let committed = timeout(Duration::from_secs(8), change.commit()).await.unwrap().unwrap();
        assert!(!before.users.contains_key(user));
        assert!(!before.user_policies.contains_key(user));
        assert!(!before.user_group_memberships.contains_key(user));
        assert_eq!(before.groups["first"].members, ["existing"]);
        let after = cache.cache.snapshot();
        assert_eq!(before.activation_epoch + 1, after.activation_epoch);
        assert_eq!(iam.activation_epoch(), after.activation_epoch);
        assert!(after.users.contains_key(user));
        assert_eq!(after.user_policies[user].policies, "readonly");
        assert_eq!(after.user_group_memberships[user].len(), 2);
        assert_eq!(after.groups["first"].members, ["existing", user]);
        assert_eq!(after.groups["first"].status, STATUS_DISABLED);
        assert_eq!(after.groups["second"].members, [user]);
        drop(after);
        legacy.await.unwrap();
        assert!(matches!(
            prepare(vec![], vec!["readwrite".into()]).await,
            Err(Error::AccessKeyAlreadyExists)
        ));
        let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        assert_eq!(cold.user_status_with_revision(user).await.unwrap().1, Some(committed));
        assert_eq!(cold.get_group_description("first").await.unwrap().members, ["existing", user]);
        assert_eq!(cold.policy_binding_record(user, false).await.unwrap().policies, ["readonly"]);
        assert!(store.interrupted_activation().await.unwrap().is_none());
    }

    #[tokio::test]
    #[serial]
    async fn initial_access_survives_a_legacy_refresh_that_already_loaded_old_groups() {
        let (_temp, store) = plugin_delegation_store().await;
        seed(&store).await;
        let cache = IamCache::new(store).await.unwrap();
        let iam = IamSys::new(cache.clone());
        let barrier = Arc::new((tokio::sync::Notify::new(), tokio::sync::Notify::new()));
        let refresh = crate::manager::GROUP_REFRESH_BARRIER.scope(barrier.clone(), cache.update_groups());
        tokio::pin!(refresh);
        tokio::select! {
            () = barrier.0.notified() => {},
            _ = &mut refresh => panic!("legacy refresh finished before reading groups"),
        }
        let user = "concurrent-creator";
        iam.prepare_user_with_access(user, "fixture-secret".into(), &["first".into()], &["readonly".into()])
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        barrier.1.notify_one();
        let names = refresh.await.unwrap();
        assert!(names.iter().any(|name| name == "first"));
        let view = cache.cache.snapshot();
        assert_eq!(view.groups["first"].members, ["existing", user]);
        assert!(view.user_group_memberships[user].contains("first"));
        assert_eq!(view.user_policies[user].policies, "readonly");
    }

    #[tokio::test]
    #[serial]
    async fn initial_access_recovers_partial_writes_and_an_unconfirmed_commit_on_cold_load() {
        let (_temp, store) = plugin_delegation_store().await;
        seed(&store).await;
        let original = store.group_record("first").await.unwrap().group;
        let user = "recovered-creator";
        for step in 0..=4 {
            let plan = prepared(&store, user).await;
            plan.record_intent().await.unwrap();
            assert!(!serde_json::to_string(&plan.intent).unwrap().contains("fixture-secret"));
            for item in plan.groups.iter().take(step) {
                item.edit.save(&item.group).await.unwrap();
            }
            if step >= 3 {
                plan.mapping
                    .as_ref()
                    .unwrap()
                    .save(store.api(), &MappedPolicy::new("readonly"))
                    .await
                    .unwrap();
            }
            let committed = step == 4;
            if committed {
                plan.user.save(&identity(user), true).await.unwrap();
            }
            drop(plan);
            let cold = Cache::default();
            store.load_all(&cold).await.unwrap();
            let view = cold.snapshot();
            assert_eq!(view.activation_epoch, u64::from(committed));
            assert_eq!(view.users.contains_key(user), committed);
            assert_eq!(view.user_policies.contains_key(user), committed);
            assert_eq!(view.user_group_memberships.contains_key(user), committed);
            for group in ["first", "second"] {
                assert_eq!(view.groups[group].members.iter().any(|id| id == user), committed);
            }
            if !committed {
                assert_eq!(digest(&view.groups["first"]).unwrap(), digest(&original).unwrap());
                assert!(matches!(store.user_record(user).await, Err(Error::NoSuchUser(_))));
            }
            assert!(store.interrupted_activation().await.unwrap().is_none());
        }
    }

    #[tokio::test]
    #[serial]
    async fn initial_access_does_not_undo_a_replaced_owner_or_an_unrelated_group_change() {
        let (_temp, store) = plugin_delegation_store().await;
        seed(&store).await;
        let user = "replacement";
        let plan = prepared(&store, user).await;
        plan.record_intent().await.unwrap();
        plan.write(&identity(user)).await.unwrap();
        let mut replacement = identity(user);
        replacement.sts_generation = Some([8; 16]);
        plan.user.save(&replacement, false).await.unwrap();
        assert!(plan.resolve().await.is_err());
        assert_eq!(plan.user.current(user).await.unwrap().0.sts_generation, Some([8; 16]));
        assert_eq!(
            plan.mapping
                .as_ref()
                .unwrap()
                .read(store.api())
                .await
                .unwrap()
                .unwrap()
                .policies,
            "readonly"
        );
        plan.user.delete(None).await.unwrap();
        let mut changed = plan.groups[0].group.clone();
        changed.status = "enabled".to_owned();
        plan.groups[0].edit.save(&changed).await.unwrap();
        assert!(plan.resolve().await.is_err());
        drop(plan);
        let persisted = store.group_record("first").await.unwrap().group;
        assert_eq!(persisted.status, "enabled");
        assert_eq!(persisted.members, ["existing", user]);
    }

    #[tokio::test]
    #[serial]
    async fn initial_access_partial_assignment_is_invisible_to_legacy_readers_and_notifications() {
        let (_temp, store) = plugin_delegation_store().await;
        seed(&store).await;
        let cache = IamCache::new(store.clone()).await.unwrap();
        let user = "uncommitted-user";
        let mut pending = cache.cache.initial_access.write().await;
        let plan = prepared(&store, user).await;
        plan.record_intent().await.unwrap();
        let plan = pending.insert(plan);
        let staged = &plan.groups[0];
        staged.edit.save(&staged.group).await.unwrap();
        assert_eq!(cache.get_group_description("first").await.unwrap().members, ["existing"]);
        let direct = store.group_record("first");
        let notify = cache.group_notification_handler("first");
        tokio::pin!(direct, notify);
        assert!(timeout(Duration::from_millis(50), &mut direct).await.is_err());
        assert!(timeout(Duration::from_millis(50), &mut notify).await.is_err());
        // Simulate a lost task. Its object guards stay with the pending intent.
        drop(pending);
        assert!(notify.await.is_err());
        assert_eq!(cache.get_group_description("first").await.unwrap().members, ["existing"]);
        store.load_all(&cache.cache).await.unwrap();
        assert_eq!(direct.await.unwrap().group.members, ["existing"]);
        assert!(cache.cache.initial_access.read().await.is_none());
        assert!(!cache.cache.snapshot().users.contains_key(user));
    }
}
