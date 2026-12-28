// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::sys::UserAccessRecord;
use rustfs_madmin::AccountStatus;
use std::collections::BTreeSet;

async fn create(store: &ObjectStore, id: &str) -> (IamSys<ObjectStore>, Arc<IamCache<ObjectStore>>) {
    seed(store).await;
    let cache = IamCache::new(store.clone()).await.unwrap();
    let iam = IamSys::new(cache.clone());
    iam.prepare_user_with_access(id, "fixture-secret".into(), &["first".into()], &["readonly".into()])
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    (iam, cache)
}

async fn plan(store: &ObjectStore, id: &str, access: &UserAccessRecord) -> Activation {
    let groups = store.lock_initial_groups(&["first".into(), "second".into()]).await.unwrap();
    store
        .prepare_access_update(id, access, groups, &BTreeSet::from(["first".into()]), Some(&["readwrite".into()]))
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
#[serial]
async fn set_user_access_preserves_disabled_identity_and_serializes_legacy_removal() {
    let (_temp, store) = plugin_delegation_store().await;
    let user = "access-conditional";
    let (iam, cache) = create(&store, user).await;
    iam.set_user_status(user, AccountStatus::Disabled).await.unwrap();
    let (identity, revision) = store.user_record(user).await.unwrap();
    let before = iam.user_access_record(user).await.unwrap();
    assert_eq!(before.groups, ["first"]);
    let old = cache.cache.snapshot();
    let change = iam
        .prepare_user_access(user, &["second".into()], &["first".into()], Some(&["readwrite".into()]), |record| {
            record.direct.principal_revision == before.direct.principal_revision
                && record.direct.mapping_revision == before.direct.mapping_revision
                && record.groups == before.groups
        })
        .await
        .unwrap();
    let legacy = iam.remove_users_from_group("second", vec![user.into()]);
    tokio::pin!(legacy);
    assert!(timeout(Duration::from_millis(50), &mut legacy).await.is_err());
    let mut changed = false;
    let result = timeout(Duration::from_secs(8), change.commit_tracked(&mut changed))
        .await
        .unwrap()
        .unwrap();
    assert!(changed);
    assert_eq!(result.status, AccountStatus::Disabled);
    assert_eq!(result.groups, ["second"]);
    assert_eq!(result.direct.policies, ["readwrite"]);
    assert_ne!(result.direct.mapping_revision, before.direct.mapping_revision);
    // The pinned removal is next in the parent lock's FIFO queue. Read the
    // persisted mapping directly until we poll the removal to completion.
    let current = iam.policy_binding_record(user, false).await.unwrap();
    assert_eq!(current.principal_revision, result.direct.principal_revision);
    assert_eq!(current.mapping_revision, result.direct.mapping_revision);
    assert_eq!(current.policies, ["readwrite"]);
    let (preserved, after) = store.user_record(user).await.unwrap();
    assert_eq!(after, revision);
    assert_eq!(identity.sts_generation, preserved.sts_generation);
    assert!(identity.credentials.secret_key == preserved.credentials.secret_key);
    let view = cache.cache.snapshot();
    assert_eq!(view.activation_epoch, old.activation_epoch + 1);
    assert!(old.user_group_memberships[user].contains("first"));
    assert_eq!(old.user_policies[user].policies, "readonly");
    assert_eq!(view.groups["first"].status, STATUS_DISABLED);
    assert_eq!(view.groups["first"].members, ["existing"]);
    assert!(view.user_group_memberships[user].contains("second"));
    assert_eq!(view.user_policies[user].policies, "readwrite");
    timeout(Duration::from_secs(8), legacy).await.unwrap().unwrap();
    let removed = iam.user_access_record(user).await.unwrap();
    assert_eq!(removed.direct.mapping_revision, result.direct.mapping_revision);
    assert_eq!(removed.status, AccountStatus::Disabled);
    assert!(removed.groups.is_empty());
    assert!(matches!(
        iam.prepare_user_access(user, &["first".into()], &[], None, |record| record.groups == result.groups)
            .await,
        Err(Error::UserRevisionMismatch)
    ));
}

#[tokio::test]
#[serial]
async fn set_user_access_rejects_missing_references_and_never_clears_omitted_policies() {
    let (_temp, store) = plugin_delegation_store().await;
    let user = "access-validation";
    let (iam, cache) = create(&store, user).await;
    let before = iam.user_access_record(user).await.unwrap();
    for (add, remove, policies) in [
        (vec!["second".into()], vec!["missing".into()], None),
        (vec!["second".into()], vec!["first".into()], Some(vec!["missing".into()])),
        (vec!["second".into()], vec!["second".into()], Some(vec![])),
        (vec![], vec![], None),
    ] {
        assert!(
            iam.prepare_user_access(user, &add, &remove, policies.as_deref(), |_| true)
                .await
                .is_err()
        );
    }
    assert!(store.interrupted_activation().await.unwrap().is_none());
    let unchanged = iam.user_access_record(user).await.unwrap();
    assert_eq!(unchanged.groups, before.groups);
    assert_eq!(unchanged.direct.mapping_revision, before.direct.mapping_revision);
    let updated = iam
        .prepare_user_access(user, &["second".into()], &[], None, |_| true)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    assert_eq!(updated.direct.mapping_revision, before.direct.mapping_revision);
    assert_eq!(updated.direct.policies, ["readonly"]);
    let cleared = iam
        .prepare_user_access(user, &[], &[], Some(&[]), |_| true)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    assert_eq!(cleared.groups, ["first", "second"]);
    assert!(cleared.direct.policies.is_empty());
    assert!(!cache.cache.snapshot().user_policies.contains_key(user));
    assert!(cleared.direct.mapping_revision.is_some());
    assert_ne!(cleared.direct.mapping_revision, updated.direct.mapping_revision);
    iam.policy_db_set(user, UserType::Reg, false, "readonly").await.unwrap();
    assert!(matches!(
        iam.prepare_user_access(user, &[], &["first".into()], None, |record| record.direct.mapping_revision
            == before.direct.mapping_revision)
            .await,
        Err(Error::UserRevisionMismatch)
    ));
}

#[tokio::test]
#[serial]
async fn set_user_access_does_not_report_a_write_while_another_user_needs_recovery() {
    let (_temp, store) = plugin_delegation_store().await;
    let owner = "access-recovering";
    let target = "access-waiting";
    let (iam, cache) = create(&store, owner).await;
    iam.prepare_user_creation(target, "fixture-secret".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let current = iam.user_access_record(owner).await.unwrap();
    let edit = iam
        .prepare_user_access(target, &[], &[], Some(&["readonly".into()]), |_| true)
        .await
        .unwrap();
    let pending = plan(&store, owner, &current).await;
    pending.record_intent().await.unwrap();
    *cache.cache.initial_access.write().await = Some(pending);
    let mut changed = true;
    let rejected = timeout(Duration::from_secs(8), edit.commit_tracked(&mut changed))
        .await
        .unwrap();
    assert!(rejected.is_err());
    assert!(!changed);
    assert!(iam.user_access_record(target).await.unwrap().direct.policies.is_empty());
}

#[tokio::test]
#[serial]
async fn set_user_access_recovers_all_precommit_stages_and_a_lost_reply_on_cold_load() {
    let (_temp, store) = plugin_delegation_store().await;
    let user = "access-recovery";
    let (iam, _) = create(&store, user).await;
    let revision = store.user_record(user).await.unwrap().1;
    for step in 0..=4 {
        let current = iam.user_access_record(user).await.unwrap();
        let update = plan(&store, user, &current).await;
        update.record_intent().await.unwrap();
        assert!(!serde_json::to_string(&update.intent).unwrap().contains("fixture-secret"));
        if step == 4 {
            update.write_update().await.unwrap();
        } else if step == 3 {
            update.write_assignments().await.unwrap();
        } else {
            for item in update.groups.iter().take(step) {
                item.edit.save(&item.group).await.unwrap();
            }
        }
        drop(update);
        let cold = Cache::default();
        store.load_all(&cold).await.unwrap();
        let view = cold.snapshot();
        let committed = step == 4;
        assert_eq!(view.groups["first"].members.contains(&user.to_owned()), !committed);
        assert_eq!(view.groups["second"].members.contains(&user.to_owned()), committed);
        assert_eq!(view.groups["first"].status, STATUS_DISABLED);
        assert_eq!(view.user_policies[user].policies, if committed { "readwrite" } else { "readonly" });
        assert_eq!(view.user_group_memberships[user].len(), 1);
        assert_eq!(store.user_record(user).await.unwrap().1, revision);
        assert!(store.interrupted_activation().await.unwrap().is_none());
    }
}

#[tokio::test]
#[serial]
async fn set_user_access_recovery_refuses_an_unrelated_owner_replacement() {
    let (_temp, store) = plugin_delegation_store().await;
    let user = "access-replaced";
    let (iam, _) = create(&store, user).await;
    let current = iam.user_access_record(user).await.unwrap();
    let update = plan(&store, user, &current).await;
    update.record_intent().await.unwrap();
    update.write_assignments().await.unwrap();
    update.user.save(&identity(user), false).await.unwrap();
    assert!(update.resolve().await.is_err());
    drop(update);
    let cold = Cache::default();
    assert!(store.load_all(&cold).await.is_err());
    assert!(!cold.snapshot().users.contains_key(user));
}
