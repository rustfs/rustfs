// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{initialized_user_store, policy_fixture};
use crate::{
    error::Error,
    manager::IamCache,
    store::Store,
    sys::{BindingChange, IamSys, PolicyChange, UserChange},
};
use serial_test::serial;

#[tokio::test]
#[serial]
async fn peer_revision_rejects_stale_policy_and_does_not_reinstall_a_deleted_document() {
    let (_temp, store) = initialized_user_store().await;
    let writer = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    let cold = IamCache::new(store).await.unwrap();
    let reader = IamSys::new(cold.clone());
    let name = "revision-policy";
    let created = writer
        .prepare_policy_change(name, PolicyChange::Create(policy_fixture()), |_| false)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap()
        .unwrap();
    let changed = writer
        .prepare_policy_change(name, PolicyChange::Update(policy_fixture()), |r| r == created)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap()
        .unwrap();
    assert_ne!(changed, created);
    assert!(matches!(
        reader.refresh_policy_revision(name, created).await,
        Err(Error::PolicyRevisionMismatch)
    ));
    assert!(!cold.cache.snapshot().policy_docs.contains_key(name));
    reader.refresh_policy_revision(name, changed).await.unwrap();
    assert!(cold.cache.snapshot().policy_docs.contains_key(name));
    writer
        .prepare_policy_change(name, PolicyChange::Delete, |r| r == changed)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    assert!(matches!(reader.refresh_policy_revision(name, changed).await, Err(Error::NoSuchPolicy)));
    assert!(reader.refresh_policy_revision("readonly", changed).await.is_err());
}

#[tokio::test]
#[serial]
async fn peer_revision_distinguishes_absent_empty_and_stale_assignments() {
    let (_temp, store) = initialized_user_store().await;
    let writer = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    let cold = IamCache::new(store).await.unwrap();
    let reader = IamSys::new(cold.clone());
    let id = "revision-assignment";
    let principal = writer
        .prepare_user_creation(id, "binding-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    reader.refresh_user_access_revision(id, principal, None).await.unwrap();
    assert!(cold.cache.snapshot().users.contains_key(id));
    let attached = writer
        .lock_binding_target(id, false)
        .await
        .unwrap()
        .prepare(BindingChange::Replace, &["readonly".into()], |old| old.mapping_revision.is_none())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    assert!(attached.mapping_revision.is_some());
    assert!(matches!(
        reader.refresh_user_access_revision(id, principal, None).await,
        Err(Error::UserRevisionMismatch)
    ));
    assert!(!cold.cache.snapshot().user_policies.contains_key(id));
    reader
        .refresh_user_access_revision(id, principal, attached.mapping_revision)
        .await
        .unwrap();
    assert_eq!(cold.cache.snapshot().user_policies[id].policies, "readonly");
    let empty = writer
        .lock_binding_target(id, false)
        .await
        .unwrap()
        .prepare(BindingChange::Replace, &[], |old| old.mapping_revision == attached.mapping_revision)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    assert!(empty.mapping_revision.is_some());
    for stale in [None, attached.mapping_revision] {
        assert!(matches!(
            reader.refresh_user_access_revision(id, principal, stale).await,
            Err(Error::UserRevisionMismatch)
        ));
    }
    reader
        .refresh_user_access_revision(id, principal, empty.mapping_revision)
        .await
        .unwrap();
    assert!(!cold.cache.snapshot().user_policies.contains_key(id));
}

#[tokio::test]
#[serial]
async fn peer_revision_tracks_a_rotation_even_when_the_confirmation_read_fails() {
    use crate::store::object::user_edit::FAIL_SECOND_IDENTITY_READ;
    let (_temp, store) = initialized_user_store().await;
    let iam = IamSys::new(IamCache::new(store).await.unwrap());
    let id = "rotation-confirmation";
    let original = iam
        .prepare_user_creation(id, "initial-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let mut changed = false;
    let result = FAIL_SECOND_IDENTITY_READ
        .scope(
            std::cell::Cell::new(false),
            iam.reset_user_secret_with_revision(id, "new-fixture".into(), |r| r == original, None, &mut changed),
        )
        .await;
    assert!(result.is_err());
    let next = iam.user_status_with_revision(id).await.unwrap().1.unwrap();
    assert_ne!(next, original, "the durable password changed before confirmation failed");
    assert!(changed, "the handler must revoke sessions despite the unconfirmed result");
    assert!(matches!(
        iam.reset_user_secret_with_revision(id, "stale-fixture".into(), |r| r == original, None, &mut changed)
            .await,
        Err(Error::UserRevisionMismatch)
    ));
    assert!(!changed, "a stale precondition must not revoke sessions");
}

#[tokio::test]
#[serial]
async fn peer_revision_verifies_password_rotation_and_never_deletes_a_replacement() {
    let (_temp, store) = initialized_user_store().await;
    let writer = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    let cold = IamCache::new(store.clone()).await.unwrap();
    let reader = IamSys::new(cold.clone());
    let id = "revision-user";
    let original = writer
        .prepare_user_creation(id, "original-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    reader.refresh_user_revision(id, Some(original)).await.unwrap();
    let first = cold.cache.snapshot().users[id].sts_generation;
    let mut changed = false;
    let (revoked, rotated) = writer
        .reset_user_secret_with_revision(id, "rotated-fixture".into(), |r| r == original, None, &mut changed)
        .await
        .unwrap();
    assert!(changed);
    assert_eq!(revoked, Some(0));
    assert_ne!(rotated, original);
    assert_eq!(writer.user_status_with_revision(id).await.unwrap().1, Some(rotated));
    assert!(matches!(
        reader.refresh_user_revision(id, Some(original)).await,
        Err(Error::UserRevisionMismatch)
    ));
    reader.refresh_user_revision(id, Some(rotated)).await.unwrap();
    assert_ne!(cold.cache.snapshot().users[id].sts_generation, first);
    writer
        .prepare_user_change(id, UserChange::Delete, |r| r == rotated)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    reader.refresh_user_revision(id, None).await.unwrap();
    assert!(!cold.cache.snapshot().users.contains_key(id));
    let replacement = writer
        .prepare_user_creation(id, "another-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    reader.refresh_user_revision(id, Some(replacement)).await.unwrap();
    assert!(matches!(reader.refresh_user_revision(id, None).await, Err(Error::UserRevisionMismatch)));
    assert!(cold.cache.snapshot().users.contains_key(id));
    assert!(store.regular_user_revision(id).await.unwrap().is_some());
    assert_eq!(writer.user_status_with_revision(id).await.unwrap().1, Some(replacement));
}

#[tokio::test]
#[serial]
async fn peer_revision_checks_durable_group_memberships_before_replacing_policies() {
    use crate::store::{GroupInfo, MappedPolicy, UserType};
    use rustfs_madmin::AccountStatus;
    let (_temp, store) = initialized_user_store().await;
    let cache = IamCache::new(store.clone()).await.expect("create IAM cache");
    let iam = IamSys::new(cache.clone());
    let name = "access-owner";
    let owner = iam
        .prepare_user_creation(name, "access-fixture".into())
        .await
        .expect("prepare user")
        .commit()
        .await
        .expect("create user");
    // A different node updates membership but its notification has not arrived.
    store
        .save_group_info("cold-members", GroupInfo::new(vec![name.to_owned()]))
        .await
        .expect("write group");
    assert!(!cache.cache.snapshot().user_group_memberships.contains_key(name));
    let access = iam.distributed_user_access_record(name).await.expect("durable access");
    assert_eq!(access.status, AccountStatus::Enabled);
    assert_eq!(access.groups, ["cold-members"]);
    assert_eq!(access.direct.principal_revision, owner);
    assert_eq!(access.direct.mapping_revision, None);
    assert!(matches!(
        iam.prepare_user_policy_replacement(name, &["readonly".into()], |record| record.groups.is_empty())
            .await,
        Err(Error::UserRevisionMismatch)
    ));
    assert!(matches!(store.ensure_no_references(name).await, Err(Error::UserInUse)));

    store
        .save_group_info("cold-members", GroupInfo::new(vec![]))
        .await
        .expect("remove membership");
    let edit = iam
        .prepare_user_policy_replacement(name, &["readonly".into()], |record| {
            record.direct.principal_revision == owner && record.groups.is_empty()
        })
        .await
        .expect("prepare policy-only edit");
    let mapping = MappedPolicy::new("writeonly");
    let contender = store.save_mapping_reference(name, UserType::Reg, false, &mapping, Some(&cache.cache));
    tokio::pin!(contender);
    assert!(futures::poll!(&mut contender).is_pending());
    drop(edit);
    // The test store's local lock cannot stand in for a distributed lease.
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(5), contender)
            .await
            .expect("releases owner lock")
            .is_err()
    );
    assert_eq!(
        iam.distributed_user_access_record(name)
            .await
            .expect("read owner")
            .direct
            .mapping_revision,
        None
    );
}

#[tokio::test]
#[serial]
async fn peer_revision_rejects_stale_legacy_membership_mapping_and_derived_identity() {
    use super::super::ObjectGroupEdit;
    use crate::store::{GroupInfo, MappedPolicy, UserType};
    use rustfs_credentials::Credentials;
    use rustfs_policy::auth::UserIdentity;
    let (_temp, store) = initialized_user_store().await;
    let writer = IamSys::new(IamCache::new(store.clone()).await.expect("create writer cache"));
    let name = "recreated-owner";
    let first = writer
        .prepare_user_creation(name, "identical-fixture".into())
        .await
        .expect("prepare first user")
        .commit()
        .await
        .expect("create first user");
    let stale = IamCache::new(store.clone()).await.expect("load original owner");
    assert!(stale.cache.snapshot().users.contains_key(name));
    writer
        .prepare_user_change(name, UserChange::Delete, |r| r == first)
        .await
        .expect("prepare deletion")
        .commit()
        .await
        .expect("delete original owner");
    let second = writer
        .prepare_user_creation(name, "identical-fixture".into())
        .await
        .expect("prepare replacement")
        .commit()
        .await
        .expect("recreate owner");
    assert_ne!(first, second);

    let observed = stale.cache.snapshot().users[name].clone();
    let mut update = observed.clone();
    update.credentials.secret_key = "new-fixture".into();
    assert!(matches!(
        store
            .upsert_observed_user(name, &mut update, true, Some(Some(&observed)))
            .await,
        Err(Error::UserRevisionMismatch)
    ));
    assert!(matches!(
        store.upsert_observed_user(name, &mut update, true, Some(None)).await,
        Err(Error::AccessKeyAlreadyExists)
    ));
    assert!(matches!(
        store.delete_shared_user(name, Some(Some(&observed))).await,
        Err(Error::UserRevisionMismatch)
    ));

    let group = ObjectGroupEdit::acquire(store.api(), "stale-group")
        .await
        .expect("lock group");
    assert!(matches!(
        group
            .lock_changed_members(&GroupInfo::new(vec![name.to_owned()]), Some(&stale.cache))
            .await,
        Err(Error::UserRevisionMismatch)
    ));
    assert!(matches!(
        store
            .save_mapping_reference(name, UserType::Reg, false, &MappedPolicy::new("readonly"), Some(&stale.cache))
            .await,
        Err(Error::UserRevisionMismatch)
    ));
    for kind in [UserType::Svc, UserType::Sts] {
        let child = UserIdentity::new(Credentials {
            access_key: "stale-child".into(),
            parent_user: name.to_owned(),
            ..Default::default()
        });
        assert!(matches!(
            store
                .save_derived_reference("stale-child", kind, &child, Some(&stale.cache), None)
                .await,
            Err(Error::UserRevisionMismatch)
        ));
        assert!(matches!(store.load_user_identity("stale-child", kind).await, Err(Error::NoSuchUser(_))));
    }
    assert!(matches!(store.group_record("stale-group").await, Err(Error::NoSuchGroup(_))));
    let actual = writer.distributed_user_access_record(name).await.expect("read replacement");
    assert_eq!(actual.direct.principal_revision, second);
    assert_eq!(actual.direct.mapping_revision, None);
    assert!(actual.groups.is_empty());
}

#[tokio::test]
#[serial]
async fn peer_revision_requires_a_distributed_fence_before_any_write() {
    let (_temp, store) = initialized_user_store().await;
    let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
    let local = store.lock_user("local-only").await.expect("local lock");
    let site = &local.guard;
    assert!(site.lock_lost_signal().is_none());
    let mut changed = true;
    let policy = "site-policy";
    let name = "site-user";
    assert!(
        iam.prepare_policy_change(policy, PolicyChange::Create(policy_fixture()), |_| false)
            .await
            .expect("prepare policy")
            .commit_fenced(&mut changed, site)
            .await
            .is_err()
    );
    assert!(!changed);
    assert!(matches!(iam.policy_with_revision(policy).await, Err(Error::NoSuchPolicy)));
    let revision = iam
        .prepare_policy_change(policy, PolicyChange::Create(policy_fixture()), |_| false)
        .await
        .expect("prepare local policy")
        .commit()
        .await
        .expect("create local policy")
        .expect("revision");
    assert!(
        iam.prepare_policy_change(policy, PolicyChange::Update(policy_fixture()), |r| r == revision)
            .await
            .expect("prepare policy update")
            .commit_fenced(&mut changed, site)
            .await
            .is_err()
    );
    assert!(!changed);
    assert_eq!(iam.policy_with_revision(policy).await.expect("read unchanged policy").1, Some(revision));
    assert!(
        iam.prepare_user_creation(name, "first-fixture".into())
            .await
            .expect("prepare user")
            .commit_fenced(site)
            .await
            .is_err()
    );
    assert!(
        store
            .regular_user_revision(name)
            .await
            .expect("inspect missing user")
            .is_none()
    );
    let user = iam
        .prepare_user_creation(name, "first-fixture".into())
        .await
        .expect("prepare local user")
        .commit()
        .await
        .expect("create local user");
    assert!(
        iam.reset_user_secret_with_revision(name, "second-fixture".into(), |r| r == user, Some(site), &mut changed)
            .await
            .is_err()
    );
    assert!(!changed);
    assert!(
        iam.prepare_user_policy_replacement(name, &["readonly".into()], |_| true)
            .await
            .expect("prepare assignment")
            .commit_fenced(&mut changed, site)
            .await
            .is_err()
    );
    assert!(!changed);
    assert!(
        iam.prepare_user_change(name, UserChange::Delete, |r| r == user)
            .await
            .expect("prepare deletion")
            .commit_fenced(&mut changed, site)
            .await
            .is_err()
    );
    assert!(!changed);
    let actual = iam.distributed_user_access_record(name).await.expect("unchanged user");
    assert_eq!(actual.direct.principal_revision, user);
    assert_eq!(actual.direct.mapping_revision, None);
    assert!(actual.groups.is_empty());
}

#[tokio::test]
#[serial]
async fn peer_revision_blocks_corrupt_mappings_and_uncached_children() {
    use crate::store::UserType;
    use rustfs_credentials::Credentials;
    use rustfs_policy::auth::UserIdentity;
    let (_temp, store) = initialized_user_store().await;
    let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
    let name = "protected-owner";
    let revision = iam
        .prepare_user_creation(name, "child-fixture".into())
        .await
        .expect("prepare user")
        .commit()
        .await
        .expect("create user");
    for kind in [UserType::Svc, UserType::Sts] {
        let path = super::super::get_user_identity_path("durable-child", kind);
        let child = UserIdentity::new(Credentials {
            access_key: "durable-child".to_owned(),
            parent_user: name.to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        });
        store.save_iam_config(child, &path).await.expect("seed uncached child");
        assert!(matches!(store.ensure_no_references(name).await, Err(Error::UserInUse)));
        store.delete_iam_config(path).await.expect("remove fixture");
    }
    store.ensure_no_references(name).await.expect("references cleared");
    let path = super::super::get_mapped_policy_path(name, UserType::Reg, false);
    crate::save_iam_config(store.api(), &path, b"invalid mapping".to_vec())
        .await
        .expect("write corrupt mapping");
    assert!(
        iam.prepare_user_change(name, UserChange::Delete, |r| r == revision)
            .await
            .is_err()
    );
    assert!(iam.refresh_user_revision(name, Some(revision)).await.is_err());
    assert_eq!(iam.user_status_with_revision(name).await.expect("read protected owner").1, Some(revision));
}

#[tokio::test]
#[serial]
async fn peer_revision_recreated_owner_does_not_inherit_missed_legacy_removals() {
    use super::test_service_account_identity;
    use crate::store::{GroupInfo, MappedPolicy, UserType};

    let (_temp, store) = initialized_user_store().await;
    let writer = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    let id = "reused-owner";
    let child = "previous-child";
    let group = "previous-group";
    let original = writer
        .prepare_user_creation(id, "same-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    store.save_group_info(group, GroupInfo::new(vec![id.into()])).await.unwrap();
    store
        .save_mapped_policy(group, UserType::Reg, true, MappedPolicy::new("readonly"), None)
        .await
        .unwrap();
    store
        .save_mapped_policy(id, UserType::Sts, false, MappedPolicy::new("writeonly"), None)
        .await
        .unwrap();
    store
        .save_user_identity(child, UserType::Svc, test_service_account_identity(child, id, "child-fixture"), None)
        .await
        .unwrap();

    let reader = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    reader.refresh_user_revision(id, Some(original)).await.unwrap();
    let mut effective = reader.policy_db_get(id, &None).await.unwrap();
    effective.sort_unstable();
    assert_eq!(effective, ["readonly", "writeonly"]);
    assert!(reader.check_key(child).await.unwrap().1);

    // Drop every legacy notification, including the one for the old owner.
    // A peer that acknowledges the replacement must discard the old grants.
    store.save_group_info(group, GroupInfo::new(vec![])).await.unwrap();
    store.delete_mapped_policy(id, UserType::Sts, false).await.unwrap();
    store.delete_user_identity(child, UserType::Svc).await.unwrap();
    writer
        .prepare_user_change(id, UserChange::Delete, |r| r == original)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let replacement = writer
        .prepare_user_creation(id, "same-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    assert_ne!(replacement, original);
    reader.refresh_user_revision(id, Some(replacement)).await.unwrap();
    assert!(reader.check_key(id).await.unwrap().1);
    let mut effective = reader.policy_db_get(id, &None).await.unwrap();
    effective.sort_unstable();
    assert_eq!(
        (reader.user_group_memberships(id), effective, reader.check_key(child).await.unwrap().1),
        (Vec::<String>::new(), Vec::<String>::new(), false)
    );
}

#[tokio::test]
#[serial]
async fn peer_revision_rejects_checked_cache_miss_after_aba_replacement() {
    use super::super::ObjectGroupEdit;
    use crate::store::{GroupInfo, MappedPolicy, UserType};
    use rustfs_credentials::Credentials;
    use rustfs_policy::auth::UserIdentity;

    let (_temp, store) = initialized_user_store().await;
    let writer = IamSys::new(IamCache::new(store.clone()).await.expect("create writer cache"));
    let name = "aba-cache-miss-owner";
    let first = writer
        .prepare_user_creation(name, "first-secret".into())
        .await
        .expect("prepare first user")
        .commit()
        .await
        .expect("create first user");

    let peer_cache = IamCache::new(store.clone()).await.expect("create peer cache");
    let peer = IamSys::new(peer_cache.clone());
    assert!(peer_cache.cache.snapshot().users.contains_key(name));

    writer
        .prepare_user_change(name, UserChange::Delete, |r| r == first)
        .await
        .expect("prepare delete")
        .commit()
        .await
        .expect("delete first user");
    // Peer processes the deletion notification, so its cache observes `name` as absent.
    peer.refresh_user_revision(name, None)
        .await
        .expect("peer observes user deletion");
    assert!(!peer_cache.cache.snapshot().users.contains_key(name));

    // Removing a truly absent member from an existing group still succeeds when !required and cache observed None.
    store
        .save_group_info("cleanup-group", GroupInfo::new(vec![name.to_owned()]))
        .await
        .expect("seed stale group");
    let cleanup_group = ObjectGroupEdit::acquire(store.api(), "cleanup-group")
        .await
        .expect("lock cleanup group");
    let cleanup_guards = cleanup_group
        .lock_changed_members(&GroupInfo::new(vec![]), Some(&peer_cache.cache))
        .await
        .expect("removing truly absent member with checked cache miss must succeed");
    drop(cleanup_guards);
    drop(cleanup_group);

    // Another node creates a replacement user under the same name.
    let second = writer
        .prepare_user_creation(name, "second-secret".into())
        .await
        .expect("prepare replacement")
        .commit()
        .await
        .expect("create replacement");
    assert_ne!(first, second);

    // Every reference mutation and shared delete from the stale peer (whose cache holds None) must fail closed.
    let group = ObjectGroupEdit::acquire(store.api(), "aba-group").await.expect("lock group");
    assert!(matches!(
        group
            .lock_changed_members(&GroupInfo::new(vec![name.to_owned()]), Some(&peer_cache.cache))
            .await,
        Err(Error::UserRevisionMismatch)
    ));
    drop(group);
    assert!(matches!(
        store
            .save_mapping_reference(name, UserType::Reg, false, &MappedPolicy::new("readonly"), Some(&peer_cache.cache))
            .await,
        Err(Error::UserRevisionMismatch)
    ));
    for kind in [UserType::Svc, UserType::Sts] {
        let child = UserIdentity::new(Credentials {
            access_key: "aba-stale-child".into(),
            parent_user: name.to_owned(),
            ..Default::default()
        });
        assert!(matches!(
            store
                .save_derived_reference("aba-stale-child", kind, &child, Some(&peer_cache.cache), None)
                .await,
            Err(Error::UserRevisionMismatch)
        ));
    }
    assert!(matches!(
        store.delete_shared_user(name, Some(None)).await,
        Err(Error::UserRevisionMismatch)
    ));
}

async fn initialized_dist_lock_user_store() -> (tempfile::TempDir, super::ObjectStore) {
    let temp = tempfile::tempdir().expect("distributed delete fixture directory");
    let env = Box::pin(
        rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(temp.path())
            .init_bucket_metadata(false)
            .distributed_locks()
            .build(),
    )
    .await;
    let store = super::ObjectStore::new(env.ecstore);
    store
        .save_iam_config(
            serde_json::json!({"version": 1}),
            format!("{}/format.json", *super::super::IAM_CONFIG_PREFIX),
        )
        .await
        .expect("seed IAM format config");
    (temp, store)
}

#[test]
#[serial]
fn distributed_delete_shared_user_cleans_sts_service_account_mappings_and_mfa() {
    use super::{test_cred, test_service_account_identity};
    use crate::store::{MappedPolicy, UserType};

    std::thread::Builder::new()
        .stack_size(8 * 1024 * 1024)
        .spawn(|| {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .thread_stack_size(8 * 1024 * 1024)
                .enable_all()
                .build()
                .expect("build distributed delete IAM test runtime");
            runtime.block_on(async {
                let _credentials = test_cred();
                let (_temp, store) = Box::pin(initialized_dist_lock_user_store()).await;

                let iam = IamSys::new(Box::pin(IamCache::new(store.clone())).await.expect("create IAM cache"));
                let policy = "cleanup-shared-policy";
                let policy_rev = Box::pin(iam.prepare_policy_change(policy, PolicyChange::Create(policy_fixture()), |_| false))
                    .await
                    .expect("prepare policy")
                    .commit()
                    .await
                    .expect("create policy")
                    .expect("policy revision");

                let user = "cleanup-shared-owner";
                Box::pin(iam.prepare_user_creation(user, "cleanup-secret".into()))
                    .await
                    .expect("prepare user")
                    .commit()
                    .await
                    .expect("create user");
                let observed = store
                    .regular_user_revision(user)
                    .await
                    .expect("read user")
                    .expect("user exists")
                    .0;

                // Seed STS mapping, service account + mapped policy, and MFA record for the user.
                store
                    .save_mapped_policy(user, UserType::Sts, false, MappedPolicy::new(policy), None)
                    .await
                    .expect("seed sts mapping");
                let svc_key = "cleanup-shared-svc";
                store
                    .save_user_identity(svc_key, UserType::Svc, test_service_account_identity(svc_key, user, "svc-secret"), None)
                    .await
                    .expect("seed service account");
                store
                    .save_mapped_policy(svc_key, UserType::Svc, false, MappedPolicy::new(policy), None)
                    .await
                    .expect("seed service account mapping");
                crate::save_iam_config(
                    store.api(),
                    &crate::mfa::store::record_path(user),
                    br#"{"version":1,"status":"enabled"}"#.to_vec(),
                )
                .await
                .expect("seed mfa record");

                Box::pin(store.delete_shared_user(user, Some(Some(&observed))))
                    .await
                    .expect("delete shared user with orphans");

                assert!(matches!(
                    store.load_user_identity(svc_key, UserType::Svc).await,
                    Err(Error::NoSuchUser(_))
                ));
                assert!(
                    store
                        .load_mapped_policy(svc_key, UserType::Svc, false, &mut std::collections::HashMap::new())
                        .await
                        .is_err()
                );
                assert!(
                    store
                        .load_mapped_policy(user, UserType::Sts, false, &mut std::collections::HashMap::new())
                        .await
                        .is_err()
                );
                assert!(
                    !crate::mfa::store::blocks_user_deletion(store.api(), user)
                        .await
                        .expect("check mfa residue")
                );

                // Subsequent V5 CreateUser for the same username must succeed (no STS mapping or MFA residue).
                let fresh = IamSys::new(Box::pin(IamCache::new(store.clone())).await.expect("reload IAM cache"));
                Box::pin(fresh.prepare_user_creation(user, "recreated-secret".into()))
                    .await
                    .expect("prepare recreated user after shared delete")
                    .commit()
                    .await
                    .expect("commit recreated user");

                // Subsequent V5 DeletePolicy must succeed (no orphaned STS or service-account policy mapping).
                Box::pin(fresh.prepare_policy_change(policy, PolicyChange::Delete, |rev| rev == policy_rev))
                    .await
                    .expect("prepare policy delete after shared delete")
                    .commit()
                    .await
                    .expect("delete policy");
            });
        })
        .expect("spawn distributed delete IAM test thread")
        .join()
        .expect("distributed delete IAM test thread panicked");
}
