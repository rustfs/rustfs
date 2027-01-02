// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{initialized_user_store, policy_fixture};
use crate::{
    error::Error,
    manager::IamCache,
    store::Store,
    sys::{BindingChange, IamSys, PolicyChange, UserChange},
};
use rustfs_test_utils::run_cascade_test;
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
    assert!(reader.refresh_policy_absence("readonly").await.is_err());
    reader.refresh_policy_absence(name).await.expect("publish deletion");
    assert!(!cold.cache.snapshot().policy_docs.contains_key(name));
    let recreated = writer
        .prepare_policy_change(name, PolicyChange::Create(policy_fixture()), |_| false)
        .await
        .expect("prepare replacement")
        .commit()
        .await
        .expect("create replacement")
        .expect("replacement generation");
    reader
        .refresh_policy_revision(name, recreated)
        .await
        .expect("publish replacement");
    assert!(matches!(reader.refresh_policy_absence(name).await, Err(Error::PolicyRevisionMismatch)));
    assert!(cold.cache.snapshot().policy_docs.contains_key(name));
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
    use crate::store::object::user_edit::FAIL_IDENTITY_READ;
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
    let result = FAIL_IDENTITY_READ
        .scope(
            std::cell::Cell::new(2),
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
            .upsert_observed_user(name, &mut update, None, true, Some(Some(&observed)))
            .await,
        Err(Error::UserRevisionMismatch)
    ));
    assert!(matches!(
        store.upsert_observed_user(name, &mut update, None, true, Some(None)).await,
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
        iam.prepare_user_change(name, UserChange::Status(rustfs_madmin::AccountStatus::Disabled), |r| r == user)
            .await
            .expect("prepare status change")
            .commit_fenced(&mut changed, site)
            .await
            .is_err()
    );
    assert!(!changed);
    assert_eq!(
        iam.user_status_with_revision(name).await.expect("unchanged status"),
        (rustfs_madmin::AccountStatus::Enabled, Some(user))
    );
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
    let orphan_cache = IamCache::new(store.clone()).await.expect("start peer before first creation");
    let orphan = IamSys::new(orphan_cache.clone());
    let lazy_cache = IamCache::new(store.clone()).await.expect("start peer with on-demand loading");
    let lazy = IamSys::new(lazy_cache.clone());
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
    let legacy = IamSys::new(IamCache::new(store.clone()).await.expect("create legacy peer"));
    let mut previous = legacy.policy_db_get(id, &None).await.expect("read original grants");
    previous.sort_unstable();
    assert_eq!(previous, ["readonly", "writeonly"]);
    assert!(legacy.check_key(child).await.expect("read original service").1);
    reader.refresh_user_revision(id, Some(original)).await.unwrap();
    let mut effective = reader.policy_db_get(id, &None).await.unwrap();
    effective.sort_unstable();
    assert_eq!(effective, ["readonly", "writeonly"]);
    assert!(reader.check_key(child).await.unwrap().1);

    // Two peers receive assignments and a service key before LoadUser.
    store
        .save_mapped_policy(id, UserType::Reg, false, MappedPolicy::new("readwrite"), None)
        .await
        .unwrap();
    for (peer, cache) in [(&orphan, &orphan_cache), (&lazy, &lazy_cache)] {
        peer.load_group(group).await.expect("load membership before owner");
        peer.load_policy_mapping(group, UserType::Reg, true)
            .await
            .expect("load group policy");
        peer.load_policy_mapping(id, UserType::Reg, false)
            .await
            .expect("load direct assignment");
        peer.load_service_account(child).await.expect("load service key before owner");
        assert!(!cache.cache.snapshot().users.contains_key(id));
        assert_eq!(cache.cache.snapshot().user_policies[id].policies, "readwrite");
        assert_eq!(peer.user_group_memberships(id), [group]);
        assert!(cache.cache.snapshot().users.contains_key(child));
    }

    // Drop every legacy notification, including the one for the old owner.
    // A peer that acknowledges the replacement must discard the old grants.
    store.save_group_info(group, GroupInfo::new(vec![])).await.unwrap();
    store.delete_mapped_policy(id, UserType::Reg, false).await.unwrap();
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
    for peer in [&legacy, &orphan] {
        peer.load_user(id, UserType::Reg).await.expect("load only the new owner");
    }
    // A request can be the first lookup, before any new owner notification.
    for peer in [&legacy, &orphan, &lazy] {
        assert!(peer.check_key(id).await.expect("read new owner").1);
        assert_eq!(
            (
                peer.user_group_memberships(id),
                peer.policy_db_get(id, &None).await.expect("read new grants"),
                peer.check_key(child).await.expect("check former service").1
            ),
            (Vec::<String>::new(), Vec::<String>::new(), false)
        );
    }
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
    for kind in [UserType::Reg, UserType::Sts] {
        assert!(matches!(
            store
                .save_mapping_reference(name, kind, false, &MappedPolicy::new("readonly"), Some(&peer_cache.cache))
                .await,
            Err(Error::UserRevisionMismatch)
        ));
    }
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

/// A detached mapping grants nothing, but an attachment that is older than the detachment must not follow it.
#[tokio::test]
#[serial]
async fn peer_revision_an_older_attachment_does_not_follow_a_detachment() {
    use crate::store::UserType;
    let (_temp, store) = initialized_user_store().await;
    let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
    let start = time::OffsetDateTime::now_utc();
    let at = |minutes| start + time::Duration::minutes(minutes);
    let user = "detached-user";
    iam.prepare_user_creation(user, "detached-fixture".into())
        .await
        .expect("prepare user")
        .commit()
        .await
        .expect("create user");
    iam.create_group("detached-group", vec![]).await.expect("create group");
    for (name, group) in [(user, false), ("detached-group", true)] {
        let set = |policy, minutes| iam.policy_db_set_at(name, UserType::Reg, group, policy, at(minutes));
        set("readonly", 1).await.expect("attach");
        set("", 3).await.expect("detach");
        assert_eq!(set("readonly", 2).await.expect("late attachment"), at(3), "{name}");
        assert!(iam.get_mapped_policy_record(name, UserType::Reg, group).await.is_none(), "{name}");
        let stored = store.mapping_updated_at(name, UserType::Reg, group).await;
        assert_eq!(stored.expect("stored mapping"), Some(at(3)), "{name}");
        assert_eq!(set("readonly", 4).await.expect("attach again"), at(4), "{name}");
    }
}

/// The stored record may come from a site whose clock is ahead. The other sites ignore an edit that is not later than it.
#[tokio::test]
#[serial]
async fn peer_revision_v5_edits_are_later_than_what_they_replace() {
    use crate::store::UserType;
    use crate::sys::{BindingChange, UserChange};
    use rustfs_madmin::AccountStatus;
    let (_temp, store) = initialized_user_store().await;
    let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
    let start = time::OffsetDateTime::now_utc();
    let ahead = |hours| start + time::Duration::hours(hours);
    let name = "clock-owner";
    iam.prepare_user_creation(name, "clock-fixture".into())
        .await
        .expect("prepare user")
        .commit()
        .await
        .expect("create user");

    iam.set_user_status_at(name, AccountStatus::Enabled, ahead(1))
        .await
        .expect("status from a peer");
    iam.prepare_user_change(name, UserChange::Status(AccountStatus::Disabled), |_| true)
        .await
        .expect("prepare status")
        .commit()
        .await
        .expect("disable user");
    let (stored, _) = store.user_record(name).await.expect("read user");
    assert!(stored.update_at.is_some_and(|at| at > ahead(1)), "{:?}", stored.update_at);

    for (hours, policies) in [(1, vec!["readwrite".to_owned()]), (3, Vec::new())] {
        for whole_access in [false, true] {
            let at = ahead(hours + i64::from(whole_access));
            iam.policy_db_set_at(name, UserType::Reg, false, "readonly", at)
                .await
                .expect("mapping from a peer");
            // What is sent to the peers takes its time from the record that the edit was checked against.
            let mut edit_at = None;
            if whole_access {
                iam.prepare_user_access(name, &[], &[], Some(&policies), |record| {
                    edit_at = Some(record.direct.edit_at);
                    true
                })
                .await
                .expect("prepare access")
                .commit_tracked(&mut false)
                .await
                .expect("replace access");
            } else {
                iam.lock_binding_target(name, false)
                    .await
                    .expect("lock mapping")
                    .prepare(BindingChange::Replace, &policies, |record| {
                        edit_at = Some(record.edit_at);
                        true
                    })
                    .await
                    .expect("prepare mapping")
                    .commit()
                    .await
                    .expect("replace mapping");
            }
            let stored = store
                .mapping_updated_at(name, UserType::Reg, false)
                .await
                .expect("stored mapping");
            assert!(stored > Some(at), "{stored:?} {policies:?} {whole_access}");
            assert_eq!(stored, edit_at, "{policies:?} {whole_access}");
        }
    }
}

/// What another site sends replaces or removes a record that cannot be decoded. The time in the cache still counts.
#[tokio::test]
#[serial]
async fn peer_revision_a_replicated_change_replaces_an_undecodable_record() {
    use super::super::{get_mapped_policy_path, get_policy_doc_path};
    use crate::store::UserType;
    let (_temp, store) = initialized_user_store().await;
    let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
    let start = time::OffsetDateTime::now_utc();
    let at = |minutes| start + time::Duration::minutes(minutes);
    // One cannot be decrypted, the other one is no such record.
    let damage = async |path: &str, data: &str| {
        crate::save_iam_config(store.api(), path, data.into())
            .await
            .expect("damage record");
    };

    let policy = "damaged-policy";
    let path = get_policy_doc_path(policy).expect("policy path");
    let set = |minutes| iam.set_policy_at(policy, policy_fixture(), at(minutes));
    damage(&path, "{damaged").await;
    assert_eq!(set(2).await.expect("replace policy"), at(2));
    assert_eq!(store.load_policy(policy).await.expect("policy").update_date, Some(at(2)));
    damage(&path, "{\"Version\":1}").await;
    assert_eq!(set(1).await.expect("late edit"), at(2));
    assert_eq!(set(3).await.expect("replace policy again"), at(3));
    assert_eq!(store.load_policy(policy).await.expect("policy").update_date, Some(at(3)));
    damage(&path, "{\"Version\":1}").await;
    assert!(!iam.delete_policy_at(policy, at(2)).await.expect("late deletion"));
    assert!(iam.delete_policy_at(policy, at(4)).await.expect("delete policy"));
    assert!(matches!(store.load_policy(policy).await, Err(Error::NoSuchPolicy)));

    let group = "damaged-group";
    iam.create_group(group, vec![]).await.expect("create group");
    let set = |policy, minutes| iam.policy_db_set_at(group, UserType::Reg, true, policy, at(minutes));
    let path = get_mapped_policy_path(group, UserType::Reg, true);
    damage(&path, "{damaged").await;
    assert_eq!(set("readonly", 2).await.expect("replace mapping"), at(2));
    damage(&path, "{\"version\":\"1\"}").await;
    assert_eq!(set("", 1).await.expect("late detachment"), at(2));
    assert_eq!(set("", 3).await.expect("detach"), at(3));
    let stored = store.mapping_updated_at(group, UserType::Reg, true).await;
    assert_eq!(stored.expect("stored mapping"), Some(at(3)));
}

/// Two nodes of a site share the records, and the cache of one can lack the last change of the other.
#[test]
#[serial]
fn peer_revision_a_late_deletion_spares_what_another_node_has_changed() {
    use crate::sys::{NewServiceAccountOpts, UpdateServiceAccountOpts};

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let writer = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let start = time::OffsetDateTime::now_utc();
        let at = |minutes| start + time::Duration::minutes(minutes);
        let (policy, owner) = ("late-policy", "late-owner");
        writer
            .set_policy_at(policy, policy_fixture(), at(1))
            .await
            .expect("create policy");
        writer
            .prepare_user_creation(owner, "late-fixture".into())
            .await
            .expect("prepare owner")
            .commit()
            .await
            .expect("create owner");
        let (account, _) = writer
            .new_service_account(owner, None, NewServiceAccountOpts::default())
            .await
            .expect("create account");
        let account = account.access_key.as_str();
        let other = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));

        writer
            .set_policy_at(policy, policy_fixture(), at(3))
            .await
            .expect("change policy");
        let change = UpdateServiceAccountOpts {
            session_policy: None,
            secret_key: None,
            name: Some("changed".to_owned()),
            description: None,
            expiration: None,
            status: None,
            parent_user: None,
            allow_site_replicator_account: false,
        };
        writer
            .update_service_account_at(account, change, at(3))
            .await
            .expect("change account");

        assert!(!other.delete_policy_at(policy, at(2)).await.expect("late policy deletion"));
        assert!(
            !other
                .delete_service_account_at(account, at(2))
                .await
                .expect("late account deletion")
        );
        assert_eq!(store.load_policy(policy).await.expect("policy").update_date, Some(at(3)));
        let stored = store.service_account_revision(account).await.expect("read account");
        assert_eq!(stored.expect("account").0.update_at, Some(at(3)));

        assert!(other.delete_policy_at(policy, at(4)).await.expect("policy deletion"));
        assert!(
            other
                .delete_service_account_at(account, at(4))
                .await
                .expect("account deletion")
        );
        assert!(matches!(store.load_policy(policy).await, Err(Error::NoSuchPolicy)));
        assert!(store.service_account_revision(account).await.expect("read account").is_none());
        assert!(other.get_user(account).await.is_none());
    });
}

/// A record may come from a site whose clock is ahead. A peer that has it keeps it if the deletion made here is not later.
#[test]
#[serial]
fn peer_revision_a_deletion_is_later_than_what_it_removes() {
    use crate::store::UserType;
    use crate::sys::{NewServiceAccountOpts, UpdateServiceAccountOpts};
    use rustfs_madmin::AccountStatus;

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let writer = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let start = time::OffsetDateTime::now_utc();
        let ahead = |hours| start + time::Duration::hours(hours);
        let (policy, owner, group) = ("ahead-policy", "ahead-owner", "ahead-group");
        create_local_user(&writer, owner).await;
        writer
            .set_policy_at(policy, policy_fixture(), ahead(1))
            .await
            .expect("policy from a peer");
        let (account, _) = writer
            .new_service_account_at(owner, None, NewServiceAccountOpts::default(), ahead(1))
            .await
            .expect("account from a peer");
        let account = account.access_key.as_str();
        writer
            .add_users_to_group_at(group, vec![owner.to_owned()], ahead(1))
            .await
            .expect("group from a peer");
        // The cache of this node lacks what the other one stores from here on.
        let node = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));

        writer
            .set_policy_at(policy, policy_fixture(), ahead(2))
            .await
            .expect("change policy");
        let deleted_at = node.delete_policy(policy, true).await.expect("delete policy");
        assert!(deleted_at > ahead(2), "policy: {deleted_at}");

        let change = UpdateServiceAccountOpts {
            session_policy: None,
            secret_key: None,
            name: Some("changed".to_owned()),
            description: None,
            expiration: None,
            status: None,
            parent_user: None,
            allow_site_replicator_account: false,
        };
        writer
            .update_service_account_at(account, change, ahead(2))
            .await
            .expect("change account");
        let deleted_at = node
            .delete_service_account_with_revision(account, false)
            .await
            .expect("delete account");
        assert!(deleted_at > Some(ahead(2)), "account: {deleted_at:?}");
        assert!(store.service_account_revision(account).await.expect("read account").is_none());

        let members = || vec![owner.to_owned()];
        let disable = |hours| writer.set_group_status_at(group, false, ahead(hours));
        disable(2).await.expect("disable group");
        let edited_at = node.set_group_status(group, true).await.expect("enable group");
        assert!(edited_at > ahead(2), "group status: {edited_at}");
        disable(4).await.expect("disable group");
        let edited_at = node.add_users_to_group(group, members()).await.expect("add member");
        assert!(edited_at > ahead(4), "group add: {edited_at}");
        disable(6).await.expect("disable group");
        let edited_at = node.remove_users_from_group(group, members()).await.expect("remove member");
        assert!(edited_at > ahead(6), "group removal: {edited_at}");
        let stored = store.group_record(group).await.expect("read group").group;
        assert_eq!(stored.update_at, Some(edited_at));
        writer
            .policy_db_set_at(group, UserType::Reg, true, "readonly", ahead(8))
            .await
            .expect("policy of the group");
        let deleted_at = node.remove_users_from_group(group, Vec::new()).await.expect("delete group");
        assert!(deleted_at > ahead(8), "group: {deleted_at}");

        // The deletion takes the membership and the policy along.
        let (owner, group) = ("ahead-deleted-owner", "ahead-kept-group");
        for (hours, last) in [(1, "user"), (4, "policy"), (7, "group")] {
            create_local_user(&writer, owner).await;
            writer
                .set_user_status_at(owner, AccountStatus::Enabled, ahead(hours))
                .await
                .expect("status from a peer");
            let mut removed_at = ahead(hours);
            if last == "policy" {
                removed_at = ahead(hours + 1);
                writer
                    .policy_db_set_at(owner, UserType::Reg, false, "readonly", removed_at)
                    .await
                    .expect("policy from a peer");
            }
            if last == "group" {
                removed_at = ahead(hours + 2);
                writer
                    .add_users_to_group_at(group, vec![owner.to_owned()], removed_at)
                    .await
                    .expect("membership from a peer");
            }
            let deleted_at = writer.delete_user(owner, false).await.expect("delete user");
            assert!(deleted_at > removed_at, "{last}: {deleted_at}");
            if last == "group" {
                let stored = store.group_record(group).await.expect("read group").group;
                assert!(stored.members.is_empty());
                assert_eq!(stored.update_at, Some(deleted_at));
            }
        }

        let owner = "ahead-emptied-owner";
        create_local_user(&writer, owner).await;
        let attach = |policy, hours| writer.policy_db_set_at(owner, UserType::Reg, false, policy, ahead(hours));
        attach("readonly", 10).await.expect("attach policy");
        attach("", 11).await.expect("detach policy");
        let edit = writer
            .prepare_user_change(owner, UserChange::Delete, |_| true)
            .await
            .expect("prepare deletion");
        let (_, deleted_at) = edit.checked();
        edit.commit().await.expect("delete user");
        assert!(deleted_at > ahead(11), "user: {deleted_at}");
    });
}

/// The other nodes hear which user was deleted, but not which time its groups got. A replicated change that one of them
/// applies next must not give a group an earlier time: the peers have the later one and would ignore the next change made here.
#[test]
#[serial]
fn peer_revision_a_replicated_group_change_keeps_the_later_time_of_another_node() {
    use rustfs_madmin::AccountStatus;

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let writer = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let start = time::OffsetDateTime::now_utc();
        let at = |minutes| start + time::Duration::minutes(minutes);
        let (owner, member, group) = ("dated-owner", "dated-member", "dated-group");
        for user in [owner, member] {
            create_local_user(&writer, user).await;
        }
        writer
            .set_user_status_at(owner, AccountStatus::Enabled, at(60))
            .await
            .expect("status from a site whose clock is ahead");
        writer
            .add_users_to_group_at(group, vec![owner.to_owned()], at(-60))
            .await
            .expect("group");
        let node = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let deleted_at = writer.delete_user(owner, false).await.expect("delete user");
        assert!(deleted_at > at(60), "{deleted_at}");
        node.refresh_user_revision(owner, None).await.expect("hear of the deletion");

        let stored = async || store.group_record(group).await.expect("read group").group;
        let members = || vec![member.to_owned()];
        let added_at = node.add_users_to_group_at(group, members(), at(1)).await;
        assert_eq!(added_at.expect("add member"), deleted_at);
        let info = stored().await;
        assert_eq!((info.members, info.update_at), (members(), Some(deleted_at)));
        let disabled_at = node.set_group_status_at(group, false, at(2)).await;
        assert_eq!(disabled_at.expect("disable group"), deleted_at);
        let info = stored().await;
        assert_eq!((info.status.as_str(), info.update_at), ("disabled", Some(deleted_at)));
        let removed_at = node.remove_users_from_group_at(group, members(), at(3)).await;
        assert_eq!(removed_at.expect("remove member"), deleted_at);
        let info = stored().await;
        assert_eq!((info.members, info.update_at), (Vec::new(), Some(deleted_at)));

        let changed_at = node.set_group_status(group, true).await.expect("enable group here");
        assert!(changed_at > deleted_at, "{changed_at}");
    });
}

/// On shared storage the cache of the node that deletes a user can lack the last change of another node.
#[test]
#[serial]
fn peer_revision_a_shared_user_deletion_is_later_than_what_another_node_stored() {
    use super::test_cred;
    use crate::store::{MappedPolicy, UserType};

    run_cascade_test(async || {
        let _credentials = test_cred();
        let (_temp, store) = Box::pin(initialized_dist_lock_user_store()).await;
        let iam = IamSys::new(Box::pin(IamCache::new(store.clone())).await.expect("create IAM cache"));
        let user = "ahead-shared-owner";
        create_local_user(&iam, user).await;
        let observed = store
            .regular_user_revision(user)
            .await
            .expect("read user")
            .expect("user exists")
            .0;
        let attached_at = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
        let mapping = MappedPolicy {
            update_at: attached_at,
            ..MappedPolicy::new("readonly")
        };
        store
            .save_mapped_policy(user, UserType::Reg, false, mapping, None)
            .await
            .expect("mapping of another node");

        let deleted_at = Box::pin(store.delete_shared_user_at(user, Some(Some(&observed)), None, observed.update_at))
            .await
            .expect("delete shared user");
        assert!(deleted_at > attached_at, "{deleted_at}");
    });
}

/// The deletion of such a record is ahead of the clock as well, and the peers ignore one of the same name that is not later.
#[test]
#[serial]
fn peer_revision_a_record_made_again_is_later_than_its_deletion() {
    use crate::store::{DeletedRecord, UserType};
    use crate::sys::NewServiceAccountOpts;
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let ahead = time::OffsetDateTime::now_utc() + time::Duration::hours(1);

        let policy = "again-policy";
        iam.set_policy_at(policy, policy_fixture(), ahead)
            .await
            .expect("policy from a peer");
        let deleted_at = iam.delete_policy(policy, true).await.expect("delete policy");
        let made_at = iam.set_policy(policy, policy_fixture()).await.expect("make policy again");
        assert!(made_at > deleted_at, "policy: {made_at} {deleted_at}");
        let deleted_at = iam.delete_policy(policy, true).await.expect("delete policy again");
        iam.prepare_policy_change(policy, PolicyChange::Create(policy_fixture()), |_| true)
            .await
            .expect("prepare policy")
            .commit()
            .await
            .expect("create policy");
        let stored = store.load_policy(policy).await.expect("policy").update_date;
        assert!(stored > Some(deleted_at), "policy: {stored:?} {deleted_at}");

        let group = "again-group";
        iam.add_users_to_group_at(group, Vec::new(), ahead)
            .await
            .expect("group from a peer");
        let deleted_at = iam.remove_users_from_group(group, Vec::new()).await.expect("delete group");
        let made_at = iam.add_users_to_group(group, Vec::new()).await.expect("make group again");
        assert!(made_at > deleted_at, "group: {made_at} {deleted_at}");

        let owner = "again-owner";
        let req = AddOrUpdateUserReq {
            secret_key: "again-fixture-secret".to_owned(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        iam.create_user_at(owner, &req, ahead + time::Duration::hours(1))
            .await
            .expect("user from a peer");
        let account = || NewServiceAccountOpts {
            access_key: "again-account".to_owned(),
            secret_key: "again-account-secret".to_owned(),
            ..Default::default()
        };
        iam.new_service_account_at(owner, None, account(), ahead)
            .await
            .expect("account from a peer");
        let deleted_at = iam
            .delete_service_account_with_revision("again-account", false)
            .await
            .expect("delete account");
        let (_, made_at) = iam
            .new_service_account(owner, None, account())
            .await
            .expect("make account again");
        assert!(Some(made_at) > deleted_at, "account: {made_at} {deleted_at:?}");

        // What the user gets then is later than the deletion too, which took all that the earlier one had.
        let deleted_at = iam.delete_user(owner, false).await.expect("delete user");
        let made_at = iam.create_user(owner, &req).await.expect("make user again");
        assert!(made_at > deleted_at, "user: {made_at} {deleted_at}");
        let (_, made_at) = iam.new_service_account(owner, None, account()).await.expect("account");
        assert!(made_at > deleted_at, "account of the user: {made_at} {deleted_at}");
        let made_at = iam
            .policy_db_set(owner, UserType::Reg, false, "readonly")
            .await
            .expect("attach policy");
        assert!(made_at > deleted_at, "policy of the user: {made_at} {deleted_at}");
        let made_at = iam
            .add_users_to_group("again-other-group", vec![owner.to_owned()])
            .await
            .expect("add user to a group");
        assert!(made_at > deleted_at, "group of the user: {made_at} {deleted_at}");

        let deleted_at = iam.delete_user(owner, false).await.expect("delete user again");
        create_local_user(&iam, owner).await;
        let (stored, _) = store.user_record(owner).await.expect("read user");
        assert!(stored.update_at > Some(deleted_at), "user: {:?} {deleted_at}", stored.update_at);

        // A node that has not seen the deletion itself hears of it from the site state.
        let other = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        other.remember_deletion(DeletedRecord::Policy("again-unseen".to_owned()), ahead);
        let made_at = other
            .set_policy("again-unseen", policy_fixture())
            .await
            .expect("make unseen policy");
        assert!(made_at > ahead, "{made_at}");
    });
}

/// A site whose clock is ahead made a user and a group. The policies and accounts that they get here keep the time of this
/// site. Otherwise the peers ignore it when an administrator removes those with an honest clock.
#[test]
#[serial]
fn peer_revision_a_fast_clock_does_not_spread_to_other_records() {
    use crate::store::UserType;
    use crate::sys::NewServiceAccountOpts;
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let start = time::OffsetDateTime::now_utc();
        let ahead = start + time::Duration::hours(2);
        // A removal that a peer makes some time after the changes here.
        let later = start + time::Duration::hours(1);
        let (owner, group) = ("spread-owner", "spread-group");
        let request = AddOrUpdateUserReq {
            secret_key: "spread-fixture-secret".to_owned(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        iam.create_user_at(owner, &request, ahead).await.expect("user from a peer");
        iam.add_users_to_group_at(group, vec![owner.to_owned()], ahead)
            .await
            .expect("group from a peer");

        let (account, _) = iam
            .new_service_account(owner, None, NewServiceAccountOpts::default())
            .await
            .expect("create account");
        let removed = iam.delete_service_account_at(&account.access_key, later).await;
        assert!(removed.expect("delete account"), "the deletion on a peer counts");
        for (name, is_group) in [(owner, false), (group, true)] {
            let mut edit_at = None;
            let edit = iam
                .lock_binding_target(name, is_group)
                .await
                .expect("lock mapping")
                .prepare(BindingChange::Attach, &["readonly".to_owned()], |record| {
                    edit_at = Some(record.edit_at);
                    true
                })
                .await
                .expect("prepare mapping");
            drop(edit);
            assert!(edit_at.is_some_and(|at| at < later), "{name}: {edit_at:?}");
            let attached_at = iam
                .policy_db_set(name, UserType::Reg, is_group, "readonly")
                .await
                .expect("attach policy");
            assert!(attached_at < later, "{name}: {attached_at}");
            iam.policy_db_set_at(name, UserType::Reg, is_group, "", later)
                .await
                .expect("detach policy");
            let mapping = iam.get_mapped_policy_record(name, UserType::Reg, is_group).await;
            assert!(mapping.is_none(), "{name}: the detachment on a peer counts");
        }
    });
}

/// A change of the status or name dates the whole record. A site that missed an earlier change has the old values under the
/// same time then, and the complete record of another site replaces them, whichever value sorts first.
#[test]
#[serial]
fn peer_revision_a_complete_record_replaces_missed_fields_with_the_same_time() {
    use crate::sys::{NewServiceAccountOpts, UpdateServiceAccountOpts};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::auth::{ACCOUNT_OFF, ACCOUNT_ON};
    use rustfs_policy::policy::{Policy, canonical_policy_json};

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let start = time::OffsetDateTime::now_utc();
        let at = |minutes| start + time::Duration::minutes(minutes);
        let canonical = |policy: &Policy| canonical_policy_json(serde_json::to_value(policy).expect("encode policy"));
        let deny = br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"admin:GetPolicy"}]}"#;
        let first = ("a-first-fixture-secret", policy_fixture());
        let second = ("z-second-fixture-secret", Policy::parse_config(deny).expect("parse policy"));
        let owner = "missed-owner";
        create_local_user(&iam, owner).await;
        for (round, [old, new]) in [[&first, &second], [&second, &first]].into_iter().enumerate() {
            let user = format!("missed-user-{round}");
            let write = async |secret: &str, status: AccountStatus, minutes: i64| {
                let request = AddOrUpdateUserReq {
                    secret_key: secret.to_owned(),
                    policy: None,
                    status,
                };
                iam.create_user_at(&user, &request, at(minutes))
                    .await
                    .expect("user from a peer");
                let stored = iam.get_user(&user).await.expect("user").credentials;
                (stored.secret_key, stored.status)
            };
            let expect = |secret: &str, status: &str| (secret.to_owned(), status.to_owned());
            write(old.0, AccountStatus::Enabled, 0).await;
            iam.set_user_status_at(&user, AccountStatus::Enabled, at(2))
                .await
                .expect("status from a peer");
            assert_eq!(write(new.0, AccountStatus::Enabled, 2).await, expect(new.0, ACCOUNT_ON));
            assert_eq!(write(old.0, AccountStatus::Disabled, 2).await, expect(old.0, ACCOUNT_OFF));
            assert_eq!(write(new.0, AccountStatus::Enabled, 2).await, expect(new.0, ACCOUNT_OFF));

            let account = format!("missed-account-{round}");
            let opts = NewServiceAccountOpts {
                access_key: account.clone(),
                secret_key: old.0.to_owned(),
                session_policy: Some(old.1.clone()),
                ..Default::default()
            };
            iam.new_service_account_at(owner, None, opts, at(0))
                .await
                .expect("account from a peer");
            // Without `complete` the change names some fields only, like the one that a site sends at once.
            let update = async |complete: Option<&(&str, Policy)>, name: &str, status: Option<&str>, minutes: i64| {
                let change = UpdateServiceAccountOpts {
                    session_policy: complete.map(|(_, policy)| policy.clone()),
                    secret_key: complete.map(|(secret, _)| (*secret).to_owned()),
                    name: Some(name.to_owned()),
                    description: None,
                    expiration: None,
                    status: status.map(str::to_owned),
                    parent_user: None,
                    allow_site_replicator_account: false,
                };
                iam.replicate_service_account_at(&account, change, at(minutes))
                    .await
                    .expect("account from a peer");
                let stored = iam.get_user(&account).await.expect("account").credentials;
                (stored.secret_key, stored.status)
            };
            assert_eq!(update(None, "renamed", None, 2).await, expect(old.0, ACCOUNT_ON));
            let stored = update(Some(new), "complete", Some(ACCOUNT_ON), 2).await;
            assert_eq!(stored, expect(new.0, ACCOUNT_ON));
            let (credentials, session_policy) = iam.get_service_account(&account).await.expect("account");
            assert_eq!(credentials.name.as_deref(), Some("complete"));
            assert_eq!(canonical(&session_policy.expect("session policy")), canonical(&new.1));

            update(None, "disabled", Some(ACCOUNT_OFF), 3).await;
            let stored = update(Some(old), "complete", Some(ACCOUNT_ON), 3).await;
            assert_eq!(stored, expect(old.0, ACCOUNT_OFF), "a disabled account stays disabled");
        }
    });
}

/// Two sites can give different edits of a policy or mapping the same time, and each receives the edit of the other one. These
/// are always sent whole, so the content decides. Of a user that only goes for the status.
#[test]
#[serial]
fn peer_revision_edits_with_the_same_time_end_alike_in_both_orders() {
    use crate::store::UserType;
    use rustfs_madmin::AccountStatus;
    use rustfs_policy::policy::{Policy, canonical_policy_json};

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let start = time::OffsetDateTime::now_utc();
        let at = |minutes| start + time::Duration::minutes(minutes);
        let other_policy = || {
            Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"admin:GetPolicy"}]}"#)
                .expect("parse policy")
        };
        let canonical = |policy: &Policy| canonical_policy_json(serde_json::to_value(policy).expect("encode policy"));
        let document = |edit| if edit == 0 { policy_fixture() } else { other_policy() };
        let mut kept = Vec::new();
        for (round, order) in [[0, 1], [1, 0]].into_iter().enumerate() {
            let policy = format!("tied-policy-{round}");
            for edit in order {
                let stamp = iam.set_policy_at(&policy, document(edit), at(1)).await.expect("policy edit");
                assert_eq!(stamp, at(1));
            }
            let stored_policy = canonical(&store.load_policy(&policy).await.expect("policy").policy);

            let user = format!("tied-user-{round}");
            create_local_user(&iam, &user).await;
            let attach = |policy, minutes| iam.policy_db_set_at(&user, UserType::Reg, false, policy, at(minutes));
            for edit in order {
                attach(["readonly", "readwrite,readonly"][edit], 1)
                    .await
                    .expect("mapping edit");
            }
            let mapping = iam.get_mapped_policy_record(&user, UserType::Reg, false).await;
            let mapping = mapping.expect("mapping").policies;
            for edit in order {
                attach(["readonly", ""][edit], 2).await.expect("mapping edit");
            }
            let detached = iam.get_mapped_policy_record(&user, UserType::Reg, false).await.is_none();
            assert!(detached, "round {round}: a detachment wins");

            for edit in order {
                let status = if edit == 0 {
                    AccountStatus::Enabled
                } else {
                    AccountStatus::Disabled
                };
                iam.set_user_status_at(&user, status, at(3)).await.expect("status edit");
            }
            let status = iam.get_user(&user).await.expect("user").credentials.status;
            assert_eq!(status, rustfs_policy::auth::ACCOUNT_OFF, "round {round}: a disabled user stays disabled");

            kept.push((stored_policy, mapping));
        }
        assert_eq!(kept[0], kept[1]);
    });
}

/// An older edit on one node has read the stored policy when another node makes a newer one.
#[tokio::test]
#[serial]
async fn peer_revision_a_policy_keeps_the_newest_edit_of_two_nodes() {
    use tokio::{
        sync::Notify,
        time::{Duration, timeout},
    };
    let (_temp, store) = initialized_user_store().await;
    let first = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
    let second = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
    let start = time::OffsetDateTime::now_utc();
    let at = |minutes| start + time::Duration::minutes(minutes);
    let policy = "contended-policy";

    let barrier = std::sync::Arc::new((Notify::new(), Notify::new()));
    let older = super::super::POLICY_EDIT_BARRIER.scope(barrier.clone(), second.set_policy_at(policy, policy_fixture(), at(1)));
    let newer = async {
        barrier.0.notified().await;
        let mut edit = std::pin::pin!(first.set_policy_at(policy, policy_fixture(), at(2)));
        // It ends here only if nothing keeps it from overtaking the older edit.
        let overtaken = timeout(Duration::from_millis(100), &mut edit).await;
        barrier.1.notify_one();
        match overtaken {
            Ok(written) => written,
            Err(_) => edit.await,
        }
    };
    let (older, newer) = tokio::join!(older, newer);
    older.expect("older edit");
    assert_eq!(newer.expect("newer edit"), at(2));
    assert_eq!(store.load_policy(policy).await.expect("policy").update_date, Some(at(2)));
    assert_eq!(
        second
            .set_policy_at(policy, policy_fixture(), at(1))
            .await
            .expect("late edit"),
        at(2)
    );
}

/// A change that was under way when its user was deleted can end after that. Only the store knows of it after a restart.
#[test]
#[serial]
fn peer_revision_a_repeated_user_deletion_removes_what_older_changes_left() {
    use super::test_service_account_identity;
    use crate::{
        store::{GroupInfo, MappedPolicy, UserType},
        sys::SITE_REPLICATOR_SERVICE_ACCOUNT,
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.expect("create IAM cache"));
        let start = time::OffsetDateTime::now_utc() - time::Duration::hours(1);
        let at = |minutes| start + time::Duration::minutes(minutes);
        let (name, group) = ("left-behind-owner", "left-behind-group");
        let user = AddOrUpdateUserReq {
            secret_key: "left-behind-fixture".to_owned(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        iam.create_user_at(name, &user, at(1)).await.expect("create user");
        assert!(iam.delete_user_at(name, false, at(3)).await.expect("delete user"));

        for kind in [UserType::Reg, UserType::Sts] {
            let mut mapping = MappedPolicy::new("readonly");
            mapping.update_at = at(2);
            store
                .save_mapped_policy(name, kind, false, mapping, None)
                .await
                .expect("older mapping");
        }
        store
            .save_group_info(group, GroupInfo::new(vec![name.to_owned()]))
            .await
            .expect("older membership");
        let accounts = [
            ("left-behind-older", at(2), false),
            ("left-behind-newer", at(4), true),
            (SITE_REPLICATOR_SERVICE_ACCOUNT, at(2), true),
        ];
        for (key, changed_at, _) in accounts {
            let mut account = test_service_account_identity(key, name, "service-fixture");
            account.update_at = Some(changed_at);
            store
                .save_user_identity(key, UserType::Svc, account, None)
                .await
                .expect("service account");
        }

        assert!(iam.delete_user_at(name, false, at(3)).await.expect("repeated deletion"));
        for kind in [UserType::Reg, UserType::Sts] {
            let stored = store.mapping_updated_at(name, kind, false).await;
            assert_eq!(stored.expect("read mapping"), None, "{kind:?}");
        }
        assert!(store.durable_memberships(name).await.expect("memberships").is_empty());
        for (key, _, stays) in accounts {
            let stored = store.service_account_revision(key).await.expect("read account");
            assert_eq!(stored.is_some(), stays, "{key}");
        }
        iam.create_user_at(name, &user, at(5)).await.expect("the name is free");
    });
}

async fn create_local_user(iam: &IamSys<super::ObjectStore>, name: &str) {
    Box::pin(iam.prepare_user_creation(name, "local-fixture-secret".into()))
        .await
        .expect("prepare user")
        .commit()
        .await
        .expect("create user");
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

    run_cascade_test(async || {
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
        Box::pin(seed_enrollment(&store, user)).await;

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
}

#[test]
#[serial]
fn peer_revision_legacy_delete_clears_owned_grants_and_enrollment_before_name_reuse() {
    run_cascade_test(async || {
        use super::test_service_account_identity;
        use crate::{
            mfa::{MfaRecord, TotpSecret, store as mfa},
            store::{MappedPolicy, UserType},
        };
        use std::collections::HashMap;
        use time::OffsetDateTime;

        let (_temp, store) = initialized_user_store().await;
        let writer = IamSys::new(IamCache::new(store.clone()).await.expect("create writer"));
        let name = "cleanup-owner";
        let child = "cleanup-child";
        let other = "retained-owner";
        let other_child = "retained-child";
        for (parent, key) in [(name, child), (other, other_child)] {
            writer
                .prepare_user_creation(parent, "owner-fixture".into())
                .await
                .expect("prepare owner")
                .commit()
                .await
                .expect("persist owner");
            store
                .save_user_identity(key, UserType::Svc, test_service_account_identity(key, parent, "service-fixture"), None)
                .await
                .expect("persist service account");
            for (principal, kind) in [(key, UserType::Svc), (parent, UserType::Sts)] {
                store
                    .save_mapped_policy(principal, kind, false, MappedPolicy::new("readonly"), None)
                    .await
                    .expect("persist mapping");
            }
            let now = OffsetDateTime::now_utc();
            let mut record = MfaRecord::new(parent, now);
            record.begin_enrollment(&TotpSecret::generate(), now);
            store
                .save_iam_config(record, mfa::record_path(parent))
                .await
                .expect("seed pending enrollment");
            assert!(
                mfa::blocks_user_deletion(store.api(), parent)
                    .await
                    .expect("read pending enrollment")
            );
        }

        let cache = IamCache::new(store.clone()).await.expect("reload both owners");
        assert!(cache.cache.snapshot().users.contains_key(child));
        cache.delete_user(name, UserType::Reg).await.expect("delete original user");
        assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
        assert!(
            store
                .service_account_revision(child)
                .await
                .expect("check deleted child")
                .is_none()
        );
        for (principal, kind) in [(child, UserType::Svc), (name, UserType::Sts)] {
            assert!(matches!(
                store.load_mapped_policy(principal, kind, false, &mut HashMap::new()).await,
                Err(Error::NoSuchPolicy)
            ));
        }
        assert!(
            mfa::load(store.api(), name, OffsetDateTime::now_utc())
                .await
                .expect("read removed enrollment")
                .is_new()
        );
        assert!(
            store
                .service_account_revision(other_child)
                .await
                .expect("check unrelated child")
                .is_some()
        );
        for (principal, kind) in [(other_child, UserType::Svc), (other, UserType::Sts)] {
            let mut mappings = HashMap::new();
            store
                .load_mapped_policy(principal, kind, false, &mut mappings)
                .await
                .expect("retain unrelated mapping");
            assert_eq!(mappings[principal].policies, "readonly");
        }
        assert!(
            mfa::blocks_user_deletion(store.api(), other)
                .await
                .expect("retain unrelated enrollment")
        );
        let replacement = IamSys::new(cache);
        replacement
            .prepare_user_creation(name, "owner-fixture".into())
            .await
            .expect("prepare replacement")
            .commit()
            .await
            .expect("recreate owner");
        assert!(
            replacement
                .policy_db_get(name, &None)
                .await
                .expect("read replacement grants")
                .is_empty()
        );
        let reopened = IamSys::new(IamCache::new(store).await.expect("restart from storage"));
        assert!(
            reopened
                .policy_db_get(name, &None)
                .await
                .expect("read grants after restart")
                .is_empty()
        );
    });
}

#[tokio::test]
#[serial]
async fn peer_revision_legacy_delete_checks_enrollment_ownership_before_removing_grants() {
    use crate::{
        mfa::{MfaRecord, store::record_path},
        store::{MappedPolicy, UserType},
    };
    let (_temp, store) = initialized_user_store().await;
    let cache = IamCache::new(store.clone()).await.unwrap();
    let iam = IamSys::new(cache.clone());
    let name = "mismatched-enrollment";
    let revision = iam
        .prepare_user_creation(name, "owner-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let path = record_path(name);
    let foreign = MfaRecord::new("other-owner", time::OffsetDateTime::now_utc());
    store.save_iam_config(&foreign, &path).await.unwrap();
    let policy = super::super::get_mapped_policy_path(name, UserType::Sts, false);
    store.save_iam_config(MappedPolicy::new("readonly"), &policy).await.unwrap();
    assert!(cache.delete_user(name, UserType::Reg).await.is_err());
    assert_eq!(store.user_record(name).await.unwrap().1, Some(revision));
    assert!(cache.cache.snapshot().users.contains_key(name));
    assert!(store.load_iam_config_strict::<MfaRecord>(&path).await.unwrap() == foreign);
    assert_eq!(store.load_iam_config_strict::<MappedPolicy>(&policy).await.unwrap().policies, "readonly");
}

#[tokio::test]
#[serial]
async fn peer_revision_legacy_delete_and_delayed_notification_preserve_a_reassigned_service() {
    use super::test_service_account_identity;
    use crate::store::{MappedPolicy, UserType};

    let (_temp, store) = initialized_user_store().await;
    let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    let original = "previous-owner";
    let replacement = "next-owner";
    let key = "reused-service";
    for owner in [original, replacement] {
        iam.prepare_user_creation(owner, "owner-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
    }
    store
        .save_user_identity(key, UserType::Svc, test_service_account_identity(key, original, "old-fixture"), None)
        .await
        .unwrap();
    let writer = IamCache::new(store.clone()).await.unwrap();
    let peer = IamCache::new(store.clone()).await.unwrap();
    assert_eq!(writer.cache.snapshot().users[key].credentials.parent_user, original);
    assert_eq!(peer.cache.snapshot().users[key].credentials.parent_user, original);

    // Both caches missed the transfer. Neither may delete by the old child name.
    store
        .save_user_identity(key, UserType::Svc, test_service_account_identity(key, replacement, "new-fixture"), None)
        .await
        .unwrap();
    store
        .save_mapped_policy(key, UserType::Svc, false, MappedPolicy::new("writeonly"), None)
        .await
        .unwrap();
    let before = store.service_snapshot(key).await.unwrap().unwrap().generation.unwrap();
    writer.delete_user(original, UserType::Reg).await.unwrap();
    peer.user_notification_handler(original, UserType::Reg).await.unwrap();
    let current = store
        .service_snapshot(key)
        .await
        .unwrap()
        .expect("replacement service survived");
    assert_eq!(current.generation, Some(before));
    assert_eq!(current.identity.credentials.parent_user, replacement);
    let path = super::super::get_mapped_policy_path(key, UserType::Svc, false);
    assert_eq!(store.load_iam_config_strict::<MappedPolicy>(path).await.unwrap().policies, "writeonly");
}

#[tokio::test]
#[serial]
async fn peer_revision_local_v5_rejects_a_sts_parent_binding_on_delete_and_recreation() {
    use crate::store::{MappedPolicy, UserType};

    let (_temp, store) = initialized_user_store().await;
    assert!(!store.distributed());
    let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    let name = "local-sts-parent";
    let external = "external-sts-parent";
    store
        .save_mapped_policy(external, UserType::Sts, false, MappedPolicy::new("readonly"), None)
        .await
        .unwrap();
    let revision = iam
        .prepare_user_creation(name, "owner-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    // The mapping need not be in this node's cache to grant access.
    store
        .save_mapped_policy(name, UserType::Sts, false, MappedPolicy::new("writeonly"), None)
        .await
        .unwrap();
    assert!(matches!(
        iam.prepare_user_change(name, UserChange::Delete, |current| current == revision)
            .await,
        Err(Error::UserInUse)
    ));
    assert_eq!(store.user_record(name).await.unwrap().1, Some(revision));
    store.delete_mapped_policy(name, UserType::Sts, false).await.unwrap();
    iam.prepare_user_change(name, UserChange::Delete, |current| current == revision)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();

    // Simulate a grant left behind by an older writer after deletion.
    store
        .save_mapped_policy(name, UserType::Sts, false, MappedPolicy::new("writeonly"), None)
        .await
        .unwrap();
    assert!(matches!(
        iam.prepare_user_creation(name, "replacement-fixture".into()).await,
        Err(Error::UserInUse)
    ));
    assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
    for (principal, expected) in [(name, "writeonly"), (external, "readonly")] {
        let path = super::super::get_mapped_policy_path(principal, UserType::Sts, false);
        assert_eq!(store.load_iam_config_strict::<MappedPolicy>(path).await.unwrap().policies, expected);
    }
}

#[tokio::test]
#[serial]
async fn peer_revision_v5_recreation_forgets_a_removed_sts_parent_grant() {
    use crate::store::{MappedPolicy, UserType};

    let (_temp, store) = initialized_user_store().await;
    let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    let name = "cached-sts-parent";
    let revision = iam
        .prepare_user_creation(name, "owner-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    store
        .save_mapped_policy(name, UserType::Sts, false, MappedPolicy::new("writeonly"), None)
        .await
        .unwrap();
    assert_eq!(iam.policy_db_get(name, &None).await.unwrap(), ["writeonly"]);

    // The peer removed the grant but this process missed its notification.
    store.delete_mapped_policy(name, UserType::Sts, false).await.unwrap();
    iam.prepare_user_change(name, UserChange::Delete, |current| current == revision)
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let replacement = iam
        .prepare_user_creation(name, "replacement-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    assert_ne!(replacement, revision);
    assert!(iam.policy_db_get(name, &None).await.unwrap().is_empty());
}

fn removal_intent_path(name: &str) -> String {
    format!("config/mfa/{name}/user-removal.json")
}

async fn seed_enrollment(store: &super::super::ObjectStore, name: &str) -> (crate::mfa::MfaRecord, [u8; 16]) {
    use crate::mfa::{
        MfaRecord, TotpSecret,
        store::{self as mfa, EnrollmentRevision},
    };
    let now = time::OffsetDateTime::now_utc();
    let mut record = MfaRecord::new(name, now);
    record.secret_b32 = Some(TotpSecret::generate().to_base32());
    record.activated_at = Some(now);
    store.save_iam_config(&record, mfa::record_path(name)).await.unwrap();
    let (summary, revision) = mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap();
    assert!(summary.enabled);
    let Some(EnrollmentRevision::Stored(revision)) = revision else {
        panic!("missing enrollment revision")
    };
    (record, revision)
}

// Seed only the non-secret ownership evidence that a writer leaves behind
// before the identity and its separately stored factor can be removed.
async fn seed_removal(
    store: &super::super::ObjectStore,
    name: &str,
) -> (rustfs_policy::auth::UserIdentity, crate::mfa::MfaRecord, [u8; 16]) {
    let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    let revision = iam
        .prepare_user_creation(name, "owner-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let owner = store.user_record(name).await.unwrap().0;
    let (record, enrollment) = seed_enrollment(store, name).await;
    store
        .save_iam_config(
            serde_json::json!({
                "version": 1,
                "user": name,
                "identity": revision,
                "enrollment": enrollment,
            }),
            removal_intent_path(name),
        )
        .await
        .unwrap();
    (owner, record, enrollment)
}

#[test]
#[serial]
fn peer_revision_mfa_replay_finishes_only_the_persisted_removal_after_restart() {
    run_cascade_test(async || {
        use crate::{
            mfa::store::{self as mfa, EnrollmentRevision},
            store::UserType,
        };
        let (_temp, store) = initialized_user_store().await;
        let name = "interrupted-removal";
        let (_, _, enrollment) = seed_removal(&store, name).await;
        // A process exited after the identity delete and before the MFA delete.
        store.delete_user_identity(name, UserType::Reg).await.unwrap();
        let cold = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        assert_eq!(
            mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1,
            Some(EnrollmentRevision::Stored(enrollment))
        );
        cold.delete_user(name, false).await.expect("resume exact deletion");
        assert_eq!(
            mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1,
            Some(EnrollmentRevision::Absent)
        );
        assert!(matches!(
            store
                .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
                .await,
            Err(Error::ConfigNotFound)
        ));
        cold.delete_user(name, false).await.expect("completed deletion is idempotent");
        cold.prepare_user_creation(name, "replacement-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
    });
}

#[tokio::test]
#[serial]
async fn peer_revision_mfa_replay_rejects_unproven_and_external_enrollments() {
    use crate::{
        mfa::store::{self as mfa, EnrollmentRevision},
        store::UserType,
    };
    let (_temp, store) = initialized_user_store().await;
    let name = "unproven-removal";
    let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    iam.prepare_user_creation(name, "owner-fixture".into())
        .await
        .unwrap()
        .commit()
        .await
        .unwrap();
    let observed = store.user_record(name).await.unwrap().0;
    store.delete_user_identity(name, UserType::Reg).await.unwrap();
    let external = "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA";
    assert!(crate::manager::is_virtual_parent_id(external));
    for key in [name, external] {
        let (_, revision) = seed_enrollment(&store, key).await;
        // Neither a name nor stale cache contents prove which factor was owned.
        for cached in [None, Some(&observed)] {
            assert!(matches!(
                store.delete_shared_user(key, Some(cached)).await,
                Err(Error::UserRevisionMismatch | Error::IAMActionNotAllowed)
            ));
            assert_eq!(
                mfa::admin_enrollment_with_revision(store.api(), key).await.unwrap().1,
                Some(EnrollmentRevision::Stored(revision))
            );
        }
    }
}

#[test]
#[serial]
fn peer_revision_mfa_replay_preserves_replaced_factor_and_recreated_identity() {
    run_cascade_test(async || {
        use crate::{
            mfa::store::{self as mfa, EnrollmentRevision},
            store::UserType,
        };
        let (_temp, store) = initialized_user_store().await;
        let name = "replacement-enrollment";
        let (_, record, initial) = seed_removal(&store, name).await;
        store.delete_user_identity(name, UserType::Reg).await.unwrap();
        // Even a byte-identical replacement must not match the old generation.
        store.save_iam_config(record, mfa::record_path(name)).await.unwrap();
        let replaced = mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1;
        assert_ne!(replaced, Some(EnrollmentRevision::Stored(initial)));
        assert!(matches!(
            store.delete_shared_user(name, Some(None)).await,
            Err(Error::UserRevisionMismatch)
        ));
        let cold = IamSys::new(IamCache::new(store.clone()).await.expect("cold restart"));
        assert!(matches!(
            cold.prepare_user_creation(name, "new-fixture".into()).await,
            Err(Error::UserInUse)
        ));
        assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
        assert_eq!(mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1, replaced);
        let intent = store
            .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
            .await
            .expect("retain the original intent");
        assert_eq!(intent["enrollment"], serde_json::json!(initial));

        let name = "replacement-owner";
        let (owner, _, enrollment) = seed_removal(&store, name).await;
        store.delete_user_identity(name, UserType::Reg).await.unwrap();
        store
            .save_iam_config(&owner, super::super::get_user_identity_path(name, UserType::Reg))
            .await
            .unwrap();
        let replacement = store.user_record(name).await.unwrap().1;
        assert!(matches!(
            store.delete_shared_user(name, Some(Some(&owner))).await,
            Err(Error::UserRevisionMismatch)
        ));
        assert_eq!(store.user_record(name).await.unwrap().1, replacement);
        assert_eq!(
            mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1,
            Some(EnrollmentRevision::Stored(enrollment))
        );
    });
}

#[test]
#[serial]
fn peer_revision_mfa_replay_clears_a_completed_intent_without_unlocking_a_live_owner() {
    run_cascade_test(async || {
        use crate::{
            mfa::store::{self as mfa, EnrollmentRevision},
            store::UserType,
        };
        let (_temp, store) = initialized_user_store().await;
        let name = "unfinished-intent";
        let (_, _, enrollment) = seed_removal(&store, name).await;
        let owner = store.user_record(name).await.unwrap().1;
        assert!(matches!(
            store.delete_shared_user(name, Some(None)).await,
            Err(Error::UserRevisionMismatch)
        ));
        assert_eq!(store.user_record(name).await.unwrap().1, owner);
        assert_eq!(
            mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1,
            Some(EnrollmentRevision::Stored(enrollment))
        );
        // Both deletes committed, but removing their intent failed.
        store.delete_user_identity(name, UserType::Reg).await.unwrap();
        mfa::delete(store.api(), name).await.unwrap();
        store
            .delete_shared_user(name, Some(None))
            .await
            .expect("finish intent cleanup");
        assert!(matches!(
            store
                .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
                .await,
            Err(Error::ConfigNotFound)
        ));
    });
}

#[test]
#[serial]
fn peer_revision_mfa_replay_persists_both_generations_before_deleting_an_enrolled_owner() {
    run_cascade_test(async || {
        use crate::{
            mfa::store::{self as mfa, EnrollmentRevision},
            store::object::user_edit::FAIL_IDENTITY_READ,
        };

        let (_temp, store) = initialized_user_store().await;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let name = "confirmed-removal";
        let identity = iam
            .prepare_user_creation(name, "owner-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        let (_, enrollment) = seed_enrollment(&store, name).await;

        // Stop at the readback immediately before the identity commit.
        let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let failed = crate::DELETE_USER_NOTIFICATION_PROBE
            .scope(
                calls.clone(),
                FAIL_IDENTITY_READ.scope(std::cell::Cell::new(2), iam.delete_user(name, true)),
            )
            .await;
        assert!(failed.is_err());
        assert!(calls.lock().expect("read notifications").is_empty());
        assert!(iam.check_key(name).await.expect("uncommitted owner").1);
        assert_eq!(store.user_record(name).await.unwrap().1, Some(identity));
        let (summary, current) = mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap();
        assert!(summary.enabled);
        assert_eq!(current, Some(EnrollmentRevision::Stored(enrollment)));
        let intent = store
            .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
            .await
            .unwrap();
        assert!(
            intent
                == serde_json::json!({
                    "version": 1,
                    "user": name,
                    "identity": identity,
                    "enrollment": enrollment,
                })
        );

        iam.delete_user(name, false).await.unwrap();
        assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
        assert_eq!(
            mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1,
            Some(EnrollmentRevision::Absent)
        );
        assert!(matches!(
            store
                .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
                .await,
            Err(Error::ConfigNotFound)
        ));
    });
}

async fn recreate_after_completed_removal(legacy: bool) {
    use crate::{mfa::store as mfa, store::UserType};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

    let (_temp, store) = initialized_user_store().await;
    let name = "recreate-before-replay";
    let (previous, _, _) = seed_removal(&store, name).await;
    store.delete_user_identity(name, UserType::Reg).await.unwrap();
    mfa::delete(store.api(), name).await.unwrap();
    let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
    // An STS lookup can populate its own partition without a regular identity.
    // This creator missed the other node's final mapping removal.
    store
        .save_mapped_policy(name, UserType::Sts, false, crate::store::MappedPolicy::new("writeonly"), None)
        .await
        .expect("seed former STS grant");
    assert_eq!(iam.sts_policy_db_get(name, &None).await.expect("cache STS grant"), ["writeonly"]);
    store
        .delete_mapped_policy(name, UserType::Sts, false)
        .await
        .expect("peer clears grant");
    if legacy {
        // The creator got the old assignments before the first identity and
        // never received the corresponding removal notifications.
        let group = "former-group";
        store
            .save_group_info(group, crate::store::GroupInfo::new(vec![name.into()]))
            .await
            .expect("seed former membership");
        iam.load_group(group).await.expect("cache former membership");
        store
            .save_mapped_policy(name, UserType::Reg, false, crate::store::MappedPolicy::new("readonly"), None)
            .await
            .expect("seed former direct grant");
        iam.load_policy_mapping(name, UserType::Reg, false)
            .await
            .expect("cache direct grant");
        store
            .save_group_info(group, crate::store::GroupInfo::new(vec![]))
            .await
            .expect("remove former membership");
        store
            .delete_mapped_policy(name, UserType::Reg, false)
            .await
            .expect("remove former direct grant");
        let request = AddOrUpdateUserReq {
            secret_key: "owner-fixture".into(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        iam.create_user(name, &request).await.unwrap();
    } else {
        iam.prepare_user_creation(name, "owner-fixture".into())
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
    }
    let (current, revision) = store.user_record(name).await.unwrap();
    assert_ne!(previous.sts_generation, current.sts_generation);
    assert_eq!(
        (
            iam.user_group_memberships(name),
            iam.policy_db_get(name, &None).await.expect("read replacement grants")
        ),
        (Vec::<String>::new(), Vec::<String>::new())
    );
    assert!(matches!(
        store
            .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
            .await,
        Err(Error::ConfigNotFound)
    ));
    let (_, factor) = seed_enrollment(&store, name).await;
    for stale in [None, Some(&previous)] {
        assert!(matches!(
            store.delete_shared_user(name, Some(stale)).await,
            Err(Error::UserRevisionMismatch)
        ));
    }
    assert_eq!(store.user_record(name).await.unwrap().1, revision);
    assert_eq!(
        mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1,
        Some(mfa::EnrollmentRevision::Stored(factor))
    );
    iam.delete_user(name, false).await.expect("fresh deletion of the new owner");
    assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
}

#[test]
#[serial]
fn peer_revision_mfa_renewal_v5_creation_retires_only_a_completed_removal() {
    run_cascade_test(async || {
        recreate_after_completed_removal(false).await;
    });
}

#[test]
#[serial]
fn peer_revision_mfa_renewal_legacy_creation_retires_only_a_completed_removal() {
    run_cascade_test(async || {
        recreate_after_completed_removal(true).await;
    });
}

#[test]
#[serial]
fn peer_revision_mfa_renewal_changed_factor_rejects_the_old_attempt_and_permits_a_fresh_delete() {
    run_cascade_test(async || {
        use crate::mfa::store as mfa;
        let (_temp, store) = initialized_user_store().await;
        let name = "changed-factor";
        let (old, mut record, prior) = seed_removal(&store, name).await;
        let owner = store.user_record(name).await.unwrap().1;

        // A normal verification updates the active record even though the
        // original identity survived the failed delete.
        record.last_verified_at = Some(time::OffsetDateTime::now_utc());
        store.save_iam_config(record, mfa::record_path(name)).await.unwrap();
        let (state, current) = mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap();
        assert!(state.enabled);
        assert_ne!(current, Some(mfa::EnrollmentRevision::Stored(prior)));
        assert!(matches!(
            store.delete_shared_user(name, Some(Some(&old))).await,
            Err(Error::UserRevisionMismatch)
        ));
        assert_eq!(store.user_record(name).await.unwrap().1, owner);
        assert_eq!(mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1, current);
        let fresh = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        fresh.delete_user(name, false).await.expect("authorize a new deletion");
        assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
        assert_eq!(
            mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1,
            Some(mfa::EnrollmentRevision::Absent)
        );
    });
}

#[test]
#[serial]
fn peer_revision_mfa_renewal_changed_owner_rejects_stale_observations_and_permits_a_fresh_delete() {
    run_cascade_test(async || {
        use crate::mfa::store as mfa;
        use rustfs_madmin::AccountStatus;
        let (_temp, store) = initialized_user_store().await;
        let name = "changed-removal-owner";
        let (old, _, factor) = seed_removal(&store, name).await;
        let original = store.user_record(name).await.unwrap().1;
        let iam = IamSys::new(IamCache::new(store.clone()).await.unwrap());
        let updated = iam
            .prepare_user_change(name, UserChange::Status(AccountStatus::Disabled), |revision| Some(revision) == original)
            .await
            .unwrap()
            .commit()
            .await
            .unwrap();
        assert_ne!(updated, original);
        for _ in 0..2 {
            assert!(matches!(
                store.delete_shared_user(name, Some(Some(&old))).await,
                Err(Error::UserRevisionMismatch)
            ));
        }
        assert_eq!(store.user_record(name).await.unwrap().1, updated);
        assert_eq!(
            mfa::admin_enrollment_with_revision(store.api(), name).await.unwrap().1,
            Some(mfa::EnrollmentRevision::Stored(factor))
        );
        iam.delete_user(name, false)
            .await
            .expect("authorize a new deletion of the updated owner");
        assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
    });
}

#[test]
#[serial]
fn peer_revision_mfa_renewal_reset_does_not_authorize_an_old_removal() {
    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        let name = "reset-during-removal";
        let (old, _, _) = seed_removal(&store, name).await;
        let owner = store.user_record(name).await.expect("read original identity").1;
        crate::mfa::store::delete(store.api(), name).await.expect("reset factor");
        assert!(matches!(
            store.delete_shared_user(name, Some(Some(&old))).await,
            Err(Error::UserRevisionMismatch)
        ));
        assert_eq!(store.user_record(name).await.expect("retain live owner").1, owner);
        let fresh = IamSys::new(IamCache::new(store.clone()).await.expect("load owner after reset"));
        fresh.delete_user(name, false).await.expect("authorize new delete");
        assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
    });
}

#[tokio::test]
#[serial]
async fn peer_revision_mfa_replay_rejects_invalid_removal_evidence() {
    use crate::{mfa::store as mfa, store::UserType};
    let (_temp, store) = initialized_user_store().await;
    let name = "invalid-removal";
    let (_, _, factor) = seed_removal(&store, name).await;
    store.delete_user_identity(name, UserType::Reg).await.expect("remove owner");
    let path = removal_intent_path(name);
    let valid = store
        .load_iam_config_strict::<serde_json::Value>(&path)
        .await
        .expect("read intent");
    for (field, value) in [
        ("user", serde_json::json!("other")),
        ("identity", serde_json::json!(vec![0u8; 16])),
        ("enrollment", serde_json::json!(vec![0u8; 16])),
        ("version", serde_json::json!(2)),
        ("unknown", serde_json::json!(1)),
    ] {
        let mut invalid = valid.clone();
        invalid[field] = value;
        store.save_iam_config(&invalid, &path).await.expect("write invalid evidence");
        assert!(store.delete_shared_user(name, Some(None)).await.is_err(), "accepted invalid {field}");
        assert_eq!(
            mfa::admin_enrollment_with_revision(store.api(), name)
                .await
                .expect("retain factor")
                .1,
            Some(mfa::EnrollmentRevision::Stored(factor))
        );
        assert_eq!(
            store
                .load_iam_config_strict::<serde_json::Value>(&path)
                .await
                .expect("retain evidence"),
            invalid
        );
    }
}

#[test]
#[serial]
fn peer_revision_committed_delete_invalidates_and_notifies_even_if_cleanup_fails() {
    use crate::{
        mfa::store as mfa,
        store::object::{references::FAIL_MFA_CLEANUP, user_edit::FAIL_IDENTITY_READ},
    };
    use std::sync::{Arc, Mutex};
    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        for (name, fail_before_factor) in [
            ("pending-readback", None),
            ("pending-factor", Some(true)),
            ("pending-marker", Some(false)),
        ] {
            let iam = IamSys::new(IamCache::new(store.clone()).await.expect("initialize writer"));
            let original = iam
                .prepare_user_creation(name, "owner-fixture".into())
                .await
                .expect("prepare original")
                .commit()
                .await
                .expect("create original");
            let (_, factor) = seed_enrollment(&store, name).await;
            let calls = Arc::new(Mutex::new(Vec::new()));
            assert!(iam.check_key(name).await.expect("valid original").1);
            let deleted = crate::DELETE_USER_NOTIFICATION_PROBE
                .scope(calls.clone(), async {
                    let delete = iam.delete_user(name, true);
                    match fail_before_factor {
                        Some(before) => FAIL_MFA_CLEANUP.scope(before, delete).await,
                        None => FAIL_IDENTITY_READ.scope(std::cell::Cell::new(3), delete).await,
                    }
                })
                .await;
            assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
            assert!(!iam.check_key(name).await.expect("check immediately after deletion").1);
            assert_eq!(*calls.lock().expect("read notifications"), [name]);
            deleted.expect("confirmed deletion must allow downstream revocation");
            let intent = store
                .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
                .await
                .expect("retain cleanup evidence");
            assert_eq!(intent["identity"], serde_json::json!(original));
            assert_eq!(intent["enrollment"], serde_json::json!(factor));
            let expected = if fail_before_factor != Some(false) {
                mfa::EnrollmentRevision::Stored(factor)
            } else {
                mfa::EnrollmentRevision::Absent
            };
            assert_eq!(
                mfa::admin_enrollment_with_revision(store.api(), name)
                    .await
                    .expect("read incomplete cleanup")
                    .1,
                Some(expected)
            );
        }
    });
}

#[test]
#[serial]
fn peer_revision_committed_delete_recovers_on_cold_creation_without_another_delete() {
    use crate::{mfa::store as mfa, store::UserType};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

    run_cascade_test(async || {
        let (_temp, store) = initialized_user_store().await;
        for (name, legacy) in [("v5-after-crash", false), ("legacy-after-crash", true)] {
            let (old, _, enrollment) = seed_removal(&store, name).await;
            store
                .delete_user_identity(name, UserType::Reg)
                .await
                .expect("commit identity deletion");
            let cold = IamSys::new(IamCache::new(store.clone()).await.expect("cold restart"));
            assert!(matches!(cold.is_temp_user(name).await, Err(Error::NoSuchUser(_))));
            if legacy {
                let request = AddOrUpdateUserReq {
                    secret_key: "new-fixture".into(),
                    policy: None,
                    status: AccountStatus::Enabled,
                };
                cold.create_user(name, &request).await.expect("legacy creation after crash");
            } else {
                let failed = crate::store::object::references::FAIL_MFA_CLEANUP
                    .scope(true, cold.prepare_user_creation(name, "new-fixture".into()))
                    .await;
                assert!(failed.is_err());
                drop(failed);
                assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
                assert_eq!(
                    mfa::admin_enrollment_with_revision(store.api(), name)
                        .await
                        .expect("retain old factor")
                        .1,
                    Some(mfa::EnrollmentRevision::Stored(enrollment))
                );
                let intent = store
                    .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
                    .await
                    .expect("retain intent for retry");
                assert_eq!(intent["enrollment"], serde_json::json!(enrollment));
                cold.prepare_user_creation(name, "new-fixture".into())
                    .await
                    .expect("prepare after crash")
                    .commit()
                    .await
                    .expect("commit after crash");
            }
            assert_ne!(
                store.user_record(name).await.expect("replacement owner").0.sts_generation,
                old.sts_generation
            );
            assert_eq!(
                mfa::admin_enrollment_with_revision(store.api(), name)
                    .await
                    .expect("check old factor")
                    .1,
                Some(mfa::EnrollmentRevision::Absent)
            );
            assert!(matches!(
                store
                    .load_iam_config_strict::<serde_json::Value>(removal_intent_path(name))
                    .await,
                Err(Error::ConfigNotFound)
            ));
        }
    });
}

#[tokio::test]
#[serial]
async fn peer_revision_committed_delete_legacy_recreation_rejects_persisted_sts_grants() {
    use crate::store::{MappedPolicy, UserType};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};

    let (_temp, store) = initialized_user_store().await;
    let name = "surviving-sts-grant";
    store
        .save_mapped_policy(name, UserType::Sts, false, MappedPolicy::new("readonly"), None)
        .await
        .expect("restore legacy STS binding");
    let cold = IamSys::new(IamCache::new(store.clone()).await.expect("cold restart"));
    let request = AddOrUpdateUserReq {
        secret_key: "new-fixture".into(),
        policy: None,
        status: AccountStatus::Enabled,
    };
    assert!(matches!(cold.create_user(name, &request).await, Err(Error::UserInUse)));
    assert!(matches!(store.user_record(name).await, Err(Error::NoSuchUser(_))));
    let path = super::super::get_mapped_policy_path(name, UserType::Sts, false);
    assert_eq!(
        store
            .load_iam_config_strict::<MappedPolicy>(&path)
            .await
            .expect("retain existing binding")
            .policies,
        "readonly"
    );
}

#[test]
#[serial]
fn peer_revision_owner_lookup_preserves_concurrent_service_and_group_removals() {
    use super::{test_cred, test_service_account_identity};
    use crate::store::{
        GroupInfo, UserType,
        object::references::{OwnerReadPause, PAUSE_OWNER_READ},
    };
    use tokio::sync::oneshot;

    run_cascade_test(async || {
        let root = test_cred();
        let (_temp, store) = initialized_user_store().await;
        let writer = IamSys::new(IamCache::new(store.clone()).await.expect("create owner writer"));
        let cache = IamCache::new(store.clone()).await.expect("create empty peer");
        let iam = IamSys::new(cache.clone());
        // Exercise both races independently so one retry cannot mask the
        // absence of the other check. Also cover both commits in one gap.
        for (name, child, group, delete_key, revoke_group) in [
            ("lookup-both", "lookup-service", "lookup-group", true, true),
            ("lookup-key-only", "deleted-service", "kept-group", true, false),
            ("lookup-group-only", "kept-service", "deleted-group", false, true),
        ] {
            writer
                .prepare_user_creation(name, "owner-fixture".into())
                .await
                .expect("prepare owner")
                .commit()
                .await
                .expect("save owner");
            store
                .save_group_info(group, GroupInfo::new(vec![name.into()]))
                .await
                .expect("seed membership");
            store
                .save_user_identity(child, UserType::Svc, test_service_account_identity(child, name, "service-fixture"), None)
                .await
                .expect("seed service");
            iam.load_group(group).await.expect("load membership");
            iam.load_service_account(child).await.expect("load service");
            assert_eq!(iam.user_group_memberships(name), [group]);
            assert!(cache.cache.snapshot().users.contains_key(child));
            assert!(!cache.cache.snapshot().users.contains_key(name));
            let generation = iam
                .service_account_version(child, &root)
                .await
                .expect("read service")
                .expect("service exists")
                .generation
                .expect("service generation");

            let (read, ready) = oneshot::channel();
            let (resume, wait) = oneshot::channel();
            let pause = OwnerReadPause { read, resume: wait };
            let lookup = PAUSE_OWNER_READ.scope(std::cell::Cell::new(Some(pause)), iam.check_key(name));
            let remove = async {
                ready.await.expect("wait until references read");
                if delete_key {
                    iam.lock_service_account(child, &root, None)
                        .await
                        .expect("lock service")
                        .change(None, |seen| seen == generation)
                        .expect("prepare deletion")
                        .commit()
                        .await
                        .expect("delete service");
                    assert!(!cache.cache.snapshot().users.contains_key(child));
                }
                if revoke_group {
                    store
                        .save_group_info(group, GroupInfo::new(vec![]))
                        .await
                        .expect("remove membership");
                    iam.load_group(group).await.expect("receive group notification");
                    assert!(iam.user_group_memberships(name).is_empty());
                }
                resume.send(()).expect("resume owner publication");
            };
            let (loaded, ()) = tokio::time::timeout(std::time::Duration::from_secs(20), async { tokio::join!(lookup, remove) })
                .await
                .expect("owner publication must not deadlock");
            assert!(loaded.expect("load current owner").1);
            let expected_groups = if revoke_group { vec![] } else { vec![group.to_owned()] };
            assert_eq!(
                (iam.user_group_memberships(name), iam.check_key(child).await.expect("check service key").1),
                (expected_groups, !delete_key)
            );
        }
    });
}
