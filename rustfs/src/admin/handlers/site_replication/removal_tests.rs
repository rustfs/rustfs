// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::*;
use rustfs_madmin::SRRemoveV2Req;

#[test]
fn decommission_role_only_cleanup_removes_legacy_role() {
    let config = PersistedReplicationConfiguration {
        role: "arn:rustfs:replication::b:bucket".to_string(),
        rules: vec![build_site_replication_rule("arn:rustfs:replication::c:bucket", 1, "operator")],
    };
    let (remaining, removed) = prune_removed_site_replication_rules(config, &HashSet::from(["b".to_string()]));
    assert_eq!(removed, 1, "a role-only mutation must be persisted");
    assert!(remaining.expect("operator rule survives").role.is_empty());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn decommission_durable_cleanup_receipt_survives_state_reload() {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use std::sync::Arc;
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("site_decommission")
        .disk_count(1)
        .init_bucket_metadata(false)
        .build()
        .await;
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
    let local = current_local_runtime_peer(&SiteReplicationState::default());
    let remote = PeerInfo {
        deployment_id: "retired-site".to_string(),
        name: "retired".to_string(),
        endpoint: "http://127.0.0.1:1".to_string(),
        ..Default::default()
    };
    let seed = SiteReplicationState {
        name: local.name.clone(),
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote),
        ]),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed durable topology");
    let loaded = load_site_replication_state()
        .await
        .expect("read canonical persisted topology");
    let plan = plan_site_removal(
        &loaded,
        &local,
        &SRRemoveV2Req {
            mode: "dry-run".to_string(),
            sites: vec!["retired".to_string()],
            ..Default::default()
        },
    )
    .expect("plan");
    let admitted = plan.clone();
    let local_id = local.deployment_id;
    update_site_replication_state(move |state| admit_site_removal(state, admitted, &local_id, true))
        .await
        .expect("admit");
    let restored = load_site_replication_state().await.expect("reload pending");
    assert!(restored.pending_remove_v2.is_some());
    removal::resume_site_removal_v2(restored.pending_remove_v2.as_ref().expect("pending"))
        .await
        .expect("resume without remote");
    let restored = load_site_replication_state().await.expect("reload committed");
    assert!(restored.pending_remove_v2.is_none());
    assert!(
        restored.remove_v2_receipts.contains_key(&plan.id),
        "disabled replication must retain its completion fence"
    );
    assert!(!restored.enabled());
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn decommission_missing_registration_blocks_admission_and_resume_until_repaired() {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use crate::site_replication::HOST;
    use rustfs_site_replication::admin_endpoint::{ENDPOINTS_PATH, save_verified_site_admin_endpoint};
    use rustfs_site_replication::{BoxedAny, SITE_REPLICATION_STATE_PATH, SiteReplicationHost};
    use std::sync::Arc;

    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("site_decommission_missing_registration")
        .disk_count(1)
        .init_bucket_metadata(false)
        .build()
        .await;
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
    let local = current_local_runtime_peer(&SiteReplicationState::default());
    let remote_id = Uuid::new_v4();
    let remote = PeerInfo {
        deployment_id: remote_id.to_string(),
        name: "retired".to_owned(),
        endpoint: "https://retired.example.com".to_owned(),
        ..Default::default()
    };
    let seed = SiteReplicationState {
        name: local.name.clone(),
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote.clone()),
        ]),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("legacy topology");
    let register = |revision| {
        save_verified_site_admin_endpoint(&HOST, &remote, "https://admin-retired.example.com", "", remote_id, remote_id, revision)
    };
    let lose_registry = || async {
        HOST.with_config_write_lock(
            ENDPOINTS_PATH.to_owned(),
            Box::new(|tx| {
                Box::pin(async move {
                    tx.delete_no_lock(ENDPOINTS_PATH)
                        .await
                        .expect("lose the table, keep its revision floor");
                    Ok(Box::new(()) as BoxedAny)
                })
            }),
        )
        .await
        .expect("registry lock")
        .expect("registry deletion");
    };
    let state_bytes = || async {
        HOST.read_config(SITE_REPLICATION_STATE_PATH)
            .await
            .expect("read topology")
            .expect("state")
    };
    assert_eq!(register(0).await.expect("register only the remote peer"), 1);
    lose_registry().await;
    let before = state_bytes().await;
    let state = load_site_replication_state().await.expect("read-only topology");
    let plan = plan_site_removal(
        &state,
        &local,
        &SRRemoveV2Req {
            mode: "dry-run".to_owned(),
            sites: vec![remote.name.clone()],
            ..Default::default()
        },
    )
    .expect("dry-run remains available");
    let admit = || {
        let id = local.deployment_id.clone();
        let plan = plan.clone();
        update_site_replication_topology(move |state| admit_site_removal(state, plan, &id, true))
    };
    let error = admit().await.expect_err("two-site retirement must not bypass the registry");
    assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
    let error = update_site_replication_topology(|state| {
        state.name = "changed".to_owned();
        Ok(())
    })
    .await
    .expect_err("local-only edits need the same registration guard");
    assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
    assert_eq!(state_bytes().await, before);

    // A retry may still hold a shared state lock while a peer response is
    // delayed. Correcting its management address cannot require that response.
    let repair_peer = remote.clone();
    let repair = rustfs_site_replication::with_site_replication_state_read_lock(&HOST, move |_| async move {
        save_verified_site_admin_endpoint(&HOST, &repair_peer, "https://new-admin.example.com", "", remote_id, remote_id, 1).await
    });
    let revision = tokio::time::timeout(std::time::Duration::from_secs(10), repair)
        .await
        .expect("registration waits on an in-flight reader")
        .expect("recover missing registration");
    assert_eq!(revision, 2);
    admit().await.expect("legacy local and registered remote");
    let pending = load_site_replication_state()
        .await
        .expect("journal")
        .pending_remove_v2
        .expect("admitted");
    let admitted = state_bytes().await;
    lose_registry().await;
    let error = removal::resume_site_removal_v2(&pending)
        .await
        .expect_err("pause before cleanup");
    assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
    assert_eq!(state_bytes().await, admitted, "the pending operation must be resumable");
    assert_eq!(register(2).await.expect("recover again"), 3);
    removal::resume_site_removal_v2(&pending)
        .await
        .expect("resume the same operation");
    let completed = load_site_replication_state().await.expect("receipt");
    assert!(completed.pending_remove_v2.is_none());
    assert!(completed.remove_v2_receipts.contains_key(&plan.id));
    let receipt = state_bytes().await;
    lose_registry().await;
    removal::resume_site_removal_v2(&pending)
        .await
        .expect("completed replay is read-only");
    assert_eq!(state_bytes().await, receipt);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn decommission_durable_cleanup_failure_retains_journal_until_retry_succeeds() {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use std::sync::Arc;
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("site_decommission_retry")
        .disk_count(1)
        .init_bucket_metadata(true)
        .build()
        .await;
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
    let bucket = "decommission-cleanup-retry";
    env.ecstore
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("bucket");
    removal::FAIL_NEXT_LOCAL_REMOVAL_CLEANUP.store(true, std::sync::atomic::Ordering::SeqCst);
    let local = current_local_runtime_peer(&SiteReplicationState::default());
    let remote = PeerInfo {
        deployment_id: "retired-site".to_string(),
        name: "retired".to_string(),
        endpoint: "http://127.0.0.1:1".to_string(),
        ..Default::default()
    };
    let seed = SiteReplicationState {
        name: local.name.clone(),
        peers: BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (remote.deployment_id.clone(), remote),
        ]),
        ..Default::default()
    };
    save_site_replication_state(&seed).await.expect("seed");
    let loaded = load_site_replication_state().await.expect("read canonical topology");
    let stale_runtime = SiteReplicationRuntime {
        state: loaded.clone(),
        local_peer: local.clone(),
        service_account_secret_key: "test-secret".to_string(),
    };
    let plan = plan_site_removal(
        &loaded,
        &local,
        &SRRemoveV2Req {
            mode: "dry-run".to_string(),
            sites: vec!["retired".to_string()],
            ..Default::default()
        },
    )
    .expect("plan");
    let admitted = plan.clone();
    let local_id = local.deployment_id;
    update_site_replication_state(move |state| admit_site_removal(state, admitted, &local_id, true))
        .await
        .expect("admit");
    let incarnation = metadata_sys::capture_bucket_metadata_incarnation(bucket)
        .await
        .expect("incarnation");
    assert!(
        ensure_site_replication_bucket_setup_with_runtime_for_incarnation(bucket, &stale_runtime, incarnation)
            .await
            .is_err(),
        "an old topology snapshot must not restore the retired target"
    );
    assert!(
        ensure_site_replication_bucket_targets_with_runtime(
            bucket,
            &stale_runtime.state,
            &stale_runtime.local_peer,
            None,
            &stale_runtime.service_account_secret_key,
            incarnation
        )
        .await
        .is_err(),
        "target-only refresh must reject the same stale topology"
    );
    let errors = removal::drive_site_removal_v2_locked(&plan.id).await.expect("partial driver");
    assert!(!errors.is_empty(), "cleanup failure must remain partial");
    let restored = load_site_replication_state().await.expect("reload");
    assert!(
        !restored
            .pending_remove_v2
            .as_ref()
            .expect("journal must survive failure")
            .local_cleanup_complete
    );
    assert!(!restored.remove_v2_receipts.contains_key(&plan.id));
    removal::resume_site_removal_v2(restored.pending_remove_v2.as_ref().expect("pending"))
        .await
        .expect("retry");
    let restored = load_site_replication_state().await.expect("reload complete");
    assert!(restored.pending_remove_v2.is_none());
    assert!(restored.remove_v2_receipts.contains_key(&plan.id));
}

#[test]
fn decommission_ordinary_removal_timestamp_advances_both_retained_fences() {
    let now = OffsetDateTime::UNIX_EPOCH;
    for (topology, fence) in [
        (now + time::Duration::days(2), now + time::Duration::days(1)),
        (now + time::Duration::days(1), now + time::Duration::days(2)),
    ] {
        let state = SiteReplicationState {
            updated_at: Some(topology),
            removal_v2_fence: Some(fence),
            ..Default::default()
        };
        let allocated = next_site_removal_timestamp(&state, now).expect("allocate above clock rollback");
        assert!(allocated > topology && allocated > fence);
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn decommission_durable_cleanup_preserves_disk_shared_target_and_cancels_orphan_resync() {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use std::sync::Arc;
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("site_cleanup_snapshot")
        .disk_count(1)
        .build()
        .await;
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
    let bucket = "cleanup-authoritative-target";
    env.make_bucket(bucket, true).await;
    let shared_arn = format!("arn:rustfs:replication::retired:{bucket}");
    let orphan_arn = format!("arn:rustfs:replication:us-east-1:retired:{bucket}");
    let mut shared = BucketTarget {
        arn: shared_arn.clone(),
        deployment_id: "retired".to_string(),
        target_bucket: bucket.to_string(),
        target_type: BucketTargetType::ReplicationService,
        endpoint: "old.example.test:9000".to_string(),
        ..Default::default()
    };
    let cached = BucketTargets {
        targets: vec![shared.clone()],
    };
    metadata_sys::update(bucket, BUCKET_TARGETS_FILE, serde_json::to_vec(&cached).expect("encode cached targets"))
        .await
        .expect("seed node cache");
    let config = PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![
            build_site_replication_rule(&shared_arn, 1, "site-repl-retired"),
            build_site_replication_rule(&shared_arn, 2, "operator-shared"),
        ],
    };
    metadata_sys::update(bucket, BUCKET_REPLICATION_CONFIG, serialize(&config).expect("encode rules"))
        .await
        .expect("seed rules");
    shared.endpoint = "current.example.test:9000".to_string();
    let orphan = BucketTarget {
        arn: orphan_arn.clone(),
        deployment_id: "retired".to_string(),
        target_bucket: bucket.to_string(),
        target_type: BucketTargetType::ReplicationService,
        endpoint: "orphan.example.test:9000".to_string(),
        ..Default::default()
    };
    let authoritative = BucketTargets {
        targets: vec![shared, orphan],
    };
    let mut disk = metadata_sys::get_config_from_disk(bucket).await.expect("disk snapshot");
    disk.bucket_targets_config_json = serde_json::to_vec(&authoritative).expect("encode disk targets");
    disk.save_with_store(env.ecstore.clone())
        .await
        .expect("persist without node cache reload");
    assert_eq!(
        metadata_sys::list_bucket_targets(bucket).await.expect("stale cache").targets[0].endpoint,
        "old.example.test:9000"
    );
    crate::storage::storage_api::init_background_replication(env.ecstore.clone()).await;
    let pool = current_replication_pool_handle().expect("replication pool");
    for arn in [&shared_arn, &orphan_arn] {
        pool.clone()
            .admit_bucket_resync(replication::resync_opts(bucket, arn.clone(), &format!("run-{arn}"), None))
            .await
            .expect("persist resync intent");
    }
    cleanup_removed_site_replication_bucket(bucket, &HashSet::from(["retired".to_string()]))
        .await
        .expect("cleanup");
    let disk = metadata_sys::get_config_from_disk(bucket)
        .await
        .expect("read final disk metadata");
    let remaining = disk.bucket_target_config.expect("remaining targets");
    assert_eq!(remaining.targets.len(), 1);
    assert_eq!(remaining.targets[0].arn, shared_arn);
    assert_eq!(
        remaining.targets[0].endpoint, "current.example.test:9000",
        "shared target must come from authoritative disk snapshot"
    );
    let resync = pool
        .read_durable_bucket_resync_status(bucket)
        .await
        .expect("reload resync from disk");
    assert_eq!(
        resync.targets_map[&orphan_arn].resync_status,
        replication::ResyncStatusType::ResyncCanceled
    );
    assert_eq!(
        resync.targets_map[&shared_arn].resync_status,
        replication::ResyncStatusType::ResyncPending
    );
}

/// A site that lost its data comes back at its address as a new deployment.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn only_a_removed_site_gives_up_its_address_to_a_new_deployment() {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use crate::site_replication::HOST;
    use rustfs_site_replication::admin_endpoint::{load_site_admin_endpoint, save_verified_site_admin_endpoint};
    use std::sync::Arc;

    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("site_removal_address")
        .disk_count(1)
        .init_bucket_metadata(false)
        .build()
        .await;
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
    let local = current_local_runtime_peer(&SiteReplicationState::default());
    let (lost, rebuilt) = (Uuid::new_v4(), Uuid::new_v4());
    let site = |id: Uuid| PeerInfo {
        deployment_id: id.to_string(),
        name: "wiped".to_owned(),
        endpoint: "https://wiped.example.com".to_owned(),
        ..Default::default()
    };
    let register = |id: Uuid| {
        let peer = site(id);
        async move { save_verified_site_admin_endpoint(&HOST, &peer, "https://admin-wiped.example.com", "", id, id, 0).await }
    };
    let group = |member: Uuid| {
        BTreeMap::from([
            (local.deployment_id.clone(), local.clone()),
            (member.to_string(), site(member)),
        ])
    };
    save_site_replication_state(&SiteReplicationState {
        name: local.name.clone(),
        peers: group(lost),
        ..Default::default()
    })
    .await
    .expect("topology");

    let refused = |phase: &'static str| async move {
        let error = register(rebuilt).await.expect_err(phase);
        assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed, "{phase}");
        load_site_replication_state().await.expect(phase)
    };
    refused("a member keeps its address before it is registered").await;
    assert_eq!(register(lost).await.expect("register the member"), 1);
    let state = refused("a member keeps its registered address").await;

    let plan = plan_site_removal(
        &state,
        &local,
        &SRRemoveV2Req {
            mode: "dry-run".to_owned(),
            sites: vec!["wiped".to_owned()],
            ..Default::default()
        },
    )
    .expect("plan");
    let local_id = local.deployment_id.clone();
    update_site_replication_topology(move |state| admit_site_removal(state, plan, &local_id, true))
        .await
        .expect("admit");
    let pending = refused("a pending removal keeps the address")
        .await
        .pending_remove_v2
        .expect("pending removal");
    removal::resume_site_removal_v2(&pending).await.expect("finish the removal");

    assert_eq!(register(rebuilt).await.expect("the removed site frees its address"), 1);
    assert!(load_site_admin_endpoint(&HOST, lost).await.expect("read registry").is_none());
    let peers = group(rebuilt);
    update_site_replication_topology(move |state| {
        state.peers = peers;
        Ok(())
    })
    .await
    .expect("the rebuilt site joins at the same address");
    let state = load_site_replication_state().await.expect("new topology");
    assert!(state.peers.contains_key(&rebuilt.to_string()));
    assert!(!state.peers.contains_key(&lost.to_string()));
    let error = register(lost).await.expect_err("the address belongs to the rebuilt site now");
    assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
}

/// A site registers itself before its first add, when no group protects it yet.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn a_site_outside_a_group_keeps_its_own_address() {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use crate::site_replication::HOST;
    use rustfs_site_replication::admin_endpoint::{load_site_admin_endpoints, save_verified_site_admin_endpoint};
    use std::sync::Arc;

    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("site_own_address")
        .disk_count(1)
        .init_bucket_metadata(false)
        .build()
        .await;
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
    let this_site = current_deployment_id()
        .and_then(|id| Uuid::parse_str(&id).ok())
        .expect("deployment ID of this site");
    let register = |id: Uuid| async move {
        let peer = PeerInfo {
            deployment_id: id.to_string(),
            endpoint: "https://this-site.example.com".to_owned(),
            ..Default::default()
        };
        save_verified_site_admin_endpoint(&HOST, &peer, "https://admin-this-site.example.com", "", id, id, 0).await
    };
    assert_eq!(register(this_site).await.expect("register this site"), 1);
    let error = register(Uuid::new_v4())
        .await
        .expect_err("another deployment cannot take the address of this site");
    assert_eq!(error.code(), &S3ErrorCode::PreconditionFailed);
    let registered = load_site_admin_endpoints(&HOST).await.expect("the registry stays complete");
    assert!(registered.keys().eq([&this_site]));
}

/// The registration of a removed site can pass to the deployment that replaced
/// it while the removal still has other peers to notify.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn a_pending_removal_reaches_the_peers_behind_an_unregistered_site() {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use crate::site_replication::HOST;
    use rustfs_site_replication::admin_endpoint::save_verified_site_admin_endpoint;
    use std::sync::Arc;

    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("site_removal_unregistered")
        .disk_count(1)
        .init_bucket_metadata(false)
        .build()
        .await;
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("management listener");
    let management = format!("http://{}", listener.local_addr().expect("listener address"));
    let server = tokio::spawn(async move {
        axum::serve(listener, axum::Router::new().fallback(axum::routing::any(|| async { "" })))
            .await
            .expect("serve the remaining peer");
    });

    let local = current_local_runtime_peer(&SiteReplicationState::default());
    // Peers are notified in the order of their deployment IDs.
    let (replaced, remaining) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let site = |id: Uuid, name: &str| PeerInfo {
        deployment_id: id.to_string(),
        name: name.to_owned(),
        endpoint: format!("https://{name}.example.com"),
        ..Default::default()
    };
    let pending = PendingRemove {
        id: Uuid::new_v4().to_string(),
        req: SRRemoveReq {
            requesting_dep_id: local.deployment_id.clone(),
            site_names: vec!["replaced".to_owned()],
            ..Default::default()
        },
        service_account_access_key: SITE_REPLICATOR_SERVICE_ACCOUNT.to_owned(),
        secret_candidates: vec!["test-secret".to_owned()],
        original_peers: [local.clone(), site(replaced, "replaced"), site(remaining, "remaining")]
            .into_iter()
            .map(|peer| (peer.deployment_id.clone(), peer))
            .collect(),
        ..Default::default()
    };
    let mut peers = pending.original_peers.clone();
    peers.remove(&replaced.to_string());
    save_site_replication_state(&SiteReplicationState {
        name: local.name.clone(),
        peers,
        pending_remove: Some(pending.clone()),
        ..Default::default()
    })
    .await
    .expect("topology");

    temp_env::async_with_vars([(ALLOW_LOOPBACK_REPLICATION_TARGET_ENV, Some("true"))], async {
        let peer = site(remaining, "remaining");
        save_verified_site_admin_endpoint(&HOST, &peer, &management, "", remaining, remaining, 0)
            .await
            .expect("register the remaining peer");
        let (errors, complete) = drive_pending_remove(&pending, &local).await.expect("drive the removal");
        assert_eq!(errors.len(), 1, "only the replaced site is unreachable: {errors:?}");
        assert!(!complete, "the replaced site never confirmed its removal");
    })
    .await;
    let acked = load_site_replication_state()
        .await
        .expect("state")
        .pending_remove
        .expect("the removal is still pending")
        .acked_deployment_ids;
    assert_eq!(acked, BTreeSet::from([remaining.to_string()]));
    server.abort();
}

/// The migration looks at the registry before it takes any lock.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn floor_migration_skips_a_registration_that_was_replaced_while_it_waited() {
    use crate::admin::runtime_sources::{AppContext, publish_test_app_context};
    use crate::site_replication::HOST;
    use rustfs_site_replication::admin_endpoint::{
        ENDPOINTS_PATH, REQUIRED_REVISIONS_PATH, load_site_admin_endpoints, migrate_site_admin_revisions,
    };
    use rustfs_site_replication::{BoxedAny, SiteReplicationHost, with_site_replication_state_lock};
    use std::sync::Arc;

    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .prefix("site_floor_migration")
        .disk_count(1)
        .init_bucket_metadata(false)
        .build()
        .await;
    let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("IAM");
    publish_test_app_context(Arc::new(AppContext::with_default_interfaces(
        env.ecstore.clone(),
        iam,
        Arc::new(rustfs_kms::KmsServiceManager::new()),
    )));
    async fn store(path: &'static str, value: Value) {
        let data = serde_json::to_vec(&value).expect("encode the record");
        HOST.with_config_write_lock(
            path.to_owned(),
            Box::new(move |tx| {
                Box::pin(async move {
                    tx.save_no_lock(path, data).await.expect("store the record");
                    Ok(Box::new(()) as BoxedAny)
                })
            }),
        )
        .await
        .expect("lock the record")
        .expect("store the record");
    }
    let registry = |id: Uuid| {
        serde_json::json!({(id.to_string()): {
            "deployment_id": id,
            "revision": 1,
            "data_origin": "https://wiped.example.com",
            "admin_origin": "https://admin-wiped.example.com",
        }})
    };
    let (lost, rebuilt) = (Uuid::new_v4(), Uuid::new_v4());
    store(ENDPOINTS_PATH, registry(lost)).await;
    let replaced = registry(rebuilt);
    let migration = with_site_replication_state_lock(&HOST, move |_| async move {
        let mut migration = tokio::spawn(migrate_site_admin_revisions(&HOST));
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut migration)
            .await
            .expect_err("the migration waits for the topology lock");
        store(ENDPOINTS_PATH, replaced).await;
        store(REQUIRED_REVISIONS_PATH, serde_json::json!({(rebuilt.to_string()): 1})).await;
        Ok(migration)
    })
    .await
    .expect("topology lock");
    migration.await.expect("migration task").expect("migration");
    let registered = load_site_admin_endpoints(&HOST)
        .await
        .expect("no floor without a registration");
    assert!(registered.keys().eq([&rebuilt]));
}
