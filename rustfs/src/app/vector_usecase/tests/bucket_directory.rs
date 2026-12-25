// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::app::bucket_usecase::{
    BucketResolveError, VectorBucketCreateFaultGuard, VectorBucketCreateFaultPoint, VectorBucketListStats,
    VectorBucketListStatsGuard, VectorBucketRecoveryOutcome,
};
use crate::app::gating_test_env::isolated_multi_pool_ecstore;
use crate::app::object::{DefaultObjectUsecase, ManagedEncryption, ManagedObjectContext};
use crate::app::storage_api::test::ECStore;
use crate::app::storage_api::test::contract::bucket::{BucketOperations as _, BucketOptions, MakeBucketOptions};
use crate::storage_api::vector::{ManagedObjectAccess, ManagedObjectOperation, ManagedTableId};
use std::collections::BTreeSet;
use std::sync::Mutex as StdMutex;
use tempfile::TempDir;

struct IsolatedCluster {
    _temp_dir: TempDir,
    store: Arc<ECStore>,
    node_a: Fixture,
    node_b: Fixture,
    secondary_user: Credentials,
}

impl IsolatedCluster {
    async fn new() -> Self {
        let ambient = shared_gating_ambient().await;
        let (temp_dir, _paths, store) = isolated_multi_pool_ecstore().await;

        let suffix = Uuid::new_v4().simple().to_string();
        let root_creds = Credentials {
            access_key: format!("vector-cluster-root-{suffix}"),
            secret_key: Uuid::new_v4().simple().to_string(),
            status: "on".into(),
            ..Default::default()
        };

        let app_a = Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()));
        assert!(app_a.publish_action_credentials(root_creds.clone()));
        let app_b = Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()));
        assert!(app_b.publish_action_credentials(root_creds));

        ObjectStore::new(ambient.object_store())
            .save_iam_config(
                json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .unwrap();

        let iam = app_a.iam().handle();
        let (credentials, policy) = Self::provision_user(&app_a, &iam, &format!("primary-{suffix}")).await;
        let (secondary_user, _) = Self::provision_user(&app_a, &iam, &format!("secondary-{suffix}")).await;

        let node_a = Self::build_node_fixture(app_a, credentials.clone(), policy.clone());
        let node_b = Self::build_node_fixture(app_b, credentials, policy);

        Self {
            _temp_dir: temp_dir,
            store,
            node_a,
            node_b,
            secondary_user,
        }
    }

    async fn provision_user(
        app: &Arc<AppContext>,
        iam: &Arc<rustfs_iam::sys::IamSys<ObjectStore>>,
        label: &str,
    ) -> (Credentials, String) {
        let user = format!("vector-dir-user-{label}");
        iam.create_user(
            &user,
            &AddOrUpdateUserReq {
                secret_key: Uuid::new_v4().simple().to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        let policy = format!("vector-dir-policy-{label}");
        iam.set_policy(
            &policy,
            Policy::parse_config(
                &serde_json::to_vec(&json!({
                    "Version": "2012-10-17",
                    "Statement": [
                        {"Effect": "Allow", "Action": "s3vectors:*", "Resource": "*"},
                        {"Effect": "Deny", "Action": "s3:*", "Resource": "*"}
                    ]
                }))
                .unwrap(),
            )
            .unwrap(),
        )
        .await
        .unwrap();
        iam.policy_db_set(&user, UserType::Reg, false, &policy).await.unwrap();
        let (credentials, owner) = crate::auth::check_key_valid_with_context("", &user, Some(app)).await.unwrap();
        assert!(!owner);
        (credentials, policy)
    }

    fn build_node_fixture(app: Arc<AppContext>, credentials: Credentials, policy: String) -> Fixture {
        let slot = ServerContextSlot::new();
        assert!(slot.install(app.clone()));
        let service = DefaultVectorUsecase::new(
            slot,
            ManifestIoLimits {
                max_manifest_bytes: std::num::NonZeroU64::new(64 * 1024 * 1024).unwrap(),
                max_concurrent_reads: NonZeroUsize::new(4).unwrap(),
            },
            NonZeroUsize::new(3).unwrap(),
        )
        .unwrap();
        Fixture {
            app,
            service,
            credentials,
            policy,
        }
    }
}

fn verified_as(fixture: &Fixture, creds: &Credentials, request: Request) -> admission::VerifiedVectorRequest {
    let mut extensions = http::Extensions::new();
    extensions.insert(fixture.service.server.clone());
    extensions.insert(crate::app::storage_api::vector_usecase::RequestContext::fallback());
    let envelope = RequestEnvelope::from_parts(
        RequestHead {
            method: http::Method::POST,
            uri: format!("/{}", request.operation().name()).parse().unwrap(),
            headers: http::HeaderMap::new(),
            credentials: Some(RequestCredentials::new(creds.access_key.clone(), creds.secret_key.clone(), None).unwrap()),
            region: Some(fixture.service.region.clone()),
            service: Some("s3vectors".into()),
        },
        extensions,
    );
    admission::VerifiedVectorRequest::for_test(fixture.service.server.clone(), envelope, request, fixture.service.region.clone())
}

async fn list_all_vector_bucket_names(
    fixture: &Fixture,
    prefix: Option<&str>,
    max_results: i32,
) -> Vec<dto::VectorBucketSummary> {
    let mut collected = Vec::new();
    let mut token: Option<String> = None;
    loop {
        let mut payload = json!({ "maxResults": max_results });
        if let Some(p) = prefix {
            payload["prefix"] = json!(p);
        }
        if let Some(t) = &token {
            payload["nextToken"] = json!(t);
        }
        let Response::ListVectorBuckets(out) = fixture
            .execute(Request::ListVectorBuckets(serde_json::from_value(payload).unwrap()))
            .await
            .expect("ListVectorBuckets page")
        else {
            panic!("expected ListVectorBuckets output");
        };
        collected.extend(out.vector_buckets);
        match out.next_token {
            Some(next) => token = Some(next),
            None => break,
        }
    }
    collected
}

async fn create_physical_bucket(cluster: &IsolatedCluster, handle: &BucketHandle) {
    crate::app::storage_api::managed::make_managed_bucket(&cluster.store, handle, &[], &[], &MakeBucketOptions::default())
        .await
        .unwrap();
}

#[test]
#[serial_test::serial]
fn vector_bucket_upgrade_preserves_legacy_identity_and_rejects_shadowing() {
    run_large_stack_test("vector-bucket-upgrade", || async {
        let cluster = IsolatedCluster::new().await;
        let account = AccountNamespaceId::empty();
        let region = &cluster.node_a.service.region;
        let legacy = |name: &str| {
            let name = BucketPublicName::try_new(name.to_owned()).unwrap();
            let id = crate::app::bucket_usecase::legacy_vector_storage_bucket_id(&account, region, &name).unwrap();
            BucketHandle::try_from_parts(
                BucketKind::Vector,
                account.clone(),
                region.clone(),
                name,
                id,
                BucketIncarnation::try_new(Uuid::new_v4()).unwrap(),
            )
            .unwrap()
        };
        let existing = legacy("legacy-startup");
        create_physical_bucket(&cluster, &existing).await;
        // Both nodes must wait for migration on their very first request.
        let (listed, peer) = tokio::join!(
            list_all_vector_bucket_names(&cluster.node_a, Some("legacy-"), 1),
            list_all_vector_bucket_names(&cluster.node_b, Some("legacy-"), 1),
        );
        assert_eq!(peer.len(), 1);
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].vector_bucket_name, existing.public_name().as_str());

        // A legacy writer may have added a bucket since this node's startup scan.
        let late = legacy("legacy-late");
        create_physical_bucket(&cluster, &late).await;
        for handle in [existing, late] {
            let name = handle.public_name().as_str();
            let create = Request::CreateVectorBucket(serde_json::from_value(json!({"vectorBucketName": name})).unwrap());
            assert_eq!(cluster.node_b.execute(create).await.unwrap_err().code(), ErrorCode::Conflict);
            let resolved = cluster
                .node_a
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, region, handle.public_name())
                .await
                .unwrap();
            assert_eq!(resolved, handle);
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_peer_recovery_preserves_live_storage_and_continues_after_identity_error() {
    run_large_stack_test("vector-bucket-recovery-fencing", || async {
        use crate::table_catalog::{allocate_vector_bucket_handle, reserve_vector_bucket, verify_vector_bucket_snapshot};
        use std::time::Duration;
        let cluster = IsolatedCluster::new().await;
        let node = &cluster.node_b;
        maintenance::ensure_directory_initialized(&node.app).await.unwrap();
        let buckets = node.service.buckets();
        let backend = EcStoreTableCatalogObjectBackend::new(cluster.store.clone());
        let account = AccountNamespaceId::empty();
        let region = &node.service.region;
        let owner = cluster.node_a.app.vector_bucket_directory_runtime().boot_id();
        let reserve = |name: &'static str, duration| {
            let backend = &backend;
            let account = &account;
            async move {
                let handle = allocate_vector_bucket_handle(
                    account.clone(),
                    region.clone(),
                    BucketPublicName::try_new(name.to_owned()).unwrap(),
                )
                .unwrap();
                reserve_vector_bucket(backend, &handle, Uuid::new_v4(), owner, duration)
                    .await
                    .unwrap()
            }
        };
        let foreign = reserve("aaa-mismatched", Duration::ZERO).await;
        let other = BucketHandle::try_from_parts(
            BucketKind::Vector,
            account.clone(),
            region.clone(),
            foreign.handle.public_name().clone(),
            foreign.handle.storage_bucket_id().clone(),
            BucketIncarnation::try_new(Uuid::new_v4()).unwrap(),
        )
        .unwrap();
        create_physical_bucket(&cluster, &other).await;
        let active = reserve("bbb-creating", Duration::from_secs(3600)).await;
        let complete = reserve("ccc-complete", Duration::ZERO).await;
        create_physical_bucket(&cluster, complete.bucket_handle()).await;
        let abandoned = reserve("ddd-interrupted", Duration::ZERO).await;
        let id = abandoned.handle.storage_bucket_id().as_str();
        cluster.store.fail_next_bucket_creation_after_intent_for_test(id);
        assert!(
            crate::app::storage_api::managed::make_managed_bucket(
                &cluster.store,
                abandoned.bucket_handle(),
                &[],
                &[],
                &MakeBucketOptions::default()
            )
            .await
            .is_err()
        );
        assert!(
            cluster
                .store
                .get_bucket_metadata_from_disk(id)
                .await
                .unwrap()
                .is_uncommitted_vector_creation_intent()
                .unwrap()
        );

        assert!(
            buckets
                .recover_vector_bucket_directory(&account, region, false)
                .await
                .is_err()
        );
        verify_vector_bucket_snapshot(&backend, &foreign).await.unwrap();
        buckets.acquire_bucket_handle_guard(&other).await.unwrap();
        verify_vector_bucket_snapshot(&backend, &active).await.unwrap();
        assert_eq!(
            buckets.recover_vector_bucket_reservation(&complete, false).await.unwrap(),
            VectorBucketRecoveryOutcome::Published(complete.handle.clone())
        );
        buckets
            .acquire_active_vector_bucket_guard(complete.bucket_handle())
            .await
            .unwrap();
        assert!(
            crate::table_catalog::lookup_vector_bucket_directory_entry(
                &backend,
                &account,
                region,
                abandoned.handle.public_name()
            )
            .await
            .unwrap()
            .is_none()
        );
        assert!(matches!(
            cluster.store.get_bucket_metadata_from_disk(id).await,
            Err(crate::app::storage_api::vector_usecase::StorageError::ConfigNotFound)
        ));

        // A delayed creator cannot write a new intent after its reservation was removed.
        let delayed = crate::app::storage_api::managed::make_reserved_vector_bucket(
            &cluster.store,
            abandoned.bucket_handle(),
            &[],
            &[],
            Box::pin(async {
                verify_vector_bucket_snapshot(&backend, &abandoned)
                    .await
                    .map_err(crate::app::storage_api::vector_usecase::StorageError::other)
            }),
        )
        .await;
        assert!(delayed.is_err());
        assert!(matches!(
            cluster.store.get_bucket_metadata_from_disk(id).await,
            Err(crate::app::storage_api::vector_usecase::StorageError::ConfigNotFound)
        ));

        // The next periodic pass still reaches later expired peer reservations.
        let expired = reserve("zzz-expired", Duration::ZERO).await;
        maintenance::run_directory_pass(&node.app, &tokio_util::sync::CancellationToken::new()).await;
        assert!(
            crate::table_catalog::lookup_vector_bucket_directory_entry(&backend, &account, region, expired.handle.public_name())
                .await
                .unwrap()
                .is_none()
        );
        verify_vector_bucket_snapshot(&backend, &active).await.unwrap();
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_anchor_retries_require_confirmed_directory_absence() {
    run_large_stack_test("vector-bucket-anchor", || async {
        let cluster = IsolatedCluster::new().await;
        let buckets = cluster.node_a.service.buckets();
        let account = AccountNamespaceId::empty();
        let region = &cluster.node_a.service.region;
        let name = BucketPublicName::try_new("anchor-identity".to_owned()).unwrap();
        assert!(
            buckets
                .resolve_listed_vector_bucket_anchor(&account, region, name.as_str())
                .await
                .unwrap()
                .is_none()
        );
        let handle = buckets
            .create_vector_bucket(&account, region, &name, vec![], vec![])
            .await
            .unwrap();
        cluster
            .store
            .delete_managed_bucket_with_preparation(&handle, |_| async { Ok(()) })
            .await
            .unwrap();
        assert!(matches!(
            buckets
                .resolve_listed_vector_bucket_anchor(&account, region, name.as_str())
                .await,
            Err(BucketResolveError::CapabilityUnavailable)
        ));
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_concurrent_same_name_create_across_two_nodes_elects_single_winner() {
    run_large_stack_test("vector-pr02-two-node-same-name-create", || async {
        let cluster = IsolatedCluster::new().await;
        assert_ne!(
            cluster.node_a.app.vector_bucket_directory_runtime().boot_id(),
            cluster.node_b.app.vector_bucket_directory_runtime().boot_id(),
            "two server contexts must run distinct directory runtime boot IDs"
        );

        for round in 0..4 {
            let bucket_name = format!("concurrent-bkt-{round}-{}", &Uuid::new_v4().simple().to_string()[..12]);
            let expected_arn = format!("arn:aws:s3vectors:{}::bucket/{bucket_name}", cluster.node_a.service.region);

            let req_a = Request::CreateVectorBucket(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket_name,
                    "tags": {"winner_node": "a"}
                }))
                .unwrap(),
            );
            let req_b = Request::CreateVectorBucket(
                serde_json::from_value(json!({
                    "vectorBucketName": bucket_name,
                    "tags": {"winner_node": "b"}
                }))
                .unwrap(),
            );

            let admitted_a = cluster
                .node_a
                .service
                .admit(cluster.node_a.verified(req_a.clone()))
                .await
                .unwrap();
            let admitted_b = cluster
                .node_b
                .service
                .admit(cluster.node_b.verified(req_b.clone()))
                .await
                .unwrap();

            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let svc_a = cluster.node_a.service.clone();
            let bar_a = barrier.clone();
            let task_a = tokio::spawn(async move {
                bar_a.wait().await;
                svc_a.execute_authorized(admitted_a, req_a).await
            });

            let svc_b = cluster.node_b.service.clone();
            let bar_b = barrier.clone();
            let task_b = tokio::spawn(async move {
                bar_b.wait().await;
                svc_b.execute_authorized(admitted_b, req_b).await
            });

            let (res_a, res_b) = tokio::join!(task_a, task_b);
            let (res_a, res_b) = (res_a.unwrap(), res_b.unwrap());

            let successes = usize::from(res_a.is_ok()) + usize::from(res_b.is_ok());
            assert_eq!(successes, 1, "round={round}: expected exactly 1 winner: a={res_a:?}, b={res_b:?}");

            let (winner_tag, winner_out, loser_err) = match (res_a, res_b) {
                (Ok(Response::CreateVectorBucket(out)), Err(err)) => ("a", out, err),
                (Err(err), Ok(Response::CreateVectorBucket(out))) => ("b", out, err),
                other => panic!("unexpected race result pair: {other:?}"),
            };
            assert_eq!(winner_out.vector_bucket_arn, expected_arn);
            assert!(!winner_out.vector_bucket_arn.contains("rustfs-v-"));
            assert_eq!(loser_err.code(), ErrorCode::Conflict);

            // Both nodes observe the exact same single committed bucket and winner tag.
            let handle_a = cluster
                .node_a
                .service
                .buckets()
                .resolve_bucket_handle(
                    BucketKind::Vector,
                    &AccountNamespaceId::empty(),
                    &cluster.node_a.service.region,
                    &BucketPublicName::try_new(bucket_name.clone()).unwrap(),
                )
                .await
                .unwrap();
            let handle_b = cluster
                .node_b
                .service
                .buckets()
                .resolve_bucket_handle(
                    BucketKind::Vector,
                    &AccountNamespaceId::empty(),
                    &cluster.node_b.service.region,
                    &BucketPublicName::try_new(bucket_name.clone()).unwrap(),
                )
                .await
                .unwrap();
            assert_eq!(handle_a, handle_b);

            let Response::ListTagsForResource(tags_out) = cluster
                .node_b
                .execute(Request::ListTagsForResource(
                    serde_json::from_value(json!({"resourceArn": expected_arn})).unwrap(),
                ))
                .await
                .unwrap()
            else {
                panic!("expected ListTagsForResource");
            };
            assert_eq!(tags_out.tags.get("winner_node").map(String::as_str), Some(winner_tag));
        }

        // Verify no orphan uncommitted physical `rustfs-v-*` buckets leaked across the 4 races.
        let listed = list_all_vector_bucket_names(&cluster.node_a, Some("concurrent-bkt-"), 500).await;
        assert_eq!(listed.len(), 4);
        let physical_vector_volumes = cluster
            .store
            .list_bucket(&BucketOptions::default())
            .await
            .unwrap()
            .into_iter()
            .filter(|info| crate::app::storage_api::managed::BucketMetadata::is_canonical_vector_storage_bucket_id(&info.name))
            .count();
        assert_eq!(physical_vector_volumes, 4);
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_fault_injection_isolates_uncommitted_instances_and_recovers_atomically() {
    run_large_stack_test("vector-pr02-fault-injection-and-recovery", || async {
        let cluster = IsolatedCluster::new().await;

        // Both nodes are running before the simulated interruption.
        maintenance::ensure_directory_initialized(&cluster.node_b.app).await.unwrap();
        for (label, point, expects_publish_on_recovery) in [
            ("after-reserve", VectorBucketCreateFaultPoint::AfterDirectoryReserve, false),
            (
                "during-physical-uncommitted",
                VectorBucketCreateFaultPoint::DuringPhysicalCreateUncommitted,
                false,
            ),
            ("before-publish", VectorBucketCreateFaultPoint::BeforeDirectoryPublish, true),
        ] {
            let bucket_name = format!("fault-{label}-{}", &Uuid::new_v4().simple().to_string()[..10]);
            let bucket_arn = format!("arn:aws:s3vectors:{}::bucket/{bucket_name}", cluster.node_a.service.region);

            let captured_handle: Arc<StdMutex<Option<BucketHandle>>> = Arc::new(StdMutex::new(None));
            let captured_clone = captured_handle.clone();
            let target_name = bucket_name.clone();
            let fault_guard = VectorBucketCreateFaultGuard::install(move |handle, stage| {
                if handle.public_name().as_str() == target_name && stage == point {
                    *captured_clone.lock().unwrap() = Some(handle.clone());
                    true
                } else {
                    false
                }
            });

            let create_err = cluster
                .node_a
                .execute(Request::CreateVectorBucket(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_name,
                        "tags": {"boundary": label}
                    }))
                    .unwrap(),
                ))
                .await
                .expect_err("fault injection must interrupt CreateVectorBucket");
            assert_eq!(create_err.code(), ErrorCode::InternalServer, "boundary={label}");
            drop(fault_guard);

            let uncommitted_handle = captured_handle
                .lock()
                .unwrap()
                .clone()
                .expect("fault hook captured allocated handle");

            // BEFORE recovery: uncommitted instance must NEVER be readable, listable, or accessible via internal object APIs.
            assert_eq!(
                cluster
                    .node_a
                    .execute(Request::GetVectorBucket(
                        serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap()
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                ErrorCode::NotFound,
                "boundary={label}: GetVectorBucket must reject uncommitted bucket"
            );
            assert_eq!(
                cluster
                    .node_a
                    .execute(Request::GetVectorBucketPolicy(
                        serde_json::from_value(json!({"vectorBucketArn": bucket_arn})).unwrap()
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                ErrorCode::NotFound,
                "boundary={label}: GetVectorBucketPolicy must reject uncommitted bucket"
            );
            assert_eq!(
                cluster
                    .node_a
                    .execute(Request::ListTagsForResource(
                        serde_json::from_value(json!({"resourceArn": bucket_arn})).unwrap()
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                ErrorCode::NotFound,
                "boundary={label}: ListTagsForResource must reject uncommitted bucket"
            );
            assert_eq!(
                cluster
                    .node_a
                    .execute(Request::ListIndexes(
                        serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap()
                    ))
                    .await
                    .unwrap_err()
                    .code(),
                ErrorCode::NotFound,
                "boundary={label}: ListIndexes must reject uncommitted bucket"
            );
            let listed_before = list_all_vector_bucket_names(&cluster.node_a, Some(&bucket_name), 10).await;
            assert!(
                listed_before.is_empty(),
                "boundary={label}: uncommitted bucket must NEVER appear in ListVectorBuckets"
            );

            // Foreground internal ManagedObjectContext access must also reject the uncommitted handle!
            let probe_table = Uuid::new_v4();
            let probe_prefix = format!(".rustfs-table/{probe_table}/dataset/");
            let scope = ManagedObjectAccess::try_from_parts(
                uncommitted_handle.clone(),
                ManagedTableId::try_new(probe_table.to_string()).unwrap(),
                probe_prefix.clone(),
                BTreeSet::from([ManagedObjectOperation::Head]),
            )
            .unwrap();
            let mut head_ext = http::Extensions::new();
            let req_ctx = crate::app::storage_api::vector_usecase::RequestContext::fallback();
            head_ext.insert(req_ctx.clone());
            head_ext.insert(cluster.node_a.service.server.clone());
            head_ext.insert(crate::app::storage_api::test::ReqInfo {
                cred: Some(cluster.node_a.credentials.clone()),
                bucket: Some(uncommitted_handle.storage_bucket_id().as_str().into()),
                request_context: Some(req_ctx),
                ..Default::default()
            });
            let envelope = RequestEnvelope::from_parts(
                RequestHead {
                    method: http::Method::HEAD,
                    uri: http::Uri::from_static("/internal"),
                    headers: http::HeaderMap::new(),
                    credentials: Some(
                        RequestCredentials::new(
                            cluster.node_a.credentials.access_key.clone(),
                            cluster.node_a.credentials.secret_key.clone(),
                            None,
                        )
                        .unwrap(),
                    ),
                    region: Some(cluster.node_a.service.region.clone()),
                    service: Some("s3vectors".into()),
                },
                head_ext,
            );
            let managed_ctx =
                ManagedObjectContext::from_authorized_request(scope, Arc::new(envelope), ManagedEncryption::Unencrypted).unwrap();
            let managed_head = DefaultObjectUsecase::with_context(Some(cluster.node_a.app.clone()))
                .managed_head_object(&managed_ctx, &format!("{probe_prefix}probe"), None)
                .await;
            assert!(
                managed_head.is_err(),
                "boundary={label}: foreground ManagedObjectContext must reject uncommitted directory record"
            );

            // Run recovery from `node_b` (simulating post-crash restart with `single_node_restart = true`).
            let outcomes = cluster
                .node_b
                .service
                .buckets()
                .recover_vector_bucket_directory(&AccountNamespaceId::empty(), &cluster.node_b.service.region, true)
                .await
                .expect("recovery sweep succeeds");
            assert_eq!(outcomes.len(), 1, "boundary={label}");

            if expects_publish_on_recovery {
                assert_eq!(
                    outcomes[0],
                    VectorBucketRecoveryOutcome::Published(uncommitted_handle.clone()),
                    "boundary={label}: durably created physical bucket must recover to Committed"
                );
                let listed_after = list_all_vector_bucket_names(&cluster.node_b, Some(&bucket_name), 10).await;
                assert_eq!(listed_after.len(), 1, "boundary={label}: at most 1 visible instance after recovery");
                assert_eq!(listed_after[0].vector_bucket_name, bucket_name);
                assert_eq!(listed_after[0].vector_bucket_arn, bucket_arn);

                let Response::ListTagsForResource(tags) = cluster
                    .node_b
                    .execute(Request::ListTagsForResource(
                        serde_json::from_value(json!({"resourceArn": bucket_arn})).unwrap(),
                    ))
                    .await
                    .unwrap()
                else {
                    panic!("expected tags");
                };
                assert_eq!(tags.tags.get("boundary").map(String::as_str), Some(label));

                // Duplicate create after recovery must reject with 409 Conflict.
                assert_eq!(
                    cluster
                        .node_b
                        .execute(Request::CreateVectorBucket(
                            serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap()
                        ))
                        .await
                        .unwrap_err()
                        .code(),
                    ErrorCode::Conflict
                );
            } else {
                assert_eq!(
                    outcomes[0],
                    VectorBucketRecoveryOutcome::CleanedUp,
                    "boundary={label}: incomplete physical bucket must be cleaned up"
                );
                let listed_after = list_all_vector_bucket_names(&cluster.node_b, Some(&bucket_name), 10).await;
                assert!(listed_after.is_empty(), "boundary={label}");

                // Any partial physical volume must be completely removed.
                let physical_exists = cluster
                    .store
                    .list_bucket(&BucketOptions::default())
                    .await
                    .unwrap()
                    .iter()
                    .any(|b| b.name == uncommitted_handle.storage_bucket_id().as_str());
                assert!(!physical_exists, "boundary={label}: partial physical volume must be cleaned up");

                // Recreating the public name now succeeds cleanly with a brand-new physical ID and incarnation!
                cluster
                    .node_b
                    .execute(Request::CreateVectorBucket(
                        serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap(),
                    ))
                    .await
                    .expect("public name is cleanly reusable after cleanup");
                let fresh_handle = cluster
                    .node_b
                    .service
                    .buckets()
                    .resolve_bucket_handle(
                        BucketKind::Vector,
                        &AccountNamespaceId::empty(),
                        &cluster.node_b.service.region,
                        &BucketPublicName::try_new(bucket_name.clone()).unwrap(),
                    )
                    .await
                    .unwrap();
                assert_ne!(fresh_handle.storage_bucket_id(), uncommitted_handle.storage_bucket_id());
                assert_ne!(fresh_handle.incarnation(), uncommitted_handle.incarnation());
                let listed_recreated = list_all_vector_bucket_names(&cluster.node_b, Some(&bucket_name), 10).await;
                assert_eq!(listed_recreated.len(), 1);
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_list_buckets_acceptance_matrix_prefix_pagination_read_bounds_and_identity_unity() {
    run_large_stack_test("vector-pr02-list-buckets-acceptance-matrix", || async {
        let cluster = IsolatedCluster::new().await;
        let fixture = &cluster.node_a;

        // Seed 120 ordinary S3 buckets so any accidental physical bucket enumeration would be glaringly obvious.
        for idx in 0..120 {
            cluster
                .store
                .make_bucket(&format!("s3-general-bucket-{idx:03}"), &MakeBucketOptions::default())
                .await
                .unwrap();
        }

        let observed_stats: Arc<StdMutex<Vec<VectorBucketListStats>>> = Arc::new(StdMutex::new(Vec::new()));
        let observed_clone = observed_stats.clone();
        let _stats_guard = VectorBucketListStatsGuard::install(move |stats| {
            observed_clone.lock().unwrap().push(stats);
        });
        let take_last_stats = || -> VectorBucketListStats {
            let mut lock = observed_stats.lock().unwrap();
            let last = *lock.last().expect("recorded list stats");
            lock.clear();
            last
        };

        // 1. Empty Vector Bucket Directory (despite 120 physical S3 buckets!).
        let empty = list_all_vector_bucket_names(fixture, None, 50).await;
        assert!(empty.is_empty());
        let empty_stats = take_last_stats();
        assert_eq!(empty_stats.physical_bucket_list_calls, 0);
        assert_eq!(empty_stats.catalog_records_read, 0);
        assert_eq!(empty_stats.physical_bucket_metadata_reads, 0);

        // 2. Populate static dataset with boundary names (`aaa`, `aaa-bbb`, `aaa0`), middle range, and 1 tail entry `zzz-tail-only`.
        let mut expected_names: Vec<String> = vec!["aaa".into(), "aaa-bbb".into(), "aaa0".into(), "zzz-tail-only".into()];
        for idx in 0..20 {
            expected_names.push(format!("mmm-mid-{idx:02}"));
        }
        for name in &expected_names {
            fixture
                .execute(Request::CreateVectorBucket(
                    serde_json::from_value(json!({"vectorBucketName": name})).unwrap(),
                ))
                .await
                .unwrap();
        }
        expected_names.sort();

        // Static dataset pagination across multiple page sizes: zero omissions, zero duplicates, exact order.
        for page_size in [1, 3, 7, 24, 500] {
            observed_stats.lock().unwrap().clear();
            let summaries = list_all_vector_bucket_names(fixture, None, page_size).await;
            let actual_names: Vec<String> = summaries.iter().map(|s| s.vector_bucket_name.clone()).collect();
            assert_eq!(actual_names, expected_names, "page_size={page_size}");
            for summary in &summaries {
                assert_eq!(
                    summary.vector_bucket_arn,
                    format!("arn:aws:s3vectors:{}::bucket/{}", fixture.service.region, summary.vector_bucket_name)
                );
                assert!(!summary.vector_bucket_arn.contains("rustfs-v-"));
                assert!(summary.creation_time > 0.0);
            }
            for page_stat in observed_stats.lock().unwrap().iter() {
                assert_eq!(page_stat.physical_bucket_list_calls, 0, "store.list_bucket must NEVER be called");
                assert!(
                    page_stat.physical_bucket_metadata_reads <= usize::try_from(page_size).unwrap() + 1,
                    "page_size={page_size} read too many physical metadata entries: {page_stat:?}"
                );
            }
        }

        // 3. Non-matching prefix & match-only-at-end-of-directory (`zzz-`) read bound checks!
        observed_stats.lock().unwrap().clear();
        let none_match = list_all_vector_bucket_names(fixture, Some("nnn-does-not-exist"), 10).await;
        assert!(none_match.is_empty());
        let none_stats = take_last_stats();
        assert_eq!(none_stats.physical_bucket_list_calls, 0);
        assert_eq!(none_stats.catalog_records_read, 0);
        assert_eq!(none_stats.physical_bucket_metadata_reads, 0);

        let tail_match = list_all_vector_bucket_names(fixture, Some("zzz-"), 10).await;
        assert_eq!(tail_match.len(), 1);
        assert_eq!(tail_match[0].vector_bucket_name, "zzz-tail-only");
        let tail_stats = take_last_stats();
        assert_eq!(tail_stats.physical_bucket_list_calls, 0);
        assert_eq!(
            tail_stats.catalog_keys_listed, 1,
            "directory prefix seek must jump directly to `zzz-` without scanning earlier `aaa*`/`mmm*` entries"
        );
        assert_eq!(
            tail_stats.physical_bucket_metadata_reads, 1,
            "end-of-directory match must read only 1 bucket metadata out of 144 physical buckets"
        );

        // Multi-page prefix traversal (`mmm-mid-`, 20 items across pages of 6).
        let mid_summaries = list_all_vector_bucket_names(fixture, Some("mmm-mid-"), 6).await;
        assert_eq!(mid_summaries.len(), 20);
        assert!(
            mid_summaries
                .windows(2)
                .all(|w| w[0].vector_bucket_name < w[1].vector_bucket_name)
        );

        // 4. Signed continuation token validation + concurrent create/delete + same-name recreate isolation.
        for name in ["dyn-a", "dyn-b", "dyn-c", "dyn-d", "dyn-e"] {
            fixture
                .execute(Request::CreateVectorBucket(
                    serde_json::from_value(json!({"vectorBucketName": name})).unwrap(),
                ))
                .await
                .unwrap();
        }
        let Response::ListVectorBuckets(first_page) = fixture
            .execute(Request::ListVectorBuckets(
                serde_json::from_value(json!({"prefix": "dyn-", "maxResults": 2})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected page 1");
        };
        assert_eq!(
            first_page
                .vector_buckets
                .iter()
                .map(|b| b.vector_bucket_name.as_str())
                .collect::<Vec<_>>(),
            vec!["dyn-a", "dyn-b"]
        );
        let token_after_b = first_page.next_token.expect("continuation token after dyn-b");

        // Reject tampered token, wrong prefix, and wrong caller principal.
        let mut tampered = token_after_b.clone();
        let replacement_char = if tampered.ends_with('A') { 'B' } else { 'A' };
        tampered.pop();
        tampered.push(replacement_char);
        assert_eq!(
            fixture
                .execute(Request::ListVectorBuckets(
                    serde_json::from_value(json!({"prefix": "dyn-", "maxResults": 2, "nextToken": tampered})).unwrap()
                ))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Validation
        );
        assert_eq!(
            fixture
                .execute(Request::ListVectorBuckets(
                    serde_json::from_value(json!({"prefix": "dyn-b", "maxResults": 2, "nextToken": token_after_b})).unwrap()
                ))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Validation
        );
        assert_eq!(
            fixture
                .execute(Request::ListVectorBuckets(
                    serde_json::from_value(json!({"maxResults": 2, "nextToken": token_after_b})).unwrap()
                ))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Validation
        );
        let wrong_caller_req = Request::ListVectorBuckets(
            serde_json::from_value(json!({"prefix": "dyn-", "maxResults": 2, "nextToken": token_after_b})).unwrap(),
        );
        let wrong_caller_admitted = fixture
            .service
            .admit(verified_as(fixture, &cluster.secondary_user, wrong_caller_req.clone()))
            .await
            .unwrap();
        assert_eq!(
            fixture
                .service
                .execute_authorized(wrong_caller_admitted, wrong_caller_req)
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Validation
        );

        // Concurrent create (`dyn-bb`, `dyn-f`) and delete (`dyn-c`) while holding `token_after_b`.
        for name in ["dyn-bb", "dyn-f"] {
            fixture
                .execute(Request::CreateVectorBucket(
                    serde_json::from_value(json!({"vectorBucketName": name})).unwrap(),
                ))
                .await
                .unwrap();
        }
        fixture
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": "dyn-c"})).unwrap(),
            ))
            .await
            .unwrap();

        let Response::ListVectorBuckets(second_page) = fixture
            .execute(Request::ListVectorBuckets(
                serde_json::from_value(json!({"prefix": "dyn-", "maxResults": 2, "nextToken": token_after_b})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected page 2");
        };
        assert_eq!(
            second_page
                .vector_buckets
                .iter()
                .map(|b| b.vector_bucket_name.as_str())
                .collect::<Vec<_>>(),
            vec!["dyn-bb", "dyn-d"]
        );
        let token_after_d = second_page.next_token.expect("token after dyn-d");
        let Response::ListVectorBuckets(third_page) = fixture
            .execute(Request::ListVectorBuckets(
                serde_json::from_value(json!({"prefix": "dyn-", "maxResults": 2, "nextToken": token_after_d})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected page 3");
        };
        assert_eq!(
            third_page
                .vector_buckets
                .iter()
                .map(|b| b.vector_bucket_name.as_str())
                .collect::<Vec<_>>(),
            vec!["dyn-e", "dyn-f"]
        );
        assert!(third_page.next_token.is_none());

        // Deleting anchor `dyn-b` still allows `token_after_b` to advance; recreating `dyn-b` invalidates `token_after_b`!
        fixture
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": "dyn-b"})).unwrap(),
            ))
            .await
            .unwrap();
        assert!(
            fixture
                .execute(Request::ListVectorBuckets(
                    serde_json::from_value(json!({"prefix": "dyn-", "maxResults": 2, "nextToken": token_after_b})).unwrap()
                ))
                .await
                .is_ok()
        );
        fixture
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": "dyn-b"})).unwrap(),
            ))
            .await
            .unwrap();
        assert_eq!(
            fixture
                .execute(Request::ListVectorBuckets(
                    serde_json::from_value(json!({"prefix": "dyn-", "maxResults": 2, "nextToken": token_after_b})).unwrap()
                ))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Validation,
            "same-name recreated anchor must invalidate stale continuation token"
        );

        // 5. Identity unity across name, ARN, default unencrypted config, tags, and bucket policy + recreate isolation.
        let unity_name = "unity-resolution-bucket";
        let unity_arn = format!("arn:aws:s3vectors:{}::bucket/{unity_name}", fixture.service.region);
        let Response::CreateVectorBucket(created_unity) = fixture
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": unity_name})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected CreateVectorBucket");
        };
        assert_eq!(created_unity.vector_bucket_arn, unity_arn);

        let handle_v1 = fixture
            .service
            .buckets()
            .resolve_bucket_handle(
                BucketKind::Vector,
                &AccountNamespaceId::empty(),
                &fixture.service.region,
                &BucketPublicName::try_new(unity_name.to_owned()).unwrap(),
            )
            .await
            .unwrap();

        // Default unencrypted bucket behavior preserved; name & ARN return identical instance metadata.
        let Response::GetVectorBucket(by_name) = fixture
            .execute(Request::GetVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": unity_name})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected GetVectorBucket by name");
        };
        let Response::GetVectorBucket(by_arn) = fixture
            .execute(Request::GetVectorBucket(
                serde_json::from_value(json!({"vectorBucketArn": unity_arn})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected GetVectorBucket by ARN");
        };
        assert_eq!(by_name.vector_bucket, by_arn.vector_bucket);
        assert_eq!(by_name.vector_bucket.vector_bucket_name, unity_name);
        assert_eq!(by_name.vector_bucket.vector_bucket_arn, unity_arn);
        assert_eq!(by_name.vector_bucket.encryption_configuration, None);
        let guard_v1 = fixture
            .service
            .buckets()
            .acquire_active_vector_bucket_guard(&handle_v1)
            .await
            .unwrap();
        let meta_v1 = fixture
            .service
            .buckets()
            .read_managed_bucket_metadata(&handle_v1, &guard_v1)
            .await
            .unwrap();
        assert!(
            meta_v1.encryption_config_xml.is_empty() && meta_v1.sse_config.is_none(),
            "omitting encryptionConfiguration must preserve default unencrypted physical bucket storage"
        );
        drop(guard_v1);

        // Tag via ARN -> read via ARN, PutPolicy via Name -> GetPolicy via ARN.
        fixture
            .execute(Request::TagResource(
                serde_json::from_value(json!({
                    "resourceArn": unity_arn,
                    "tags": {"owner": "search-team", "tier": "gold"}
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let policy_json = json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Sid": "AllowPrimaryGet",
                "Effect": "Allow",
                "Principal": {"AWS": fixture.credentials.access_key},
                "Action": "s3vectors:GetVectorBucket",
                "Resource": unity_arn
            }]
        })
        .to_string();
        fixture
            .execute(Request::PutVectorBucketPolicy(
                serde_json::from_value(json!({
                    "vectorBucketName": unity_name,
                    "policy": policy_json
                }))
                .unwrap(),
            ))
            .await
            .unwrap();

        let Response::ListTagsForResource(unity_tags) = fixture
            .execute(Request::ListTagsForResource(
                serde_json::from_value(json!({"resourceArn": unity_arn})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected tags");
        };
        assert_eq!(unity_tags.tags.get("owner").map(String::as_str), Some("search-team"));

        let Response::GetVectorBucketPolicy(unity_policy) = fixture
            .execute(Request::GetVectorBucketPolicy(
                serde_json::from_value(json!({"vectorBucketArn": unity_arn})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected policy");
        };
        assert!(unity_policy.policy.unwrap().contains("AllowPrimaryGet"));

        let unity_listed = list_all_vector_bucket_names(fixture, Some(unity_name), 10).await;
        assert_eq!(unity_listed.len(), 1);
        assert_eq!(unity_listed[0].vector_bucket_arn, unity_arn);
        assert!((unity_listed[0].creation_time - by_name.vector_bucket.creation_time).abs() < 1e-6);

        // Same-name delete + recreate allocates a distinct physical bucket & incarnation with zero old tag/policy leakage!
        fixture
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({"vectorBucketArn": unity_arn})).unwrap(),
            ))
            .await
            .unwrap();
        assert!(matches!(
            fixture
                .service
                .buckets()
                .verify_committed_vector_bucket_directory_handle(&handle_v1)
                .await,
            Err(BucketResolveError::MissingIdentity)
        ));

        fixture
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": unity_name})).unwrap(),
            ))
            .await
            .unwrap();
        let handle_v2 = fixture
            .service
            .buckets()
            .resolve_bucket_handle(
                BucketKind::Vector,
                &AccountNamespaceId::empty(),
                &fixture.service.region,
                &BucketPublicName::try_new(unity_name.to_owned()).unwrap(),
            )
            .await
            .unwrap();
        assert_ne!(handle_v1.storage_bucket_id(), handle_v2.storage_bucket_id());
        assert_ne!(handle_v1.incarnation(), handle_v2.incarnation());

        let Response::ListTagsForResource(recreated_tags) = fixture
            .execute(Request::ListTagsForResource(
                serde_json::from_value(json!({"resourceArn": unity_arn})).unwrap(),
            ))
            .await
            .unwrap()
        else {
            panic!("expected tags");
        };
        assert!(recreated_tags.tags.is_empty());
        assert_eq!(
            fixture
                .execute(Request::GetVectorBucketPolicy(
                    serde_json::from_value(json!({"vectorBucketName": unity_name})).unwrap()
                ))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::NotFound
        );
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_recovery_cleans_half_written_intent_and_half_retired_metadata_without_sidecar() {
    run_large_stack_test("vector-bucket-missing-sidecar-recovery", || async {
        use super::bucket::{VectorBucketPauseGuard, VectorBucketPausePoint};
        use crate::app::storage_api::managed::load_vector_bucket_metadata_for_recovery;
        use crate::table_catalog::{
            TableCatalogObjectBackend as _, allocate_vector_bucket_handle, lookup_vector_bucket_directory_entry,
            reserve_vector_bucket,
        };
        use std::time::Duration;

        let cluster = IsolatedCluster::new().await;
        let node = &cluster.node_a;
        maintenance::ensure_directory_initialized(&node.app).await.unwrap();
        let backend = EcStoreTableCatalogObjectBackend::new(cluster.store.clone());
        let account = AccountNamespaceId::empty();
        let region = &node.service.region;

        // Guardrail: a committed, non-retired Vector bucket whose `.bucket-incarnation`
        // sidecar is missing must still fail closed on foreground metadata loads.
        let committed_name = "committed-missing-sidecar";
        node.execute(Request::CreateVectorBucket(
            serde_json::from_value(json!({"vectorBucketName": committed_name})).unwrap(),
        ))
        .await
        .unwrap();
        let committed_handle = node
            .service
            .buckets()
            .resolve_bucket_handle(
                BucketKind::Vector,
                &account,
                region,
                &BucketPublicName::try_new(committed_name.to_owned()).unwrap(),
            )
            .await
            .unwrap();
        let committed_id = committed_handle.storage_bucket_id().as_str();
        backend
            .delete_object(".rustfs.sys", &format!("buckets/{committed_id}/.bucket-incarnation"))
            .await
            .unwrap();
        let fg_err = cluster
            .store
            .get_bucket_metadata_from_disk(committed_id)
            .await
            .expect_err("committed non-retired bucket without sidecar must fail closed");
        assert!(fg_err.to_string().contains("sidecar is missing"), "unexpected foreground error: {fg_err}");
        let recovery_error = load_vector_bucket_metadata_for_recovery(cluster.store.clone(), committed_id)
            .await
            .expect_err("recovery must reject a live generation without its sidecar");
        assert!(recovery_error.to_string().contains("sidecar is missing"), "{recovery_error}");

        // (a) Half-written uncommitted `.metadata.bin` creation intent WITHOUT `.bucket-incarnation`.
        let intent_public = BucketPublicName::try_new("half-created-no-sidecar".to_owned()).unwrap();
        let intent_handle = allocate_vector_bucket_handle(account.clone(), region.clone(), intent_public.clone()).unwrap();
        let intent_reserved = reserve_vector_bucket(
            &backend,
            &intent_handle,
            Uuid::new_v4(),
            cluster.node_b.app.vector_bucket_directory_runtime().boot_id(),
            Duration::ZERO,
        )
        .await
        .unwrap();
        let intent_id = intent_handle.storage_bucket_id().as_str();
        cluster.store.fail_next_bucket_creation_after_intent_for_test(intent_id);
        assert!(
            crate::app::storage_api::managed::make_managed_bucket(
                &cluster.store,
                &intent_handle,
                &[],
                &[],
                &MakeBucketOptions::default(),
            )
            .await
            .is_err()
        );
        backend
            .delete_object(".rustfs.sys", &format!("buckets/{intent_id}/.bucket-incarnation"))
            .await
            .unwrap();
        let intent_error = cluster
            .store
            .get_bucket_metadata_from_disk(intent_id)
            .await
            .expect_err("foreground reads must reject an intent without its sidecar");
        assert!(intent_error.to_string().contains("sidecar is missing"), "{intent_error}");
        let loaded_intent = load_vector_bucket_metadata_for_recovery(cluster.store.clone(), intent_id)
            .await
            .expect("read interrupted creation")
            .expect("persisted creation intent");
        assert!(loaded_intent.is_uncommitted_vector_creation_intent().unwrap());
        assert_eq!(loaded_intent.bucket_incarnation_id, intent_handle.incarnation().as_uuid());

        assert_eq!(
            node.service
                .buckets()
                .recover_vector_bucket_reservation(&intent_reserved, false)
                .await
                .unwrap(),
            VectorBucketRecoveryOutcome::CleanedUp
        );
        assert!(
            lookup_vector_bucket_directory_entry(&backend, &account, region, &intent_public)
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            cluster.store.get_bucket_metadata_from_disk(intent_id).await,
            Err(crate::app::storage_api::vector_usecase::StorageError::ConfigNotFound)
        ));
        node.execute(Request::CreateVectorBucket(
            serde_json::from_value(json!({"vectorBucketName": intent_public.as_str()})).unwrap(),
        ))
        .await
        .expect("same-name CreateVectorBucket succeeds after half-created intent recovery");

        // (b) Half-retired `.metadata.bin` where `commit_retirement` committed and
        // `.bucket-incarnation` was already deleted while `.metadata.bin` remained on disk.
        let retired_name = "half-retired-no-sidecar";
        let retired_public = BucketPublicName::try_new(retired_name.to_owned()).unwrap();
        node.execute(Request::CreateVectorBucket(
            serde_json::from_value(json!({"vectorBucketName": retired_name})).unwrap(),
        ))
        .await
        .unwrap();
        let retired_handle = node
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, region, &retired_public)
            .await
            .unwrap();
        let retired_id = retired_handle.storage_bucket_id().as_str().to_owned();
        let saved_retired_meta = (*cluster
            .store
            .get_bucket_metadata_from_disk(&retired_id)
            .await
            .expect("committed metadata before delete"))
        .clone();

        let (paused_tx, paused_rx) = tokio::sync::oneshot::channel::<()>();
        let paused_tx = Arc::new(StdMutex::new(Some(paused_tx)));
        let (_release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
        let target_handle = retired_handle.clone();
        node.service
            .delete_vector_bucket_for_test(&retired_handle)
            .await
            .expect("atomic DeleteVectorBucket unbinds immediately and persists pending retirement");
        {
            let _pause = VectorBucketPauseGuard::install(move |observed, stage| {
                let tx = if observed == target_handle && stage == VectorBucketPausePoint::AfterPhysicalDelete {
                    paused_tx.lock().unwrap().take()
                } else {
                    None
                };
                let release_rx = Arc::clone(&release_rx);
                async move {
                    if let Some(tx) = tx {
                        let _ = tx.send(());
                        if let Some(rx) = release_rx.lock().await.take() {
                            let _ = rx.await;
                        }
                    }
                }
            });
            let svc = node.service.clone();
            let recover_account = account.clone();
            let recover_region = region.to_owned();
            let task = tokio::spawn(async move {
                svc.buckets()
                    .recover_vector_bucket_directory(&recover_account, &recover_region, false)
                    .await
            });
            tokio::time::timeout(Duration::from_secs(10), paused_rx)
                .await
                .unwrap()
                .unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        }

        // Re-seed `.metadata.bin` alone (with `.bucket-incarnation` absent and retirement record present).
        let mut stale_retired_meta = saved_retired_meta;
        stale_retired_meta.save_with_store(cluster.store.clone()).await.unwrap();
        assert!(
            cluster
                .store
                .is_bucket_incarnation_retired(&retired_id, retired_handle.incarnation().as_uuid())
                .await
                .unwrap()
        );
        let retired_error = cluster
            .store
            .get_bucket_metadata_from_disk(&retired_id)
            .await
            .expect_err("foreground reads must reject retired metadata without its sidecar");
        assert!(retired_error.to_string().contains("sidecar is missing"), "{retired_error}");
        assert!(
            lookup_vector_bucket_directory_entry(&backend, &account, region, &retired_public)
                .await
                .unwrap()
                .is_none()
        );
        let pending_retirement = crate::table_catalog::lookup_pending_vector_bucket_retirement(&backend, &retired_handle)
            .await
            .unwrap()
            .expect("pending retirement record remains before finalize");

        assert_eq!(
            cluster
                .node_b
                .service
                .buckets()
                .recover_pending_vector_bucket_retirement(&pending_retirement, None)
                .await
                .unwrap(),
            VectorBucketRecoveryOutcome::CleanedUp
        );
        assert!(
            crate::table_catalog::lookup_pending_vector_bucket_retirement(&backend, &retired_handle)
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            cluster.store.get_bucket_metadata_from_disk(&retired_id).await,
            Err(crate::app::storage_api::vector_usecase::StorageError::ConfigNotFound)
        ));
        node.execute(Request::CreateVectorBucket(
            serde_json::from_value(json!({"vectorBucketName": retired_name})).unwrap(),
        ))
        .await
        .expect("same-name CreateVectorBucket succeeds after half-retired metadata recovery");
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_delete_and_create_races_never_return_false_409_or_404() {
    run_large_stack_test("vector-bucket-delete-create-races", || async {
        use super::bucket::{VectorBucketPauseGuard, VectorBucketPausePoint};
        use crate::table_catalog::{allocate_vector_bucket_handle, reserve_vector_bucket};
        use std::time::Duration;

        let cluster = IsolatedCluster::new().await;
        maintenance::ensure_directory_initialized(&cluster.node_a.app).await.unwrap();
        maintenance::ensure_directory_initialized(&cluster.node_b.app).await.unwrap();
        let backend = EcStoreTableCatalogObjectBackend::new(cluster.store.clone());
        let account = AccountNamespaceId::empty();
        let region = cluster.node_a.service.region.clone();

        // (a) DeleteVectorBucket on node_a racing with 30s peer sweep on node_b AND
        // immediate same-name CreateVectorBucket on node_b while node_a is paused right
        // after atomic directory unbind (`AfterDeletePreparation`):
        // 1. While node_a holds storage_id deletion locks, both local and peer sweeps
        //    observe ActiveInFlight without blocking or trampling node_a.
        // 2. Peer node_b can immediately execute same-name CreateVectorBucket without
        //    waiting for physical cleanup, and node_a's DeleteVectorBucket returns 200 OK!
        let race_name = "delete-sweep-recreate-race";
        let race_public = BucketPublicName::try_new(race_name.to_owned()).unwrap();
        cluster
            .node_a
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": race_name})).unwrap(),
            ))
            .await
            .unwrap();
        let old_handle = cluster
            .node_a
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, &region, &race_public)
            .await
            .unwrap();

        let (paused_tx, paused_rx) = tokio::sync::oneshot::channel::<()>();
        let paused_tx = Arc::new(StdMutex::new(Some(paused_tx)));
        let (release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
        let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
        let pause_target = old_handle.clone();
        let _pause = VectorBucketPauseGuard::install(move |observed, stage| {
            let tx = if observed == pause_target && stage == VectorBucketPausePoint::AfterDeletePreparation {
                paused_tx.lock().unwrap().take()
            } else {
                None
            };
            let release_rx = Arc::clone(&release_rx);
            async move {
                if let Some(tx) = tx {
                    let _ = tx.send(());
                    if let Some(rx) = release_rx.lock().await.take() {
                        let _ = rx.await;
                    }
                }
            }
        });

        let delete_req = Request::DeleteVectorBucket(serde_json::from_value(json!({"vectorBucketName": race_name})).unwrap());
        let admitted_delete = cluster
            .node_a
            .service
            .admit(cluster.node_a.verified(delete_req.clone()))
            .await
            .unwrap();
        let svc_a = cluster.node_a.service.clone();
        let delete_task = tokio::spawn(async move { svc_a.execute_authorized(admitted_delete, delete_req).await });

        tokio::time::timeout(Duration::from_secs(10), paused_rx)
            .await
            .expect("DeleteVectorBucket reaches AfterDeletePreparation under held storage_id locks")
            .unwrap();

        // Both node_a (active_cleanups) and node_b (try_managed_bucket_delete_state non-blocking lock probe)
        // must immediately report ActiveInFlight without stalling!
        let local_sweep = tokio::time::timeout(
            Duration::from_secs(2),
            cluster
                .node_a
                .service
                .buckets()
                .recover_vector_bucket_directory(&account, &region, false),
        )
        .await
        .expect("local sweep does not block on active local DeleteVectorBucket")
        .unwrap();
        assert_eq!(local_sweep, vec![VectorBucketRecoveryOutcome::ActiveInFlight]);

        let peer_sweep = tokio::time::timeout(
            Duration::from_secs(2),
            cluster
                .node_b
                .service
                .buckets()
                .recover_vector_bucket_directory(&account, &region, false),
        )
        .await
        .expect("peer 30s sweep does not block on active peer DeleteVectorBucket")
        .unwrap();
        assert_eq!(peer_sweep, vec![VectorBucketRecoveryOutcome::ActiveInFlight]);

        // Public name is already unbound on node_b, so immediate same-name CreateVectorBucket succeeds
        // even while node_a still holds old_handle's physical locks!
        let recreate_out = cluster
            .node_b
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": race_name, "tags": {"gen": "new"}})).unwrap(),
            ))
            .await
            .expect("immediate same-name CreateVectorBucket succeeds once directory unbind commits");
        assert!(matches!(recreate_out, Response::CreateVectorBucket(_)));

        release_tx.send(()).unwrap();
        let delete_res = tokio::time::timeout(Duration::from_secs(10), delete_task)
            .await
            .unwrap()
            .unwrap()
            .expect("completed DeleteVectorBucket must return 200 OK, never 409 Conflict");
        assert!(matches!(delete_res, Response::DeleteVectorBucket(_)));
        drop(_pause);

        let completed_sweep = tokio::time::timeout(
            Duration::from_secs(5),
            cluster
                .node_b
                .service
                .buckets()
                .recover_vector_bucket_directory(&account, &region, false),
        )
        .await
        .expect("background retirement reclaims old_handle after DeleteVectorBucket releases locks")
        .unwrap();
        assert_eq!(completed_sweep, vec![VectorBucketRecoveryOutcome::CleanedUp]);
        assert!(matches!(
            cluster
                .store
                .get_bucket_metadata_from_disk(old_handle.storage_bucket_id().as_str())
                .await,
            Err(crate::app::storage_api::vector_usecase::StorageError::ConfigNotFound)
        ));

        let new_handle = cluster
            .node_b
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, &region, &race_public)
            .await
            .expect("newly recreated bucket must remain intact");
        assert_ne!(new_handle.storage_bucket_id(), old_handle.storage_bucket_id());

        // (b) CreateVectorBucket / recovery racing with concurrent removal of a pending directory entry:
        // must treat vanished pending entry as CleanedUp and succeed with 200 OK (never 404 NotFound).
        let vanished_name = "vanished-pending-create-race";
        let vanished_public = BucketPublicName::try_new(vanished_name.to_owned()).unwrap();
        let vanished_handle = allocate_vector_bucket_handle(account.clone(), region.clone(), vanished_public.clone()).unwrap();
        let expired_pending = reserve_vector_bucket(
            &backend,
            &vanished_handle,
            Uuid::new_v4(),
            cluster.node_a.app.vector_bucket_directory_runtime().boot_id(),
            Duration::ZERO,
        )
        .await
        .unwrap();

        // Peer sweep removes the pending entry right before recovery re-reads it.
        assert_eq!(
            cluster
                .node_b
                .service
                .buckets()
                .recover_vector_bucket_reservation(&expired_pending, false)
                .await
                .unwrap(),
            VectorBucketRecoveryOutcome::CleanedUp
        );
        // Re-running recovery on the already-vanished snapshot must return CleanedUp, not MissingIdentity (404).
        assert_eq!(
            cluster
                .node_a
                .service
                .buckets()
                .recover_vector_bucket_reservation(&expired_pending, false)
                .await
                .unwrap(),
            VectorBucketRecoveryOutcome::CleanedUp
        );
        let created_after_vanish = cluster
            .node_a
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": vanished_name})).unwrap(),
            ))
            .await
            .expect("CreateVectorBucket after vanished pending entry returns 200 OK, never 404");
        assert!(matches!(created_after_vanish, Response::CreateVectorBucket(_)));
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_legacy_import_skips_uncommitted_intent_other_region_and_concurrent_delete() {
    run_large_stack_test("vector-bucket-legacy-import-resilience", || async {
        use crate::app::bucket_usecase::{LegacyVectorBucketImportHookGuard, legacy_vector_storage_bucket_id};
        use crate::table_catalog::TableCatalogObjectBackend as _;

        let cluster = IsolatedCluster::new().await;
        let backend = EcStoreTableCatalogObjectBackend::new(cluster.store.clone());
        let account = AccountNamespaceId::empty();
        let region = cluster.node_a.service.region.clone();

        let make_legacy_handle = |target_region: &str, name: &str| {
            let public_name = BucketPublicName::try_new(name.to_owned()).unwrap();
            let id = legacy_vector_storage_bucket_id(&account, target_region, &public_name).unwrap();
            BucketHandle::try_from_parts(
                BucketKind::Vector,
                account.clone(),
                target_region.to_owned(),
                public_name,
                id,
                BucketIncarnation::try_new(Uuid::new_v4()).unwrap(),
            )
            .unwrap()
        };

        // 1. Valid 14.0.2 legacy bucket in this node's region.
        let valid_legacy = make_legacy_handle(&region, "legacy-valid-bucket");
        create_physical_bucket(&cluster, &valid_legacy).await;

        // 2. Uncommitted 14.0.2 creation-intent `rustfs-v-<48 hex>` bucket with a physical volume
        //    (so `store.list_bucket` visits it during startup scan) and missing `.bucket-incarnation`.
        let uncommitted_legacy = make_legacy_handle(&region, "legacy-uncommitted-intent");
        let uncommitted_id = uncommitted_legacy.storage_bucket_id().as_str();
        create_physical_bucket(&cluster, &uncommitted_legacy).await;
        let mut uncommitted_meta = (*cluster.store.get_bucket_metadata_from_disk(uncommitted_id).await.unwrap()).clone();
        uncommitted_meta.mark_creation_uncommitted_for_test();
        uncommitted_meta.save_with_store(cluster.store.clone()).await.unwrap();
        backend
            .delete_object(".rustfs.sys", &format!("buckets/{uncommitted_id}/.bucket-incarnation"))
            .await
            .unwrap();

        // 3. Other-region (`us-west-2`) committed legacy vector bucket sharing physical storage.
        let other_region_legacy = make_legacy_handle("us-west-2", "legacy-other-region");
        assert_ne!(region, "us-west-2");
        create_physical_bucket(&cluster, &other_region_legacy).await;

        // 4. Concurrently-deleted legacy vector bucket deleted mid-`import_legacy_vector_bucket`.
        let concurrent_deleted = make_legacy_handle(&region, "legacy-concurrent-deleted");
        create_physical_bucket(&cluster, &concurrent_deleted).await;
        let concurrent_deleted_id = concurrent_deleted.storage_bucket_id().as_str().to_owned();
        let store_for_delete = cluster.store.clone();
        let delete_handle = concurrent_deleted.clone();
        let deleted_once = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let _hook = LegacyVectorBucketImportHookGuard::install(move |observed| {
            let should_delete =
                observed == concurrent_deleted_id && !deleted_once.swap(true, std::sync::atomic::Ordering::SeqCst);
            let store = store_for_delete.clone();
            let handle = delete_handle.clone();
            async move {
                if should_delete {
                    store
                        .delete_managed_bucket_with_preparation(&handle, |_| async { Ok(()) })
                        .await
                        .expect("concurrent physical legacy bucket deletion succeeds");
                }
            }
        });

        // Startup initialization must succeed cleanly without wedging `runtime.startup` in 503!
        maintenance::ensure_directory_initialized(&cluster.node_a.app)
            .await
            .expect("legacy import must skip uncommitted intent, other-region, and concurrently deleted buckets");
        assert!(cluster.node_a.app.vector_bucket_directory_runtime().startup.initialized());
        drop(_hook);

        // Valid legacy bucket is imported and accessible; others are not imported.
        let listed = list_all_vector_bucket_names(&cluster.node_a, Some("legacy-"), 10).await;
        let listed_names: Vec<&str> = listed.iter().map(|b| b.vector_bucket_name.as_str()).collect();
        assert_eq!(listed_names, vec!["legacy-valid-bucket"]);

        let get_valid = cluster
            .node_a
            .execute(Request::GetVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": "legacy-valid-bucket"})).unwrap(),
            ))
            .await
            .expect("GetVectorBucket on imported valid legacy bucket succeeds");
        assert!(matches!(get_valid, Response::GetVectorBucket(_)));

        // Normal S3 Vectors traffic (including creating buckets with the uncommitted / concurrently-deleted names)
        // succeeds with 200 OK and never hits 503 or 404!
        for name in ["legacy-uncommitted-intent", "legacy-concurrent-deleted", "fresh-post-upgrade"] {
            let created = cluster
                .node_a
                .execute(Request::CreateVectorBucket(
                    serde_json::from_value(json!({"vectorBucketName": name})).unwrap(),
                ))
                .await
                .unwrap_or_else(|err| panic!("CreateVectorBucket({name}) must succeed, got {err:?}"));
            assert!(matches!(created, Response::CreateVectorBucket(_)));
        }
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_multi_node_pre_and_post_unbind_crash_atomicity_and_legacy_retirement_fence() {
    run_large_stack_test("vector-bucket-multi-node-unbind-crash-and-legacy-fence", || async {
        use super::bucket::{VectorBucketPauseGuard, VectorBucketPausePoint};
        use crate::app::bucket_usecase::legacy_vector_storage_bucket_id;
        use crate::table_catalog::{is_committed_pending_vector_bucket_retirement, lookup_pending_vector_bucket_retirement};
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let cluster = IsolatedCluster::new().await;
        maintenance::ensure_directory_initialized(&cluster.node_a.app).await.unwrap();
        maintenance::ensure_directory_initialized(&cluster.node_b.app).await.unwrap();
        let backend = EcStoreTableCatalogObjectBackend::new(cluster.store.clone());
        let account = AccountNamespaceId::empty();
        let region = cluster.node_a.service.region.clone();

        // 1. Multi-node crash on node_a BEFORE directory conditional unbind (`BeforeDirectoryUnbind`):
        //    node_b continues to see the bucket intact (GetVectorBucket 200, ListVectorBuckets includes it,
        //    index & vectors remain readable, same-name CreateVectorBucket returns 409), and node_b recovery
        //    rolls back the uncommitted staged record cleanly.
        let pre_name = "multi-node-pre-unbind-crash";
        let pre_public = BucketPublicName::try_new(pre_name.to_owned()).unwrap();
        cluster
            .node_a
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": pre_name, "tags": {"gen": "pre"}})).unwrap(),
            ))
            .await
            .unwrap();
        let pre_handle = cluster
            .node_a
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, &region, &pre_public)
            .await
            .unwrap();

        {
            let (paused_tx, paused_rx) = tokio::sync::oneshot::channel::<()>();
            let paused_tx = Arc::new(StdMutex::new(Some(paused_tx)));
            let (_release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
            let target = pre_handle.clone();
            let _pause = VectorBucketPauseGuard::install(move |observed, stage| {
                let tx = if observed == target && stage == VectorBucketPausePoint::BeforeDirectoryUnbind {
                    paused_tx.lock().unwrap().take()
                } else {
                    None
                };
                let release_rx = Arc::clone(&release_rx);
                async move {
                    if let Some(tx) = tx {
                        let _ = tx.send(());
                        if let Some(rx) = release_rx.lock().await.take() {
                            let _ = rx.await;
                        }
                    }
                }
            });
            let svc_a = cluster.node_a.service.clone();
            let del_handle = pre_handle.clone();
            let task = tokio::spawn(async move { svc_a.delete_vector_bucket_for_test(&del_handle).await });
            tokio::time::timeout(Duration::from_secs(10), paused_rx)
                .await
                .unwrap()
                .unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        }

        // Peer node_b immediately sees the bucket intact and listed!
        assert!(matches!(
            cluster
                .node_b
                .execute(Request::GetVectorBucket(
                    serde_json::from_value(json!({"vectorBucketName": pre_name})).unwrap(),
                ))
                .await
                .unwrap(),
            Response::GetVectorBucket(_)
        ));
        let visible_pre: Vec<String> = list_all_vector_bucket_names(&cluster.node_b, Some(pre_name), 10)
            .await
            .into_iter()
            .map(|b| b.vector_bucket_name)
            .collect();
        assert_eq!(visible_pre, vec![pre_name.to_owned()]);
        assert_eq!(
            cluster
                .node_b
                .execute(Request::CreateVectorBucket(
                    serde_json::from_value(json!({"vectorBucketName": pre_name})).unwrap(),
                ))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::Conflict
        );
        assert_eq!(
            cluster
                .node_b
                .service
                .buckets()
                .recover_vector_bucket_directory(&account, &region, false)
                .await
                .unwrap(),
            vec![VectorBucketRecoveryOutcome::CleanedUp]
        );
        assert!(
            lookup_pending_vector_bucket_retirement(&backend, &pre_handle)
                .await
                .unwrap()
                .is_none()
        );
        assert_eq!(
            cluster
                .node_b
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &pre_public)
                .await
                .unwrap(),
            pre_handle
        );

        // 2. Multi-node crash on peer_a AFTER directory conditional unbind (`AfterDeletePreparation`)
        //    with retired index data still on disk:
        //    peer_b (distinct AppContext, distinct VectorBucketDirectoryRuntime & boot_id, distinct
        //    ServerContextSlot) immediately sees 404 NotFoundException, omits it from ListVectorBuckets,
        //    allows immediate same-name CreateVectorBucket, and peer_b's default background maintenance
        //    takes over, retires the old index's Lance artifacts, and physically reclaims old_handle!
        let peer_a = Fixture::new().await;
        let peer_b_app = Arc::new(AppContext::new(peer_a.app.object_store(), peer_a.app.iam(), peer_a.app.kms()));
        if let Some(root) = peer_a.app.action_credentials().get() {
            let _ = peer_b_app.publish_action_credentials(root);
        }
        let peer_b = IsolatedCluster::build_node_fixture(peer_b_app, peer_a.credentials.clone(), peer_a.policy.clone());
        assert_ne!(
            peer_a.app.vector_bucket_directory_runtime().boot_id(),
            peer_b.app.vector_bucket_directory_runtime().boot_id()
        );
        maintenance::ensure_directory_initialized(&peer_a.app).await.unwrap();
        maintenance::ensure_directory_initialized(&peer_b.app).await.unwrap();
        let peer_store = peer_a.app.object_store();
        let peer_backend = EcStoreTableCatalogObjectBackend::new(peer_store.clone());
        let peer_region = peer_a.service.region.clone();

        let post_name = format!("multi-node-post-{}", Uuid::new_v4().simple());
        let post_public = BucketPublicName::try_new(post_name.clone()).unwrap();
        peer_a
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": post_name})).unwrap(),
            ))
            .await
            .unwrap();
        peer_a
            .execute(Request::CreateIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": post_name,
                    "indexName": "retiring.idx",
                    "dataType": "float32",
                    "dimension": 2,
                    "distanceMetric": "euclidean"
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        peer_a
            .execute(Request::PutVectors(
                serde_json::from_value(json!({
                    "vectorBucketName": post_name,
                    "indexName": "retiring.idx",
                    "vectors": [{"key": "v1", "data": {"float32": [1.0, 2.0]}}]
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        peer_a
            .execute(Request::DeleteIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": post_name,
                    "indexName": "retiring.idx"
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        let post_old_handle = peer_a
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, &peer_region, &post_public)
            .await
            .unwrap();

        {
            let (paused_tx, paused_rx) = tokio::sync::oneshot::channel::<()>();
            let paused_tx = Arc::new(StdMutex::new(Some(paused_tx)));
            let (_release_tx, release_rx) = tokio::sync::oneshot::channel::<()>();
            let release_rx = Arc::new(tokio::sync::Mutex::new(Some(release_rx)));
            let target = post_old_handle.clone();
            let _pause = VectorBucketPauseGuard::install(move |observed, stage| {
                let tx = if observed == target && stage == VectorBucketPausePoint::AfterDeletePreparation {
                    paused_tx.lock().unwrap().take()
                } else {
                    None
                };
                let release_rx = Arc::clone(&release_rx);
                async move {
                    if let Some(tx) = tx {
                        let _ = tx.send(());
                        if let Some(rx) = release_rx.lock().await.take() {
                            let _ = rx.await;
                        }
                    }
                }
            });
            let svc_a = peer_a.service.clone();
            let del_handle = post_old_handle.clone();
            let task = tokio::spawn(async move { svc_a.delete_vector_bucket_for_test(&del_handle).await });
            tokio::time::timeout(Duration::from_secs(10), paused_rx)
                .await
                .unwrap()
                .unwrap();
            task.abort();
            assert!(task.await.unwrap_err().is_cancelled());
        }

        // Peer peer_b immediately sees 404 and empty listing!
        assert_eq!(
            peer_b
                .execute(Request::GetVectorBucket(
                    serde_json::from_value(json!({"vectorBucketName": post_name})).unwrap(),
                ))
                .await
                .unwrap_err()
                .code(),
            ErrorCode::NotFound
        );
        assert!(list_all_vector_bucket_names(&peer_b, Some(&post_name), 10).await.is_empty());
        assert!(
            is_committed_pending_vector_bucket_retirement(&peer_backend, &post_old_handle)
                .await
                .unwrap()
        );

        // Peer peer_b immediately recreates same-name bucket with a fresh identity!
        peer_b
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": post_name, "tags": {"gen": "replacement"}})).unwrap(),
            ))
            .await
            .expect("peer node recreates same-name bucket immediately after post-unbind crash");
        let post_new_handle = peer_b
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, &peer_region, &post_public)
            .await
            .unwrap();
        assert_ne!(post_new_handle.storage_bucket_id(), post_old_handle.storage_bucket_id());
        assert_ne!(post_new_handle.incarnation(), post_old_handle.incarnation());

        // Start default maintenance runtime on peer_b (no s3vectors_maintenance override!) and verify takeover reclamation!
        let shutdown = CancellationToken::new();
        let mut maint_task = maintenance::spawn(peer_b.service.server.clone(), None, &shutdown);
        let old_storage_id = post_old_handle.storage_bucket_id().as_str();
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let pending_gone = lookup_pending_vector_bucket_retirement(&peer_backend, &post_old_handle)
                    .await
                    .unwrap()
                    .is_none();
                let meta_gone = matches!(
                    peer_store.get_bucket_metadata_from_disk(old_storage_id).await,
                    Err(crate::app::storage_api::vector_usecase::StorageError::ConfigNotFound)
                );
                if pending_gone && meta_gone {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("peer_b default maintenance runtime reclaims retired bucket after peer_a post-unbind crash");
        shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), maint_task.join()).await;

        assert!(
            peer_store
                .is_bucket_incarnation_retired(old_storage_id, post_old_handle.incarnation().as_uuid())
                .await
                .unwrap()
        );
        assert_eq!(
            peer_b
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &peer_region, &post_public)
                .await
                .unwrap(),
            post_new_handle
        );

        // 3. Legacy deterministic 48-hex bucket retired before physical deletion finishes is NOT resurrected
        //    by `import_legacy_vector_buckets` or same-name `CreateVectorBucket`!
        let legacy_name = "legacy-retiring-no-resurrect";
        let legacy_public = BucketPublicName::try_new(legacy_name.to_owned()).unwrap();
        let legacy_id = legacy_vector_storage_bucket_id(&account, &region, &legacy_public).unwrap();
        let legacy_handle = BucketHandle::try_from_parts(
            BucketKind::Vector,
            account.clone(),
            region.clone(),
            legacy_public.clone(),
            legacy_id.clone(),
            BucketIncarnation::try_new(Uuid::new_v4()).unwrap(),
        )
        .unwrap();
        create_physical_bucket(&cluster, &legacy_handle).await;
        cluster
            .node_a
            .service
            .buckets()
            .import_legacy_vector_buckets(&account, &region)
            .await
            .unwrap();
        assert_eq!(
            cluster
                .node_a
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &legacy_public)
                .await
                .unwrap(),
            legacy_handle
        );
        cluster
            .node_a
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": legacy_name})).unwrap(),
            ))
            .await
            .unwrap();
        // Physical metadata still exists before background sweep, yet startup legacy scan & same-name CreateVectorBucket
        // must respect the pending retirement record and never resurrect legacy_handle!
        assert!(cluster.store.get_bucket_metadata_from_disk(legacy_id.as_str()).await.is_ok());
        cluster
            .node_b
            .service
            .buckets()
            .import_legacy_vector_buckets(&account, &region)
            .await
            .unwrap();
        assert!(
            cluster
                .node_b
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &legacy_public)
                .await
                .is_err()
        );
        cluster
            .node_b
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": legacy_name})).unwrap(),
            ))
            .await
            .expect("same-name CreateVectorBucket after legacy DeleteVectorBucket allocates a fresh UUIDv4 handle");
        let fresh_after_legacy = cluster
            .node_b
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, &region, &legacy_public)
            .await
            .unwrap();
        assert_ne!(fresh_after_legacy.storage_bucket_id(), legacy_handle.storage_bucket_id());
        assert_eq!(
            cluster
                .node_b
                .service
                .buckets()
                .recover_vector_bucket_directory(&account, &region, false)
                .await
                .unwrap(),
            vec![VectorBucketRecoveryOutcome::CleanedUp]
        );
        assert!(matches!(
            cluster.store.get_bucket_metadata_from_disk(legacy_id.as_str()).await,
            Err(crate::app::storage_api::vector_usecase::StorageError::ConfigNotFound)
        ));
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_previous_binary_restart_between_unbind_and_cleanup_never_resurrects_legacy_bucket() {
    run_large_stack_test("vector-bucket-prev-binary-restart-legacy-fence", || async {
        use crate::app::bucket_usecase::legacy_vector_storage_bucket_id;
        use crate::table_catalog::{
            import_legacy_vector_bucket, is_committed_pending_vector_bucket_retirement, lookup_pending_vector_bucket_retirement,
        };
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let peer_a = Fixture::new().await;
        let peer_b_app = Arc::new(AppContext::new(peer_a.app.object_store(), peer_a.app.iam(), peer_a.app.kms()));
        if let Some(root) = peer_a.app.action_credentials().get() {
            let _ = peer_b_app.publish_action_credentials(root);
        }
        let peer_b = IsolatedCluster::build_node_fixture(peer_b_app, peer_a.credentials.clone(), peer_a.policy.clone());
        maintenance::ensure_directory_initialized(&peer_a.app).await.unwrap();
        maintenance::ensure_directory_initialized(&peer_b.app).await.unwrap();
        let store = peer_a.app.object_store();
        let backend = EcStoreTableCatalogObjectBackend::new(store.clone());
        let account = AccountNamespaceId::empty();
        let region = peer_a.service.region.clone();

        // Seed a legacy 48-hex Vector bucket with an index and live Lance objects, then
        // logically delete the index so physical cleanup is genuinely delayed after unbind.
        let legacy_name = format!("legacy-prev-bin-{}", Uuid::new_v4().simple());
        let legacy_public = BucketPublicName::try_new(legacy_name.clone()).unwrap();
        let legacy_id = legacy_vector_storage_bucket_id(&account, &region, &legacy_public).unwrap();
        let legacy_handle = BucketHandle::try_from_parts(
            BucketKind::Vector,
            account.clone(),
            region.clone(),
            legacy_public.clone(),
            legacy_id.clone(),
            BucketIncarnation::try_new(Uuid::new_v4()).unwrap(),
        )
        .unwrap();
        crate::app::storage_api::managed::make_managed_bucket(&store, &legacy_handle, &[], &[], &MakeBucketOptions::default())
            .await
            .unwrap();
        peer_a
            .service
            .buckets()
            .import_legacy_vector_buckets(&account, &region)
            .await
            .unwrap();
        peer_a
            .execute(Request::CreateIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": legacy_name,
                    "indexName": "delayed.idx",
                    "dataType": "float32",
                    "dimension": 2,
                    "distanceMetric": "euclidean"
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        peer_a
            .execute(Request::PutVectors(
                serde_json::from_value(json!({
                    "vectorBucketName": legacy_name,
                    "indexName": "delayed.idx",
                    "vectors": [{"key": "v1", "data": {"float32": [1.0, 2.0]}}]
                }))
                .unwrap(),
            ))
            .await
            .unwrap();
        peer_a
            .execute(Request::DeleteIndex(
                serde_json::from_value(json!({
                    "vectorBucketName": legacy_name,
                    "indexName": "delayed.idx"
                }))
                .unwrap(),
            ))
            .await
            .unwrap();

        // Upgraded `peer_a` commits `DeleteVectorBucket` (no background worker spawned yet,
        // so physical volume, Lance files, and `.metadata.bin` remain live on disk).
        peer_a
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": legacy_name})).unwrap(),
            ))
            .await
            .unwrap();
        let disk_meta = store.get_bucket_metadata_from_disk(legacy_id.as_str()).await.unwrap();
        assert!(
            disk_meta.is_retiring_vector_bucket().unwrap(),
            "upgraded node must mark physical .metadata.bin retiring before directory unbind"
        );
        assert!(
            is_committed_pending_vector_bucket_retirement(&backend, &legacy_handle)
                .await
                .unwrap()
        );

        // Simulate a peer running the unmodified PREVIOUS BINARY (`origin/main`) restarting
        // between directory unbind and physical cleanup:
        // Read the raw `.rustfs.sys/buckets/<legacy_id>/.metadata.bin` object bytes from
        // storage and strip `BucketRetirementCommitted` by re-decoding only the fields
        // known to `origin/main`, then execute `origin/main`'s exact legacy-import gates
        // (which do NOT consult `bucket-pending-retirements/v1/`).
        let raw_meta_key = format!("buckets/{}/.metadata.bin", legacy_id.as_str());
        let raw_meta_obj = crate::table_catalog::TableCatalogObjectBackend::read_object(
            &backend,
            crate::table_catalog::CATALOG_META_BUCKET,
            &raw_meta_key,
        )
        .await
        .unwrap()
        .expect("persisted .metadata.bin between unbind and cleanup");
        assert!(raw_meta_obj.data.len() > 4);
        let msgpack_payload = &raw_meta_obj.data[4..];
        let false_field = b"\xb7BucketCreationCommitted\xc2";
        let true_field = b"\xb7BucketCreationCommitted\xc3";
        let retiring_field = b"\xb9BucketRetirementCommitted\xc3";
        assert!(
            msgpack_payload.windows(false_field.len()).any(|w| w == false_field)
                && !msgpack_payload.windows(true_field.len()).any(|w| w == true_field),
            "previous binary (`origin/main`) must observe `BucketCreationCommitted = false` in `.metadata.bin` and skip legacy re-import"
        );
        assert!(
            msgpack_payload.windows(retiring_field.len()).any(|w| w == retiring_field),
            "upgraded binary must persist `BucketRetirementCommitted = true` in `.metadata.bin`"
        );
        // Because `base_revision_is_uncommitted_intent` is true, `origin/main`'s
        // `import_legacy_vector_bucket` returns `Ok(())` at its first gate without
        // inserting into `bucket-directory/v1/`.
        assert!(
            peer_b
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &legacy_public)
                .await
                .is_err()
        );

        // Defense-in-depth: even if a stale `Committed` directory entry with a new
        // `reservation_id` were force-inserted for `legacy_handle`, upgraded `peer_b`'s
        // reconciliation must repair/unbind it rather than rolling back as `RolledBackPreCommit`,
        // and default background maintenance must drain Lance objects and reclaim `legacy_id`.
        import_legacy_vector_bucket(
            &backend,
            &legacy_handle,
            disk_meta.created,
            peer_b.app.vector_bucket_directory_runtime().boot_id(),
        )
        .await
        .unwrap();
        let outcome = peer_b
            .service
            .buckets()
            .recover_pending_vector_bucket_retirement(
                &lookup_pending_vector_bucket_retirement(&backend, &legacy_handle)
                    .await
                    .unwrap()
                    .expect("pending retirement still present"),
                Some(&peer_b.service.server.text_build_requests),
            )
            .await
            .unwrap();
        assert_eq!(outcome, VectorBucketRecoveryOutcome::Deferred);
        assert!(
            peer_b
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &legacy_public)
                .await
                .is_err(),
            "reconcile_pending_vector_bucket_retirement must unbind resurrected directory entry"
        );

        // Immediate same-name recreation now succeeds cleanly while `legacy_id` drains!
        peer_b
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": legacy_name, "tags": {"gen": "recreated"}})).unwrap(),
            ))
            .await
            .expect("recreate same-name bucket after repairing resurrected legacy binding");
        let recreated_handle = peer_b
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, &region, &legacy_public)
            .await
            .unwrap();
        assert_ne!(recreated_handle.storage_bucket_id(), legacy_handle.storage_bucket_id());

        let shutdown = CancellationToken::new();
        let mut maint_task = maintenance::spawn(peer_b.service.server.clone(), None, &shutdown);
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                let pending_gone = lookup_pending_vector_bucket_retirement(&backend, &legacy_handle)
                    .await
                    .unwrap()
                    .is_none();
                let meta_gone = matches!(
                    store.get_bucket_metadata_from_disk(legacy_id.as_str()).await,
                    Err(crate::app::storage_api::vector_usecase::StorageError::ConfigNotFound)
                );
                if pending_gone && meta_gone {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        })
        .await
        .expect("background maintenance drains delayed legacy bucket and completes physical cleanup");
        shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), maint_task.join()).await;

        assert!(
            store
                .is_bucket_incarnation_retired(legacy_id.as_str(), legacy_handle.incarnation().as_uuid())
                .await
                .unwrap()
        );
        assert_eq!(
            peer_b
                .service
                .buckets()
                .resolve_bucket_handle(BucketKind::Vector, &account, &region, &legacy_public)
                .await
                .unwrap(),
            recreated_handle
        );
    });
}

#[test]
#[serial_test::serial]
fn vector_bucket_retirement_deferred_on_backoff_and_sibling_complete_never_busy_spins() {
    run_large_stack_test("vector-bucket-deferred-no-busy-spin", || async {
        use crate::table_catalog::{
            CatalogName, Namespace, ObjectTableCatalogStore, VECTOR_MAINTENANCE_SYSTEM_GENERATION,
            VectorMaintenanceClaimCondition, VectorMaintenanceClaimOutcome, VectorMaintenanceExecutionIdentityV1,
            VectorMaintenanceInputV1, VectorMaintenanceJobSpec, VectorMaintenanceJobState, VectorMaintenanceKind,
            VectorMaintenanceOrigin, VectorMaintenancePolicyV1, VectorMaintenanceSemanticSpec, VectorMaintenanceSourceKind,
            VectorMaintenanceSourceV1, VectorMaintenanceWorker, lookup_pending_vector_bucket_retirement,
        };
        use std::time::Duration;
        use tokio_util::sync::CancellationToken;

        let fixture = Fixture::new().await;
        maintenance::ensure_directory_initialized(&fixture.app).await.unwrap();
        let store = fixture.app.object_store();
        let backend = EcStoreTableCatalogObjectBackend::new(store.clone());
        let account = AccountNamespaceId::empty();
        let region = fixture.service.region.clone();
        let bucket_name = format!("no-spin-{}", Uuid::new_v4().simple());
        let public = BucketPublicName::try_new(bucket_name.clone()).unwrap();

        fixture
            .execute(Request::CreateVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap(),
            ))
            .await
            .unwrap();
        for idx in ["done.idx", "blocked.idx"] {
            fixture
                .execute(Request::CreateIndex(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_name,
                        "indexName": idx,
                        "dataType": "float32",
                        "dimension": 2,
                        "distanceMetric": "euclidean"
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
            fixture
                .execute(Request::DeleteIndex(
                    serde_json::from_value(json!({
                        "vectorBucketName": bucket_name,
                        "indexName": idx
                    }))
                    .unwrap(),
                ))
                .await
                .unwrap();
        }
        let handle = fixture
            .service
            .buckets()
            .resolve_bucket_handle(BucketKind::Vector, &account, &region, &public)
            .await
            .unwrap();
        let catalog = ObjectTableCatalogStore::for_vector_scope(backend.clone(), handle.clone())
            .await
            .unwrap();
        let guard = fixture.service.buckets().acquire_bucket_handle_guard(&handle).await.unwrap();
        let resources = catalog
            .ensure_no_active_vector_indexes(&handle, Arc::new(guard))
            .await
            .unwrap();
        assert_eq!(resources.len(), 2);
        let done_resource = resources.iter().find(|res| res.name() == "done.idx").unwrap().clone();
        let blocked_resource = resources.iter().find(|res| res.name() == "blocked.idx").unwrap().clone();

        // Seed an unfinished `Running` job with an unexpired 900s lease (simulating a
        // peer worker whose lease has not yet expired) on `blocked.idx` so
        // `prepare_vector_bucket_delete` hits a draining `Conflict` while `done.idx`
        // completes `DeleteRecovery` with 0 objects.
        let blocked_id = blocked_resource.identity().unwrap();
        let ns = Namespace::parse(blocked_resource.namespace()).unwrap();
        let cname = CatalogName::parse(blocked_resource.name()).unwrap();
        let observed = catalog
            .read_vector_maintenance_resource(&blocked_id, &ns, &cname)
            .await
            .unwrap();
        let source_ref = catalog
            .copy_vector_maintenance_source(&blocked_id, observed.source_intent().unwrap())
            .await
            .unwrap();
        let exec_id =
            VectorMaintenanceExecutionIdentityV1::try_new("sys:vector-maintenance".into(), VECTOR_MAINTENANCE_SYSTEM_GENERATION)
                .unwrap();
        let spec = VectorMaintenanceSemanticSpec::try_new(
            blocked_resource.clone(),
            VectorMaintenanceKind::DeleteRecovery,
            VectorMaintenanceOrigin::Recovery,
            VectorMaintenanceInputV1::try_new(
                None,
                Some(
                    VectorMaintenanceSourceV1::try_new(VectorMaintenanceSourceKind::DeleteIntent, (&source_ref).into()).unwrap(),
                ),
                None,
            )
            .unwrap(),
            exec_id.clone(),
            None,
            VectorMaintenancePolicyV1::try_new(900, 60, 3, 1, 1).unwrap(),
        )
        .unwrap();
        let job = catalog
            .create_vector_maintenance_job(VectorMaintenanceJobSpec::from_semantic(spec).unwrap())
            .await
            .unwrap();
        let VectorMaintenanceClaimOutcome::Acquired(work) = catalog
            .claim_vector_maintenance_job(
                &blocked_id,
                *job.job().job_id(),
                VectorMaintenanceClaimCondition::from_snapshot(&job, observed.clone()),
                VectorMaintenanceWorker::try_new("backoff-test".into(), Uuid::new_v4(), exec_id).unwrap(),
                Uuid::new_v4(),
            )
            .await
            .unwrap()
        else {
            panic!("expected job lease");
        };
        assert_eq!(*work.snapshot().job().state(), VectorMaintenanceJobState::Running);

        fixture
            .execute(Request::DeleteVectorBucket(
                serde_json::from_value(json!({"vectorBucketName": bucket_name})).unwrap(),
            ))
            .await
            .unwrap();

        let shutdown = CancellationToken::new();
        let mut maint_task = maintenance::spawn(fixture.service.server.clone(), None, &shutdown);
        // Wait for `done.idx` to finish its full `DeleteRecovery -> HistoryGc -> OrphanGc`
        // physical object reclamation AND for `OrphanGc`'s own `finish_vector_maintenance_job`
        // diagnostic record to settle, then verify zero additional maintenance tasks execute
        // over a 600ms window while `blocked.idx` remains leased.
        let done_prefix = format!(".rustfs-table/{}/", done_resource.table_id());
        let settle_deadline = tokio::time::Instant::now() + Duration::from_secs(15);
        let mut prev_recorded = None;
        loop {
            let page = crate::table_catalog::TableCatalogObjectBackend::list_catalog_objects_page(
                &backend,
                handle.storage_bucket_id().as_str(),
                &done_prefix,
                None,
                std::num::NonZeroUsize::MIN,
            )
            .await
            .unwrap();
            let current_recorded = fixture.app.vector_diagnostics().snapshot().total_maintenance_recorded;
            if page.objects.is_empty() && current_recorded >= 4 {
                if prev_recorded == Some(current_recorded) {
                    break;
                }
                prev_recorded = Some(current_recorded);
                // Require a full quiet interval so a slow CI worker finishing queued work
                // cannot raise the counter just after the baseline sample.
                tokio::time::sleep(Duration::from_secs(1)).await;
                continue;
            }
            assert!(
                tokio::time::Instant::now() < settle_deadline,
                "timed out waiting for done.idx physical reclamation to complete (remaining_objects={}, recorded={current_recorded})",
                page.objects.len()
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        let recorded_before = fixture.app.vector_diagnostics().snapshot().total_maintenance_recorded;
        tokio::time::sleep(Duration::from_millis(600)).await;
        let recorded_after = fixture.app.vector_diagnostics().snapshot().total_maintenance_recorded;
        shutdown.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), maint_task.join()).await;

        assert!(
            lookup_pending_vector_bucket_retirement(&backend, &handle)
                .await
                .unwrap()
                .is_some(),
            "bucket retirement must remain durably deferred while blocked.idx awaits retry backoff"
        );
        assert_eq!(
            recorded_after, recorded_before,
            "deferred bucket retirement must not busy-spin maintenance tasks on completed sibling indexes"
        );
    });
}
