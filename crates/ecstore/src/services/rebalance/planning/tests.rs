use crate::core::pools::{PoolDecommissionInfo, PoolSpaceInfo};
use crate::error::Error;
use crate::object_api::{ObjectOptions, PutObjReader};
use crate::services::rebalance::{
    RebalStatus, RebalanceMeta, RebalanceStats, test_three_pool_stores_with_isolated_node_contexts, test_two_pool_stores,
    test_two_pool_stores_with_three_drive_sets,
};
use crate::storage_api_contracts::{
    admin::StorageAdminApi,
    bucket::{BucketOperations, BucketOptions, MakeBucketOptions},
    object::ObjectIO,
};
use std::sync::Arc;
use std::time::Duration;
use time::OffsetDateTime;

#[tokio::test]
#[serial_test::serial]
async fn rebalance_planning_skips_suspended_pools_but_rejects_their_reactivation() {
    let (_dirs, store, _) = test_two_pool_stores_with_three_drive_sets().await;
    let buckets = ["rebalance-suspended".to_owned()];
    store
        .make_bucket(&buckets[0], &MakeBucketOptions::default())
        .await
        .expect("create bucket on both pools");
    let storage = StorageAdminApi::local_storage_info_with_metrics(store.as_ref(), false).await;
    store.pools[1].disk_set[0].disks.write().await[..2].fill(None);
    let mut pool_meta = store.pool_meta.read().await.clone();
    assert!(matches!(
        store
            .plan_rebalance_disk_stats_for_pools(&buckets, &storage, &pool_meta)
            .await,
        Err(Error::ErasureReadQuorum)
    ));

    pool_meta.pools[1].decommission = Some(PoolDecommissionInfo {
        failed: true,
        ..Default::default()
    });
    let plan = store
        .plan_rebalance_disk_stats_for_pools(&buckets, &storage, &pool_meta)
        .await
        .expect("a suspended pool cannot contribute to the goal or block the walk");
    assert_eq!(plan.suspended, [false, true]);
    assert_eq!(plan.stats.len(), 2, "keep the original pool indices");
    plan.validate_pools(&pool_meta).expect("unchanged suspension");
    pool_meta.pools[1].decommission = None;
    assert!(matches!(plan.validate_pools(&pool_meta), Err(Error::PreconditionFailed)));
}

#[tokio::test]
#[serial_test::serial]
async fn rebalance_planning_limits_capacity_estimates_to_eligible_pools() {
    let (_dirs, store, _) = test_three_pool_stores_with_isolated_node_contexts(None).await;
    let mut storage = StorageAdminApi::local_storage_info_with_metrics(store.as_ref(), false).await;
    let mut pools = store.pool_meta.read().await.clone();
    for disk in &mut storage.disks {
        disk.root_disk = disk.pool_index == 0;
        disk.total_space = match disk.pool_index {
            0 => 500,
            1 => 100,
            _ => 1000,
        };
    }
    let original = store
        .plan_rebalance_disk_stats_for_pools(&[], &storage, &pools)
        .await
        .expect("plan before the pool is suspended");
    pools.pools[2].decommission = Some(PoolDecommissionInfo {
        failed: true,
        ..Default::default()
    });
    assert!(matches!(original.validate_pools(&pools), Err(Error::PreconditionFailed)));
    // Only the second pool can provide a non-root reference for the first.
    assert_eq!(store.rebalance_pool_capacities(&storage, Some(&pools)), [400, 400, 0]);

    for disk in &mut storage.disks {
        if disk.pool_index == 0 {
            disk.total_space = 0;
        }
    }
    assert_eq!(store.rebalance_pool_capacities(&storage, Some(&pools)), [0, 400, 0]);
}

#[tokio::test]
#[serial_test::serial]
async fn rebalance_planning_uses_persisted_suspension_for_inventory_and_capacity() {
    let (_dirs, store, peer) = test_three_pool_stores_with_isolated_node_contexts(None).await;
    let bucket = "rebalance-persisted-suspension";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("create a bucket across all three pools");
    store.pools[0]
        .get_disks_by_key("object")
        .put_object(
            bucket,
            "object",
            &mut PutObjReader::from_vec(vec![0x37; 256 * 1024]),
            &ObjectOptions::default(),
        )
        .await
        .expect("populate the source pool");

    let mut storage = StorageAdminApi::local_storage_info_with_metrics(store.as_ref(), false).await;
    storage.disks.retain(|disk| disk.pool_index != 2);
    let err = store
        .init_rebalance_start_with_storage(storage.clone())
        .await
        .expect_err("an eligible pool must report capacity");
    assert!(err.to_string().contains("pool 2 has no reported capacity"));
    assert!(store.current_rebalance_id().await.is_none());

    let mut persisted = peer.pool_meta.read().await.clone();
    persisted
        .decommission(
            2,
            PoolSpaceInfo {
                free: 100,
                total: 100,
                used: 0,
            },
        )
        .expect("start decommission on the peer");
    persisted
        .save(peer.pools.clone())
        .await
        .expect("persist the active decommission");
    assert!(persisted.decommission_failed(2));
    persisted
        .save(peer.pools.clone())
        .await
        .expect("persist suspension from the peer");
    assert!(!store.pool_meta.read().await.is_suspended(2));

    // One drive in a two-drive set preserves metadata read quorum but cannot
    // satisfy the namespace write quorum used for ordinary bucket listings.
    store.pools[2].disk_set[0].disks.write().await[0] = None;
    assert!(matches!(
        store.list_bucket(&BucketOptions::default()).await,
        Err(Error::ErasureWriteQuorum)
    ));
    let id = store
        .init_rebalance_start_with_storage(storage)
        .await
        .expect("only the two eligible pools must supply bucket listings and capacity");
    let mut run = RebalanceMeta::new();
    run.load(Arc::clone(&peer.pools[0])).await.expect("read the published plan");
    assert_eq!(run.id, id);
    let [source, destination, suspended] = run.pool_stats.as_slice() else {
        panic!("the plan must preserve all three pool indices");
    };
    assert_eq!(source.info.status, RebalStatus::Started);
    assert_eq!(source.buckets, [bucket]);
    assert_eq!(destination.info.status, RebalStatus::None);
    assert_eq!(suspended.info.status, RebalStatus::None);
    assert_eq!(suspended.init_capacity, 0);
}

#[tokio::test]
#[serial_test::serial]
async fn rebalance_planning_rejects_overlapping_starts_on_the_same_instance() {
    let (_dirs, store, other) = test_two_pool_stores(None).await;
    let _in_progress = store.ctx.rebalance_planning_gate.lock().await;
    let result = tokio::time::timeout(Duration::from_secs(5), other.init_rebalance_start(Vec::new()))
        .await
        .expect("another store on this instance must not queue a second inventory walk");
    assert!(matches!(result, Err(Error::RebalanceAlreadyRunning)));
    assert!(other.current_rebalance_id().await.is_none());
}

#[tokio::test]
#[serial_test::serial]
async fn rebalance_planning_rejects_changed_bucket_inventory_before_publication() {
    let previous = RebalanceMeta {
        id: "completed-before-bucket-creation".to_owned(),
        stopped_at: Some(OffsetDateTime::now_utc()),
        pool_stats: vec![RebalanceStats::default(); 2],
        ..Default::default()
    };
    let (_dirs, store, _) = test_two_pool_stores(Some(previous.clone())).await;
    let buckets = vec!["rebalance-original".to_owned()];
    for bucket in [buckets[0].as_str(), "rebalance-added"] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
    }
    let epoch = store.ctx.data_movement_operation_epoch();
    assert!(matches!(store.init_rebalance_start(buckets).await, Err(Error::PreconditionFailed)));
    assert_eq!(store.ctx.data_movement_operation_epoch(), epoch);
    assert_eq!(store.current_rebalance_id().await.as_deref(), Some(previous.id.as_str()));
    let mut persisted = RebalanceMeta::new();
    persisted
        .load(Arc::clone(&store.pools[0]))
        .await
        .expect("the previous run should still be readable");
    assert_eq!(persisted.id, previous.id);
}
