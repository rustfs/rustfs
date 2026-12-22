use crate::core::pools::PoolDecommissionInfo;
use crate::error::Error;
use crate::services::rebalance::{
    RebalanceMeta, RebalanceStats, test_two_pool_stores, test_two_pool_stores_with_three_drive_sets,
};
use crate::storage_api_contracts::{
    admin::StorageAdminApi,
    bucket::{BucketOperations, MakeBucketOptions},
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
    assert!(matches!(
        store.plan_rebalance_disk_stats(&buckets, &storage).await,
        Err(Error::ErasureReadQuorum)
    ));

    store.pool_meta.write().await.pools[1].decommission = Some(PoolDecommissionInfo {
        failed: true,
        ..Default::default()
    });
    let plan = store
        .plan_rebalance_disk_stats(&buckets, &storage)
        .await
        .expect("a suspended pool cannot contribute to the goal or block the walk");
    assert_eq!(plan.suspended, [false, true]);
    assert_eq!(plan.stats.len(), 2, "keep the original pool indices");
    let mut current = store.pool_meta.read().await.clone();
    plan.validate_pools(&current).expect("unchanged suspension");
    current.pools[1].decommission = None;
    assert!(matches!(plan.validate_pools(&current), Err(Error::PreconditionFailed)));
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
