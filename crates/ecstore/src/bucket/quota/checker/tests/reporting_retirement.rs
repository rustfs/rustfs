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
use crate::disk::DiskAPI as _;
use crate::object_api::{ObjectOptions, PutObjReader};
use crate::storage_api_contracts::object::{ObjectIO as _, ObjectOperations as _};
use crate::test_metrics::CapturingRecorder;
use rustfs_data_usage::{BucketUsageInfo, DataUsageInfo};
use std::time::SystemTime;

mod native_compatibility;

async fn stop_reporting_fixture(store: &crate::store::ECStore) {
    if let Some(cancel) = store.ctx.background_cancel_token() {
        cancel.cancel();
    }
    for pool in &store.pools {
        for set in &pool.disk_set {
            let disks = set.disks.read().await.clone();
            for disk in disks.iter().flatten() {
                disk.close().await.expect("stop fixture disk monitoring");
            }
        }
    }
}

async fn install_reporting_snapshot(
    store: Arc<crate::store::ECStore>,
    bucket: &str,
    source: &str,
    size: u64,
) -> Option<(String, Vec<u8>)> {
    if source == "missing" {
        return None;
    }
    let mut info = DataUsageInfo {
        last_update: Some(SystemTime::now()),
        scanner_epoch: Some(1),
        scanner_cycle: Some(1),
        buckets_count: 1,
        ..Default::default()
    };
    info.buckets_usage.insert(
        bucket.to_owned(),
        BucketUsageInfo {
            size,
            objects_count: 1,
            versions_count: 1,
            ..Default::default()
        },
    );
    info.bucket_sizes.insert(bucket.to_owned(), size);
    info.calculate_totals();
    let object = match source {
        "legacy" => rustfs_data_usage::LEGACY_DATA_USAGE_OBJECT_NAME,
        "incomplete" => rustfs_data_usage::DATA_USAGE_OBJECT_NAME,
        "complete" => {
            info.usage_snapshot_complete = true;
            rustfs_data_usage::DATA_USAGE_OBJECT_NAME
        }
        "observed" => {
            info.usage_snapshot_complete = true;
            info.usage_snapshot_converged = Some(false);
            info.usage_snapshot_authoritative_baseline = Some(DataUsageInfo::default().snapshot_identity());
            rustfs_data_usage::DATA_USAGE_OBSERVED_OBJECT_NAME
        }
        _ => panic!("unknown scanner fixture source"),
    };
    let path = format!("{}/{object}", crate::disk::BUCKET_META_PREFIX);
    let bytes = serde_json::to_vec(&info).expect("scanner fixture encoding");
    crate::config::com::save_config(store, &path, bytes.clone())
        .await
        .expect("persist scanner fixture");
    if source == "complete" {
        crate::data_usage::replace_bucket_usage_memory_from_info(&info).await;
    }
    Some((path, bytes))
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn legacy_quota_baseline_survives_pending_v2_usage_bootstrap() {
    use crate::data_usage::{
        invalidate_admin_data_usage_snapshot_cache, invalidate_data_usage_snapshot_cache, load_admin_usage_snapshot,
    };
    use crate::store::ECStore;
    use rustfs_data_usage::legacy_usage::{LEGACY_QUOTA_BOOTSTRAP_OBJECT_NAME, LegacyQuotaBootstrap, LegacyQuotaEstimate};

    async fn write_snapshot(store: Arc<ECStore>, name: &str, bytes: Vec<u8>) {
        let path = format!("{}/{name}", crate::disk::BUCKET_META_PREFIX);
        crate::config::com::save_config(store, &path, bytes)
            .await
            .expect("persist usage snapshot");
        invalidate_data_usage_snapshot_cache().await;
        invalidate_admin_data_usage_snapshot_cache().await;
    }

    let (_dirs, store, _) = isolated_durable_quota_store().await;
    let bucket = format!("legacy-bootstrap-{}", Uuid::new_v4().simple());
    let recreated = format!("legacy-recreated-{}", Uuid::new_v4().simple());
    create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
    let sampled_at = SystemTime::now();
    // The persisted sample also has a row for a bucket whose on-disk
    // creation time is newer than the sample. A name match is insufficient.
    create_bucket_with_quota_json(&store, &recreated, legacy_quota_json(4096)).await;
    let checker = QuotaChecker::new(Arc::new(RwLock::new(BucketMetadataSys::new(store.clone()))));
    let mut legacy = DataUsageInfo {
        last_update: Some(sampled_at),
        buckets_count: 2,
        ..Default::default()
    };
    for name in [&bucket, &recreated] {
        legacy.buckets_usage.insert(
            name.clone(),
            BucketUsageInfo {
                size: 3000,
                objects_count: 1,
                versions_count: 1,
                ..Default::default()
            },
        );
    }
    legacy.calculate_totals();
    let estimate = LegacyQuotaEstimate::from_validated_snapshot(&legacy).expect("legacy usage sample");
    let mut serialized = serde_json::to_value(legacy).expect("encode old sample");
    let fields = serialized.as_object_mut().expect("usage sample object");
    fields.remove("usage_snapshot_complete");
    fields.remove("usage_snapshot_partial");
    let mut unknown = serialized.clone();
    unknown["buckets_usage"][bucket.as_str()]["unknown_usage_property"] = serde_json::json!(true);
    write_snapshot(
        store.clone(),
        rustfs_data_usage::LEGACY_DATA_USAGE_OBJECT_NAME,
        serde_json::to_vec(&unknown).expect("encode unrecognized legacy usage"),
    )
    .await;
    assert!(matches!(
        checker.check_quota(&bucket, QuotaOperation::PutObject, 512).await,
        Err(QuotaError::UsageUnavailable { .. })
    ));
    write_snapshot(
        store.clone(),
        rustfs_data_usage::LEGACY_DATA_USAGE_OBJECT_NAME,
        serde_json::to_vec(&serialized).expect("encode beta usage"),
    )
    .await;
    let legacy_backup = format!("{}.bkp", rustfs_data_usage::LEGACY_DATA_USAGE_OBJECT_NAME);
    write_snapshot(
        store.clone(),
        &legacy_backup,
        serde_json::to_vec(&serialized).expect("encode beta backup"),
    )
    .await;

    let marker = DataUsageInfo {
        last_update: Some(SystemTime::now()),
        usage_snapshot_converged: Some(false),
        usage_snapshot_bootstrap_pending: true,
        usage_snapshot_rebuild_generation: Some(Uuid::new_v4().to_string()),
        ..Default::default()
    };
    let marker_bytes = serde_json::to_vec(&marker).expect("encode the intermediate marker");
    for label in ["legacy", "half", "mixed"] {
        if label != "legacy" {
            let mut published = marker_bytes.clone();
            if label == "mixed" {
                let archive =
                    LegacyQuotaBootstrap::for_marker(&marker, Some(estimate.clone())).expect("bind frozen quota sample");
                write_snapshot(
                    store.clone(),
                    LEGACY_QUOTA_BOOTSTRAP_OBJECT_NAME,
                    serde_json::to_vec(&archive).expect("encode archive"),
                )
                .await;
                // The previous v2 schema keeps the rebuild UUID when writing
                // back the typed marker with a new leadership epoch.
                let mut previous_writer: serde_json::Value = serde_json::from_slice(&marker_bytes).expect("older v2 marker wire");
                previous_writer.as_object_mut().expect("marker fields").retain(|name, _| {
                    matches!(
                        name.as_str(),
                        "total_capacity"
                            | "total_used_capacity"
                            | "total_free_capacity"
                            | "last_update"
                            | "objects_total_count"
                            | "versions_total_count"
                            | "delete_markers_total_count"
                            | "objects_total_size"
                            | "replication_info"
                            | "buckets_count"
                            | "buckets_usage"
                            | "usage_snapshot_complete"
                            | "usage_snapshot_partial"
                            | "bucket_sizes"
                            | "disk_usage_status"
                            | "usage_snapshot_converged"
                            | "usage_snapshot_bootstrap_pending"
                            | "usage_snapshot_rebuild_generation"
                    )
                });
                previous_writer["scanner_epoch"] = serde_json::json!(2);
                published = serde_json::to_vec(&previous_writer).expect("round-trip the typed marker");
                // A pre-v2 writer is free to replace its own usage object.
                let mut fresh = serialized.clone();
                fresh["last_update"] = serde_json::to_value(marker.last_update.unwrap() + std::time::Duration::from_secs(1))
                    .expect("encode a sample newer than the bootstrap cutoff");
                fresh["buckets_usage"][bucket.as_str()]["size"] = serde_json::json!(8192);
                write_snapshot(
                    store.clone(),
                    rustfs_data_usage::LEGACY_DATA_USAGE_OBJECT_NAME,
                    serde_json::to_vec(&fresh).expect("encode the old scanner write"),
                )
                .await;
            }
            write_snapshot(store.clone(), rustfs_data_usage::DATA_USAGE_OBJECT_NAME, published).await;
        }

        // Exercise real quota decisions on cache miss and hit.
        let fits = checker
            .check_quota(&bucket, QuotaOperation::PutObject, 512)
            .await
            .unwrap_or_else(|error| panic!("{label} sample should admit an in-limit write: {error}"));
        assert!(fits.allowed && !fits.uses_durable_reservations);
        assert_eq!(fits.current_usage, Some(3000));
        let exceeds = checker
            .check_quota(&bucket, QuotaOperation::PutObject, 2048)
            .await
            .expect("warm cache must retain the same degraded bytes");
        assert!(!exceeds.allowed);
        assert!(matches!(
            checker.check_quota(&recreated, QuotaOperation::PutObject, 512).await,
            Err(QuotaError::UsageUnavailable { .. })
        ));

        let stats = load_admin_usage_snapshot(store.clone(), std::slice::from_ref(&bucket))
            .await
            .expect("admin statistics can report pending");
        assert_eq!(stats.unmeasured_buckets, vec![bucket.clone()]);
        assert!(!stats.usage.usage_snapshot_complete);
    }

    // The previous explicit reset can retain the v2 marker and remove both
    // legacy slots. Do not invalidate this process's usage cache in the test.
    for name in [rustfs_data_usage::LEGACY_DATA_USAGE_OBJECT_NAME, legacy_backup.as_str()] {
        let path = format!("{}/{name}", crate::disk::BUCKET_META_PREFIX);
        store
            .delete_object(crate::disk::RUSTFS_META_BUCKET, &path, &ObjectOptions::default())
            .await
            .expect("older reset removes this legacy slot");
    }
    assert!(matches!(
        checker.check_quota(&bucket, QuotaOperation::PutObject, 512).await,
        Err(QuotaError::UsageUnavailable { .. })
    ));
    write_snapshot(
        store.clone(),
        rustfs_data_usage::LEGACY_DATA_USAGE_OBJECT_NAME,
        serde_json::to_vec(&serialized).expect("restore the source fixture for the new reset check"),
    )
    .await;

    let reset = DataUsageInfo {
        last_update: Some(SystemTime::now()),
        scanner_epoch: Some(3),
        usage_snapshot_converged: Some(false),
        usage_snapshot_bootstrap_pending: true,
        usage_snapshot_rebuild_generation: Some(Uuid::new_v4().to_string()),
        ..Default::default()
    };
    write_snapshot(
        store.clone(),
        rustfs_data_usage::DATA_USAGE_OBJECT_NAME,
        serde_json::to_vec(&reset).expect("encode explicit reset marker"),
    )
    .await;
    assert!(matches!(
        checker.check_quota(&bucket, QuotaOperation::PutObject, 512).await,
        Err(QuotaError::UsageUnavailable { .. })
    ));
    let marked_upgrade = DataUsageInfo {
        scanner_epoch: Some(4),
        ..marker
    };
    write_snapshot(
        store.clone(),
        rustfs_data_usage::DATA_USAGE_OBJECT_NAME,
        serde_json::to_vec(&marked_upgrade).expect("encode fenced upgrade marker"),
    )
    .await;
    let conflicting_backup = DataUsageInfo {
        last_update: Some(SystemTime::now()),
        scanner_epoch: Some(5),
        scanner_cycle: Some(1),
        usage_snapshot_complete: true,
        ..Default::default()
    };
    write_snapshot(
        store.clone(),
        &format!("{}.bkp", rustfs_data_usage::DATA_USAGE_OBJECT_NAME),
        serde_json::to_vec(&conflicting_backup).expect("encode a newer v2 backup"),
    )
    .await;
    assert!(matches!(
        checker.check_quota(&bucket, QuotaOperation::PutObject, 512).await,
        Err(QuotaError::UsageUnavailable { .. })
    ));
    stop_reporting_fixture(&store).await;
    invalidate_data_usage_snapshot_cache().await;
    invalidate_admin_data_usage_snapshot_cache().await;
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn durable_quota_reporting_retires_degraded_floors_without_changing_ledger_admission() {
    assert_durable_quota_reporting_preserves_admission().await;
}

async fn assert_durable_quota_reporting_preserves_admission() {
    let recorder = CapturingRecorder::default();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    for protocol in [1, 2] {
        for source in ["missing", "legacy", "incomplete", "observed", "complete"] {
            let (_dirs, store, sys) = isolated_durable_quota_store().await;
            let checker = QuotaChecker::new(sys);
            let bucket = format!("quota-report-{protocol}-{}", Uuid::new_v4().simple());
            let quota = if protocol == 1 {
                BucketQuota::new(Some(4096))
            } else {
                BucketQuota::new_sharded(4096)
            };
            create_bucket_with_quota_json(&store, &bucket, serde_json::to_vec(&quota).expect("quota fixture encoding")).await;
            let snapshot = install_reporting_snapshot(store.clone(), &bucket, source, 1_000_000).await;
            crate::data_usage::invalidate_data_usage_snapshot_cache().await;
            let unavailable_before = recorder.counter_value(METRIC_QUOTA_USAGE_REPORT_UNAVAILABLE_TOTAL, &[]);
            let check = checker
                .check_quota(&bucket, QuotaOperation::PutObject, 512)
                .await
                .expect("reporting cannot fail ledger admission");
            let (_, usage) = checker.get_quota_stats(&bucket).await.expect("best-effort quota statistics");
            let preview = checker
                .check_quota_with_usage_reporting(&bucket, QuotaOperation::PutObject, 512, true)
                .await
                .expect("admin preview uses the same optional report");

            // Exercise the real storage entry point before testing the new
            // reporting semantics: the same ledger must admit and refuse
            // these writes even when a scanner floor claims a million bytes.
            if protocol == 1 {
                let mut bootstrap = PutObjReader::from_vec(vec![0x5a; 512]);
                assert!(
                    matches!(
                        store
                            .put_object(&bucket, "bootstrap", &mut bootstrap, &ObjectOptions::default())
                            .await,
                        Err(StorageError::SlowDown)
                    ),
                    "a missing authoritative ledger must not admit a write from scanner reporting"
                );
                crate::bucket::quota::reservation::retry_quota_reconciliation_for_test(store.clone(), &bucket)
                    .await
                    .expect("bootstrap authoritative usage through the production worker");
            }
            let mut too_large = PutObjReader::from_vec(vec![0x5a; 8192]);
            assert!(
                matches!(
                    store
                        .put_object(&bucket, "too-large", &mut too_large, &ObjectOptions::default())
                        .await,
                    Err(StorageError::QuotaExceeded { .. })
                ),
                "protocol={protocol}, source={source}"
            );
            let mut fits = PutObjReader::from_vec(vec![0x5a; 512]);
            store
                .put_object(&bucket, "fits", &mut fits, &ObjectOptions::default())
                .await
                .expect("ledger admits 512 bytes");
            let mut fills = PutObjReader::from_vec(vec![0x5a; 3584]);
            store
                .put_object(&bucket, "fills", &mut fills, &ObjectOptions::default())
                .await
                .expect("ledger admits exactly the remaining quota");
            let mut exceeds = PutObjReader::from_vec(vec![0x5a; 1]);
            assert!(
                matches!(
                    store
                        .put_object(&bucket, "exceeds", &mut exceeds, &ObjectOptions::default())
                        .await,
                    Err(StorageError::QuotaExceeded { .. })
                ),
                "ledger cannot undercount protocol={protocol}, source={source}"
            );

            assert!(check.allowed && check.uses_durable_reservations);
            let expected_usage = (source == "complete").then_some(1_000_000);
            assert_eq!(
                check.current_usage, expected_usage,
                "protocol={protocol}, source={source}: a floor is not a current report"
            );
            assert_eq!(check.remaining, expected_usage.map(|_| 0));
            assert_eq!(usage, expected_usage, "statistics use the same best-effort reporting contract");
            assert_eq!(preview.current_usage, expected_usage);
            assert_eq!(preview.remaining, expected_usage.map(|_| 0));
            assert_eq!(preview.allowed, source != "complete", "unknown preview is advisory, not a reservation");
            assert_eq!(
                recorder.counter_value(METRIC_QUOTA_USAGE_REPORT_UNAVAILABLE_TOTAL, &[]) - unavailable_before,
                if source == "complete" { 0 } else { 3 },
                "each unknown check/statistics/preview report is counted"
            );
            assert_eq!(crate::data_usage::reload_unknown_bucket_usage_calls_for_test(&bucket), 0);
            assert_eq!(persisted_quota(&store, &bucket).await.reservation_protocol, Some(protocol));
            if let Some((path, original)) = snapshot {
                assert_eq!(
                    crate::config::com::read_config(store.clone(), &path)
                        .await
                        .expect("retained scanner evidence"),
                    original
                );
            }
            crate::data_usage::prepare_bucket_usage_for_namespace_change(&bucket, None)
                .await
                .expect("fixture cache cleanup");
            crate::data_usage::invalidate_data_usage_snapshot_cache().await;
            stop_reporting_fixture(&store).await;
            for dir in _dirs {
                let path = dir.path().to_path_buf();
                dir.close().expect("remove durable quota reporting fixture");
                assert!(!path.exists());
            }
        }
    }
}

#[tokio::test]
#[serial]
async fn snapshot_quota_admission_retains_degraded_floors_until_migration() {
    assert_snapshot_quota_preserves_degraded_floors().await;
}

async fn assert_snapshot_quota_preserves_degraded_floors() {
    for source in ["missing", "legacy", "incomplete", "observed"] {
        let (_dirs, store, _) = isolated_durable_quota_store().await;
        let bucket = format!("quota-compat-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        // An unregistered checker models a snapshot-protocol reader without
        // starting the optional background migration during this assertion.
        let checker = QuotaChecker::new(Arc::new(RwLock::new(BucketMetadataSys::new(store.clone()))));
        install_reporting_snapshot(store.clone(), &bucket, source, 1000).await;
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
        let check = checker.check_quota(&bucket, QuotaOperation::PutObject, 512).await;
        if source == "missing" {
            assert!(matches!(check, Err(QuotaError::UsageUnavailable { .. })));
        } else {
            let check = check.expect("legacy admission retains its grounded compatibility fallback");
            assert_eq!(check.current_usage, Some(1000));
            assert!(check.allowed && !check.uses_durable_reservations);
            assert!(
                !checker
                    .check_quota(&bucket, QuotaOperation::PutObject, 4096)
                    .await
                    .expect("legacy quota decision")
                    .allowed
            );
        }
        assert_eq!(persisted_quota(&store, &bucket).await.reservation_protocol, None);
        crate::data_usage::prepare_bucket_usage_for_namespace_change(&bucket, None)
            .await
            .expect("fixture cache cleanup");
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
        stop_reporting_fixture(&store).await;
        for dir in _dirs {
            let path = dir.path().to_path_buf();
            dir.close().expect("remove legacy quota reporting fixture");
            assert!(!path.exists());
        }
    }
}

#[tokio::test(flavor = "current_thread")]
#[serial]
async fn quota_without_limit_keeps_the_zero_usage_io_fast_path() {
    assert_unlimited_quota_preserves_fast_path().await;
}

async fn assert_unlimited_quota_preserves_fast_path() {
    let (_dirs, store, sys) = isolated_durable_quota_store().await;
    let bucket = format!("quota-unlimited-{}", Uuid::new_v4().simple());
    create_bucket_with_quota_json(
        &store,
        &bucket,
        serde_json::to_vec(&BucketQuota::new(None)).expect("unlimited quota encoding"),
    )
    .await;
    let recorder = CapturingRecorder::default();
    let _recorder = metrics::set_default_local_recorder(&recorder);
    let check = QuotaChecker::new(sys)
        .check_quota(&bucket, QuotaOperation::PutObject, u64::MAX)
        .await
        .expect("unlimited quota fast path");
    assert!(check.allowed);
    assert_eq!(check.current_usage, None);
    assert_eq!(check.quota_limit, None);
    assert_eq!(recorder.counter_value(METRIC_QUOTA_USAGE_REPORT_UNAVAILABLE_TOTAL, &[]), 0);
    assert_eq!(crate::data_usage::reload_unknown_bucket_usage_calls_for_test(&bucket), 0);
    stop_reporting_fixture(&store).await;
    for dir in _dirs {
        let path = dir.path().to_path_buf();
        dir.close().expect("remove unlimited quota reporting fixture");
        assert!(!path.exists());
    }
}

#[tokio::test]
#[serial]
async fn quota_statistics_remain_available_without_a_complete_scanner_snapshot() {
    use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};

    for configuration in ["unconfigured", "unlimited", "snapshot"] {
        for source in ["missing", "legacy", "incomplete", "observed", "complete", "empty"] {
            let (_dirs, store, _) = isolated_durable_quota_store().await;
            let bucket = format!("quota-statistics-{}", Uuid::new_v4().simple());
            match configuration {
                "unconfigured" => store
                    .make_bucket(&bucket, &MakeBucketOptions::default())
                    .await
                    .expect("create bucket without a quota configuration"),
                "unlimited" => {
                    create_bucket_with_quota_json(
                        &store,
                        &bucket,
                        serde_json::to_vec(&BucketQuota::new(None)).expect("unlimited quota encoding"),
                    )
                    .await;
                }
                "snapshot" => create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await,
                _ => unreachable!(),
            }
            // An unregistered checker keeps legacy migration out of the
            // assertion: reporting must work before a protocol upgrade.
            let metadata_sys = BucketMetadataSys::new(store.clone());
            let (metadata, _) = metadata_sys.get_config(&bucket).await.expect("load existing bucket metadata");
            metadata_sys.set(bucket.clone(), metadata).await;
            let checker = QuotaChecker::new(Arc::new(RwLock::new(metadata_sys)));
            let (snapshot_source, size) = if source == "empty" { ("complete", 0) } else { (source, 1000) };
            install_reporting_snapshot(store.clone(), &bucket, snapshot_source, size).await;
            crate::data_usage::invalidate_data_usage_snapshot_cache().await;

            let statistics = checker.get_quota_stats(&bucket).await;
            let early_reloads = crate::data_usage::reload_unknown_bucket_usage_calls_for_test(&bucket);
            let missing_bucket = format!("missing-{}", Uuid::new_v4().simple());
            let missing_statistics = checker.get_quota_stats(&missing_bucket).await;
            crate::data_usage::prepare_bucket_usage_for_namespace_change(&bucket, None)
                .await
                .expect("fixture cache cleanup");
            crate::data_usage::invalidate_data_usage_snapshot_cache().await;
            stop_reporting_fixture(&store).await;

            let (quota, usage) = statistics.unwrap_or_else(|error| {
                panic!("configuration={configuration}, source={source}: quota statistics must remain available: {error}")
            });
            assert_eq!(quota.quota, (configuration == "snapshot").then_some(4096));
            assert_eq!(
                usage,
                (snapshot_source == "complete").then_some(size),
                "configuration={configuration}, source={source}: only known usage is numeric"
            );
            assert_eq!(early_reloads, 0, "read-only statistics must not force an early snapshot reload");
            assert!(
                matches!(missing_statistics, Err(QuotaError::ConfigNotFound { bucket }) if bucket == missing_bucket),
                "reporting must still reject a missing bucket"
            );
        }
    }
}

#[tokio::test]
#[serial]
async fn quota_statistics_exclude_local_deletes_while_snapshot_admission_retains_them() {
    let (_dirs, store, _) = isolated_durable_quota_store().await;
    let bucket = format!("quota-delete-report-{}", Uuid::new_v4().simple());
    create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(100)).await;
    // Keep the snapshot-protocol control from initiating a background migration.
    let metadata_sys = BucketMetadataSys::new(store.clone());
    let (metadata, _) = metadata_sys.get_config(&bucket).await.expect("load quota metadata");
    metadata_sys.set(bucket.clone(), metadata).await;
    let checker = QuotaChecker::new(Arc::new(RwLock::new(metadata_sys)));
    install_reporting_snapshot(store.clone(), &bucket, "complete", 60).await;
    crate::data_usage::record_bucket_object_write_memory(&bucket, None, 40).await;

    for (deleted, expected) in [(60, 40), (40, 0)] {
        crate::data_usage::record_bucket_object_delete_memory(&bucket, deleted, true).await;
        let (quota, usage) = checker.get_quota_stats(&bucket).await.expect("read quota statistics");
        assert_eq!(quota.quota, Some(100));
        assert_eq!(usage, Some(expected), "read-only quota GETs must report the surviving bytes");

        let check = checker
            .check_quota(&bucket, QuotaOperation::PutObject, 1)
            .await
            .expect("check snapshot quota");
        assert_eq!(check.current_usage, Some(100));
        assert!(!check.allowed, "reading statistics must not release held bytes for writes");
    }

    crate::data_usage::prepare_bucket_usage_for_namespace_change(&bucket, None)
        .await
        .expect("fixture cache cleanup");
    crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    stop_reporting_fixture(&store).await;
}

#[tokio::test]
async fn quota_statistics_preserve_configuration_errors() {
    let (_dirs, store, _) = isolated_durable_quota_store().await;
    let bucket = format!("quota-invalid-{}", Uuid::new_v4().simple());
    create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
    let metadata_sys = BucketMetadataSys::new(store.clone());
    let (mut metadata, _) = metadata_sys.get_config(&bucket).await.expect("load existing bucket metadata");
    Arc::make_mut(&mut metadata).quota_config_json = b"{not-json".to_vec();
    metadata_sys.set(bucket.clone(), metadata).await;
    let checker = QuotaChecker::new(Arc::new(RwLock::new(metadata_sys)));

    let statistics = checker.get_quota_stats(&bucket).await;
    stop_reporting_fixture(&store).await;

    assert!(
        matches!(statistics, Err(QuotaError::InvalidConfig { .. })),
        "unavailable reporting must not hide malformed quota configuration"
    );
}
