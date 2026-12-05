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
use crate::storage_api::scan::{BucketOperations, DeleteBucketOptions, MakeBucketOptions};
use crate::storage_api::scanner_io::{BUCKET_LIFECYCLE_CONFIG, BUCKET_REPLICATION_CONFIG, BucketInfo};

const LIFECYCLE_POLICY: &[u8] = br#"<LifecycleConfiguration><Rule><ID>expire</ID><Status>Enabled</Status><Filter><Prefix></Prefix></Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>"#;
const REPLICATION_POLICY: &[u8] = br#"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/replication-role</Role><Rule><ID>replicate</ID><Status>Enabled</Status><Prefix></Prefix><Destination><Bucket>arn:aws:s3:::destination-bucket</Bucket></Destination></Rule></ReplicationConfiguration>"#;

pub(super) fn startup_config(entries: &[(&str, &str)]) -> rustfs_config::server_config::Config {
    init_ecstore_config_for_scanner_tests();
    let mut config = rustfs_config::server_config::Config::new();
    let mut kvs = rustfs_config::server_config::KVS::new();
    for (key, value) in entries {
        kvs.insert((*key).to_owned(), (*value).to_owned());
    }
    config.0.insert(
        rustfs_config::SCANNER_SUB_SYS.to_owned(),
        HashMap::from([(rustfs_config::DEFAULT_DELIMITER.to_owned(), kvs)]),
    );
    config.set_defaults();
    config
}

#[tokio::test(start_paused = true)]
#[serial]
async fn startup_preflight_timeout_drops_read_only_inspection() {
    let runtime = ScannerRuntimeGuard::new();
    let ctx = CancellationToken::new();
    let (held, dropped) = tokio::sync::oneshot::channel::<()>();
    let inspection = async move {
        let _held = held;
        std::future::pending::<(bool, bool)>().await
    };
    let started = Instant::now();
    assert!(
        wait_for_scanner_startup(
            runtime.startup_token(),
            &ctx,
            inspection,
            false,
            scanner_maintenance_generation(),
            randomized_cycle_delay_for
        )
        .await
    );
    assert_eq!(started.elapsed(), SCANNER_STARTUP_USAGE_INSPECTION_TIMEOUT);
    assert!(dropped.await.is_err(), "timeout should drop the pending read-only inspection");
}

#[tokio::test(start_paused = true)]
#[serial]
async fn startup_cancellation_interrupts_preflight_and_long_delay() {
    let runtime = ScannerRuntimeGuard::new();
    let config = startup_config(&[("start_delay", "21600"), ("cycle", "21600")]);
    crate::runtime_config::apply_scanner_runtime_config(&config).expect("long startup configuration");
    for pending_inspection in [true, false] {
        let ctx = CancellationToken::new();
        let inspection = async move {
            if pending_inspection {
                std::future::pending::<()>().await;
            }
            (false, true)
        };
        let started = Instant::now();
        let mut gate = Box::pin(wait_for_scanner_startup(
            runtime.startup_token(),
            &ctx,
            inspection,
            false,
            scanner_maintenance_generation(),
            randomized_cycle_delay_for,
        ));
        assert!(matches!(futures::poll!(&mut gate), Poll::Pending));
        ctx.cancel();
        assert!(!gate.await);
        assert_eq!(started.elapsed(), Duration::ZERO);
    }
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[tokio::test(start_paused = true)]
#[serial]
async fn startup_shorter_config_uses_elapsed_wait_instead_of_restarting() {
    let runtime = ScannerRuntimeGuard::new();
    let config = startup_config(&[("start_delay", "21600"), ("cycle", "21600")]);
    crate::runtime_config::apply_scanner_runtime_config(&config).expect("long startup configuration");
    let ctx = CancellationToken::new();
    let mut gate = Box::pin(wait_for_scanner_startup(
        runtime.startup_token(),
        &ctx,
        std::future::ready((false, true)),
        false,
        scanner_maintenance_generation(),
        randomized_cycle_delay_for,
    ));
    assert!(matches!(futures::poll!(&mut gate), Poll::Pending));
    advance(Duration::from_secs(30)).await;
    let config = startup_config(&[("start_delay", "1"), ("cycle", "21600")]);
    crate::runtime_config::apply_scanner_runtime_config(&config).expect("short startup configuration");
    assert!(matches!(futures::poll!(&mut gate), Poll::Ready(true)));
    assert_eq!(scanner_cycle_interval(), Duration::from_secs(21600));
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[tokio::test(start_paused = true)]
#[serial]
async fn startup_unrelated_config_keeps_original_deadline() {
    let runtime = ScannerRuntimeGuard::new();
    let config = startup_config(&[("start_delay", "120"), ("cycle", "21600")]);
    crate::runtime_config::apply_scanner_runtime_config(&config).expect("startup configuration");
    let ctx = CancellationToken::new();
    let started = Instant::now();
    let mut gate = Box::pin(wait_for_scanner_startup(
        runtime.startup_token(),
        &ctx,
        std::future::ready((false, true)),
        false,
        scanner_maintenance_generation(),
        randomized_cycle_delay_for,
    ));
    assert!(matches!(futures::poll!(&mut gate), Poll::Pending));
    advance(Duration::from_secs(60)).await;
    let config = startup_config(&[("start_delay", "120"), ("cycle", "21600"), ("alert_excess_versions", "101")]);
    crate::runtime_config::apply_scanner_runtime_config(&config).expect("unrelated configuration update");
    assert!(matches!(futures::poll!(&mut gate), Poll::Pending));
    advance(Duration::from_secs(72)).await;
    assert!(gate.await);
    assert_eq!(started.elapsed(), Duration::from_secs(132));
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[tokio::test(start_paused = true)]
#[serial]
async fn runtime_wait_observes_changes_before_and_after_registration() {
    for poll_first in [false, true] {
        for maintenance in [false, true] {
            let config = startup_config(&[("start_delay", "21600"), ("cycle", "21600")]);
            crate::runtime_config::apply_scanner_runtime_config(&config).expect("initial configuration");
            let ctx = CancellationToken::new();
            let started = Instant::now();
            let mut wait = Box::pin(wait_for_scanner_runtime_wake(
                &ctx,
                started + Duration::from_secs(21600),
                scanner_runtime_config_generation(),
                scanner_maintenance_generation(),
            ));
            if poll_first {
                assert!(matches!(futures::poll!(&mut wait), Poll::Pending));
            }
            let expected = if maintenance {
                crate::scanner_io::record_scanner_maintenance_change("startup-rule-change");
                ScannerCycleWakeReason::MaintenanceConfig
            } else {
                let config = startup_config(&[("start_delay", "1"), ("cycle", "21600")]);
                crate::runtime_config::apply_scanner_runtime_config(&config).expect("changed configuration");
                ScannerCycleWakeReason::RuntimeConfig
            };
            assert_eq!(wait.await, expected);
            assert_eq!(started.elapsed(), Duration::ZERO);
        }
    }
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
    crate::scanner_io::clear_dirty_usage_buckets_for_tests();
}

#[async_trait::async_trait]
impl BucketOperations for MemoryConfigStore {
    type Error = EcstoreError;

    async fn make_bucket(&self, _bucket: &str, _opts: &MakeBucketOptions) -> EcstoreResult<()> {
        Err(EcstoreError::other("memory config fixture cannot create buckets"))
    }

    async fn get_bucket_info(&self, _bucket: &str, _opts: &BucketOptions) -> EcstoreResult<BucketInfo> {
        Err(EcstoreError::other("memory config fixture has no bucket metadata"))
    }

    async fn list_bucket(&self, _opts: &BucketOptions) -> EcstoreResult<Vec<BucketInfo>> {
        self.bucket_list_calls.fetch_add(1, Ordering::Relaxed);
        Ok(Vec::new())
    }

    async fn delete_bucket(&self, _bucket: &str, _opts: &DeleteBucketOptions) -> EcstoreResult<()> {
        Err(EcstoreError::other("memory config fixture cannot delete buckets"))
    }
}

#[tokio::test]
async fn startup_only_lists_buckets_for_warm_active_replication() {
    for (cold, replication, expected_lists) in [(true, false, 0), (true, true, 0), (false, false, 0), (false, true, 1)] {
        let store = Arc::new(MemoryConfigStore::default());
        if !cold {
            let usage = complete_usage_with_bucket_count(Some(std::time::SystemTime::UNIX_EPOCH), 0);
            store.objects.lock().await.insert(
                memory_config_key(RUSTFS_META_BUCKET, DATA_USAGE_OBJ_NAME_PATH.as_str()),
                serde_json::to_vec(&usage).expect("complete startup snapshot"),
            );
        }
        assert_eq!(initial_scanner_startup_usage_state(&store, replication).await, (cold, false));
        assert_eq!(store.bucket_list_calls.load(Ordering::Relaxed), expected_lists);
    }
}

#[tokio::test]
#[serial]
async fn startup_discovers_replication_after_lifecycle_in_another_bucket() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    for bucket in ["a-lifecycle", "z-replication"] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("maintenance fixture bucket");
    }
    store
        .update_bucket_metadata_config("a-lifecycle", BUCKET_LIFECYCLE_CONFIG, LIFECYCLE_POLICY.to_vec())
        .await
        .expect("lifecycle policy");
    store
        .update_bucket_metadata_config("z-replication", BUCKET_REPLICATION_CONFIG, REPLICATION_POLICY.to_vec())
        .await
        .expect("replication policy");
    let features = detect_scanner_maintenance_features(&store).await;
    assert!(features.lifecycle);
    assert!(features.replication, "an earlier lifecycle bucket must not hide later replication rules");
    assert!(!features.inspection_failed);
    let state = initial_scanner_startup_usage_state(&store, features.replication).await;
    assert!(state.1, "warm replication startup should observe existing buckets");
    assert_eq!(
        scanner_startup_delay_policy(
            &ScannerRuntimeConfig {
                start_delay: Some(Duration::from_secs(21600)),
                ..Default::default()
            },
            state.0,
            state.1,
            features.replication,
        ),
        None
    );
}

#[tokio::test]
#[serial]
async fn startup_replication_discovery_does_not_inspect_irrelevant_lifecycle_tail() {
    let (_dir, store) = setup_scanner_cycle_store().await;
    for bucket in ["a-replication", "z-lifecycle"] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("maintenance fixture bucket");
    }
    store
        .update_bucket_metadata_config("a-replication", BUCKET_REPLICATION_CONFIG, REPLICATION_POLICY.to_vec())
        .await
        .expect("replication policy");
    store
        .update_bucket_metadata_config("z-lifecycle", BUCKET_LIFECYCLE_CONFIG, LIFECYCLE_POLICY.to_vec())
        .await
        .expect("lifecycle policy");
    let features = detect_scanner_maintenance_features(&store).await;
    assert!(features.replication);
    assert!(
        !features.lifecycle,
        "replication already resolves scheduling; the later lifecycle bucket should remain uninspected"
    );
    assert!(!features.inspection_failed);
}

#[tokio::test]
#[serial]
async fn startup_reads_maintenance_policies_from_the_store_being_scanned() {
    let (_first_dir, first) = setup_scanner_cycle_store().await;
    let (_second_dir, second) = setup_scanner_cycle_store().await;
    let bucket = "scanner-owned-policy";
    for store in [&first, &second] {
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("fixture bucket");
    }
    first
        .update_bucket_metadata_config(bucket, BUCKET_LIFECYCLE_CONFIG, LIFECYCLE_POLICY.to_vec())
        .await
        .expect("first store lifecycle");
    second
        .update_bucket_metadata_config(bucket, BUCKET_REPLICATION_CONFIG, REPLICATION_POLICY.to_vec())
        .await
        .expect("second store replication");

    let first_features = detect_scanner_maintenance_features(&first).await;
    let second_features = detect_scanner_maintenance_features(&second).await;
    assert_eq!(
        (first_features.lifecycle, first_features.replication, first_features.inspection_failed),
        (true, false, false)
    );
    assert_eq!(
        (second_features.lifecycle, second_features.replication, second_features.inspection_failed),
        (false, true, false)
    );
}

#[tokio::test(start_paused = true)]
#[serial]
async fn startup_equivalent_policies_preserve_the_sampled_deadline() {
    let runtime = ScannerRuntimeGuard::new();
    for explicit in [true, false] {
        let mut initial = vec![("cycle", "21600")];
        let mut updated = vec![("cycle", "43200")];
        if explicit {
            initial.push(("start_delay", "120"));
            updated.push(("start_delay", "120"));
        }
        crate::runtime_config::apply_scanner_runtime_config(&startup_config(&initial)).expect("initial timing config");
        let ctx = CancellationToken::new();
        let samples = std::cell::Cell::new(0);
        let mut gate = Box::pin(wait_for_scanner_startup(
            runtime.startup_token(),
            &ctx,
            std::future::ready((false, true)),
            false,
            scanner_maintenance_generation(),
            |base| {
                let count = samples.get() + 1;
                samples.set(count);
                if count == 1 { base.mul_f64(0.9) } else { base.mul_f64(1.1) }
            },
        ));
        assert!(matches!(futures::poll!(&mut gate), Poll::Pending));
        assert_eq!(samples.get(), 1);
        advance(Duration::from_secs(10)).await;
        crate::runtime_config::apply_scanner_runtime_config(&startup_config(&updated)).expect("cycle-only update");
        assert!(matches!(futures::poll!(&mut gate), Poll::Pending));
        assert_eq!(samples.get(), 1, "equivalent startup policy must retain its jitter sample");
        advance(Duration::from_secs(if explicit { 98 } else { 44 })).await;
        assert!(
            matches!(futures::poll!(&mut gate), Poll::Ready(true)),
            "original sampled deadline must remain effective"
        );
    }
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[tokio::test]
#[serial]
async fn scanner_leader_rebinds_immediately_on_topology_hot_reload() {
    temp_env::async_with_vars([(ENV_SCANNER_CYCLE, Some("3600")), (ENV_SCANNER_START_DELAY_SECS, Some("0"))], async {
        crate::runtime_config::refresh_scanner_runtime_config_for_tests();
        crate::scanner_io::clear_dirty_usage_buckets_for_tests();

        let (_first_dir, first) = setup_scanner_cycle_store().await;
        let (_second_dir, second) = setup_scanner_cycle_store().await;
        first
            .make_bucket("gen0-bucket", &MakeBucketOptions::default())
            .await
            .expect("gen0 bucket");
        second
            .make_bucket("gen1-bucket", &MakeBucketOptions::default())
            .await
            .expect("gen1 bucket");

        let active = Arc::new(std::sync::RwLock::new((first.clone(), 0_u64)));
        let provider_active = Arc::clone(&active);
        let ctx = CancellationToken::new();
        let handle = init_data_scanner_task_with_store_provider(
            ctx.clone(),
            move || provider_active.read().expect("active scanner store lock").clone(),
            ScannerRuntimeGuard::new(),
        )
        .await;

        // Wait until the scanner leader runs its initial cycle on Gen-0 and enters the 3600s wait
        // while holding `leader.lock` on `first`.
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Ok((Some(_), _)) =
                    read_config_with_revision(first.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str()).await
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("scanner must complete initial cycle on Gen-0 store");

        // Confirm `second` has not been scanned yet.
        assert!(
            read_config_with_revision(second.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str())
                .await
                .expect("read second cycle state")
                .0
                .is_none(),
            "Gen-1 store should not be scanned before topology reload"
        );

        // Simulate live topology hot-reload: switch the provider to Gen-1 and advance Gen-0's
        // topology generation watch channel.
        second.sync_topology_generation_at_least(1);
        *active.write().expect("active scanner store write lock") = (second.clone(), 1);
        first.sync_topology_generation_at_least(1);

        // The leader scanner must immediately exit the 3600s sleep on Gen-0, drop `leader.lock`
        // on `first`, and run a cycle on `second` within seconds (not 3600s).
        tokio::time::timeout(Duration::from_secs(15), async {
            loop {
                if let Ok((Some(_), _)) =
                    read_config_with_revision(second.clone(), DATA_USAGE_BLOOM_NAME_PATH.as_str()).await
                {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        })
        .await
        .expect("scanner must rebind immediately to Gen-1 store on topology reload");

        // Verify `first`'s leader lock was released cleanly upon exiting the retired Gen-0 iteration.
        let gen0_lock = first
            .new_ns_lock(RUSTFS_META_BUCKET, "leader.lock")
            .await
            .expect("gen0 leader lock handle");
        let _gen0_guard = gen0_lock
            .get_write_lock_quiet(Duration::from_millis(500))
            .await
            .expect("retired Gen-0 leader.lock must be released after topology reload");

        ctx.cancel();
        let _ = tokio::time::timeout(Duration::from_secs(5), handle).await;
    })
    .await;
    crate::runtime_config::refresh_scanner_runtime_config_for_tests();
}

#[tokio::test]
#[serial]
async fn runtime_wake_returns_immediately_when_topology_generation_advances() {
    let (tx, rx) = tokio::sync::watch::channel(0_u64);
    let ctx = CancellationToken::new();
    let runtime_generation = scanner_runtime_config_generation();
    let maintenance_generation = scanner_maintenance_generation();
    let wait = tokio::spawn(async move {
        wait_for_scanner_runtime_wake_with_topology(
            &ctx,
            Instant::now() + Duration::from_secs(3600),
            runtime_generation,
            maintenance_generation,
            Some((0, rx)),
        )
        .await
    });

    tokio::time::sleep(Duration::from_millis(20)).await;
    tx.send(1).expect("advance topology watch");

    let reason = tokio::time::timeout(Duration::from_secs(2), wait)
        .await
        .expect("runtime wake must not sleep for 3600s after topology reload")
        .expect("wait task");
    assert_eq!(reason, ScannerCycleWakeReason::Timer);
}
