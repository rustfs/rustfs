// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;

#[tokio::test]
async fn stale_cached_replication_and_object_lock_are_cleared() {
    let (scanner, root) = build_test_scanner().await;
    let _cleanup = TestGuard {
        temp_dir: Some(root.clone()),
    };
    write_checkpoint_object(&root, "object", &[(None, 12)]).await;
    let mut cache = bound_checkpoint().0;
    cache.info.replication = Some(Arc::new(
        serde_json::from_value(serde_json::json!({
            "config": {
                "role": "",
                "rules": [{
                    "destination": { "bucket": "arn:test" },
                    "id": "stale",
                    "prefix": "",
                    "priority": 1,
                    "status": "Enabled"
                }]
            },
            "remotes": crate::storage_api::EcstoreBucketTargets::default(),
        }))
        .expect("active replication fixture"),
    ));
    cache.info.object_lock = Some(Arc::new(rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
        object_lock_enabled: Some("Enabled".to_string()),
        ..Default::default()
    }));
    let budget = ScannerCycleBudget::new_with_progress_tracking(&CancellationToken::new(), ScannerCycleBudgetConfig::default());

    let outcome = scanner
        .local_disk
        .clone()
        .nsscanner_disk(
            budget.token(),
            budget.clone(),
            vec![scanner.local_disk.clone()],
            cache,
            None,
            scan_options(HealScanMode::Normal),
        )
        .await
        .expect("scan through the real disk path");

    let ScannerDiskScanOutcome::Complete(complete) = outcome else {
        panic!("an unbounded scan must complete");
    };
    assert!(
        complete.info.replication.is_none(),
        "a persisted replication snapshot must be cleared when no active config exists"
    );
    assert!(
        complete.info.object_lock.is_none(),
        "a persisted object-lock snapshot must be cleared when object lock is disabled"
    );
}
