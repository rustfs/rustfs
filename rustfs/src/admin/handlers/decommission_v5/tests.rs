// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use proptest::prelude::*;
use rustfs_s3_types::S3ErrorCode;

fn pool(c: char) -> String {
    format!("pools/{}", c.to_string().repeat(64))
}

fn etag() -> String {
    format!("\"{}\"", "1".repeat(64))
}

fn task() -> String {
    format!("decommissions/{}", "a".repeat(64))
}

fn snapshot(state: Option<&str>) -> Inventory {
    let names = vec![pool('c'), pool('a'), pool('b')];
    let mut pools: Vec<_> = names.iter().map(|name| json!({"name": name})).collect();
    if let Some(state) = state {
        pools[1]["decommission"] = json!({
            "name":task(), "pools":[names[1]], "etag":etag(), "progress":{"state":state},
        });
    }
    Inventory {
        names,
        pools,
        generation: 1,
        etag: etag(),
        decommission_available: true,
    }
}

#[test]
fn decommission_start_resolves_the_entire_ordered_set_before_admission() {
    let mut start = Start {
        pools: vec![pool('b'), pool('c')],
        etag: etag(),
    };
    let mut current = snapshot(None);
    start.validate().unwrap();
    assert_eq!(start.sources(&current).unwrap(), [2, 0]);
    current.etag = format!("\"{}\"", "2".repeat(64));
    assert_eq!(start.sources(&current).unwrap_err().code().as_str(), "EtagMismatch");
    current.etag = etag();
    start.pools.push(pool('d'));
    assert_eq!(start.sources(&current).unwrap_err().code(), &S3ErrorCode::NoSuchResource);
    start.pools[2] = pool('a');
    assert_eq!(start.sources(&current).unwrap_err().code(), &S3ErrorCode::OperationAborted);
    start.pools[2] = pool('b');
    assert!(start.validate().is_err());
    start.pools.clear();
    assert!(start.validate().is_err());
}

#[test]
#[serial_test::serial]
fn directory_preflight_rejects_blocked_and_unverifiable_sources_without_claiming_the_request_id() {
    use crate::admin::operation::test_support::TestRequest;
    use crate::app::gating_test_env::{isolated_multi_pool_ecstore, run_large_stack_test};
    use crate::storage::authorization::tests::fixture::server_context;
    use crate::storage::storage_api::ecstore_config::com;

    run_large_stack_test("decommission-directory-preflight", || async {
        let (_dir, _paths, store) = isolated_multi_pool_ecstore().await;
        let slot = server_context(store.clone());
        let app = slot.installed_app_context().expect("installed context");
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "decommission-fixture".into(),
            secret_key: uuid::Uuid::new_v4().to_string(),
            ..Default::default()
        }));
        let req = TestRequest::new(http::Method::POST, "/rustfs/admin/v5/decommissions")
            .extension(slot)
            .build();
        let id = uuid::Uuid::new_v4().to_string();
        let request = || Request::for_owner(&req, "CreateDecommission", Some(&id), &[0], || Ok([1; 32])).unwrap();
        let coordinator = coordinate_decommission_start(&store).await.expect("preflight coordinator");
        let mut coordinator = Arc::try_unwrap(coordinator).expect("private grant");
        assert!(coordinator.release());
        let Err(error) = admit(&store, request(), Some(&[0]), Some(&coordinator)).await else {
            panic!("revoked coordinator admitted");
        };
        assert_eq!(error.code(), &S3ErrorCode::ServiceUnavailable);
        assert!(request().lookup(&store).await.expect("receipt lookup").is_none());

        // The source holding this record is occupied. A different source
        // cannot be proved independent of the unreadable binding table.
        com::save_config(store.pools[0].clone(), "s3express/state.json", b"invalid".to_vec())
            .await
            .expect("seed an unreadable directory snapshot");
        for (index, expected) in [(0, S3ErrorCode::OperationAborted), (1, S3ErrorCode::ServiceUnavailable)] {
            let id = uuid::Uuid::new_v4().to_string();
            let sources = [index];
            let request = || {
                Request::for_owner(&req, "CreateDecommission", Some(&id), &sources, || Ok([1; 32]))
                    .expect("build decommission receipt key")
            };
            for _ in 0..2 {
                let Err(error) = admit(&store, request(), Some(&sources), None).await else {
                    panic!("unsafe directory source admitted");
                };
                assert_eq!(error.code(), &expected);
                assert!(request().lookup(&store).await.expect("check request ID").is_none());
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn decommission_window_rechecks_the_installed_endpoints_before_control() {
    use crate::app::gating_test_env::{isolated_multi_pool_ecstore_with_context, run_large_stack_test};

    run_large_stack_test("decommission-target-topology", || async {
        let (_dir, _paths, store, ctx) = isolated_multi_pool_ecstore_with_context().await;
        let original = store.instance_endpoints().expect("instance topology");
        assert!(store.decommission_pool_leader(1).expect("local leader"));
        store
            .prepare_scanner_pause_backlog_retirement_for_test(1, 1024)
            .await
            .expect("seed a run");
        let current = store.admin_pool_meta_read_snapshot().await.expect("durable run").pools[1].last_update;
        let mut replacement = original.clone();
        replacement.0[0].endpoints.as_mut().swap(0, 1);
        assert!(ctx.replace_endpoints(replacement).is_some());
        assert!(
            store.decommission_pool_leader(1).is_err(),
            "a partially replaced topology is not authoritative"
        );
        let rejected = store
            .decommission_cancel_if_in_window(
                1,
                move |row| row.last_update == current,
                Some(lock_maintenance_for_decommission(store.clone(), false)),
            )
            .await;
        assert!(matches!(rejected, Err(StorageError::PreconditionFailed)));
        assert_eq!(
            store.admin_pool_meta_read_snapshot().await.expect("untouched run").pools[1].last_update,
            current
        );
        assert!(ctx.replace_endpoints(original).is_some());
        let stopped = store
            .decommission_cancel_if_in_window(
                1,
                move |row| row.last_update == current,
                Some(lock_maintenance_for_decommission(store.clone(), false)),
            )
            .await
            .expect("cancel on the original leader");
        assert!(stopped.decommission.as_ref().is_some_and(|info| info.canceled));
        store
            .clear_decommission_if_in_window(
                1,
                move |row| row.last_update == stopped.last_update,
                Some(lock_maintenance_for_decommission(store.clone(), false)),
            )
            .await
            .expect("clear exact cancellation under its lease");
        let cleared = store.admin_pool_meta_read_snapshot().await.expect("clear persisted");
        assert!(
            cleared.pools[1]
                .decommission
                .as_ref()
                .is_none_or(|info| !info.has_decommission_state())
        );
    });
}

#[test]
fn decommission_stop_and_clear_require_an_unambiguous_generation_in_the_right_state() {
    let cancel = Change::Cancel {
        name: task(),
        etag: etag(),
    };
    let clear = Change::Clear {
        name: task(),
        etag: etag(),
    };
    for state in ["QUEUED", "RUNNING", "COMPLETE", "FAILED", "CANCELLED", "UNKNOWN"] {
        let rows = snapshot(Some(state));
        assert_eq!(cancel.target(&rows).ok(), matches!(state, "QUEUED" | "RUNNING").then_some(1));
        assert_eq!(clear.target(&rows).ok(), matches!(state, "CANCELLED" | "FAILED").then_some(1));
    }
    let mut rows = snapshot(Some("RUNNING"));
    rows.pools[1]["decommission"]["etag"] = json!("changed");
    assert_eq!(cancel.target(&rows).unwrap_err().code().as_str(), "EtagMismatch");
    rows.pools[1]["decommission"]["name"] = json!("decommissions/another");
    assert_eq!(cancel.target(&rows).unwrap_err().code(), &S3ErrorCode::NoSuchResource);
    let mut rows = snapshot(Some("FAILED"));
    rows.pools[0] = rows.pools[1].clone();
    assert_eq!(clear.target(&rows).unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
}

#[test]
fn decommission_accepts_only_the_documented_request_id_location() {
    let id = uuid::Uuid::new_v4().to_string();
    let query = format!("requestId={id}");
    assert_eq!(parse_query::<CreateQuery>(Some(&query)).unwrap().request_id.as_ref(), Some(&id));
    for bad in [format!("{query}&{query}"), "by-id=true".into(), "requestId=".into()] {
        assert!(parse_query::<CreateQuery>(Some(&bad)).is_err());
    }
    assert!(serde_json::from_value::<Start>(json!({"pools":[pool('b')],"etag":etag(),"requestId":id})).is_err());
    assert!(serde_json::from_value::<Control>(json!({"etag":etag(),"requestId":id})).is_ok());
    for bad in [json!(null), json!(""), json!("wrong")] {
        assert!(serde_json::from_value::<Control>(json!({"etag":etag(),"requestId":bad})).is_err());
    }
    assert!(serde_json::from_value::<Control>(json!({"etag":etag(),"force":true})).is_err());
}

#[test]
#[serial_test::serial]
fn maintenance_window_conflict_maps_to_operation_aborted_without_masking_etag_mismatch() {
    use crate::app::gating_test_env::{isolated_multi_pool_ecstore_with_context, run_large_stack_test};
    use crate::pool_reload::POOL_MAINTENANCE_CONFIG_FILE;
    use crate::storage::storage_api::ecstore_config::com;

    assert_eq!(
        map_decommission_error(StorageError::PreconditionFailed, true).code(),
        &S3ErrorCode::OperationAborted
    );
    assert_eq!(
        map_decommission_error(StorageError::PreconditionFailed, false)
            .code()
            .as_str(),
        "EtagMismatch"
    );

    run_large_stack_test("decommission-window-conflict-mapping", || async {
        let (_dir, _paths, store, _ctx) = isolated_multi_pool_ecstore_with_context().await;
        store
            .prepare_scanner_pause_backlog_retirement_for_test(1, 1024)
            .await
            .expect("seed a run");

        // 1. Without a blocking maintenance window, a predicate/ETag mismatch keeps EtagMismatch.
        let (window_conflict, window) = decommission_window(store.clone(), false);
        let mismatch = store
            .decommission_cancel_if_in_window(1, |_| false, Some(window))
            .await
            .expect_err("mismatched predicate must fail");
        assert!(!window_conflict.load(Ordering::SeqCst));
        assert_eq!(
            map_decommission_error(mismatch, window_conflict.load(Ordering::SeqCst))
                .code()
                .as_str(),
            "EtagMismatch"
        );

        // 2. With an active non-decommission maintenance window, PreconditionFailed maps to OperationAborted.
        com::save_config(
            store.clone(),
            POOL_MAINTENANCE_CONFIG_FILE,
            br#"{"epoch":1,"active":true,"mode":"expand"}"#.to_vec(),
        )
        .await
        .expect("seed active expand maintenance window");
        let (window_conflict, window) = decommission_window(store.clone(), true);
        let blocked = window.await.expect_err("active expand window must block decommission start");
        assert!(window_conflict.load(Ordering::SeqCst));
        assert_eq!(
            map_decommission_error(blocked, window_conflict.load(Ordering::SeqCst)).code(),
            &S3ErrorCode::OperationAborted
        );
    });
}

proptest! {
    #[test]
    fn decommission_rejects_noncanonical_pool_selectors(suffix in ".{1,32}") {
        let input = Start { pools: vec![format!("{}{suffix}", pool('c'))], etag: etag() };
        prop_assert!(input.validate().is_err());
    }
}
