// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
    init_bucket_metadata_sys,
    test_support::{isolated_store_over_temp_disks, open_store_over_temp_disks},
};
use proptest::prelude::*;
use rustfs_s3_types::s3_error;
use rustfs_site_replication::{
    PendingInitialSync, SITE_REPLICATION_RETRY_QUEUE_LIMIT, SiteReplicationRetryEvent, settle_site_replication_retry_events,
};
use std::collections::BTreeMap;

fn state() -> SiteReplicationState {
    let mut state = SiteReplicationState {
        service_account_access_key: "private-account".into(),
        ..Default::default()
    };
    for (id, port) in [("local", 1001), ("east", 1002), ("west", 1003)] {
        state.peers.insert(
            id.into(),
            PeerInfo {
                deployment_id: id.into(),
                name: id.into(),
                endpoint: format!("https://{id}.example.org:{port}"),
                ca_cert_pem: "private-trust".into(),
                ..Default::default()
            },
        );
    }
    state
}
fn topology(state: &SiteReplicationState) -> Value {
    health_v5::topology(state, &BTreeMap::new()).unwrap()
}
fn edit(peers: Value) -> S3Result<Change> {
    let body: Edit = serde_json::from_value(json!({"etag":"value","changes":{"peers":peers},"reason":"correct a migrated peer"}))
        .map_err(|_| s3_error!(InvalidArgument))?;
    Ok(body.change()?.2)
}
fn flag(site: &str, value: bool) -> Value {
    json!({"name":format!("replicationSites/{site}"),"replicateIlmExpiry":value})
}

#[test]
fn local_repair_accepts_only_current_members_and_does_not_schedule_delivery() {
    let a = flag("east", true);
    let b = flag("west", false);
    let first = edit(json!([a, b])).unwrap();
    let second = edit(json!([b, a])).unwrap();
    assert_eq!(first.digest("a").unwrap(), second.digest("a").unwrap());
    assert_ne!(first.digest("a").unwrap(), first.digest("b").unwrap());
    let before = state();
    let (after, delivery) = apply(before.clone(), "local".into(), first).unwrap();
    assert!(delivery.is_none());
    assert!(after.retry_queue.is_empty());
    assert!(after.peers["east"].replicate_ilm_expiry);
    assert!(!after.peers["west"].replicate_ilm_expiry);
    assert_eq!(after.peers["east"].endpoint, before.peers["east"].endpoint);
    assert_ne!(topology(&before)["etag"], topology(&after)["etag"]);
    assert!(apply(after, "local".into(), edit(json!([a, flag("new", true)])).unwrap()).is_err());
    for invalid in [
        json!([]),
        json!([a, a]),
        json!([["replicationSites/east", true]]),
        json!([{"name":"east","replicateIlmExpiry":true}]),
        json!([flag("../east", true)]),
        json!([{"name":"replicationSites/east","replicateIlmExpiry":false,"endpoint":"https://other.example.org"}]),
    ] {
        assert!(edit(invalid).is_err());
    }
    for reason in ["".to_owned(), "  ".to_owned(), "reason\nspoof".to_owned(), "x".repeat(513)] {
        let parsed: Edit = serde_json::from_value(json!({"etag":"value","changes":{"peers":[a]},"reason":reason})).unwrap();
        assert!(parsed.change().is_err());
    }
    assert!(
        serde_json::from_str::<Global>(
            r#"{"name":"siteReplication","etag":"a","replicateIlmExpiry":false,"replicateIlmExpiry":true}"#
        )
        .is_err()
    );
    assert!(parse_query::<UpdateQuery>(Some("updateMask=replicateIlmExpiry&updateMask=replicateIlmExpiry")).is_err());
}

/// The final records of an add are the complete snapshot, like the replay of a pending peer edit.
#[test]
fn local_repair_waits_until_every_site_has_the_final_records_of_an_add() {
    let mut added = state();
    added.pending_initial_sync = Some(PendingInitialSync {
        started_at: OffsetDateTime::UNIX_EPOCH,
        ran_add: true,
        attempts: 0,
        owed_final_records: ["east".to_owned()].into(),
        added_at: Some(OffsetDateTime::UNIX_EPOCH),
    });
    let repair = || edit(json!([flag("west", true)])).unwrap();
    assert!(apply(added.clone(), "local".into(), repair()).is_err());
    added.pending_initial_sync.as_mut().unwrap().owed_final_records.clear();
    assert!(apply(added, "local".into(), repair()).is_ok());
}

#[test]
fn global_change_queues_each_remote_at_the_committed_generation_and_fences_late_receipts() {
    let initial = state();
    let (first, delivery) = apply(initial.clone(), "local".into(), Change::Global(true)).unwrap();
    assert!(first.peers.values().all(|peer| peer.replicate_ilm_expiry));
    assert_eq!(delivery.unwrap().generation, first.edit_generation);
    assert_eq!(first.retry_queue.len(), 2);
    for entry in &first.retry_queue {
        assert_eq!(entry.edit_generation, Some(first.edit_generation));
        assert_ne!(entry.peer_deployment_id, "local");
        assert_eq!(entry.path, SITE_REPLICATION_PEER_EDIT_PATH);
        assert_eq!(entry.retry_count, 0);
    }
    assert!(apply(first.clone(), "local".into(), edit(json!([flag("east", false)])).unwrap()).is_err());
    let (mut second, _) = apply(first.clone(), "local".into(), Change::Global(false)).unwrap();
    assert_eq!(second.retry_queue.len(), 2);
    assert!(second.edit_generation > first.edit_generation);
    assert_ne!(topology(&initial)["etag"], topology(&second)["etag"]);
    let target = &first.peers["east"];
    assert_eq!(
        settle_site_replication_retry_events(
            &mut second.retry_queue,
            target,
            SITE_REPLICATION_PEER_EDIT_PATH,
            Some(first.edit_generation)
        ),
        0
    );
    assert_eq!(
        settle_site_replication_retry_events(
            &mut second.retry_queue,
            target,
            SITE_REPLICATION_PEER_EDIT_PATH,
            Some(second.edit_generation)
        ),
        1
    );
    let mut saturated = initial;
    saturated.retry_queue = vec![
        SiteReplicationRetryEvent {
            path: SITE_REPLICATION_PEER_EDIT_PATH.into(),
            peer_deployment_id: "unrelated".into(),
            ..Default::default()
        };
        SITE_REPLICATION_RETRY_QUEUE_LIMIT
    ];
    assert!(apply(saturated, "local".into(), Change::Global(true)).is_err());
}

#[test]
fn missing_info_permission_clips_old_topology_on_writes_and_replays() {
    let view = topology(&state());
    assert!(!view.to_string().contains("private-"));
    for method in [Method::Update, Method::Edit] {
        let minimal = project(view.clone(), method, false);
        assert_eq!(minimal["sites"], json!([]));
        assert_eq!(minimal["sitesStatus"]["state"], "PERMISSION_DENIED");
        assert_eq!(minimal["etag"], view["etag"]);
        assert!(!minimal.to_string().contains("example.org"));
        if method == Method::Edit {
            assert!(minimal.get("replicateIlmExpiry").is_none());
        }
        assert_eq!(project(view.clone(), method, true), view);
    }
}

#[tokio::test]
async fn site_edit_receipts_persist_delivery_state_and_reject_other_inputs_after_restart() {
    let (dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let id = Some(Uuid::new_v4());
    let key = Key::new(store.id, [5; 32], id, Method::Update);
    let record = Record::new(key, [1; 32], topology(&state()));
    let tag = record.admit(&store).await.unwrap();
    assert!(record.admit(&store).await.is_err());
    let pending = record.finish(&store, tag, Some(false)).await.unwrap();
    assert_eq!(pending["propagationStatus"]["reason"], "PEER_EDIT_PENDING");
    let reopened = open_store_over_temp_disks(&dirs).await;
    init_bucket_metadata_sys(reopened.clone(), Vec::new()).await;
    let saved = key.read(&reopened).await.unwrap().unwrap();
    assert_eq!(saved.replay([1; 32]).await.unwrap(), pending);
    let other = key.read(&reopened).await.unwrap().unwrap().replay([2; 32]).await.unwrap_err();
    assert_eq!(other.code().as_str(), "RequestIdReused");
    assert!(
        Key::new(store.id, [1; 32], id, Method::Update)
            .read(&reopened)
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        Key::new(store.id, [5; 32], id, Method::Edit)
            .read(&reopened)
            .await
            .unwrap()
            .is_none()
    );
}

proptest! {
    #[test]
    fn repair_selector_never_turns_a_path_into_a_different_member(input in ".{0,280}"){
        if let Ok(Change::Local{peers,..})=edit(json!([flag(&input,true)])){
            prop_assert_eq!(&peers[0].0.name,&input);
            prop_assert!(!input.contains('/'));
            prop_assert!(input.len()<=255);
        }
    }
}
