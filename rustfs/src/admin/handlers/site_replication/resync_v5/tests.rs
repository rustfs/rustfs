// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::site_replication::{
    cancel_site_bucket_resync, refresh_site_resync_status,
    tests::{admitted_site_resync_run, saved_site_resync_run, site_resync_env, with_locked_site_resync_state},
};
use crate::admin::storage_api::bucket::{metadata_sys::acquire_bucket_metadata_transaction_lock, replication::ResyncStatusType};
use crate::site_replication::{PendingRotation, save_site_replication_state};
use crate::storage::storage_api::ecstore_bucket::metadata_sys::{
    init_bucket_metadata_sys,
    test_support::{isolated_store_over_temp_disks, open_store_over_temp_disks},
};
use proptest::prelude::*;
use rustfs_madmin::ResyncBucketStatus;
use serde_json::json;

fn fixture() -> SRResyncOpStatus {
    let mut status = SRResyncOpStatus {
        op_type: SITE_REPL_RESYNC_START.to_owned(),
        resync_id: Uuid::new_v4().to_string(),
        generation: 17,
        buckets: vec![ResyncBucketStatus {
            bucket: "first-bucket".to_owned(),
            target_arn: "private-target".to_owned(),
            status: "running".to_owned(),
            generation: 17,
            err_detail: "private-error".to_owned(),
            ..Default::default()
        }],
        ..Default::default()
    };
    summarize_site_resync_status(&mut status, OffsetDateTime::UNIX_EPOCH);
    status
}

/// The state of a site without peers is only kept while something else is pending.
async fn save_site_state_without_peers() {
    save_site_replication_state(&SiteReplicationState {
        pending_rotation: Some(PendingRotation {
            id: "rotation".to_owned(),
            access_key: "svc-account".to_owned(),
            ..Default::default()
        }),
        ..Default::default()
    })
    .await
    .expect("seed the site state");
}

/// Saves `status` as the site resync from `local` to the site `remote`.
async fn save_site_state(local: &str, status: &SRResyncOpStatus) -> SiteReplicationState {
    let mut state = SiteReplicationState::default();
    for (id, endpoint) in [
        (local, "http://local.example.test:9000"),
        ("remote", "http://remote.example.test:9000"),
    ] {
        state.peers.insert(
            id.to_owned(),
            PeerInfo {
                deployment_id: id.to_owned(),
                endpoint: endpoint.to_owned(),
                ..Default::default()
            },
        );
    }
    state.resync_status.insert("remote".to_owned(), status.clone());
    save_site_replication_state(&state).await.expect("seed the site state");
    load_site_replication_state().await.expect("read the site state")
}

/// Drives `plan` like a request that holds the lock of its attempt.
async fn drive(store: Arc<ECStore>, mut plan: Plan) -> Plan {
    with_config_object_write_lock(store, "site-resync-v5-test.lock".to_owned(), move |guard| {
        Box::pin(async move { plan.drive(&guard).await.map(|()| plan) })
    })
    .await
    .expect("lock the attempt")
    .expect("drive the plan")
}

fn bucket_states(status: &SRResyncOpStatus) -> Vec<(&str, &str)> {
    status
        .buckets
        .iter()
        .map(|bucket| (bucket.bucket.as_str(), bucket.status.as_str()))
        .collect()
}

#[test]
fn exact_site_and_bucket_selection_is_unambiguous_and_canonical() {
    let parse = |value| serde_json::from_value::<Create>(value).unwrap().command();
    let full = parse(json!({"site":"replicationSites/west","buckets":["buckets/two","one"]})).unwrap();
    let short = parse(json!({"site":"west","buckets":["one","two"]})).unwrap();
    assert_eq!(digest(&full).unwrap(), digest(&short).unwrap());
    assert_ne!(digest(&full).unwrap(), digest(&parse(json!({"site":"west"})).unwrap()).unwrap());
    for value in [
        json!({"site":"replicationSites/../west"}),
        json!({"site":"replicationSites/"}),
        json!({"site":"west","buckets":[]}),
        json!({"site":"west","buckets":["one","buckets/one"]}),
        json!({"site":"west","buckets":["one","bad/segment"]}),
    ] {
        assert!(parse(value).is_err());
    }
    assert!(serde_json::from_str::<Create>(r#"{"site":"west","buckets":null}"#).is_err());
    assert!(serde_json::from_str::<Create>(r#"{"site":"west","site":"east"}"#).is_err());
    assert!(serde_json::from_str::<Cancel>(r#"{"etag":"value","requestId":null}"#).is_err());
    assert!(serde_json::from_str::<Cancel>(r#"{"etag":"value","site":"east"}"#).is_err());
    assert!(parse_query::<CreateQuery>(Some("requestId=one&requestId=two")).is_err());
    assert!(parse_query::<CreateQuery>(Some("bucket=one")).is_err());
}

#[test]
fn cancellation_checks_the_read_revision_before_mutating_and_never_targets_a_replacement() {
    let mut original = fixture();
    let deployment = Uuid::new_v4();
    let (_, response, _) = first_page(deployment, "west", &mut original).unwrap();
    let tag = response["etag"].as_str().unwrap();
    assert!(!response.to_string().contains("private-"));
    for kind in 0..5 {
        let mut changed = original.clone();
        match kind {
            0 => changed.generation += 1,
            1 => changed.resync_id = Uuid::new_v4().to_string(),
            2 => changed.buckets[0].target_arn.push('2'),
            3 => changed.state = "completed".to_owned(),
            _ => changed.buckets[0].bucket = "second-bucket".to_owned(),
        }
        let before = digest(&changed).unwrap();
        let error = prepare_cancel(deployment, "west", &mut changed, tag).unwrap_err();
        assert_eq!(error.code().as_str(), "EtagMismatch");
        assert_eq!(digest(&changed).unwrap(), before);
    }
    assert!(prepare_cancel(deployment, "east", &mut original, tag).is_err());
    assert!(prepare_cancel(Uuid::new_v4(), "west", &mut original, tag).is_err());
    original.buckets[0].replicated_bytes += 1;
    prepare_cancel(deployment, "west", &mut original, tag).unwrap();
    assert_eq!(original.op_type, SITE_REPL_RESYNC_CANCEL);
    assert_eq!(original.state, "canceling");
    assert!(prepare_cancel(deployment, "west", &mut original, tag).is_err());
    original.buckets[0].status = "completed".into();
    original.state = "completed".into();
    let (_, done, _) = first_page(deployment, "west", &mut original).unwrap();
    assert!(prepare_cancel(deployment, "west", &mut original, done["etag"].as_str().unwrap()).is_err());
}

#[test]
fn publication_is_bound_to_the_selected_peer_and_previous_run() {
    let mut state = SiteReplicationState::default();
    for id in ["local", "remote"] {
        state.peers.insert(
            id.into(),
            PeerInfo {
                deployment_id: id.into(),
                ..Default::default()
            },
        );
    }
    assert!(snapshot(&state, "local", "local").is_err());
    assert!(snapshot(&state, "local", "other").is_err());
    let initial = snapshot(&state, "local", "remote").unwrap();
    state.resync_status.insert("remote".to_owned(), fixture());
    let active = snapshot(&state, "local", "remote").unwrap();
    assert_ne!(active, initial);
    state.resync_status.get_mut("remote").unwrap().generation += 1;
    assert_ne!(snapshot(&state, "local", "remote").unwrap(), active);
    state.peers.get_mut("remote").unwrap().deployment_id = "different".to_owned();
    assert!(snapshot(&state, "local", "remote").is_err());
}

#[tokio::test]
async fn request_admission_survives_reopen_and_never_overwrites_another_claim() {
    let (dirs, store) = isolated_store_over_temp_disks().await;
    init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let plan = Plan {
        peer: "west".into(),
        previous: [0; 32],
        status: fixture(),
    };
    let id = Some(Uuid::new_v4());
    let command = Command::Create {
        peer: "west".into(),
        buckets: None,
    };
    let key = Key::new(store.id, [1; 32], id, &command);
    let a = Record::new(key, digest(&command).unwrap(), &plan).unwrap();
    let b = Record::new(key, [3; 32], &plan).unwrap();
    let (first, second) = tokio::join!(a.admit(&store), b.admit(&store));
    assert_ne!(first.is_ok(), second.is_ok());
    let winner = if first.is_ok() { a } else { b };
    let reopened = open_store_over_temp_disks(&dirs).await;
    init_bucket_metadata_sys(reopened.clone(), Vec::new()).await;
    assert!(key.read(&reopened).await.unwrap() == Some(winner));
    assert!(
        Key::new(reopened.id, [2; 32], id, &command)
            .read(&reopened)
            .await
            .unwrap()
            .is_none()
    );
    let cancel = Command::Cancel {
        run: plan.status.resync_id,
        etag: "tag".to_owned(),
    };
    assert!(
        Key::new(reopened.id, [1; 32], id, &cancel)
            .read(&reopened)
            .await
            .unwrap()
            .is_none()
    );
}

/// A bucket can be locked at the moment of the create, or still belong to another run. Nothing in this API starts it later,
/// so it has to fail: a run that stays open never reaches a final state, and no other one can be created.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn a_bucket_that_cannot_be_started_at_the_create_does_not_keep_the_run_open() {
    let scenario = Box::pin(async {
        let env = site_resync_env("site_resync_v5_not_started").await;
        save_site_state_without_peers().await;
        let bucket = "locked-at-the-create";
        let arn = admitted_site_resync_run(&env, bucket, "previous").await;
        let previous = cancel_site_bucket_resync(bucket, &arn, "previous").await;
        assert_eq!(previous.status, "canceled", "{}", previous.err_detail);
        let taken = "taken-by-another-run";
        let taken_arn = admitted_site_resync_run(&env, taken, "another").await;

        let mut plan = Plan {
            peer: "remote".to_owned(),
            previous: [0; 32],
            status: fixture(),
        };
        plan.status.buckets[0].bucket = bucket.to_owned();
        plan.status.buckets[0].target_arn = arn;
        plan.status.buckets[0].status = "pending".to_owned();
        let mut second = plan.status.buckets[0].clone();
        second.bucket = taken.to_owned();
        second.target_arn = taken_arn.clone();
        plan.status.buckets.push(second);
        let locked = acquire_bucket_metadata_transaction_lock(bucket)
            .await
            .expect("lock the bucket metadata");
        let plan = drive(env.ecstore.clone(), plan).await;
        drop(locked);

        for bucket in &plan.status.buckets {
            assert_eq!(bucket.status, "failed", "{}", bucket.bucket);
            assert!(!bucket.err_detail.is_empty(), "{}", bucket.bucket);
        }
        let detail = &plan.status.buckets[1].err_detail;
        assert!(detail.contains("different active resync operation"), "{detail}");
        let other = saved_site_resync_run(taken, &taken_arn).await;
        assert_eq!(other.resync_id, "another");
        assert_eq!(other.resync_status, ResyncStatusType::ResyncPending);
        assert_eq!(plan.status.state, "failed");
        let recorded = load_site_replication_state().await.expect("read the site state");
        assert_eq!(recorded.resync_status["remote"].state, "failed");
    });
    temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))], scenario).await;
}

/// The metadata of a bucket can be locked at the moment of the cancel. Nothing in this API comes back to it, so the run has
/// to end in the saved state, where the node that works on it looks. Only if that is locked as well can the bucket wait for
/// another cancel.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn a_cancel_ends_the_saved_run_of_a_bucket_whose_metadata_is_locked() {
    let scenario = Box::pin(async {
        let env = site_resync_env("site_resync_v5_cancel_locked").await;
        save_site_state_without_peers().await;
        let mut plan = Plan {
            peer: "remote".to_owned(),
            previous: [0; 32],
            status: fixture(),
        };
        plan.status.op_type = SITE_REPL_RESYNC_CANCEL.to_owned();
        let run = plan.status.resync_id.clone();
        let recorded = plan.status.buckets.remove(0);
        for (bucket, saved) in [
            ("admitted-run", run.as_str()),
            ("never-admitted-run", "previous"),
            ("replaced-run", "another"),
            ("locked-saved-run", run.as_str()),
        ] {
            let target_arn = admitted_site_resync_run(&env, bucket, saved).await;
            plan.status.buckets.push(ResyncBucketStatus {
                bucket: bucket.to_owned(),
                target_arn,
                ..recorded.clone()
            });
        }
        let arns: Vec<_> = plan.status.buckets.iter().map(|bucket| bucket.target_arn.clone()).collect();
        let previous = cancel_site_bucket_resync("never-admitted-run", &arns[1], "previous").await;
        assert_eq!(previous.status, "canceled", "{}", previous.err_detail);

        let mut locks = Vec::new();
        for bucket in ["admitted-run", "never-admitted-run", "replaced-run"] {
            let lock = acquire_bucket_metadata_transaction_lock(bucket)
                .await
                .expect("lock the bucket metadata");
            locks.push(lock);
        }
        let plan = with_locked_site_resync_state(&env, "locked-saved-run", drive(env.ecstore.clone(), plan)).await;
        drop(locks);
        let (ended, open) = plan.status.buckets.split_at(3);
        for bucket in ended {
            assert_eq!(bucket.status, "canceled", "{}: {}", bucket.bucket, bucket.err_detail);
            assert!(bucket.err_detail.is_empty(), "{}: {}", bucket.bucket, bucket.err_detail);
            assert!(bucket.completed_at.is_some(), "{}", bucket.bucket);
        }
        assert_eq!(open[0].status, "running");
        assert!(!open[0].err_detail.is_empty());
        assert!(open[0].completed_at.is_none());
        assert_eq!(plan.status.state, "canceling");
        for (bucket, arn, id, state) in [
            ("admitted-run", &arns[0], run.as_str(), ResyncStatusType::ResyncCanceled),
            ("replaced-run", &arns[2], "another", ResyncStatusType::ResyncPending),
            ("locked-saved-run", &arns[3], run.as_str(), ResyncStatusType::ResyncPending),
        ] {
            let saved = saved_site_resync_run(bucket, arn).await;
            assert_eq!(saved.resync_id, id, "{bucket}");
            assert_eq!(saved.resync_status, state, "{bucket}");
        }

        let plan = drive(env.ecstore.clone(), plan).await;
        assert_eq!(plan.status.buckets[3].status, "canceled", "{}", plan.status.buckets[3].err_detail);
        assert_eq!(plan.status.state, "canceled");
        let saved = saved_site_resync_run("locked-saved-run", &arns[3]).await;
        assert_eq!(saved.resync_status, ResyncStatusType::ResyncCanceled);
    });
    temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))], scenario).await;
}

/// This API records the progress of a bucket only when it starts or cancels one, so another run can take the target of a
/// bucket that the record still has open. The bucket ends with that, also if a status request of the v3 API has recorded it
/// as a conflict. Otherwise the operation would stay active for good: a cancel would be refused as out of date, and so
/// would be a new operation.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[serial_test::serial]
async fn a_later_run_ends_its_bucket_and_the_others_can_still_be_canceled() {
    let env = site_resync_env("site_resync_v5_superseded").await;
    let store = &env.ecstore;
    let local = current_deployment_id().expect("deployment ID");
    let read = async |run: &str| {
        let (peer, mut status) = read_site_resync_status(run).await.expect("read the run");
        let (_, page, _) = first_page(store.id, &peer, &mut status).expect("show the run");
        (status, page["etag"].as_str().expect("entity tag").to_owned())
    };
    let created = OffsetDateTime::now_utc() - time::Duration::SECOND;
    let mut status = fixture();
    let run = status.resync_id.clone();
    let recorded = status.buckets.remove(0);
    let (taken, open) = ("taken-by-a-later-run", "still-open");
    for (bucket, saved) in [(taken, "later"), (open, run.as_str())] {
        let target_arn = admitted_site_resync_run(&env, bucket, saved).await;
        status.buckets.push(ResyncBucketStatus {
            bucket: bucket.to_owned(),
            target_arn,
            ..recorded.clone()
        });
    }

    // A run that is at work and may be the older one does not show what became of the bucket.
    status.created_at = Some(OffsetDateTime::now_utc() + time::Duration::HOUR);
    let state = save_site_state(&local, &status).await;
    let (shown, tag) = read(&run).await;
    assert_eq!(bucket_states(&shown), [(open, "pending"), (taken, "running")]);
    let Err(error) = cancel(store, &state, &local, &run, &tag).await else {
        panic!("the other run may be the older one");
    };
    assert_eq!(error.code().as_str(), "EtagMismatch");

    status.created_at = Some(created);
    let state = save_site_state(&local, &status).await;
    let (shown, tag) = read(&run).await;
    assert_eq!(bucket_states(&shown), [(open, "pending"), (taken, "failed")]);
    cancel(store, &state, &local, &run, &tag)
        .await
        .expect("cancel with the tag of the read");

    status = refresh_site_resync_status(status, &PeerInfo::default()).await;
    assert_eq!(bucket_states(&status), [(taken, "conflict"), (open, "pending")]);
    let state = save_site_state(&local, &status).await;
    let (shown, tag) = read(&run).await;
    assert_eq!(bucket_states(&shown), [(open, "pending"), (taken, "failed")]);
    let plan = cancel(store, &state, &local, &run, &tag)
        .await
        .expect("cancel with the tag of the read after the conflict");
    let plan = drive(store.clone(), plan).await;
    assert_eq!(bucket_states(&plan.status), [(open, "canceled"), (taken, "failed")]);
    assert_eq!(plan.status.state, "failed");
    let later = saved_site_resync_run(taken, &status.buckets[0].target_arn).await;
    assert_eq!(later.resync_id, "later");
    assert_eq!(later.resync_status, ResyncStatusType::ResyncPending);

    // No cancel is needed if nothing else is open.
    status.buckets.truncate(1);
    let state = save_site_state(&local, &status).await;
    let (shown, _) = read(&run).await;
    assert_eq!(shown.state, "failed");
    let next = create(store, &state, &local, "remote".to_owned(), Some(vec![taken.to_owned()]))
        .await
        .expect("create the next run");
    assert_eq!(next.status.generation, status.generation + 1);
}

proptest! {
    #[test]
    fn selected_buckets_have_a_unique_stable_identity(raw in ".{0,82}") {
        if let Ok(Command::Create{buckets:Some(names),..})=(Create{site:"west".into(),buckets:Some(vec![raw])}).command() {
            prop_assert_eq!(names.len(),1);
            prop_assert!(check_valid_bucket_name_strict(&names[0]).is_ok());
            prop_assert!(!names[0].contains('/'));
        }
    }
}
