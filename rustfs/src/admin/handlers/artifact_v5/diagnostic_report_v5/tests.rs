// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::{
    isolated_store_over_temp_disks, open_store_over_temp_disks,
};
use proptest::prelude::*;

fn binding(body: Value, deployment: Uuid, owner: &str) -> Option<Binding> {
    Binding::new(
        serde_json::from_value(body).ok()?,
        deployment,
        (format!("nodes/{}", owner.repeat(64)), format!("\"{}\"", owner.repeat(64))),
    )
    .ok()
}

#[test]
fn diagnostic_sections_duration_and_query_reject_ambiguous_requests() {
    let id = Uuid::new_v4();
    let valid = |body| binding(body, id, "a").is_some();
    assert!(valid(json!({"sections":["STORAGE"]})));
    assert!(valid(json!({"sections":["MEMORY","STORAGE"],"duration":"5.000000000s"})));
    for bad in [
        json!({}),
        json!({"sections":[]}),
        json!({"sections":["MEMORY","MEMORY"]}),
        json!({"sections":["NODE"]}),
        json!({"sections":[{"STORAGE":null}]}),
        json!({"sections":["STORAGE"],"node":"other"}),
        json!({"sections":["STORAGE"],"duration":null}),
        json!({"sections":["STORAGE"],"duration":1}),
    ] {
        assert!(!valid(bad))
    }
    for bad in [
        "0s",
        "5.000000001s",
        "1.0000000000s",
        "-1s",
        "1.s",
        ".1s",
        "00.1s",
        "1S",
        "999999999999999999999s",
    ] {
        assert!(!valid(json!({"sections":["STORAGE"],"duration":bad})));
    }
    assert!(serde_json::from_str::<Input>(r#"{"sections":["STORAGE"],"sections":["MEMORY"]}"#).is_err());
    assert!(parse_query::<CreateQuery>(Some("requestId=x&requestId=y")).is_err());
    assert!(parse_query::<CreateQuery>(Some("node=other")).is_err());
}

#[test]
fn report_identity_is_scoped_to_the_cluster_and_caller() {
    let deployment = Uuid::new_v4();
    let request = Uuid::new_v4();
    let owner = "a".repeat(64);
    let id = operation_id(deployment, &owner, request);
    assert_eq!(Some(id), canonical_id(&id.to_string()));
    assert_eq!(id, operation_id(deployment, &owner, request));
    assert_ne!(id, operation_id(deployment, &"b".repeat(64), request));
    assert_ne!(id, operation_id(Uuid::new_v4(), &owner, request));
    assert_ne!(id, operation_id(deployment, &owner, Uuid::new_v4()));
}

#[test]
fn diagnostic_retries_bind_canonical_inputs_and_preserve_the_first_node() {
    let deployment = Uuid::new_v4();
    let id = Uuid::new_v4();
    let input = json!({"sections":["MEMORY","STORAGE"],"duration":"2.500s"});
    let artifact = Artifact {
        source: Source::DiagnosticReport {
            report: binding(input.clone(), deployment, "a").unwrap(),
        },
        size: 45,
        sha256: "a".repeat(64),
        created: OffsetDateTime::now_utc(),
        retired: false,
    };
    let same = Source::DiagnosticReport {
        report: binding(json!({"sections":["STORAGE","MEMORY"],"duration":"2.5s"}), deployment, "b").unwrap(),
    };
    assert!(reissue(&artifact, id, &same).is_ok());
    for other in [
        binding(input, Uuid::new_v4(), "b"),
        binding(json!({"sections":["MEMORY"],"duration":"2.5s"}), deployment, "a"),
        binding(json!({"sections":["MEMORY","STORAGE"]}), deployment, "a"),
    ] {
        let different = Source::DiagnosticReport { report: other.unwrap() };
        assert_eq!(reissue(&artifact, id, &different).unwrap_err().status_code(), Some(StatusCode::CONFLICT));
    }
    let data = serde_json::to_string(&artifact).unwrap();
    assert!(Artifact::from_metadata(&data, KIND).is_ok());
    for other in [
        Purpose::Iam,
        Purpose::RecoveryRecord,
        Purpose::ReplicationDiff,
        Purpose::BucketMetadata,
    ] {
        assert!(Artifact::from_metadata(&data, other).is_err());
    }
    let op = artifact.operation_value(id).unwrap();
    assert_eq!(op["metadata"]["target"], "diagnosticReports");
    assert_eq!(op["metadata"]["cancelable"], false);
    assert_eq!(op["response"]["mediaType"], "application/json");
    assert!(Purpose::parse_operation(&format!("create-diagnostic-report-{id}")).unwrap() == Some((KIND, id)));
    assert!(Purpose::parse_artifact(&format!("diagnostic-report-{id}")) == Some((KIND, id)));
    assert!(!op.to_string().contains("nodes/"));
}

#[tokio::test]
async fn diagnostic_cleanup_after_reopen_erases_only_expired_bytes_and_prevents_republication() {
    let (dirs, store) = isolated_store_over_temp_disks().await;
    let owner = [7u8; 32];
    let caller = Caller {
        store,
        owner: faster_hex::hex_string(&owner),
        purpose: KIND,
    };
    let deployment = caller.store.id;
    let expired = Uuid::new_v4();
    let current = Uuid::new_v4();
    let now = OffsetDateTime::now_utc();
    let mut artifact = Artifact {
        source: Source::DiagnosticReport {
            report: binding(json!({"sections":["STORAGE"]}), deployment, "a").unwrap(),
        },
        size: 42,
        sha256: "0".repeat(64),
        created: now - LIFETIME,
        retired: false,
    };
    let bytes = vec![7, 9, 15, 21];
    caller.store(expired, &artifact, bytes.clone()).await.unwrap();
    assert!(artifact.require_active().is_err());
    artifact.created = now;
    caller.store(current, &artifact, bytes.clone()).await.unwrap();
    let iam = Caller {
        store: caller.store.clone(),
        owner: caller.owner.clone(),
        purpose: Purpose::Iam,
    };
    let unrelated = Artifact {
        source: Source::Iam(vec!["users.json".to_owned()]),
        size: 42,
        sha256: "0".repeat(64),
        created: now - LIFETIME,
        retired: false,
    };
    iam.store(expired, &unrelated, bytes.clone()).await.unwrap();
    let unrelated_path = iam.path(expired);
    drop(iam);
    drop(caller);
    let store = open_store_over_temp_disks(&dirs).await;
    assert_eq!(store.id, deployment);
    let caller = Caller {
        store: store.clone(),
        owner: faster_hex::hex_string(&owner),
        purpose: KIND,
    };
    let other = Caller {
        store: store.clone(),
        owner: "c".repeat(64),
        purpose: KIND,
    };
    assert!(other.read(current).await.unwrap().is_none());
    let (mut listed, next) = list_ids(store.clone(), &owner, None, None).await.unwrap();
    listed.sort();
    let mut expected = [current, expired];
    expected.sort();
    assert_eq!(listed, expected);
    assert!(next.is_none());
    let (a, b) = tokio::join!(cleanup::sweep(store.clone(), None, now), cleanup::sweep(store.clone(), None, now));
    assert!(a.unwrap().is_none() && b.unwrap().is_none());
    assert_eq!(com::read_config(store.clone(), &caller.path(expired)).await.unwrap(), vec![0]);
    assert!(matches!(caller.read(expired).await,Err(error) if error.code().as_str()=="NoSuchKey"));
    assert!(caller.store(expired, &artifact, bytes.clone()).await.is_err());
    assert_eq!(com::read_config(store.clone(), &caller.path(current)).await.unwrap(), bytes);
    assert_eq!(com::read_config(store.clone(), &unrelated_path).await.unwrap(), bytes);
    assert_eq!(caller.read(current).await.unwrap().unwrap().created, now);
}

#[tokio::test]
async fn diagnostic_samples_contain_only_requested_health_findings() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    for (storage, memory, expected) in [(true, false, "storage"), (false, true, "memory")] {
        let sample = health_report_v5::sample(&store, storage, memory).await.unwrap();
        let sample = serde_json::to_value(sample).unwrap();
        let checks = sample["checks"].as_array().unwrap();
        assert_eq!(checks.len(), 1);
        assert_eq!(checks[0]["field"], expected);
        assert_eq!(checks[0].as_object().unwrap().len(), 2);
        assert!(checks[0].get("reason").is_some());
        assert_eq!(sample.as_object().unwrap().len(), 3);
    }
}

proptest! {
    #[test]
    fn malformed_diagnostic_duration_cannot_escape_the_sampling_limit(raw in ".{0,96}"){
        if let Some(value)=duration_ns(&raw){
            prop_assert!((1..=MAX_DURATION_NS).contains(&value));
            prop_assert!(raw.ends_with('s'));
        }
    }
    #[test]
    fn diagnostic_duration_preserves_nanoseconds(value in 1..=MAX_DURATION_NS){
        let raw=format!("{}.{:09}s",value/1_000_000_000,value%1_000_000_000);
        prop_assert_eq!(duration_ns(&raw),Some(value));
    }
}

#[tokio::test]
async fn profile_artifacts_are_owner_bound_replayable_and_retired_after_reopen() {
    let (dirs, store) = isolated_store_over_temp_disks().await;
    let owner = [24; 32];
    let caller = Caller {
        store,
        owner: faster_hex::hex_string(&owner),
        purpose: Purpose::Profile,
    };
    let deployment = caller.store.id;
    let profile = Uuid::new_v4();
    let id = Uuid::new_v4();
    let source = Source::Profile { profile, deployment };
    let now = OffsetDateTime::now_utc();
    let row = Artifact {
        source,
        size: 4,
        sha256: "0".repeat(64),
        created: now,
        retired: false,
    };
    let bytes = vec![1, 2, 3, 4];
    caller.store(id, &row, bytes.clone()).await.unwrap();
    drop(caller);
    let store = open_store_over_temp_disks(&dirs).await;
    let caller = Caller {
        store: store.clone(),
        owner: faster_hex::hex_string(&owner),
        purpose: Purpose::Profile,
    };
    let other = Caller {
        store: store.clone(),
        owner: "c".repeat(64),
        purpose: Purpose::Profile,
    };
    assert!(other.read(id).await.unwrap().is_none());
    let artifact = caller.read(id).await.unwrap().unwrap();
    assert!(reissue(&artifact, id, &row.source).is_ok());
    assert_eq!(
        reissue(
            &artifact,
            id,
            &Source::Profile {
                deployment,
                profile: Uuid::new_v4()
            }
        )
        .unwrap_err()
        .status_code(),
        Some(StatusCode::CONFLICT)
    );
    let metadata = serde_json::to_string(&artifact).unwrap();
    assert!(Artifact::from_metadata(&metadata, Purpose::DiagnosticReport).is_err());
    let op = artifact.operation_value(id).unwrap();
    assert_eq!(op["metadata"]["target"], "profiles");
    assert_eq!(op["name"], format!("operations/stop-profile-{id}"));
    assert_eq!(op["response"]["name"], format!("artifacts/profile-{id}"));
    assert_eq!(op["response"]["mediaType"], "application/json");
    assert!(Purpose::parse_operation(&format!("stop-profile-{id}")).unwrap() == Some((Purpose::Profile, id)));
    assert!(Purpose::parse_artifact(&format!("profile-{id}")) == Some((Purpose::Profile, id)));
    assert_eq!(profile_v5::list_ids(store.clone(), &owner, None, None).await.unwrap().0, vec![id]);
    assert!(list_ids(store.clone(), &owner, None, None).await.unwrap().0.is_empty());
    cleanup::sweep(store.clone(), None, now + LIFETIME).await.unwrap();
    assert_eq!(com::read_config(store.clone(), &caller.path(id)).await.unwrap(), vec![0]);
    assert!(matches!(caller.read(id).await, Err(e) if e.status_code()==Some(StatusCode::NOT_FOUND)));
    assert!(caller.store(id, &row, bytes).await.is_err());
}

#[tokio::test]
async fn artifact_cleanup_retires_expired_media_artifacts_and_preserves_idempotency() {
    let (dirs, store) = isolated_store_over_temp_disks().await;
    let owner = faster_hex::hex_string(&[11u8; 32]);
    let deployment = store.id;
    let now = OffsetDateTime::now_utc();
    let payload = vec![0x5a; 4096];

    let iam = Caller {
        store: store.clone(),
        owner: owner.clone(),
        purpose: Purpose::Iam,
    };
    let expired_iam = Uuid::new_v4();
    let active_iam = Uuid::new_v4();
    let iam_expired_row = Artifact {
        source: Source::Iam(vec!["users.json".to_owned()]),
        size: 4096,
        sha256: "a".repeat(64),
        created: now - LIFETIME,
        retired: false,
    };
    let iam_active_row = Artifact {
        source: Source::Iam(vec!["policies.json".to_owned()]),
        size: 4096,
        sha256: "b".repeat(64),
        created: now,
        retired: false,
    };
    iam.store(expired_iam, &iam_expired_row, payload.clone()).await.unwrap();
    iam.store(active_iam, &iam_active_row, payload.clone()).await.unwrap();

    let bucket_meta = Caller {
        store: store.clone(),
        owner: owner.clone(),
        purpose: Purpose::BucketMetadata,
    };
    let expired_bucket_meta = Uuid::new_v4();
    let bucket_meta_row = Artifact {
        source: Source::BucketMetadata {
            buckets: vec![("photos".to_owned(), Uuid::new_v4())],
        },
        size: 4096,
        sha256: "c".repeat(64),
        created: now - LIFETIME,
        retired: false,
    };
    bucket_meta
        .store(expired_bucket_meta, &bucket_meta_row, payload.clone())
        .await
        .unwrap();

    let kms = Caller {
        store: store.clone(),
        owner: owner.clone(),
        purpose: Purpose::KmsBackup,
    };
    let expired_kms_local = Uuid::new_v4();
    let expired_kms_foreign = Uuid::new_v4();
    let make_kms_backup = |dep: Uuid| -> crate::admin::handlers::kms_backup::v5::Backup {
        serde_json::from_value(json!({
            "deployment": dep,
            "deployment_identity": format!("deployments/{dep}"),
            "backup_id": "backup-1",
            "generated": false,
            "snapshot_generation": 1,
            "manifest_digest": "d".repeat(64),
            "artifact_count": 1,
        }))
        .unwrap()
    };
    let kms_local_row = Artifact {
        source: Source::KmsBackup {
            backup: make_kms_backup(deployment),
        },
        size: 4096,
        sha256: "d".repeat(64),
        created: now - LIFETIME,
        retired: false,
    };
    let kms_foreign_row = Artifact {
        source: Source::KmsBackup {
            backup: make_kms_backup(Uuid::new_v4()),
        },
        size: 4096,
        sha256: "e".repeat(64),
        created: now - LIFETIME,
        retired: false,
    };
    kms.store(expired_kms_local, &kms_local_row, payload.clone()).await.unwrap();
    kms.store(expired_kms_foreign, &kms_foreign_row, payload.clone())
        .await
        .unwrap();

    drop((iam, bucket_meta, kms, store));
    let store = open_store_over_temp_disks(&dirs).await;
    assert_eq!(store.id, deployment);

    let (a, b) = tokio::join!(
        cleanup::sweep_artifacts(store.clone(), None, now),
        cleanup::sweep_artifacts(store.clone(), None, now),
    );
    assert!(a.unwrap().is_none() && b.unwrap().is_none());

    let iam = Caller {
        store: store.clone(),
        owner: owner.clone(),
        purpose: Purpose::Iam,
    };
    let bucket_meta = Caller {
        store: store.clone(),
        owner: owner.clone(),
        purpose: Purpose::BucketMetadata,
    };
    let kms = Caller {
        store: store.clone(),
        owner,
        purpose: Purpose::KmsBackup,
    };

    assert_eq!(com::read_config(store.clone(), &iam.path(expired_iam)).await.unwrap(), vec![0]);
    assert_eq!(
        com::read_config(store.clone(), &bucket_meta.path(expired_bucket_meta))
            .await
            .unwrap(),
        vec![0]
    );
    assert_eq!(com::read_config(store.clone(), &kms.path(expired_kms_local)).await.unwrap(), vec![0]);
    // Unexpired and foreign-deployment artifacts retain their bytes.
    assert_eq!(com::read_config(store.clone(), &iam.path(active_iam)).await.unwrap(), payload);
    assert_eq!(com::read_config(store.clone(), &kms.path(expired_kms_foreign)).await.unwrap(), payload);

    // Retired artifacts return NOT_FOUND on reads/same-request replays,
    // CONFLICT (RequestIdReused) on conflicting replays, and block republication.
    let retired = iam.read(expired_iam).await.unwrap().expect("tombstone metadata preserved");
    assert!(retired.retired);
    assert_eq!(retired.require_active().unwrap_err().status_code(), Some(StatusCode::NOT_FOUND));
    assert_eq!(
        reissue(&retired, expired_iam, &Source::Iam(vec!["users.json".into()]))
            .unwrap_err()
            .status_code(),
        Some(StatusCode::NOT_FOUND)
    );
    assert_eq!(
        reissue(&retired, expired_iam, &Source::Iam(vec!["policies.json".into()]))
            .unwrap_err()
            .code()
            .as_str(),
        "RequestIdReused"
    );
    assert_eq!(
        iam.store(expired_iam, &iam_active_row, payload)
            .await
            .unwrap_err()
            .code()
            .as_str(),
        "RequestIdReused"
    );
    let active = iam.read(active_iam).await.unwrap().expect("active artifact");
    assert!(!active.retired);
    assert!(active.require_active().is_ok());
}

#[tokio::test]
async fn media_grant_cleanup_deletes_only_expired_grants_and_child_resources() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    let owner = faster_hex::hex_string(&[0x33u8; 32]);
    let now = OffsetDateTime::now_utc();
    let expired_time = now - time::Duration::seconds(crate::admin::handlers::object_download::MAX_AGE + 2 * 3600 + 60);
    let active_time = now - time::Duration::seconds(300);
    let expired_id = Uuid::new_v4();
    let active_id = Uuid::new_v4();
    let child_digest = faster_hex::hex_string(&[0x44u8; 32]);

    let expired_root = format!("admin/media/object-download/{}/{owner}/{expired_id}.json", store.id);
    let expired_child = format!("{expired_root}.resources/{child_digest}.json");
    let active_root = format!("admin/media/object-download/{}/{owner}/{active_id}.json", store.id);
    let unrelated = format!("admin/media/object-download/{}/{owner}/not-a-grant.txt", store.id);

    for (path, mod_time) in [
        (&expired_root, expired_time),
        (&expired_child, expired_time),
        (&active_root, active_time),
        (&unrelated, expired_time),
    ] {
        let opts = StorageObjectOptions {
            mod_time: Some(mod_time),
            ..Default::default()
        };
        com::save_config_with_opts_quiet(store.clone(), path, b"\"sealed\"".to_vec(), &opts)
            .await
            .unwrap();
    }

    assert!(cleanup::sweep_media_grants(store.clone(), None, now).await.unwrap().is_none());

    assert!(matches!(
        com::read_config(store.clone(), &expired_root).await,
        Err(StorageError::ConfigNotFound)
    ));
    assert!(matches!(
        com::read_config(store.clone(), &expired_child).await,
        Err(StorageError::ConfigNotFound)
    ));
    assert_eq!(com::read_config(store.clone(), &active_root).await.unwrap(), b"\"sealed\"");
    assert_eq!(com::read_config(store.clone(), &unrelated).await.unwrap(), b"\"sealed\"");
}
