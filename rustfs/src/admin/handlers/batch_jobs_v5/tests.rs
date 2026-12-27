// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::operation::test_support::TestRequest;
use crate::storage::storage_api::ecstore_bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
use hyper::Method;
use proptest::prelude::*;
use replication::{BucketReplicationResyncStatus, ResyncStatusType, TargetReplicationResyncStatus};
use rustfs_s3_types::Body;

fn spec() -> Specification {
    Specification {
        bucket: "batch-source".into(),
        target_arn: "arn:rustfs:replication::123:destination".into(),
    }
}

#[test]
fn batch_job_filters_are_exact_and_bounded() {
    assert_eq!(reads::filter(None).unwrap(), None);
    assert_eq!(reads::filter(Some("kind = \"REPLICATE\"")).unwrap(), None);
    for value in [
        "state=\"FAILED\"",
        "kind = \"REPLICATE\" AND state = \"FAILED\"",
        "state=\"FAILED\" AND kind=\"REPLICATE\"",
    ] {
        assert_eq!(reads::filter(Some(value)).unwrap(), Some("FAILED"));
    }
    for value in [
        "",
        "state=FAILED",
        "state=\"FAILED\" AND state=\"RUNNING\"",
        "kind=\"EXPIRE\"",
        "bucket=\"other\"",
        "state=\"VALIDATED\"",
    ] {
        assert!(reads::filter(Some(value)).is_err(), "{value}");
    }
    for query in [
        "pageSize=1&pageSize=9",
        "unknown=1",
        "filter=%2",
        "pageToken=0&",
        "page_size=2",
    ] {
        assert!(parse_query::<reads::ListQuery>(Some(query)).is_err(), "{query}");
    }
    for query in ["validateOnly=1", "validateOnly=true&validateOnly=false", "bucket=other"] {
        assert!(parse_query::<CreateQuery>(Some(query)).is_err(), "{query}");
    }
}

#[test]
fn batch_jobs_only_accept_configured_target_references() {
    spec().validate().unwrap();
    for (bucket, arn) in [
        ("a", "arn:target"),
        ("batch-source", ""),
        ("batch-source", "https://example.org"),
        ("batch-source", "arn:discard\n"),
    ] {
        assert!(
            Specification {
                bucket: bucket.into(),
                target_arn: arn.into()
            }
            .validate()
            .is_err()
        );
    }
    let create = json!({"kind":"REPLICATE","specification":spec()});
    assert!(serde_json::from_value::<Create>(create.clone()).is_ok());
    for field in ["endpoint", "prefix", "secretKey", "target_arn", "credentials", "filter"] {
        let mut extra = create.clone();
        extra["specification"][field] = json!("hidden");
        assert!(serde_json::from_value::<Create>(extra).is_err());
    }
    assert!(serde_json::from_value::<Cancel>(json!({"etag":"v1","requestId":null})).is_err());
}

#[tokio::test]
async fn batch_job_records_isolate_caller_run_incarnation_and_deployment() {
    let (_dirs, store) = isolated_store_over_temp_disks().await;
    let scope = Scope { store, caller: [7; 32] };
    let other = Scope {
        store: scope.store.clone(),
        caller: [8; 32],
    };
    let id = Uuid::new_v4();
    let incarnation = Uuid::new_v4();
    let job = Job::new(&scope, id, incarnation, spec());
    let same = Job::new(&scope, id, incarnation, spec());
    assert!(valid_etag(&job.etag().unwrap()));
    assert_ne!(job.etag().unwrap(), same.etag().unwrap());
    assert!(job.validate(scope.store.id, &scope.caller, id).is_ok());
    assert!(job.validate(scope.store.id, &other.caller, id).is_err());
    assert!(job.validate(Uuid::new_v4(), &scope.caller, id).is_err());
    assert!(job.validate(scope.store.id, &scope.caller, Uuid::new_v4()).is_err());
    assert_ne!(scope.prefix(), other.prefix());
    assert_eq!(job.check_replay(&same).unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
    let mut record = serde_json::to_value(&job).unwrap();
    for (phase, expected) in [
        ("Invalid", S3ErrorCode::InvalidArgument),
        ("Conflict", S3ErrorCode::OperationAborted),
    ] {
        record["phase"] = json!(phase);
        let saved: Job = serde_json::from_value(record.clone()).unwrap();
        saved.validate(scope.store.id, &scope.caller, id).unwrap();
        assert_eq!(saved.check_replay(&same).unwrap_err().code(), &expected);
    }
    let changed = Job::new(&scope, id, Uuid::new_v4(), spec());
    assert_eq!(job.check_replay(&changed).unwrap_err().code().as_str(), "RequestIdReused");
    let mut status = BucketReplicationResyncStatus::new();
    let target = TargetReplicationResyncStatus {
        resync_id: job.reset_id(),
        resync_before_date: Some(job.cutoff),
        start_time: Some(OffsetDateTime::now_utc()),
        bucket: job.specification.bucket.clone(),
        resync_status: ResyncStatusType::ResyncFailed,
        object: "private-object".into(),
        replicated_count: 17,
        error: Some("do not return this backend error".into()),
        failed_count: 1,
        ..Default::default()
    };
    status.targets_map.insert(job.specification.target_arn.clone(), target);
    assert!(same.matching(status.clone()).is_none());
    let matched = job.matching(status).unwrap();
    let progress = reads::progress(Some(&matched)).unwrap();
    assert_eq!(
        progress,
        json!({"state":"FAILED","completed":"17","lastError":{"field":"specification.targetArn","reason":"REPLICATION_FAILED"}})
    );
    assert_eq!(reads::progress(None).unwrap(), json!({"state":"UNKNOWN"}));
    let view = job.view("VALIDATED").unwrap();
    assert_eq!(view["name"], "batchJobs/-");
    assert_eq!(view["specification"], json!(job.specification));
}

#[test]
#[serial_test::serial]
fn ghsa_cq6h_create_batch_job_checks_the_specification_bucket_before_deployment() {
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;

    crate::app::gating_test_env::run_large_stack_test("batch-job-scope", || async {
        let (_dirs, store) = isolated_store_over_temp_disks().await;
        ObjectStore::new(store.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
        let user = "batch-job-operator";
        let input = AddOrUpdateUserReq {
            secret_key: Uuid::new_v4().to_string(),
            policy: None,
            status: AccountStatus::Enabled,
        };
        iam.create_user(user, &input).await.unwrap();
        let policy = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"admin:StartBatchJob","Resource":"*"},
            {"Effect":"Deny","Action":"admin:StartBatchJob","Resource":"arn:aws:s3:::restricted/*"}
        ]});
        iam.set_policy(user, Policy::parse_config(policy.to_string().as_bytes()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        let slot = ServerContextSlot::new();
        let app = Arc::new(AppContext::with_default_interfaces(
            store,
            iam,
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "batch-job-fixture-root".into(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".into(),
            ..Default::default()
        }));
        assert!(slot.install(app));

        // The isolated store is deliberately not the active deployment. An
        // allowed source reaches that check, a denied source must stop earlier.
        for path in ["/rustfs/admin/v5/batchJobs", "/rustfs/admin/v5/batchJobs?validateOnly=true"] {
            for (bucket, code) in [
                ("restricted", S3ErrorCode::AccessDenied),
                ("permitted", S3ErrorCode::ServiceUnavailable),
            ] {
                let specification = Specification {
                    bucket: bucket.into(),
                    ..spec()
                };
                let request = TestRequest::new(Method::POST, path)
                    .header("content-type", "application/json")
                    .body(json!({"kind":"REPLICATE","specification":specification}).to_string())
                    .extension(slot.clone())
                    .credentials(user, &input.secret_key, None)
                    .build();
                let err = CreateBatchJobV5Handler.call(request, Params::new()).await.unwrap_err();
                assert_eq!(err.code(), &code, "{path} {bucket}");
            }
        }
    });
}

#[tokio::test]
async fn batch_jobs_authenticate_before_validating_query_or_body() {
    let unsigned = || {
        TestRequest::new(Method::POST, "/rustfs/admin/v5/batchJobs?invalid")
            .body(Body::empty())
            .build()
    };
    let error = CreateBatchJobV5Handler.call(unsigned(), Params::new()).await.unwrap_err();
    assert!(matches!(error.code(), S3ErrorCode::AccessDenied | S3ErrorCode::InvalidRequest));
    for result in [
        CancelBatchJobV5Handler.call(unsigned(), Params::new()).await,
        ListBatchJobsV5Handler.call(unsigned(), Params::new()).await,
        GetBatchJobV5Handler.call(unsigned(), Params::new()).await,
        GetBatchJobStatusV5Handler.call(unsigned(), Params::new()).await,
    ] {
        assert_eq!(result.unwrap_err().code(), error.code());
    }
}

proptest! {
    #[test]
    fn batch_job_queries_and_bodies_reject_malformed_inputs(raw in ".{0,90}", body in prop::collection::vec(any::<u8>(),0..200)) {
        if let Ok(Some(state))=reads::filter(Some(&raw)) {
            prop_assert!(matches!(state, "PENDING"|"RUNNING"|"COMPLETED"|"CANCELED"|"FAILED"|"UNKNOWN"));
        }
        if let Ok(input)=serde_json::from_slice::<Create>(&body)
            && input.specification.validate().is_ok() {
                prop_assert!(input.specification.target_arn.starts_with("arn:"));
                prop_assert!(input.specification.target_arn.len()<=1024);
            }
        let mut trial=spec();
        trial.target_arn=format!("arn:{raw}");
        if trial.validate().is_ok() {
            prop_assert!(!raw.chars().any(|ch|ch.is_control()||ch.is_whitespace()));
        }
    }
}
