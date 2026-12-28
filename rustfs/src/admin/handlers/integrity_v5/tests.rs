// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use proptest::prelude::*;

#[test]
fn local_activation_does_not_attest_to_fleet_readiness() {
    let mut status = service::readiness();
    status.write_requested = true;
    status.fleet_operator_attested = true;
    status.new_writes_enabled_here = true;
    let view = readiness(&status);
    assert_eq!(view["ready"], false);
    let blockers = view["blockers"].as_array().unwrap();
    assert_eq!(blockers.len(), status.unverified_requirements.len());
    for requirement in status.unverified_requirements {
        assert!(
            blockers
                .iter()
                .any(|finding| finding["reason"] == requirement.to_ascii_uppercase())
        );
    }
    status.fleet_capability_verified = true;
    assert_eq!(readiness(&status)["ready"], true);
    status.write_requested = false;
    status.fleet_operator_attested = false;
    status.new_writes_enabled_here = false;
    assert_eq!(
        readiness(&status)["blockers"],
        json!([
            {"field":"writeRequested","reason":"WRITE_DISABLED"},
            {"field":"fleetOperatorAttested","reason":"ATTESTATION_REQUIRED"}
        ])
    );
}

#[test]
fn inventory_reports_only_observed_missing_commitments_within_its_sample() {
    use service::Protection::*;
    let sample = inventory("photos", "images/", true, [Legacy, IndependentCommitment, InvalidDeclaration, NoPayload]);
    assert_eq!(sample["name"], "buckets/photos/integrityInventory");
    assert_eq!(sample["missingCount"], "2");
    assert_eq!(sample["scope"], "PREFIX_FIRST_100_VERSIONS");
    assert!(sample["sampleTime"].as_str().unwrap().parse::<Timestamp>().is_ok());
    let empty = inventory("photos", "", false, []);
    assert_eq!(empty["scope"], "BUCKET");
    assert_eq!(empty["missingCount"], "0");
    let uncertain = inventory("photos", "images/", false, [Legacy, Unknown]);
    assert_eq!(uncertain["scope"], "PREFIX");
    assert!(uncertain.get("missingCount").is_none());
    assert_eq!(inventory("photos", "", true, [NoPayload])["scope"], "BUCKET_FIRST_100_VERSIONS");
}

#[test]
fn integrity_inventory_accepts_one_literal_prefix_and_no_legacy_markers() {
    assert_eq!(inventory_query(None).unwrap().prefix, "");
    assert_eq!(inventory_query(Some("prefix=logs%2F%2B%20%25")).unwrap().prefix, "logs/+ %");
    for raw in [
        "prefix=..%2Fprivate",
        "prefix=public%2F.%2Ffile",
        "limit=1",
        "key-marker=a",
        "version-marker=b",
        "prefix=a&prefix=b",
        "prefix=%00",
        "prefix=%FF",
        "prefix=%G",
    ] {
        assert!(inventory_query(Some(raw)).is_err(), "{raw}");
    }
}

fn job() -> service::Job {
    serde_json::from_value(json!({
        "format_version":1,
        "id":Uuid::new_v4(),
        "bucket":"photos",
        "bucket_incarnation":Uuid::new_v4(),
        "request":{
            "mode":"audit",
            "items":[{"key":"object/private"}, {"key":"object/next"}],
            "bytes_per_second":65536, "max_object_bytes":1024
        },
        "state":"running",
        "revision":7,
        "results":[{"state":"verified","detail":"sensitive"}, {"state":"prepared","source_fingerprint":"private"}]
    }))
    .unwrap()
}

#[test]
fn integrity_job_binds_ownership_and_revision_without_exposing_item_details() {
    let mut stored = job();
    let deployment = Uuid::new_v4();
    let view = job_view(deployment, "photos", stored.id, &stored).unwrap();
    assert_eq!(view["name"], format!("buckets/photos/integrityJobs/{}", stored.id));
    assert_eq!(view["mode"], "AUDIT");
    assert_eq!(view["progress"], json!({"state":"RUNNING","completed":"1","total":"2"}));
    assert!(super::super::admin_v5::valid_etag(view["etag"].as_str().unwrap()));
    assert_eq!(view, job_view(deployment, "photos", stored.id, &stored).unwrap());
    assert!(job_view(deployment, "other", stored.id, &stored).is_err());
    assert!(job_view(deployment, "photos", Uuid::new_v4(), &stored).is_err());
    assert_ne!(view["etag"], job_view(Uuid::new_v4(), "photos", stored.id, &stored).unwrap()["etag"]);
    stored.revision += 1;
    assert_ne!(view["etag"], job_view(deployment, "photos", stored.id, &stored).unwrap()["etag"]);
    stored.revision -= 1;
    stored.bucket_incarnation = Uuid::new_v4();
    assert_ne!(view["etag"], job_view(deployment, "photos", stored.id, &stored).unwrap()["etag"]);
    stored.state = service::JobState::Failed;
    stored.results[1].state = service::ItemState::Unavailable;
    stored.last_error = Some("sensitive".to_owned());
    let failed = job_view(deployment, "photos", stored.id, &stored).unwrap();
    assert_eq!(failed["progress"]["state"], "FAILED");
    assert_eq!(failed["progress"]["completed"], "1");
    assert_eq!(failed["progress"]["lastError"]["reason"], "INTEGRITY_JOB_FAILED");
    for forbidden in ["private", "sensitive", "object/", "source_fingerprint", "bucket_incarnation"] {
        assert!(!failed.to_string().contains(forbidden));
    }
}

#[test]
fn job_completion_distinguishes_unresolved_results_from_successes() {
    let mut stored = job();
    stored.state = service::JobState::Complete;
    stored.results[1].state = service::ItemState::Mismatch;
    let view = job_view(Uuid::new_v4(), "photos", stored.id, &stored).unwrap();
    assert_eq!(view["progress"]["state"], "COMPLETED");
    assert_eq!(view["progress"]["completed"], "2");
    assert_eq!(view["progress"]["lastError"]["reason"], "INTEGRITY_ITEM_NOT_VERIFIED");
    stored.results[1].state = service::ItemState::Verified;
    let verified = job_view(Uuid::new_v4(), "photos", stored.id, &stored).unwrap();
    assert!(verified["progress"].get("lastError").is_none());
}

proptest! {
    #[test]
    fn selectors_are_canonical_and_bounded(n in 0..1050usize, bytes in any::<[u8; 16]>()) {
        let id = Uuid::from_bytes(bytes);
        prop_assert_eq!(job_id(&id.to_string()).is_ok(), !id.is_nil());
        prop_assert!(job_id(&id.simple().to_string()).is_err());
        let query = format!("prefix={}", "x".repeat(n));
        prop_assert_eq!(inventory_query(Some(&query)).is_ok(), n <= 1024);
    }
}

#[tokio::test]
async fn integrity_reads_reject_bodies_writes_and_missing_credentials_before_storage() {
    use crate::admin::operation::test_support::TestRequest;
    use rustfs_s3_types::S3ErrorCode;
    let mut router = matchit::Router::new();
    router.insert("/{bucket}/{job}", ()).unwrap();
    let id = Uuid::new_v4();
    let params_path = format!("/photos/{id}");
    for (handler, path) in [
        (&GetIntegrityReadinessV5Handler as &dyn Operation, "integrityReadiness".to_owned()),
        (&GetBucketIntegrityInventoryV5Handler, "buckets/photos/integrityInventory".to_owned()),
        (&GetIntegrityJobV5Handler, format!("buckets/photos/integrityJobs/{id}")),
    ] {
        let path = format!("/rustfs/admin/v5/{path}");
        for (req, code) in [
            (TestRequest::new(Method::GET, path.as_str()), S3ErrorCode::InvalidRequest),
            (TestRequest::new(Method::POST, path.as_str()), S3ErrorCode::MethodNotAllowed),
            (
                TestRequest::new(Method::GET, path.as_str()).body(b"{}".to_vec()),
                S3ErrorCode::InvalidArgument,
            ),
        ] {
            let result = handler.call(req.build(), router.at(&params_path).unwrap().params).await;
            assert!(matches!(result, Err(err) if err.code() == &code));
        }
    }
}

#[test]
fn detail_inventory_keeps_version_cursors_and_bounds() {
    let query = inventory_query(Some("view=DETAIL&prefix=a%2F&keyMarker=a%2Fb%2B&versionMarker=null&limit=1")).unwrap();
    assert_eq!(query.prefix, "a/");
    assert_eq!(query.key_marker.as_deref(), Some("a/b+"));
    assert_eq!(query.version_marker.as_deref(), Some("null"));
    assert_eq!(query.limit, Some(1));
    for bad in [
        "view=OTHER",
        "view=DETAIL&limit=0",
        "view=DETAIL&limit=101",
        "view=DETAIL&versionMarker=null",
        "view=DETAIL&keyMarker=a&keyMarker=b",
        "keyMarker=a",
    ] {
        assert!(inventory_query(Some(bad)).is_err(), "{bad}");
    }
}
