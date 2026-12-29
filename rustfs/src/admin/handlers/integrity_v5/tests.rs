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
fn integrity_job_detail_exposes_only_a_stable_bucket_generation_token() {
    let mut stored = job();
    // Keep this vector in sync with the CLI's historical-receipt test.
    let deployment = Uuid::parse_str("44444444-4444-4444-8444-444444444444").unwrap();
    stored.bucket = "bucket".into();
    stored.bucket_incarnation = Uuid::parse_str("22222222-2222-4222-8222-222222222222").unwrap();
    let token = |deployment, job: &service::Job| {
        let detail = job_detail(deployment, &job.bucket, job.id, job).unwrap();
        Uuid::parse_str(detail["bucket_incarnation"].as_str().unwrap()).unwrap()
    };
    let first = token(deployment, &stored);
    assert_eq!(first.to_string(), "d56aa0a8-2994-58cb-9e2b-b5fa0b6f33cf");
    assert_ne!(first, stored.bucket_incarnation);
    stored.revision += 1;
    stored.id = Uuid::new_v4();
    assert_eq!(first, token(deployment, &stored));
    assert_ne!(first, token(Uuid::new_v4(), &stored));
    stored.bucket = "other".into();
    assert_ne!(first, token(deployment, &stored));
    stored.bucket = "bucket".into();
    stored.bucket_incarnation = Uuid::new_v4();
    assert_ne!(first, token(deployment, &stored));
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

#[test]
fn public_bucket_incarnation_matches_cli_shared_vector() {
    let deployment = Uuid::parse_str("44444444-4444-4444-8444-444444444444").expect("deployment");
    let generation = Uuid::parse_str("22222222-2222-4222-8222-222222222222").expect("generation");
    let expected = Uuid::parse_str("d56aa0a8-2994-58cb-9e2b-b5fa0b6f33cf").expect("expected vector");
    assert_eq!(public_bucket_incarnation(deployment, "bucket", generation), expected);
    assert_ne!(expected, generation);
}

#[test]
fn job_detail_projects_bucket_incarnation_redacts_internal_fields_and_matches_openapi_schema() {
    let mut stored = job();
    stored.last_error = Some("raw-storage-error-secret".to_owned());
    let deployment = Uuid::new_v4();
    let expected_projected = public_bucket_incarnation(deployment, "photos", stored.bucket_incarnation);
    let raw_incarnation = stored.bucket_incarnation.to_string();
    let detail = job_detail(deployment, "photos", stored.id, &stored).expect("redacted job detail");
    assert_eq!(detail["id"], stored.id.to_string());
    assert_eq!(detail["bucket"], "photos");
    assert_eq!(detail["bucket_incarnation"], expected_projected.to_string());
    assert_ne!(detail["bucket_incarnation"], raw_incarnation);
    assert!(detail.get("last_error").is_none());

    let page = service::InventoryPage {
        observed_at: "2026-12-29T00:00:00Z".to_owned(),
        bucket_incarnation: stored.bucket_incarnation,
        items: Vec::new(),
        is_truncated: false,
        next_key_marker: None,
        next_version_marker: None,
    };
    let projected_page = inventory_detail(deployment, "photos", page);
    assert_eq!(projected_page.bucket_incarnation, expected_projected);
    assert_ne!(projected_page.bucket_incarnation, stored.bucket_incarnation);

    let results = detail["results"].as_array().expect("results array");
    assert_eq!(results.len(), 2);
    for row in results {
        assert!(row.get("detail").is_none());
        assert!(row.get("source_fingerprint").is_none());
    }
    let text = detail.to_string();
    for forbidden in [
        "raw-storage-error-secret",
        "sensitive",
        "source_fingerprint",
        "last_error",
        raw_incarnation.as_str(),
    ] {
        assert!(!text.contains(forbidden), "detail leaked {forbidden}: {text}");
    }

    let spec: Value = serde_json::from_str(include_str!("../../openapi.v5.json")).expect("openapi v5");
    let schema = &spec["components"]["schemas"]["IntegrityJobDetail"];
    assert_eq!(schema["properties"]["bucket_incarnation"], json!({"type": "string", "format": "uuid"}));
    let expected_keys: std::collections::BTreeSet<&str> = schema["required"]
        .as_array()
        .expect("required keys")
        .iter()
        .map(|v| v.as_str().expect("string key"))
        .collect();
    let actual_keys: std::collections::BTreeSet<&str> = detail
        .as_object()
        .expect("detail object")
        .keys()
        .map(String::as_str)
        .collect();
    assert_eq!(actual_keys, expected_keys);
    let expected_result_keys: std::collections::BTreeSet<&str> = schema["properties"]["results"]["items"]["required"]
        .as_array()
        .expect("result required keys")
        .iter()
        .map(|v| v.as_str().expect("string key"))
        .collect();
    for row in results {
        let actual_result_keys: std::collections::BTreeSet<&str> =
            row.as_object().expect("result object").keys().map(String::as_str).collect();
        assert_eq!(actual_result_keys, expected_result_keys);
    }
}

#[test]
fn integrity_v5_object_prefix_deny_blocks_manifest_prefix_resume_and_detail() {
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{ServerContextSlot, publish_test_app_context};
    use crate::app::gating_test_env::run_isolated_root_test;
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use rustfs_s3_types::S3ErrorCode;

    run_isolated_root_test("integrity-v5-object-deny", || async {
        let dir = tempfile::tempdir().expect("tempdir");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .init_bucket_metadata(true)
            .build()
            .await;
        env.make_bucket("photos", false).await;
        env.put_object_bytes("photos", "public/ok.bin", b"public".to_vec()).await;
        env.put_object_bytes("photos", "private/secret.bin", b"secret".to_vec()).await;

        ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("build IAM");
        let root = rustfs_credentials::Credentials {
            access_key: "integrity-root".to_owned(),
            secret_key: "integrityRootSecret123".to_owned(),
            ..Default::default()
        };
        let restricted = "integrity-restricted";
        let restricted_secret = "integrityRestrictedSecret123";
        let policy = Policy::parse_config(
            br#"{
                "Version":"2012-10-17",
                "Statement":[
                    {"Effect":"Allow","Action":["admin:StartBatchJob","admin:DescribeBatchJob","admin:InspectData"],"Resource":["*"]},
                    {"Effect":"Deny","Action":["admin:StartBatchJob","admin:DescribeBatchJob","admin:InspectData"],"Resource":["arn:aws:s3:::photos/private/*"]}
                ]
            }"#,
        )
        .expect("policy parses");
        iam.set_policy(restricted, policy).await.expect("store policy");
        iam.create_user(
            restricted,
            &AddOrUpdateUserReq {
                secret_key: restricted_secret.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create restricted user");
        iam.policy_db_set(restricted, UserType::Reg, false, restricted)
            .await
            .expect("attach restricted policy");

        let public_only = "integrity-public-only";
        let public_only_secret = "integrityPublicOnlySecret123";
        let public_only_policy = Policy::parse_config(
            br#"{
                "Version":"2012-10-17",
                "Statement":[
                    {"Effect":"Allow","Action":["admin:StartBatchJob","admin:DescribeBatchJob","admin:InspectData"],"Resource":["arn:aws:s3:::photos","arn:aws:s3:::photos/public/*"]},
                    {"Effect":"Deny","Action":["admin:StartBatchJob","admin:DescribeBatchJob","admin:InspectData"],"Resource":["arn:aws:s3:::photos/private/*"]}
                ]
            }"#,
        )
        .expect("public-only policy parses");
        iam.set_policy(public_only, public_only_policy)
            .await
            .expect("store public-only policy");
        iam.create_user(
            public_only,
            &AddOrUpdateUserReq {
                secret_key: public_only_secret.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create public-only user");
        iam.policy_db_set(public_only, UserType::Reg, false, public_only)
            .await
            .expect("attach public-only policy");

        let app = Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            Arc::clone(&iam),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(root.clone()));
        // A request-ID transaction runs in a separate task and needs the same process-wide context.
        publish_test_app_context(Arc::clone(&app));
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));

        let mut bucket_router = matchit::Router::new();
        bucket_router.insert("/{bucket}", ()).unwrap();
        let mut job_router = matchit::Router::new();
        job_router.insert("/{bucket}/{job}", ()).unwrap();

        let make_req = |method: Method, uri: &str, ak: &str, sk: &str, body: Option<String>| {
            let mut builder = TestRequest::new(method, uri)
                .credentials(ak, sk, None)
                .extension(slot.clone());
            if let Some(body) = body {
                builder = builder.header("content-type", "application/json").body(body);
            }
            builder.build()
        };

        // 1. :createFromManifest with denied source key is blocked.
        let denied_manifest = json!({
            "mode": "audit",
            "items": [{"key": "private/secret.bin", "version_id": null, "expected_sha256": null, "target_key": null}],
            "bytes_per_second": 65536,
            "max_object_bytes": 1024
        });
        let err = CreateIntegrityJobFromManifestV5Handler
            .call(
                make_req(
                    Method::POST,
                    "/rustfs/admin/v5/buckets/photos/integrityJobs:createFromManifest",
                    restricted,
                    restricted_secret,
                    Some(denied_manifest.to_string()),
                ),
                bucket_router.at("/photos").unwrap().params,
            )
            .await
            .expect_err("denied source key must fail :createFromManifest");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        // 2. :createFromManifest with denied migrate target_key is also blocked.
        let denied_migrate = json!({
            "mode": "migrate",
            "items": [{"key": "public/ok.bin", "version_id": null, "expected_sha256": null, "target_key": "private/copied.bin"}],
            "bytes_per_second": 65536,
            "max_object_bytes": 1024
        });
        let err = CreateIntegrityJobFromManifestV5Handler
            .call(
                make_req(
                    Method::POST,
                    "/rustfs/admin/v5/buckets/photos/integrityJobs:createFromManifest",
                    restricted,
                    restricted_secret,
                    Some(denied_migrate.to_string()),
                ),
                bucket_router.at("/photos").unwrap().params,
            )
            .await
            .expect_err("denied target key must fail :createFromManifest");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        // 3. Prefix audit job covering private/ is blocked before publishing.
        for prefix in ["private/", ""] {
            let err = CreateIntegrityJobV5Handler
                .call(
                    make_req(
                        Method::POST,
                        "/rustfs/admin/v5/buckets/photos/integrityJobs",
                        restricted,
                        restricted_secret,
                        Some(json!({"mode":"AUDIT","prefix":prefix}).to_string()),
                    ),
                    bucket_router.at("/photos").unwrap().params,
                )
                .await
                .expect_err("prefix job touching denied objects must fail");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "prefix={prefix}");
        }

        // 3b. Path traversal keys and target_keys are rejected with 400 at admission
        // even when caller has Allow on public/* and Deny on private/*.
        for (ak, sk) in [(restricted, restricted_secret), (public_only, public_only_secret)] {
            for body in [
                json!({
                    "mode": "audit",
                    "items": [{"key": "public/../private/secret", "version_id": null, "expected_sha256": null, "target_key": null}],
                    "bytes_per_second": 65536,
                    "max_object_bytes": 1024
                }),
                json!({
                    "mode": "migrate",
                    "items": [{"key": "public/ok.bin", "version_id": null, "expected_sha256": null, "target_key": "public/../private/secret"}],
                    "bytes_per_second": 65536,
                    "max_object_bytes": 1024
                }),
            ] {
                let err = CreateIntegrityJobFromManifestV5Handler
                    .call(
                        make_req(
                            Method::POST,
                            "/rustfs/admin/v5/buckets/photos/integrityJobs:createFromManifest",
                            ak,
                            sk,
                            Some(body.to_string()),
                        ),
                        bucket_router.at("/photos").unwrap().params,
                    )
                    .await
                    .expect_err("traversal key or target_key must fail at admission");
                assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "user={ak} body={body}");
            }

            let err = CreateIntegrityJobV5Handler
                .call(
                    make_req(
                        Method::POST,
                        "/rustfs/admin/v5/buckets/photos/integrityJobs",
                        ak,
                        sk,
                        Some(json!({"mode":"AUDIT","prefix":"public/../private"}).to_string()),
                    ),
                    bucket_router.at("/photos").unwrap().params,
                )
                .await
                .expect_err("traversal prefix must fail at admission");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "user={ak}");
        }

        // 3c. > MAX_ITEMS manifest is rejected with 400 BEFORE per-object IAM authorization
        // (even though every item targets the explicitly denied private/* prefix).
        let oversized_items: Vec<Value> = (0..=service::MAX_ITEMS)
            .map(|i| json!({"key": format!("private/secret-{i}.bin"), "version_id": null, "expected_sha256": null, "target_key": null}))
            .collect();
        let oversized_manifest = json!({
            "mode": "audit",
            "items": oversized_items,
            "bytes_per_second": 65536,
            "max_object_bytes": 1024
        });
        let err = CreateIntegrityJobFromManifestV5Handler
            .call(
                make_req(
                    Method::POST,
                    "/rustfs/admin/v5/buckets/photos/integrityJobs:createFromManifest",
                    restricted,
                    restricted_secret,
                    Some(oversized_manifest.to_string()),
                ),
                bucket_router.at("/photos").unwrap().params,
            )
            .await
            .expect_err("> MAX_ITEMS manifest must fail before per-object IAM");
        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);

        let raw_incarnation = env
            .ecstore
            .bucket_incarnation_id_from_disk("photos")
            .await
            .expect("raw bucket incarnation");
        let expected_incarnation = public_bucket_incarnation(env.ecstore.id, "photos", raw_incarnation);

        // 4. Root creates a job on private/secret.bin; restricted user cannot Resume or GET ?view=DETAIL.
        let created = CreateIntegrityJobFromManifestV5Handler
            .call(
                make_req(
                    Method::POST,
                    "/rustfs/admin/v5/buckets/photos/integrityJobs:createFromManifest",
                    &root.access_key,
                    &root.secret_key,
                    Some(denied_manifest.to_string()),
                ),
                bucket_router.at("/photos").unwrap().params,
            )
            .await
            .expect("root manifest job");
        let (status, _, mut body) = created.into_parts();
        assert_eq!(status, StatusCode::CREATED);
        let created_json: Value =
            serde_json::from_slice(&body.store_all_limited(16 * 1024).await.unwrap()).expect("created JSON");
        assert_eq!(created_json["bucket_incarnation"], expected_incarnation.to_string());
        assert_ne!(created_json["bucket_incarnation"], raw_incarnation.to_string());
        assert!(created_json.get("last_error").is_none());
        let id = created_json["id"].as_str().expect("job id");
        let etag = created_json["etag"].as_str().expect("job etag");
        let job_params_path = format!("/photos/{id}");

        for body in [json!({"etag": etag}), json!({"etag": etag, "requestId": Uuid::new_v4()})] {
            let err = ResumeIntegrityJobV5Handler
                .call(
                    make_req(
                        Method::POST,
                        &format!("/rustfs/admin/v5/buckets/photos/integrityJobs/{id}:resume"),
                        restricted,
                        restricted_secret,
                        Some(body.to_string()),
                    ),
                    job_router.at(&job_params_path).unwrap().params,
                )
                .await
                .expect_err("restricted user must not resume denied job");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
        }

        let current = service::get_job(env.ecstore.clone(), "photos", Uuid::parse_str(id).unwrap())
            .await
            .expect("job remains available");
        assert_eq!(current.bucket_incarnation, raw_incarnation);
        assert_eq!(current.state, service::JobState::Paused);
        assert_eq!(created_json["revision"], current.revision);

        for suffix in ["", "?view=DETAIL"] {
            let err = GetIntegrityJobV5Handler
                .call(
                    make_req(
                        Method::GET,
                        &format!("/rustfs/admin/v5/buckets/photos/integrityJobs/{id}{suffix}"),
                        restricted,
                        restricted_secret,
                        None,
                    ),
                    job_router.at(&job_params_path).unwrap().params,
                )
                .await
                .expect_err("restricted user must not read denied job");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "suffix={suffix}");
        }

        // 5. Root GET ?view=DETAIL on job and inventory return the identical projected bucket_incarnation and omit redacted fields.
        let detail_resp = GetIntegrityJobV5Handler
            .call(
                make_req(
                    Method::GET,
                    &format!("/rustfs/admin/v5/buckets/photos/integrityJobs/{id}?view=DETAIL"),
                    &root.access_key,
                    &root.secret_key,
                    None,
                ),
                job_router.at(&job_params_path).unwrap().params,
            )
            .await
            .expect("root detail read");
        let (status, _, mut body) = detail_resp.into_parts();
        assert_eq!(status, StatusCode::OK);
        let detail_json: Value = serde_json::from_slice(&body.store_all_limited(16 * 1024).await.unwrap()).expect("detail JSON");
        assert_eq!(detail_json["bucket_incarnation"], expected_incarnation.to_string());
        assert_ne!(detail_json["bucket_incarnation"], raw_incarnation.to_string());
        assert!(detail_json.get("last_error").is_none());
        for row in detail_json["results"].as_array().expect("results") {
            assert!(row.get("detail").is_none());
            assert!(row.get("source_fingerprint").is_none());
        }

        let inventory_resp = GetBucketIntegrityInventoryV5Handler
            .call(
                make_req(
                    Method::GET,
                    "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL",
                    &root.access_key,
                    &root.secret_key,
                    None,
                ),
                bucket_router.at("/photos").unwrap().params,
            )
            .await
            .expect("root inventory detail read");
        let (status, _, mut body) = inventory_resp.into_parts();
        assert_eq!(status, StatusCode::OK);
        let inventory_json: Value =
            serde_json::from_slice(&body.store_all_limited(64 * 1024).await.unwrap()).expect("inventory JSON");
        assert_eq!(inventory_json["bucket_incarnation"], expected_incarnation.to_string());
        assert_ne!(inventory_json["bucket_incarnation"], raw_incarnation.to_string());
        assert_eq!(inventory_json["bucket_incarnation"], detail_json["bucket_incarnation"]);

        // This service account can start jobs on the bucket, but only for its named object.
        let session = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"admin:StartBatchJob",
                 "Resource":["arn:aws:s3:::photos","arn:aws:s3:::photos/public/ok.bin"]}
            ]}"#,
        )
        .unwrap();
        let (account, _) = iam
            .new_service_account(
                restricted,
                None,
                rustfs_iam::sys::NewServiceAccountOpts {
                    session_policy: Some(session),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        for (key, permitted) in [("public/ok.bin", true), ("public/other.bin", false)] {
            let mut manifest = denied_manifest.clone();
            manifest["items"][0]["key"] = json!(key);
            let request = make_req(
                Method::POST,
                "/rustfs/admin/v5/buckets/photos/integrityJobs:createFromManifest",
                &account.access_key,
                &account.secret_key,
                Some(manifest.to_string()),
            );
            let result = CreateIntegrityJobFromManifestV5Handler
                .call(request, bucket_router.at("/photos").unwrap().params)
                .await;
            if permitted {
                assert_eq!(result.unwrap().into_parts().0, StatusCode::CREATED);
            } else {
                assert_eq!(result.expect_err("outside the session policy").code(), &S3ErrorCode::AccessDenied);
            }
        }

        let inventory = GetBucketIntegrityInventoryV5Handler
            .call(
                make_req(
                    Method::GET,
                    "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL&prefix=public%2F",
                    restricted,
                    restricted_secret,
                    None,
                ),
                bucket_router.at("/photos").unwrap().params,
            )
            .await
            .expect("permitted inventory");
        let (status, _, mut body) = inventory.into_parts();
        assert_eq!(status, StatusCode::OK);
        let page: Value = serde_json::from_slice(&body.store_all_limited(16 * 1024).await.unwrap()).unwrap();
        assert_eq!(page["bucket_incarnation"], expected_incarnation.to_string());
    });
}

#[test]
fn integrity_v5_bounded_session_inventory_requires_per_object_allow() {
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{ServerContextSlot, publish_test_app_context};
    use crate::app::gating_test_env::run_isolated_root_test;
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use rustfs_s3_types::S3ErrorCode;

    run_isolated_root_test("integrity-v5-bounded-inventory", || async {
        let dir = tempfile::tempdir().expect("tempdir");
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .init_bucket_metadata(true)
            .build()
            .await;
        env.make_bucket("photos", false).await;
        env.put_object_bytes("photos", "public/ok.bin", b"public-ok".to_vec()).await;
        env.put_object_bytes("photos", "public/other.bin", b"public-other".to_vec())
            .await;
        env.put_object_bytes("photos", "private/secret.bin", b"secret".to_vec()).await;

        ObjectStore::new(Arc::clone(&env.ecstore))
            .save_iam_config(json!({"version": 1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(Arc::clone(&env.ecstore)).await.expect("build IAM");
        let root = rustfs_credentials::Credentials {
            access_key: "integrity-inv-root".to_owned(),
            secret_key: "integrityInvRootSecret123".to_owned(),
            ..Default::default()
        };

        let parent = "integrity-inspector";
        let parent_secret = "integrityInspectorSecret123";
        let parent_policy = Policy::parse_config(
            br#"{
                "Version":"2012-10-17",
                "Statement":[
                    {"Effect":"Allow","Action":["admin:InspectData"],"Resource":["*"]}
                ]
            }"#,
        )
        .expect("parent policy parses");
        iam.set_policy(parent, parent_policy).await.expect("store parent policy");
        iam.create_user(
            parent,
            &AddOrUpdateUserReq {
                secret_key: parent_secret.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create parent user");
        iam.policy_db_set(parent, UserType::Reg, false, parent)
            .await
            .expect("attach parent policy");

        let bucket_only_user = "integrity-bucket-only";
        let bucket_only_secret = "integrityBucketOnlySecret123";
        let bucket_only_policy = Policy::parse_config(
            br#"{
                "Version":"2012-10-17",
                "Statement":[
                    {"Effect":"Allow","Action":["admin:InspectData"],"Resource":["arn:aws:s3:::photos"]}
                ]
            }"#,
        )
        .expect("bucket-only policy parses");
        iam.set_policy(bucket_only_user, bucket_only_policy)
            .await
            .expect("store bucket-only policy");
        iam.create_user(
            bucket_only_user,
            &AddOrUpdateUserReq {
                secret_key: bucket_only_secret.to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create bucket-only user");
        iam.policy_db_set(bucket_only_user, UserType::Reg, false, bucket_only_user)
            .await
            .expect("attach bucket-only policy");

        let app = Arc::new(AppContext::with_default_interfaces(
            Arc::clone(&env.ecstore),
            Arc::clone(&iam),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(root));
        publish_test_app_context(Arc::clone(&app));
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));

        // Bounded service account 1: bucket root + single named object.
        let single_object_session = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"admin:InspectData",
                 "Resource":["arn:aws:s3:::photos","arn:aws:s3:::photos/public/ok.bin"]}
            ]}"#,
        )
        .expect("single-object session policy parses");
        let (bounded_single, _) = iam
            .new_service_account(
                parent,
                None,
                rustfs_iam::sys::NewServiceAccountOpts {
                    session_policy: Some(single_object_session),
                    ..Default::default()
                },
            )
            .await
            .expect("create single-object bounded service account");

        // Bounded service account 2: literal prefix + single named object (prefix passes initial gate,
        // so only per-object authorization blocks sibling keys like public/other.bin).
        let prefix_and_one_session = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"admin:InspectData",
                 "Resource":["arn:aws:s3:::photos/public/","arn:aws:s3:::photos/public/ok.bin"]}
            ]}"#,
        )
        .expect("prefix+object session policy parses");
        let (bounded_prefix_literal, _) = iam
            .new_service_account(
                parent,
                None,
                rustfs_iam::sys::NewServiceAccountOpts {
                    session_policy: Some(prefix_and_one_session),
                    ..Default::default()
                },
            )
            .await
            .expect("create literal-prefix bounded service account");

        // Bounded service account 3: wildcard prefix allow.
        let prefix_wildcard_session = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"admin:InspectData",
                 "Resource":["arn:aws:s3:::photos/public/*"]}
            ]}"#,
        )
        .expect("wildcard-prefix session policy parses");
        let (bounded_public_wildcard, _) = iam
            .new_service_account(
                parent,
                None,
                rustfs_iam::sys::NewServiceAccountOpts {
                    session_policy: Some(prefix_wildcard_session),
                    ..Default::default()
                },
            )
            .await
            .expect("create wildcard-prefix bounded service account");

        let mut bucket_router = matchit::Router::new();
        bucket_router.insert("/{bucket}", ()).unwrap();

        let call_inventory = |uri: &str, ak: &str, sk: &str| {
            let req = TestRequest::new(Method::GET, uri)
                .credentials(ak, sk, None)
                .extension(slot.clone())
                .build();
            GetBucketIntegrityInventoryV5Handler.call(req, bucket_router.at("/photos").unwrap().params)
        };

        // 1. Bounded SA with ["photos", "photos/public/ok.bin"] is denied on empty prefix (detail & summary)
        // and on broader prefix=public/, but allowed when scoped strictly to prefix=public/ok.bin.
        for denied_uri in [
            "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL",
            "/rustfs/admin/v5/buckets/photos/integrityInventory",
            "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL&prefix=public%2F",
        ] {
            let err = call_inventory(denied_uri, &bounded_single.access_key, &bounded_single.secret_key)
                .await
                .expect_err("bounded session must not enumerate objects outside session policy");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "uri={denied_uri}");
        }

        let ok_resp = call_inventory(
            "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL&prefix=public%2Fok.bin",
            &bounded_single.access_key,
            &bounded_single.secret_key,
        )
        .await
        .expect("bounded session must succeed when scoped strictly to permitted key");
        let (status, _, mut body) = ok_resp.into_parts();
        assert_eq!(status, StatusCode::OK);
        let detail: Value = serde_json::from_slice(&body.store_all_limited(16 * 1024).await.unwrap()).expect("detail JSON");
        let keys: Vec<&str> = detail["items"]
            .as_array()
            .expect("items array")
            .iter()
            .map(|item| item["key"].as_str().expect("item key"))
            .collect();
        assert_eq!(keys, vec!["public/ok.bin"]);

        let summary_resp = call_inventory(
            "/rustfs/admin/v5/buckets/photos/integrityInventory?prefix=public%2Fok.bin",
            &bounded_single.access_key,
            &bounded_single.secret_key,
        )
        .await
        .expect("bounded session summary must succeed for permitted key");
        assert_eq!(summary_resp.into_parts().0, StatusCode::OK);

        // 2. Bounded SA with ["photos/public/", "photos/public/ok.bin"] passes initial prefix admission
        // for prefix=public/, so per-object authorization must fail closed on public/other.bin.
        let err = call_inventory(
            "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL&prefix=public%2F",
            &bounded_prefix_literal.access_key,
            &bounded_prefix_literal.secret_key,
        )
        .await
        .expect_err("bounded session with literal prefix must not read sibling public/other.bin");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        let ok_resp = call_inventory(
            "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL&prefix=public%2Fok.bin",
            &bounded_prefix_literal.access_key,
            &bounded_prefix_literal.secret_key,
        )
        .await
        .expect("bounded literal-prefix session must succeed on permitted key");
        assert_eq!(ok_resp.into_parts().0, StatusCode::OK);

        // 3. Bounded SA with wildcard prefix ["photos/public/*"] succeeds for prefix=public/ and fails on empty prefix.
        let err = call_inventory(
            "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL",
            &bounded_public_wildcard.access_key,
            &bounded_public_wildcard.secret_key,
        )
        .await
        .expect_err("wildcard prefix session must not enumerate whole bucket");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);

        let ok_resp = call_inventory(
            "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL&prefix=public%2F",
            &bounded_public_wildcard.access_key,
            &bounded_public_wildcard.secret_key,
        )
        .await
        .expect("wildcard prefix session must succeed on matching prefix");
        let (status, _, mut body) = ok_resp.into_parts();
        assert_eq!(status, StatusCode::OK);
        let detail: Value = serde_json::from_slice(&body.store_all_limited(16 * 1024).await.unwrap()).expect("detail JSON");
        let keys: Vec<&str> = detail["items"]
            .as_array()
            .expect("items array")
            .iter()
            .map(|item| item["key"].as_str().expect("item key"))
            .collect();
        assert_eq!(keys, vec!["public/ok.bin", "public/other.bin"]);

        // 4. Non-bounded regular user with bucket-only IAM policy still works as before.
        let legacy_resp = call_inventory(
            "/rustfs/admin/v5/buckets/photos/integrityInventory?view=DETAIL",
            bucket_only_user,
            bucket_only_secret,
        )
        .await
        .expect("non-bounded bucket-only IAM policy must remain allowed");
        assert_eq!(legacy_resp.into_parts().0, StatusCode::OK);
    });
}
