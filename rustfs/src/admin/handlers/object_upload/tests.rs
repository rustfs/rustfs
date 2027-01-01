// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::receipt::{Part, Publication};
use super::*;
use proptest::prelude::*;

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Cut {
    BeforeDescriptor,
    BeforeInstall,
    BeforePublication,
    LatePrecondition,
    BeforePart,
    AfterPart,
    AfterPublication,
    BeforeCleanup,
    AfterAbort,
    DuringCleanup,
}

static CUT: std::sync::Mutex<Option<(Uuid, Cut)>> = std::sync::Mutex::new(None);

fn interrupt(input: &Value, at: Cut) {
    let id = canonical_id(input["requestId"].as_str().unwrap()).unwrap();
    assert!(CUT.lock().unwrap().replace((id, at)).is_none());
}

pub(super) fn disconnect(id: Uuid, at: Cut) -> S3Result<()> {
    let mut active = CUT.lock().unwrap();
    if *active == Some((id, at)) {
        *active = None;
        return Err(unavailable());
    }
    Ok(())
}

fn input(size: u64) -> Value {
    json!({
        "requestId":Uuid::new_v4(),
        "file":{"object":"winter/湖 + 1.jpg","sizeBytes":size.to_string(),"contentType":"image/jpeg",
            "metadata":{"author":"studio"},"writePolicy":"CREATE_ONLY"}
    })
}

fn plan(value: Value) -> S3Result<Plan> {
    Plan::new("photos".into(), serde_json::from_value(value).map_err(|_| invalid())?)
}

pub(super) fn open(size: u64) -> Session {
    let key = Key {
        deployment: Uuid::new_v4(),
        owner: [9; 32],
        id: Uuid::new_v4(),
    };
    let mut row = Session::new(key, plan(input(size)).unwrap(), Uuid::new_v4());
    row.state = State::Open;
    if row.plan.multipart() {
        row.installation = Some(receipt::Installation {
            upload_id: "not-a-public-token".into(),
            pool: 1,
            set: 0,
            write_quorum: 3,
            data_dir: Uuid::new_v4(),
            version_id: None,
            source_digest: [9; 32],
            disks: (0..4).map(|_| Uuid::new_v4()).collect(),
            eligible: vec![true; 4],
            installed: vec![true, true, true, false],
        });
    }
    row
}

#[test]
fn object_upload_plans_zero_single_and_native_parts() {
    let mib = 1024 * 1024;
    for (size, count, last) in [(0, 0, 0), (4096, 1, 4096), (8 * mib, 1, 8 * mib), (8 * mib + 1, 2, 1)] {
        let row = open(size);
        row.validate(row.key).unwrap();
        assert_eq!(row.plan.part_count, count);
        assert!(row.plan.bytes(0).is_err());
        assert!(row.plan.bytes(count + 1).is_err());
        if count != 0 {
            assert_eq!(row.plan.bytes(count).unwrap(), last);
        }
        let wire = row.render().unwrap();
        assert_eq!(wire["sizeBytes"], size.to_string());
        assert_eq!(wire["partSizeBytes"], "8388608");
        assert_eq!(wire["object"], "winter/湖 + 1.jpg");
        assert!(!wire.to_string().contains("not-a-public-token"));
    }
    for bad in ["-1", "03", "1.0", "+1", "18446744073709551615"] {
        let mut value = input(1);
        value["file"]["sizeBytes"] = json!(bad);
        assert!(plan(value).is_err());
    }
    let mut value = input(10_000 * 5 * mib + 1);
    value["file"]["partSizeBytes"] = json!((5 * mib).to_string());
    assert!(plan(value).is_err());
}

#[test]
fn object_upload_fails_closed_on_unknown_or_ambiguous_intents() {
    for field in [
        json!({"force":true}),
        json!({"contentType":null}),
        json!({"metadata":{"Title":"one","title":"two"}}),
        json!({"writePolicy":"OVERWRITE","ifNoneMatch":"*"}),
        json!({"metadata":{"a":"\na"}}),
        json!({"tags":[{"key":"a","value":"1"},{"key":"a","value":"2"}]}),
        json!({"retention":["GOVERNANCE","2035-01-01T00:00:00Z"]}),
        json!({"serverSideEncryption":"SSE-C"}),
        json!({"sha256":"not-hex"}),
        json!({"partSizeBytes":"1"}),
    ] {
        let mut value = input(1);
        value["file"]
            .as_object_mut()
            .unwrap()
            .extend(field.as_object().unwrap().clone());
        assert!(plan(value).is_err(), "{field}");
    }
}

#[test]
fn object_upload_manifest_is_bound_to_owner_generation_and_exact_parts() {
    let mut row = open(13);
    let part = Part {
        number: 1,
        size: 13,
        sha256: "a".repeat(64),
        stage: Uuid::new_v4(),
        native_etag: None,
    };
    let etag = row.etag();
    row.parts.insert(1, part);
    row.parts_revision = Uuid::new_v4();
    assert_eq!(row.etag(), etag);
    row.publication = Some(Publication {
        request: Complete {
            etag,
            request_id: Uuid::new_v4().to_string(),
            sha256: None,
        },
        id: Uuid::new_v4(),
        parts_revision: row.parts_revision,
        manifest_digest: row.manifest_digest().unwrap(),
        result: None,
        staging_released: false,
        effects: Default::default(),
    });
    row.state = State::Reconciling;
    row.validate(row.key).unwrap();
    let restored: Session = serde_json::from_slice(&serde_json::to_vec(&row).unwrap()).unwrap();
    restored.validate(row.key).unwrap();
    assert!(restored.active().is_err());
    assert!(restored.cancel_condition().is_err());
    for wrong in [
        Key {
            owner: [0; 32],
            ..row.key
        },
        Key {
            deployment: Uuid::new_v4(),
            ..row.key
        },
    ] {
        assert!(row.validate(wrong).is_err());
    }
    row.parts.get_mut(&1).unwrap().sha256 = "b".repeat(64);
    assert!(row.validate(row.key).is_err());
}

#[test]
fn object_upload_cancel_views_are_minimal_and_bound_to_the_original_request() {
    let mut row = open(10 * 1024 * 1024);
    let name = row.name();
    assert_eq!(row.cancel_condition().unwrap(), json!({"name":name,"etag":row.etag()}));
    let id = Uuid::new_v4().to_string();
    row.cancellation = Some(Cancel {
        request_id: id.clone(),
        etag: row.etag(),
    });
    for state in [State::Aborting, State::CleanupPending, State::Aborted] {
        row.state = state;
        row.validate(row.key).unwrap();
        assert!(row.active().is_err());
        assert!(row.cancel_result(Some(&Uuid::new_v4().to_string())).is_err());
        let mut expected = json!({"name":name,"state":state});
        if state != State::Aborted {
            expected["retryAfterSeconds"] = json!(5);
        }
        assert_eq!(row.cancel_result(Some(&id)).unwrap(), expected);
    }
    for raw in [
        "view=CANCEL_CONDITION&pageSize=5",
        "view=SESSION&cancelRequestId=x",
        "view=CANCEL_RESULT",
    ] {
        assert!(parse_query::<Get>(Some(raw)).unwrap().validate(true).is_err());
    }
    let query: Get = parse_query(Some("view=CANCEL_CONDITION")).unwrap();
    assert!(query.validate(false).is_err());
    query.validate(true).unwrap();
}

#[test]
fn object_upload_requires_exact_digest_and_raw_body() {
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static("application/octet-stream"));
    let digest = "sha-256=:rX+sslhvxulmwATX0dFrAk9YBf98tHx6hdq9i0iJLKc=:";
    headers.insert("content-digest", HeaderValue::from_static(digest));
    assert_eq!(
        content_digest(&headers).unwrap(),
        "ad7facb2586fc6e966c004d7d1d16b024f5805ff7cb47c7a85dabd8b48892ca7"
    );
    headers.append("content-digest", HeaderValue::from_static(digest));
    assert!(content_digest(&headers).is_err());
    headers.insert("content-digest", HeaderValue::from_static(digest));
    headers.insert(header::CONTENT_ENCODING, HeaderValue::from_static("gzip"));
    assert!(content_digest(&headers).is_err());
}

proptest! {
    #[test]
    fn object_upload_part_numbers_are_canonical(raw in any::<String>()) {
        if let Ok(number) = part_number(&raw) {
            prop_assert!((1..=10_000).contains(&number));
            prop_assert_eq!(raw,number.to_string());
        }
    }

    #[test]
    fn object_upload_rejects_duplicate_metadata(name in "[a-zA-Z0-9_-]{1,32}") {
        let body = format!(r#"{{"object":"literal","sizeBytes":"0","metadata":{{"{name}":"a","{name}":"b"}}}}"#);
        prop_assert!(serde_json::from_str::<protocol::File>(&body).is_err());
    }

    #[test]
    fn object_upload_rejects_noncanonical_digests(value in any::<Vec<u8>>()) {
        let Ok(value) = HeaderValue::from_bytes(&value) else { return Ok(()) };
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE,HeaderValue::from_static("application/octet-stream"));
        headers.insert("content-digest",value);
        if let Ok(digest) = content_digest(&headers) {
            prop_assert!(protocol::valid_digest(&digest));
        }
    }
}

async fn response(response: S3Result<AdminResponse>) -> Value {
    let (status, _, mut body) = response.unwrap().into_parts();
    assert_eq!(status, StatusCode::OK);
    serde_json::from_slice(&body.store_all_limited(16 * 1024).await.unwrap()).unwrap()
}

#[test]
fn object_upload_put_admission_consumes_one_frozen_revision() {
    use crate::admin::operation::test_support::TestRequest;
    crate::app::gating_test_env::run_isolated_root_test("object-upload-put-admission", || async {
        let dir = tempfile::tempdir().unwrap();
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .init_bucket_metadata(true)
            .build()
            .await;
        let store = env.ecstore;
        let mut session = open(0);
        session.key.deployment = store.id;
        let key = session.key;
        let id = Uuid::new_v4();
        session.publication = Some(Publication {
            id,
            request: Complete {
                etag: session.etag(),
                request_id: Uuid::new_v4().to_string(),
                sha256: None,
            },
            parts_revision: session.parts_revision,
            manifest_digest: session.manifest_digest().unwrap(),
            result: None,
            staging_released: false,
            effects: Default::default(),
        });
        session.state = State::Finalizing;
        let current = store.clone();
        with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
            let mut claim = Claim::acquire(current, guard, key).await?;
            claim.row = Some(session);
            claim.save().await?;
            let mut request = TestRequest::new(Method::PUT, "/photos/empty").build();
            claim.arm_put(request.envelope_mut())?;
            let admit = request.envelope_mut().admin_upload_commit.take().unwrap();
            let (left, right) = tokio::join!(admit(), admit());
            assert_ne!(left, right, "only the original revision can authorize a PUT rename");
            assert!(!admit().await, "a lost admission response cannot issue another write");
            Ok::<_, S3Error>(())
        })
        .await
        .unwrap()
        .unwrap();
        let (pending, _) = key.read(&store).await.unwrap().unwrap();
        assert!(pending.state == State::Reconciling);
        assert_eq!(pending.publication.as_ref().unwrap().id, id);
        assert!(pending.publication.as_ref().unwrap().result.is_none());
        assert!(pending.cancel_condition().is_err());
    });
}

#[test]
fn object_upload_authorizes_the_original_key_and_abort_independently() {
    use crate::admin::handlers::object_api::Routes;
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot, publish_test_app_context};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;

    crate::app::gating_test_env::run_isolated_root_test("object-upload-authority", || async {
        let dir = tempfile::tempdir().unwrap();
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .init_bucket_metadata(true)
            .build()
            .await;
        crate::admin::storage_api::runtime::bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
        env.make_bucket("photos", true).await;
        ObjectStore::new(env.ecstore.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(env.ecstore.clone()).await.unwrap();
        let principal = "object-upload-test";
        let secret = Uuid::new_v4().to_string();
        let policy = |action: &str| {
            let value = json!({
                "Version":"2012-10-17",
                "Statement":[{"Effect":"Allow", "Action":[action], "Resource":["arn:aws:s3:::photos/allowed/*"]}]
            });
            Policy::parse_config(&serde_json::to_vec(&value).unwrap()).unwrap()
        };
        iam.set_policy(principal, policy("s3:PutObject")).await.unwrap();
        iam.create_user(
            principal,
            &AddOrUpdateUserReq {
                secret_key: secret.clone(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        iam.policy_db_set(principal, UserType::Reg, false, principal).await.unwrap();
        let app = Arc::new(AppContext::with_default_interfaces(
            env.ecstore.clone(),
            iam.clone(),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "test-upload-root".to_owned(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        publish_test_app_context(app.clone());
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));
        let routes = Routes::from_contract().unwrap();
        let request = |method: Method, path: &str| {
            TestRequest::new(method, format!("/rustfs/admin/{path}"))
                .extension(slot.clone())
                .credentials(principal, &secret, None)
                .console_enabled(true)
                .header("host", "console.test")
                .header("x-rustfs-admin-contract", "distributed-v2")
        };
        let post = |path: &str, data: &Value| {
            request(Method::POST, path)
                .header("content-type", "application/json")
                .body(data.to_string())
                .build()
        };
        let create = |data: &Value| post("buckets/photos/objectUploads", data);
        for difference in [
            json!({"object":"adjacent/test"}),
            json!({"tags":[{"key":"a","value":"b"}]}),
            json!({"legalHoldEnabled":true}),
        ] {
            let mut data = input(0);
            data["file"]["object"] = json!("allowed/empty");
            data["file"]
                .as_object_mut()
                .unwrap()
                .extend(difference.as_object().unwrap().clone());
            let error = routes.call(create(&data)).await.unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::AccessDenied, "{error} for {difference}");
        }
        for size in [0, 3, 5 * 1024 * 1024 + 1] {
            let mut data = input(size);
            data["file"]["object"] = json!(format!("allowed/湖 + {size}"));
            data["file"]["partSizeBytes"] = json!("5242880");
            if size > 5 * 1024 * 1024 {
                for cut in [Cut::BeforeDescriptor, Cut::BeforeInstall] {
                    interrupt(&data, cut);
                    assert_eq!(routes.call(create(&data)).await.unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
                }
                let lookup = format!("objectUploads/{}?view=SESSION&pageSize=1", data["requestId"].as_str().unwrap());
                let pending = response(routes.call(request(Method::GET, &lookup).build()).await).await;
                assert_eq!(pending["state"], "INSTALLING");
                let resume = || {
                    request(Method::GET, &lookup)
                        .header("x-rustfs-admin-features", "RECOVERY_DETAILS,UPLOAD_RECOVERY_REASON")
                        .build()
                };
                iam.set_policy(principal, policy("s3:AbortMultipartUpload")).await.unwrap();
                assert_eq!(routes.call(resume()).await.unwrap_err().code(), &S3ErrorCode::AccessDenied);
                iam.set_policy(principal, policy("s3:PutObject")).await.unwrap();
                let restored = response(routes.call(resume()).await).await;
                assert_eq!(restored["state"], "OPEN");
                assert_eq!(restored["name"], pending["name"]);
                assert_eq!(restored["parts"], json!([]));
            }
            let row = response(routes.call(create(&data)).await).await;
            assert_eq!(row["state"], "OPEN");
            assert_eq!(response(routes.call(create(&data)).await).await, row);
            let mut changed = data.clone();
            changed["file"]["writePolicy"] = json!("OVERWRITE");
            assert_eq!(routes.call(create(&changed)).await.unwrap_err().status_code(), Some(StatusCode::CONFLICT));
            let name = row["name"].as_str().unwrap();
            let mut whole = Sha256::new();
            for number in 1..=row["partCount"].as_u64().unwrap() {
                let count = (size - (number - 1) * 5 * 1024 * 1024).min(5 * 1024 * 1024);
                let bytes = bytes::Bytes::from(vec![number as u8; count as usize]);
                whole.update(&bytes);
                let digest = format!("sha-256=:{}:", base64_simd::STANDARD.encode_to_string(Sha256::digest(&bytes)));
                let write = || {
                    request(Method::PUT, &format!("media/{name}/parts/{number}"))
                        .header("content-type", "application/octet-stream")
                        .header("content-digest", &digest)
                        .body(bytes.clone())
                        .build()
                };
                if row["partCount"] == 2 {
                    interrupt(&data, if number == 1 { Cut::BeforePart } else { Cut::AfterPart });
                    assert_eq!(routes.call(write()).await.unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
                }
                let first = response(routes.call(write()).await).await;
                assert_eq!(first, response(routes.call(write()).await).await);
            }
            let progress = response(routes.call(request(Method::GET, name).build()).await).await;
            assert_eq!(progress["receivedBytes"], size.to_string());
            assert_eq!(progress["etag"], row["etag"]);
            let finish = format!("{name}:complete");
            let mut complete = json!({"etag":row["etag"],"requestId":Uuid::new_v4(),"sha256":"0".repeat(64)});
            assert_eq!(routes.call(post(&finish, &complete)).await.unwrap_err().code(), &S3ErrorCode::BadDigest);
            complete["sha256"] = json!(faster_hex::hex_string(&whole.finalize()));
            interrupt(&data, Cut::BeforePublication);
            assert_eq!(
                routes.call(post(&finish, &complete)).await.unwrap_err().code(),
                &S3ErrorCode::ServiceUnavailable
            );
            let pending = response(routes.call(request(Method::GET, name).build()).await).await;
            assert_eq!(pending["state"], if row["partCount"] == 2 { "RECONCILING" } else { "FINALIZING" });
            assert_eq!(pending["partsRevision"], progress["partsRevision"]);
            let mut other = complete.clone();
            other["requestId"] = json!(Uuid::new_v4());
            assert_eq!(
                routes.call(post(&finish, &other)).await.unwrap_err().status_code(),
                Some(StatusCode::CONFLICT)
            );
            if size == 0 {
                // The target was already published by the admitted owner
                // when a contender observes a conditional failure.
                interrupt(&data, Cut::LatePrecondition);
            } else {
                interrupt(
                    &data,
                    if size == 3 {
                        Cut::BeforeCleanup
                    } else {
                        Cut::AfterPublication
                    },
                );
                assert_eq!(
                    routes.call(post(&finish, &complete)).await.unwrap_err().code(),
                    &S3ErrorCode::ServiceUnavailable
                );
                // The service can settle proof and private staging without the
                // disconnected writer returning or granting it Abort.
                let _ = sweep(env.ecstore.clone(), None).await.unwrap();
            }
            let first = response(routes.call(post(&finish, &complete)).await).await;
            assert_eq!(first["object"], row["object"]);
            assert_eq!(first["sizeBytes"], size.to_string());
            assert!(first.get("revision").is_some());
            assert_eq!(first.as_object().unwrap().len(), 3, "write-only projection");
            assert_eq!(first, response(routes.call(post(&finish, &complete)).await).await);
            if size == 3 {
                let rw = json!({
                    "Version":"2012-10-17",
                    "Statement":[{"Effect":"Allow","Action":["s3:PutObject","s3:GetObjectVersion"],"Resource":["arn:aws:s3:::photos/allowed/*"]}]
                });
                iam.set_policy(principal, Policy::parse_config(&serde_json::to_vec(&rw).unwrap()).unwrap())
                    .await
                    .unwrap();
                let full = response(routes.call(post(&finish, &complete)).await).await;
                for field in ["versionId", "contentEtag", "lastModified"] {
                    assert!(full[field].is_string(), "expected {field} after a versioned read grant: {full}");
                }
                iam.set_policy(principal, policy("s3:PutObject")).await.unwrap();
                assert_eq!(response(routes.call(post(&finish, &complete)).await).await, first);
                assert_eq!(response(routes.call(request(Method::GET, name).build()).await).await["result"], first);
            }
        }
        let mut blocked = input(0);
        blocked["file"]["object"] = json!("allowed/湖 + 0");
        let existing = response(routes.call(create(&blocked)).await).await;
        let complete = json!({"etag":existing["etag"],"requestId":Uuid::new_v4()});
        let finish = format!("{}:complete", existing["name"].as_str().unwrap());
        for _ in 0..2 {
            assert_eq!(
                routes.call(post(&finish, &complete)).await.unwrap_err().code(),
                &S3ErrorCode::PreconditionFailed
            );
        }
        let mut data = input(10 * 1024 * 1024);
        data["file"]["object"] = json!("allowed/cancel");
        let row = response(routes.call(create(&data)).await).await;
        let name = row["name"].as_str().unwrap();
        let minimal = |method: Method, query: &str| {
            request(method, &format!("{name}?{query}"))
                .header("x-rustfs-admin-features", "UPLOAD_CANCEL_VIEW")
                .build()
        };
        assert_eq!(
            routes
                .call(minimal(Method::GET, "view=CANCEL_CONDITION"))
                .await
                .unwrap_err()
                .code(),
            &S3ErrorCode::AccessDenied
        );
        iam.set_policy(principal, policy("s3:AbortMultipartUpload")).await.unwrap();
        assert_eq!(
            routes.call(request(Method::GET, name).build()).await.unwrap_err().code(),
            &S3ErrorCode::AccessDenied
        );
        let condition = response(routes.call(minimal(Method::GET, "view=CANCEL_CONDITION")).await).await;
        assert_eq!(condition, json!({"name":name,"etag":row["etag"]}));
        let id = Uuid::new_v4();
        let query = format!("etag={}&requestId={id}", urlencoding::encode(condition["etag"].as_str().unwrap()));
        interrupt(&data, Cut::AfterAbort);
        assert_eq!(
            routes.call(minimal(Method::DELETE, &query)).await.unwrap_err().code(),
            &S3ErrorCode::ServiceUnavailable
        );
        let get = format!("view=CANCEL_RESULT&cancelRequestId={id}");
        iam.set_policy(principal, policy("s3:PutObject")).await.unwrap();
        assert_eq!(
            routes.call(minimal(Method::GET, &get)).await.unwrap_err().code(),
            &S3ErrorCode::AccessDenied
        );
        iam.set_policy(principal, policy("s3:AbortMultipartUpload")).await.unwrap();
        interrupt(&data, Cut::DuringCleanup);
        assert_eq!(
            routes.call(minimal(Method::GET, &get)).await.unwrap_err().code(),
            &S3ErrorCode::ServiceUnavailable
        );
        let result = response(routes.call(minimal(Method::GET, &get)).await).await;
        assert_eq!(result, json!({"name":name,"state":"ABORTED"}));
        assert_eq!(result, response(routes.call(minimal(Method::GET, &get)).await).await);
        assert_eq!(result, response(routes.call(minimal(Method::DELETE, &query)).await).await);
    });
}

#[test]
fn object_upload_null_version_receipt_projection_under_existing_object_tag_policy() {
    use crate::admin::handlers::object_api::Routes;
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot, publish_test_app_context};
    use crate::admin::storage_api::metadata::BUCKET_VERSIONING_CONFIG;
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;

    crate::app::gating_test_env::run_isolated_root_test("object-upload-null-version-tag", || async {
        let dir = tempfile::tempdir().unwrap();
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .init_bucket_metadata(true)
            .build()
            .await;
        crate::admin::storage_api::runtime::bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
        env.make_bucket("photos", true).await;
        env.ecstore
            .update_bucket_metadata_config(
                "photos",
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Suspended</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .unwrap();
        ObjectStore::new(env.ecstore.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(env.ecstore.clone()).await.unwrap();
        let principal = "null-version-uploader";
        let secret = Uuid::new_v4().to_string();
        let policy = json!({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:PutObject", "s3:PutObjectTagging"],
                    "Resource": ["arn:aws:s3:::photos/suspended/*"]
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObjectVersion"],
                    "Resource": ["arn:aws:s3:::photos/suspended/*"],
                    "Condition": {
                        "StringEquals": {
                            "s3:versionid": "null",
                            "s3:ExistingObjectTag/security": "public"
                        }
                    }
                }
            ]
        });
        iam.set_policy(principal, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.create_user(
            principal,
            &AddOrUpdateUserReq {
                secret_key: secret.clone(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        iam.policy_db_set(principal, UserType::Reg, false, principal).await.unwrap();
        let app = Arc::new(AppContext::with_default_interfaces(
            env.ecstore.clone(),
            iam.clone(),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "test-upload-null-root".to_owned(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        publish_test_app_context(app.clone());
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));
        let routes = Routes::from_contract().unwrap();
        let request = |method: Method, path: &str| {
            TestRequest::new(method, format!("/rustfs/admin/{path}"))
                .extension(slot.clone())
                .credentials(principal, &secret, None)
                .console_enabled(true)
                .header("host", "console.test")
                .header("x-rustfs-admin-contract", "distributed-v2")
        };
        let post = |path: &str, data: &Value| {
            request(Method::POST, path)
                .header("content-type", "application/json")
                .body(data.to_string())
                .build()
        };

        for (tag, expect_full) in [("public", true), ("private", false)] {
            let mut create = input(3);
            create["file"]["object"] = json!(format!("suspended/{tag}"));
            create["file"]["tags"] = json!([{"key": "security", "value": tag}]);
            let row = response(routes.call(post("buckets/photos/objectUploads", &create)).await).await;
            let name = row["name"].as_str().unwrap();
            let bytes = bytes::Bytes::from_static(b"abc");
            let digest = format!("sha-256=:{}:", base64_simd::STANDARD.encode_to_string(Sha256::digest(&bytes)));
            response(
                routes
                    .call(
                        request(Method::PUT, &format!("media/{name}/parts/1"))
                            .header("content-type", "application/octet-stream")
                            .header("content-digest", &digest)
                            .body(bytes)
                            .build(),
                    )
                    .await,
            )
            .await;
            let complete = json!({"etag": row["etag"], "requestId": Uuid::new_v4()});
            let result = response(routes.call(post(&format!("{name}:complete"), &complete)).await).await;
            if expect_full {
                assert_eq!(result["versionId"], "null", "expected null versionId projection: {result}");
                assert!(result["contentEtag"].is_string());
                assert!(result["lastModified"].is_string());
            } else {
                assert!(result.get("versionId").is_none(), "denied tag must omit versionId: {result}");
                assert!(result.get("contentEtag").is_none());
                assert!(result.get("lastModified").is_none());
            }
        }
    });
}

#[test]
fn object_upload_allows_concurrent_distinct_parts_nonblocking_get_delete_and_complete_without_sha256() {
    use crate::admin::handlers::object_api::Routes;
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, ServerContextSlot, publish_test_app_context};
    use crate::storage::storage_api::{RUSTFS_META_BUCKET, contract::list::ListOperations as _};
    use rustfs_iam::store::{
        Store as _, UserType,
        object::{IAM_CONFIG_PREFIX, ObjectStore},
    };
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
    use rustfs_policy::policy::Policy;
    use tokio::sync::Notify;

    crate::app::gating_test_env::run_isolated_root_test("object-upload-concurrency", || async {
        let dir = tempfile::tempdir().unwrap();
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .base_dir(dir.path())
            .init_bucket_metadata(true)
            .build()
            .await;
        crate::admin::storage_api::runtime::bootstrap_ctx().set_endpoints(env.endpoint_pools.clone());
        env.make_bucket("photos", true).await;
        ObjectStore::new(env.ecstore.clone())
            .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
            .await
            .unwrap();
        let iam = rustfs_iam::build_iam_sys(env.ecstore.clone()).await.unwrap();
        let principal = "concurrent-uploader";
        let secret = Uuid::new_v4().to_string();
        let policy = json!({
            "Version": "2012-10-17",
            "Statement": [{
                "Effect": "Allow",
                "Action": ["s3:PutObject", "s3:AbortMultipartUpload", "s3:GetObject", "s3:GetObjectVersion"],
                "Resource": ["arn:aws:s3:::photos/concurrent/*"]
            }]
        });
        iam.set_policy(principal, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.create_user(
            principal,
            &AddOrUpdateUserReq {
                secret_key: secret.clone(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .unwrap();
        iam.policy_db_set(principal, UserType::Reg, false, principal).await.unwrap();
        let app = Arc::new(AppContext::with_default_interfaces(
            env.ecstore.clone(),
            iam.clone(),
            Arc::new(rustfs_kms::KmsServiceManager::new()),
        ));
        assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "test-concurrent-root".to_owned(),
            secret_key: Uuid::new_v4().to_string(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        publish_test_app_context(app.clone());
        let slot = ServerContextSlot::new();
        assert!(slot.install(app));
        let routes = Arc::new(Routes::from_contract().unwrap());
        let request = |method: Method, path: &str| {
            TestRequest::new(method, format!("/rustfs/admin/{path}"))
                .extension(slot.clone())
                .credentials(principal, &secret, None)
                .console_enabled(true)
                .header("host", "console.test")
                .header("x-rustfs-admin-contract", "distributed-v2")
        };
        let post = |path: &str, data: &Value| {
            request(Method::POST, path)
                .header("content-type", "application/json")
                .body(data.to_string())
                .build()
        };

        // 1. Concurrent distinct parts + non-blocking GET while part 1 is streaming.
        let part_size: u64 = 5 * 1024 * 1024;
        let mut create = input(part_size + 16);
        create["file"]["object"] = json!("concurrent/two-parts");
        create["file"]["partSizeBytes"] = json!(part_size.to_string());
        let row = response(routes.call(post("buckets/photos/objectUploads", &create)).await).await;
        let name = row["name"].as_str().unwrap().to_owned();

        let p1_bytes = bytes::Bytes::from(vec![1u8; part_size as usize]);
        let p1_digest = format!("sha-256=:{}:", base64_simd::STANDARD.encode_to_string(Sha256::digest(&p1_bytes)));
        let p1_started = Arc::new(Notify::new());
        let p1_release = Arc::new(Notify::new());
        let p1_stream = {
            let started = p1_started.clone();
            let release = p1_release.clone();
            let head = p1_bytes.slice(0..1024);
            let tail = p1_bytes.slice(1024..);
            futures_util::stream::unfold(0u8, move |step| {
                let started = started.clone();
                let release = release.clone();
                let head = head.clone();
                let tail = tail.clone();
                async move {
                    match step {
                        0 => Some((Ok::<bytes::Bytes, std::io::Error>(head), 1)),
                        1 => {
                            started.notify_one();
                            release.notified().await;
                            Some((Ok(tail), 2))
                        }
                        _ => None,
                    }
                }
            })
        };
        let p1_req = request(Method::PUT, &format!("media/{name}/parts/1"))
            .header("content-type", "application/octet-stream")
            .header("content-digest", &p1_digest)
            .body(rustfs_s3_types::Body::from_stream(p1_stream))
            .build();
        let p1_task = {
            let routes = routes.clone();
            tokio::spawn(async move { routes.call(p1_req).await })
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), p1_started.notified())
            .await
            .expect("part 1 should enter streaming receive");

        // While part 1 is mid-stream, part 2 and GET must complete immediately without blocking on key.lock().
        let p2_bytes = bytes::Bytes::from(vec![2u8; 16]);
        let p2_digest = format!("sha-256=:{}:", base64_simd::STANDARD.encode_to_string(Sha256::digest(&p2_bytes)));
        let p2_req = request(Method::PUT, &format!("media/{name}/parts/2"))
            .header("content-type", "application/octet-stream")
            .header("content-digest", &p2_digest)
            .body(p2_bytes)
            .build();
        let p2_resp = tokio::time::timeout(std::time::Duration::from_secs(10), routes.call(p2_req))
            .await
            .expect("part 2 must not block behind in-flight part 1");
        assert_eq!(response(p2_resp).await["partNumber"], 2);

        let get_resp = tokio::time::timeout(std::time::Duration::from_secs(10), routes.call(request(Method::GET, &name).build()))
            .await
            .expect("GET must not block behind in-flight part 1");
        assert_eq!(response(get_resp).await["receivedBytes"], "16");

        // Release part 1 and confirm it completes cleanly.
        p1_release.notify_one();
        let p1_resp = tokio::time::timeout(std::time::Duration::from_secs(15), p1_task)
            .await
            .expect("part 1 task timeout")
            .expect("part 1 join");
        assert_eq!(response(p1_resp).await["partNumber"], 1);

        // 2. Delete all staged chunks before Complete without sha256 to prove verify_manifest short-circuits.
        let stage_prefix = format!("admin-v5/object-upload-data/{}/", env.ecstore.id);
        let staged = env
            .ecstore
            .clone()
            .list_objects_v2(RUSTFS_META_BUCKET, &stage_prefix, None, None, 100, false, None, false)
            .await
            .unwrap();
        assert!(!staged.objects.is_empty(), "expected staged chunks before deletion");
        for obj in staged.objects {
            com::delete_config(env.ecstore.clone(), &obj.name).await.unwrap();
        }
        let complete = json!({"etag": row["etag"], "requestId": Uuid::new_v4()});
        let finished = response(routes.call(post(&format!("{name}:complete"), &complete)).await).await;
        assert_eq!(finished["object"], "concurrent/two-parts");
        assert_eq!(finished["sizeBytes"], (part_size + 16).to_string());

        // 3. Concurrent DELETE while a part is streaming must complete immediately and abort the in-flight part.
        let mut cancel_create = input(part_size + 16);
        cancel_create["file"]["object"] = json!("concurrent/cancelled-mid-part");
        cancel_create["file"]["partSizeBytes"] = json!(part_size.to_string());
        let cancel_row = response(routes.call(post("buckets/photos/objectUploads", &cancel_create)).await).await;
        let cancel_name = cancel_row["name"].as_str().unwrap().to_owned();
        let c_started = Arc::new(Notify::new());
        let c_release = Arc::new(Notify::new());
        let c_stream = {
            let started = c_started.clone();
            let release = c_release.clone();
            let head = p1_bytes.slice(0..1024);
            let tail = p1_bytes.slice(1024..);
            futures_util::stream::unfold(0u8, move |step| {
                let started = started.clone();
                let release = release.clone();
                let head = head.clone();
                let tail = tail.clone();
                async move {
                    match step {
                        0 => Some((Ok::<bytes::Bytes, std::io::Error>(head), 1)),
                        1 => {
                            started.notify_one();
                            release.notified().await;
                            Some((Ok(tail), 2))
                        }
                        _ => None,
                    }
                }
            })
        };
        let c_req = request(Method::PUT, &format!("media/{cancel_name}/parts/1"))
            .header("content-type", "application/octet-stream")
            .header("content-digest", &p1_digest)
            .body(rustfs_s3_types::Body::from_stream(c_stream))
            .build();
        let c_task = {
            let routes = routes.clone();
            tokio::spawn(async move { routes.call(c_req).await })
        };
        tokio::time::timeout(std::time::Duration::from_secs(10), c_started.notified())
            .await
            .expect("cancel test part 1 should enter receive");

        let del_query = format!(
            "{cancel_name}?etag={}&requestId={}",
            urlencoding::encode(cancel_row["etag"].as_str().unwrap()),
            Uuid::new_v4()
        );
        let del_resp = tokio::time::timeout(
            std::time::Duration::from_secs(10),
            routes.call(request(Method::DELETE, &del_query).build()),
        )
        .await
        .expect("DELETE must not block behind in-flight part");
        assert_eq!(response(del_resp).await["state"], "ABORTED");

        c_release.notify_one();
        let c_err = tokio::time::timeout(std::time::Duration::from_secs(10), c_task)
            .await
            .expect("in-flight cancelled part should finish")
            .expect("join")
            .unwrap_err();
        assert_eq!(c_err.status_code(), Some(StatusCode::CONFLICT));
        // Orphan staged chunks written after cancel must be cleaned up.
        let remaining = env
            .ecstore
            .clone()
            .list_objects_v2(RUSTFS_META_BUCKET, &stage_prefix, None, None, 100, false, None, false)
            .await
            .unwrap();
        assert!(
            remaining.objects.is_empty(),
            "orphan chunks left behind after concurrent cancel: {:?}",
            remaining.objects.iter().map(|o| &o.name).collect::<Vec<_>>()
        );
    });
}
