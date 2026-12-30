// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::{signed_json, v5_json};
use super::*;
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::test::contract::object::{ObjectIO as _, ObjectOperations as _};
use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
use serde_json::{Value, json};

const BUCKET: &str = "admin-v5-versions";
const PATH: &str = "/rustfs/admin/v5/buckets/admin-v5-versions/objectVersions:search";
const KEY: &str = "scope/+%2F目录/ 文件&=#";
const READER: &str = "info-no-policy";
const HOST: &str = "localhost:9001";

#[test]
#[serial_test::serial]
fn admin_v5_versions_pages_only_the_exact_key_and_rechecks_permissions() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-object-versions", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, true).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let limited = json!({
            "Effect":"Allow", "Action":"s3:ListBucketVersions", "Resource":"arn:aws:s3:::admin-v5-versions",
            "Condition":{"StringEquals":{"s3:prefix":KEY},"NumericLessThanEquals":{"s3:max-keys":2}}
        });
        let mut delimited = limited.clone();
        delimited["Condition"]["StringEquals"]["s3:delimiter"] = json!("/");
        let deny = json!({"Effect":"Deny", "Action":"s3:ListBucketVersions", "Resource":"*"});
        for (user, statements) in [
            (READER, vec![limited.clone()]),
            ("info-unrelated", vec![delimited]),
            ("info-denied", vec![limited, deny]),
        ] {
            let policy = json!({"Version":"2012-10-17","Statement":statements});
            iam.set_policy(user, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
                .await
                .unwrap();
            iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        }
        let versioned = StorageObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let first = env
            .ecstore
            .put_object(BUCKET, KEY, &mut StoragePutObjReader::from_vec(b"first".to_vec()), &versioned)
            .await
            .unwrap();
        let deleted = env.ecstore.delete_object(BUCKET, KEY, versioned.clone()).await.unwrap();
        let latest = env
            .ecstore
            .put_object(BUCKET, KEY, &mut StoragePutObjReader::from_vec(b"latest".to_vec()), &versioned)
            .await
            .unwrap();
        for sibling in [format!("{KEY}-other"), format!("{KEY}/child"), "adjacent-other".to_owned()] {
            env.ecstore
                .put_object(BUCKET, &sibling, &mut StoragePutObjReader::from_vec(b"private".to_vec()), &versioned)
                .await
                .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post = |user, body: Value| answer(edge.clone(), signed_json(PATH, user, &serde_json::to_vec(&body).unwrap()));
        let request = json!({"object":KEY, "pageSize":1});
        for user in ["list-allowed", "info-unrelated", "info-denied"] {
            v5_json(post(user, request.clone()).await, StatusCode::FORBIDDEN);
        }
        for body in [
            json!({"object":KEY,"pageSize":3}),
            json!({"object":format!("{KEY}-other"),"pageSize":1}),
        ] {
            v5_json(post(READER, body).await, StatusCode::FORBIDDEN);
        }
        let page = v5_json(post(READER, request.clone()).await, StatusCode::OK);
        assert_eq!(page["objectVersions"].as_array().unwrap().len(), 1);
        let head = &page["objectVersions"][0];
        assert_eq!(head["object"], KEY);
        assert_eq!(head["versionId"], latest.version_id.unwrap().to_string());
        assert_eq!(head["latest"], true);
        assert_eq!(head["deleteMarker"], false);
        assert_eq!(head["sizeBytes"], "6");
        assert!(head["lastModified"].as_str().unwrap().ends_with('Z'));
        assert!(head["contentEtag"].is_string());
        let token = page["nextPageToken"].as_str().unwrap();
        assert!(!token.contains(KEY) && !token.contains(USER_SECRET));
        let resume = json!({"object":KEY,"pageToken":token,"pageSize":2});
        let tail = v5_json(post(READER, resume.clone()).await, StatusCode::OK);
        assert!(tail.get("nextPageToken").is_none());
        let rows = tail["objectVersions"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().all(|row| row["object"] == KEY && row["latest"] == false));
        assert_eq!(rows[0]["versionId"], deleted.version_id.unwrap().to_string());
        assert_eq!(rows[0]["deleteMarker"], true);
        assert!(rows[0].get("sizeBytes").is_none() && rows[0].get("contentEtag").is_none());
        assert_eq!(rows[1]["versionId"], first.version_id.unwrap().to_string());
        assert_eq!(rows[1]["deleteMarker"], false);
        assert_eq!(rows[1]["sizeBytes"], "5");
        let missing = v5_json(post(ROOT, json!({"object":"adjacent","pageSize":1})).await, StatusCode::OK);
        assert_eq!(missing, json!({"objectVersions":[]}));

        let root_page = v5_json(post(ROOT, request).await, StatusCode::OK);
        let root_token = root_page["nextPageToken"].as_str().unwrap();
        for body in [
            resume.clone(),
            json!({"object":format!("{KEY}/child"),"pageToken":root_token}),
            json!({"object":KEY,"pageToken":format!("{root_token}x")}),
        ] {
            let error = v5_json(post(ROOT, body).await, StatusCode::BAD_REQUEST);
            assert_eq!(error["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        }
        // A cursor carries no permission. Replacing the policy revokes the next page.
        iam.policy_db_set(READER, UserType::Reg, false, "list-allowed").await.unwrap();
        v5_json(post(READER, resume).await, StatusCode::FORBIDDEN);
        env.ecstore
            .delete_object(
                BUCKET,
                KEY,
                StorageObjectOptions {
                    version_id: Some(latest.version_id.unwrap().to_string()),
                    ..versioned
                },
            )
            .await
            .unwrap();
        let stale = v5_json(post(ROOT, json!({"object":KEY,"pageToken":root_token})).await, StatusCode::BAD_REQUEST);
        assert_eq!(stale["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_versions_preserves_null_and_rejects_malformed_or_disabled_search() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-object-versions-shape", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.put_object_bytes(BUCKET, KEY, b"plain".to_vec()).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let body = serde_json::to_vec(&json!({"object":KEY})).unwrap();
        let one = v5_json(answer(edge.clone(), signed_json(PATH, ROOT, &body)).await, StatusCode::OK);
        assert_eq!(one["objectVersions"][0]["object"], KEY);
        assert_eq!(one["objectVersions"][0]["versionId"], "null");
        assert_eq!(one["objectVersions"][0]["latest"], true);
        assert!(one.get("nextPageToken").is_none());
        for raw in [
            r#"{}"#,
            r#"["key",1]"#,
            r#"{"object":""}"#,
            r#"{"object":"key","prefix":"other"}"#,
            r#"{"object":"key","object":"other"}"#,
            r#"{"object":"key","pageSize":-1}"#,
            r#"{"object":"key","pageSize":"10"}"#,
            r#"{"object":"key","pageToken":null}"#,
        ] {
            v5_json(
                answer(edge.clone(), signed_json(PATH, ROOT, raw.as_bytes())).await,
                StatusCode::BAD_REQUEST,
            );
        }
        let mut query = crate::server::gateway_handlers::test_support::signed_body_request(
            Method::POST,
            PATH,
            "prefix=other",
            ROOT,
            ROOT_SECRET,
            Bytes::copy_from_slice(&body),
        );
        query
            .headers_mut()
            .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("application/json"));
        v5_json(answer(edge.clone(), query).await, StatusCode::BAD_REQUEST);
        let get = signed(PATH, "", HOST, ROOT, ROOT_SECRET, Signed::Header);
        v5_json(answer(edge, get).await, StatusCode::METHOD_NOT_ALLOWED);
        config.admin_v5_disabled_methods = vec!["SearchObjectVersions".into()];
        let restricted = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        v5_json(answer(restricted.clone(), signed_json(PATH, ROOT, &body)).await, StatusCode::NOT_FOUND);
        let discovery = signed("/rustfs/admin/v5/apiCapabilities", "", HOST, ROOT, ROOT_SECRET, Signed::Header);
        let capabilities = v5_json(answer(restricted, discovery).await, StatusCode::OK);
        assert!(
            !capabilities["methods"]
                .as_array()
                .unwrap()
                .iter()
                .any(|method| method == "SearchObjectVersions")
        );
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_versions_includes_preview_and_authorizes_null_version_with_existing_object_tag() {
    use crate::app::storage_api::bucket::metadata::BUCKET_VERSIONING_CONFIG;
    use crate::server::gateway_handlers::test_support::signed_body_request_with_headers;
    use rustfs_utils::http::headers::AMZ_OBJECT_TAGGING;

    crate::app::gating_test_env::run_isolated_root_test("admin-v5-versions-preview-null-tag", || async {
        const ALLOWED: &str = "null-versions/allowed";
        const DENIED: &str = "null-versions/denied";
        const MGMT_PATH: &str = "/rustfs/admin/buckets/admin-v5-versions/objectVersions:search";

        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let opts = |versioned, security: &str| StorageObjectOptions {
            versioned,
            user_defined: [(AMZ_OBJECT_TAGGING.to_owned(), format!("security={security}"))].into(),
            ..Default::default()
        };
        for (key, tag) in [(ALLOWED, "public"), (DENIED, "private")] {
            env.ecstore
                .put_object(BUCKET, key, &mut StoragePutObjReader::from_vec(b"old".to_vec()), &opts(false, tag))
                .await
                .unwrap();
        }
        env.ecstore
            .update_bucket_metadata_config(
                BUCKET,
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .unwrap();
        for (key, tag) in [(ALLOWED, "private"), (DENIED, "public")] {
            env.ecstore
                .put_object(BUCKET, key, &mut StoragePutObjReader::from_vec(b"latest".to_vec()), &opts(true, tag))
                .await
                .unwrap();
        }
        let policy = json!({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:ListBucketVersions"],
                    "Resource": format!("arn:aws:s3:::{BUCKET}")
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObjectVersion", "s3:DeleteObjectVersion"],
                    "Resource": format!("arn:aws:s3:::{BUCKET}/null-versions/*"),
                    "Condition": {
                        "StringEquals": {
                            "s3:versionid": "null",
                            "s3:ExistingObjectTag/security": "public"
                        }
                    }
                }
            ]
        });
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.set_policy(READER, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(READER, UserType::Reg, false, READER).await.unwrap();

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let search = |object: &str| {
            let mut headers = HeaderMap::new();
            headers.insert("x-rustfs-admin-contract", "distributed-v2".parse().unwrap());
            headers.insert(http::header::CONTENT_TYPE, "application/json".parse().unwrap());
            let body = serde_json::to_vec(&json!({"object": object, "includeActions": true})).unwrap();
            answer(
                edge.clone(),
                signed_body_request_with_headers(Method::POST, MGMT_PATH, "", READER, USER_SECRET, Bytes::from(body), headers),
            )
        };

        let allowed = v5_json(search(ALLOWED).await, StatusCode::OK);
        let null_row = allowed["objectVersions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["versionId"] == "null")
            .expect("null version row");
        let actions: Vec<&str> = null_row["allowedActions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(actions.contains(&"DOWNLOAD"), "expected DOWNLOAD in {actions:?}");
        assert!(actions.contains(&"PREVIEW"), "expected PREVIEW in {actions:?}");
        assert!(actions.contains(&"DELETE_VERSION"), "expected DELETE_VERSION in {actions:?}");

        let denied = v5_json(search(DENIED).await, StatusCode::OK);
        let denied_null = denied["objectVersions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["versionId"] == "null")
            .expect("denied null version row");
        assert_eq!(denied_null["allowedActions"], json!([]));
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_versions_restore_and_transfer_authorize_null_version_with_existing_object_tag_and_quiet_probe() {
    use crate::app::storage_api::bucket::metadata::BUCKET_VERSIONING_CONFIG;
    use crate::server::gateway_handlers::test_support::signed_body_request_with_headers;
    use rustfs_utils::http::headers::AMZ_OBJECT_TAGGING;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use tracing::instrument::WithSubscriber as _;
    use tracing_subscriber::layer::SubscriberExt as _;

    struct DenialLogCounter(Arc<AtomicUsize>);
    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for DenialLogCounter {
        fn on_event(&self, event: &tracing::Event<'_>, _ctx: tracing_subscriber::layer::Context<'_, S>) {
            let target = event.metadata().target();
            if target.contains("authorization") && *event.metadata().level() <= tracing::Level::WARN {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }
    }

    crate::app::gating_test_env::run_isolated_root_test("admin-v5-null-restore-transfer-tag", || async {
        const ALLOWED: &str = "null-restore/allowed";
        const DENIED: &str = "null-restore/denied";
        const MGMT_SEARCH: &str = "/rustfs/admin/buckets/admin-v5-versions/objectVersions:search";
        const MGMT_RESTORE: &str = "/rustfs/admin/buckets/admin-v5-versions/objects:restoreVersion";

        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let opts = |versioned, security: &str| StorageObjectOptions {
            versioned,
            user_defined: [(AMZ_OBJECT_TAGGING.to_owned(), format!("security={security}"))].into(),
            ..Default::default()
        };
        for (key, tag) in [(ALLOWED, "public"), (DENIED, "private")] {
            env.ecstore
                .put_object(
                    BUCKET,
                    key,
                    &mut StoragePutObjReader::from_vec(b"null-payload".to_vec()),
                    &opts(false, tag),
                )
                .await
                .unwrap();
        }
        env.ecstore
            .update_bucket_metadata_config(
                BUCKET,
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .unwrap();
        for (key, tag) in [(ALLOWED, "private"), (DENIED, "public")] {
            env.ecstore
                .put_object(
                    BUCKET,
                    key,
                    &mut StoragePutObjReader::from_vec(b"latest-payload".to_vec()),
                    &opts(true, tag),
                )
                .await
                .unwrap();
        }

        let iam = slot.installed_app_context().unwrap().iam().handle();
        let set_policy = |policy: Value| {
            let iam = iam.clone();
            async move {
                iam.set_policy(READER, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
                    .await
                    .unwrap();
                iam.policy_db_set(READER, UserType::Reg, false, READER).await.unwrap();
            }
        };

        // 1. Read-only caller probing RESTORE on non-latest version must NOT emit authorization denial logs.
        set_policy(json!({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:ListBucketVersions"],
                    "Resource": format!("arn:aws:s3:::{BUCKET}")
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObjectVersion"],
                    "Resource": format!("arn:aws:s3:::{BUCKET}/null-restore/*"),
                    "Condition": {
                        "StringEquals": {
                            "s3:versionid": "null",
                            "s3:ExistingObjectTag/security": "public"
                        }
                    }
                }
            ]
        }))
        .await;

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post_json = |path: &str, query: &str, payload: Value| {
            let mut headers = HeaderMap::new();
            headers.insert("x-rustfs-admin-contract", "distributed-v2".parse().unwrap());
            headers.insert(http::header::CONTENT_TYPE, "application/json".parse().unwrap());
            let body = serde_json::to_vec(&payload).unwrap();
            answer(
                edge.clone(),
                signed_body_request_with_headers(Method::POST, path, query, READER, USER_SECRET, Bytes::from(body), headers),
            )
        };

        let denial_warnings = Arc::new(AtomicUsize::new(0));
        let subscriber = tracing_subscriber::registry().with(DenialLogCounter(denial_warnings.clone()));
        let read_only = post_json(MGMT_SEARCH, "", json!({"object": ALLOWED, "includeActions": true}))
            .with_subscriber(subscriber)
            .await;
        let read_only_json = v5_json(read_only, StatusCode::OK);
        let null_row = read_only_json["objectVersions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["versionId"] == "null")
            .expect("null version row");
        let actions: Vec<&str> = null_row["allowedActions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(actions.contains(&"DOWNLOAD"));
        assert!(actions.contains(&"PREVIEW"));
        assert!(!actions.contains(&"RESTORE"));
        assert_eq!(
            denial_warnings.load(Ordering::Relaxed),
            0,
            "RESTORE probe on read-only user must suppress denial logs/audit"
        );

        // 2. Caller with tag-conditioned GetObjectVersion/GetObjectVersionTagging on "null" + PutObject/PutObjectTagging
        //    must get RESTORE in SearchObjectVersions, succeed on RestoreObjectVersion, and succeed on CreateObjectTransfer
        //    for ALLOWED while DENIED is rejected.
        set_policy(json!({
            "Version": "2012-10-17",
            "Statement": [
                {
                    "Effect": "Allow",
                    "Action": ["s3:ListBucketVersions"],
                    "Resource": format!("arn:aws:s3:::{BUCKET}")
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:GetObjectVersion", "s3:GetObjectVersionTagging"],
                    "Resource": format!("arn:aws:s3:::{BUCKET}/null-restore/*"),
                    "Condition": {
                        "StringEquals": {
                            "s3:versionid": "null",
                            "s3:ExistingObjectTag/security": "public"
                        }
                    }
                },
                {
                    "Effect": "Allow",
                    "Action": ["s3:PutObject", "s3:PutObjectTagging"],
                    "Resource": [
                        format!("arn:aws:s3:::{BUCKET}/null-restore/*"),
                        format!("arn:aws:s3:::{BUCKET}/copied-out/*")
                    ]
                }
            ]
        }))
        .await;

        let allowed_search = v5_json(
            post_json(MGMT_SEARCH, "", json!({"object": ALLOWED, "includeActions": true})).await,
            StatusCode::OK,
        );
        let allowed_null = allowed_search["objectVersions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["versionId"] == "null")
            .expect("allowed null row");
        let allowed_actions: Vec<&str> = allowed_null["allowedActions"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v.as_str().unwrap())
            .collect();
        assert!(allowed_actions.contains(&"RESTORE"), "expected RESTORE in {allowed_actions:?}");

        let denied_search = v5_json(
            post_json(MGMT_SEARCH, "", json!({"object": DENIED, "includeActions": true})).await,
            StatusCode::OK,
        );
        let denied_null = denied_search["objectVersions"]
            .as_array()
            .unwrap()
            .iter()
            .find(|row| row["versionId"] == "null")
            .expect("denied null row");
        assert_eq!(denied_null["allowedActions"], json!([]));

        // RestoreObjectVersion on "null"
        v5_json(
            post_json(
                MGMT_RESTORE,
                "",
                json!({"object": ALLOWED, "versionId": "null", "requestId": uuid::Uuid::new_v4().to_string()}),
            )
            .await,
            StatusCode::OK,
        );
        v5_json(
            post_json(
                MGMT_RESTORE,
                "",
                json!({"object": DENIED, "versionId": "null", "requestId": uuid::Uuid::new_v4().to_string()}),
            )
            .await,
            StatusCode::FORBIDDEN,
        );

        // CreateObjectTransfer (COPY) from "null"
        let allowed_transfer_query = format!("requestId={}", uuid::Uuid::new_v4());
        let allowed_op = v5_json(
            post_json(
                "/rustfs/admin/objectTransfers",
                &allowed_transfer_query,
                json!({
                    "source": {"bucket": BUCKET, "object": ALLOWED, "versionId": "null"},
                    "destination": {"bucket": BUCKET, "object": "copied-out/allowed"},
                    "mode": "COPY"
                }),
            )
            .await,
            StatusCode::ACCEPTED,
        );
        assert!(
            allowed_op["name"]
                .as_str()
                .is_some_and(|name| name.starts_with("operations/object-transfer-"))
        );
        let denied_transfer_query = format!("requestId={}", uuid::Uuid::new_v4());
        v5_json(
            post_json(
                "/rustfs/admin/objectTransfers",
                &denied_transfer_query,
                json!({
                    "source": {"bucket": BUCKET, "object": DENIED, "versionId": "null"},
                    "destination": {"bucket": BUCKET, "object": "copied-out/denied"},
                    "mode": "COPY"
                }),
            )
            .await,
            StatusCode::FORBIDDEN,
        );
    });
}
