// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::{signed_json, v5_json};
use super::*;
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::test::contract::object::ObjectIO as _;
use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
use rustfs_utils::http::headers::AMZ_OBJECT_TAGGING;
use serde_json::{Value, json};

const BUCKET: &str = "admin-v5-inspect";
const PATH: &str = "/rustfs/admin/v5/buckets/admin-v5-inspect/objects:inspect";
const KEY: &str = "目录 +%/item%2F+";
const CURRENT: &str = "info-no-policy";
const HISTORY: &str = "info-unrelated";

#[test]
#[serial_test::serial]
fn admin_v5_inspection_uses_the_literal_key_and_each_versions_permissions() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-inspect-iam", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, true).await;
        let put = |tag: &str| StorageObjectOptions {
            versioned: true,
            user_defined: [
                (AMZ_OBJECT_TAGGING.to_owned(), format!("color={tag}")),
                ("x-amz-meta-owner".to_owned(), "visible-metadata".to_owned()),
                ("content-type".to_owned(), "text/plain".to_owned()),
                ("x-rustfs-internal-private".to_owned(), "internal-value".to_owned()),
            ]
            .into(),
            ..Default::default()
        };
        let first = env
            .ecstore
            .put_object(BUCKET, KEY, &mut StoragePutObjReader::from_vec(b"older-version".to_vec()), &put("blue"))
            .await
            .unwrap();
        let first_id = first.version_id.unwrap().to_string();
        let latest = env
            .ecstore
            .put_object(
                BUCKET,
                KEY,
                &mut StoragePutObjReader::from_vec(b"current-object-data".to_vec()),
                &put("green"),
            )
            .await
            .unwrap();
        let latest_id = latest.version_id.unwrap().to_string();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let resource = format!("arn:aws:s3:::{BUCKET}/{KEY}");
        for (user, statement) in [
            (CURRENT, json!({"Effect":"Allow","Action":"s3:GetObject","Resource":resource})),
            (
                HISTORY,
                json!({
                    "Effect":"Allow","Action":["s3:GetObjectVersion","s3:GetObjectVersionTagging"],"Resource":resource,
                    "Condition":{"StringEquals":{"s3:versionid":first_id}}
                }),
            ),
        ] {
            let policy = json!({"Version":"2012-10-17","Statement":[statement]});
            iam.set_policy(user, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
                .await
                .unwrap();
            iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post = |user, body: Value| answer(edge.clone(), signed_json(PATH, user, &serde_json::to_vec(&body).unwrap()));
        let current = json!({"object":KEY});
        let history = json!({"object":KEY,"versionId":first_id});
        let info = v5_json(post(CURRENT, current.clone()).await, StatusCode::OK);
        assert_eq!(info["object"], KEY);
        assert_eq!(info["versionId"], latest_id);
        assert_eq!(info["info"]["sizeBytes"], "19");
        assert_eq!(info["info"]["userMetadata"]["owner"], "visible-metadata");
        assert_eq!(info["metadata"]["state"], "AVAILABLE");
        for field in ["tags", "legalHold", "retention"] {
            assert_eq!(info[field], json!({"state":"PERMISSION_DENIED"}));
        }
        for secret in [
            "tagSet",
            "green",
            "current-object-data",
            "internal-value",
            "retentionValue",
            "legalHoldEnabled",
        ] {
            assert!(!info.to_string().contains(secret));
        }
        v5_json(post(CURRENT, history.clone()).await, StatusCode::FORBIDDEN);
        v5_json(post(CURRENT, json!({"object":KEY.replace("%2F", "/")})).await, StatusCode::FORBIDDEN);
        v5_json(post(HISTORY, current.clone()).await, StatusCode::FORBIDDEN);
        v5_json(post(HISTORY, json!({"object":KEY,"versionId":latest_id})).await, StatusCode::FORBIDDEN);
        let older = v5_json(post(HISTORY, history).await, StatusCode::OK);
        assert_eq!(older["versionId"], first_id);
        assert_eq!(older["info"]["sizeBytes"], "13");
        assert_eq!(older["tagSet"], json!([{"key":"color","value":"blue"}]));
        assert_eq!(older["tags"]["state"], "AVAILABLE");
        let owner = v5_json(post(ROOT, current).await, StatusCode::OK);
        assert_eq!(owner["revision"], info["revision"]);
        assert_ne!(owner["revision"], older["revision"]);
        assert_eq!(owner["tagSet"], json!([{"key":"color","value":"green"}]));
        for field in ["legalHold", "retention"] {
            assert_eq!(owner[field]["state"], "NOT_CONFIGURED");
        }
        assert_eq!(older["tags"], json!({"state":"AVAILABLE","canEdit":false}));
        assert_eq!(owner["tags"]["state"], "AVAILABLE");
        assert_eq!(owner["tags"]["canEdit"], true);
        let etag = owner["tags"]["etag"].as_str().unwrap();
        assert_ne!(owner["revision"], etag);
        let change_tags = |user, body: Value| {
            let path = "/rustfs/admin/v5/buckets/admin-v5-inspect/objects:modifyTags";
            answer(edge.clone(), signed_json(path, user, &serde_json::to_vec(&body).unwrap()))
        };
        let change = json!({"object":KEY,"etag":etag,"upsert":[{"key":"color","value":"red"}]});
        v5_json(change_tags(CURRENT, change.clone()).await, StatusCode::FORBIDDEN);
        let changed = v5_json(change_tags(ROOT, change.clone()).await, StatusCode::OK);
        assert_eq!(changed["tags"], json!([{"key":"color","value":"red"}]));
        assert_ne!(changed["etag"], etag);
        let stale = v5_json(change_tags(ROOT, change).await, StatusCode::CONFLICT);
        assert_eq!(stale["error"]["details"][0]["reason"], "ETAG_MISMATCH");
        let after = v5_json(post(ROOT, json!({"object":KEY})).await, StatusCode::OK);
        assert_eq!(after["tagSet"], changed["tags"]);
        assert_eq!(after["tags"]["etag"], changed["etag"]);
        let historical = v5_json(post(HISTORY, json!({"object":KEY,"versionId":first_id})).await, StatusCode::OK);
        assert_eq!(historical["tagSet"], older["tagSet"]);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_inspection_requires_a_bounded_signed_json_object_and_can_be_disabled() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-inspect-wire", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.put_object_bytes(BUCKET, KEY, b"plain".to_vec()).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let body = serde_json::to_vec(&json!({"object":KEY})).unwrap();
        let send = |request| answer(edge.clone(), request);
        let visible = v5_json(send(signed_json(PATH, ROOT, &body)).await, StatusCode::OK);
        assert_eq!(visible["info"]["sizeBytes"], "5");
        assert_eq!(visible["tagSet"], json!([]));
        for invalid in [
            r#"[ "example" ]"#,
            r#"{"object":"x","object":"y"}"#,
            r#"{"object":"k","partNumber":1}"#,
            r#"{"object":"k","versionId":null}"#,
        ] {
            v5_json(send(signed_json(PATH, ROOT, invalid.as_bytes())).await, StatusCode::BAD_REQUEST);
        }
        let mut text = signed_json(PATH, ROOT, &body);
        text.headers_mut()
            .insert(http::header::CONTENT_TYPE, HeaderValue::from_static("text/plain"));
        v5_json(send(text).await, StatusCode::BAD_REQUEST);
        let mut changed = signed_json(PATH, ROOT, &body);
        let mut bytes = body.clone();
        bytes[12] ^= 1;
        *changed.body_mut() = http_body_util::Full::new(Bytes::from(bytes));
        v5_json(send(changed).await, StatusCode::BAD_REQUEST);
        let mut boundary = body.clone();
        boundary.resize(16 * 1024, b' ');
        v5_json(send(signed_json(PATH, ROOT, &boundary)).await, StatusCode::OK);
        boundary.push(b' ');
        v5_json(send(signed_json(PATH, ROOT, &boundary)).await, StatusCode::PAYLOAD_TOO_LARGE);
        let wrong = answer(edge.clone(), signed(PATH, "", "localhost", ROOT, ROOT_SECRET, Signed::Header)).await;
        assert_eq!(wrong.1[http::header::ALLOW], "POST");
        v5_json(wrong, StatusCode::METHOD_NOT_ALLOWED);
        config.admin_v5_disabled_methods = vec!["InspectObject".into()];
        let disabled = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        v5_json(answer(disabled, signed_json(PATH, ROOT, &body)).await, StatusCode::NOT_FOUND);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_inspection_checks_existing_tags_on_the_historical_null_version() {
    use crate::admin::storage_api::bucket::metadata::BUCKET_VERSIONING_CONFIG;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-inspect-null-tags", || async {
        const ALLOWED: &str = "null-history/allowed";
        const DENIED: &str = "null-history/denied";

        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let options = |versioned, security: &str| StorageObjectOptions {
            versioned,
            user_defined: [(AMZ_OBJECT_TAGGING.to_owned(), format!("security={security}"))].into(),
            ..Default::default()
        };
        for (key, tag) in [(ALLOWED, "public"), (DENIED, "private")] {
            env.ecstore
                .put_object(BUCKET, key, &mut StoragePutObjReader::from_vec(b"old".to_vec()), &options(false, tag))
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
        // Invert the tags so consulting the latest version would reverse both decisions.
        for (key, tag) in [(ALLOWED, "private"), (DENIED, "public")] {
            env.ecstore
                .put_object(BUCKET, key, &mut StoragePutObjReader::from_vec(b"latest".to_vec()), &options(true, tag))
                .await
                .unwrap();
        }
        let policy = json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":"s3:GetObjectVersion","Resource":format!("arn:aws:s3:::{BUCKET}/null-history/*"),
            "Condition":{"StringEquals":{"s3:versionid":"null","s3:ExistingObjectTag/security":"public"}}
        }]});
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.set_policy(HISTORY, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(HISTORY, UserType::Reg, false, HISTORY).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post = |user, body: Value| answer(edge.clone(), signed_json(PATH, user, &serde_json::to_vec(&body).unwrap()));

        let old = v5_json(post(HISTORY, json!({"object":ALLOWED,"versionId":"null"})).await, StatusCode::OK);
        assert_eq!(old["versionId"], "null");
        assert_eq!(old["info"]["sizeBytes"], "3");
        assert_eq!(old["tags"], json!({"state":"PERMISSION_DENIED"}));
        assert!(old.get("tagSet").is_none());

        let denied = json!({"object":DENIED,"versionId":"null"});
        let private = v5_json(post(ROOT, denied.clone()).await, StatusCode::OK);
        assert_eq!(private["tagSet"], json!([{"key":"security","value":"private"}]));
        v5_json(post(HISTORY, denied).await, StatusCode::FORBIDDEN);
        let latest = v5_json(post(ROOT, json!({"object":DENIED})).await, StatusCode::OK);
        assert_eq!(latest["tagSet"], json!([{"key":"security","value":"public"}]));
        let latest_id = latest["versionId"].as_str().unwrap();
        assert_ne!(latest_id, "null");
        for body in [
            json!({"object":ALLOWED}),
            json!({"object":DENIED}),
            json!({"object":DENIED,"versionId":latest_id}),
        ] {
            v5_json(post(HISTORY, body).await, StatusCode::FORBIDDEN);
        }
    });
}
