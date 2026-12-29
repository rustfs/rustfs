// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::admin_v5::v5_json;
use super::*;
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::test::contract::bucket::BucketOperations as _;
use crate::app::storage_api::test::contract::object::{ObjectIO as _, ObjectOperations as _};
use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
use serde_json::json;

const BUCKET: &str = "admin-v5-entries";
const PATH: &str = "/rustfs/admin/v5/buckets/admin-v5-entries/objectEntries";
const HOST: &str = "localhost:9001";
const PREFIX: &str = "scope/+%目录/";
const ENCODED: &str = "scope%2F%2B%25%E7%9B%AE%E5%BD%95%2F";

#[test]
#[serial_test::serial]
fn admin_v5_entries_authorizes_the_real_prefix_and_delete_markers() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-object-entries", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, true).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let limited = json!({
            "Effect":"Allow","Action":["s3:ListBucket","s3:ListBucketVersions"],
            "Resource":"arn:aws:s3:::admin-v5-entries",
            "Condition":{"StringEquals":{"s3:prefix":PREFIX,"s3:delimiter":"/"},"NumericEquals":{"s3:max-keys":2}}
        });
        let versions_only = json!({"Effect":"Allow","Action":"s3:ListBucketVersions","Resource":"*"});
        for (key, rule) in [("info-unrelated", limited), ("info-no-policy", versions_only)] {
            let policy = json!({"Version":"2012-10-17","Statement":[rule]});
            iam.set_policy(key, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
                .await
                .unwrap();
            iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
        }
        let options = StorageObjectOptions {
            versioned: true,
            ..Default::default()
        };
        for name in ["a", "b-Needle+% 文件", "c-needle", "d-needle", "nested/file", "z-deleted"] {
            env.ecstore
                .put_object(
                    BUCKET,
                    &format!("{PREFIX}{name}"),
                    &mut StoragePutObjReader::from_vec(b"abc".to_vec()),
                    &options,
                )
                .await
                .unwrap();
        }
        env.put_object_bytes(BUCKET, "private/needle", b"outside".to_vec()).await;
        env.ecstore
            .delete_object(BUCKET, &format!("{PREFIX}z-deleted"), options)
            .await
            .unwrap();

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, query: &str| answer(edge.clone(), signed(PATH, query, HOST, key, USER_SECRET, Signed::Header));
        let root = |query: &str| answer(edge.clone(), signed(PATH, query, HOST, ROOT, ROOT_SECRET, Signed::Header));
        let directory = format!("delimiter=%2F&prefix={ENCODED}");
        let limited_query = format!("delimiter=%2F&pageSize=2&prefix={ENCODED}&search=NEEDLE");
        let first = v5_json(get("info-unrelated", &limited_query).await, StatusCode::OK);
        assert_eq!(first["objectEntries"].as_array().unwrap().len(), 2);
        assert_eq!(first["objectEntries"][0]["object"], format!("{PREFIX}b-Needle+% 文件"));
        assert_eq!(first["objectEntries"][1]["object"], format!("{PREFIX}c-needle"));
        assert_eq!(first["objectEntries"][0]["sizeBytes"], "3");
        assert_eq!(first["objectEntries"][0]["deleteMarker"], false);
        assert!(first["objectEntries"][0]["lastModified"].as_str().unwrap().ends_with('Z'));
        assert!(first["objectEntries"][0]["contentEtag"].is_string());
        assert!(first["objectEntries"][0].get("versionId").is_none());
        assert_eq!(first["versioning"]["state"], "PERMISSION_DENIED");
        assert!(first.get("versioningMode").is_none() && first.get("totalSize").is_none());
        assert_eq!(first["commonPrefixes"], json!([]));
        let token = first["nextPageToken"].as_str().unwrap();
        assert!(!token.contains("needle") && !token.contains(USER_SECRET));
        let resume = format!("delimiter=%2F&pageSize=2&pageToken={token}&prefix={ENCODED}&search=NEEDLE");
        let last = v5_json(get("info-unrelated", &resume).await, StatusCode::OK);
        assert_eq!(last["objectEntries"].as_array().unwrap().len(), 1);
        assert_eq!(last["objectEntries"][0]["object"], format!("{PREFIX}d-needle"));
        assert!(last.get("nextPageToken").is_none());
        for query in [
            limited_query.replace(ENCODED, "private%2F"),
            limited_query.replace("pageSize=2", "pageSize=3"),
            limited_query.replace("delimiter=%2F&", ""),
        ] {
            v5_json(get("info-unrelated", &query).await, StatusCode::FORBIDDEN);
        }
        v5_json(get("list-denied", &directory).await, StatusCode::FORBIDDEN);
        for mode in ["ONLY", "SHOW"] {
            let query = format!("deletedView={mode}&{directory}");
            for key in ["list-allowed", "info-no-policy"] {
                v5_json(get(key, &query).await, StatusCode::FORBIDDEN);
            }
            let result = v5_json(root(&query).await, StatusCode::OK);
            assert_eq!(result["versioning"]["state"], "AVAILABLE");
            assert_eq!(result["versioningMode"], "ENABLED");
            assert_eq!(result["commonPrefixes"], json!([format!("{PREFIX}nested/")]));
            let objects = result["objectEntries"].as_array().unwrap();
            assert_eq!(objects.len(), if mode == "ONLY" { 1 } else { 5 });
            let marker = objects.iter().find(|entry| entry["deleteMarker"] == true).unwrap();
            assert_eq!(marker["object"], format!("{PREFIX}z-deleted"));
            assert!(marker["versionId"].is_string());
            assert!(marker.get("contentEtag").is_none() && marker.get("sizeBytes").is_none());

            for delimiter in ["", "delimiter=~&"] {
                let query = format!("deletedView={mode}&{delimiter}prefix={ENCODED}");
                let recursive = v5_json(root(&query).await, StatusCode::OK);
                assert_eq!(recursive["commonPrefixes"], json!([]));
                let entries = recursive["objectEntries"].as_array().unwrap();
                assert_eq!(entries.len(), if mode == "ONLY" { 1 } else { 6 });
                assert!(entries.contains(marker), "recursive listing must preserve marker identity");
            }
        }

        let hidden = v5_json(get("list-allowed", &directory).await, StatusCode::OK);
        assert_eq!(hidden["objectEntries"].as_array().unwrap().len(), 4);
        assert!(!hidden.to_string().contains("z-deleted"));
        let headers = HeaderMap::from_iter([
            (http::header::HOST, HeaderValue::from_static(HOST)),
            (
                http::HeaderName::from_static("x-rustfs-include-deleted"),
                HeaderValue::from_static("true"),
            ),
        ]);
        let attempt =
            signed_request_with_headers(Signed::Header, Method::GET, PATH, &directory, "list-allowed", USER_SECRET, headers);
        assert_eq!(v5_json(answer(edge.clone(), attempt).await, StatusCode::OK), hidden);
        let proxy_headers = HeaderMap::from_iter([
            (http::header::HOST, HeaderValue::from_static(HOST)),
            (
                http::HeaderName::from_static("x-minio-source-proxy-request"),
                HeaderValue::from_static("true"),
            ),
        ]);
        let proxy = signed_request_with_headers(Signed::Header, Method::GET, PATH, &directory, ROOT, ROOT_SECRET, proxy_headers);
        v5_json(answer(edge.clone(), proxy).await, StatusCode::BAD_REQUEST);
        let parent = v5_json(root(&format!("{directory}&search=scope")).await, StatusCode::OK);
        assert_eq!(parent["objectEntries"], json!([]));
        assert_eq!(parent["commonPrefixes"], json!([]));

        // Possession of the cursor does not preserve rights removed between requests.
        let deny = json!({"Version":"2012-10-17","Statement":[{"Effect":"Deny","Action":"s3:ListBucket","Resource":"*"}]});
        iam.set_policy("info-unrelated", Policy::parse_config(&serde_json::to_vec(&deny).unwrap()).unwrap())
            .await
            .unwrap();
        v5_json(get("info-unrelated", &resume).await, StatusCode::FORBIDDEN);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_entries_resumes_sparse_filtered_pages_and_rejects_foreign_cursors() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-entries-budget", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        for index in 0..8 {
            env.put_object_bytes(BUCKET, &format!("scan/a{index}"), vec![0]).await;
        }
        env.put_object_bytes(BUCKET, "scan/z-needle", vec![1]).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |query: &str| answer(edge.clone(), signed(PATH, query, HOST, ROOT, ROOT_SECRET, Signed::Header));
        for query in [
            "deletedView=INVALID",
            "pageSize=-1",
            "max-keys=1",
            "versionId=null",
            "prefix=a&unexpected=true",
        ] {
            v5_json(get(query).await, StatusCode::BAD_REQUEST);
        }
        let first = v5_json(get("pageSize=1&prefix=scan%2F&search=needle").await, StatusCode::OK);
        assert_eq!(first["objectEntries"], json!([]));
        assert_eq!(first["commonPrefixes"], json!([]));
        assert_eq!(first["versioning"]["state"], "NOT_CONFIGURED");
        assert!(first.get("versioningMode").is_none());
        let token = first["nextPageToken"].as_str().unwrap();
        let resume = format!("pageSize=2&pageToken={token}&prefix=scan%2F&search=needle");
        let last = v5_json(get(&resume).await, StatusCode::OK);
        assert_eq!(last["objectEntries"][0]["object"], "scan/z-needle");
        assert!(last.get("nextPageToken").is_none());
        for query in [
            resume.replace("search=needle", "search=a"),
            resume.replace("prefix=scan%2F", "prefix=other%2F"),
            format!("deletedView=SHOW&{resume}"),
            format!("delimiter=%2F&{resume}"),
            format!("pageToken={token}x"),
        ] {
            let error = v5_json(get(&query).await, StatusCode::BAD_REQUEST);
            assert_eq!(error["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        }
        let foreign = signed(PATH, &resume, HOST, "list-allowed", USER_SECRET, Signed::Header);
        let error = v5_json(answer(edge.clone(), foreign).await, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");

        for index in 0..8 {
            env.ecstore
                .delete_object(BUCKET, &format!("scan/a{index}"), Default::default())
                .await
                .unwrap();
        }
        env.ecstore
            .delete_object(BUCKET, "scan/z-needle", Default::default())
            .await
            .unwrap();
        env.ecstore.delete_bucket(BUCKET, &Default::default()).await.unwrap();
        env.make_bucket(BUCKET, false).await;
        let error = v5_json(get(&resume).await, StatusCode::BAD_REQUEST);
        assert_eq!(error["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
    });
}
