// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{signed_json, v5_json};
use super::*;
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::test::contract::object::ObjectIO as _;
use crate::app::storage_api::test::{StorageObjectOptions, StoragePutObjReader};
use crate::server::gateway_handlers::test_support::signed_body_request_with_headers;
use serde_json::{Value, json};

const BUCKET: &str = "admin-objects";
const CREATE: &str = "/rustfs/admin/buckets/admin-objects/objectDownloads";
const KEY: &str = "目录 +%/item%2F+";
const CURRENT: &str = "info-no-policy";
const OTHER: &str = "info-unrelated";
const CONTRACT: &str = "x-rustfs-admin-contract";

fn contract_headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(CONTRACT, "distributed-v2".parse().unwrap());
    headers
}

fn object_json(path: &str, user: &str, input: &Value) -> HttpRequest<http_body_util::Full<Bytes>> {
    let mut headers = contract_headers();
    headers.insert(http::header::CONTENT_TYPE, "application/json".parse().unwrap());
    signed_body_request_with_headers(
        Method::POST,
        path,
        "",
        user,
        USER_SECRET,
        Bytes::from(serde_json::to_vec(input).unwrap()),
        headers,
    )
}

#[test]
#[serial_test::serial]
fn admin_object_media_rechecks_current_read_and_exact_session_on_resume() {
    crate::app::gating_test_env::run_large_stack_test("admin-object-media", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, true).await;
        let first = env
            .ecstore
            .put_object(
                BUCKET,
                KEY,
                &mut StoragePutObjReader::from_vec(b"private-text".to_vec()),
                &StorageObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let policy = |effect: &str| {
            let value = json!({"Version":"2012-10-17","Statement":[{
                "Effect":effect,"Action":"s3:GetObject","Resource":format!("arn:aws:s3:::{BUCKET}/{KEY}")
            }]});
            Policy::parse_config(&serde_json::to_vec(&value).unwrap()).unwrap()
        };
        for user in [CURRENT, OTHER] {
            iam.set_policy(user, policy("Allow")).await.unwrap();
            iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post = |body: Value| answer(edge.clone(), object_json(CREATE, CURRENT, &body));
        let fetch = |uri: &str, user: &str| {
            let mut headers = contract_headers();
            headers.insert(http::header::RANGE, "bytes=2-5".parse().unwrap());
            let request = signed_request_with_headers(Signed::Header, Method::GET, uri, "", user, USER_SECRET, headers);
            answer(edge.clone(), request)
        };
        let create = json!({"object":KEY,"intent":"PREVIEW","requestId":uuid::Uuid::new_v4().to_string()});
        let mut unsigned_contract = signed_json(CREATE, CURRENT, &serde_json::to_vec(&create).unwrap());
        unsigned_contract
            .headers_mut()
            .insert(CONTRACT, "distributed-v2".parse().unwrap());
        v5_json(answer(edge.clone(), unsigned_contract).await, StatusCode::UNAUTHORIZED);
        let ticket = v5_json(post(create.clone()).await, StatusCode::OK);
        assert_eq!(ticket["object"], KEY);
        assert_eq!(ticket, v5_json(post(create.clone()).await, StatusCode::OK));
        let uri = ticket["uri"].as_str().unwrap();
        assert!(uri.starts_with("/rustfs/admin/media/objectDownloads/"));
        assert!(!uri.contains('?'));
        assert!(ticket.get("versionId").is_none());
        let (code, headers, body) = fetch(uri, CURRENT).await;
        assert_eq!(code, StatusCode::PARTIAL_CONTENT);
        assert_eq!(headers[http::header::CONTENT_RANGE], "bytes 2-5/12");
        assert_eq!(body, "ivat");
        v5_json(fetch(uri, OTHER).await, StatusCode::FORBIDDEN);
        let mut version = create.clone();
        version["versionId"] = json!(first.version_id.unwrap().to_string());
        v5_json(post(version).await, StatusCode::FORBIDDEN);
        let mut share = create.clone();
        share["intent"] = json!("SHARE");
        v5_json(post(share).await, StatusCode::FORBIDDEN);
        let mut different = create.clone();
        different["object"] = json!(KEY.replace("%2F", "/"));
        v5_json(post(different).await, StatusCode::FORBIDDEN);
        let tags = json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":"s3:GetObjectTagging","Resource":format!("arn:aws:s3:::{BUCKET}/{KEY}")
        }]});
        iam.set_policy(OTHER, Policy::parse_config(&serde_json::to_vec(&tags).unwrap()).unwrap())
            .await
            .unwrap();
        let inspect = |sections: Value| {
            let input = json!({"object":KEY,"includeActions":true,"sections":sections});
            let request = object_json("/rustfs/admin/buckets/admin-objects/objects:inspect", OTHER, &input);
            answer(edge.clone(), request)
        };
        let result = v5_json(inspect(json!(["metadata", "tags"])).await, StatusCode::OK);
        assert_eq!(result["metadata"]["state"], "PERMISSION_DENIED");
        assert_eq!(result["tags"]["state"], "AVAILABLE");
        assert!(result.get("info").is_none());
        assert!(result.get("legalHold").is_none());
        assert!(!result["allowedActions"].as_array().unwrap().iter().any(|a| a == "DOWNLOAD"));
        v5_json(inspect(json!(["metadata"])).await, StatusCode::FORBIDDEN);
        v5_json(inspect(json!(["tags", "tags"])).await, StatusCode::BAD_REQUEST);
        v5_json(inspect(json!([])).await, StatusCode::BAD_REQUEST);
        iam.set_policy(CURRENT, policy("Deny")).await.unwrap();
        v5_json(fetch(uri, CURRENT).await, StatusCode::FORBIDDEN);
        v5_json(post(create).await, StatusCode::FORBIDDEN);
    });
}
