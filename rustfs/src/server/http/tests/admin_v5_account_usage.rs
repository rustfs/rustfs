// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::v5_json;
use super::*;
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::test::contract::bucket::BucketOperations as _;
use crate::app::storage_api::test::data_usage::{live_bucket_usage_computations, store_data_usage_in_backend};
use rustfs_data_usage::{BucketUsageCertification, BucketUsageInfo, DataUsageInfo};
use serde_json::{Value, json};

const USAGE: &str = "/rustfs/admin/v5/account/usage";
const CALLER: &str = "info-no-policy";

#[test]
#[serial_test::serial]
fn admin_v5_account_usage_matches_self_service_visibility_and_rechecks_access() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-account-usage", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        let buckets = [
            ("acct-list", 0),
            ("acct-location", 5),
            ("acct-private", 900),
            ("acct-write", 9_007_199_254_740_993),
        ];
        for (name, _) in buckets {
            env.make_bucket(name, false).await;
        }
        let iam = slot.installed_app_context().expect("app context").iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":["arn:aws:s3:::acct-list","arn:aws:s3:::acct-private"]},
                {"Effect":"Deny","Action":"s3:ListBucket","Resource":"arn:aws:s3:::acct-private"},
                {"Effect":"Allow","Action":"s3:GetBucketLocation","Resource":"arn:aws:s3:::acct-location"},
                {"Effect":"Allow","Action":"s3:PutObject","Resource":["arn:aws:s3:::acct-write","arn:aws:s3:::acct-write/*"]}
            ]}"#,
        )
        .unwrap();
        iam.set_policy("acct-usage", policy).await.unwrap();
        iam.policy_db_set(CALLER, UserType::Reg, false, "acct-usage").await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let request = |path, query| signed(path, query, "localhost:9001", CALLER, USER_SECRET, Signed::Header);
        let get = |query| answer(edge.clone(), request(USAGE, query));
        let (status, _, body) = answer(edge.clone(), request("/rustfs/admin/v3/accountinfo", "view=snapshot")).await;
        assert_eq!(status, StatusCode::OK);
        let legacy: Value = serde_json::from_slice(&body).unwrap();
        let mut prior = legacy["buckets"]
            .as_array()
            .unwrap()
            .iter()
            .map(|entry| entry["name"].as_str().unwrap())
            .collect::<Vec<_>>();
        prior.sort_unstable();
        assert_eq!(prior, ["acct-list", "acct-location", "acct-write"]);
        let scans = live_bucket_usage_computations();
        let expected = json!({"name":"account/usage","bucketCount":"3","entries":[{"prefix":"acct-list"},{"prefix":"acct-location"},{"prefix":"acct-write"}]});
        for query in ["", "view=SNAPSHOT", "view=snapshot"] {
            assert_eq!(v5_json(get(query).await, StatusCode::OK), expected);
        }
        for query in ["view=CONFIG", "account=somebody"] {
            v5_json(get(query).await, StatusCode::BAD_REQUEST);
        }
        let now = std::time::SystemTime::now();
        let mut snapshot = DataUsageInfo {
            last_update: Some(now),
            usage_snapshot_complete: true,
            usage_snapshot_converged: Some(true),
            buckets_count: 4,
            ..Default::default()
        };
        for (name, size) in buckets {
            let id = env.ecstore.bucket_incarnation_id_from_disk(name).await.unwrap();
            let mut row = BucketUsageInfo {
                bucket_incarnation: Some(id.to_string()),
                size,
                objects_count: u64::from(size > 0),
                ..Default::default()
            };
            row.certify(BucketUsageCertification {
                epoch: 1,
                cycle: 1,
                certified_at: now,
            });
            snapshot.bucket_sizes.insert(name.into(), size);
            snapshot.buckets_usage.insert(name.into(), row);
        }
        snapshot.calculate_totals();
        store_data_usage_in_backend(snapshot, env.ecstore.clone()).await.unwrap();
        let measured = v5_json(get("view=SNAPSHOT").await, StatusCode::OK);
        assert_eq!(measured["usedBytes"], "9007199254740998");
        assert!(measured["sampleTime"].is_string());
        assert_eq!(
            measured["entries"],
            json!([
                {"prefix":"acct-list","sizeBytes":"0","objects":"0"},
                {"prefix":"acct-location","sizeBytes":"5","objects":"1"},
                {"prefix":"acct-write","sizeBytes":"9007199254740993","objects":"1"}
            ])
        );
        assert!(!measured.to_string().contains("acct-private"));

        let detailed = v5_json(get("view=DETAIL").await, StatusCode::OK);
        assert_eq!(detailed.as_object().unwrap().len(), 1);
        let rows = detailed["buckets"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(rows[0]["size"], 0);
        assert_eq!(rows[2]["size"], 9007199254740993_u64);
        assert_eq!(rows[2]["usage_value_state"], "certified");
        assert!(
            rows.iter()
                .all(|row| row.get("access").is_none() && row.get("details").is_none())
        );
        assert!(!detailed.to_string().contains("acct-private"));

        // A cold local index exercises the same bounded identity check as a distributed store.
        let sys = env.ecstore.instance_bucket_metadata_sys().await.unwrap();
        sys.remove("acct-write").await;
        assert_eq!(v5_json(get("").await, StatusCode::OK), measured);
        let previous = env.ecstore.bucket_incarnation_id_from_disk("acct-location").await.unwrap();
        env.ecstore.delete_bucket("acct-location", &Default::default()).await.unwrap();
        env.make_bucket("acct-location", false).await;
        assert_ne!(env.ecstore.bucket_incarnation_id_from_disk("acct-location").await.unwrap(), previous);
        let partial = v5_json(get("").await, StatusCode::OK);
        assert_eq!(
            partial,
            json!({
                "name":"account/usage","bucketCount":"3","entries":[
                    {"prefix":"acct-list","sizeBytes":"0","objects":"0"},
                    {"prefix":"acct-location"},
                    {"prefix":"acct-write","sizeBytes":"9007199254740993","objects":"1"}
                ]
            })
        );

        let detail = v5_json(get("view=DETAIL").await, StatusCode::OK);
        assert_eq!(detail["buckets"][1]["name"], "acct-location");
        assert!(detail["buckets"][1].get("size").is_none());

        let list_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListAllMyBuckets","Resource":"arn:aws:s3:::*"}]}"#,
        ).unwrap();
        iam.set_policy("acct-usage", list_only).await.unwrap();
        assert_eq!(
            v5_json(get("").await, StatusCode::OK),
            json!({"name":"account/usage","bucketCount":"0","entries":[]})
        );
        assert_eq!(v5_json(get("view=DETAIL").await, StatusCode::OK), json!({"buckets":[]}));
        assert_eq!(live_bucket_usage_computations(), scans);

        config.admin_v5_disabled_methods = vec!["GetAccountUsage".into()];
        let restricted = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        v5_json(answer(restricted.clone(), request(USAGE, "")).await, StatusCode::NOT_FOUND);
        v5_json(answer(restricted, request("/rustfs/admin/v5/account", "")).await, StatusCode::OK);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_account_usage_rejects_prefix_headers_and_preserves_write_only_scope() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-account-scope", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        for name in ["acct-team", "acct-write", "acct-objects"] {
            env.make_bucket(name, false).await;
        }
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let team = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::acct-team",
                 "Condition":{"StringEquals":{"s3:prefix":"team/"}}}
            ]}"#,
        )
        .unwrap();
        iam.set_policy("acct-scope", team).await.unwrap();
        iam.policy_db_set(CALLER, UserType::Reg, false, "acct-scope").await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let request = |path| signed(path, "view=snapshot", "localhost:9001", CALLER, USER_SECRET, Signed::Header);
        let empty = json!({"name":"account/usage","bucketCount":"0","entries":[]});
        assert_eq!(v5_json(answer(edge.clone(), request(USAGE)).await, StatusCode::OK), empty);
        let headers = HeaderMap::from_iter([
            (http::header::HOST, HeaderValue::from_static("localhost:9001")),
            (http::header::HeaderName::from_static("prefix"), HeaderValue::from_static("team/")),
        ]);
        let forged =
            signed_request_with_headers(Signed::Header, Method::GET, USAGE, "view=snapshot", CALLER, USER_SECRET, headers);
        assert_eq!(v5_json(answer(edge.clone(), forged).await, StatusCode::OK), empty);

        // Both protocols expose a write-only bucket when a prefix grant
        // permits at least one object and no bucket policy blocks it.
        let writer = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:PutObject","Resource":[
                    "arn:aws:s3:::acct-write","arn:aws:s3:::acct-write/*","arn:aws:s3:::acct-objects/public/*"
                ]}
            ]}"#,
        )
        .unwrap();
        iam.set_policy("acct-scope", writer).await.unwrap();
        let (status, _, body) = answer(edge.clone(), request("/rustfs/admin/v3/accountinfo")).await;
        assert_eq!(status, StatusCode::OK);
        let legacy: Value = serde_json::from_slice(&body).unwrap();
        let buckets = legacy["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 2);
        for name in ["acct-write", "acct-objects"] {
            let entry = buckets.iter().find(|bucket| bucket["name"] == name).unwrap();
            assert_eq!(entry["access"], json!({"read":false,"write":true}));
        }
        assert_eq!(
            v5_json(answer(edge.clone(), request(USAGE)).await, StatusCode::OK),
            json!({"name":"account/usage","bucketCount":"2","entries":[{"prefix":"acct-objects"},{"prefix":"acct-write"}]})
        );

        for (bucket, effect, action, resource) in [
            ("acct-objects", "Deny", "s3:PutObject", "arn:aws:s3:::acct-objects/*"),
            ("acct-team", "Allow", "s3:ListBucket", "arn:aws:s3:::acct-team"),
        ] {
            let policy = json!({"Version":"2012-10-17","Statement":[{
                "Effect":effect,"Principal":{"AWS":CALLER},"Action":action,"Resource":resource
            }]});
            env.ecstore
                .update_bucket_metadata_config(
                    bucket,
                    crate::admin::storage_api::bucket::metadata::BUCKET_POLICY_CONFIG,
                    serde_json::to_vec(&policy).unwrap(),
                )
                .await
                .unwrap();
        }
        let (status, _, body) = answer(edge.clone(), request("/rustfs/admin/v3/accountinfo")).await;
        assert_eq!(status, StatusCode::OK);
        let legacy: Value = serde_json::from_slice(&body).unwrap();
        let buckets = legacy["buckets"].as_array().unwrap();
        assert_eq!(buckets.len(), 2);
        assert!(
            buckets
                .iter()
                .any(|bucket| bucket["name"] == "acct-team" && bucket["access"]["read"] == true)
        );
        assert!(
            buckets
                .iter()
                .any(|bucket| bucket["name"] == "acct-write" && bucket["access"]["write"] == true)
        );
        assert_eq!(
            v5_json(answer(edge, request(USAGE)).await, StatusCode::OK),
            json!({"name":"account/usage","bucketCount":"2","entries":[{"prefix":"acct-team"},{"prefix":"acct-write"}]})
        );
    });
}
