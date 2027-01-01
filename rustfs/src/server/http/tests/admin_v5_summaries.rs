use super::admin_v5::v5_json;
use super::*;
use crate::admin::storage_api::bucket::metadata::BUCKET_POLICY_CONFIG;
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::test::data_usage::{live_bucket_usage_computations, store_data_usage_in_backend};
use rustfs_data_usage::{BucketUsageInfo, DataUsageInfo};
use serde_json::json;

const PATH: &str = "/rustfs/admin/v5/bucketSummaries";
const READER: &str = "info-no-policy";

#[test]
#[serial_test::serial]
fn admin_v5_bucket_kind_filter_discovery_respects_policy_plugin() {
    use rustfs_iam::{store::object::ObjectStore, sys::IamSys};
    use rustfs_policy::policy::opa;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-summary-plugin", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket("summary-plugin", false).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("management stack");
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, "localhost:9001", key, secret, Signed::Header))
        };

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/decision", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let router =
                axum::Router::new().route("/decision", axum::routing::post(|| async { axum::Json(json!({"result":true})) }));
            axum::serve(listener, router).await.unwrap();
        });
        let _plugin = IamSys::<ObjectStore>::set_policy_plugin_client_for_test(opa::AuthZPlugin::new(opa::Args {
            url,
            auth_token: String::new(),
        }));
        let listing = v5_json(get(READER, PATH, "").await, StatusCode::OK);
        assert_eq!(listing["bucketSummaries"][0]["bucket"], "summary-plugin");
        for query in ["kind=TABLE", "kind=GENERAL"] {
            v5_json(get(READER, PATH, query).await, StatusCode::SERVICE_UNAVAILABLE);
        }
        let capabilities = "/rustfs/admin/v5/apiCapabilities";
        let caps = v5_json(get(READER, capabilities, "").await, StatusCode::OK);
        let root = v5_json(get(ROOT, capabilities, "").await, StatusCode::OK);
        v5_json(get(ROOT, PATH, "kind=GENERAL").await, StatusCode::OK);
        server.abort();
        assert!(caps["methods"].as_array().unwrap().contains(&json!("ListBucketSummaries")));
        assert!(!caps["features"].as_array().unwrap().contains(&json!("BUCKET_KIND_FILTER")));
        assert!(root["features"].as_array().unwrap().contains(&json!("BUCKET_KIND_FILTER")));
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_summary_pages_are_bound_to_identity_selection_and_inventory() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-summary-pages", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        for name in ["summary-charlie", "summary-beta", "summary-alpha", "other-bucket"] {
            env.make_bucket(name, false).await;
        }
        // A physical vector volume participates in discovery, even if its
        // managed metadata has not yet been loaded into this instance.
        const VECTOR: &str = "rustfs-v-0123456789abcdef0123456789abcdef";
        for disk in &env.disk_paths {
            tokio::fs::create_dir(disk.join(VECTOR)).await.unwrap();
        }
        let inventory = env
            .ecstore
            .list_bucket_for_scanner(&crate::admin::storage_api::contract::bucket::BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .unwrap();
        assert!(inventory.buckets.iter().any(|entry| entry.name == VECTOR));
        let iam = slot.installed_app_context().expect("app context").iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:ListAllMyBuckets","Resource":"*"}]}"#,
        )
        .unwrap();
        iam.set_policy("summary-list", policy).await.unwrap();
        iam.policy_db_set(READER, UserType::Reg, false, "summary-list").await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("management stack");
        let get = |key: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(PATH, query, "localhost:9001", key, secret, Signed::Header))
        };
        for key in ["list-allowed", "usage-allowed", "info-allowed"] {
            v5_json(get(key, "").await, StatusCode::FORBIDDEN);
        }
        for query in [
            "view=OTHER",
            "pageSize=-1",
            "orderBy=usedBytes",
            "filter=unsupported",
            "extra=1",
        ] {
            v5_json(get(READER, query).await, StatusCode::BAD_REQUEST);
        }
        let ordered = v5_json(get(READER, "view=BASIC&orderBy=createTime").await, StatusCode::OK);
        let visible = ordered["bucketSummaries"].as_array().unwrap();
        assert_eq!(visible.len(), 4);
        assert!(!ordered.to_string().contains(VECTOR));
        let engines = v5_json(
            answer(
                edge.clone(),
                signed(
                    "/rustfs/admin/v5/bucketEngines",
                    "engine=object",
                    "localhost:9001",
                    READER,
                    USER_SECRET,
                    Signed::Header,
                ),
            )
            .await,
            StatusCode::OK,
        );
        assert_eq!(engines["bucketEngines"].as_array().unwrap().len(), 4);
        assert!(!engines.to_string().contains(VECTOR));
        let engine = format!("/rustfs/admin/v5/buckets/{VECTOR}/engine");
        v5_json(
            answer(edge.clone(), signed(&engine, "", "localhost:9001", ROOT, ROOT_SECRET, Signed::Header)).await,
            StatusCode::NOT_FOUND,
        );
        let times = visible
            .iter()
            .map(|row| row["createTime"].as_str().unwrap().parse::<jiff::Timestamp>().unwrap());
        assert!(times.is_sorted());
        let selection = "view=BASIC&filter=bucket%20%3A%20%22SUMMARY%22&orderBy=name%20desc";
        let first = v5_json(get(READER, &format!("{selection}&pageSize=1")).await, StatusCode::OK);
        let row = &first["bucketSummaries"][0];
        assert_eq!(row["name"], "buckets/summary-charlie");
        assert_eq!(row["bucket"], "summary-charlie");
        assert!(
            row["etag"]
                .as_str()
                .is_some_and(|etag| etag.starts_with('"') && etag.ends_with('"'))
        );
        for key in [
            "engine",
            "policyStatus",
            "isPublic",
            "usage",
            "usedBytes",
            "objectCount",
            "catalogStatus",
            "catalog",
        ] {
            assert!(row.get(key).is_none());
        }
        let token = first["nextPageToken"].as_str().expect("continuation");
        let query = format!("{selection}&pageSize=2&pageToken={token}");
        let last = v5_json(get(READER, &query).await, StatusCode::OK);
        assert_eq!(last["bucketSummaries"].as_array().unwrap().len(), 2);
        assert_eq!(last["bucketSummaries"][0]["bucket"], "summary-beta");
        assert_eq!(last["bucketSummaries"][1]["bucket"], "summary-alpha");
        assert!(last.get("nextPageToken").is_none());
        for (key, changed) in [
            (ROOT, query.clone()),
            (READER, query.replace("BASIC", "FULL")),
            (READER, query.replace("SUMMARY", "sum")),
            (READER, query.replace("desc", "asc")),
            (READER, format!("{query}x")),
        ] {
            let result = v5_json(get(key, &changed).await, StatusCode::BAD_REQUEST);
            assert_eq!(result["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        }
        env.make_bucket("summary-new", false).await;
        v5_json(get(READER, &query).await, StatusCode::BAD_REQUEST);
        let denied = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:*","Resource":"*"},
                {"Effect":"Deny","Action":"s3:ListAllMyBuckets","Resource":"*"}
            ]}"#,
        )
        .unwrap();
        iam.set_policy("summary-list", denied).await.unwrap();
        v5_json(get(READER, &query).await, StatusCode::FORBIDDEN);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_summary_fields_filter_denied_stale_and_unmeasured_data() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-summary-fields", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        let mut snapshot = DataUsageInfo {
            last_update: Some(std::time::SystemTime::now()),
            usage_snapshot_complete: true,
            usage_snapshot_converged: Some(true),
            buckets_count: 3,
            ..Default::default()
        };
        for (bucket, size) in [
            ("summary-alpha", 0),
            ("summary-beta", 9_007_199_254_740_993),
            ("summary-charlie", 88),
        ] {
            env.make_bucket(bucket, false).await;
            let id = if bucket == "summary-charlie" {
                uuid::Uuid::new_v4()
            } else {
                env.ecstore.bucket_incarnation_id_from_disk(bucket).await.unwrap()
            };
            snapshot.bucket_sizes.insert(bucket.into(), size);
            snapshot.buckets_usage.insert(
                bucket.into(),
                BucketUsageInfo {
                    bucket_incarnation: Some(id.to_string()),
                    size,
                    objects_count: u64::from(size > 0),
                    ..Default::default()
                },
            );
        }
        snapshot.calculate_totals();
        store_data_usage_in_backend(snapshot, env.ecstore.clone())
            .await
            .expect("scanner snapshot");
        let policy = br#"{"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::summary-alpha/public/*"
        }]}"#;
        env.ecstore
            .update_bucket_metadata_config("summary-alpha", BUCKET_POLICY_CONFIG, policy.to_vec())
            .await
            .unwrap();
        env.ecstore
            .update_bucket_metadata_config(
                "summary-beta",
                crate::table_catalog::TABLE_BUCKET_MARKER_CONFIG,
                crate::table_catalog::table_bucket_marker_json().unwrap(),
            )
            .await
            .unwrap();
        let iam = slot.installed_app_context().expect("app context").iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":["s3:ListAllMyBuckets","s3:GetBucketPolicyStatus","s3:ListBucket"],"Resource":"*"},
            {"Effect":"Deny","Action":["s3:GetBucketPolicyStatus","s3:ListBucket"],"Resource":"arn:aws:s3:::summary-beta"},
            {"Effect":"Allow","Action":"admin:GetTableBucket","Resource":"arn:aws:s3:::summary-alpha"}
        ]}"#,
        )
        .unwrap();
        iam.set_policy("summary-fields", policy).await.unwrap();
        iam.policy_db_set(READER, UserType::Reg, false, "summary-fields")
            .await
            .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("management stack");
        let get = |key: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(PATH, query, "localhost:9001", key, secret, Signed::Header))
        };
        let vector_query = "kind=VECTOR&view=BASIC";
        let vectors = v5_json(get(ROOT, vector_query).await, StatusCode::OK);
        assert_eq!(vectors["bucketSummaries"], json!([]));
        v5_json(get(READER, vector_query).await, StatusCode::FORBIDDEN);
        let table = v5_json(get(ROOT, "kind=TABLE&view=CATALOG&pageSize=1").await, StatusCode::OK);
        assert_eq!(table["bucketSummaries"].as_array().unwrap().len(), 1);
        assert_eq!(table["bucketSummaries"][0]["kind"], "TABLE");
        assert_eq!(table["bucketSummaries"][0]["bucket"], "summary-beta");
        assert_eq!(table["bucketSummaries"][0]["catalog"]["enabled"], true);
        assert!(table.get("nextPageToken").is_none());
        let query = "kind=GENERAL&view=BASIC&pageSize=1";
        let first = v5_json(get(ROOT, query).await, StatusCode::OK);
        assert_eq!(first["bucketSummaries"][0]["bucket"], "summary-alpha");
        assert_eq!(first["bucketSummaries"][0]["kind"], "GENERAL");
        let token = first["nextPageToken"].as_str().unwrap();
        let last = v5_json(get(ROOT, &format!("{query}&pageToken={token}")).await, StatusCode::OK);
        assert_eq!(last["bucketSummaries"][0]["bucket"], "summary-charlie");
        assert!(last.get("nextPageToken").is_none());
        for other in ["kind=TABLE&view=BASIC", "view=BASIC", "kind=GENERAL&view=CATALOG"] {
            v5_json(get(ROOT, &format!("{other}&pageToken={token}")).await, StatusCode::BAD_REQUEST);
        }
        let allowed = v5_json(get(READER, "kind=GENERAL&orderBy=createTime").await, StatusCode::OK);
        assert_eq!(allowed["bucketSummaries"].as_array().unwrap().len(), 1);
        assert_eq!(allowed["bucketSummaries"][0]["bucket"], "summary-alpha");
        v5_json(get(READER, "kind=TABLE").await, StatusCode::FORBIDDEN);
        let scans = live_bucket_usage_computations();
        let response = v5_json(get(READER, "").await, StatusCode::OK);
        let rows = response["bucketSummaries"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
        assert!(rows.iter().all(|row| row.get("kind").is_none()));
        assert_eq!(rows[0]["policyStatus"]["state"], "AVAILABLE");
        assert_eq!(rows[0]["isPublic"], true);
        assert_eq!(rows[0]["usage"]["state"], "AVAILABLE");
        assert_eq!(rows[0]["usedBytes"], "0");
        assert_eq!(rows[0]["objectCount"], "0");
        assert_eq!(rows[1]["policyStatus"]["state"], "PERMISSION_DENIED");
        assert_eq!(rows[1]["usage"]["state"], "PERMISSION_DENIED");
        assert_eq!(rows[2]["policyStatus"]["state"], "NOT_CONFIGURED");
        assert_eq!(rows[2]["usage"]["state"], "UNKNOWN");
        for row in &rows[1..] {
            for field in ["isPublic", "objectCount", "usedBytes", "catalog", "catalogStatus"] {
                assert!(row.get(field).is_none());
            }
        }
        let global = v5_json(get(ROOT, "view=FULL").await, StatusCode::OK);
        assert_eq!(global["bucketSummaries"][1]["usedBytes"], "9007199254740993");
        let catalog = v5_json(get(READER, "view=CATALOG").await, StatusCode::OK);
        let binding = &catalog["bucketSummaries"][0];
        assert_eq!(binding["etag"], rows[0]["etag"]);
        assert_eq!(binding["catalogStatus"]["state"], "AVAILABLE");
        assert_eq!(binding["catalog"], json!({"enabled":false,"disableSupported":true}));
        assert!(binding.get("usage").is_none() && binding.get("policyStatus").is_none());
        let denied = &catalog["bucketSummaries"][1];
        assert_eq!(denied["catalogStatus"]["state"], "PERMISSION_DENIED");
        assert!(denied.get("catalog").is_none());
        let global = v5_json(get(ROOT, "view=CATALOG").await, StatusCode::OK);
        assert_eq!(global["bucketSummaries"][1]["catalog"], json!({"enabled":true,"disableSupported":true}));
        let scoped = "info-unrelated";
        let scoped_policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:ListAllMyBuckets","Resource":"*"},
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::summary-alpha",
                 "Condition":{"StringEquals":{"s3:prefix":"team/"}}}
            ]}"#,
        )
        .unwrap();
        iam.set_policy(scoped, scoped_policy).await.unwrap();
        iam.policy_db_set(scoped, UserType::Reg, false, scoped).await.unwrap();
        let baseline = v5_json(get(scoped, "pageSize=1").await, StatusCode::OK);
        let restricted = &baseline["bucketSummaries"][0];
        assert_eq!(restricted["bucket"], "summary-alpha");
        assert_eq!(restricted["usage"]["state"], "UNKNOWN");
        assert!(restricted.get("usedBytes").is_none() && restricted.get("objectCount").is_none());
        let mut forged = signed(PATH, "pageSize=1", "localhost:9001", scoped, USER_SECRET, Signed::Header);
        forged.headers_mut().insert("prefix", http::HeaderValue::from_static("team/"));
        let response = v5_json(answer(edge.clone(), forged).await, StatusCode::OK);
        assert_eq!(&response["bucketSummaries"][0], restricted);

        let index = env.ecstore.instance_bucket_metadata_sys().await.unwrap();
        assert!(index.remove("summary-alpha").await);
        let cold = v5_json(get(READER, "pageSize=1").await, StatusCode::OK);
        let row = &cold["bucketSummaries"][0];
        assert_eq!(row["bucket"], "summary-alpha");
        assert_eq!(row["policyStatus"]["state"], "UNKNOWN");
        assert_eq!(row["usage"]["state"], "UNKNOWN");
        assert!(row.get("etag").is_none() && row.get("isPublic").is_none() && row.get("usedBytes").is_none());
        assert!(
            index.get("summary-alpha").await.is_err(),
            "a cold page must not trigger lazy metadata reloads"
        );
        assert_eq!(live_bucket_usage_computations(), scans);
    });
}
