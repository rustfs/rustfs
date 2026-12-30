use super::admin_v5::v5_json;
use super::*;
use crate::admin::storage_api::bucket::metadata::{BUCKET_POLICY_CONFIG, BUCKET_TAGGING_CONFIG};
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::test::data_usage::{live_bucket_usage_computations, store_data_usage_in_backend};
use rustfs_bucket_engine::{BUCKET_ENGINE_CONFIG_FILE, CREATE_BUCKET_ENGINE_HEADER};
use rustfs_data_usage::{BucketUsageInfo, DataUsageInfo};
use serde_json::json;

const PATH: &str = "/rustfs/admin/v5/bucketSummaries";
const READER: &str = "info-no-policy";

#[test]
#[serial_test::serial]
fn admin_v5_bucket_engine_page_requires_a_complete_opa_decision() {
    use axum::{Json, Router, routing::post};
    use rustfs_iam::{store::object::ObjectStore, sys::IamSys};
    use rustfs_policy::policy::opa;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-engine-opa", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        for bucket in ["opa-denied", "opa-error", "opa-visible"] {
            env.make_bucket(bucket, false).await;
        }
        for bucket in ["opa-denied", "opa-error"] {
            let policy = json!({"Version":"2012-10-17","Statement":[{
                "Effect":"Allow", "Principal":"*", "Action":"s3:GetBucketLocation", "Resource":format!("arn:aws:s3:::{bucket}")
            }]});
            env.ecstore
                .update_bucket_metadata_config(bucket, BUCKET_POLICY_CONFIG, policy.to_string().into_bytes())
                .await
                .unwrap();
        }
        let tags = b"<Tagging><TagSet><Tag><Key>team</Key><Value>images</Value></Tag></TagSet></Tagging>";
        env.ecstore
            .update_bucket_metadata_config("opa-visible", BUCKET_TAGGING_CONFIG, tags.to_vec())
            .await
            .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |query: &str| answer(edge.clone(), signed(PATH, query, "localhost:9001", READER, USER_SECRET, Signed::Header));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/decision", listener.local_addr().unwrap());
        let store = env.ecstore.clone();
        let app = Router::new().route(
            "/decision",
            post(move |Json(body): Json<serde_json::Value>| {
                let store = store.clone();
                async move {
                    let bucket = body["input"]["resource"]["bucket"].as_str().unwrap();
                    match bucket {
                        "opa-error" => Err(StatusCode::SERVICE_UNAVAILABLE),
                        "opa-visible" => {
                            let permitted = body["input"]["context"]["conditions"]["ExistingBucketTag/team"] == json!(["images"]);
                            if permitted && body["input"]["action"] == "s3:ListBucket" {
                                // Change the binding while OPA evaluates the earlier revision.
                                store
                                    .update_bucket_metadata_config(
                                        bucket,
                                        BUCKET_ENGINE_CONFIG_FILE,
                                        br#"{"engine":"kv-cache","config_version":1,"config":{}}"#.to_vec(),
                                    )
                                    .await
                                    .unwrap();
                            }
                            Ok(Json(json!({"result":permitted})))
                        }
                        _ => Ok(Json(json!({"result":false}))),
                    }
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let _opa = IamSys::<ObjectStore>::set_policy_plugin_client_for_test(opa::AuthZPlugin::new(opa::Args {
            url,
            auth_token: String::new(),
        }));
        let query = "view=ENGINE&engine=object&prefix=opa-";
        let page = v5_json(get(&format!("{query}v")).await, StatusCode::OK);
        assert_eq!(page["bucketSummaries"][0]["bucket"], "opa-visible");
        assert_eq!(page["bucketSummaries"][0]["engine"], "object");
        let lookup = |bucket: &str| {
            answer(
                edge.clone(),
                signed(
                    &format!("/rustfs/admin/v5/buckets/{bucket}/settings"),
                    "view=ENGINE",
                    "localhost:9001",
                    READER,
                    USER_SECRET,
                    Signed::Header,
                ),
            )
        };
        assert_eq!(v5_json(lookup("opa-visible").await, StatusCode::OK)["engine"], "kv-cache");
        for bucket in ["opa-denied", "opa-error"] {
            v5_json(lookup(bucket).await, StatusCode::FORBIDDEN);
        }
        v5_json(get(query).await, StatusCode::SERVICE_UNAVAILABLE);
        let (status, _, body) = answer(edge, signed("/", "", "localhost:9001", READER, USER_SECRET, Signed::Header)).await;
        assert_eq!(status, StatusCode::OK);
        let xml = std::str::from_utf8(&body).unwrap();
        assert!(xml.contains("opa-visible") && !xml.contains("opa-error") && !xml.contains("opa-denied"));
        server.abort();
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_engine_queries_apply_admin_policy_to_derived_root_credentials() {
    use crate::server::gateway_handlers::test_support::signed_session_request;
    use rustfs_iam::{
        store::object::ObjectStore,
        sys::{IamSys, NewServiceAccountOpts, with_scoped_root_credentials},
    };

    crate::app::gating_test_env::run_large_stack_test("admin-v5-engine-owner", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket("engine-owner", false).await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        let (service, _) = with_scoped_root_credentials(
            app.action_credentials().get(),
            iam.new_service_account(
                ROOT,
                None,
                NewServiceAccountOpts {
                    access_key: "engine-root-service".into(),
                    secret_key: "engine-service-secret".into(),
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();
        let claims = std::collections::HashMap::from([
            ("parent".to_owned(), json!(ROOT)),
            ("exp".to_owned(), json!(chrono::Utc::now().timestamp() + 900)),
        ]);
        let mut session = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, ROOT_SECRET).unwrap();
        session.parent_user = ROOT.to_owned();
        iam.set_temp_user(&session.access_key, &session, None).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let _failed = IamSys::<ObjectStore>::set_policy_plugin_failed_for_test();
        for (path, query) in [
            (PATH, "view=ENGINE&engine=object"),
            ("/rustfs/admin/v5/buckets/engine-owner/settings", "view=ENGINE"),
        ] {
            v5_json(
                answer(edge.clone(), signed(path, query, "localhost:9001", ROOT, ROOT_SECRET, Signed::Header)).await,
                StatusCode::OK,
            );
            for (cred, token) in [(&service, None), (&session, Some(session.session_token.as_str()))] {
                let mut headers = HeaderMap::new();
                headers.insert(http::header::HOST, "localhost:9001".parse().unwrap());
                let request = signed_session_request(
                    Signed::Header,
                    Method::GET,
                    path,
                    query,
                    &cred.access_key,
                    &cred.secret_key,
                    token,
                    headers,
                );
                v5_json(answer(edge.clone(), request).await, StatusCode::FORBIDDEN);
            }
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_engine_discovery_filters_before_paging_and_respects_scoped_grants() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-engine-pages", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        for name in ["app-f", "app-e", "app-d", "app-c", "app-b", "app-a", "other-kv"] {
            env.make_bucket(name, false).await;
            if !matches!(name, "app-a" | "app-d") {
                env.ecstore
                    .update_bucket_metadata_config(
                        name,
                        BUCKET_ENGINE_CONFIG_FILE,
                        br#"{"engine":"kv-cache","config_version":1,"config":{"segment_mib":16}}"#.to_vec(),
                    )
                    .await
                    .unwrap();
            }
        }
        let iam = slot.installed_app_context().expect("app context").iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:GetBucketLocation","Resource":"arn:aws:s3:::*"},
                {"Effect":"Deny","Action":"s3:GetBucketLocation","Resource":"arn:aws:s3:::app-c"}
            ]}"#,
        )
        .unwrap();
        iam.set_policy("engine-read", policy).await.unwrap();
        iam.policy_db_set(READER, UserType::Reg, false, "engine-read").await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, "localhost:9001", key, secret, Signed::Header))
        };
        let lookup = "/rustfs/admin/v5/buckets/app-b/settings";
        let found = v5_json(get(READER, lookup, "view=ENGINE").await, StatusCode::OK);
        assert_eq!(
            found,
            json!({"name":"buckets/app-b/settings","engine":"kv-cache","sections":{"engine":{"state":"AVAILABLE"}}})
        );
        v5_json(get(READER, lookup, "view=ENGINE&sections=tags").await, StatusCode::BAD_REQUEST);
        v5_json(
            get(READER, "/rustfs/admin/v5/buckets/app-c/settings", "view=ENGINE").await,
            StatusCode::FORBIDDEN,
        );
        v5_json(get(READER, PATH, "view=BASIC").await, StatusCode::FORBIDDEN);
        let selection = "view=ENGINE&engine=kv-cache&prefix=app-";
        let first = v5_json(get(READER, PATH, &format!("{selection}&pageSize=1")).await, StatusCode::OK);
        assert_eq!(
            first["bucketSummaries"],
            json!([{"name":"buckets/app-b","bucket":"app-b","engine":"kv-cache"}])
        );
        let token = first["nextPageToken"].as_str().expect("more visible KV buckets");
        let query = format!("{selection}&pageSize=2&pageToken={token}");
        let last = v5_json(get(READER, PATH, &query).await, StatusCode::OK);
        assert_eq!(
            last,
            json!({"bucketSummaries":[
                {"name":"buckets/app-e","bucket":"app-e","engine":"kv-cache"},
                {"name":"buckets/app-f","bucket":"app-f","engine":"kv-cache"}
            ]})
        );
        for (key, changed) in [
            (ROOT, query.clone()),
            (READER, query.replace("kv-cache", "object")),
            (READER, query.replace("app-", "other-")),
            (READER, format!("{query}x")),
        ] {
            let result = v5_json(get(key, PATH, &changed).await, StatusCode::BAD_REQUEST);
            assert_eq!(result["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        }
        let empty = v5_json(get(READER, PATH, "view=ENGINE&engine=kv-cache&prefix=app-c").await, StatusCode::OK);
        assert_eq!(empty, json!({"bucketSummaries":[]}));
        // More visible names can remain after a full page even when their engines differ.
        let objects = "view=ENGINE&engine=object&prefix=app-&pageSize=1";
        let mut page = v5_json(get(READER, PATH, objects).await, StatusCode::OK);
        for expected in ["app-a", "app-d"] {
            assert_eq!(page["bucketSummaries"][0]["bucket"], expected);
            let token = page["nextPageToken"].as_str().expect("visible candidates remain");
            page = v5_json(get(READER, PATH, &format!("{objects}&pageToken={token}")).await, StatusCode::OK);
        }
        assert_eq!(page, json!({"bucketSummaries":[]}));
        let listed = v5_json(get("list-allowed", PATH, selection).await, StatusCode::OK);
        assert_eq!(listed["bucketSummaries"].as_array().unwrap().len(), 4);
        v5_json(get("list-allowed", lookup, "view=ENGINE").await, StatusCode::FORBIDDEN);
        // An unreadable binding on a hidden bucket must not affect this caller's page.
        env.ecstore
            .update_bucket_metadata_config("app-c", BUCKET_ENGINE_CONFIG_FILE, b"{".to_vec())
            .await
            .unwrap();
        let visible = v5_json(get(READER, PATH, selection).await, StatusCode::OK);
        assert_eq!(visible["bucketSummaries"].as_array().unwrap().len(), 3);
        v5_json(get(ROOT, PATH, selection).await, StatusCode::SERVICE_UNAVAILABLE);
        // A directory without a committed bucket identity cannot establish
        // access to the engine view, even if the scanner finds it.
        for disk in &env.disk_paths {
            std::fs::create_dir_all(disk.join("legacy-bucket")).unwrap();
        }
        let legacy = "view=ENGINE&engine=object&prefix=legacy-";
        let empty = v5_json(get(ROOT, PATH, legacy).await, StatusCode::OK);
        assert_eq!(empty, json!({"bucketSummaries":[]}));
        let legacy_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::legacy-bucket"}
            ]}"#,
        )
        .unwrap();
        iam.set_policy("engine-read", legacy_only).await.unwrap();
        for query in [legacy, selection] {
            v5_json(get(READER, PATH, query).await, StatusCode::FORBIDDEN);
            v5_json(get(READER, PATH, &format!("{query}&pageToken=invalid")).await, StatusCode::FORBIDDEN);
        }
        let deny_list = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:GetBucketLocation","Resource":"arn:aws:s3:::app-b"},
                {"Effect":"Deny","Action":"s3:ListAllMyBuckets","Resource":"*"}
            ]}"#,
        )
        .unwrap();
        iam.set_policy("engine-read", deny_list).await.unwrap();
        v5_json(get(READER, PATH, selection).await, StatusCode::FORBIDDEN);
        v5_json(get(READER, lookup, "view=ENGINE").await, StatusCode::OK);
        let deny_location = br#"{"Version":"2012-10-17","Statement":[{
            "Effect":"Deny","Principal":"*","Action":"s3:GetBucketLocation","Resource":"arn:aws:s3:::app-b"
        }]}"#;
        env.ecstore
            .update_bucket_metadata_config("app-b", BUCKET_POLICY_CONFIG, deny_location.to_vec())
            .await
            .unwrap();
        v5_json(get(READER, lookup, "view=ENGINE").await, StatusCode::FORBIDDEN);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_engine_verifies_duplicate_create_and_reports_unreadable_bindings() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-engine-lookup", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket("app-existing", false).await;
        env.make_bucket("other-broken", false).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let mut headers = HeaderMap::new();
        headers.insert(http::header::HOST, "localhost:9001".parse().unwrap());
        headers.insert(CREATE_BUCKET_ENGINE_HEADER, "kv-cache".parse().unwrap());
        let create = signed_request_with_headers(Signed::Header, Method::PUT, "/app-existing", "", ROOT, ROOT_SECRET, headers);
        let (status, _, body) = answer(edge.clone(), create).await;
        assert_eq!(status, StatusCode::OK, "{body:?}");
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, "localhost:9001", key, secret, Signed::Header))
        };
        let ordinary = "/rustfs/admin/v5/buckets/app-existing/settings";
        let missing = "/rustfs/admin/v5/buckets/app-missing/settings";
        let broken = "/rustfs/admin/v5/buckets/other-broken/settings";
        let settings = v5_json(get(ROOT, ordinary, "view=ENGINE").await, StatusCode::OK);
        assert_eq!(settings["engine"], "object");
        let defaults = v5_json(get(ROOT, ordinary, "").await, StatusCode::OK);
        assert!(defaults.get("engine").is_none() && defaults["sections"].get("engine").is_none());
        v5_json(get(ROOT, missing, "view=ENGINE").await, StatusCode::NOT_FOUND);
        env.ecstore
            .update_bucket_metadata_config("other-broken", BUCKET_ENGINE_CONFIG_FILE, b"{".to_vec())
            .await
            .unwrap();
        for path in [ordinary, missing, broken] {
            v5_json(get(READER, path, "view=ENGINE").await, StatusCode::FORBIDDEN);
        }
        let query = "view=ENGINE&engine=object";
        v5_json(get(READER, PATH, query).await, StatusCode::FORBIDDEN);
        v5_json(get(READER, PATH, &format!("{query}&pageToken=invalid")).await, StatusCode::FORBIDDEN);
        v5_json(get(ROOT, broken, "view=ENGINE").await, StatusCode::SERVICE_UNAVAILABLE);
        v5_json(get(ROOT, PATH, query).await, StatusCode::SERVICE_UNAVAILABLE);
        let selected = v5_json(get(ROOT, PATH, &format!("{query}&prefix=app")).await, StatusCode::OK);
        assert_eq!(
            selected,
            json!({"bucketSummaries":[{"name":"buckets/app-existing","bucket":"app-existing","engine":"object"}]})
        );
        let (status, _, body) = get(ROOT, "/", "prefix=app&max-buckets=1").await;
        assert_eq!(status, StatusCode::OK, "{body:?}");
        let xml = std::str::from_utf8(&body).unwrap();
        assert!(xml.contains("<Name>app-existing</Name>"));
        assert!(!xml.contains("other-broken") && !xml.to_ascii_lowercase().contains("engine"));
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
        let engines = v5_json(get(READER, "view=ENGINE&engine=object").await, StatusCode::OK);
        assert_eq!(engines["bucketSummaries"].as_array().unwrap().len(), 4);
        assert!(!engines.to_string().contains(VECTOR));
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
        let scans = live_bucket_usage_computations();
        let response = v5_json(get(READER, "").await, StatusCode::OK);
        let rows = response["bucketSummaries"].as_array().unwrap();
        assert_eq!(rows.len(), 3);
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
