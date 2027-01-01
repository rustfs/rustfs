use super::admin_v5::v5_json;
use super::*;
use crate::admin::storage_api::bucket::metadata::{BUCKET_POLICY_CONFIG, BUCKET_TAGGING_CONFIG};
use crate::app::storage_api::bucket::metadata_sys;
use rustfs_bucket_engine::{BUCKET_ENGINE_CONFIG_FILE, CREATE_BUCKET_ENGINE_HEADER};
use serde_json::json;

const PATH: &str = "/rustfs/admin/v5/bucketEngines";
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
        for bucket in ["opa-bad-tags", "opa-duplicate-tags", "opa-denied", "opa-error", "opa-visible"] {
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
        let duplicate = b"<Tagging><TagSet><Tag><Key>team</Key><Value>a</Value></Tag><Tag><Key>team</Key><Value>b</Value></Tag></TagSet></Tagging>";
        // Normal metadata updates reject malformed tags. Persist the exact bytes a reader encounters.
        for (bucket, bytes) in [
            ("opa-bad-tags", b"<Tagging><TagSet>".as_slice()),
            ("opa-duplicate-tags", duplicate.as_slice()),
        ] {
            let mut row = env.ecstore.get_bucket_metadata(bucket).await.unwrap().as_ref().clone();
            row.tagging_config_xml = bytes.to_vec();
            row.save_with_store(env.ecstore.clone()).await.unwrap();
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
        use std::sync::atomic::{AtomicBool, Ordering};
        let allow = Arc::new(AtomicBool::new(false));
        let fail = Arc::new(AtomicBool::new(false));
        let bad_tags_seen = Arc::new(AtomicBool::new(false));
        let controls = (allow.clone(), fail.clone(), bad_tags_seen.clone());
        let app = Router::new().route(
            "/decision",
            post(move |Json(body): Json<serde_json::Value>| {
                let store = store.clone();
                let (allow, fail, bad_tags_seen) = controls.clone();
                async move {
                    let bucket = body["input"]["resource"]["bucket"].as_str().unwrap();
                    match bucket {
                        "opa-bad-tags" | "opa-duplicate-tags" => {
                            bad_tags_seen.store(true, Ordering::Relaxed);
                            Ok(Json(json!({"result":true})))
                        }
                        "opa-error" if fail.load(Ordering::Relaxed) => Err(StatusCode::SERVICE_UNAVAILABLE),
                        "opa-visible" => {
                            let permitted = allow.load(Ordering::Relaxed)
                                && body["input"]["context"]["conditions"]["ExistingBucketTag/team"] == json!(["images"]);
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
        let query = "engine=object&prefix=opa-";
        v5_json(get(query).await, StatusCode::FORBIDDEN);
        allow.store(true, Ordering::Relaxed);
        let page = v5_json(get(query).await, StatusCode::OK);
        assert!(!bad_tags_seen.load(Ordering::Relaxed));
        assert_eq!(page["bucketEngines"].as_array().unwrap().len(), 1);
        fail.store(true, Ordering::Relaxed);
        assert_eq!(page["bucketEngines"][0]["bucket"], "opa-visible");
        assert_eq!(page["bucketEngines"][0]["engine"], "object");
        let lookup = |bucket: &str| {
            answer(
                edge.clone(),
                signed(
                    &format!("/rustfs/admin/v5/buckets/{bucket}/engine"),
                    "",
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
        for (path, query) in [(PATH, "engine=object"), ("/rustfs/admin/v5/buckets/engine-owner/engine", "")] {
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
        let lookup = "/rustfs/admin/v5/buckets/app-b/engine";
        let found = v5_json(get(READER, lookup, "").await, StatusCode::OK);
        assert_eq!(found, json!({"name":"buckets/app-b/engine","bucket":"app-b","engine":"kv-cache"}));
        v5_json(get(READER, lookup, "sections=tags").await, StatusCode::BAD_REQUEST);
        v5_json(get(READER, "/rustfs/admin/v5/buckets/app-c/engine", "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, "/rustfs/admin/v5/bucketSummaries", "view=BASIC").await, StatusCode::FORBIDDEN);
        let selection = "engine=kv-cache&prefix=app-";
        let first = v5_json(get(READER, PATH, &format!("{selection}&pageSize=1")).await, StatusCode::OK);
        assert_eq!(
            first["bucketEngines"],
            json!([{"name":"buckets/app-b/engine","bucket":"app-b","engine":"kv-cache"}])
        );
        let token = first["nextPageToken"].as_str().expect("more visible KV buckets");
        let query = format!("{selection}&pageSize=2&pageToken={token}");
        let last = v5_json(get(READER, PATH, &query).await, StatusCode::OK);
        assert_eq!(
            last,
            json!({"bucketEngines":[
                {"name":"buckets/app-e/engine","bucket":"app-e","engine":"kv-cache"},
                {"name":"buckets/app-f/engine","bucket":"app-f","engine":"kv-cache"}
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
        let empty = v5_json(get(READER, PATH, "engine=kv-cache&prefix=app-c").await, StatusCode::OK);
        assert_eq!(empty, json!({"bucketEngines":[]}));
        // More visible names can remain after a full page even when their engines differ.
        let objects = "engine=object&prefix=app-&pageSize=1";
        let mut page = v5_json(get(READER, PATH, objects).await, StatusCode::OK);
        for expected in ["app-a", "app-d"] {
            assert_eq!(page["bucketEngines"][0]["bucket"], expected);
            let token = page["nextPageToken"].as_str().expect("visible candidates remain");
            page = v5_json(get(READER, PATH, &format!("{objects}&pageToken={token}")).await, StatusCode::OK);
        }
        assert_eq!(page, json!({"bucketEngines":[]}));
        let listed = v5_json(get("list-allowed", PATH, selection).await, StatusCode::OK);
        assert_eq!(listed["bucketEngines"].as_array().unwrap().len(), 4);
        v5_json(get("list-allowed", lookup, "").await, StatusCode::FORBIDDEN);
        // An unreadable binding on a hidden bucket must not affect this caller's page.
        env.ecstore
            .update_bucket_metadata_config("app-c", BUCKET_ENGINE_CONFIG_FILE, b"{".to_vec())
            .await
            .unwrap();
        let visible = v5_json(get(READER, PATH, selection).await, StatusCode::OK);
        assert_eq!(visible["bucketEngines"].as_array().unwrap().len(), 3);
        v5_json(get(ROOT, PATH, selection).await, StatusCode::SERVICE_UNAVAILABLE);
        // A directory without a committed bucket identity cannot establish
        // access to the engine listing, even if the scanner finds it.
        for disk in &env.disk_paths {
            std::fs::create_dir_all(disk.join("legacy-bucket")).unwrap();
        }
        let legacy = "engine=object&prefix=legacy-";
        let empty = v5_json(get(ROOT, PATH, legacy).await, StatusCode::OK);
        assert_eq!(empty, json!({"bucketEngines":[]}));
        let legacy_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::legacy-bucket"}
            ]}"#,
        )
        .unwrap();
        iam.set_policy("engine-read", legacy_only).await.unwrap();
        v5_json(get(READER, PATH, &query).await, StatusCode::FORBIDDEN);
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
        v5_json(get(READER, lookup, "").await, StatusCode::OK);
        let deny_location = br#"{"Version":"2012-10-17","Statement":[{
            "Effect":"Deny","Principal":"*","Action":"s3:GetBucketLocation","Resource":"arn:aws:s3:::app-b"
        }]}"#;
        env.ecstore
            .update_bucket_metadata_config("app-b", BUCKET_POLICY_CONFIG, deny_location.to_vec())
            .await
            .unwrap();
        v5_json(get(READER, lookup, "").await, StatusCode::FORBIDDEN);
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
        let ordinary = "/rustfs/admin/v5/buckets/app-existing/engine";
        let missing = "/rustfs/admin/v5/buckets/app-missing/engine";
        let broken = "/rustfs/admin/v5/buckets/other-broken/engine";
        let settings = v5_json(get(ROOT, ordinary, "").await, StatusCode::OK);
        assert_eq!(settings["engine"], "object");
        let settings_path = "/rustfs/admin/v5/buckets/app-existing/settings";
        let defaults = v5_json(get(ROOT, settings_path, "").await, StatusCode::OK);
        v5_json(get(ROOT, settings_path, "view=ENGINE").await, StatusCode::BAD_REQUEST);
        v5_json(
            get(ROOT, "/rustfs/admin/v5/bucketSummaries", "view=ENGINE&engine=object").await,
            StatusCode::BAD_REQUEST,
        );
        assert!(defaults.get("engine").is_none() && defaults["sections"].get("engine").is_none());
        v5_json(get(ROOT, missing, "").await, StatusCode::NOT_FOUND);
        env.ecstore
            .update_bucket_metadata_config("other-broken", BUCKET_ENGINE_CONFIG_FILE, b"{".to_vec())
            .await
            .unwrap();
        for path in [ordinary, missing, broken] {
            v5_json(get(READER, path, "").await, StatusCode::FORBIDDEN);
        }
        let query = "engine=object";
        v5_json(get(READER, PATH, query).await, StatusCode::FORBIDDEN);
        v5_json(get(READER, PATH, &format!("{query}&pageToken=invalid")).await, StatusCode::FORBIDDEN);
        v5_json(get(ROOT, broken, "").await, StatusCode::SERVICE_UNAVAILABLE);
        v5_json(get(ROOT, PATH, query).await, StatusCode::SERVICE_UNAVAILABLE);
        let selected = v5_json(get(ROOT, PATH, &format!("{query}&prefix=app")).await, StatusCode::OK);
        assert_eq!(
            selected,
            json!({"bucketEngines":[{"name":"buckets/app-existing/engine","bucket":"app-existing","engine":"object"}]})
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
fn admin_v5_bucket_engine_large_sparse_inventory_completes_with_iam_and_opa() {
    use crate::admin::handlers::bucket_engines_v5::SNAPSHOT_READS;
    use axum::{Json, Router, routing::post};
    use futures::StreamExt;
    use rustfs_iam::{store::object::ObjectStore, sys::IamSys};
    use rustfs_policy::policy::opa;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{Duration, Instant};

    const COUNT: usize = 1_508;
    const GRANTS: [&str; 4] = ["sparse-0504", "sparse-1502", "sparse-1503", "sparse-1505"];
    crate::app::gating_test_env::run_large_stack_test("admin-v5-engine-sparse", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        futures::stream::iter(0..COUNT)
            .for_each_concurrent(8, |i| {
                let env = &env;
                async move { env.make_bucket(&format!("sparse-{i:04}"), false).await }
            })
            .await;
        let iam = slot.installed_app_context().expect("app context").iam().handle();
        let policy = json!({"Version":"2012-10-17","Statement":[{
            "Effect":"Allow","Action":"s3:ListBucket",
            "Resource": GRANTS.map(|bucket| format!("arn:aws:s3:::{bucket}"))
        }]});
        iam.set_policy("sparse-reader", Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(READER, UserType::Reg, false, "sparse-reader")
            .await
            .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/decision", listener.local_addr().unwrap());
        let decisions = Arc::new(AtomicUsize::new(0));
        let count = decisions.clone();
        let app = Router::new().route(
            "/decision",
            post(move |Json(body): Json<serde_json::Value>| {
                count.fetch_add(1, Ordering::Relaxed);
                async move {
                    tokio::time::sleep(Duration::from_millis(1)).await;
                    let input = &body["input"];
                    let bucket = input["resource"]["bucket"].as_str().unwrap();
                    Json(json!({"result": input["action"] == "s3:ListBucket" && GRANTS.contains(&bucket)}))
                }
            }),
        );
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for opa_enabled in [false, true] {
            let _plugin = opa_enabled.then(|| {
                IamSys::<ObjectStore>::set_policy_plugin_client_for_test(opa::AuthZPlugin::new(opa::Args {
                    url: url.clone(),
                    auth_token: String::new(),
                }))
            });
            let started = Instant::now();
            let mut returned = Vec::new();
            let mut pages = Vec::new();
            let mut token = String::new();
            let mut reads = 0;
            let mut empty = false;
            loop {
                let size = [2, 1, 3, 2][pages.len() % 4];
                let query = format!("engine=object&prefix=sparse-&pageSize={size}{token}");
                let previous = decisions.load(Ordering::Relaxed);
                SNAPSHOT_READS.set(0);
                let result =
                    answer(edge.clone(), signed(PATH, &query, "localhost:9001", READER, USER_SECRET, Signed::Header)).await;
                let snapshots = SNAPSHOT_READS.get();
                let calls = decisions.load(Ordering::Relaxed) - previous;
                assert!(snapshots <= 500 && calls <= 1001, "reads={snapshots}, decisions={calls}");
                reads += snapshots;
                let status = result.0;
                pages.push((status.as_u16(), snapshots, calls));
                assert!(pages.len() < 40, "pagination stalled: {pages:?}");
                let page = if status == StatusCode::ACCEPTED {
                    let pending = v5_json(result, StatusCode::ACCEPTED);
                    assert!(returned.is_empty());
                    assert_eq!(pending.as_object().unwrap().len(), 1);
                    assert!(pending["nextPageToken"].is_string());
                    pending
                } else {
                    let page = v5_json(result, StatusCode::OK);
                    let rows = page["bucketEngines"].as_array().unwrap();
                    assert!(rows.len() <= size);
                    empty |= rows.is_empty() && page.get("nextPageToken").is_some();
                    returned.extend(rows.iter().map(|row| row["bucket"].as_str().unwrap().to_owned()));
                    page
                };
                let Some(next) = page["nextPageToken"].as_str() else { break };
                assert!(!next.contains("sparse-"));
                token = format!("&pageToken={next}");
            }
            let total = decisions.load(Ordering::Relaxed);
            eprintln!(
                "engine listing opa={opa_enabled} elapsed={:?} snapshots={reads} OPA={total} pages={pages:?}",
                started.elapsed()
            );
            assert_eq!(pages[0].0, 202);
            assert!(empty);
            assert_eq!(returned, GRANTS);
            if opa_enabled {
                assert!((COUNT..COUNT + 40).contains(&reads));
                assert!(total >= COUNT * 2 - GRANTS.len());
            } else {
                assert!((GRANTS.len()..40).contains(&reads));
                assert_eq!(total, 0);
            }
        }
        server.abort();
    });
}
