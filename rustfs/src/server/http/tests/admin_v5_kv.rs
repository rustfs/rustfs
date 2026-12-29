use super::admin_v5::v5_json;
use super::*;
use crate::admin::storage_api::bucket::metadata_sys::read_scoped_engine_snapshot;
use crate::app::storage_api::bucket::metadata_sys;
use crate::bucket_engine::{EngineRegistry, dispatch};
use crate::kvcache_engine::KvCacheEngine;
use rustfs_bucket_engine::{BUCKET_ENGINE_CONFIG_FILE, NodeEnvironment, NodeTargets, PlacementView};
use serde_json::json;

#[test]
#[serial_test::serial]
fn admin_v5_kv_overview_scopes_placement_and_each_optional_sample() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-kv", || async {
        const BUCKET: &str = "kv-overview-test";
        const PATH: &str = "/rustfs/admin/v5/buckets/kv-overview-test/kvOverview";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (user, prefix) in [("info-no-policy", ""), ("info-unrelated", "private/")] {
            let policy = json!({"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:GetObject","Resource":"*"},
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::kv-overview-test",
                 "Condition":{"StringEquals":{"s3:prefix": prefix}}}
            ]});
            iam.set_policy(user, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
                .await
                .unwrap();
            iam.policy_db_set(user, UserType::Reg, false, user).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let get = |key, query| answer(edge.clone(), signed(PATH, query, "localhost:9001", key, USER_SECRET, Signed::Header));
        v5_json(get("list-allowed", "").await, StatusCode::FORBIDDEN);
        v5_json(get("info-no-policy", "").await, StatusCode::BAD_REQUEST);
        for invalid in ["includeSample=1", "prefix=private"] {
            v5_json(get("info-no-policy", invalid).await, StatusCode::BAD_REQUEST);
        }
        let mut repeated = signed(
            PATH,
            "includeSample=true",
            "localhost:9001",
            "info-no-policy",
            USER_SECRET,
            Signed::Header,
        );
        *repeated.uri_mut() = format!("{PATH}?includeSample=true&includeSample=false").parse().unwrap();
        v5_json(answer(edge.clone(), repeated).await, StatusCode::BAD_REQUEST);

        let temp = tempfile::tempdir().unwrap();
        let view = PlacementView::from_nodes(vec![NodeTargets {
            node: "local".into(),
            drives: 1,
            online: true,
        }]);
        let version = view.version.to_string();
        let registry = EngineRegistry::global();
        let environment = Arc::new(NodeEnvironment::new("local".into(), vec![temp.path().to_owned()], view));
        assert!(registry.set_environment(environment.clone()));
        assert!(registry.register_engine(Arc::new(KvCacheEngine::new(environment))));
        let binding =
            br#"{"engine":"kv-cache","config_version":1,"config":{"segment_mib":16,"direct_io":false,"spare_segments":0}}"#;
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_ENGINE_CONFIG_FILE, binding.to_vec())
            .await
            .unwrap();
        let stored = read_scoped_engine_snapshot(&env.ecstore, BUCKET).await.unwrap().unwrap();
        let incarnation = stored.bucket_incarnation.as_u128();
        if let Some(task) = registry.publish(BUCKET, Some((binding, incarnation))) {
            task.await.unwrap();
        }
        let bound = dispatch::bound_bucket(BUCKET).unwrap().unwrap();
        let bare = v5_json(get("info-no-policy", "").await, StatusCode::OK);
        assert_eq!(bare["placement"]["version"], version);
        assert_eq!(bare["placement"]["nodes"], json!([{"node":"local","drives":1}]));
        let settings = |key, secret, query| {
            answer(
                edge.clone(),
                signed(
                    "/rustfs/admin/v5/buckets/kv-overview-test/settings",
                    query,
                    "localhost:9001",
                    key,
                    secret,
                    Signed::Header,
                ),
            )
        };
        let configured = v5_json(settings(ROOT, ROOT_SECRET, "sections=policy&sections=tags").await, StatusCode::OK);
        assert!(bare["bindingEtag"].is_string());
        assert_eq!(configured["bindingEtag"], bare["bindingEtag"]);
        let restricted = v5_json(
            settings("quota-allowed", USER_SECRET, "sections=tags&sections=quota").await,
            StatusCode::OK,
        );
        assert_eq!(restricted["sections"]["tags"], json!({"state":"PERMISSION_DENIED"}));
        assert!(restricted.get("bindingEtag").is_none());
        let unrelated = v5_json(settings(ROOT, ROOT_SECRET, "sections=versioning").await, StatusCode::OK);
        assert!(unrelated.get("bindingEtag").is_none());
        assert!(bare.get("sample").is_none() && bare.get("sampleState").is_none());
        assert_eq!(bare, v5_json(get("info-no-policy", "includeSample=false").await, StatusCode::OK));
        let empty = v5_json(get("info-no-policy", "includeSample=true").await, StatusCode::OK);
        assert_eq!(empty["sample"], json!([]));
        for i in 0..6 {
            dispatch::test_support::put(&bound, &format!("nested/entry{i}"), b"not-for-the-overview").await;
        }
        let result = v5_json(get("info-no-policy", "includeSample=true").await, StatusCode::OK);
        assert_eq!(result["sampleState"], "AVAILABLE");
        assert_eq!(result["sample"].as_array().unwrap().len(), 4);
        assert_eq!(result["sample"][0]["key"], "nested/entry0");
        assert_eq!(result["sample"][0]["sizeBytes"], "20");
        assert!(!result.to_string().contains("not-for-the-overview"));
        assert_eq!(result["bindingEtag"], bare["bindingEtag"]);
        let restricted = v5_json(get("info-unrelated", "includeSample=true").await, StatusCode::OK);
        assert_eq!(restricted["placement"], bare["placement"]);
        assert_eq!(restricted["sampleState"], "PERMISSION_DENIED");
        assert!(restricted.get("sample").is_none());
        v5_json(get("list-allowed", "includeSample=true").await, StatusCode::FORBIDDEN);
        // Engine registration is process-wide. Exercise both methods on the same temporary drive.
        let etag = bare["bindingEtag"].as_str().unwrap();
        super::admin_v5_kv_verify::verify_bound_reads(slot, &bound, temp.path(), etag).await;
        if let Some(task) = registry.publish(BUCKET, Some((binding, incarnation ^ 1))) {
            task.await.unwrap();
        }
        v5_json(get("info-no-policy", "includeSample=true").await, StatusCode::SERVICE_UNAVAILABLE);
        let verify = super::admin_v5_kv_verify::signed_verify(ROOT, "nested/entry0", etag);
        v5_json(answer(edge.clone(), verify).await, StatusCode::SERVICE_UNAVAILABLE);
        let changed = v5_json(settings(ROOT, ROOT_SECRET, "sections=tags").await, StatusCode::OK);
        assert!(changed.get("bindingEtag").is_none());
        if let Some(task) = registry.publish(BUCKET, None) {
            task.await.unwrap();
        }
    });
}
