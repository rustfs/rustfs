use super::admin_v5::v5_json;
use super::*;
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::test::data_usage::{live_bucket_usage_computations, store_data_usage_in_backend};
use rustfs_data_usage::{BucketUsageInfo, DataUsageInfo};
use serde_json::json;

#[test]
#[serial_test::serial]
fn admin_v5_data_usage_only_counts_permitted_current_measurements() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-usage", || async {
        const PATH: &str = "/rustfs/admin/v5/dataUsage";
        const SCOPED: &str = "info-no-policy";
        const GLOBAL: &str = "usage-allowed";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket("usage-public", false).await;
        env.make_bucket("usage-private", false).await;
        let iam = slot.installed_app_context().expect("app context").iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::*"},
                {"Effect":"Deny","Action":"s3:ListBucket","Resource":"arn:aws:s3:::usage-private"}
            ]}"#,
        )
        .expect("list policy");
        iam.set_policy("usage-scoped", policy).await.unwrap();
        iam.policy_db_set(SCOPED, UserType::Reg, false, "usage-scoped").await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("management stack");
        let get = |key, query| answer(edge.clone(), signed(PATH, query, "localhost:9001", key, USER_SECRET, Signed::Header));
        for key in ["info-allowed", "usage-denied", "list-denied"] {
            v5_json(get(key, "").await, StatusCode::FORBIDDEN);
        }
        v5_json(get(GLOBAL, "view=snapshot").await, StatusCode::BAD_REQUEST);
        let scans = live_bucket_usage_computations();
        let unknown = v5_json(get(SCOPED, "").await, StatusCode::OK);
        assert_eq!(unknown, json!({"name":"dataUsage", "partial":true, "currentBuckets":"1"}));

        let mut snapshot = DataUsageInfo {
            last_update: Some(std::time::SystemTime::now()),
            usage_snapshot_complete: true,
            usage_snapshot_converged: Some(true),
            buckets_count: 2,
            ..Default::default()
        };
        for (name, size, objects_count) in [("usage-public", 0, 0), ("usage-private", 9_007_199_254_740_993, 13)] {
            let id = env
                .ecstore
                .bucket_incarnation_id_from_disk(name)
                .await
                .expect("live bucket identity");
            snapshot.bucket_sizes.insert(name.into(), size);
            snapshot.buckets_usage.insert(
                name.into(),
                BucketUsageInfo {
                    bucket_incarnation: Some(id.to_string()),
                    size,
                    objects_count,
                    ..Default::default()
                },
            );
        }
        snapshot.calculate_totals();
        store_data_usage_in_backend(snapshot, env.ecstore.clone())
            .await
            .expect("persist scanner snapshot");
        let zero = v5_json(get(SCOPED, "").await, StatusCode::OK);
        assert_eq!(zero["usedBytes"], "0");
        assert_eq!(zero["objects"], "0");
        assert_eq!(zero["currentBuckets"], "1");
        assert_eq!(zero["measuredBuckets"], "1");
        assert_eq!(zero["partial"], false);
        assert!(zero.get("sampleTime").is_none());
        assert!(zero.get("converged").is_none());
        assert!(!zero.to_string().contains("usage-private"));
        for key in [GLOBAL, "list-allowed"] {
            let full = v5_json(get(key, "").await, StatusCode::OK);
            assert_eq!(full["usedBytes"], "9007199254740993");
            assert_eq!(full["objects"], "13");
            assert_eq!(full["currentBuckets"], "2");
            assert_eq!(full["measuredBuckets"], "2");
            assert_eq!(full["partial"], false);
            if key == GLOBAL {
                assert!(
                    full["sampleTime"]
                        .as_str()
                        .is_some_and(|time| time.parse::<jiff::Timestamp>().is_ok())
                );
                assert_eq!(full["converged"], true);
            } else {
                assert!(full.get("sampleTime").is_none());
                assert!(full.get("converged").is_none());
            }
        }
        env.make_bucket("usage-new", false).await;
        let partial = v5_json(get(SCOPED, "").await, StatusCode::OK);
        assert_eq!(partial["currentBuckets"], "2");
        assert_eq!(partial["measuredBuckets"], "1");
        assert_eq!(partial["objects"], "0");
        assert_eq!(partial["partial"], true);
        assert_eq!(partial["converged"], false);
        let prefix_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::*","Condition":{"StringEquals":{"s3:prefix":"team/"}}}
        ]}"#,
        ).unwrap();
        iam.set_policy("usage-scoped", prefix_only).await.unwrap();
        for (path, query) in [(PATH, ""), ("/rustfs/admin/v5/clusterSnapshot", "sections=usage")] {
            let mut request = signed(path, query, "localhost:9001", SCOPED, USER_SECRET, Signed::Header);
            request.headers_mut().insert("prefix", "team/".parse().unwrap());
            v5_json(answer(edge.clone(), request).await, StatusCode::FORBIDDEN);
        }

        let group_only = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:ListBucket","Resource":"arn:aws:s3:::*","Condition":{"StringEquals":{"aws:groups":"usage-ops"}}}
        ]}"#,
        ).unwrap();
        iam.set_policy("usage-scoped", group_only).await.unwrap();
        v5_json(get(SCOPED, "").await, StatusCode::FORBIDDEN);
        iam.add_users_to_group("usage-ops", vec![SCOPED.into()]).await.unwrap();
        v5_json(get(SCOPED, "").await, StatusCode::OK);
        iam.remove_users_from_group("usage-ops", vec![SCOPED.into()]).await.unwrap();
        v5_json(get(SCOPED, "").await, StatusCode::FORBIDDEN);
        assert_eq!(live_bucket_usage_computations(), scans, "inventory reads must not enumerate objects");
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_health_report_requires_obd_and_exposes_only_local_findings() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-health-report", || async {
        const PATH: &str = "/rustfs/admin/v5/healthReport";
        const READER: &str = "info-no-policy";
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().expect("app context").iam().handle();
        let policy =
            Policy::parse_config(br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"admin:OBDInfo"}]}"#)
                .expect("diagnostics policy");
        iam.set_policy("obd-only", policy).await.unwrap();
        iam.policy_db_set(READER, UserType::Reg, false, "obd-only").await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("management stack");
        let get = |key, query| answer(edge.clone(), signed(PATH, query, "localhost:9001", key, USER_SECRET, Signed::Header));
        for key in ["info-allowed", "storage-allowed", "usage-allowed", "list-allowed"] {
            v5_json(get(key, "").await, StatusCode::FORBIDDEN);
        }
        for query in ["scope=CLUSTER", "scope=", "peer=local"] {
            v5_json(get(READER, query).await, StatusCode::BAD_REQUEST);
        }
        let mut repeated = signed(PATH, "scope=NODE", "localhost:9001", READER, USER_SECRET, Signed::Header);
        *repeated.uri_mut() = format!("{PATH}?scope=NODE&scope=STORAGE").parse().unwrap();
        v5_json(answer(edge.clone(), repeated).await, StatusCode::BAD_REQUEST);
        for (query, check_count) in [("", 2), ("scope=NODE", 2), ("scope=STORAGE", 1)] {
            let report = v5_json(get(READER, query).await, StatusCode::OK);
            assert_eq!(report.as_object().unwrap().len(), 3);
            assert_eq!(report["name"], "healthReport");
            assert!(matches!(report["state"].as_str(), Some("HEALTHY" | "DEGRADED" | "UNKNOWN")));
            let checks = report["checks"].as_array().unwrap();
            assert_eq!(checks.len(), check_count);
            assert_eq!(checks[0]["field"], "storage");
            if check_count == 2 {
                assert_eq!(checks[1]["field"], "memory");
            }
            for check in checks {
                assert_eq!(check.as_object().unwrap().len(), 2);
                assert!(matches!(
                    check["reason"].as_str(),
                    Some("OK" | "UNKNOWN" | "DRIVE_DEGRADED" | "MEMORY_EXHAUSTED")
                ));
            }
        }
    });
}
