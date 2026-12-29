use super::admin_v5::v5_json;
use super::*;
use crate::app::storage_api::bucket::{metadata_sys, quota::BucketQuota};
use crate::app::storage_api::test::set_disk::initialize_quota_ledger_for_test;
use serde_json::json;

#[test]
#[serial_test::serial]
fn admin_v5_quota_stats_preserves_scope_unknown_and_measured_zero() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-quota-stats", || async {
        const BUCKET: &str = "quota-stats-test";
        const STATS: &str = "/rustfs/admin/v5/buckets/quota-stats-test/quotaStats";
        const VECTOR: &str = "/rustfs/admin/v5/buckets/rustfs-v-0123456789abcdef0123456789abcdef/quotaStats";
        const READER: &str = "quota-allowed";
        const SCOPED: &str = "info-no-policy";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let iam = slot.installed_app_context().expect("app context").iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
                {"Effect":"Allow","Action":"s3:GetBucketQuota","Resource":"arn:aws:s3:::quota-stats-test"},
                {"Effect":"Allow","Action":"admin:SetBucketQuota","Resource":"arn:aws:s3:::rustfs-v-0123456789abcdef0123456789abcdef"}
            ]}"#,
        )
        .expect("quota policy");
        iam.set_policy("quota-stats-only", policy).await.expect("save quota policy");
        iam.policy_db_set(SCOPED, UserType::Reg, false, "quota-stats-only")
            .await
            .expect("scope quota reader");
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).expect("management stack");
        let get =
            |key, path, query| answer(edge.clone(), signed(path, query, "localhost:9001", key, USER_SECRET, Signed::Header));

        let unset = v5_json(get(SCOPED, STATS, "").await, StatusCode::OK);
        assert_eq!(unset, json!({"name":"buckets/quota-stats-test/quotaStats", "usageState":"UNKNOWN"}));
        for (key, path, query, status) in [
            ("quota-denied", STATS, "", StatusCode::FORBIDDEN),
            ("quota-writer", STATS, "", StatusCode::FORBIDDEN),
            (SCOPED, "/rustfs/admin/v5/buckets/missing/quotaStats", "", StatusCode::FORBIDDEN),
            (READER, "/rustfs/admin/v5/buckets/missing/quotaStats", "", StatusCode::NOT_FOUND),
            (READER, VECTOR, "", StatusCode::FORBIDDEN),
            (SCOPED, VECTOR, "", StatusCode::NOT_FOUND),
            (
                SCOPED,
                "/rustfs/admin/v5/buckets/rustfs-v-fedcba9876543210fedcba9876543210/quotaStats",
                "",
                StatusCode::FORBIDDEN,
            ),
            (READER, STATS, "view=CONFIG", StatusCode::BAD_REQUEST),
            (READER, STATS, "bucket=other", StatusCode::BAD_REQUEST),
        ] {
            v5_json(get(key, path, query).await, status);
        }

        env.ecstore
            .update_bucket_metadata_config(BUCKET, rustfs_config::QUOTA_CONFIG_FILE, br#"{"quota":4096}"#.to_vec())
            .await
            .expect("legacy quota");
        let legacy_stats = v5_json(get(READER, STATS, "").await, StatusCode::OK);
        assert_eq!(
            legacy_stats,
            json!({"name":"buckets/quota-stats-test/quotaStats", "usageState":"UNKNOWN", "limitBytes":"4096"})
        );
        let config = v5_json(get(READER, "/rustfs/admin/v5/buckets/quota-stats-test/quota", "").await, StatusCode::OK);
        assert!(config.get("reservationProtocol").is_none(), "statistics must not migrate legacy quotas");

        let quota = BucketQuota::new(Some(9_007_199_254_740_993));
        env.ecstore
            .update_bucket_metadata_config(BUCKET, rustfs_config::QUOTA_CONFIG_FILE, quota.marshal_msg().expect("quota bytes"))
            .await
            .expect("durable quota");
        let unmeasured = v5_json(get(READER, STATS, "").await, StatusCode::OK);
        assert_eq!(
            unmeasured,
            json!({"name":"buckets/quota-stats-test/quotaStats", "usageState":"UNKNOWN", "limitBytes":"9007199254740993"})
        );
        initialize_quota_ledger_for_test(env.ecstore.clone(), BUCKET)
            .await
            .expect("measure empty bucket");
        let empty = v5_json(get(READER, STATS, "").await, StatusCode::OK);
        assert_eq!(
            empty,
            json!({
                "name":"buckets/quota-stats-test/quotaStats", "usageState":"MEASURED",
                "limitBytes":"9007199254740993", "usedBytes":"0", "reservedBytes":"0"
            })
        );
        let (status, _, body) = get(READER, "/rustfs/admin/v3/quota-stats/quota-stats-test", "").await;
        assert_eq!(status, StatusCode::OK);
        let legacy: serde_json::Value = serde_json::from_slice(&body).expect("legacy stats");
        assert_eq!(legacy["current_usage"], 0);
        assert_eq!(legacy["quota_limit"], 9_007_199_254_740_993_u64);
        assert!(legacy.get("reservedBytes").is_none());
    });
}
