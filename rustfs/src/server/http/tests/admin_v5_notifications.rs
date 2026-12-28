use super::admin_v5::v5_json;
use super::*;
use crate::admin::storage_api::bucket::metadata::{BUCKET_NOTIFICATION_CONFIG, BUCKET_POLICY_CONFIG};
use crate::app::storage_api::bucket::metadata_sys;
use serde_json::json;

const BUCKET: &str = "notify-test";
const PATH: &str = "/rustfs/admin/v5/buckets/notify-test/notifications";
const MISSING: &str = "/rustfs/admin/v5/buckets/notify-missing/notifications";
const READER: &str = "info-no-policy";
const AUTHORITY: &str = "localhost:9001";
const XML: &[u8] = br#"<NotificationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
    <QueueConfiguration><Id>photos</Id><Queue>arn:rustfs:sqs::primary:webhook</Queue>
    <Event>s3:ObjectCreated:Put</Event></QueueConfiguration>
</NotificationConfiguration>"#;

#[test]
#[serial_test::serial]
fn admin_v5_notifications_share_native_bucket_checks_and_separate_global_reads() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-notifications", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let rules = json!({"Effect":"Allow","Action":"s3:GetBucketNotification","Resource":"arn:aws:s3:::notify-*"});
        let module = json!({"Effect":"Allow","Action":"admin:ServerInfo"});
        let targets = json!({"Effect":"Allow","Action":"admin:GetBucketTarget"});
        let deny = json!({"Effect":"Deny","Action":"s3:GetBucketNotification","Resource":"arn:aws:s3:::notify-test"});
        for (user, statements) in [
            (READER, json!([rules])),
            ("storage-allowed", json!([rules, module])),
            ("info-unrelated", json!([rules, targets])),
            ("storage-denied", json!([rules, module, targets, deny])),
        ] {
            let document = json!({"Version":"2012-10-17","Statement":statements});
            iam.set_policy(user, Policy::parse_config(&serde_json::to_vec(&document).unwrap()).unwrap())
                .await
                .unwrap();
        }
        iam.policy_db_set(READER, UserType::Reg, false, READER).await.unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, AUTHORITY, key, secret, Signed::Header))
        };
        let bad = signed(PATH, "", AUTHORITY, READER, "wrong-secret", Signed::Header);
        v5_json(answer(edge.clone(), bad).await, StatusCode::UNAUTHORIZED);
        v5_json(get(READER, PATH, "view=FULL").await, StatusCode::BAD_REQUEST);
        for path in [PATH, MISSING] {
            v5_json(get("info-allowed", path, "").await, StatusCode::FORBIDDEN);
        }
        v5_json(get(READER, MISSING, "").await, StatusCode::NOT_FOUND);
        let absent = v5_json(get(READER, PATH, "").await, StatusCode::OK);
        assert_eq!(absent["rules"]["state"], "NOT_CONFIGURED");
        assert!(absent.get("subscriptions").is_none());
        assert!(absent["rules"]["etag"].is_string());
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_NOTIFICATION_CONFIG, XML.to_vec())
            .await
            .unwrap();
        assert_eq!(get(READER, "/notify-test", "notification=").await.0, StatusCode::OK);
        for (key, can_read_module, can_read_targets) in [
            (ROOT, true, true),
            (READER, false, false),
            ("storage-allowed", true, false),
            ("info-unrelated", false, true),
        ] {
            let value = v5_json(get(key, PATH, "").await, StatusCode::OK);
            assert_eq!(value["name"], "buckets/notify-test/notifications");
            assert_eq!(value["rules"]["state"], "AVAILABLE");
            assert_eq!(value["rules"]["canEdit"], false);
            assert_ne!(value["rules"]["etag"], absent["rules"]["etag"]);
            assert_eq!(
                value["subscriptions"],
                json!([{"ruleId":"photos","readOnly":true,"rule":{
                "target":"arn:rustfs:sqs::primary:webhook","kind":"QUEUE","events":["s3:ObjectCreated:Put"]}}])
            );
            if can_read_module {
                assert_eq!(value["module"]["state"], "AVAILABLE");
                assert!(value["module"]["etag"].is_string() && value["notifyEnabled"].is_boolean());
            } else {
                assert_eq!(value["module"], json!({"state":"PERMISSION_DENIED"}));
                assert!(value.get("notifyEnabled").is_none());
            }
            if can_read_targets {
                assert_eq!(value["targets"]["state"], "AVAILABLE");
                assert_eq!(value["targetChoices"], json!([]));
            } else {
                assert_eq!(value["targets"], json!({"state":"PERMISSION_DENIED"}));
                assert!(value.get("targetChoices").is_none());
            }
            assert!(value.get("nextTargetPageToken").is_none());
        }

        config.admin_v5_disabled_methods = vec!["GetModuleSwitches".into(), "ListNotificationTargets".into()];
        let reduced = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let owner = || signed(PATH, "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header);
        let value = v5_json(answer(reduced, owner()).await, StatusCode::OK);
        assert_eq!(value["rules"]["state"], "AVAILABLE");
        for section in ["module", "targets"] {
            assert_eq!(value[section], json!({"state":"UNSUPPORTED"}));
        }
        assert!(value.get("notifyEnabled").is_none() && value.get("targetChoices").is_none());
        config.admin_v5_disabled_methods = vec!["GetBucketNotifications".into()];
        let disabled = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        v5_json(answer(disabled, owner()).await, StatusCode::NOT_FOUND);

        for (effect, keys) in [("Allow", vec!["storage-denied"]), ("Deny", vec![READER, ROOT])] {
            let policy = json!({"Version":"2012-10-17","Statement":[{"Effect":effect,"Principal":{"AWS":["*"]},
                "Action":"s3:GetBucketNotification","Resource":"arn:aws:s3:::notify-test"}]});
            env.ecstore
                .update_bucket_metadata_config(BUCKET, BUCKET_POLICY_CONFIG, serde_json::to_vec(&policy).unwrap())
                .await
                .unwrap();
            for key in keys {
                assert_eq!(get(key, "/notify-test", "notification=").await.0, StatusCode::FORBIDDEN);
                v5_json(get(key, PATH, "").await, StatusCode::FORBIDDEN);
            }
        }
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_POLICY_CONFIG, b"{private".to_vec())
            .await
            .unwrap();
        v5_json(get(READER, PATH, "").await, StatusCode::SERVICE_UNAVAILABLE);
        v5_json(get("list-allowed", PATH, "").await, StatusCode::FORBIDDEN);
    });
}
