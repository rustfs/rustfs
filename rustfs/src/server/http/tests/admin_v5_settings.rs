use super::admin_v5::v5_json;
use super::*;
use crate::admin::storage_api::bucket::metadata::{
    BUCKET_CORS_CONFIG, BUCKET_POLICY_CONFIG, BUCKET_SSECONFIG, BUCKET_TAGGING_CONFIG, BUCKET_VERSIONING_CONFIG,
    OBJECT_LOCK_CONFIG,
};
use crate::app::storage_api::bucket::metadata_sys;
use crate::app::storage_api::bucket_usecase::bucket::metadata::BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG;
use crate::app::storage_api::bucket_usecase::contract::bucket::{BucketOperations as _, DeleteBucketOptions};
use serde_json::json;

const BUCKET: &str = "settings-test";
const SETTINGS: &str = "/rustfs/admin/v5/buckets/settings-test/settings";
const QUOTA: &str = "/rustfs/admin/v5/buckets/settings-test/quota";
const MISSING: &str = "/rustfs/admin/v5/buckets/settings-missing/settings";
const READER: &str = "info-no-policy";
const AUTHORITY: &str = "localhost:9001";
const TAGS: &[u8] = br#"<Tagging><TagSet>
    <Tag><Key>team</Key><Value>images</Value></Tag>
    <Tag><Key>!rustfs-swift-metadata</Key><Value>1</Value></Tag>
    <Tag><Key>swift-meta-hidden</Key><Value>private</Value></Tag>
</TagSet></Tagging>"#;

#[test]
#[serial_test::serial]
fn admin_v5_settings_enforces_native_bucket_policy_iam_and_conditions() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-settings-auth", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_TAGGING_CONFIG, TAGS.to_vec())
            .await
            .unwrap();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let policy = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:GetBucketTagging","Resource":"arn:aws:s3:::settings-*"},
            {"Effect":"Allow","Action":["s3:PutBucketTagging","s3:PutBucketCors"],"Resource":"arn:aws:s3:::settings-test"},
            {"Effect":"Allow","Action":"s3:PutObject","Resource":"arn:aws:s3:::settings-test/images/*"},
            {"Effect":"Allow","Action":"s3:GetBucketNotification","Resource":"arn:aws:s3:::settings-test"},
            {"Effect":"Allow","Action":"admin:GetBucketOnDemandMigration","Resource":"arn:aws:s3:::settings-test"},
            {"Effect":"Allow","Action":"s3:GetBucketLifecycle","Resource":"arn:aws:s3:::settings-other"},
            {"Effect":"Deny","Action":"s3:GetReplicationConfiguration","Resource":"arn:aws:s3:::settings-test"},
            {"Effect":"Allow","Action":"s3:DeleteBucketCors","Resource":"arn:aws:s3:::settings-other"},
            {"Effect":"Allow","Action":"s3:PutBucketVersioning","Resource":"arn:aws:s3:::settings-test",
                "Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}},
            {"Effect":"Allow","Action":"s3:GetBucketVersioning","Resource":"arn:aws:s3:::settings-test",
                "Condition":{"IpAddress":{"aws:SourceIp":"10.0.0.0/8"}}},
            {"Effect":"Deny","Action":"s3:GetBucketPolicy","Resource":"arn:aws:s3:::settings-test"}
        ]}"#,
        )
        .unwrap();
        iam.set_policy("settings-reader", policy).await.unwrap();
        iam.policy_db_set(READER, UserType::Reg, false, "settings-reader")
            .await
            .unwrap();
        let denied = Policy::parse_config(
            br#"{"Version":"2012-10-17","Statement":[
            {"Effect":"Allow","Action":"s3:GetBucketTagging","Resource":"arn:aws:s3:::settings-test"},
            {"Effect":"Allow","Action":"admin:GetBucketOnDemandMigration","Resource":"*"},
            {"Effect":"Deny","Action":"admin:GetBucketOnDemandMigration","Resource":"arn:aws:s3:::settings-test"}
        ]}"#,
        )
        .unwrap();
        iam.set_policy("settings-migration-denied", denied).await.unwrap();
        iam.policy_db_set("info-allowed", UserType::Reg, false, "settings-migration-denied")
            .await
            .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, AUTHORITY, key, secret, Signed::Header))
        };

        for path in [SETTINGS, MISSING] {
            v5_json(get("list-allowed", path, "").await, StatusCode::FORBIDDEN);
            v5_json(get("list-allowed", path, "view=NAVIGATION").await, StatusCode::FORBIDDEN);
            v5_json(get("quota-writer", path, "").await, StatusCode::FORBIDDEN);
            let editor = v5_json(get("quota-writer", path, "view=NAVIGATION").await, StatusCode::OK);
            assert_eq!(editor["allowedActions"], json!(["admin:SetBucketQuota"]));
            assert_eq!(editor["navigation"], json!([]));
            assert_eq!(editor.as_object().unwrap().len(), 4);
            let sections = editor["sections"].as_object().unwrap();
            assert_eq!(sections.len(), 7);
            assert!(
                sections
                    .values()
                    .all(|section| section == &json!({"state": "PERMISSION_DENIED"}))
            );
        }
        v5_json(get(READER, MISSING, "sections=tags").await, StatusCode::NOT_FOUND);
        v5_json(get(READER, SETTINGS, "sections=policy").await, StatusCode::FORBIDDEN);
        v5_json(get("quota-writer", SETTINGS, "sections=quota").await, StatusCode::FORBIDDEN);
        v5_json(get("quota-denied", SETTINGS, "sections=quota").await, StatusCode::FORBIDDEN);
        for invalid in [
            "sections=",
            "sections=Tags",
            "sections=tags&sections=tags",
            "sections=tags&view=FULL",
            "sections=tags&view=NAVIGATION",
            "view=NAVIGATION&extra=",
            "view=navigation",
        ] {
            v5_json(get(READER, SETTINGS, invalid).await, StatusCode::BAD_REQUEST);
        }
        // The signer rejects repeated scalar names and empty components. Exercise both at the HTTP boundary.
        for query in ["view=NAVIGATION&view=NAVIGATION", "view=NAVIGATION&"] {
            let mut request = signed(SETTINGS, "view=NAVIGATION", AUTHORITY, READER, USER_SECRET, Signed::Header);
            *request.uri_mut() = format!("{SETTINGS}?{query}").parse().unwrap();
            v5_json(answer(edge.clone(), request).await, StatusCode::BAD_REQUEST);
        }
        let partial = v5_json(get(READER, SETTINGS, "sections=tags&sections=policy").await, StatusCode::OK);
        assert!(partial.get("allowedActions").is_none());
        let full = v5_json(get(READER, SETTINGS, "").await, StatusCode::OK);
        assert!(full.get("navigation").is_none() && partial.get("navigation").is_none());
        let page = v5_json(get(READER, SETTINGS, "view=NAVIGATION").await, StatusCode::OK);
        assert_eq!(page["navigation"], json!(["OBJECTS", "EVENTS"]));
        assert_eq!(page["allowedActions"], full["allowedActions"]);
        assert_eq!(page["sections"], full["sections"]);
        let root_page = v5_json(get(ROOT, SETTINGS, "view=NAVIGATION").await, StatusCode::OK);
        assert_eq!(root_page["navigation"], json!(["OBJECTS", "EVENTS", "LIFECYCLE", "REPLICATION"]));
        assert_eq!(
            full["allowedActions"],
            json!(["s3:PutBucketCors", "s3:PutBucketTagging", "admin:GetBucketOnDemandMigration"])
        );
        let denied = v5_json(get("info-allowed", SETTINGS, "view=NAVIGATION").await, StatusCode::OK);
        assert_eq!(denied["allowedActions"], json!([]));
        let quota_reader = v5_json(get("quota-allowed", SETTINGS, "").await, StatusCode::OK);
        assert_eq!(quota_reader["allowedActions"], json!([]));
        assert_eq!(partial["sections"].as_object().unwrap().len(), 2);
        assert_eq!(partial["sections"]["tags"]["state"], "AVAILABLE");
        assert_eq!(partial["sections"]["policy"], json!({"state":"PERMISSION_DENIED"}));
        assert_eq!(partial["tags"], json!([{"key":"team","value":"images"}]));
        assert!(partial.get("policy").is_none() && partial.get("quota").is_none() && partial.get("bindingEtag").is_none());
        assert_eq!(get(READER, "/settings-test", "tagging=").await.0, StatusCode::OK);

        for (client, peer, status) in [
            ("10.1.2.3:4123", "203.0.113.1:1234", StatusCode::OK),
            ("203.0.113.1:1234", "10.1.2.3:4123", StatusCode::FORBIDDEN),
        ] {
            let mut request = signed(SETTINGS, "sections=versioning", AUTHORITY, READER, USER_SECRET, Signed::Header);
            request.extensions_mut().insert(Some(RemoteAddr(peer.parse().unwrap())));
            request
                .extensions_mut()
                .insert(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
            v5_json(answer(edge.clone(), request).await, status);
            let mut request = signed(SETTINGS, "", AUTHORITY, READER, USER_SECRET, Signed::Header);
            request.extensions_mut().insert(Some(RemoteAddr(peer.parse().unwrap())));
            request
                .extensions_mut()
                .insert(rustfs_trusted_proxies::ClientInfo::direct(client.parse().unwrap()));
            let result = v5_json(answer(edge.clone(), request).await, StatusCode::OK);
            let actions = result["allowedActions"].as_array().unwrap();
            assert_eq!(actions.contains(&json!("s3:PutBucketVersioning")), status == StatusCode::OK);
        }

        let deny = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Deny","Principal":{"AWS":["*"]},"Action":"s3:GetBucketTagging","Resource":"arn:aws:s3:::settings-test"},
            {"Effect":"Deny","Principal":{"AWS":["*"]},"Action":"s3:PutBucketTagging","Resource":"arn:aws:s3:::settings-test"},
            {"Effect":"Allow","Principal":{"AWS":["*"]},"Action":"s3:GetBucketPolicy","Resource":"arn:aws:s3:::settings-test"}
        ]});
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_POLICY_CONFIG, serde_json::to_vec(&deny).unwrap())
            .await
            .unwrap();
        // An IAM grant cannot override bucket Deny, and a bucket Allow cannot override IAM Deny.
        for key in [READER, ROOT] {
            assert_eq!(get(key, "/settings-test", "tagging=").await.0, StatusCode::FORBIDDEN);
            v5_json(get(key, SETTINGS, "sections=tags").await, StatusCode::FORBIDDEN);
        }
        v5_json(get(READER, SETTINGS, "sections=policy").await, StatusCode::FORBIDDEN);
        let via_policy = v5_json(get("list-allowed", SETTINGS, "sections=policy").await, StatusCode::OK);
        assert_eq!(via_policy["policy"], deny);
        let owner = v5_json(get(ROOT, SETTINGS, "sections=tags&sections=policy").await, StatusCode::OK);
        assert_eq!(owner["policy"], deny);
        assert_eq!(owner["sections"]["tags"], json!({"state":"PERMISSION_DENIED"}));
        assert!(owner.get("tags").is_none());
        let owner = v5_json(get(ROOT, SETTINGS, "").await, StatusCode::OK);
        assert!(
            !owner["allowedActions"]
                .as_array()
                .unwrap()
                .contains(&json!("s3:PutBucketTagging"))
        );

        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_POLICY_CONFIG, b"{bad-policy".to_vec())
            .await
            .unwrap();
        v5_json(get(READER, SETTINGS, "sections=tags").await, StatusCode::SERVICE_UNAVAILABLE);
        v5_json(get("list-allowed", SETTINGS, "sections=tags").await, StatusCode::FORBIDDEN);
        let partial = v5_json(get("quota-allowed", SETTINGS, "sections=policy&sections=quota").await, StatusCode::OK);
        assert_eq!(partial["sections"]["policy"], json!({"state":"UNAVAILABLE"}));
        assert_eq!(partial["quota"], v5_json(get("quota-allowed", QUOTA, "").await, StatusCode::OK));
        assert!(partial.get("policy").is_none());
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_settings_project_only_selected_sections_and_bind_each_revision() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-settings-values", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get =
            |path: &str, query: &str| answer(edge.clone(), signed(path, query, AUTHORITY, ROOT, ROOT_SECRET, Signed::Header));
        let empty = v5_json(get(SETTINGS, "").await, StatusCode::OK);
        assert_eq!(empty["name"], "buckets/settings-test/settings");
        assert_eq!(empty["sections"].as_object().unwrap().len(), 7);
        for section in ["policy", "encryption", "cors", "tags", "objectLock", "versioning"] {
            assert_eq!(empty["sections"][section]["state"], "NOT_CONFIGURED", "{section}");
            assert!(empty["sections"][section]["etag"].as_str().unwrap().starts_with('"'));
            assert!(empty.get(section).is_none());
        }
        assert_eq!(empty["quota"], v5_json(get(QUOTA, "").await, StatusCode::OK));
        assert_eq!(empty["sections"]["quota"]["etag"], empty["quota"]["etag"]);
        assert!(empty["sections"]["quota"].get("sampleTime").is_none());
        assert!(empty.get("bindingEtag").is_none());

        env.ecstore
            .delete_bucket(BUCKET, &DeleteBucketOptions::default())
            .await
            .unwrap();
        env.make_bucket(BUCKET, false).await;
        let recreated = v5_json(get(SETTINGS, "").await, StatusCode::OK);
        for key in empty["sections"].as_object().unwrap().keys() {
            assert_ne!(empty["sections"][key]["etag"], recreated["sections"][key]["etag"], "{key}");
        }

        let configs: [(&str, &[u8]); 6] = [
            (BUCKET_SSECONFIG, br#"<ServerSideEncryptionConfiguration><Rule><ApplyServerSideEncryptionByDefault><SSEAlgorithm>aws:kms</SSEAlgorithm><KMSMasterKeyID>settings-key-id</KMSMasterKeyID></ApplyServerSideEncryptionByDefault><BucketKeyEnabled>true</BucketKeyEnabled></Rule></ServerSideEncryptionConfiguration>"#),
            (BUCKET_CORS_CONFIG, br#"<CORSConfiguration><CORSRule><ID>console</ID><AllowedOrigin>https://example.test</AllowedOrigin><AllowedMethod>GET</AllowedMethod><MaxAgeSeconds>42</MaxAgeSeconds></CORSRule></CORSConfiguration>"#),
            (BUCKET_TAGGING_CONFIG, TAGS),
            (BUCKET_VERSIONING_CONFIG, br#"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>"#),
            (OBJECT_LOCK_CONFIG, br#"<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled><Rule><DefaultRetention><Mode>GOVERNANCE</Mode><Days>7</Days></DefaultRetention></Rule></ObjectLockConfiguration>"#),
            (rustfs_config::QUOTA_CONFIG_FILE, br#"{"quota":9007199254740993}"#),
        ];
        for (key, raw) in configs {
            env.ecstore
                .update_bucket_metadata_config(BUCKET, key, raw.to_vec())
                .await
                .unwrap();
        }
        let full = v5_json(get(SETTINGS, "").await, StatusCode::OK);
        assert_eq!(
            full["allowedActions"],
            json!([
                "s3:PutBucketPolicy",
                "s3:DeleteBucketPolicy",
                "s3:PutBucketEncryption",
                "s3:PutBucketCors",
                "s3:DeleteBucketCors",
                "s3:PutBucketTagging",
                "s3:PutBucketObjectLockConfiguration",
                "s3:PutBucketVersioning",
                "admin:SetBucketQuota",
                "admin:GetBucketOnDemandMigration"
            ])
        );
        assert_eq!(
            full["encryption"],
            json!({"rules":[{"sseAlgorithm":"aws:kms","kmsMasterKeyId":"settings-key-id","bucketKeyEnabled":true}]})
        );
        assert_eq!(
            full["cors"],
            json!({"rules":[{"id":"console","allowedMethods":["GET"],"allowedOrigins":["https://example.test"],"maxAgeSeconds":42}]})
        );
        assert_eq!(
            full["objectLock"],
            json!({"enabled":true,"defaultRetention":{"mode":"GOVERNANCE","days":7}})
        );
        assert_eq!(full["versioning"], "ENABLED");
        assert_eq!(full["quota"]["limitBytes"], "9007199254740993");
        assert_eq!(full["quota"], v5_json(get(QUOTA, "").await, StatusCode::OK));
        assert!(full["quota"].get("reservationProtocol").is_none());
        assert_eq!(full["sections"]["policy"], recreated["sections"]["policy"]);
        assert_ne!(full["sections"]["tags"]["etag"], recreated["sections"]["tags"]["etag"]);

        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_SSECONFIG, b"<bad".to_vec())
            .await
            .unwrap();
        let partial = v5_json(get(SETTINGS, "sections=encryption&sections=tags").await, StatusCode::OK);
        assert_eq!(partial["sections"]["encryption"], json!({"state":"UNAVAILABLE"}));
        assert!(partial.get("encryption").is_none());
        assert_eq!(partial["sections"]["tags"], full["sections"]["tags"]);
        assert_eq!(partial["tags"], full["tags"]);
        assert!(partial.get("quota").is_none() && partial["sections"].get("quota").is_none());
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_tag_writes_require_etags_and_keep_read_permission_separate() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use http::header::CONTENT_TYPE;
    use serde_json::Value;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-tag-writes", || async {
        const CLEAR: &str = "/rustfs/admin/v5/buckets/settings-test/settings:clear";
        const WRITER: &str = "list-allowed";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_TAGGING_CONFIG, TAGS.to_vec())
            .await
            .unwrap();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, policy, action) in [
            (READER, "settings-tags-reader", "s3:GetBucketTagging"),
            (WRITER, "settings-tags-writer", "s3:PutBucketTagging"),
        ] {
            let rules = super::admin_v5_users::policy(json!([
                {"Effect":"Allow","Action":action,"Resource":"arn:aws:s3:::settings-test"}
            ]));
            iam.set_policy(policy, rules).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, policy).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let read = || {
            answer(
                edge.clone(),
                signed(SETTINGS, "sections=tags", AUTHORITY, READER, USER_SECRET, Signed::Header),
            )
        };
        let submit = |key: &str, method: Method, path: &str, query: &str, body: Value| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            let mut request = signed_body_request(method, path, query, key, secret, Bytes::from(body.to_string()));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };
        let patch = |key, body| submit(key, Method::PATCH, SETTINGS, "updateMask=tags", body);
        let before = v5_json(read().await, StatusCode::OK);
        let update = json!({
            "name":"buckets/settings-test/settings",
            "etag":before["sections"]["tags"]["etag"],
            "tags":[{"key":"team","value":"storage"}]
        });
        v5_json(patch(READER, update.clone()).await, StatusCode::FORBIDDEN);

        let redacted = v5_json(patch(WRITER, update.clone()).await, StatusCode::OK);
        assert_eq!(redacted["sections"], json!({"tags":{"state":"PERMISSION_DENIED"}}));
        assert!(redacted.get("tags").is_none() && redacted.get("bindingEtag").is_none());
        let current = v5_json(read().await, StatusCode::OK);
        assert_eq!(current["tags"], update["tags"]);
        assert_ne!(current["sections"]["tags"]["etag"], update["etag"]);
        let stale = v5_json(patch(WRITER, update.clone()).await, StatusCode::CONFLICT);
        assert_eq!(stale["error"]["status"], "ABORTED");

        for input in [
            json!({"name":"buckets/settings-test/settings","tags":update["tags"]}),
            json!({"name":"buckets/settings-test/settings","etag":current["sections"]["tags"]["etag"],"tags":[]}),
            json!({"name":"buckets/other/settings","etag":current["sections"]["tags"]["etag"],"tags":update["tags"]}),
        ] {
            v5_json(patch(ROOT, input).await, StatusCode::BAD_REQUEST);
        }

        let clear = json!({"section":"tags","etag":current["sections"]["tags"]["etag"]});
        let cleared = v5_json(submit(ROOT, Method::POST, CLEAR, "", clear.clone()).await, StatusCode::OK);
        assert_eq!(cleared["sections"]["tags"]["state"], "NOT_CONFIGURED");
        assert_ne!(cleared["sections"]["tags"]["etag"], clear["etag"]);
        assert!(cleared.get("tags").is_none());
        assert_eq!(v5_json(read().await, StatusCode::OK), cleared);
        let committed = metadata_sys::BucketSettingsSnapshot::read(env.ecstore.clone(), BUCKET)
            .await
            .unwrap();
        let raw = rustfs_gateway_types::cors_tagging::parse_tagging(&committed.metadata().unwrap().tagging_config_xml).unwrap();
        assert_eq!(raw.tag_set.len(), 2);
        assert!(
            raw.tag_set
                .iter()
                .any(|tag| tag.key.as_deref() == Some("!rustfs-swift-metadata"))
        );
        assert!(
            raw.tag_set
                .iter()
                .any(|tag| { tag.key.as_deref() == Some("swift-meta-hidden") && tag.value.as_deref() == Some("private") })
        );

        let deny = json!({"Version":"2012-10-17","Statement":[
            {"Effect":"Deny","Principal":{"AWS":["*"]},"Action":"s3:PutBucketTagging","Resource":"arn:aws:s3:::settings-test"}
        ]});
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_POLICY_CONFIG, serde_json::to_vec(&deny).unwrap())
            .await
            .unwrap();
        let mut denied = update;
        denied["etag"] = cleared["sections"]["tags"]["etag"].clone();
        for key in [WRITER, ROOT] {
            v5_json(patch(key, denied.clone()).await, StatusCode::FORBIDDEN);
        }
        assert_eq!(v5_json(read().await, StatusCode::OK), cleared);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_cors_requires_action_specific_permissions_and_current_revision() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use http::header::CONTENT_TYPE;
    use serde_json::Value;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-cors-writes", || async {
        const CLEAR: &str = "/rustfs/admin/v5/buckets/settings-test/settings:clear";
        const WRITER: &str = "list-allowed";
        const DELETER: &str = "info-unrelated";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_TAGGING_CONFIG, TAGS.to_vec())
            .await
            .unwrap();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, policy, action) in [
            (READER, "settings-cors-reader", "s3:GetBucketCors"),
            (WRITER, "settings-cors-writer", "s3:PutBucketCors"),
            (DELETER, "settings-cors-deleter", "s3:DeleteBucketCors"),
        ] {
            let rules = super::admin_v5_users::policy(json!([
                {"Effect":"Allow","Action":action,"Resource":"arn:aws:s3:::settings-test"}
            ]));
            iam.set_policy(policy, rules).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, policy).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let read = || {
            answer(
                edge.clone(),
                signed(SETTINGS, "sections=cors", AUTHORITY, READER, USER_SECRET, Signed::Header),
            )
        };
        let submit = |key: &str, method: Method, path: &str, query: &str, body: Value| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            let mut request = signed_body_request(method, path, query, key, secret, Bytes::from(body.to_string()));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };
        let patch = |key, body| submit(key, Method::PATCH, SETTINGS, "updateMask=cors", body);
        let clear = |key, body| submit(key, Method::POST, CLEAR, "", body);
        let before = v5_json(read().await, StatusCode::OK);
        assert_eq!(before["sections"]["cors"]["state"], "NOT_CONFIGURED");
        let update = json!({
            "name":"buckets/settings-test/settings",
            "etag":before["sections"]["cors"]["etag"],
            "cors":{"rules":[{"allowedOrigins":["https://console.example"],"allowedMethods":["GET"],"maxAgeSeconds":60}]}
        });
        for key in [READER, DELETER] {
            v5_json(patch(key, update.clone()).await, StatusCode::FORBIDDEN);
        }
        let mut invalid = update.clone();
        for rules in [json!([]), json!([{"allowedOrigins":["*"],"allowedMethods":["get"]}])] {
            invalid["cors"]["rules"] = rules;
            v5_json(patch(ROOT, invalid.clone()).await, StatusCode::BAD_REQUEST);
        }
        let (first, second) = tokio::join!(patch(WRITER, update.clone()), patch(WRITER, update.clone()));
        let (committed, stale) = if first.0 == StatusCode::OK {
            (first, second)
        } else {
            (second, first)
        };
        assert_eq!(
            v5_json(committed, StatusCode::OK)["sections"],
            json!({"cors":{"state":"PERMISSION_DENIED"}})
        );
        assert_eq!(v5_json(stale, StatusCode::CONFLICT)["error"]["status"], "ABORTED");
        let current = v5_json(read().await, StatusCode::OK);
        assert_eq!(current["cors"]["rules"][0]["allowedOrigins"], json!(["https://console.example"]));
        assert_ne!(current["sections"]["cors"]["etag"], update["etag"]);
        assert!(current.get("tags").is_none() && current.get("bindingEtag").is_none());

        let legacy_xml = answer(
            edge.clone(),
            signed("/settings-test", "cors", AUTHORITY, READER, USER_SECRET, Signed::Header),
        )
        .await;
        assert_eq!(legacy_xml.0, StatusCode::OK);
        let legacy_config = rustfs_gateway_types::cors_tagging::parse_cors(&legacy_xml.2).unwrap();
        assert_eq!(legacy_config.cors_rules[0].allowed_origins, ["https://console.example"]);

        let removal = json!({"section":"cors","etag":current["sections"]["cors"]["etag"]});
        for key in [READER, WRITER] {
            v5_json(clear(key, removal.clone()).await, StatusCode::FORBIDDEN);
        }
        let mut with_binding = removal.clone();
        with_binding["bindingEtag"] = removal["etag"].clone();
        v5_json(clear(ROOT, with_binding).await, StatusCode::BAD_REQUEST);
        let redacted = v5_json(clear(DELETER, removal.clone()).await, StatusCode::OK);
        assert_eq!(redacted["sections"], json!({"cors":{"state":"PERMISSION_DENIED"}}));
        let after = v5_json(read().await, StatusCode::OK);
        assert_eq!(after["sections"]["cors"]["state"], "NOT_CONFIGURED");
        assert_ne!(after["sections"]["cors"]["etag"], removal["etag"]);
        assert!(after.get("cors").is_none());
        v5_json(clear(DELETER, removal).await, StatusCode::CONFLICT);
        let snapshot = metadata_sys::BucketSettingsSnapshot::read(env.ecstore.clone(), BUCKET)
            .await
            .unwrap();
        assert_eq!(snapshot.metadata().unwrap().tagging_config_xml, TAGS);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_encryption_writes_preserve_s3_fields_and_require_current_revision() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use http::header::CONTENT_TYPE;
    use serde_json::Value;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-encryption-writes", || async {
        const CLEAR: &str = "/rustfs/admin/v5/buckets/settings-test/settings:clear";
        const WRITER: &str = "list-allowed";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, policy, action) in [
            (READER, "settings-encryption-reader", "s3:GetBucketEncryption"),
            (WRITER, "settings-encryption-writer", "s3:PutBucketEncryption"),
        ] {
            let rules = super::admin_v5_users::policy(json!([
                {"Effect":"Allow","Action":action,"Resource":"arn:aws:s3:::settings-test"}
            ]));
            iam.set_policy(policy, rules).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, policy).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let read = || {
            answer(
                edge.clone(),
                signed(SETTINGS, "sections=encryption", AUTHORITY, READER, USER_SECRET, Signed::Header),
            )
        };
        let submit = |key: &str, method: Method, path: &str, query: &str, body: Value| {
            let mut request = signed_body_request(method, path, query, key, USER_SECRET, Bytes::from(body.to_string()));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };
        let patch = |key, body| submit(key, Method::PATCH, SETTINGS, "updateMask=encryption", body);
        let clear = |key, body| submit(key, Method::POST, CLEAR, "", body);
        let before = v5_json(read().await, StatusCode::OK);
        assert_eq!(before["sections"]["encryption"]["state"], "NOT_CONFIGURED");
        let rule = json!({"sseAlgorithm":"AES256","bucketKeyEnabled":false,"blockedEncryptionTypes":["SSE-C"]});
        let update = json!({
            "name":"buckets/settings-test/settings",
            "etag":before["sections"]["encryption"]["etag"],
            "encryption":{"rules":[rule]}
        });
        v5_json(patch(READER, update.clone()).await, StatusCode::FORBIDDEN);
        let mut invalid = update.clone();
        invalid["encryption"]["rules"][0]["kmsMasterKeyId"] = json!("unusable-key");
        v5_json(patch(WRITER, invalid).await, StatusCode::BAD_REQUEST);

        let committed = v5_json(patch(WRITER, update.clone()).await, StatusCode::OK);
        assert_eq!(committed["sections"], json!({"encryption":{"state":"PERMISSION_DENIED"}}));
        assert!(committed.get("encryption").is_none());
        assert_eq!(v5_json(patch(WRITER, update).await, StatusCode::CONFLICT)["error"]["status"], "ABORTED");
        let current = v5_json(read().await, StatusCode::OK);
        assert_eq!(current["encryption"]["rules"], json!([rule]));

        let legacy = answer(
            edge.clone(),
            signed("/settings-test", "encryption", AUTHORITY, READER, USER_SECRET, Signed::Header),
        )
        .await;
        assert_eq!(legacy.0, StatusCode::OK);
        let legacy_config = rustfs_gateway_types::persistence::parse_bucket_encryption(&legacy.2).unwrap();
        assert_eq!(
            legacy_config.encryption_behavior(),
            [(Some("AES256".into()), None, Some(false), Some(vec!["SSE-C".into()]))]
        );

        let removal = json!({"section":"encryption","etag":current["sections"]["encryption"]["etag"]});
        v5_json(clear(READER, removal.clone()).await, StatusCode::FORBIDDEN);
        let cleared = v5_json(clear(WRITER, removal.clone()).await, StatusCode::OK);
        assert_eq!(cleared["sections"], json!({"encryption":{"state":"PERMISSION_DENIED"}}));
        let after = v5_json(read().await, StatusCode::OK);
        assert_eq!(after["sections"]["encryption"]["state"], "NOT_CONFIGURED");
        assert_ne!(after["sections"]["encryption"]["etag"], removal["etag"]);
        v5_json(clear(WRITER, removal).await, StatusCode::CONFLICT);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_policy_writes_require_current_revision_and_respect_public_access_block() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use http::header::CONTENT_TYPE;
    use serde_json::Value;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-policy-writes", || async {
        const CLEAR: &str = "/rustfs/admin/v5/buckets/settings-test/settings:clear";
        const WRITER: &str = "list-allowed";
        const DELETER: &str = "info-unrelated";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.ecstore
            .update_bucket_metadata_config(
                BUCKET,
                BUCKET_PUBLIC_ACCESS_BLOCK_CONFIG,
                b"<PublicAccessBlockConfiguration><BlockPublicPolicy>true</BlockPublicPolicy></PublicAccessBlockConfiguration>"
                    .to_vec(),
            )
            .await
            .unwrap();
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, policy, action) in [
            (READER, "settings-policy-reader", "s3:GetBucketPolicy"),
            (WRITER, "settings-policy-writer", "s3:PutBucketPolicy"),
            (DELETER, "settings-policy-deleter", "s3:DeleteBucketPolicy"),
        ] {
            let rules = super::admin_v5_users::policy(json!([
                {"Effect":"Allow","Action":action,"Resource":"arn:aws:s3:::settings-test"}
            ]));
            iam.set_policy(policy, rules).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, policy).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let read = || {
            answer(
                edge.clone(),
                signed(SETTINGS, "sections=policy", AUTHORITY, READER, USER_SECRET, Signed::Header),
            )
        };
        let submit = |key: &str, method: Method, path: &str, query: &str, body: Value| {
            let mut request = signed_body_request(method, path, query, key, USER_SECRET, Bytes::from(body.to_string()));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };
        let patch = |key, body| submit(key, Method::PATCH, SETTINGS, "updateMask=policy", body);
        let clear = |key, body| submit(key, Method::POST, CLEAR, "", body);
        let before = v5_json(read().await, StatusCode::OK);
        assert_eq!(before["sections"]["policy"]["state"], "NOT_CONFIGURED");
        let mut policy = json!({
            "Version":"2012-10-17",
            "Statement":[{"Effect":"Allow","Principal":"*","Action":"s3:GetObject","Resource":"arn:aws:s3:::settings-test/*"}]
        });
        let mut update = json!({
            "name":"buckets/settings-test/settings","etag":before["sections"]["policy"]["etag"],"policy":policy
        });
        v5_json(patch(WRITER, update.clone()).await, StatusCode::FORBIDDEN);
        assert_eq!(v5_json(read().await, StatusCode::OK), before);
        policy["Statement"][0]["Principal"] = json!({"AWS":[READER]});
        update["policy"] = policy.clone();
        for key in [READER, DELETER] {
            v5_json(patch(key, update.clone()).await, StatusCode::FORBIDDEN);
        }
        let committed = v5_json(patch(WRITER, update.clone()).await, StatusCode::OK);
        assert_eq!(committed["sections"], json!({"policy":{"state":"PERMISSION_DENIED"}}));
        assert!(committed.get("policy").is_none());
        v5_json(patch(WRITER, update).await, StatusCode::CONFLICT);

        let current = v5_json(read().await, StatusCode::OK);
        assert_eq!(current["policy"], policy);
        let legacy = answer(
            edge.clone(),
            signed("/settings-test", "policy", AUTHORITY, READER, USER_SECRET, Signed::Header),
        )
        .await;
        assert_eq!(legacy.0, StatusCode::OK);
        assert_eq!(serde_json::from_slice::<Value>(&legacy.2).unwrap(), policy);

        let removal = json!({"section":"policy","etag":current["sections"]["policy"]["etag"]});
        for key in [READER, WRITER] {
            v5_json(clear(key, removal.clone()).await, StatusCode::FORBIDDEN);
        }
        let cleared = v5_json(clear(DELETER, removal.clone()).await, StatusCode::OK);
        assert_eq!(cleared["sections"], json!({"policy":{"state":"PERMISSION_DENIED"}}));
        v5_json(clear(DELETER, removal.clone()).await, StatusCode::CONFLICT);
        let after = v5_json(read().await, StatusCode::OK);
        assert_eq!(after["sections"]["policy"]["state"], "NOT_CONFIGURED");
        assert_ne!(after["sections"]["policy"]["etag"], removal["etag"]);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_object_lock_retention_is_conditional_and_keeps_object_lock_enabled() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use http::header::CONTENT_TYPE;
    use serde_json::Value;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-object-lock-retention", || async {
        const CLEAR: &str = "/rustfs/admin/v5/buckets/settings-test/settings:clear";
        const WRITER: &str = "list-allowed";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, label, action) in [
            (READER, "settings-lock-reader", "s3:GetBucketObjectLockConfiguration"),
            (WRITER, "settings-lock-writer", "s3:PutBucketObjectLockConfiguration"),
        ] {
            let rules = super::admin_v5_users::policy(json!([
                {"Effect":"Allow","Action":action,"Resource":"arn:aws:s3:::settings-test"}
            ]));
            iam.set_policy(label, rules).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, label).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let read = || {
            answer(
                edge.clone(),
                signed(SETTINGS, "sections=objectLock", AUTHORITY, READER, USER_SECRET, Signed::Header),
            )
        };
        let submit = |key: &str, method: Method, path: &str, query: &str, body: Value| {
            let mut request = signed_body_request(method, path, query, key, USER_SECRET, Bytes::from(body.to_string()));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };
        let patch = |key, body| submit(key, Method::PATCH, SETTINGS, "updateMask=objectLock", body);
        let unlocked = v5_json(read().await, StatusCode::OK);
        let mut update = json!({
            "name":"buckets/settings-test/settings", "etag":unlocked["sections"]["objectLock"]["etag"],
            "objectLock":{"enabled":true,"defaultRetention":{"mode":"GOVERNANCE","days":7}}
        });
        assert_eq!(unlocked["sections"]["objectLock"]["state"], "NOT_CONFIGURED");
        let rejected = v5_json(patch(WRITER, update.clone()).await, StatusCode::CONFLICT);
        assert_eq!(rejected["error"]["status"], "FAILED_PRECONDITION");
        assert_eq!(rejected["error"]["details"][0]["reason"], "OBJECT_LOCK_PRECONDITION");
        assert_eq!(v5_json(read().await, StatusCode::OK), unlocked);

        for (file, document) in [
            (
                BUCKET_VERSIONING_CONFIG,
                "<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>",
            ),
            (
                OBJECT_LOCK_CONFIG,
                "<ObjectLockConfiguration><ObjectLockEnabled>Enabled</ObjectLockEnabled></ObjectLockConfiguration>",
            ),
        ] {
            env.ecstore
                .update_bucket_metadata_config(BUCKET, file, document.as_bytes().to_vec())
                .await
                .unwrap();
        }
        let locked = v5_json(read().await, StatusCode::OK);
        update["etag"] = locked["sections"]["objectLock"]["etag"].clone();
        let mut disable = update.clone();
        disable["objectLock"]["enabled"] = json!(false);
        v5_json(patch(WRITER, disable).await, StatusCode::BAD_REQUEST);
        let mut ambiguous = update.clone();
        ambiguous["objectLock"]["defaultRetention"]["years"] = json!(1);
        v5_json(patch(WRITER, ambiguous).await, StatusCode::BAD_REQUEST);
        v5_json(patch(READER, update.clone()).await, StatusCode::FORBIDDEN);
        let receipt = v5_json(patch(WRITER, update.clone()).await, StatusCode::OK);
        assert_eq!(receipt["sections"], json!({"objectLock":{"state":"PERMISSION_DENIED"}}));
        assert!(receipt.get("objectLock").is_none());
        v5_json(patch(WRITER, update.clone()).await, StatusCode::CONFLICT);

        let current = v5_json(read().await, StatusCode::OK);
        assert_eq!(current["objectLock"], update["objectLock"]);
        let legacy = answer(
            edge.clone(),
            signed("/settings-test", "object-lock=", AUTHORITY, READER, USER_SECRET, Signed::Header),
        )
        .await;
        assert_eq!(legacy.0, StatusCode::OK);
        assert!(std::str::from_utf8(&legacy.2).unwrap().contains("<Days>7</Days>"));
        let etag = current["sections"]["objectLock"]["etag"].clone();
        let clear = json!({"section":"objectLock", "etag":etag});
        v5_json(submit(WRITER, Method::POST, CLEAR, "", clear).await, StatusCode::BAD_REQUEST);
        assert_eq!(v5_json(read().await, StatusCode::OK), current);

        update["etag"] = etag;
        update["objectLock"] = json!({"enabled":true});
        v5_json(patch(WRITER, update).await, StatusCode::OK);
        assert_eq!(v5_json(read().await, StatusCode::OK)["objectLock"], json!({"enabled":true}));
        let versioning = answer(
            edge.clone(),
            signed(SETTINGS, "sections=versioning", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header),
        )
        .await;
        assert_eq!(v5_json(versioning, StatusCode::OK)["versioning"], "ENABLED");
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_versioning_writes_require_the_current_settings_revision() {
    use crate::app::storage_api::bucket_usecase::bucket::metadata::{BUCKET_REPLICATION_CONFIG, BUCKET_VERSIONING_CONFIG};
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use http::header::CONTENT_TYPE;
    use serde_json::Value;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-versioning-write", || async {
        const WRITER: &str = "list-allowed";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, label, action) in [
            (READER, "settings-versioning-reader", "s3:GetBucketVersioning"),
            (WRITER, "settings-versioning-writer", "s3:PutBucketVersioning"),
        ] {
            let rules = super::admin_v5_users::policy(json!([
                {"Effect":"Allow","Action":action,"Resource":"arn:aws:s3:::settings-test"}
            ]));
            iam.set_policy(label, rules).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, label).await.unwrap();
        }

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let read = || {
            answer(
                edge.clone(),
                signed(SETTINGS, "sections=versioning", AUTHORITY, READER, USER_SECRET, Signed::Header),
            )
        };
        let patch = |key: &str, body: Value| {
            let mut request = signed_body_request(
                Method::PATCH,
                SETTINGS,
                "updateMask=versioning",
                key,
                USER_SECRET,
                Bytes::from(body.to_string()),
            );
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };

        let virgin = v5_json(read().await, StatusCode::OK);
        env.ecstore
            .update_bucket_metadata_config(
                BUCKET,
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><MfaDelete>Disabled</MfaDelete><FutureExtension/></VersioningConfiguration>".to_vec(),
            )
            .await
            .unwrap();
        let initial = v5_json(read().await, StatusCode::OK);
        assert_eq!(initial["sections"]["versioning"]["state"], "NOT_CONFIGURED");
        assert_ne!(initial["sections"]["versioning"]["etag"], virgin["sections"]["versioning"]["etag"]);
        let mut update = json!({
            "name":"buckets/settings-test/settings",
            "etag":initial["sections"]["versioning"]["etag"],
            "versioning":"ENABLED"
        });
        v5_json(patch(READER, update.clone()).await, StatusCode::FORBIDDEN);
        let saved = v5_json(patch(WRITER, update.clone()).await, StatusCode::OK);
        assert_eq!(saved["sections"], json!({"versioning":{"state":"PERMISSION_DENIED"}}));
        assert!(saved.get("versioning").is_none());
        v5_json(patch(WRITER, update.clone()).await, StatusCode::CONFLICT);

        let current = v5_json(read().await, StatusCode::OK);
        assert_eq!(current["versioning"], "ENABLED");
        let s3 = answer(
            edge.clone(),
            signed("/settings-test", "versioning=", AUTHORITY, READER, USER_SECRET, Signed::Header),
        )
        .await;
        assert_eq!(s3.0, StatusCode::OK);
        assert!(std::str::from_utf8(&s3.2).unwrap().contains("<Status>Enabled</Status>"));
        let committed = metadata_sys::BucketSettingsSnapshot::read(env.ecstore.clone(), BUCKET)
            .await
            .unwrap();
        let xml = std::str::from_utf8(&committed.metadata().unwrap().versioning_config_xml).unwrap();
        assert!(xml.contains("<MfaDelete>Disabled</MfaDelete>"));
        assert!(xml.contains("<FutureExtension/>"));

        let replication = b"<ReplicationConfiguration><Role>arn:aws:iam::123456789012:role/replication</Role><Rule><ID>primary</ID><Status>Enabled</Status><Prefix></Prefix><Destination><Bucket>arn:aws:s3:::target</Bucket></Destination></Rule></ReplicationConfiguration>";
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_REPLICATION_CONFIG, replication.to_vec())
            .await
            .unwrap();
        update["etag"] = current["sections"]["versioning"]["etag"].clone();
        update["versioning"] = json!("SUSPENDED");
        let rejected = v5_json(patch(WRITER, update).await, StatusCode::CONFLICT);
        assert_eq!(rejected["error"]["status"], "FAILED_PRECONDITION");
        assert_eq!(rejected["error"]["details"][0]["reason"], "VERSIONING_PRECONDITION");
        assert_eq!(v5_json(read().await, StatusCode::OK), current);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_notification_rules_require_read_and_write_before_comparing_etags() {
    use crate::server::gateway_handlers::test_support::signed_body_request;
    use http::header::CONTENT_TYPE;
    use serde_json::Value;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-notification-rules-auth", || async {
        const SAVE: &str = "/rustfs/admin/v5/buckets/settings-test/notifications:saveRule";
        const REMOVE: &str = "/rustfs/admin/v5/buckets/settings-test/notifications:removeRule";
        const WRITER: &str = "storage-allowed";
        const EDITOR: &str = "info-unrelated";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let read = json!({"Effect":"Allow", "Action":"s3:GetBucketNotification", "Resource":"arn:aws:s3:::settings-test"});
        let write = json!({"Effect":"Allow", "Action":"s3:PutBucketNotification", "Resource":"arn:aws:s3:::settings-test"});
        for (key, statements) in [
            (READER, json!([read])),
            (WRITER, json!([write])),
            (EDITOR, json!([read, write])),
        ] {
            iam.set_policy(key, super::admin_v5_users::policy(statements)).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let post = |key: &str, path: &str, body: &Value| {
            let mut request = signed_body_request(Method::POST, path, "", key, USER_SECRET, Bytes::from(body.to_string()));
            request
                .headers_mut()
                .insert(CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };
        let stale = format!("\"{}\"", "0".repeat(64));
        let save = json!({"intent":"CREATE", "etag":stale, "ruleId":"new", "rule":{
            "kind":"QUEUE", "target":"arn:rustfs:sqs::out:webhook", "events":["s3:ObjectCreated:Put"]
        }});
        let remove = json!({"etag":stale, "ruleId":"previous"});
        for (path, body) in [(SAVE, save), (REMOVE, remove)] {
            for key in [READER, WRITER, "info-allowed"] {
                v5_json(post(key, path, &body).await, StatusCode::FORBIDDEN);
            }
            let conflict = v5_json(post(EDITOR, path, &body).await, StatusCode::CONFLICT);
            assert_eq!(conflict["error"]["details"][0]["reason"], "ETAG_MISMATCH");
        }
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_bucket_lifecycle_keeps_rule_versioning_and_tier_grants_independent() {
    use crate::admin::storage_api::bucket::metadata::{BUCKET_LIFECYCLE_CONFIG, BUCKET_VERSIONING_CONFIG};
    use crate::admin::storage_api::runtime_sources::TierConfigMgr;
    use crate::admin::storage_api::tier::{TierConfig, TierType};

    crate::app::gating_test_env::run_large_stack_test("admin-v5-bucket-lifecycle", || async {
        const PATH: &str = "/rustfs/admin/v5/buckets/settings-test/lifecycle";
        const TIERS: &str = "/rustfs/admin/v5/tiers";
        const VERSIONS: &str = "storage-allowed";
        const TIER_READER: &str = "info-unrelated";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;

        let iam = slot.installed_app_context().unwrap().iam().handle();
        let rule = json!({"Effect":"Allow", "Action":"s3:GetBucketLifecycle", "Resource":"arn:aws:s3:::settings-test"});
        let version = json!({"Effect":"Allow", "Action":"s3:GetBucketVersioning", "Resource":"arn:aws:s3:::settings-test"});
        let tiers = json!({"Effect":"Allow", "Action":"admin:ListTier"});
        for (key, statements) in [
            (READER, json!([rule])),
            (VERSIONS, json!([version])),
            (TIER_READER, json!([rule, tiers])),
        ] {
            iam.set_policy(key, super::admin_v5_users::policy(statements)).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, AUTHORITY, key, secret, Signed::Header))
        };

        v5_json(get("info-allowed", PATH, "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, TIERS, "view=BASIC").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, TIERS, "view=WITH_STATS").await, StatusCode::FORBIDDEN);
        v5_json(get(TIER_READER, TIERS, "view=UNKNOWN").await, StatusCode::BAD_REQUEST);
        // A write uses the credentials resolved by the admin authorizer.
        // Only an authorized caller may reach the missing tierId check.
        for (key, expected) in [(TIER_READER, StatusCode::FORBIDDEN), (ROOT, StatusCode::BAD_REQUEST)] {
            let request = super::admin_v5::signed_json(TIERS, key, b"{}");
            v5_json(answer(edge.clone(), request).await, expected);
        }
        let stats = v5_json(get(TIER_READER, TIERS, "view=WITH_STATS").await, StatusCode::OK);
        assert_eq!(stats["tiers"], json!([]));
        assert!(matches!(stats["statsStatus"]["status"].as_str(), Some("not-accounted" | "unavailable")));
        let empty = v5_json(get(READER, PATH, "").await, StatusCode::OK);
        assert_eq!(empty["sections"]["standard"]["state"], "NOT_CONFIGURED");
        assert_eq!(empty["sections"]["hourly"]["state"], "NOT_CONFIGURED");
        assert_eq!(empty["hourly"]["rules"], json!([]));
        assert_eq!(
            empty["sections"]["hourly"]["etag"],
            format!("\"{}\"", empty["hourly"]["revision"].as_str().unwrap())
        );

        let standard = br#"<LifecycleConfiguration><Rule><ID>expire</ID><Status>Enabled</Status>
          <Filter><And><Prefix>logs/</Prefix><Tag><Key>owner</Key><Value>team</Value></Tag>
          <ObjectSizeGreaterThan>9007199254740993</ObjectSizeGreaterThan></And></Filter>
          <Expiration><Days>30</Days></Expiration>
          <NoncurrentVersionExpiration><NoncurrentDays>7</NoncurrentDays><NewerNoncurrentVersions>2</NewerNoncurrentVersions></NoncurrentVersionExpiration>
          <AbortIncompleteMultipartUpload><DaysAfterInitiation>2</DaysAfterInitiation></AbortIncompleteMultipartUpload>
        </Rule></LifecycleConfiguration>"#;
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_LIFECYCLE_CONFIG, standard.to_vec())
            .await
            .unwrap();
        env.ecstore
            .update_bucket_metadata_config(
                BUCKET,
                BUCKET_VERSIONING_CONFIG,
                b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec(),
            )
            .await
            .unwrap();

        let rules = v5_json(get(READER, PATH, "").await, StatusCode::OK);
        assert_ne!(rules["sections"]["standard"]["etag"], empty["sections"]["standard"]["etag"]);
        assert_eq!(
            rules["standardRules"],
            json!([{
                "id":"expire", "status":"Enabled", "filter":{"and":{
                    "prefix":"logs/", "tags":[{"key":"owner","value":"team"}], "objectSizeGreaterThan":"9007199254740993"
                }},
                "expiration":{"days":30}, "noncurrentVersionExpiration":{"noncurrentDays":7,"newerNoncurrentVersions":2},
                "abortIncompleteMultipartUpload":{"daysAfterInitiation":2}
            }])
        );
        assert_eq!(rules["sections"]["versioning"]["state"], "PERMISSION_DENIED");
        assert_eq!(rules["sections"]["tiers"]["state"], "PERMISSION_DENIED");
        assert!(rules.get("versioning").is_none() && rules.get("tierChoices").is_none());

        let versions = v5_json(get(VERSIONS, PATH, "").await, StatusCode::OK);
        assert_eq!(versions["sections"]["standard"]["state"], "PERMISSION_DENIED");
        assert_eq!(versions["sections"]["hourly"]["state"], "PERMISSION_DENIED");
        assert!(versions.get("standardRules").is_none() && versions.get("hourly").is_none());
        assert_eq!(versions["versioning"], "ENABLED");

        let manager = TierConfigMgr::new();
        {
            let mut tiers = manager.write().await;
            for index in 0..51 {
                let name = format!("COLD{index:02}");
                tiers.tiers.insert(
                    name.clone(),
                    TierConfig {
                        name,
                        tier_type: TierType::S3,
                        s3: Some(Default::default()),
                        ..Default::default()
                    },
                );
            }
            tiers.save_tiering_config(env.ecstore.clone()).await.unwrap();
        }
        let basic = v5_json(get(TIER_READER, TIERS, "view=BASIC").await, StatusCode::OK);
        assert!(basic.get("statsStatus").is_none());
        let with_tiers = v5_json(get(TIER_READER, PATH, "").await, StatusCode::OK);
        assert_eq!(with_tiers["sections"]["tiers"]["state"], "AVAILABLE");
        assert_eq!(basic["tiers"], with_tiers["tierChoices"]);
        assert_eq!(with_tiers["referencedTiers"], json!([]));
        assert_eq!(basic["tiers"].as_array().unwrap().len(), 50);
        assert!(basic["tiers"][0]["etag"].is_string());
        let token = with_tiers["nextTierPageToken"].as_str().unwrap();
        let next = format!("view=BASIC&pageToken={token}");
        let last = v5_json(get(TIER_READER, TIERS, &next).await, StatusCode::OK);
        assert_eq!(last["tiers"].as_array().unwrap().len(), 1);
        assert_eq!(last["tiers"][0]["name"], "COLD50");
        assert!(last.get("nextPageToken").is_none());
        assert_eq!(get(ROOT, TIERS, &next).await.0, StatusCode::BAD_REQUEST);
        manager.write().await.tiers.remove("COLD50");
        manager.read().await.save_tiering_config(env.ecstore.clone()).await.unwrap();
        assert_eq!(get(TIER_READER, TIERS, &next).await.0, StatusCode::BAD_REQUEST);

        config.admin_v5_disabled_methods = vec!["ListTiers".into()];
        let reduced = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let reduced = v5_json(
            answer(reduced, signed(PATH, "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header)).await,
            StatusCode::OK,
        );
        assert_eq!(reduced["sections"]["tiers"], json!({"state":"UNSUPPORTED"}));
        assert!(reduced.get("tierChoices").is_none());
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_tier_deletion_check_requires_list_tier_and_supports_rollback() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-tier-deletion-check", || async {
        const PATH: &str = "/rustfs/admin/v5/tiers/MISSING/deletionCheck";
        const LEGACY: &str = "/rustfs/admin/v3/tier/MISSING/deletion-check";
        const WRITER: &str = "list-allowed";
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        for (key, action) in [(READER, "admin:ListTier"), (WRITER, "admin:SetTier")] {
            let policy = super::admin_v5_users::policy(json!([{"Effect":"Allow","Action":action}]));
            iam.set_policy(key, policy).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
        }

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let request = |key, path, query| signed(path, query, AUTHORITY, key, USER_SECRET, Signed::Header);
        v5_json(answer(edge.clone(), request(WRITER, PATH, "")).await, StatusCode::FORBIDDEN);
        v5_json(answer(edge.clone(), request(READER, PATH, "tier=OTHER")).await, StatusCode::BAD_REQUEST);
        v5_json(answer(edge.clone(), request(READER, PATH, "")).await, StatusCode::NOT_FOUND);

        config.admin_v5_disabled_methods = vec!["GetTierDeletionCheck".into()];
        let reduced = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let removed = answer(reduced.clone(), request(READER, PATH, "")).await;
        assert_eq!(removed.0, StatusCode::NOT_FOUND);
        let (status, _, body) = answer(reduced, request(READER, LEGACY, "")).await;
        assert_eq!(status, StatusCode::NOT_FOUND);
        assert!(std::str::from_utf8(&body).unwrap().contains("TierNotFound"));
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_replication_sections_are_independent_and_target_cursor_stays_bucket_scoped() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-bucket-replication", || async {
        use crate::admin::storage_api::bucket::metadata::{BUCKET_REPLICATION_CONFIG, BUCKET_TARGETS_FILE};
        use crate::admin::storage_api::bucket::target::{BucketTarget, BucketTargetType, BucketTargets};

        const PATH: &str = "/rustfs/admin/v5/buckets/settings-test/replication";
        const TARGETS: &str = "/rustfs/admin/v5/buckets/settings-test/replicationTargets";
        const OTHER: &str = "/rustfs/admin/v5/buckets/settings-other/replicationTargets";
        const CROSS: &str = "/rustfs/admin/v5/buckets/-/replicationTargets";
        const CROSS_READER: &str = "info-allowed";
        const LIST_ONLY: &str = "info-unrelated";
        const ALL: &str = "storage-allowed";
        let (env, slot, _legacy) = admin_fixture().await;
        metadata_sys::init_bucket_metadata_sys(env.ecstore.clone(), Vec::new()).await;
        env.make_bucket(BUCKET, false).await;
        env.make_bucket("settings-other", false).await;
        env.make_bucket("settings-hidden", false).await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let read_rule = json!({
            "Effect":"Allow", "Action":"s3:GetReplicationConfiguration", "Resource":"arn:aws:s3:::settings-test"
        });
        let read_targets = json!({
            "Effect":"Allow", "Action":"admin:GetBucketTarget", "Resource":"arn:aws:s3:::settings-test"
        });
        for (key, statements) in [
            (READER, json!([read_rule])),
            (LIST_ONLY, json!([read_targets])),
            (ALL, json!([read_rule, read_targets])),
            (
                CROSS_READER,
                json!([
                    {"Effect":"Allow","Action":"admin:GetBucketTarget","Resource":"*"},
                    {"Effect":"Deny","Action":"admin:GetBucketTarget","Resource":"arn:aws:s3:::settings-hidden"}
                ]),
            ),
        ] {
            iam.set_policy(key, super::admin_v5_users::policy(statements)).await.unwrap();
            iam.policy_db_set(key, UserType::Reg, false, key).await.unwrap();
        }

        let config_xml = br#"<ReplicationConfiguration><Role>arn:rustfs:replication::50:destination</Role>
          <Rule><ID>legacy</ID><Status>Enabled</Status><Prefix>logs/</Prefix>
          <Destination><Bucket>arn:aws:s3:::destination</Bucket></Destination></Rule></ReplicationConfiguration>"#;
        let targets = BucketTargets {
            targets: (0..51)
                .map(|i| BucketTarget {
                    source_bucket: BUCKET.to_owned(),
                    endpoint: "remote.example:9000".to_owned(),
                    target_bucket: "destination".to_owned(),
                    arn: format!("arn:rustfs:replication::{i:02}:destination"),
                    target_type: BucketTargetType::ReplicationService,
                    ..Default::default()
                })
                .collect(),
        };
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_REPLICATION_CONFIG, config_xml.to_vec())
            .await
            .unwrap();
        env.ecstore
            .update_bucket_metadata_config(BUCKET, BUCKET_TARGETS_FILE, serde_json::to_vec(&targets).unwrap())
            .await
            .unwrap();
        for bucket in ["settings-other", "settings-hidden"] {
            let shared = BucketTargets {
                targets: [0, 50]
                    .into_iter()
                    .map(|index| BucketTarget {
                        source_bucket: bucket.to_owned(),
                        ..targets.targets[index].clone()
                    })
                    .collect(),
            };
            env.ecstore
                .update_bucket_metadata_config(bucket, BUCKET_TARGETS_FILE, serde_json::to_vec(&shared).unwrap())
                .await
                .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let get = |key: &str, path: &str, query: &str| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, AUTHORITY, key, secret, Signed::Header))
        };

        v5_json(get("list-allowed", PATH, "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, TARGETS, "").await, StatusCode::FORBIDDEN);
        v5_json(get(LIST_ONLY, OTHER, "").await, StatusCode::FORBIDDEN);
        let rules = v5_json(get(READER, PATH, "").await, StatusCode::OK);
        assert_eq!(rules["rules"]["state"], "AVAILABLE");
        assert_eq!(rules["targets"]["state"], "PERMISSION_DENIED");
        assert_eq!(rules["capabilities"]["state"], "PERMISSION_DENIED");
        assert_eq!(rules["ruleEntries"][0]["targetArn"], targets.targets[50].arn);
        assert!(rules.get("targetChoices").is_none());

        let target_view = v5_json(get(LIST_ONLY, PATH, "").await, StatusCode::OK);
        assert_eq!(target_view["rules"]["state"], "PERMISSION_DENIED");
        assert_eq!(target_view["targetChoices"].as_array().unwrap().len(), 50);
        assert!(target_view.get("ruleEntries").is_none());
        assert!(target_view["targetChoices"][0].get("referenceCount").is_none());

        let full = v5_json(get(ROOT, PATH, "").await, StatusCode::OK);
        assert_eq!(full["capabilities"]["state"], "AVAILABLE");
        assert_eq!(full["referencedTargets"][0]["arn"], targets.targets[50].arn);
        assert_eq!(full["referencedTargets"][0]["referenceCount"], 1);
        let query = format!("pageToken={}&pageSize=1", full["nextTargetPageToken"].as_str().unwrap());
        let continuation = v5_json(get(ROOT, TARGETS, &query).await, StatusCode::OK);
        assert_eq!(continuation["replicationTargets"][0]["arn"], targets.targets[50].arn);
        assert!(continuation.get("nextPageToken").is_none());
        v5_json(get(ALL, TARGETS, &query).await, StatusCode::BAD_REQUEST);
        v5_json(get(ROOT, OTHER, &query).await, StatusCode::BAD_REQUEST);
        let wrong_scope = v5_json(get(ROOT, CROSS, &query).await, StatusCode::BAD_REQUEST);
        assert_eq!(wrong_scope["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        v5_json(get(LIST_ONLY, CROSS, "").await, StatusCode::FORBIDDEN);

        // The denied bucket sorts first. It must not consume a page or shadow an identical ARN.
        fn names(page: &serde_json::Value) -> Vec<&str> {
            page["replicationTargets"]
                .as_array()
                .unwrap()
                .iter()
                .map(|row| row["name"].as_str().unwrap())
                .collect()
        }
        let other_zero = "buckets/settings-other/replicationTargets/arn:rustfs:replication::00:destination";
        let other_last = "buckets/settings-other/replicationTargets/arn:rustfs:replication::50:destination";
        let test_zero = "buckets/settings-test/replicationTargets/arn:rustfs:replication::00:destination";
        let first = v5_json(get(CROSS_READER, CROSS, "pageSize=2").await, StatusCode::OK);
        assert_eq!(names(&first), [other_zero, other_last]);
        let next = format!("pageToken={}&pageSize=1", first["nextPageToken"].as_str().unwrap());
        let second = v5_json(get(CROSS_READER, CROSS, &next).await, StatusCode::OK);
        assert_eq!(names(&second), [test_zero]);
        let within = format!("pageToken={}&pageSize=50", second["nextPageToken"].as_str().unwrap());
        let tail = v5_json(get(CROSS_READER, CROSS, &within).await, StatusCode::OK);
        assert_eq!(names(&tail).len(), 50);
        assert_eq!(tail["replicationTargets"][0]["arn"], targets.targets[1].arn);
        assert_eq!(tail["replicationTargets"][49]["arn"], targets.targets[50].arn);
        assert!(tail.get("nextPageToken").is_none());
        for path in [OTHER, TARGETS] {
            let wrong_scope = v5_json(get(CROSS_READER, path, &next).await, StatusCode::BAD_REQUEST);
            assert_eq!(wrong_scope["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        }

        let exact = "filter=name%20%3D%20%22buckets%2Fsettings-other%2FreplicationTargets%2Farn%3Arustfs%3Areplication%3A%3A00%3Adestination%22";
        let filtered = v5_json(get(CROSS_READER, CROSS, exact).await, StatusCode::OK);
        assert_eq!(names(&filtered), [other_zero]);
        let denied = v5_json(
            get(CROSS_READER, CROSS, &exact.replace("settings-other", "settings-hidden")).await,
            StatusCode::OK,
        );
        assert!(names(&denied).is_empty());
        let contains = "filter=name%20%3A%20%22replication%3A%3A00%3Adestination%22";
        let filtered = v5_json(get(CROSS_READER, CROSS, contains).await, StatusCode::OK);
        assert_eq!(names(&filtered), [other_zero, test_zero]);
        assert!(filtered.get("nextPageToken").is_none());

        let revoked = super::admin_v5_users::policy(json!([
            {"Effect":"Allow","Action":"admin:GetBucketTarget","Resource":"*"},
            {"Effect":"Deny","Action":"admin:GetBucketTarget","Resource":["arn:aws:s3:::settings-hidden","arn:aws:s3:::settings-test"]}
        ]));
        iam.set_policy(CROSS_READER, revoked).await.unwrap();
        let stale = v5_json(get(CROSS_READER, CROSS, &next).await, StatusCode::BAD_REQUEST);
        assert_eq!(stale["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        let remaining = v5_json(get(CROSS_READER, CROSS, "").await, StatusCode::OK);
        assert_eq!(names(&remaining), [other_zero, other_last]);
        assert!(remaining.get("nextPageToken").is_none());

        iam.set_policy(CROSS_READER, super::admin_v5_users::policy(json!([read_targets])))
            .await
            .unwrap();
        v5_json(get(CROSS_READER, CROSS, &next).await, StatusCode::FORBIDDEN);
        v5_json(get(CROSS_READER, TARGETS, "pageSize=1").await, StatusCode::OK);

        config.admin_v5_disabled_methods = vec!["ListReplicationTargets".into()];
        let reduced = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let rollback = v5_json(
            answer(reduced.clone(), signed(PATH, "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header)).await,
            StatusCode::OK,
        );
        assert_eq!(rollback["targets"]["state"], "UNSUPPORTED");
        assert!(rollback.get("nextTargetPageToken").is_none());
        let write_only = answer(reduced, signed(TARGETS, "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header)).await;
        assert_eq!(write_only.1[http::header::ALLOW], "POST");
        let denied = v5_json(write_only, StatusCode::METHOD_NOT_ALLOWED);
        assert_eq!(denied["error"]["details"][0]["reason"], "METHOD_NOT_ALLOWED");

        config.admin_v5_disabled_methods.push("CreateReplicationTarget".into());
        let disabled = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        for path in [TARGETS, CROSS] {
            v5_json(
                answer(disabled.clone(), signed(path, "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header)).await,
                StatusCode::NOT_FOUND,
            );
        }
    });
}
