// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{signed_json, v5_json};
use super::*;
use serde_json::{Value, json};

#[test]
#[serial_test::serial]
fn admin_v5_plugin_delegation_receipts_follow_the_authenticated_owner() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-plugin-delegation", || async {
        const OWNER: &str = "info-no-policy";
        const PATH: &str = "/rustfs/admin/v5/pluginDelegations";
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let policy = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[
            "admin:CreatePluginDelegation","admin:GetPluginDelegation","admin:RevokePluginDelegation"
        ]}]});
        iam.set_policy(OWNER, Policy::parse_config(&serde_json::to_vec(&policy).unwrap()).unwrap())
            .await
            .unwrap();
        iam.policy_db_set(OWNER, UserType::Reg, false, OWNER).await.unwrap();
        let config = config::Config::new("127.0.0.1:9001", Vec::new());
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let query = format!("requestId={}", uuid::Uuid::new_v4());
        let create = |body: &Value| {
            let mut request = crate::server::gateway_handlers::test_support::signed_body_request(
                Method::POST,
                PATH,
                &query,
                OWNER,
                USER_SECRET,
                Bytes::from(body.to_string()),
            );
            request
                .headers_mut()
                .insert(http::header::CONTENT_TYPE, "application/json".parse().unwrap());
            answer(edge.clone(), request)
        };
        let expires = time::OffsetDateTime::now_utc().replace_nanosecond(0).unwrap() + time::Duration::minutes(10);
        let body = json!({"restrictions":{
            "deployment":"runner-test", "bucket":"input-test", "inputPrefix":"input/",
            "outputPrefix":"output/", "expireTime":expires.format(&time::format_description::well_known::Rfc3339).unwrap()
        }});
        let record = v5_json(create(&body).await, StatusCode::OK);
        assert_eq!(record["owner"], "users/info-no-policy");
        assert_eq!(v5_json(create(&body).await, StatusCode::OK), record);
        let mut changed = body.clone();
        changed["restrictions"]["outputPrefix"] = json!("different/");
        v5_json(create(&changed).await, StatusCode::CONFLICT);

        let path = format!("/rustfs/admin/v5/{}", record["name"].as_str().unwrap());
        let revoke = |revision: &Value, request_id: uuid::Uuid| {
            let body = json!({"revision":revision, "requestId":request_id});
            answer(edge.clone(), signed_json(&format!("{path}:revoke"), OWNER, body.to_string().as_bytes()))
        };
        let id = uuid::Uuid::new_v4();
        v5_json(revoke(&json!("stale"), id).await, StatusCode::CONFLICT);
        for _ in 0..2 {
            assert_eq!(v5_json(revoke(&record["revision"], id).await, StatusCode::OK), json!({}));
        }
        v5_json(create(&body).await, StatusCode::FORBIDDEN);
        let read = signed(&path, "", "localhost:9001", OWNER, USER_SECRET, Signed::Header);
        v5_json(answer(edge, read).await, StatusCode::FORBIDDEN);
    });
}
