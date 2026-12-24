// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::v5_json;
use super::admin_v5_users::{policy, request};
use super::*;
use rustfs_iam::sys::{NewServiceAccountOpts, with_scoped_root_credentials};
use serde_json::json;

const OWNER: &str = "info-no-policy";
const READER: &str = "info-unrelated";
const OTHER: &str = "info-allowed";
const OWN_USER: &str = "/rustfs/admin/v5/accessKeys/info-no-policy";
const MANAGED: &str = "/rustfs/admin/v5/accessKeys/lookup-service-key";
const MISSING: &str = "/rustfs/admin/v5/accessKeys/not-present";

#[test]
#[serial_test::serial]
fn admin_v5_access_key_read_preserves_owner_and_delegated_visibility() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-access-key", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        let allow = json!({"Effect":"Allow","Action":"admin:ListServiceAccounts"});
        let deny = json!({"Effect":"Deny","Action":"admin:ListServiceAccounts"});
        iam.set_policy(READER, policy(json!([allow.clone()]))).await.unwrap();
        let embedded_policy = policy(json!([{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::private/*"}]));
        let (service, _) = with_scoped_root_credentials(
            app.action_credentials().get(),
            iam.new_service_account(
                OWNER,
                None,
                NewServiceAccountOpts {
                    access_key: "lookup-service-key".into(),
                    secret_key: "fixture-service-secret".into(),
                    session_policy: Some(embedded_policy),
                    ..Default::default()
                },
            ),
        )
        .await
        .unwrap();

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |caller: &str, path: &str, query: &str| answer(edge.clone(), request(caller, path, query));
        assert_eq!(
            v5_json(get(OWNER, OWN_USER, "").await, StatusCode::OK),
            json!({"name":"accessKeys/info-no-policy","parent":OWNER,"provider":"builtin","kind":"USER"})
        );
        let expected =
            json!({"name":"accessKeys/lookup-service-key","parent":OWNER,"provider":"builtin","kind":"SERVICE_ACCOUNT"});
        for caller in [OWNER, READER, ROOT] {
            assert_eq!(v5_json(get(caller, MANAGED, "").await, StatusCode::OK), expected);
        }
        v5_json(get(OTHER, MANAGED, "").await, StatusCode::FORBIDDEN);
        v5_json(get(OTHER, MISSING, "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, MISSING, "").await, StatusCode::NOT_FOUND);
        let root_path = format!("/rustfs/admin/v5/accessKeys/{ROOT}");
        v5_json(get(READER, &root_path, "").await, StatusCode::NOT_FOUND);
        v5_json(get(READER, MANAGED, "view=BASIC").await, StatusCode::BAD_REQUEST);
        let delegated_request = signed(MANAGED, "", "localhost:9001", &service.access_key, &service.secret_key, Signed::Header);
        v5_json(answer(edge.clone(), delegated_request).await, StatusCode::FORBIDDEN);
        iam.set_policy(OWNER, policy(json!([allow, deny]))).await.unwrap();
        iam.policy_db_set(OWNER, UserType::Reg, false, OWNER).await.unwrap();
        v5_json(get(OWNER, MANAGED, "").await, StatusCode::FORBIDDEN);
    });
}
