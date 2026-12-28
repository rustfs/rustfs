// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::v5_json;
use super::admin_v5_users::{policy, request};
use super::*;
use serde_json::json;
use std::collections::HashMap;
use time::format_description::well_known::Rfc3339;

const READER: &str = "info-unrelated";
const PARENT: &str = "info-allowed";
const COLLECTION: &str = "/rustfs/admin/v5/temporaryAccounts";

#[test]
#[serial_test::serial]
fn admin_v5_temporary_account_requires_list_permission_and_returns_only_metadata() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-temporary-account", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let claims = HashMap::from([
            ("exp".to_owned(), json!(chrono::Utc::now().timestamp() + 900)),
            ("parent".to_owned(), json!(PARENT)),
        ]);
        let mut session = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, ROOT_SECRET).unwrap();
        session.parent_user = PARENT.to_owned();
        iam.set_temp_user(&session.access_key, &session, None).await.unwrap();
        let path = format!("{COLLECTION}/{}", session.access_key);
        let missing = format!("{COLLECTION}/not-present");
        let allow = json!({"Effect":"Allow","Action":"admin:ListTemporaryAccounts"});

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |caller: &str, path: &str, query: &str| answer(edge.clone(), request(caller, path, query));
        for target in [&path, &missing] {
            v5_json(get(READER, target, "").await, StatusCode::FORBIDDEN);
        }

        iam.set_policy(READER, policy(json!([allow.clone()]))).await.unwrap();
        let expected = json!({
            "name": format!("temporaryAccounts/{}", session.access_key),
            "parent": PARENT,
            "expireTime": session.expiration.unwrap().format(&Rfc3339).unwrap()
        });
        for caller in [ROOT, READER] {
            assert_eq!(v5_json(get(caller, &path, "").await, StatusCode::OK), expected);
        }
        v5_json(get(READER, &missing, "").await, StatusCode::NOT_FOUND);
        v5_json(get(READER, &format!("{COLLECTION}/{PARENT}"), "").await, StatusCode::NOT_FOUND);
        v5_json(get(READER, &path, "view=BASIC").await, StatusCode::BAD_REQUEST);

        iam.set_policy(READER, policy(json!([allow, {"Effect":"Deny","Action":"admin:ListTemporaryAccounts"}])))
            .await
            .unwrap();
        v5_json(get(READER, &path, "").await, StatusCode::FORBIDDEN);
    });
}
