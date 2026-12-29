// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::signed_json;
use super::admin_v5_users::policy;
use super::*;
use http::header::{CACHE_CONTROL, CONTENT_TYPE};
use serde_json::{Value, json};

const USER: &str = "quota-allowed";
const PASSWORD: &str = "/rustfs/admin/v5/account:changePassword";
const ENROLL: &str = "/rustfs/admin/v5/account/mfa:enroll";
const ACTIVATE: &str = "/rustfs/admin/v5/account/mfa:activate";
const REGENERATE: &str = "/rustfs/admin/v5/account/mfa:regenerateRecoveryCodes";
const DISABLE: &str = "/rustfs/admin/v5/account/mfa:disable";

fn response((status, headers, body): (StatusCode, HeaderMap, Bytes), expected: StatusCode) -> Value {
    // One-time responses must never be included in assertion diagnostics.
    assert_eq!(status, expected);
    assert_eq!(headers[CONTENT_TYPE], "application/json");
    assert_eq!(headers[CACHE_CONTROL], "no-store");
    assert!(!body.windows(USER_SECRET.len()).any(|bytes| bytes == USER_SECRET.as_bytes()));
    let value: Value = serde_json::from_slice(&body).unwrap();
    if !status.is_success() {
        assert!(value.get("error").is_some());
        assert!(value.get("secretBase32").is_none() && value.get("recoveryCodes").is_none());
    }
    value
}

#[test]
#[serial_test::serial]
fn admin_v5_self_service_mfa_preserves_step_up_and_one_time_recovery() {
    use rustfs_iam::mfa::TotpSecret;
    use time::OffsetDateTime;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-self-mfa", || async {
        temp_env::async_with_vars([("RUSTFS_IAM_MASTER_KEY", Some("fixture-only-mfa-master-key"))], async {
            let (_env, slot, _legacy) = admin_fixture().await;
            let iam = slot.installed_app_context().unwrap().iam().handle();
            let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
            config.console_enable = true;
            let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
            let post = |path, input: Value| answer(edge.clone(), signed_json(path, USER, &serde_json::to_vec(&input).unwrap()));
            response(post(ENROLL, json!({"code":"unused"})).await, StatusCode::BAD_REQUEST);
            let enrollment = response(post(ENROLL, json!({})).await, StatusCode::OK);
            for field in ["secretBase32", "otpauthUri", "qrSvg", "qrUtf8", "expireTime", "algorithm"] {
                assert!(enrollment[field].as_str().is_some_and(|s| !s.is_empty()), "{field}");
            }
            assert!(enrollment["digits"].is_number() && enrollment["periodSeconds"].is_number());
            assert!(enrollment.get("secret_base32").is_none());
            let factor = TotpSecret::from_base32(enrollment["secretBase32"].as_str().unwrap()).unwrap();
            let code = factor.code_at(OffsetDateTime::now_utc().unix_timestamp() as u64);
            let first = response(post(ACTIVATE, json!({"code":code})).await, StatusCode::OK);
            assert!(first["generateTime"].is_string());
            assert!(first.get("secretBase32").is_none());
            response(post(ENROLL, json!({})).await, StatusCode::BAD_REQUEST);
            let initial = first["recoveryCodes"].as_array().unwrap();
            assert!(initial.len() >= 2);
            let next = response(post(REGENERATE, json!({"code":initial[0]})).await, StatusCode::OK);
            assert!(next["generateTime"].is_string());
            let current = next["recoveryCodes"].as_array().unwrap();
            assert!(!current.is_empty() && current.iter().all(|item| !initial.contains(item)));
            // An unused old code must no longer authorize a change.
            response(
                post(DISABLE, json!({"code":initial[1],"currentSecretKey":USER_SECRET})).await,
                StatusCode::FORBIDDEN,
            );
            response(post(DISABLE, json!({"code":current[0]})).await, StatusCode::BAD_REQUEST);
            let disabled = response(
                post(DISABLE, json!({"code":current[0],"currentSecretKey":USER_SECRET})).await,
                StatusCode::OK,
            );
            assert!(disabled.as_object().is_some_and(|fields| fields.is_empty()));

            iam.set_policy(USER, policy(json!([{"Effect":"Deny","Action":"admin:ManageOwnMFA"}])))
                .await
                .unwrap();
            for path in [ENROLL, ACTIVATE, REGENERATE, DISABLE] {
                response(post(path, json!({})).await, StatusCode::FORBIDDEN);
            }
            let root = response(answer(edge, signed_json(ENROLL, ROOT, b"{}")).await, StatusCode::OK);
            assert!(root["secretBase32"].is_string());
        })
        .await;
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_self_service_password_checks_both_denials_and_rotates_only_the_signer() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-self-password", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let new_secret = "new-fixture-password";
        let body = serde_json::to_vec(&json!({"currentSecretKey":USER_SECRET,"newSecretKey":new_secret})).unwrap();
        let change = || answer(edge.clone(), signed_json(PASSWORD, USER, &body));
        response(answer(edge.clone(), signed_json(PASSWORD, ROOT, &body)).await, StatusCode::BAD_REQUEST);
        for action in ["admin:ChangeOwnPassword", "admin:CreateUser"] {
            iam.set_policy(USER, policy(json!([{"Effect":"Deny","Action":action}])))
                .await
                .unwrap();
            response(change().await, StatusCode::FORBIDDEN);
        }
        iam.set_policy(USER, policy(json!([{"Effect":"Allow","Action":"s3:GetBucketQuota","Resource":"*"}])))
            .await
            .unwrap();
        for input in [
            r#"{"currentSecretKey":"wrong","newSecretKey":"valid-fixture"}"#,
            r#"{"currentSecretKey":"a","currentSecretKey":"b","newSecretKey":"unused"}"#,
            r#"{"currentSecretKey":"a","newSecretKey":"unused","user":"other"}"#,
            r#"["not","named"]"#,
        ] {
            response(
                answer(edge.clone(), signed_json(PASSWORD, USER, input.as_bytes())).await,
                StatusCode::BAD_REQUEST,
            );
        }
        let result = response(change().await, StatusCode::OK);
        assert_eq!(result, json!({"sessionsRevoked":true}));
        let account = |key| signed("/rustfs/admin/v5/account", "", "localhost:9001", USER, key, Signed::Header);
        assert!(!answer(edge.clone(), account(USER_SECRET)).await.0.is_success());
        assert_eq!(answer(edge, account(new_secret)).await.0, StatusCode::OK);
    });
}
