// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::v5_json;
use super::*;
use crate::server::gateway_handlers::test_support::signed_session_request;
use serde_json::json;

const AUTHORITY: &str = "localhost:9001";
const ACCOUNT: &str = "/rustfs/admin/v5/account";
const ADMIN: &str = "/rustfs/admin/v5/account/adminStatus";
const MFA: &str = "/rustfs/admin/v5/account/mfa";
const USER: &str = "info-allowed";

#[test]
#[serial_test::serial]
fn admin_v5_identity_separates_owner_admin_and_session_policy() {
    let test = || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let activated_at = time::OffsetDateTime::UNIX_EPOCH;
        let last_verified_at = activated_at + time::Duration::seconds(60);
        let secret = rustfs_iam::mfa::TotpSecret::generate().to_base32();
        let mut codes = rustfs_iam::mfa::recovery::generate().stored;
        codes.truncate(2);
        codes[0].used_at = Some(last_verified_at);
        rustfs_iam::mfa::store::update(env.ecstore.clone(), USER, activated_at, |record| {
            record.activated_at = Some(activated_at);
            record.last_verified_at = Some(last_verified_at);
            record.secret_b32 = Some(secret.clone());
            record.recovery_codes = codes.clone();
            Ok::<_, rustfs_iam::mfa::MfaServiceError>(())
        })
        .await
        .unwrap();
        let get = |key, path, query| {
            let secret = if key == ROOT { ROOT_SECRET } else { USER_SECRET };
            answer(edge.clone(), signed(path, query, AUTHORITY, key, secret, Signed::Header))
        };
        let basic = v5_json(get(USER, ACCOUNT, "").await, StatusCode::OK);
        assert_eq!(basic, v5_json(get(USER, ACCOUNT, "view=BASIC").await, StatusCode::OK));
        for field in ["policy", "policyStatus", "policies"] {
            assert!(basic.get(field).is_none());
        }
        let session = v5_json(get(USER, ACCOUNT, "view=SESSION").await, StatusCode::OK);
        assert_eq!(session["accessKey"], USER);
        assert_eq!(session["policyStatus"]["state"], "AVAILABLE");
        assert_eq!(session["policies"], json!([USER]));
        assert_eq!(session["policy"]["Version"], "2012-10-17");
        assert!(session["policy"]["Statement"].to_string().contains("admin:ServerInfo"));
        for field in ["buckets", "usage", "usedBytes", "secretKey", "sessionToken", "claims"] {
            assert!(session.get(field).is_none());
        }
        assert!(!session.to_string().contains(USER_SECRET));
        for account in [&basic, &session] {
            let json = account.to_string();
            assert!(!json.contains(&secret));
            assert!(codes.iter().all(|code| !json.contains(&code.hash)));
            assert_eq!(account["mfa"]["lastVerifiedAt"], "1970-01-01T00:01:00Z");
        }
        assert_eq!(session["mfa"]["enabled"], true);
        assert_eq!(session["mfa"]["remainingCodes"], 1);
        assert_eq!(
            v5_json(get(USER, MFA, "").await, StatusCode::OK),
            json!({"name":"account/mfa","enabled":true,"activatedAt":"1970-01-01T00:00:00Z","remainingCodes":1})
        );
        let empty = v5_json(get("info-no-policy", ACCOUNT, "view=SESSION").await, StatusCode::OK);
        assert_eq!(empty["policyStatus"]["state"], "NOT_CONFIGURED");
        assert_eq!(empty["policies"], json!([]));
        assert!(empty.get("policy").is_none());
        let root = v5_json(get(ROOT, ACCOUNT, "view=SESSION").await, StatusCode::OK);
        assert_eq!(root["isOwner"], true);
        assert_eq!(root["isAdmin"], true);
        assert_eq!(root["policyStatus"]["state"], "AVAILABLE");
        assert!(!root.to_string().contains(ROOT_SECRET));

        for (admin, statements) in [
            (true, json!([{"Effect":"Allow","Action":"admin:*"}])),
            (false, json!([{"Effect":"Allow","Action":"admin:*"},{"Effect":"Deny","Action":"admin:*"}])),
        ] {
            let doc = json!({"Version":"2012-10-17","Statement":statements});
            iam.set_policy(USER, Policy::parse_config(&serde_json::to_vec(&doc).unwrap()).unwrap())
                .await
                .unwrap();
            let account = v5_json(get(USER, ACCOUNT, "view=SESSION").await, StatusCode::OK);
            assert_eq!(account["isOwner"], false);
            assert_eq!(account["isAdmin"], admin);
            assert_eq!(account["policy"]["Statement"].to_string().contains("Deny"), !admin);
            assert_eq!(
                v5_json(get(USER, ADMIN, "").await, StatusCode::OK),
                json!({"name":"account/adminStatus","isAdmin":admin})
            );
        }
        assert_eq!(
            v5_json(get("info-no-policy", MFA, "").await, StatusCode::OK),
            json!({"name":"account/mfa","enabled":false,"remainingCodes":0})
        );
        for path in [ACCOUNT, ADMIN, MFA] {
            v5_json(get(USER, path, "target=another").await, StatusCode::BAD_REQUEST);
            let bad = signed(path, "", AUTHORITY, USER, "incorrect-secret", Signed::Header);
            v5_json(answer(edge.clone(), bad).await, StatusCode::UNAUTHORIZED);
        }
        config.admin_v5_disabled_methods = vec!["GetAccountAdminStatus".into(), "GetAccountMfa".into()];
        let disabled = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        for path in [ADMIN, MFA] {
            let request = signed(path, "", AUTHORITY, USER, USER_SECRET, Signed::Header);
            v5_json(answer(disabled.clone(), request).await, StatusCode::NOT_FOUND);
        }
    };
    temp_env::with_var(rustfs_iam::keyring::ENV_IAM_MASTER_KEY, Some("account-mfa-fixture-key"), || {
        crate::app::gating_test_env::run_large_stack_test("admin-v5-identity", test);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_identity_rejects_empty_corrupt_and_mismatched_mfa_records() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-mfa-read", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |path, query| answer(edge.clone(), signed(path, query, AUTHORITY, USER, USER_SECRET, Signed::Header));
        assert_eq!(
            v5_json(get(MFA, "").await, StatusCode::OK),
            json!({"name":"account/mfa","enabled":false,"remainingCodes":0})
        );
        let path = format!("config/mfa/{USER}/totp.json");
        let other = rustfs_iam::mfa::MfaRecord::new("different-user", time::OffsetDateTime::UNIX_EPOCH);
        for data in [
            Vec::new(),
            br#"{"secret_b32":"broken-fixture","#.to_vec(),
            serde_json::to_vec(&other).unwrap(),
            vec![b' '; 64 * 1024 + 1],
        ] {
            crate::admin::storage_api::save_admin_config(env.ecstore.clone(), &path, data)
                .await
                .expect("write invalid MFA fixture");
            for (route, view) in [(ACCOUNT, ""), (ACCOUNT, "view=SESSION"), (MFA, "")] {
                let body = v5_json(get(route, view).await, StatusCode::SERVICE_UNAVAILABLE);
                assert_eq!(body["error"]["status"], "UNAVAILABLE");
                let wire = body.to_string();
                for protected in [&path[..], "broken-fixture", "different-user", "remainingCodes", "enabled"] {
                    assert!(!wire.contains(protected));
                }
            }
        }
        let request = signed(MFA, "", AUTHORITY, ROOT, ROOT_SECRET, Signed::Header);
        assert_eq!(v5_json(answer(edge, request).await, StatusCode::OK)["enabled"], false);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_identity_hides_parent_policies_from_delegated_credentials() {
    use rustfs_iam::sys::{NewServiceAccountOpts, SESSION_POLICY_NAME};
    use rustfs_utils::base64_encode_url_safe_no_pad;

    crate::app::gating_test_env::run_large_stack_test("admin-v5-identity-delegated", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let context = slot.installed_app_context().unwrap();
        let iam = context.iam().handle();
        let parent = iam.get_user(USER).await.unwrap().credentials;
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let restricted = base64_encode_url_safe_no_pad(
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"*"}]}"#,
        );
        for restriction in [
            None,
            Some((SESSION_POLICY_NAME, &restricted[..])),
            Some(("rustfs:table-id", "table-a")),
        ] {
            let mut claims = std::collections::HashMap::from([
                ("exp".to_owned(), json!(chrono::Utc::now().timestamp() + 900)),
                ("parent".to_owned(), json!(USER)),
            ]);
            if let Some((key, value)) = restriction {
                claims.insert(key.to_owned(), json!(value));
            }
            let mut session = rustfs_policy::auth::get_new_credentials_with_metadata(&claims, ROOT_SECRET).unwrap();
            session.parent_user = USER.to_owned();
            iam.set_temp_user_from_parent(&session, &parent).await.unwrap();
            let mut headers = HeaderMap::new();
            headers.insert(http::header::HOST, AUTHORITY.parse().unwrap());
            let request = signed_session_request(
                Signed::Header,
                Method::GET,
                ACCOUNT,
                "view=SESSION",
                &session.access_key,
                &session.secret_key,
                Some(&session.session_token),
                headers,
            );
            let profile = v5_json(answer(edge.clone(), request).await, StatusCode::OK);
            assert_eq!(profile["identityType"], "STS");
            assert_eq!(profile["accessKey"], USER);
            assert_eq!(profile["sessionAccessKey"], session.access_key);
            assert!(!profile.to_string().contains(&session.session_token));
            assert!(!profile.to_string().contains(&session.secret_key));
            if restriction.is_some() {
                assert_eq!(profile["policyStatus"]["state"], "PERMISSION_DENIED");
                assert!(profile.get("policies").is_none() && profile.get("policy").is_none());
            } else {
                assert_eq!(profile["policyStatus"]["state"], "AVAILABLE");
                assert_eq!(profile["policies"], json!([USER]));
            }
        }
        let (service, _) = iam
            .new_service_account(
                USER,
                None,
                NewServiceAccountOpts {
                    access_key: "identity-service-account".into(),
                    secret_key: USER_SECRET.into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        let request = signed(ACCOUNT, "view=SESSION", AUTHORITY, &service.access_key, USER_SECRET, Signed::Header);
        let profile = v5_json(answer(edge, request).await, StatusCode::OK);
        assert_eq!(profile["identityType"], "SERVICE_ACCOUNT");
        assert_eq!(profile["accessKey"], USER);
        assert_eq!(profile["sessionAccessKey"], service.access_key);
        assert_eq!(profile["policyStatus"]["state"], "PERMISSION_DENIED");
        assert!(profile.get("policies").is_none() && profile.get("policy").is_none());
    });
}
