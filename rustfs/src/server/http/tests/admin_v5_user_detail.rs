// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{signed_json, v5_json, v5_revision};
use super::admin_v5_users::{policy, request};
use super::*;
use crate::admin::storage_api::config::{read_admin_config, save_admin_config};
use rustfs_iam::mfa::{MfaRecord, TotpSecret};
use rustfs_iam::sys::NewServiceAccountOpts;
use serde_json::json;
use time::{OffsetDateTime, format_description::well_known::Rfc3339};

const USER: &str = "info-allowed";
const READER: &str = "info-unrelated";
const PATH: &str = "/rustfs/admin/v5/users/info-allowed";
const MFA: &str = "/rustfs/admin/v5/users/info-allowed/mfa";
const RECORD: &str = "config/mfa/info-allowed/totp.json";
const DETAIL: &str = "view=DETAIL";

fn assert_mfa_projection(view: &serde_json::Value, enabled: bool) -> &str {
    let etag = view["etag"].as_str().unwrap();
    assert_eq!(etag.len(), 66);
    let mut expected = json!({"name":"users/info-allowed/mfa","enabled":enabled,"etag":etag});
    if enabled {
        expected["activatedAt"] = json!("2026-01-02T01:00:00Z");
    }
    assert_eq!(view, &expected);
    etag
}

#[test]
#[serial_test::serial]
fn admin_v5_user_detail_checks_each_section_and_counts_only_owned_service_accounts() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-user-detail", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.add_users_to_group("private-team", vec![USER.to_owned()]).await.unwrap();
        iam.policy_db_set("private-team", UserType::Reg, true, "readonly")
            .await
            .unwrap();
        for (parent, access_key) in [(USER, "user-detail-key"), (READER, "other-detail-key")] {
            iam.new_service_account(
                parent,
                None,
                NewServiceAccountOpts {
                    access_key: access_key.into(),
                    secret_key: USER_SECRET.into(),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        }
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot.clone())).unwrap();
        let get = |key: &str| answer(edge.clone(), request(key, PATH, DETAIL));
        let own = v5_json(get(USER).await, StatusCode::OK);
        let revision = own["etag"].as_str().unwrap();
        assert_eq!(revision.len(), 66);
        assert_eq!(own["serviceAccountCount"], "1");
        assert_eq!(own["keyStatus"]["state"], "AVAILABLE");
        for (status, field) in [
            ("mfaStatus", "mfa"),
            ("groupStatus", "groupNames"),
            ("policyStatus", "policies"),
        ] {
            assert_eq!(own[status]["state"], "PERMISSION_DENIED");
            assert!(own.get(field).is_none());
        }
        v5_json(get(READER).await, StatusCode::FORBIDDEN);
        iam.set_policy(READER, policy(json!([{"Effect":"Allow","Action":"admin:GetUser"}])))
            .await
            .unwrap();
        let partial = v5_json(get(READER).await, StatusCode::OK);
        assert_eq!(partial["mfaStatus"]["state"], "AVAILABLE");
        assert!(partial.get("accessEtag").is_none());
        let mfa_revision = assert_mfa_projection(&partial["mfa"], false);
        assert_ne!(mfa_revision, revision);
        for (status, field) in [
            ("keyStatus", "serviceAccountCount"),
            ("groupStatus", "groupNames"),
            ("policyStatus", "policies"),
        ] {
            assert_eq!(partial[status]["state"], "PERMISSION_DENIED");
            assert!(partial.get(field).is_none());
        }
        iam.set_policy(
            READER,
            policy(json!([{"Effect":"Allow","Action":[
                "admin:GetUser","admin:GetGroup","admin:GetPolicy","admin:ListServiceAccounts"
            ]}])),
        )
        .await
        .unwrap();
        let full = v5_json(get(READER).await, StatusCode::OK);
        let access_revision = v5_revision(&full["accessEtag"]);
        assert_ne!(access_revision, revision);
        assert_eq!(
            full,
            json!({
                "name":"users/info-allowed","accessKey":USER,"status":"ENABLED","etag":revision,
                "mfaStatus":{"state":"AVAILABLE"},"mfa":{"name":"users/info-allowed/mfa","enabled":false,"etag":mfa_revision},
                "keyStatus":{"state":"AVAILABLE"},"serviceAccountCount":"1",
                "groupStatus":{"state":"AVAILABLE"},"groupNames":["groups/private-team"],"accessEtag":access_revision,
                "policyStatus":{"state":"AVAILABLE"},"policies":["policies/info-allowed"]
            })
        );
        let empty = v5_json(
            answer(edge.clone(), request(READER, "/rustfs/admin/v5/users/info-no-policy", DETAIL)).await,
            StatusCode::OK,
        );
        assert_eq!(empty["groupNames"], json!([]));
        assert_eq!(empty["policies"], json!([]));
        assert_eq!(empty["serviceAccountCount"], "0");
        let basic = v5_json(answer(edge.clone(), request(READER, PATH, "view=BASIC")).await, StatusCode::OK);
        assert_eq!(
            basic,
            json!({"name":"users/info-allowed","accessKey":USER,"status":"ENABLED","etag":revision})
        );

        iam.set_policy(USER, policy(json!([{"Effect":"Deny","Action":"admin:ListServiceAccounts"}])))
            .await
            .unwrap();
        let denied = v5_json(get(USER).await, StatusCode::OK);
        assert_eq!(denied["keyStatus"]["state"], "PERMISSION_DENIED");
        assert!(denied.get("serviceAccountCount").is_none());

        config.admin_v5_disabled_methods = vec!["GetUserMfa".into(), "GetGroup".into(), "GetPolicy".into()];
        let restricted = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let unsupported = v5_json(answer(restricted.clone(), request(READER, PATH, DETAIL)).await, StatusCode::OK);
        for (status, field) in [
            ("mfaStatus", "mfa"),
            ("groupStatus", "groupNames"),
            ("policyStatus", "policies"),
        ] {
            assert_eq!(unsupported[status]["state"], "UNSUPPORTED");
            assert!(unsupported.get(field).is_none());
        }
        assert_eq!(unsupported["serviceAccountCount"], "1");
        v5_json(answer(restricted, request(READER, MFA, "")).await, StatusCode::NOT_FOUND);
    });
}

#[test]
#[serial_test::serial]
fn admin_v5_user_mfa_requires_get_user_and_reads_only_the_request_store() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-user-mfa", || async {
        let (env, slot, _legacy) = admin_fixture().await;
        let iam = slot.installed_app_context().unwrap().iam().handle();
        iam.set_policy(READER, policy(json!([{"Effect":"Allow","Action":"admin:GetUser"}])))
            .await
            .unwrap();
        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| answer(edge.clone(), request(key, path, query));
        let missing = "/rustfs/admin/v5/users/not-present/mfa";
        for path in [MFA, missing] {
            v5_json(get(USER, path, "").await, StatusCode::FORBIDDEN);
        }
        v5_json(get(READER, missing, "").await, StatusCode::NOT_FOUND);
        for query in ["view=BASIC", "user=other"] {
            v5_json(get(READER, MFA, query).await, StatusCode::BAD_REQUEST);
        }
        let bad = signed(MFA, "", "localhost:9001", READER, "wrong-secret", Signed::Header);
        v5_json(answer(edge.clone(), bad).await, StatusCode::UNAUTHORIZED);
        let absent = v5_json(get(READER, MFA, "").await, StatusCode::OK);
        let absent_etag = assert_mfa_projection(&absent, false);

        let now = OffsetDateTime::parse("2026-01-02T09:00:00+08:00", &Rfc3339).unwrap();
        let mut record = MfaRecord::new(USER, now);
        record.secret_b32 = Some(TotpSecret::generate().to_base32());
        record.activated_at = Some(now);
        record.failed_attempts = 2;
        let data = serde_json::to_vec(&record).unwrap();
        save_admin_config(env.ecstore.clone(), RECORD, data.clone()).await.unwrap();
        let (_peer_dir, _peer_store, peer_slot) = isolated_admin_peer().await;
        let peer = assemble_s3_stack(&config, None, assembly(peer_slot)).unwrap();
        let peer_absent = v5_json(answer(peer, request(ROOT, MFA, "")).await, StatusCode::OK);
        assert_ne!(assert_mfa_projection(&peer_absent, false), absent_etag);
        let active = v5_json(get(READER, MFA, "").await, StatusCode::OK);
        assert_ne!(assert_mfa_projection(&active, true), absent_etag);
        assert_eq!(v5_json(get(READER, PATH, DETAIL).await, StatusCode::OK)["mfa"], active);
        assert!(read_admin_config(env.ecstore.clone(), RECORD).await.unwrap() == data);

        let post = |actor, version: &str| {
            let body = json!({"etag":version,"reason":"replacement device"});
            answer(
                edge.clone(),
                signed_json("/rustfs/admin/v5/users/info-allowed:resetMfa", actor, &serde_json::to_vec(&body).unwrap()),
            )
        };
        let observed = active["etag"].as_str().unwrap();
        v5_json(post(READER, observed).await, StatusCode::FORBIDDEN);
        iam.set_policy(
            READER,
            policy(json!([
                {"Effect":"Allow","Action":"admin:EnableUser"},
                {"Effect":"Deny","Action":"admin:EnableUser"}
            ])),
        )
        .await
        .unwrap();
        v5_json(post(READER, observed).await, StatusCode::FORBIDDEN);
        iam.set_policy(READER, policy(json!([{"Effect":"Allow","Action":"admin:EnableUser"}])))
            .await
            .unwrap();
        v5_json(get(READER, MFA, "").await, StatusCode::FORBIDDEN);
        let stale = v5_json(post(READER, absent_etag).await, StatusCode::CONFLICT);
        assert_eq!(stale["error"]["details"][0]["reason"], "ETAG_MISMATCH");
        assert!(read_admin_config(env.ecstore.clone(), RECORD).await.unwrap() == data);
        assert_eq!(v5_json(post(READER, observed).await, StatusCode::OK), json!({}));
        v5_json(post(READER, observed).await, StatusCode::CONFLICT);
        iam.set_policy(READER, policy(json!([{"Effect":"Allow","Action":"admin:GetUser"}])))
            .await
            .unwrap();
        assert_eq!(v5_json(get(READER, MFA, "").await, StatusCode::OK), absent);

        for damaged in [b"private-invalid-record".to_vec(), Vec::new()] {
            save_admin_config(env.ecstore.clone(), RECORD, damaged).await.unwrap();
            let error = v5_json(get(READER, MFA, "").await, StatusCode::SERVICE_UNAVAILABLE);
            assert!(!error.to_string().contains("private-invalid-record"));
            let detail = v5_json(get(READER, PATH, DETAIL).await, StatusCode::OK);
            assert_eq!(detail["mfaStatus"]["state"], "UNAVAILABLE");
            assert!(detail.get("mfa").is_none());
            assert!(!detail.to_string().contains("private-invalid-record"));
            let own = v5_json(get(USER, PATH, DETAIL).await, StatusCode::OK);
            assert_eq!(own["mfaStatus"]["state"], "PERMISSION_DENIED");
        }
        iam.set_policy(
            READER,
            policy(json!([
                {"Effect":"Allow","Action":"admin:GetUser"},
                {"Effect":"Deny","Action":"admin:GetUser"}
            ])),
        )
        .await
        .unwrap();
        v5_json(get(READER, MFA, "").await, StatusCode::FORBIDDEN);
        v5_json(get(READER, PATH, DETAIL).await, StatusCode::FORBIDDEN);
    });
}
