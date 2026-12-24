// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::v5_json;
use super::admin_v5_users::{policy, request};
use super::*;
use rustfs_iam::sys::{NewServiceAccountOpts, with_scoped_root_credentials};
use serde_json::json;

const LIST: &str = "/rustfs/admin/v5/serviceAccounts";
const OWNER: &str = "info-no-policy";
const DELEGATE: &str = "info-unrelated";
const OTHER: &str = "info-allowed";
const OWN_ACCOUNT: &str = "/rustfs/admin/v5/serviceAccounts/sa-read-first";
const OTHER_ACCOUNT: &str = "/rustfs/admin/v5/serviceAccounts/sa-read-other";
const MISSING_ACCOUNT: &str = "/rustfs/admin/v5/serviceAccounts/not-present";

#[test]
#[serial_test::serial]
fn admin_v5_service_accounts_keep_owner_delegation_and_pagination_scoped() {
    crate::app::gating_test_env::run_large_stack_test("admin-v5-service-accounts", || async {
        let (_env, slot, _legacy) = admin_fixture().await;
        let app = slot.installed_app_context().unwrap();
        let iam = app.iam().handle();
        let read_action = json!({"Effect":"Allow","Action":"admin:ListServiceAccounts"});
        iam.set_policy(DELEGATE, policy(json!([read_action.clone()]))).await.unwrap();
        let own_policy = policy(json!([{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::photos/*"}]));
        let create = |parent, id: &str, restriction| {
            with_scoped_root_credentials(
                app.action_credentials().get(),
                iam.new_service_account(
                    parent,
                    None,
                    NewServiceAccountOpts {
                        access_key: id.into(),
                        secret_key: "fixture-service-secret".into(),
                        name: Some(id.into()),
                        description: (id == "sa-read-second").then(|| "Nightly backup".into()),
                        session_policy: restriction,
                        ..Default::default()
                    },
                ),
            )
        };
        let (key, _) = create(OWNER, "sa-read-first", Some(own_policy.clone())).await.unwrap();
        create(OWNER, "sa-read-second", None).await.unwrap();
        create(OTHER, "sa-read-other", None).await.unwrap();
        create(OTHER, "sa-read-other-second", None).await.unwrap();

        let mut config = config::Config::new("127.0.0.1:9001", Vec::new());
        config.console_enable = true;
        let edge = assemble_s3_stack(&config, None, assembly(slot)).unwrap();
        let get = |key: &str, path: &str, query: &str| answer(edge.clone(), request(key, path, query));
        let first = v5_json(get(OWNER, LIST, "pageSize=1").await, StatusCode::OK);
        let summary = json!({
            "accessKey":"sa-read-first", "name":"serviceAccounts/sa-read-first", "parent":"users/info-no-policy",
            "enabled":true, "impliedPolicy":false, "displayName":"sa-read-first"
        });
        assert_eq!(first["serviceAccounts"], json!([summary]));
        let continuation = format!("pageToken={}", first["nextPageToken"].as_str().unwrap());
        let second = v5_json(get(OWNER, LIST, &continuation).await, StatusCode::OK);
        assert_eq!(second["serviceAccounts"][0]["accessKey"], "sa-read-second");
        assert!(second.get("nextPageToken").is_none());
        let filtered = v5_json(get(OWNER, LIST, "filter=name%20%3A%20%22Nightly%20backup%22").await, StatusCode::OK);
        assert_eq!(filtered["serviceAccounts"], second["serviceAccounts"]);
        let parent = "parent=users%2Finfo-no-policy";
        let other = "parent=users%2Finfo-allowed";
        v5_json(get(OWNER, LIST, other).await, StatusCode::FORBIDDEN);
        let delegated = v5_json(get(DELEGATE, LIST, &format!("{parent}&pageSize=1")).await, StatusCode::OK);
        assert_eq!(delegated["serviceAccounts"], first["serviceAccounts"]);
        let token = delegated["nextPageToken"].as_str().unwrap();
        for (caller, query) in [
            (DELEGATE, format!("{other}&pageToken={token}")),
            (ROOT, format!("{parent}&pageToken={token}")),
        ] {
            let error = v5_json(get(caller, LIST, &query).await, StatusCode::BAD_REQUEST);
            assert_eq!(error["error"]["details"][0]["reason"], "INVALID_PAGE_TOKEN");
        }

        let mut detail = v5_json(get(OWNER, OWN_ACCOUNT, "view=BASIC").await, StatusCode::OK);
        assert_eq!(detail, v5_json(get(DELEGATE, OWN_ACCOUNT, "").await, StatusCode::OK));
        let detail = detail.as_object_mut().unwrap();
        let revision = detail.remove("etag").unwrap();
        let revision = revision.as_str().unwrap();
        assert!(revision.starts_with('"') && revision.ends_with('"') && revision.len() > 2);
        assert_eq!(detail.remove("policy").unwrap(), serde_json::to_value(&own_policy).unwrap());
        assert_eq!(json!(detail), summary);
        let inherited = v5_json(get(DELEGATE, OTHER_ACCOUNT, "").await, StatusCode::OK);
        assert_eq!(inherited["impliedPolicy"], true);
        assert!(inherited.get("policy").is_none());
        assert!(inherited.get("parentPolicyStatus").is_none());

        let parent_view = "view=WITH_PARENT_POLICY";
        let delegated = v5_json(get(DELEGATE, OTHER_ACCOUNT, parent_view).await, StatusCode::OK);
        assert_eq!(delegated["parentPolicyStatus"], json!({"state":"PERMISSION_DENIED"}));
        assert!(delegated.get("parentPolicy").is_none());
        iam.set_policy("fixture-parent-preview", own_policy).await.unwrap();
        iam.policy_db_set(OTHER, UserType::Reg, false, "fixture-parent-preview")
            .await
            .unwrap();
        let delegated_actions = policy(json!([
            read_action,
            {"Effect":"Allow","Action":"admin:GetUser"},
            {"Effect":"Allow","Action":"admin:GetPolicy"}
        ]));
        iam.set_policy(DELEGATE, delegated_actions).await.unwrap();
        let delegated = v5_json(get(DELEGATE, OTHER_ACCOUNT, parent_view).await, StatusCode::OK);
        let access = v5_json(get(DELEGATE, "/rustfs/admin/v5/users/info-allowed", "view=ACCESS").await, StatusCode::OK);
        assert_eq!(delegated["parent"], "users/info-allowed");
        assert_eq!(delegated["parentPolicyStatus"], json!({"state":"AVAILABLE"}));
        assert_eq!(delegated["parentPolicy"], access["policyPreview"]);
        assert_eq!(delegated["parentPolicy"]["direct"], json!(["policies/fixture-parent-preview"]));
        assert_eq!(delegated["parentPolicy"]["document"]["Statement"][0]["Sid"], "fixture-parent-preview");

        for path in [OTHER_ACCOUNT, MISSING_ACCOUNT] {
            for query in ["", parent_view] {
                v5_json(get(OWNER, path, query).await, StatusCode::FORBIDDEN);
            }
        }
        v5_json(get(DELEGATE, MISSING_ACCOUNT, "").await, StatusCode::NOT_FOUND);
        v5_json(get(DELEGATE, OWN_ACCOUNT, "view=DETAIL").await, StatusCode::BAD_REQUEST);
        let delegated_key = signed(LIST, "", "localhost:9001", &key.access_key, &key.secret_key, Signed::Header);
        v5_json(answer(edge.clone(), delegated_key).await, StatusCode::FORBIDDEN);

        iam.set_policy(OWNER, policy(json!([{"Effect":"Deny","Action":"admin:ListServiceAccounts"}])))
            .await
            .unwrap();
        iam.policy_db_set(OWNER, UserType::Reg, false, OWNER).await.unwrap();
        v5_json(get(OWNER, LIST, "").await, StatusCode::FORBIDDEN);
        v5_json(get(OWNER, OWN_ACCOUNT, "").await, StatusCode::FORBIDDEN);
    });
}
