// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Delete an empty group under the same locks that validate its generation.

use super::{DeleteGroupV5Handler, batch, can_delete_group, group_etag, standalone_write, write_error};
use crate::admin::handlers::admin_v5::valid_etag;
use crate::admin::handlers::bucket_settings_v5::{authenticate_settings_request, present_request_id};
use crate::admin::handlers::iam_directory_v5::{authorize, group_action_id};
use crate::admin::handlers::mutation_receipt_v5::{Admission, Request};
use crate::admin::handlers::pagination_v5::parse_query;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use std::sync::Arc;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteQuery {
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

fn target(req: &AdminRequest) -> S3Result<(String, DeleteQuery)> {
    if req.method() != Method::DELETE || !req.body_is_known_empty() {
        return Err(s3_error!(InvalidRequest));
    }
    let query: DeleteQuery = parse_query(req.uri().query())?;
    if !valid_etag(&query.etag) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok((group_action_id(req.uri().path(), "")?, query))
}

fn reply(value: &Value) -> S3Result<AdminResponse> {
    if !value.as_object().is_some_and(serde_json::Map::is_empty) {
        return Err(s3_error!(ServiceUnavailable));
    }
    owned_json_response(StatusCode::OK, value)
}

#[async_trait::async_trait]
impl Operation for DeleteGroupV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let action = AdminAction::RemoveUserFromGroupAdminAction;
        authorize(&req, action).await?;
        let (group, DeleteQuery { etag, request_id }) = target(&req)?;
        if !can_delete_group(&store) || store.id.is_nil() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let guards = standalone_write(store.clone()).await?;
        // The lifecycle gate can block behind another request. Reauthenticate
        // before exposing any receipt, including for a now-absent group.
        let current = authenticate_settings_request(&mut req).await?;
        if !Arc::ptr_eq(&store, &current) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let iam = authorize(&req, action).await?;
        let owner = if request_id.is_some() {
            Some(batch::owner(&req).await?)
        } else {
            None
        };
        let replay = Request::for_owner(&req, "DeleteGroup", request_id.as_deref(), &(&group, &etag), || {
            owner.ok_or_else(|| s3_error!(AccessDenied))
        })?;
        if let Some(value) = replay.lookup(&store).await? {
            return reply(&value);
        }

        // Finish cache publication and receipt persistence under the outer
        // lifecycle and topology guards even when the HTTP client disconnects.
        tokio::spawn(async move {
            let _guards = guards;
            let deletion = iam
                .prepare_group_deletion(&group, |revision| group_etag(store.id, &group, revision) == etag)
                .await
                .map_err(write_error)?;
            let permit = match replay.begin(&store).await? {
                Admission::Replay(value) => return reply(&value),
                Admission::Fresh(permit) => permit,
            };
            // A failed commit or unconfirmed receipt leaves a pending claim.
            // Never turn it into permission to delete a successor.
            deletion.commit().await.map_err(write_error)?;
            let empty = json!({});
            permit.finish(&empty).await?;
            reply(&empty)
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use proptest::prelude::*;
    use rustfs_iam::error::Error as IamError;
    use uuid::Uuid;

    fn request(path: &str, query: &str) -> AdminRequest {
        TestRequest::new(Method::DELETE, format!("/rustfs/admin/v5/groups/{path}?{query}").as_str()).build()
    }

    #[test]
    fn delete_group_requires_a_single_etag_and_optional_canonical_request_id() {
        let revision = format!("etag=%22{}%22", "a".repeat(64));
        let request_id = Uuid::new_v4().to_string();
        let (name, query) = target(&request("ops+%253A", &format!("{revision}&requestId={request_id}"))).unwrap();
        assert_eq!(name, "ops+%3A");
        assert_eq!(query.request_id, Some(request_id.clone()));
        assert!(target(&request("team", &revision)).unwrap().1.request_id.is_none());
        for query in [
            String::new(),
            format!("etag={}", "a".repeat(64)),
            format!("{revision}&{revision}"),
            format!("{revision}&requestId="),
            format!("{revision}&requestId={}", Uuid::nil()),
            format!("{revision}&requestId={request_id}&requestId={request_id}"),
            format!("{revision}&force=true"),
            format!("{revision}&view=BASIC"),
        ] {
            assert!(target(&request("team", &query)).is_err());
        }
        for invalid in ["", "%2e%2e", "a%2Fb", "%xx", "%00", &"a".repeat(256)] {
            assert!(target(&request(invalid, &revision)).is_err());
        }
        let uri = format!("/rustfs/admin/v5/groups/team?{revision}");
        assert!(target(&TestRequest::new(Method::DELETE, uri.as_str()).body("{}").build()).is_err());
        assert!(target(&TestRequest::new(Method::GET, uri.as_str()).build()).is_err());
    }

    #[test]
    fn delete_group_never_treats_a_nonempty_group_or_unconfirmed_receipt_as_success() {
        assert!(super::super::is_group_write("DeleteGroup"));
        let blocked = write_error(IamError::GroupNotEmpty);
        assert_eq!(blocked.status_code(), Some(StatusCode::PRECONDITION_FAILED));
        assert_eq!(blocked.code().as_str(), "GroupNotEmpty");
        assert_eq!(write_error(IamError::GroupRevisionMismatch).status_code(), Some(StatusCode::CONFLICT));
        assert_eq!(
            write_error(IamError::GroupRevisionUnavailable).status_code(),
            Some(StatusCode::SERVICE_UNAVAILABLE)
        );
        assert_eq!(
            write_error(IamError::NoSuchGroup("old".into())).status_code(),
            Some(StatusCode::NOT_FOUND)
        );
        assert_eq!(reply(&json!({})).unwrap().into_parts().0, StatusCode::OK);
        assert!(reply(&json!({"unexpected":"data"})).is_err());
        assert!(reply(&Value::Null).is_err());
    }

    #[test]
    #[serial_test::serial]
    fn delete_group_authorizes_remove_and_replays_only_the_original_generation() {
        use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
        use rustfs_iam::store::{
            Store as _, UserType,
            object::{IAM_CONFIG_PREFIX, ObjectStore},
        };
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        crate::app::gating_test_env::run_large_stack_test("delete-group", || async {
            let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            ObjectStore::new(store.clone())
                .save_iam_config(json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(store.clone()).await.unwrap();
            let slot = ServerContextSlot::new();
            let app = Arc::new(AppContext::with_default_interfaces(
                store.clone(),
                iam.clone(),
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            assert!(app.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "group-test-admin".into(),
                secret_key: "group-fixture-secret".into(),
                status: "on".into(),
                ..Default::default()
            }));
            assert!(slot.install(app));
            let user = "group-remover";
            let secret = "group-remover-fixture-secret";
            iam.create_user(
                user,
                &AddOrUpdateUserReq {
                    secret_key: secret.into(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .unwrap();
            for (policy, action) in [
                ("list", "admin:ListGroups"),
                ("inspect", "admin:GetGroup"),
                ("add", "admin:AddUserToGroup"),
                ("assign", "admin:AttachUserOrGroupPolicy"),
                ("remove", "admin:RemoveUserFromGroup"),
            ] {
                let document =
                    json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[action],"Resource":["*"]}]});
                iam.set_policy(policy, Policy::parse_config(&serde_json::to_vec(&document).unwrap()).unwrap())
                    .await
                    .unwrap();
            }
            let group = "team";
            iam.create_group(group, vec![]).await.unwrap();
            let (_, revision) = iam.get_group_description_with_revision(group).await.unwrap();
            let id = Uuid::new_v4();
            let build = |revision| {
                let query =
                    serde_urlencoded::to_string([("etag", group_etag(store.id, group, revision)), ("requestId", id.to_string())])
                        .unwrap();
                TestRequest::new(Method::DELETE, format!("/rustfs/admin/v5/groups/{group}?{query}").as_str())
                    .extension(slot.clone())
                    .credentials(user, secret, None)
                    .build()
            };
            let old = revision.unwrap();
            let list = async |disabled: &[&str]| {
                let mut req = TestRequest::new(Method::GET, "/rustfs/admin/v5/groups")
                    .extension(slot.clone())
                    .credentials(user, secret, None)
                    .build();
                req.disabled_v5_methods = Some(disabled.iter().map(|method| (*method).to_owned()).collect());
                let (_, _, mut body) = super::super::ListGroupsV5Handler
                    .call(req, Params::new())
                    .await
                    .unwrap()
                    .into_parts();
                serde_json::from_slice::<Value>(&body.store_all_limited(4096).await.unwrap()).unwrap()
            };
            iam.policy_db_set(user, UserType::Reg, false, "list").await.unwrap();
            assert_eq!(list(&[]).await["groups"][0], json!({"name":"groups/team","status":"ENABLED"}));
            for grant in ["list,add", "list,remove"] {
                iam.policy_db_set(user, UserType::Reg, false, grant).await.unwrap();
                assert_eq!(
                    list(&[]).await["groups"][0],
                    json!({"name":"groups/team","status":"ENABLED","etag":group_etag(store.id, group, old)})
                );
            }
            iam.policy_db_set(user, UserType::Reg, false, "list,inspect").await.unwrap();
            let listed = list(&[]).await;
            let row = &listed["groups"][0];
            assert_eq!(row["etag"], group_etag(store.id, group, old));
            assert_eq!(row["memberCount"], "0");
            assert!(row.get("members").is_none() && row.get("policies").is_none());
            assert!(row["bindingEtag"].is_string());
            iam.policy_db_set(user, UserType::Reg, false, "list,assign").await.unwrap();
            assert_eq!(
                list(&[]).await["groups"][0],
                json!({"name":"groups/team","status":"ENABLED","bindingEtag":row["bindingEtag"]})
            );
            assert_eq!(
                list(&["ReplacePolicyBindings", "SearchPolicyBindings"]).await["groups"][0],
                json!({"name":"groups/team","status":"ENABLED"})
            );
            iam.policy_db_set(user, UserType::Reg, false, "list,remove").await.unwrap();
            assert_eq!(
                list(&["RemoveGroupMembers", "DeleteGroup", "GetOperation"]).await["groups"][0],
                json!({"name":"groups/team","status":"ENABLED"})
            );
            let remove = |revision| DeleteGroupV5Handler.call(build(revision), Params::new());
            iam.policy_db_set(user, UserType::Reg, false, "inspect").await.unwrap();
            assert_eq!(remove(old).await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
            assert!(iam.get_group_info(group).await.is_some());
            iam.policy_db_set(user, UserType::Reg, false, "remove").await.unwrap();
            let (first, second) = tokio::join!(remove(old), remove(old));
            for result in [first, second] {
                let (status, _, mut body) = result.unwrap().into_parts();
                assert_eq!(status, StatusCode::OK);
                assert_eq!(body.store_all_limited(64).await.unwrap().as_ref(), b"{}");
            }
            assert!(iam.get_group_info(group).await.is_none());
            iam.create_group(group, vec![]).await.unwrap();
            let (_, current) = iam.get_group_description_with_revision(group).await.unwrap();
            assert_ne!(current, Some(old));
            assert_eq!(remove(old).await.unwrap().into_parts().0, StatusCode::OK);
            assert_eq!(remove(current.unwrap()).await.unwrap_err().code().as_str(), "RequestIdReused");
            iam.policy_db_set(user, UserType::Reg, false, "inspect").await.unwrap();
            assert_eq!(remove(old).await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
            assert_eq!(iam.get_group_description_with_revision(group).await.unwrap().1, current);
        });
    }

    proptest! {
        #[test]
        fn delete_group_query_cannot_change_the_target_or_repeat_a_selector(id in "[a-z0-9+]{1,32}", extra in "[A-Za-z]{0,16}") {
            let revision = format!("etag=%22{}%22", "b".repeat(64));
            prop_assert_eq!(target(&request(&id,&revision)).unwrap().0,id.as_str());
            let query = format!("{revision}&etag={extra}");
            prop_assert!(target(&request(&id,&query)).is_err());
        }
    }
}
