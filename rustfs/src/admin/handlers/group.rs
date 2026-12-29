// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use super::iam_error::iam_error_to_s3_error;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::{
    admin::runtime_sources::current_action_credentials,
    admin::{
        auth::authorize_admin_envelope,
        handlers::site_replication::site_replication_iam_change_hook,
        router::{AdminOperation, S3Router},
        utils::has_space_be,
    },
    auth::constant_time_eq,
    server::ADMIN_PREFIX,
};
use http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderMap, StatusCode};
use hyper::Method;
use matchit::Params;
use percent_encoding::percent_decode_str;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::error::{is_err_no_such_group, is_err_no_such_user};
use rustfs_madmin::{GroupAddRemove, GroupStatus, SITE_REPL_API_VERSION, SRGroupInfo, SRIAMItem};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_urlencoded::from_bytes;
use tracing::warn;

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_GROUP: &str = "group";
const EVENT_ADMIN_GROUP_STATE: &str = "admin_group_state";

pub fn register_group_management_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/groups").as_str(),
        AdminOperation(&ListGroups {}),
    )?;

    r.insert(
        Method::GET,
        format!("{}{}", ADMIN_PREFIX, "/v3/group").as_str(),
        AdminOperation(&GetGroup {}),
    )?;

    r.insert(
        Method::DELETE,
        format!("{}{}", ADMIN_PREFIX, "/v3/group/{group}").as_str(),
        AdminOperation(&DeleteGroup {}),
    )?;

    r.insert(
        Method::PUT,
        format!("{}{}", ADMIN_PREFIX, "/v3/set-group-status").as_str(),
        AdminOperation(&SetGroupStatus {}),
    )?;

    r.insert(
        Method::PUT,
        format!("{}{}", ADMIN_PREFIX, "/v3/update-group-members").as_str(),
        AdminOperation(&UpdateGroupMembers {}),
    )?;

    Ok(())
}

#[derive(Debug, Deserialize, Default)]
pub struct GroupQuery {
    pub group: String,
    pub status: Option<String>,
}

pub struct ListGroups {}
#[async_trait::async_trait]
impl Operation for ListGroups {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_GROUP_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_GROUP,
            action = "list_groups",
            state = "requested",
            "admin group state"
        );

        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ListGroupsAdminAction)]).await?;

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let groups = iam_store.list_groups_load().await.map_err(|e| {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                action = "list_groups",
                result = "load_failed",
                error = ?e,
                "admin group state"
            );
            S3Error::with_message(S3ErrorCode::InternalError, e.to_string())
        })?;

        let body = serde_json::to_vec(&groups).map_err(|e| s3_error!(InternalError, "failed to serialize response: {:?}", e))?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), header))
    }
}

pub struct GetGroup {}
#[async_trait::async_trait]
impl Operation for GetGroup {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_GROUP_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_GROUP,
            action = "get_group",
            state = "requested",
            "admin group state"
        );

        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::GetGroupAdminAction)]).await?;

        let query = {
            if let Some(query) = req.uri().query() {
                let input: GroupQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                GroupQuery::default()
            }
        };
        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let g = iam_store.get_group_description(&query.group).await.map_err(|e| {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                action = "get_group",
                group = %query.group,
                result = "load_failed",
                error = ?e,
                "admin group state"
            );
            iam_error_to_s3_error(e)
        })?;

        let body = serde_json::to_vec(&g).map_err(|e| s3_error!(InternalError, "failed to serialize response: {:?}", e))?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), header))
    }
}

/// Deletes an empty user group.
///
/// # Arguments
/// * `group` - The name of the group to delete
///
/// # Returns
/// - `200 OK` - Group deleted successfully
/// - `400 Bad Request` - Group name missing or invalid
/// - `401 Unauthorized` - Insufficient permissions
/// - `404 Not Found` - Group does not exist
/// - `409 Conflict` - Group contains members and cannot be deleted
/// - `500 Internal Server Error` - Server-side error
///
/// # Example
/// ```text
/// DELETE /rustfs/admin/v3/group/developers
/// ```
pub struct DeleteGroup {}
#[async_trait::async_trait]
impl Operation for DeleteGroup {
    async fn call(&self, req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_GROUP_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_GROUP,
            action = "delete_group",
            state = "requested",
            "admin group state"
        );

        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::RemoveUserFromGroupAdminAction)]).await?;

        let group = decode_delete_group_name(&params)?;

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let updated_at = iam_store.remove_users_from_group(&group, vec![]).await.map_err(|e| {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                action = "delete_group",
                group = %group,
                result = "delete_failed",
                error = ?e,
                "admin group state"
            );
            match e {
                rustfs_iam::error::Error::GroupNotEmpty => group_not_empty_error(),
                rustfs_iam::error::Error::InvalidArgument => {
                    s3_error!(InvalidArgument, "invalid group request: {e}")
                }
                _ => {
                    if is_err_no_such_group(&e) {
                        iam_error_to_s3_error(e)
                    } else {
                        s3_error!(InternalError, "failed to delete group: {e}")
                    }
                }
            }
        })?;

        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "group-info".to_string(),
            group_info: Some(SRGroupInfo {
                update_req: GroupAddRemove {
                    group: group.to_string(),
                    members: vec![],
                    status: GroupStatus::Enabled,
                    is_remove: true,
                },
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            }),
            updated_at: Some(updated_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
        {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                action = "delete_group",
                result = "site_replication_hook_failed",
                error = %err,
                "admin group state"
            );
        }

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

fn group_not_empty_error() -> S3Error {
    let mut error = S3Error::with_message(S3ErrorCode::Custom("GroupNotEmpty".into()), "group is not empty");
    error.set_status_code(StatusCode::CONFLICT);
    error
}

fn decode_delete_group_name<'a>(params: &'a Params<'_, '_>) -> S3Result<std::borrow::Cow<'a, str>> {
    let group_raw = params
        .get("group")
        .ok_or_else(|| s3_error!(InvalidArgument, "missing group name in request"))?
        .trim();

    // Path segments stay percent-encoded in `req.uri.path()` / matchit; IAM uses decoded names (same as GET query).
    let decoded = percent_decode_str(group_raw)
        .decode_utf8()
        .map_err(|_| s3_error!(InvalidArgument, "invalid group name encoding"))?;
    let group = decoded.trim();

    if group.is_empty() || group.len() > 256 {
        return Err(s3_error!(InvalidArgument, "invalid group name"));
    }

    if group.contains(['/', '\\', '\0']) {
        return Err(s3_error!(InvalidArgument, "group name contains invalid characters"));
    }

    if group.len() == decoded.len() {
        Ok(decoded)
    } else {
        Ok(std::borrow::Cow::Owned(group.to_string()))
    }
}

pub struct SetGroupStatus {}
#[async_trait::async_trait]
impl Operation for SetGroupStatus {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_GROUP_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_GROUP,
            action = "set_group_status",
            state = "requested",
            "admin group state"
        );

        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        let query = {
            if let Some(query) = req.uri().query() {
                let input: GroupQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                GroupQuery::default()
            }
        };

        if query.group.is_empty() {
            return Err(s3_error!(InvalidArgument, "group is required"));
        }

        let status = query
            .status
            .as_deref()
            .ok_or_else(|| s3_error!(InvalidArgument, "status is required"))?;
        let (enabled, action) = match status {
            "enabled" => (true, AdminAction::EnableGroupAdminAction),
            "disabled" => (false, AdminAction::DisableGroupAdminAction),
            _ => return Err(s3_error!(InvalidArgument, "invalid status")),
        };
        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)]).await?;

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let updated_at = iam_store.set_group_status(&query.group, enabled).await.map_err(|e| {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                result = "update_failed",
                action = "set_group_status",
                group = %query.group,
                status,
                error = %e,
                "admin group state"
            );
            iam_error_to_s3_error(e)
        })?;
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let revocation = if let Ok(desc) = iam_store.get_group_description(&query.group).await {
            crate::app::express_usecase::revoke_express_principal_cluster_wide(
                revocation_context.as_deref(),
                desc.members.iter().map(String::as_str),
            )
            .await
        } else {
            crate::app::express_usecase::revoke_express_iam_policy_cluster_wide(revocation_context.as_deref()).await
        };

        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "group-info".to_string(),
            group_info: Some(SRGroupInfo {
                update_req: GroupAddRemove {
                    group: query.group.clone(),
                    members: vec![],
                    status: if enabled {
                        GroupStatus::Enabled
                    } else {
                        GroupStatus::Disabled
                    },
                    is_remove: false,
                },
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            }),
            updated_at: Some(updated_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
        {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                action = "set_group_status",
                result = "site_replication_hook_failed",
                error = %err,
                "admin group state"
            );
        }
        revocation?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

pub struct UpdateGroupMembers {}
#[async_trait::async_trait]
impl Operation for UpdateGroupMembers {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        warn!(
            event = EVENT_ADMIN_GROUP_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_GROUP,
            action = "update_group_members",
            state = "requested",
            "admin group state"
        );

        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(
            req.envelope(),
            vec![
                Action::AdminAction(AdminAction::AddUserToGroupAdminAction),
                Action::AdminAction(AdminAction::RemoveUserFromGroupAdminAction),
            ],
        )
        .await?;

        let mut input = req.take_body();
        let body = match input.store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE).await {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    event = EVENT_ADMIN_GROUP_STATE,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_GROUP,
                    action = "update_group_members",
                    result = "body_read_failed",
                    error = ?e,
                    "admin group state"
                );
                return Err(s3_error!(InvalidRequest, "group configuration body too large or failed to read"));
            }
        };

        let args: GroupAddRemove = serde_json::from_slice(&body)
            .map_err(|e| S3Error::with_message(S3ErrorCode::InvalidRequest, format!("invalid JSON: {e}")))?;

        let action = if args.is_remove {
            AdminAction::RemoveUserFromGroupAdminAction
        } else {
            AdminAction::AddUserToGroupAdminAction
        };
        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(action)]).await?;

        warn!(
            event = EVENT_ADMIN_GROUP_STATE,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_GROUP,
            action = "update_group_members",
            group = %args.group,
            member_count = args.members.len(),
            remove = args.is_remove,
            state = "decoded",
            "admin group state"
        );

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        for member in args.members.iter() {
            match iam_store.is_temp_user(member).await {
                Ok((is_temp, _)) => {
                    if is_temp {
                        return Err(S3Error::with_message(
                            S3ErrorCode::MethodNotAllowed,
                            format!("can't add temp user {member}"),
                        ));
                    }
                    let (is_service_account, _) = iam_store.is_service_account(member).await.map_err(iam_error_to_s3_error)?;
                    if is_service_account {
                        return Err(S3Error::with_message(
                            S3ErrorCode::MethodNotAllowed,
                            format!("can't add service account {member}"),
                        ));
                    }

                    current_action_credentials()
                        .map(|cred| {
                            if constant_time_eq(&cred.access_key, member) {
                                return Err(S3Error::with_message(
                                    S3ErrorCode::MethodNotAllowed,
                                    format!("can't add root {member}"),
                                ));
                            }
                            Ok(())
                        })
                        .unwrap_or_else(|| {
                            Err(S3Error::with_message(
                                S3ErrorCode::InternalError,
                                "failed to load global credentials".to_string(),
                            ))
                        })?;
                }
                Err(e) => {
                    if !is_err_no_such_user(&e) {
                        return Err(iam_error_to_s3_error(e));
                    }
                }
            }
        }

        let updated_at = if args.is_remove {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                action = "remove_group_members",
                group = %args.group,
                member_count = args.members.len(),
                state = "requested",
                "admin group state"
            );
            iam_store
                .remove_users_from_group(&args.group, args.members.clone())
                .await
                .map_err(|e| {
                    warn!(
                        event = EVENT_ADMIN_GROUP_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_GROUP,
                        action = "remove_group_members",
                        group = %args.group,
                        result = "update_failed",
                        error = ?e,
                        "admin group state"
                    );
                    iam_error_to_s3_error(e)
                })?
        } else {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                action = "add_group_members",
                group = %args.group,
                member_count = args.members.len(),
                state = "requested",
                "admin group state"
            );

            if let Err(err) = iam_store.get_group_description(&args.group).await
                && is_err_no_such_group(&err)
                && has_space_be(&args.group)
            {
                return Err(s3_error!(InvalidArgument, "group name contains whitespace"));
            }

            iam_store
                .add_users_to_group(&args.group, args.members.clone())
                .await
                .map_err(|e| {
                    warn!(
                        event = EVENT_ADMIN_GROUP_STATE,
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_GROUP,
                        action = "add_group_members",
                        group = %args.group,
                        result = "update_failed",
                        error = ?e,
                        "admin group state"
                    );
                    iam_error_to_s3_error(e)
                })?
        };
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let revocation = crate::app::express_usecase::revoke_express_principal_cluster_wide(
            revocation_context.as_deref(),
            args.members.iter().map(String::as_str),
        )
        .await;

        // This request does not set the status of a group, whatever it says. A site that does not have the group yet makes
        // it with the status that it has here.
        let members_only = !args.is_remove;
        let is_disabled = iam_store
            .get_group_info(&args.group)
            .await
            .is_some_and(|group| group.status == "disabled");
        let status = match (members_only, is_disabled) {
            (true, true) => GroupStatus::Disabled,
            (true, false) => GroupStatus::Enabled,
            (false, _) => args.status,
        };
        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "group-info".to_string(),
            group_info: Some(SRGroupInfo {
                member_added_at: members_only.then(Default::default),
                update_req: GroupAddRemove { status, ..args },
                api_version: Some(SITE_REPL_API_VERSION.to_string()),
                ..Default::default()
            }),
            updated_at: Some(updated_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
        {
            warn!(
                event = EVENT_ADMIN_GROUP_STATE,
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_GROUP,
                action = "update_group_members",
                result = "site_replication_hook_failed",
                error = %err,
                "admin group state"
            );
        }
        revocation?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::Uri;
    use matchit::Router;

    fn credential_less_request(method: Method, uri: &'static str) -> AdminRequest {
        crate::admin::operation::test_support::TestRequest::new(method, Uri::from_static(uri))
            .headers(HeaderMap::new())
            .extensions(http::Extensions::new())
            .body(Body::empty())
            .build()
    }

    async fn assert_missing_credentials(operation: &dyn Operation, method: Method, uri: &'static str) {
        let err = operation
            .call(credential_less_request(method, uri), Params::new())
            .await
            .expect_err("a group admin request without credentials must fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("authentication required"));
    }

    #[test]
    fn delete_group_not_empty_is_conflict() {
        let error = super::group_not_empty_error();
        assert_eq!(error.code(), &S3ErrorCode::Custom("GroupNotEmpty".into()));
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
        assert_eq!(error.message(), Some("group is not empty"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn delete_group_reports_conflict_when_not_empty() {
        use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface};
        use rustfs_iam::store::{Store as _, UserType, object::ObjectStore};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use std::sync::Arc;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        struct TestKms;
        impl KmsInterface for TestKms {
            fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                Arc::new(rustfs_kms::KmsServiceManager::new())
            }
        }

        let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("initialize IAM");
        for key in ["delete-member", "group-deleter"] {
            iam.create_user(
                key,
                &AddOrUpdateUserReq {
                    secret_key: "delete-user-secret".to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create delete-group test user");
        }
        let document = serde_json::json!({"Version": "2012-10-17", "Statement": [
            {"Effect": "Allow", "Action": ["admin:RemoveUserFromGroup"]}
        ]});
        iam.set_policy(
            "group-deleter",
            Policy::parse_config(&serde_json::to_vec(&document).expect("policy JSON")).expect("parse policy"),
        )
        .await
        .expect("store delegated policy");
        iam.policy_db_set("group-deleter", UserType::Reg, false, "group-deleter")
            .await
            .expect("attach delegated policy");
        iam.add_users_to_group("delete-guardrail", vec!["delete-member".to_owned()])
            .await
            .expect("seed non-empty group");
        let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(Arc::clone(&iam))), Arc::new(TestKms)));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "delete-group-root".to_owned(),
            secret_key: "delete-root-secret".to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        let request = crate::admin::operation::test_support::TestRequest::new(
            Method::DELETE,
            Uri::from_static("/rustfs/admin/v3/group/delete-guardrail"),
        )
        .credentials("group-deleter", "delete-user-secret", None)
        .build();
        let mut router = Router::new();
        router
            .insert("/rustfs/admin/v3/group/{group}", ())
            .expect("delete group route should insert");
        let matched = router
            .at("/rustfs/admin/v3/group/delete-guardrail")
            .expect("delete group route should match");
        let error = crate::runtime_sources::with_test_global_app_context(Arc::clone(&context), async {
            DeleteGroup {}.call(request, matched.params).await
        })
        .await
        .expect_err("deleting a non-empty group must fail");
        assert_eq!(error.code(), &S3ErrorCode::Custom("GroupNotEmpty".into()));
        assert_eq!(error.status_code(), Some(StatusCode::CONFLICT));
        assert_eq!(error.message(), Some("group is not empty"));
        assert!(
            iam.get_group_description("delete-guardrail").await.is_ok(),
            "the rejected deletion must keep the group"
        );
    }

    fn with_delete_group_params<T>(path: &str, f: impl FnOnce(&Params<'_, '_>) -> T) -> T {
        let mut router = Router::new();
        router
            .insert("/rustfs/admin/v3/group/{group}", ())
            .expect("route should insert");

        let matched = router.at(path).expect("route should match");
        f(&matched.params)
    }

    #[test]
    fn decode_delete_group_name_percent_decodes_path_segment() {
        let group = with_delete_group_params("/rustfs/admin/v3/group/dev%2Bops%20team", |params| {
            decode_delete_group_name(params).map(|group| group.into_owned())
        })
        .expect("encoded group name should decode");

        assert_eq!(group, "dev+ops team");
    }

    #[test]
    fn decode_delete_group_name_rejects_invalid_utf8() {
        let err = with_delete_group_params("/rustfs/admin/v3/group/%FF", |params| {
            decode_delete_group_name(params).map(|group| group.into_owned())
        })
        .expect_err("invalid utf-8 should fail");

        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("invalid group name encoding"));
    }

    #[test]
    fn decode_delete_group_name_rejects_blank_name_after_decoding() {
        let err = with_delete_group_params("/rustfs/admin/v3/group/%20", |params| {
            decode_delete_group_name(params).map(|group| group.into_owned())
        })
        .expect_err("blank group should fail");

        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("invalid group name"));
    }

    #[test]
    fn decode_delete_group_name_rejects_path_separator_after_decoding() {
        let err = with_delete_group_params("/rustfs/admin/v3/group/team%2Fops", |params| {
            decode_delete_group_name(params).map(|group| group.into_owned())
        })
        .expect_err("decoded slash should fail");

        assert_eq!(err.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(err.message(), Some("group name contains invalid characters"));
    }

    #[tokio::test]
    async fn group_handlers_keep_their_missing_credentials_response() {
        assert_missing_credentials(&ListGroups {}, Method::GET, "/rustfs/admin/v3/groups").await;
        assert_missing_credentials(&GetGroup {}, Method::GET, "/rustfs/admin/v3/group").await;
        assert_missing_credentials(&DeleteGroup {}, Method::DELETE, "/rustfs/admin/v3/group/dev").await;
        assert_missing_credentials(&SetGroupStatus {}, Method::PUT, "/rustfs/admin/v3/set-group-status").await;
        assert_missing_credentials(&UpdateGroupMembers {}, Method::PUT, "/rustfs/admin/v3/update-group-members").await;
    }

    fn source_block<'a>(production: &'a str, marker: &str) -> &'a str {
        let block = production
            .split_once(marker)
            .unwrap_or_else(|| panic!("{marker} should exist"))
            .1;
        let end = ["\npub struct ", "\nasync fn ", "\npub(crate) async fn ", "\n#[cfg(test)]"]
            .into_iter()
            .filter_map(|boundary| block.find(boundary))
            .min()
            .unwrap_or(block.len());
        &block[..end]
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn group_members_handler_enforces_add_and_remove_permissions() {
        use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, publish_test_app_context};
        use rustfs_iam::store::{Store as _, UserType, object::ObjectStore};
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use rustfs_policy::policy::Policy;
        use std::sync::Arc;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        struct TestKms;
        impl KmsInterface for TestKms {
            fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                Arc::new(rustfs_kms::KmsServiceManager::new())
            }
        }

        let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("initialize IAM");
        for key in [
            "group-adder",
            "group-remover",
            "group-member",
            "group-enabler",
            "group-disabler",
        ] {
            iam.create_user(
                key,
                &AddOrUpdateUserReq {
                    secret_key: "group-user-secret".to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create group test user");
        }
        for (key, allow, deny) in [
            ("group-adder", "admin:AddUserToGroup", "admin:RemoveUserFromGroup"),
            ("group-remover", "admin:RemoveUserFromGroup", "admin:AddUserToGroup"),
            ("group-enabler", "admin:EnableGroup", "admin:DisableGroup"),
            ("group-disabler", "admin:DisableGroup", "admin:EnableGroup"),
        ] {
            let document = serde_json::json!({"Version": "2012-10-17", "Statement": [
                {"Effect": "Allow", "Action": [allow]}, {"Effect": "Deny", "Action": [deny]}
            ]});
            iam.set_policy(
                key,
                Policy::parse_config(&serde_json::to_vec(&document).expect("policy JSON")).expect("parse policy"),
            )
            .await
            .expect("store delegated policy");
            iam.policy_db_set(key, UserType::Reg, false, key)
                .await
                .expect("attach delegated policy");
        }
        iam.add_users_to_group("guardrail", vec!["group-member".to_owned()])
            .await
            .expect("seed protected group");
        let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(Arc::clone(&iam))), Arc::new(TestKms)));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "group-test-root".to_owned(),
            secret_key: "group-root-secret".to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        publish_test_app_context(context);

        // GHSA-8279-3fg8-5gqr: status changes must authorize the selected direction before mutation.
        for (key, status, allowed) in [
            ("group-enabler", "disabled", false),
            ("group-member", "disabled", false),
            ("group-disabler", "disabled", true),
            ("group-disabler", "enabled", false),
            ("group-member", "enabled", false),
            ("group-enabler", "enabled", true),
        ] {
            let before = iam.get_group_description("guardrail").await.expect("read group").status;
            let uri = format!("/rustfs/admin/v3/set-group-status?group=guardrail&status={status}");
            let req = crate::admin::operation::test_support::TestRequest::new(Method::PUT, uri.as_str())
                .credentials(key, "group-user-secret", None)
                .build();
            let result = SetGroupStatus {}.call(req, Params::new()).await;
            let after = iam.get_group_description("guardrail").await.expect("read group").status;
            if allowed {
                result.expect("matching status permission");
                assert_eq!(after, status);
            } else {
                assert_eq!(result.expect_err("wrong status permission").code(), &S3ErrorCode::AccessDenied);
                assert_eq!(after, before);
            }
        }

        for (key, remove, allowed) in [
            ("group-adder", true, false),
            ("group-remover", false, false),
            ("group-remover", true, true),
            ("group-adder", false, true),
        ] {
            let before = iam
                .get_group_description("guardrail")
                .await
                .expect("read original membership")
                .members;
            let req = crate::admin::operation::test_support::TestRequest::new(
                Method::PUT,
                Uri::from_static("/rustfs/admin/v3/update-group-members"),
            )
            .credentials(key, "group-user-secret", None)
            .body(
                serde_json::to_vec(&serde_json::json!({
                    "group": "guardrail", "members": ["group-member"], "groupStatus": "enabled", "isRemove": remove
                }))
                .expect("group update JSON"),
            )
            .build();
            let result = UpdateGroupMembers {}.call(req, Params::new()).await;
            let after = iam
                .get_group_description("guardrail")
                .await
                .expect("read resulting membership")
                .members;
            if allowed {
                result.expect("matching delegated action permits the mutation");
                assert_eq!(after.contains(&"group-member".to_owned()), !remove);
            } else {
                let error = result.expect_err("the opposite action must not authorize the mutation");
                assert_eq!(error.code(), &S3ErrorCode::AccessDenied);
                assert_eq!(after, before, "a rejected mutation must preserve the group");
            }
        }
    }

    #[test]
    fn update_group_members_authorizes_the_decoded_mutation() {
        let source = include_str!("group.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source");
        let handler = source_block(source, "impl Operation for UpdateGroupMembers");
        assert_eq!(handler.matches("authorize_admin_envelope(").count(), 2);
        let decoded = handler
            .find("let args: GroupAddRemove")
            .expect("decode request before choosing action");
        let action = handler
            .find("let action = if args.is_remove")
            .expect("body controls requested action");
        let gate = handler.rfind("authorize_admin_envelope(").expect("mutation authorization");
        assert!(decoded < action && action < gate);
        assert!(handler[action..gate].contains("AdminAction::RemoveUserFromGroupAdminAction"));
        assert!(handler[action..gate].contains("AdminAction::AddUserToGroupAdminAction"));
        for mutation in [".remove_users_from_group(", ".add_users_to_group("] {
            assert!(gate < handler.find(mutation).expect("group mutation"));
        }
    }

    #[test]
    fn group_handlers_use_the_shared_admin_gate_with_their_actions() {
        let production = include_str!("group.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");

        for (handler, action) in [
            ("ListGroups", "ListGroupsAdminAction"),
            ("GetGroup", "GetGroupAdminAction"),
            ("DeleteGroup", "RemoveUserFromGroupAdminAction"),
        ] {
            let block = source_block(production, &format!("impl Operation for {handler}"));
            assert_eq!(
                block.matches("authorize_admin_envelope(").count(),
                1,
                "{handler} must use exactly one shared gate"
            );
            assert_eq!(
                block.matches("Action::AdminAction(").count(),
                1,
                "{handler} must request exactly one admin action"
            );
            assert!(
                block.contains(&format!("AdminAction::{action}")),
                "{handler} must authorize with {action}"
            );
        }

        let status = source_block(production, "impl Operation for SetGroupStatus");
        assert_eq!(status.matches("authorize_admin_envelope(").count(), 1);
        assert_eq!(status.matches("Action::AdminAction(").count(), 1);
        assert!(status.contains("AdminAction::EnableGroupAdminAction"));
        assert!(status.contains("AdminAction::DisableGroupAdminAction"));
        assert!(!production.contains("check_key_valid(get_session_token"));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn update_group_members_rejects_service_account_member_with_method_not_allowed() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface};
        use rustfs_iam::store::{Store as _, object::ObjectStore};
        use rustfs_iam::sys::NewServiceAccountOpts;
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        use std::sync::Arc;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }
        struct TestKms;
        impl KmsInterface for TestKms {
            fn handle(&self) -> Arc<rustfs_kms::KmsServiceManager> {
                Arc::new(rustfs_kms::KmsServiceManager::new())
            }
        }

        const SERVICE_ACCOUNT_KEY: &str = "group-svc-account";
        let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("initialize IAM");
        let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(Arc::clone(&iam))), Arc::new(TestKms)));
        assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
            access_key: "group-sa-root".to_owned(),
            secret_key: "group-sa-root-secret".to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        for key in ["svc-parent-user", "regular-member"] {
            iam.create_user(
                key,
                &AddOrUpdateUserReq {
                    secret_key: "group-user-secret".to_owned(),
                    policy: None,
                    status: AccountStatus::Enabled,
                },
            )
            .await
            .expect("create group test user");
        }
        iam.new_service_account(
            "svc-parent-user",
            None,
            NewServiceAccountOpts {
                access_key: SERVICE_ACCOUNT_KEY.to_owned(),
                secret_key: "group-svc-account-secret".to_owned(),
                ..Default::default()
            },
        )
        .await
        .expect("create service account member fixture");
        iam.add_users_to_group("service-account-guardrail", vec!["regular-member".to_owned()])
            .await
            .expect("seed group with a regular member");

        let expected_members = vec!["regular-member".to_owned()];
        for is_remove in [false, true] {
            let request = TestRequest::new(Method::PUT, Uri::from_static("/rustfs/admin/v3/update-group-members"))
                .credentials("group-sa-root", "group-sa-root-secret", None)
                .body(
                    serde_json::to_vec(&serde_json::json!({
                        "group": "service-account-guardrail",
                        "members": [SERVICE_ACCOUNT_KEY],
                        "groupStatus": "enabled",
                        "isRemove": is_remove
                    }))
                    .expect("serialize group update payload"),
                )
                .build();
            let result = crate::runtime_sources::with_test_global_app_context(Arc::clone(&context), async {
                UpdateGroupMembers {}.call(request, Params::new()).await
            })
            .await;
            let error = result.expect_err("a service-account member must be rejected");
            assert_eq!(error.code(), &S3ErrorCode::MethodNotAllowed, "is_remove={is_remove}");
            assert_eq!(error.status_code(), Some(StatusCode::METHOD_NOT_ALLOWED), "is_remove={is_remove}");
            assert_eq!(
                error.message(),
                Some("can't add service account group-svc-account"),
                "is_remove={is_remove}"
            );
            let members = iam
                .get_group_description("service-account-guardrail")
                .await
                .expect("read group members after rejected update")
                .members;
            assert_eq!(
                members, expected_members,
                "rejected update must leave membership unchanged (is_remove={is_remove})"
            );
        }
    }
}
