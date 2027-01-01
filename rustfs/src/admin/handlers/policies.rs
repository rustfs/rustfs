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

pub(super) mod bindings_v5;
pub(super) mod mutations_v5;

use super::iam_error::iam_error_to_s3_error;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::{
    admin::runtime_sources::current_action_credentials,
    admin::{
        auth::authorize_admin_envelope,
        handlers::site_replication::site_replication_iam_change_hook,
        router::{AdminOperation, S3Router},
        utils::{encode_compatible_admin_payload, has_space_be, read_compatible_admin_body},
    },
    server::ADMIN_PREFIX,
};
use futures::future::BoxFuture;
use http::header::{CONTENT_LENGTH, CONTENT_TYPE};
use http::{HeaderMap, StatusCode};
use hyper::Method;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::error::is_err_no_such_user;
use rustfs_iam::store::MappedPolicy;
use rustfs_madmin::{
    GroupPolicyEntities, PolicyEntities, PolicyEntitiesResult, SITE_REPL_API_VERSION, SRIAMItem, SRPolicyMapping,
    UserPolicyEntities,
};
use rustfs_policy::policy::{
    Policy,
    action::{Action, AdminAction},
};
use rustfs_s3_types::{Body, S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_urlencoded::from_bytes;
use std::collections::HashMap;
use time::OffsetDateTime;
use tracing::warn;
use url::form_urlencoded;

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_POLICY: &str = "policy";
const EVENT_ADMIN_POLICY_STATE: &str = "admin_policy_state";

pub fn register_iam_policy_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    for (method, path, operation) in [
        (Method::GET, "/v3/list-canned-policies", AdminOperation(&ListCannedPolicies {})),
        (Method::GET, "/v3/info-canned-policy", AdminOperation(&InfoCannedPolicy {})),
        (Method::PUT, "/v3/add-canned-policy", AdminOperation(&AddCannedPolicy {})),
        (Method::DELETE, "/v3/remove-canned-policy", AdminOperation(&RemoveCannedPolicy {})),
        (Method::PUT, "/v3/set-user-or-group-policy", AdminOperation(&SetPolicyForUserOrGroup {})),
        (Method::PUT, "/v3/set-policy", AdminOperation(&SetPolicyForUserOrGroup {})),
        (Method::POST, "/v3/idp/builtin/policy/attach", AdminOperation(&AttachPolicyBuiltin {})),
        (Method::POST, "/v3/idp/builtin/policy/detach", AdminOperation(&DetachPolicyBuiltin {})),
        (
            Method::GET,
            "/v3/idp/builtin/policy-entities",
            AdminOperation(&ListPolicyEntitiesBuiltin {}),
        ),
    ] {
        r.insert(method, &format!("{ADMIN_PREFIX}{path}"), operation)?;
    }
    Ok(())
}

#[derive(Debug, Deserialize, Default)]
pub struct BucketQuery {
    pub bucket: String,
}

pub struct ListCannedPolicies {}
#[async_trait::async_trait]
impl Operation for ListCannedPolicies {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::ListUserPoliciesAdminAction)]).await?;

        let query = {
            if let Some(query) = req.uri().query() {
                let input: BucketQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                BucketQuery::default()
            }
        };

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let policies = iam_store.list_policies(&query.bucket).await.map_err(|e| {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                bucket = %query.bucket,
                result = "list_failed",
                error = ?e,
                "admin policy state"
            );
            S3Error::with_message(S3ErrorCode::InternalError, e.to_string())
        })?;

        let kvs: HashMap<_, _> = policies
            .into_iter()
            .filter_map(|(name, policy)| policy.to_export_value().ok().map(|document| (name, document)))
            .collect();

        let body = serde_json::to_vec(&kvs).map_err(|e| s3_error!(InternalError, "failed to serialize response: {:?}", e))?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), header))
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct PolicyNameQuery {
    pub name: String,
}

pub(crate) fn validate_policy_name(name: &str) -> S3Result<()> {
    if name.is_empty() {
        return Err(s3_error!(InvalidArgument, "policy name is required"));
    }
    if matches!(name, "." | "..") || name.contains(['/', '\\', '\0']) {
        return Err(s3_error!(InvalidArgument, "policy name contains invalid path characters"));
    }
    if name.contains(',') {
        return Err(s3_error!(InvalidArgument, "policy name contains a comma"));
    }
    if has_space_be(name) {
        return Err(s3_error!(InvalidArgument, "policy name contains spaces"));
    }
    if name.chars().any(char::is_control) {
        return Err(s3_error!(InvalidArgument, "policy name contains control characters"));
    }
    rustfs_iam::store::object::validate_iam_policy_name(name).map_err(|_| s3_error!(InvalidArgument, "invalid policy name"))?;
    Ok(())
}

pub struct AddCannedPolicy {}
#[async_trait::async_trait]
impl Operation for AddCannedPolicy {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::CreatePolicyAdminAction)]).await?;

        let query = {
            if let Some(query) = req.uri().query() {
                let input: PolicyNameQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                PolicyNameQuery::default()
            }
        };

        validate_policy_name(&query.name)?;

        if rustfs_policy::policy::default::DEFAULT_POLICIES
            .iter()
            .any(|(reserved, _)| query.name == *reserved)
        {
            return Err(s3_error!(AccessDenied, "Cannot replace a built-in policy"));
        }

        let mut input = req.take_body();
        let policy_bytes = match input.store_all_limited(MAX_ADMIN_REQUEST_BODY_SIZE).await {
            Ok(b) => b,
            Err(e) => {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_POLICY,
                    event = EVENT_ADMIN_POLICY_STATE,
                    policy = %query.name,
                    result = "body_read_failed",
                    error = ?e,
                    "admin policy state"
                );
                return Err(s3_error!(InvalidRequest, "policy configuration body too large or failed to read"));
            }
        };

        let policy = Policy::parse_config(policy_bytes.as_ref()).map_err(|e| {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                policy = %query.name,
                result = "parse_failed",
                error = ?e,
                "admin policy state"
            );
            S3Error::with_message(S3ErrorCode::InvalidRequest, e.to_string())
        })?;

        if policy.version.is_empty() {
            return Err(s3_error!(InvalidArgument, "policy version is required"));
        }
        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        crate::site_replication::recall_iam_deletions().await;
        let updated_at = iam_store.set_policy(&query.name, policy.clone()).await.map_err(|e| {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                policy = %query.name,
                result = "persist_failed",
                error = ?e,
                "admin policy state"
            );
            S3Error::with_message(S3ErrorCode::InternalError, e.to_string())
        })?;
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let revocation = crate::app::express_usecase::revoke_express_iam_policy_cluster_wide(revocation_context.as_deref()).await;

        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "policy".to_string(),
            name: query.name.clone(),
            policy: Some(
                serde_json::to_value(&policy).map_err(|e| s3_error!(InternalError, "marshal policy failed, e: {:?}", e))?,
            ),
            updated_at: Some(updated_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
        {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                policy = %query.name,
                action = "add_policy",
                result = "site_replication_hook_failed",
                error = ?err,
                "admin policy state"
            );
        }
        revocation?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

pub struct InfoCannedPolicy {}
#[async_trait::async_trait]
impl Operation for InfoCannedPolicy {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::GetPolicyAdminAction)]).await?;

        let query = {
            if let Some(query) = req.uri().query() {
                let input: PolicyNameQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                PolicyNameQuery::default()
            }
        };

        validate_policy_name(&query.name)?;

        let policies = MappedPolicy::new(&query.name).to_slice();
        if policies.len() != 1 {
            return Err(s3_error!(InvalidArgument, "too many policies"));
        }

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let pd = iam_store.info_policy(&query.name).await.map_err(|e| {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                policy = %query.name,
                result = "info_failed",
                error = ?e,
                "admin policy state"
            );
            iam_error_to_s3_error(e)
        })?;

        let body = serde_json::to_vec(&pd).map_err(|e| s3_error!(InternalError, "failed to serialize response: {:?}", e))?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));

        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), header))
    }
}

pub struct RemoveCannedPolicy {}
#[async_trait::async_trait]
impl Operation for RemoveCannedPolicy {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::DeletePolicyAdminAction)]).await?;

        let query = {
            if let Some(query) = req.uri().query() {
                let input: PolicyNameQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                PolicyNameQuery::default()
            }
        };

        validate_policy_name(&query.name)?;

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        let deleted_at = iam_store.delete_policy(&query.name, true).await.map_err(|e| {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                policy = %query.name,
                result = "delete_failed",
                error = ?e,
                "admin policy state"
            );
            S3Error::with_message(S3ErrorCode::InternalError, e.to_string())
        })?;
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let revocation = crate::app::express_usecase::revoke_express_iam_policy_cluster_wide(revocation_context.as_deref()).await;

        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "policy".to_string(),
            name: query.name.clone(),
            updated_at: Some(deleted_at),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
            ..Default::default()
        })
        .await
        {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                policy = %query.name,
                action = "delete_policy",
                result = "site_replication_hook_failed",
                error = ?err,
                "admin policy state"
            );
        }
        revocation?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

#[derive(Debug, Deserialize, Default)]
pub struct SetPolicyForUserOrGroupQuery {
    #[serde(default)]
    #[serde(rename = "policyName", alias = "policy")]
    pub policy_name: String,
    #[serde(rename = "userOrGroup", alias = "user-or-group")]
    pub user_or_group: String,
    #[serde(rename = "isGroup", alias = "is-group")]
    pub is_group: bool,
}

pub struct SetPolicyForUserOrGroup {}
#[async_trait::async_trait]
impl Operation for SetPolicyForUserOrGroup {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.credentials().is_none() {
            return Err(s3_error!(InvalidRequest, "authentication required"));
        }

        authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::AttachPolicyAdminAction)]).await?;

        let query = {
            if let Some(query) = req.uri().query() {
                let input: SetPolicyForUserOrGroupQuery =
                    from_bytes(query.as_bytes()).map_err(|_e| s3_error!(InvalidArgument, "failed to decode query"))?;
                input
            } else {
                SetPolicyForUserOrGroupQuery::default()
            }
        };

        if query.user_or_group.is_empty() {
            return Err(s3_error!(InvalidArgument, "user or group is required"));
        }

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam is not initialized"));
        };

        crate::site_replication::recall_iam_deletions().await;
        let binding_target = iam_store
            .lock_binding_target(&query.user_or_group, query.is_group)
            .await
            .map_err(iam_error_to_s3_error)?;

        if !query.is_group {
            match iam_store.is_temp_user(&query.user_or_group).await {
                Ok((ok, _)) => {
                    if ok {
                        return Err(s3_error!(InvalidArgument, "temp user can't set policy"));
                    }
                }
                Err(err) => {
                    if !is_err_no_such_user(&err) {
                        warn!(
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_POLICY,
                            event = EVENT_ADMIN_POLICY_STATE,
                            target = %query.user_or_group,
                            check = "is_temp_user",
                            result = "target_validation_failed",
                            error = ?err,
                            "admin policy state"
                        );
                        return Err(S3Error::with_message(S3ErrorCode::InternalError, err.to_string()));
                    }
                }
            };

            match iam_store.is_service_account(&query.user_or_group).await {
                Ok((is_service_account, _)) => {
                    if is_service_account {
                        return Err(s3_error!(InvalidArgument, "service account can't set policy"));
                    }
                }
                Err(err) => {
                    if !is_err_no_such_user(&err) {
                        warn!(
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_POLICY,
                            event = EVENT_ADMIN_POLICY_STATE,
                            target = %query.user_or_group,
                            check = "is_service_account",
                            result = "target_validation_failed",
                            error = ?err,
                            "admin policy state"
                        );
                        return Err(S3Error::with_message(S3ErrorCode::InternalError, err.to_string()));
                    }
                }
            };

            let Some(sys_cred) = current_action_credentials() else {
                return Err(s3_error!(InternalError, "failed to load global credentials"));
            };

            if query.user_or_group == sys_cred.access_key {
                return Err(s3_error!(InvalidArgument, "cannot set a policy for the system user"));
            }
        }

        if !query.is_group {
            if iam_store.get_user(&query.user_or_group).await.is_none() {
                return Err(s3_error!(InvalidArgument, "user not found"));
            }
        } else {
            iam_store.get_group_description(&query.user_or_group).await.map_err(|e| {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_POLICY,
                    event = EVENT_ADMIN_POLICY_STATE,
                    target = %query.user_or_group,
                    check = "group_description",
                    result = "target_validation_failed",
                    error = ?e,
                    "admin policy state"
                );
                iam_error_to_s3_error(e)
            })?;
        }

        let updated_at = iam_store
            .policy_db_set(&query.user_or_group, rustfs_iam::store::UserType::Reg, query.is_group, &query.policy_name)
            .await
            .map_err(|e| {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_POLICY,
                    event = EVENT_ADMIN_POLICY_STATE,
                    target = %query.user_or_group,
                    policy = %query.policy_name,
                    is_group = query.is_group,
                    result = "mapping_set_failed",
                    error = ?e,
                    "admin policy state"
                );
                S3Error::with_message(S3ErrorCode::InternalError, e.to_string())
            })?;
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let revocation = if !query.is_group {
            crate::app::express_usecase::revoke_express_principal_cluster_wide(
                revocation_context.as_deref(),
                [query.user_or_group.as_str()],
            )
            .await
        } else if let Ok(desc) = iam_store.get_group_description(&query.user_or_group).await {
            crate::app::express_usecase::revoke_express_principal_cluster_wide(
                revocation_context.as_deref(),
                desc.members.iter().map(String::as_str),
            )
            .await
        } else {
            crate::app::express_usecase::revoke_express_iam_policy_cluster_wide(revocation_context.as_deref()).await
        };

        drop(binding_target);
        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "policy-mapping".to_string(),
            policy_mapping: Some(SRPolicyMapping {
                user_or_group: query.user_or_group.clone(),
                user_type: rustfs_iam::store::sr_wire_user_type(rustfs_iam::store::UserType::Reg, query.is_group),
                is_group: query.is_group,
                policy: query.policy_name.clone(),
                updated_at: Some(updated_at),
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
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                target = %query.user_or_group,
                action = "set_policy_mapping",
                result = "site_replication_hook_failed",
                error = ?err,
                "admin policy state"
            );
        }
        revocation?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, "application/json".parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, "0".parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::empty(), header))
    }
}

#[derive(Debug, Deserialize, Default)]
struct PolicyAssociationReq {
    #[serde(default)]
    policies: Vec<String>,
    #[serde(default)]
    user: String,
    #[serde(default)]
    group: String,
}

#[derive(Debug, Serialize)]
struct PolicyAssociationResp {
    #[serde(rename = "policiesAttached", skip_serializing_if = "Vec::is_empty")]
    policies_attached: Vec<String>,
    #[serde(rename = "policiesDetached", skip_serializing_if = "Vec::is_empty")]
    policies_detached: Vec<String>,
    #[serde(rename = "updatedAt", with = "time::serde::rfc3339")]
    updated_at: OffsetDateTime,
}

#[derive(Debug, Deserialize, Default)]
struct PolicyEntitiesQuery {
    users: Vec<String>,
    groups: Vec<String>,
    policies: Vec<String>,
}

fn split_policy_names(policy_names: &str) -> Vec<String> {
    policy_names
        .split(',')
        .map(str::trim)
        .filter(|name| !name.is_empty())
        .map(ToOwned::to_owned)
        .collect()
}

fn attach_policy_names(existing: &[String], requested: &[String]) -> (Vec<String>, Vec<String>) {
    let mut updated = existing.to_vec();
    let mut attached = Vec::new();

    for policy in requested {
        if updated.iter().any(|current| current == policy) {
            continue;
        }
        updated.push(policy.clone());
        attached.push(policy.clone());
    }

    (updated, attached)
}

fn detach_policy_names(existing: &[String], requested: &[String]) -> (Vec<String>, Vec<String>) {
    let mut detached = Vec::new();
    let updated = existing
        .iter()
        .filter(|policy| {
            let should_detach = requested.iter().any(|requested_policy| requested_policy == *policy);
            if should_detach {
                detached.push((*policy).clone());
            }
            !should_detach
        })
        .cloned()
        .collect();

    (updated, detached)
}

fn validate_policy_association_req(req: &PolicyAssociationReq) -> S3Result<()> {
    if req.policies.is_empty() {
        return Err(s3_error!(InvalidArgument, "no policy names were given"));
    }

    for policy in &req.policies {
        if policy.is_empty() {
            return Err(s3_error!(InvalidArgument, "an empty policy name was given"));
        }

        // Mapped policies are joined with commas, so an association name with a
        // comma or path/whitespace/control characters must be rejected upfront.
        validate_policy_name(policy)?;
    }

    let has_user = !req.user.is_empty();
    let has_group = !req.group.is_empty();

    match (has_user, has_group) {
        (false, false) => Err(s3_error!(InvalidArgument, "no user or group association was given")),
        (true, true) => Err(s3_error!(InvalidArgument, "either a group or a user association must be given, not both")),
        _ => Ok(()),
    }
}

fn parse_policy_entities_query(query: Option<&str>) -> PolicyEntitiesQuery {
    let mut parsed = PolicyEntitiesQuery::default();
    let Some(query) = query else {
        return parsed;
    };

    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        match key.as_ref() {
            "user" => parsed.users.push(value.into_owned()),
            "group" => parsed.groups.push(value.into_owned()),
            "policy" => parsed.policies.push(value.into_owned()),
            _ => {}
        }
    }

    parsed
}

fn split_policy_list(policy_names: Option<&String>) -> Vec<String> {
    policy_names.map_or_else(Vec::new, |names| split_policy_names(names))
}

fn direct_user_policy_names(user_info: &rustfs_madmin::UserInfo) -> Vec<String> {
    split_policy_list(user_info.policy_name.as_ref())
}

fn sorted_group_policy_entities(mut entities: Vec<GroupPolicyEntities>) -> Vec<GroupPolicyEntities> {
    entities.sort_by(|left, right| left.group.cmp(&right.group));
    entities
}

fn build_policy_mappings(
    user_mappings: &[UserPolicyEntities],
    group_mappings: &[GroupPolicyEntities],
    requested_policies: &[String],
) -> Vec<PolicyEntities> {
    let mut policy_map: HashMap<String, PolicyEntities> = HashMap::new();

    for user_mapping in user_mappings {
        for policy in &user_mapping.policies {
            let entry = policy_map.entry(policy.clone()).or_insert_with(|| PolicyEntities {
                policy: policy.clone(),
                ..Default::default()
            });
            entry.users.push(user_mapping.user.clone());
        }
    }

    for group_mapping in group_mappings {
        for policy in &group_mapping.policies {
            let entry = policy_map.entry(policy.clone()).or_insert_with(|| PolicyEntities {
                policy: policy.clone(),
                ..Default::default()
            });
            entry.groups.push(group_mapping.group.clone());
        }
    }

    let mut results: Vec<PolicyEntities> = policy_map
        .into_values()
        .filter_map(|mut mapping| {
            if !requested_policies.is_empty() && !requested_policies.iter().any(|policy| policy == &mapping.policy) {
                return None;
            }
            mapping.users.sort();
            mapping.users.dedup();
            mapping.groups.sort();
            mapping.groups.dedup();
            Some(mapping)
        })
        .collect();
    results.sort_by(|left, right| left.policy.cmp(&right.policy));
    results
}

fn collect_group_policy_mappings<'a>(
    iam_store: &'a std::sync::Arc<rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>>,
    requested_groups: &'a [String],
) -> BoxFuture<'a, S3Result<HashMap<String, GroupPolicyEntities>>> {
    Box::pin(async move {
        let mut mappings = HashMap::new();
        let groups = if requested_groups.is_empty() {
            iam_store
                .list_groups_load()
                .await
                .map_err(|e| S3Error::with_message(S3ErrorCode::InternalError, e.to_string()))?
        } else {
            requested_groups.to_vec()
        };

        for group in groups {
            let group_desc = iam_store.get_group_description(&group).await.map_err(|e| {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_POLICY,
                    event = "policy_group_lookup_failed",
                    group = %group,
                    error = ?e,
                    "Failed to load group policy mapping"
                );
                iam_error_to_s3_error(e)
            })?;
            let policies = split_policy_names(&group_desc.policy);
            if policies.is_empty() {
                continue;
            }
            mappings.insert(group.clone(), GroupPolicyEntities { group, policies });
        }

        Ok(mappings)
    })
}

fn handle_builtin_policy_entities(req: AdminRequest) -> BoxFuture<'static, S3Result<AdminResponse>> {
    Box::pin(async move {
        let cred = authorize_admin_envelope(
            req.envelope(),
            vec![
                Action::AdminAction(AdminAction::ListGroupsAdminAction),
                Action::AdminAction(AdminAction::ListUsersAdminAction),
                Action::AdminAction(AdminAction::ListUserPoliciesAdminAction),
            ],
        )
        .await?;

        let query = parse_policy_entities_query(req.uri().query());

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam not init"));
        };

        let all_group_policy_mappings = collect_group_policy_mappings(&iam_store, &[]).await?;
        let users = iam_store.list_users().await.map_err(|e| {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = "policy_user_list_failed",
                error = ?e,
                "Failed to list users for policy entities"
            );
            S3Error::with_message(S3ErrorCode::InternalError, e.to_string())
        })?;

        let all_user_policy_mappings = users
            .iter()
            .filter_map(|(user, user_info)| {
                let policies = split_policy_list(user_info.policy_name.as_ref());
                if policies.is_empty() {
                    return None;
                }
                Some(UserPolicyEntities {
                    user: user.clone(),
                    policies,
                    member_of_mappings: Vec::new(),
                })
            })
            .collect::<Vec<_>>();

        let user_mappings = if query.users.is_empty() {
            Vec::new()
        } else {
            let mut mappings = Vec::new();
            for user in &query.users {
                let Some(user_info) = users.get(user) else {
                    continue;
                };

                let mut member_of_mappings = user_info
                    .member_of
                    .as_ref()
                    .map(|groups| {
                        groups
                            .iter()
                            .filter_map(|group| all_group_policy_mappings.get(group).cloned())
                            .collect::<Vec<_>>()
                    })
                    .unwrap_or_default();
                member_of_mappings = sorted_group_policy_entities(member_of_mappings);

                let policies = split_policy_list(user_info.policy_name.as_ref());
                if policies.is_empty() && member_of_mappings.is_empty() {
                    continue;
                }

                mappings.push(UserPolicyEntities {
                    user: user.clone(),
                    policies,
                    member_of_mappings,
                });
            }
            mappings.sort_by(|left, right| left.user.cmp(&right.user));
            mappings
        };

        let mut group_mappings = if query.groups.is_empty() {
            Vec::new()
        } else {
            query
                .groups
                .iter()
                .filter_map(|group| all_group_policy_mappings.get(group).cloned())
                .collect::<Vec<_>>()
        };
        group_mappings = sorted_group_policy_entities(group_mappings);

        let policy_mappings = if query.users.is_empty() && query.groups.is_empty() && query.policies.is_empty() {
            build_policy_mappings(
                &all_user_policy_mappings,
                &all_group_policy_mappings.values().cloned().collect::<Vec<_>>(),
                &[],
            )
        } else if !query.policies.is_empty() {
            build_policy_mappings(
                &all_user_policy_mappings,
                &all_group_policy_mappings.values().cloned().collect::<Vec<_>>(),
                &query.policies,
            )
        } else {
            Vec::new()
        };

        let resp = PolicyEntitiesResult {
            timestamp: OffsetDateTime::now_utc(),
            user_mappings,
            group_mappings,
            policy_mappings,
        };

        let req_path = req.uri().path().to_string();
        let body =
            serde_json::to_vec(&resp).map_err(|e| s3_error!(InternalError, "marshal policy entities body failed, e: {:?}", e))?;
        let (body, content_type) = encode_compatible_admin_payload(&req_path, &cred.secret_key, body)?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, content_type.parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, body.len().to_string().parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), header))
    })
}

pub(crate) fn handle_builtin_policy_association(
    req: AdminRequest,
    is_attach: bool,
) -> BoxFuture<'static, S3Result<AdminResponse>> {
    Box::pin(async move {
        let mut req = req;
        let actions = vec![Action::AdminAction(AdminAction::AttachPolicyAdminAction)];
        let cred = authorize_admin_envelope(req.envelope(), actions).await?;

        let req_path = req.uri().path().to_string();
        let body = read_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, &req_path, &cred.secret_key).await?;
        let assoc_req: PolicyAssociationReq = serde_json::from_slice(&body)
            .map_err(|e| s3_error!(InvalidRequest, "unmarshal policy association body failed, e: {:?}", e))?;
        validate_policy_association_req(&assoc_req)?;

        let Ok(iam_store) = crate::admin::runtime_sources::current_ready_iam_handle() else {
            return Err(s3_error!(InternalError, "iam not init"));
        };

        let target = if assoc_req.user.is_empty() {
            &assoc_req.group
        } else {
            &assoc_req.user
        };
        crate::site_replication::recall_iam_deletions().await;
        let binding_target = iam_store
            .lock_binding_target(target, assoc_req.user.is_empty())
            .await
            .map_err(iam_error_to_s3_error)?;
        let (target_name, is_group, existing_policies) = if !assoc_req.user.is_empty() {
            match iam_store.is_temp_user(&assoc_req.user).await {
                Ok((true, _)) => return Err(s3_error!(InvalidArgument, "temp user can't set policy")),
                Ok((false, _)) => {}
                Err(err) => {
                    if !is_err_no_such_user(&err) {
                        warn!(
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_POLICY,
                            event = EVENT_ADMIN_POLICY_STATE,
                            target = %assoc_req.user,
                            check = "is_temp_user",
                            result = "target_validation_failed",
                            error = ?err,
                            "admin policy state"
                        );
                        return Err(S3Error::with_message(S3ErrorCode::InternalError, err.to_string()));
                    }
                }
            }

            match iam_store.is_service_account(&assoc_req.user).await {
                Ok((true, _)) => return Err(s3_error!(InvalidArgument, "service account can't set policy")),
                Ok((false, _)) => {}
                Err(err) => {
                    if !is_err_no_such_user(&err) {
                        warn!(
                            component = LOG_COMPONENT_ADMIN,
                            subsystem = LOG_SUBSYSTEM_POLICY,
                            event = EVENT_ADMIN_POLICY_STATE,
                            target = %assoc_req.user,
                            check = "is_service_account",
                            result = "target_validation_failed",
                            error = ?err,
                            "admin policy state"
                        );
                        return Err(S3Error::with_message(S3ErrorCode::InternalError, err.to_string()));
                    }
                }
            }

            let Some(sys_cred) = current_action_credentials() else {
                return Err(s3_error!(InternalError, "get global action cred failed"));
            };

            if assoc_req.user == sys_cred.access_key {
                return Err(s3_error!(InvalidArgument, "can't set policy for system user"));
            }

            if iam_store.get_user(&assoc_req.user).await.is_none() {
                return Err(s3_error!(InvalidArgument, "user not exist"));
            }

            let user_info = iam_store.get_user_info(&assoc_req.user).await.map_err(|e| {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_POLICY,
                    event = EVENT_ADMIN_POLICY_STATE,
                    target = %assoc_req.user,
                    result = "user_info_failed",
                    error = ?e,
                    "admin policy state"
                );
                iam_error_to_s3_error(e)
            })?;

            (assoc_req.user, false, direct_user_policy_names(&user_info))
        } else {
            let group_desc = iam_store.get_group_description(&assoc_req.group).await.map_err(|e| {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_POLICY,
                    event = EVENT_ADMIN_POLICY_STATE,
                    group = %assoc_req.group,
                    result = "group_lookup_failed",
                    error = ?e,
                    "admin policy state"
                );
                iam_error_to_s3_error(e)
            })?;

            (assoc_req.group, true, split_policy_names(&group_desc.policy))
        };

        let (updated_policies, changed_policies) = if is_attach {
            attach_policy_names(&existing_policies, &assoc_req.policies)
        } else {
            detach_policy_names(&existing_policies, &assoc_req.policies)
        };

        let updated_at = iam_store
            .policy_db_set(&target_name, rustfs_iam::store::UserType::Reg, is_group, &updated_policies.join(","))
            .await
            .map_err(|e| {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_POLICY,
                    event = EVENT_ADMIN_POLICY_STATE,
                    target = %target_name,
                    policy_count = updated_policies.len(),
                    is_group,
                    result = "mapping_set_failed",
                    error = ?e,
                    "admin policy state"
                );
                S3Error::with_message(S3ErrorCode::InternalError, e.to_string())
            })?;
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());
        let revocation = if !is_group {
            crate::app::express_usecase::revoke_express_principal_cluster_wide(
                revocation_context.as_deref(),
                [target_name.as_str()],
            )
            .await
        } else if let Ok(desc) = iam_store.get_group_description(&target_name).await {
            crate::app::express_usecase::revoke_express_principal_cluster_wide(
                revocation_context.as_deref(),
                desc.members.iter().map(String::as_str),
            )
            .await
        } else {
            crate::app::express_usecase::revoke_express_iam_policy_cluster_wide(revocation_context.as_deref()).await
        };

        drop(binding_target);
        if let Err(err) = site_replication_iam_change_hook(SRIAMItem {
            r#type: "policy-mapping".to_string(),
            policy_mapping: Some(SRPolicyMapping {
                user_or_group: target_name.clone(),
                user_type: rustfs_iam::store::sr_wire_user_type(rustfs_iam::store::UserType::Reg, is_group),
                is_group,
                policy: updated_policies.join(","),
                updated_at: Some(updated_at),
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
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_POLICY,
                event = EVENT_ADMIN_POLICY_STATE,
                target = %target_name,
                action = if is_attach { "attach_policy" } else { "detach_policy" },
                result = "site_replication_hook_failed",
                error = ?err,
                "admin policy state"
            );
        }
        revocation?;

        let policies_attached = if is_attach { changed_policies.clone() } else { Vec::new() };
        let policies_detached = if is_attach { Vec::new() } else { changed_policies };

        let resp = PolicyAssociationResp {
            policies_attached,
            policies_detached,
            updated_at,
        };

        let body = serde_json::to_vec(&resp).map_err(|e| s3_error!(InternalError, "marshal body failed, e: {:?}", e))?;
        let (body, content_type) = encode_compatible_admin_payload(&req_path, &cred.secret_key, body)?;

        let mut header = HeaderMap::new();
        header.insert(CONTENT_TYPE, content_type.parse().expect("valid header value"));
        header.insert(CONTENT_LENGTH, body.len().to_string().parse().expect("valid header value"));
        Ok(AdminResponse::with_headers(StatusCode::OK, Body::from(body), header))
    })
}

pub struct AttachPolicyBuiltin {}
#[async_trait::async_trait]
impl Operation for AttachPolicyBuiltin {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        handle_builtin_policy_association(req, true).await
    }
}

pub struct DetachPolicyBuiltin {}
#[async_trait::async_trait]
impl Operation for DetachPolicyBuiltin {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        handle_builtin_policy_association(req, false).await
    }
}

pub struct ListPolicyEntitiesBuiltin {}
#[async_trait::async_trait]
impl Operation for ListPolicyEntitiesBuiltin {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        handle_builtin_policy_entities(req).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::operation::test_support::TestRequest;
    use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface};
    use http::Uri;
    use rustfs_credentials::Credentials;
    use rustfs_iam::store::UserType;
    use rustfs_iam::store::object::ObjectStore;
    use rustfs_iam::sys::{IamSys, NewServiceAccountOpts};
    use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq, UserInfo};
    use std::sync::Arc;

    #[tokio::test]
    #[serial_test::serial]
    async fn ghsa_8vh3_add_canned_policy_reserves_builtin_names() {
        use crate::admin::operation::test_support::TestRequest;
        let context = crate::app::gating_test_env::shared_gating_ambient().await;
        if context.action_credentials().get().is_none() {
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "policy-test-root".to_owned(),
                secret_key: "policy-test-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
        }
        let root = context.action_credentials().get().expect("owner credentials");
        let iam = context.iam().handle();
        let put = |name: &str, effect: &str| {
            let document = serde_json::json!({
                "Version":"2012-10-17",
                "Statement":[{"Effect":effect,"Action":"s3:GetObject","Resource":"arn:aws:s3:::example/*"}]
            });
            TestRequest::new(Method::PUT, format!("/rustfs/admin/v3/add-canned-policy?name={name}"))
                .credentials(&root.access_key, &root.secret_key, None)
                .body(serde_json::to_vec(&document).expect("policy JSON"))
                .build()
        };
        for (name, _) in rustfs_policy::policy::default::DEFAULT_POLICIES.iter() {
            let before = iam.get_policy_doc(name).await.expect("built-in policy");
            let err = AddCannedPolicy {}
                .call(put(name, "Deny"), Params::new())
                .await
                .expect_err("reserved name");
            assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
            let after = iam.get_policy_doc(name).await.expect("unchanged policy");
            assert_eq!(
                serde_json::to_value(&before).expect("before"),
                serde_json::to_value(&after).expect("after")
            );
        }
        let custom = format!("custom-{}", uuid::Uuid::new_v4());
        for effect in ["Allow", "Deny"] {
            AddCannedPolicy {}
                .call(put(&custom, effect), Params::new())
                .await
                .expect("custom policy write");
            let stored = iam.get_policy_doc(&custom).await.expect("custom policy");
            assert_eq!(stored.policy.to_export_value().expect("export")["Statement"][0]["Effect"], effect);
        }
    }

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
            .expect_err("an IAM policy request without credentials must fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert_eq!(err.message(), Some("authentication required"));
    }

    #[test]
    fn set_policy_query_supports_external_parameter_names() {
        let query: SetPolicyForUserOrGroupQuery =
            serde_urlencoded::from_str("policy=readwrite&user-or-group=test-user&is-group=true").expect("query should parse");

        assert_eq!(query.policy_name, "readwrite");
        assert_eq!(query.user_or_group, "test-user");
        assert!(query.is_group);
    }

    #[test]
    fn set_policy_query_supports_rustfs_parameter_names() {
        let query: SetPolicyForUserOrGroupQuery =
            serde_urlencoded::from_str("policyName=readwrite&userOrGroup=test-user&isGroup=false").expect("query should parse");

        assert_eq!(query.policy_name, "readwrite");
        assert_eq!(query.user_or_group, "test-user");
        assert!(!query.is_group);
    }

    #[test]
    fn set_policy_query_allows_missing_policy_name_for_policy_removal() {
        let query: SetPolicyForUserOrGroupQuery =
            serde_urlencoded::from_str("userOrGroup=test-group&isGroup=true").expect("query should parse");

        assert!(query.policy_name.is_empty());
        assert_eq!(query.user_or_group, "test-group");
        assert!(query.is_group);
    }

    #[test]
    fn ghsa_v9wq_policy_name_validation_rejects_traversal_and_separators() {
        for name in [
            "",
            ".",
            "..",
            "../policies/readwrite",
            "./readwrite",
            "readwrite/",
            "/readwrite",
            "policies/readwrite",
            "..\\policies\\readwrite",
            ".\\readwrite",
            "readwrite\\",
            "policy\0name",
            "policy,name",
            "policy name",
            "policy\tname",
            "policy\r\nname",
            "policy\x7fname",
        ] {
            let err = validate_policy_name(name).expect_err("invalid policy name must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "policy name {name:?}");
            let assoc_err = validate_policy_association_req(&PolicyAssociationReq {
                policies: vec![name.to_string()],
                user: "user-a".to_string(),
                group: String::new(),
            })
            .expect_err("invalid policy association name must be rejected");
            assert_eq!(assoc_err.code(), &S3ErrorCode::InvalidArgument, "association policy name {name:?}");
        }
        for name in ["custom-policy", "team.policy_1", "KMSKeyUser", "policy+1=2@org"] {
            validate_policy_name(name).unwrap_or_else(|err| panic!("valid policy name {name:?} rejected: {err}"));
        }
    }

    #[test]
    fn policy_association_req_requires_exactly_one_target() {
        let err = validate_policy_association_req(&PolicyAssociationReq {
            policies: vec!["readonly".to_string()],
            user: "user-a".to_string(),
            group: "group-a".to_string(),
        })
        .expect_err("request should be invalid");

        assert_eq!(*err.code(), rustfs_s3_types::S3ErrorCode::InvalidArgument);
    }

    #[test]
    fn policy_association_req_rejects_policy_names_with_separators() {
        for policy in [
            "readonly,consoleAdmin",
            "readonly, consoleAdmin",
            "readonly consoleAdmin",
            "readonly\tadmin",
            "readonly\nadmin",
            "readonly\0admin",
        ] {
            let err = validate_policy_association_req(&PolicyAssociationReq {
                policies: vec![policy.to_string()],
                user: "user-a".to_string(),
                group: String::new(),
            })
            .expect_err("a policy association name with separators must be rejected");
            assert_eq!(*err.code(), rustfs_s3_types::S3ErrorCode::InvalidArgument, "policy name {policy:?}");
        }

        validate_policy_association_req(&PolicyAssociationReq {
            policies: vec!["readonly".to_string(), "consoleAdmin".to_string()],
            user: "user-a".to_string(),
            group: String::new(),
        })
        .expect("separate valid policy names remain accepted");
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn policy_association_rejects_comma_separated_policy_names_without_attaching() {
        use crate::admin::operation::test_support::TestRequest;

        let context = crate::app::gating_test_env::shared_gating_ambient().await;
        if context.action_credentials().get().is_none() {
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: "policy-association-test-root".to_owned(),
                secret_key: "policy-association-test-secret".to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
        }
        let root = context.action_credentials().get().expect("owner credentials");
        let iam = context.iam().handle();
        let user = format!("policy-association-{}", uuid::Uuid::new_v4());
        iam.create_user(
            &user,
            &rustfs_madmin::AddOrUpdateUserReq {
                secret_key: "policy-association-secret-1234".to_owned(),
                policy: None,
                status: rustfs_madmin::AccountStatus::Enabled,
            },
        )
        .await
        .expect("create policy association test user");

        for operation in ["attach", "detach"] {
            let body = serde_json::to_vec(&serde_json::json!({
                "policies": ["readonly,consoleAdmin"],
                "user": user,
            }))
            .expect("serialize policy association request");
            let req = TestRequest::new(Method::POST, format!("/rustfs/admin/v3/idp/builtin/policy/{operation}").as_str())
                .credentials(&root.access_key, &root.secret_key, None)
                .body(body)
                .build();
            let err = handle_builtin_policy_association(req, operation == "attach")
                .await
                .expect_err("comma-separated association names must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::InvalidArgument, "{operation}");
        }

        let info = iam.get_user_info(&user).await.expect("policy association test user info");
        assert_eq!(info.policy_name, None, "rejected association must not attach any policy to the user");
    }

    #[test]
    fn attach_policy_names_appends_only_missing_values() {
        let existing = vec!["readonly".to_string()];
        let requested = vec!["readonly".to_string(), "writeonly".to_string()];

        let (updated, attached) = attach_policy_names(&existing, &requested);

        assert_eq!(updated, vec!["readonly".to_string(), "writeonly".to_string()]);
        assert_eq!(attached, vec!["writeonly".to_string()]);
    }

    #[test]
    fn detach_policy_names_removes_only_requested_values() {
        let existing = vec!["readonly".to_string(), "writeonly".to_string()];
        let requested = vec!["writeonly".to_string(), "missing".to_string()];

        let (updated, detached) = detach_policy_names(&existing, &requested);

        assert_eq!(updated, vec!["readonly".to_string()]);
        assert_eq!(detached, vec!["writeonly".to_string()]);
    }

    #[test]
    fn policy_entities_query_supports_repeated_external_parameters() {
        let query = parse_policy_entities_query(Some("user=alice&user=bob&group=ops&policy=readonly&policy=writeonly"));

        assert_eq!(query.users, vec!["alice".to_string(), "bob".to_string()]);
        assert_eq!(query.groups, vec!["ops".to_string()]);
        assert_eq!(query.policies, vec!["readonly".to_string(), "writeonly".to_string()]);
    }

    #[test]
    fn build_policy_mappings_indexes_users_and_groups() {
        let user_mappings = vec![UserPolicyEntities {
            user: "alice".to_string(),
            policies: vec!["readonly".to_string()],
            member_of_mappings: Vec::new(),
        }];
        let group_mappings = vec![GroupPolicyEntities {
            group: "ops".to_string(),
            policies: vec!["readonly".to_string(), "writeonly".to_string()],
        }];

        let mappings = build_policy_mappings(&user_mappings, &group_mappings, &[]);

        assert_eq!(mappings.len(), 2);
        assert_eq!(mappings[0].policy, "readonly");
        assert_eq!(mappings[0].users, vec!["alice".to_string()]);
        assert_eq!(mappings[0].groups, vec!["ops".to_string()]);
        assert_eq!(mappings[1].policy, "writeonly");
        assert_eq!(mappings[1].groups, vec!["ops".to_string()]);
    }

    #[test]
    fn direct_user_policy_names_only_reads_direct_mapping() {
        let user_info = UserInfo {
            policy_name: Some("readonly,writeonly".to_string()),
            member_of: Some(vec!["disabled-group".to_string()]),
            ..Default::default()
        };

        assert_eq!(
            direct_user_policy_names(&user_info),
            vec!["readonly".to_string(), "writeonly".to_string()]
        );
    }

    #[tokio::test]
    async fn policy_handlers_keep_their_missing_credentials_response() {
        assert_missing_credentials(&ListCannedPolicies {}, Method::GET, "/rustfs/admin/v3/list-canned-policies").await;
        assert_missing_credentials(&AddCannedPolicy {}, Method::PUT, "/rustfs/admin/v3/add-canned-policy").await;
        assert_missing_credentials(&InfoCannedPolicy {}, Method::GET, "/rustfs/admin/v3/info-canned-policy").await;
        assert_missing_credentials(&RemoveCannedPolicy {}, Method::DELETE, "/rustfs/admin/v3/remove-canned-policy").await;
        assert_missing_credentials(&SetPolicyForUserOrGroup {}, Method::PUT, "/rustfs/admin/v3/set-user-or-group-policy").await;

        for result in [
            handle_builtin_policy_entities(credential_less_request(Method::GET, "/rustfs/admin/v3/idp/builtin/policy-entities"))
                .await,
            handle_builtin_policy_association(
                credential_less_request(Method::POST, "/rustfs/admin/v3/idp/builtin/policy-association"),
                true,
            )
            .await,
        ] {
            let err = result.expect_err("the shared gate must reject missing credentials");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            assert_eq!(err.message(), Some("get cred failed"));
        }
    }

    fn source_block<'a>(production: &'a str, marker: &str) -> &'a str {
        let block = production
            .split_once(marker)
            .unwrap_or_else(|| panic!("{marker} should exist"))
            .1;
        let end = [
            "\npub struct ",
            "\nfn ",
            "\npub(crate) fn ",
            "\nasync fn ",
            "\npub(crate) async fn ",
            "\n#[cfg(test)]",
        ]
        .into_iter()
        .filter_map(|boundary| block.find(boundary))
        .min()
        .unwrap_or(block.len());
        &block[..end]
    }

    fn assert_shared_gate_wiring(block: &str, item: &str, actions: &[&str], binds_credentials: bool) {
        assert_eq!(
            block.matches("authorize_admin_envelope(").count(),
            1,
            "{item} must use exactly one shared gate"
        );
        assert_eq!(
            block.matches("Action::AdminAction(").count(),
            actions.len(),
            "{item} must preserve its exact action-vector length"
        );
        for action in actions {
            assert!(block.contains(&format!("AdminAction::{action}")), "{item} must authorize with {action}");
        }
        assert_eq!(
            block.contains("let cred = authorize_admin_envelope("),
            binds_credentials,
            "{item} credential binding must match its payload-processing contract"
        );
    }

    #[test]
    fn policy_handlers_use_the_shared_admin_gate_with_their_actions() {
        let production = include_str!("policies.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");

        for (handler, action) in [
            ("ListCannedPolicies", "ListUserPoliciesAdminAction"),
            ("AddCannedPolicy", "CreatePolicyAdminAction"),
            ("InfoCannedPolicy", "GetPolicyAdminAction"),
            ("RemoveCannedPolicy", "DeletePolicyAdminAction"),
            ("SetPolicyForUserOrGroup", "AttachPolicyAdminAction"),
        ] {
            let block = source_block(production, &format!("impl Operation for {handler}"));
            assert_shared_gate_wiring(block, handler, &[action], false);
        }

        let entities = source_block(production, "fn handle_builtin_policy_entities");
        assert_shared_gate_wiring(
            entities,
            "handle_builtin_policy_entities",
            &["ListGroupsAdminAction", "ListUsersAdminAction", "ListUserPoliciesAdminAction"],
            true,
        );

        let association = source_block(production, "pub(crate) fn handle_builtin_policy_association");
        assert_shared_gate_wiring(association, "handle_builtin_policy_association", &["AttachPolicyAdminAction"], true);

        assert!(!production.contains("check_key_valid(get_session_token"));
    }

    #[test]
    fn info_canned_policy_maps_iam_errors_to_s3_errors() {
        let production = include_str!("policies.rs")
            .split("\n#[cfg(test)]\n")
            .next()
            .expect("production source must precede tests");
        let body = source_block(production, "impl Operation for InfoCannedPolicy");

        let lookup = body
            .find("info_policy(")
            .expect("InfoCannedPolicy should look the policy up through the IAM store");
        let tail = &body[lookup..];
        let end = tail.find("?;").unwrap_or(tail.len());

        assert!(
            tail[..end].contains("iam_error_to_s3_error(e)"),
            "a missing policy must map through iam_error_to_s3_error (404 NoSuchResource) instead of 500 InternalError"
        );
    }

    struct TestReadyIam(Arc<IamSys<ObjectStore>>);

    impl IamInterface for TestReadyIam {
        fn handle(&self) -> Arc<IamSys<ObjectStore>> {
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

    struct ServiceAccountAdminFixture {
        _directory: tempfile::TempDir,
        _paths: Vec<Vec<std::path::PathBuf>>,
        context: Arc<AppContext>,
        iam: Arc<IamSys<ObjectStore>>,
    }

    async fn service_account_admin_fixture(
        root_access_key: &str,
        root_secret_key: &str,
        parent_user: &str,
        service_account_access_key: &str,
        service_account_secret_key: &str,
    ) -> ServiceAccountAdminFixture {
        use rustfs_iam::store::Store as _;

        let (directory, paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("initialize IAM");
        let context = Arc::new(AppContext::new(store, Arc::new(TestReadyIam(Arc::clone(&iam))), Arc::new(TestKms)));
        assert!(context.publish_action_credentials(Credentials {
            access_key: root_access_key.to_owned(),
            secret_key: root_secret_key.to_owned(),
            status: "on".to_owned(),
            ..Default::default()
        }));
        iam.create_user(
            parent_user,
            &AddOrUpdateUserReq {
                secret_key: "parent-user-secret".to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create service-account parent user");
        iam.new_service_account(
            parent_user,
            None,
            NewServiceAccountOpts {
                access_key: service_account_access_key.to_owned(),
                secret_key: service_account_secret_key.to_owned(),
                ..Default::default()
            },
        )
        .await
        .expect("create service account");

        ServiceAccountAdminFixture {
            _directory: directory,
            _paths: paths,
            context,
            iam,
        }
    }

    async fn search_policy_bindings(request: AdminRequest) -> S3Result<serde_json::Value> {
        let response = bindings_v5::SearchPolicyBindingsV5Handler
            .call(request, Params::new())
            .await?;
        let (status, _, mut body) = response.into_parts();
        assert_eq!(status, StatusCode::OK);
        Ok(serde_json::from_slice(&body.store_all_limited(8192).await.unwrap()).unwrap())
    }

    #[test]
    #[serial_test::serial]
    fn policy_binding_changes_are_scoped_versioned_and_replay_only_with_current_grants() {
        use crate::admin::runtime_sources::ServerContextSlot;
        use bindings_v5::edit::{AttachPoliciesV5Handler, DetachPoliciesV5Handler, ReplacePolicyBindingsV5Handler};
        use serde_json::{Value, json};

        async fn body(response: S3Result<AdminResponse>) -> Value {
            let (status, _, mut payload) = response.unwrap().into_parts();
            assert_eq!(status, StatusCode::OK);
            serde_json::from_slice(&payload.store_all_limited(8192).await.unwrap()).unwrap()
        }

        crate::app::gating_test_env::run_large_stack_test("policy-assignment", || async {
            let caller = "binding-editor";
            let fixture =
                service_account_admin_fixture("binding-owner", "owner-fixture", caller, "binding-child", "child-fixture-secret")
                    .await;
            let iam = &fixture.iam;
            let slot = ServerContextSlot::new();
            assert!(slot.install(Arc::clone(&fixture.context)));
            let local = "binding-target";
            iam.create_user(
                local,
                &AddOrUpdateUserReq {
                    secret_key: "target-fixture-secret".into(),
                    status: AccountStatus::Enabled,
                    policy: None,
                },
            )
            .await
            .unwrap();
            iam.create_group("team", vec![local.into()]).await.unwrap();
            iam.create_group("empty", vec![]).await.unwrap();
            iam.policy_db_set("team", UserType::Reg, true, "readwrite").await.unwrap();
            for (id, action) in [
                ("list-users", "admin:ListUsers"),
                ("list-groups", "admin:ListGroups"),
                ("list-mappings", "admin:ListUserPolicies"),
                ("attach", "admin:AttachUserOrGroupPolicy"),
            ] {
                let doc = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":action,"Resource":"*"}]});
                iam.set_policy(id, Policy::parse_config(doc.to_string().as_bytes()).unwrap())
                    .await
                    .unwrap();
            }
            let request = |verb: &str, value: &Value| {
                TestRequest::new(Method::POST, format!("/rustfs/admin/v5/policyBindings:{verb}"))
                    .header("host", "admin.test")
                    .header("content-type", "application/json")
                    .credentials(caller, "parent-user-secret", None)
                    .extension(slot.clone())
                    .body(serde_json::to_vec(value).unwrap())
                    .build()
            };
            let selection =
                json!({"principals":["users/binding-target", "groups/empty", "users/binding-child", "users/missing"]});
            let search = || search_policy_bindings(request("search", &selection));
            iam.policy_db_set(caller, UserType::Reg, false, "list-mappings")
                .await
                .unwrap();
            assert_eq!(search().await.unwrap(), json!({"policyBindings":[]}));
            iam.policy_db_set(caller, UserType::Reg, false, "list-groups").await.unwrap();
            let groups = search().await.unwrap();
            assert_eq!(groups["policyBindings"].as_array().unwrap().len(), 1);
            assert_eq!(groups["policyBindings"][0]["principal"], "groups/empty");
            iam.policy_db_set(caller, UserType::Reg, false, "list-users").await.unwrap();
            let users = search().await.unwrap();
            assert_eq!(users["policyBindings"].as_array().unwrap().len(), 1);
            let first = &users["policyBindings"][0];
            assert_eq!(first["principal"], "users/binding-target");
            assert_eq!(first["policies"], json!([]));
            let input = json!({"principal":first["principal"],"policies":["policies/readonly"],"etag":first["etag"],"requestId":uuid::Uuid::new_v4()});
            let attach = || AttachPoliciesV5Handler.call(request("attach", &input), Params::new());
            assert_eq!(attach().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
            iam.policy_db_set(caller, UserType::Reg, false, "attach").await.unwrap();
            let (left, right) = tokio::join!(attach(), attach());
            let result = body(left).await;
            assert_eq!(result, body(right).await);
            assert_eq!(result["policies"], json!(["policies/readonly"]));
            assert_ne!(first["etag"], result["etag"]);
            let mut conflicting = input.clone();
            conflicting["policies"] = json!(["policies/writeonly"]);
            assert_eq!(
                AttachPoliciesV5Handler
                    .call(request("attach", &conflicting), Params::new())
                    .await
                    .unwrap_err()
                    .code()
                    .as_str(),
                "RequestIdReused"
            );
            let change = |policy: &str, row: &Value| json!({"principal":row["principal"],"policies":[policy],"etag":row["etag"]});
            let detach = |policy, row| DetachPoliciesV5Handler.call(request("detach", &change(policy, row)), Params::new());
            assert_eq!(body(detach("policies/readwrite", &result).await).await, result);
            assert_eq!(iam.get_group_description("team").await.unwrap().policy, "readwrite");
            let detached = body(detach("policies/readonly", &result).await).await;
            assert_eq!(detached["policies"], json!([]));
            assert_ne!(detached["etag"], first["etag"]);
            assert_eq!(detach("policies/readonly", &result).await.unwrap_err().code().as_str(), "EtagMismatch");
            let replace = |value: &Value| ReplacePolicyBindingsV5Handler.call(request("replace", value), Params::new());
            let mut next = change("policies/writeonly", &detached);
            let updated = body(replace(&next).await).await;
            assert_eq!(updated["policies"], json!(["policies/writeonly"]));
            next["policies"] = json!([]);
            next["etag"] = updated["etag"].clone();
            iam.policy_db_set(local, UserType::Reg, false, "writeonly").await.unwrap();
            assert_eq!(replace(&next).await.unwrap_err().code().as_str(), "EtagMismatch");
            iam.policy_db_set(caller, UserType::Reg, false, "list-users").await.unwrap();
            assert_eq!(attach().await.unwrap_err().status_code(), Some(StatusCode::FORBIDDEN));
            let fresh = search().await.unwrap();
            next["etag"] = fresh["policyBindings"][0]["etag"].clone();
            iam.policy_db_set(caller, UserType::Reg, false, "attach").await.unwrap();
            assert_eq!(body(replace(&next).await).await["policies"], json!([]));
            assert_eq!(body(attach().await).await, result);
            assert!(iam.get_mapped_policy_record(local, UserType::Reg, false).await.is_none());
        });
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn search_policy_bindings_only_lists_direct_local_rows_and_rechecks_each_page() {
        use crate::admin::runtime_sources::ServerContextSlot;
        use serde_json::{Value, json};

        let fixture = service_account_admin_fixture(
            "binding-root",
            "binding-root-secret",
            "binding-user",
            "binding-service",
            "binding-service-secret",
        )
        .await;
        let iam = &fixture.iam;
        iam.create_group("team", vec!["binding-user".into()]).await.unwrap();
        for (name, kind, group, policy) in [
            ("binding-user", UserType::Reg, false, "writeonly,readonly"),
            ("binding-user", UserType::Sts, false, "readwrite"),
            ("binding-federated", UserType::Sts, false, "readwrite"),
            ("binding-service", UserType::Reg, false, "readwrite"),
            ("missing-user", UserType::Reg, false, "readwrite"),
            ("missing-group", UserType::Reg, true, "readwrite"),
            ("team", UserType::Reg, true, "readwrite"),
        ] {
            iam.policy_db_set(name, kind, group, policy).await.unwrap();
        }
        let slot = ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&fixture.context)));
        let request = |root, body: Value| {
            let (key, secret) = if root {
                ("binding-root", "binding-root-secret")
            } else {
                ("binding-user", "parent-user-secret")
            };
            TestRequest::new(Method::POST, "/rustfs/admin/v5/policyBindings:search")
                .header("host", "admin.test")
                .header("content-type", "application/json")
                .credentials(key, secret, None)
                .extension(slot.clone())
                .body(serde_json::to_vec(&body).unwrap())
                .build()
        };
        let all = search_policy_bindings(request(true, json!({}))).await.unwrap();
        let rows = all["policyBindings"].as_array().unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0]["principal"], "groups/team");
        assert_eq!(rows[0]["policies"], json!(["policies/readwrite"]));
        assert_eq!(rows[1]["principal"], "users/binding-user");
        assert_eq!(rows[1]["policies"], json!(["policies/readonly", "policies/writeonly"]));
        assert!(
            rows.iter()
                .all(|row| row.as_object().unwrap().len() == 3 && row["etag"].as_str().unwrap().len() == 66)
        );
        assert!(all.get("nextPageToken").is_none());
        let filtered = search_policy_bindings(request(true, json!({"policies":["policies/readonly"]})))
            .await
            .unwrap();
        assert_eq!(filtered, json!({"policyBindings":[rows[1]]}));
        let inherited = search_policy_bindings(request(
            true,
            json!({"principals":["users/binding-user"],"policies":["policies/readwrite"]}),
        ))
        .await
        .unwrap();
        assert_eq!(inherited, json!({"policyBindings":[]}));
        for (owner, expected) in [(false, StatusCode::FORBIDDEN), (true, StatusCode::PRECONDITION_FAILED)] {
            let error = search_policy_bindings(request(owner, json!({"provider":"ldap"})))
                .await
                .unwrap_err();
            assert_eq!(error.status_code(), Some(expected));
        }
        let page = search_policy_bindings(request(true, json!({"pageSize":1}))).await.unwrap();
        let token = page["nextPageToken"].as_str().unwrap();
        assert_eq!(page["policyBindings"], json!([rows[0]]));
        let next = search_policy_bindings(request(true, json!({"provider":"builtin","pageToken":token})))
            .await
            .unwrap();
        assert_eq!(next, json!({"policyBindings":[rows[1]]}));
        let changed = json!({"principals":["groups/team","users/binding-user"],"pageToken":token});
        assert!(search_policy_bindings(request(true, changed)).await.is_err());

        for action in ["admin:ListGroups", "admin:ListUsers", "admin:ListUserPolicies"] {
            let document = json!({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":[action],"Resource":["*"]}]});
            iam.set_policy("binding-reader", Policy::parse_config(&serde_json::to_vec(&document).unwrap()).unwrap())
                .await
                .unwrap();
            iam.policy_db_set("binding-user", UserType::Reg, false, "binding-reader")
                .await
                .unwrap();
            let permitted = search_policy_bindings(request(false, json!({"pageSize":1}))).await.unwrap();
            assert_eq!(permitted["policyBindings"], json!([rows[0]]));
            let next = json!({"pageToken":permitted["nextPageToken"]});
            assert!(search_policy_bindings(request(true, next.clone())).await.is_err());
            assert!(search_policy_bindings(request(false, next.clone())).await.is_ok());
            iam.policy_db_set("binding-user", UserType::Reg, false, "readonly")
                .await
                .unwrap();
            let revoked = search_policy_bindings(request(false, next)).await.unwrap_err();
            assert_eq!(revoked.code(), &S3ErrorCode::AccessDenied);
        }
        assert!(
            search_policy_bindings(request(true, json!({"pageToken":token})))
                .await
                .is_err()
        );
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn set_policy_for_user_or_group_rejects_service_account_target() {
        const SERVICE_ACCOUNT_KEY: &str = "svc-account-policy";
        let fixture = service_account_admin_fixture(
            "policy-root-access",
            "policy-root-secret",
            "svc-parent",
            SERVICE_ACCOUNT_KEY,
            "svc-account-policy-secret",
        )
        .await;
        let (is_service_account, _) = fixture
            .iam
            .is_service_account(SERVICE_ACCOUNT_KEY)
            .await
            .expect("service-account fixture lookup");
        assert!(is_service_account, "fixture must cache the target service account");
        fixture
            .iam
            .set_policy(
                "svc-target-policy",
                Policy::parse_config(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
                )
                .expect("parse target policy"),
            )
            .await
            .expect("seed target policy");

        let uri = format!(
            "/rustfs/admin/v3/set-user-or-group-policy?policyName=svc-target-policy&userOrGroup={SERVICE_ACCOUNT_KEY}&isGroup=false"
        );
        let request = TestRequest::new(Method::PUT, uri.as_str())
            .credentials("policy-root-access", "policy-root-secret", None)
            .build();
        let error = crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
            SetPolicyForUserOrGroup {}.call(request, Params::new()).await
        })
        .await
        .expect_err("a service account must not be a policy target");
        assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
        assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST));
        assert_eq!(error.message(), Some("service account can't set policy"));
        assert!(
            fixture
                .iam
                .get_mapped_policy_record(SERVICE_ACCOUNT_KEY, UserType::Reg, false)
                .await
                .is_none(),
            "rejected service-account policy must not write a mapping"
        );
    }

    /// A user was deleted and made again. Only the site state knows that the deletion is ahead of the clock here, and the peers
    /// ignore a policy of the new user that is not later.
    #[test]
    #[serial_test::serial]
    fn an_attached_policy_is_later_than_the_deletion_of_an_earlier_user() {
        use crate::site_replication::{SiteReplicationState, iam_user_deletion_mark_entity, save_site_replication_state};

        crate::app::gating_test_env::run_large_stack_test("attach-after-deletion", || async {
            let (root, secret) = ("recall-root-access", "recall-root-secret");
            let (first, second) = ("recall-set-user", "recall-associated-user");
            let fixture = service_account_admin_fixture(root, secret, first, "recall-service", "recall-service-secret").await;
            let request = AddOrUpdateUserReq {
                secret_key: "recall-user-secret".to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            };
            fixture.iam.create_user(second, &request).await.expect("create user");
            let ahead = time::OffsetDateTime::now_utc() + time::Duration::hours(1);
            let state = SiteReplicationState {
                iam_deletion_marks: [first, second]
                    .map(|user| (iam_user_deletion_mark_entity(user), ahead))
                    .into(),
                ..Default::default()
            };

            crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
                save_site_replication_state(&state).await.expect("seed state");
                let uri =
                    format!("/rustfs/admin/v3/set-user-or-group-policy?policyName=readonly&userOrGroup={first}&isGroup=false");
                let request = TestRequest::new(Method::PUT, uri.as_str())
                    .credentials(root, secret, None)
                    .build();
                SetPolicyForUserOrGroup {}
                    .call(request, Params::new())
                    .await
                    .expect("set policy");
                let body = serde_json::json!({"policies": ["readonly"], "user": second});
                let request = TestRequest::new(Method::POST, Uri::from_static("/rustfs/admin/v3/idp/builtin/policy/attach"))
                    .credentials(root, secret, None)
                    .body(serde_json::to_vec(&body).expect("serialize association"))
                    .build();
                handle_builtin_policy_association(request, true).await.expect("attach policy");
            })
            .await;
            for user in [first, second] {
                let mapping = fixture.iam.get_mapped_policy_record(user, UserType::Reg, false).await;
                let attached_at = mapping.expect("attached policy").update_at;
                assert!(attached_at > ahead, "{user}: {attached_at}");
            }
        });
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn builtin_policy_association_rejects_service_account_target() {
        const SERVICE_ACCOUNT_KEY: &str = "svc-account-builtin";
        let fixture = service_account_admin_fixture(
            "builtin-root-access",
            "builtin-root-secret",
            "svc-parent",
            SERVICE_ACCOUNT_KEY,
            "svc-account-builtin-secret",
        )
        .await;
        for is_attach in [true, false] {
            let request = TestRequest::new(Method::POST, Uri::from_static("/rustfs/admin/v3/idp/builtin/policy-association"))
                .credentials("builtin-root-access", "builtin-root-secret", None)
                .body(
                    serde_json::to_vec(&serde_json::json!({
                        "policies": ["readwrite"],
                        "user": SERVICE_ACCOUNT_KEY,
                    }))
                    .expect("serialize policy association body"),
                )
                .build();
            let result = crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
                handle_builtin_policy_association(request, is_attach).await
            })
            .await;
            let error = result.expect_err("a service account must not receive a builtin policy association");
            assert_eq!(error.code(), &S3ErrorCode::InvalidArgument, "is_attach={is_attach}");
            assert_eq!(error.status_code(), Some(StatusCode::BAD_REQUEST), "is_attach={is_attach}");
            assert_eq!(error.message(), Some("service account can't set policy"), "is_attach={is_attach}");
            assert!(
                fixture
                    .iam
                    .get_mapped_policy_record(SERVICE_ACCOUNT_KEY, UserType::Reg, false)
                    .await
                    .is_none(),
                "rejected builtin association must not write a mapping (is_attach={is_attach})"
            );
        }
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn ghsa_v9wq_add_canned_policy_rejects_traversal_names() {
        const POLICY_BODY: &[u8] =
            br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::*"]}]}"#;
        let fixture = service_account_admin_fixture(
            "v9wq-root-access",
            "v9wq-root-secret",
            "v9wq-parent",
            "v9wq-service-account",
            "v9wq-service-account-secret",
        )
        .await;
        let readwrite_before = fixture.iam.get_policy_doc("readwrite").await.expect("built-in readwrite");
        let request = |method: Method, uri: String, body: Vec<u8>| {
            TestRequest::new(method, uri)
                .credentials("v9wq-root-access", "v9wq-root-secret", None)
                .body(body)
                .build()
        };
        let add = AddCannedPolicy {};
        let info = InfoCannedPolicy {};
        let remove = RemoveCannedPolicy {};
        for encoded_name in [
            "..%2Fpolicies%2Freadwrite",
            ".%2Freadwrite",
            "readwrite%2F",
            "%2Freadwrite",
            "policies%2Freadwrite",
            "..%5Cpolicies%5Creadwrite",
            ".%5Creadwrite",
            "readwrite%5C",
            "readwrite%00",
            "readwrite%2CconsoleAdmin",
            "readwrite%20admin",
            ".",
            "..",
        ] {
            let cases: [(&dyn Operation, Method, String, Vec<u8>); 3] = [
                (
                    &add,
                    Method::PUT,
                    format!("/rustfs/admin/v3/add-canned-policy?name={encoded_name}"),
                    POLICY_BODY.to_vec(),
                ),
                (
                    &info,
                    Method::GET,
                    format!("/rustfs/admin/v3/info-canned-policy?name={encoded_name}"),
                    Vec::new(),
                ),
                (
                    &remove,
                    Method::DELETE,
                    format!("/rustfs/admin/v3/remove-canned-policy?name={encoded_name}"),
                    Vec::new(),
                ),
            ];
            for (operation, method, uri, body) in cases {
                let req = request(method, uri.clone(), body);
                let error = crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
                    operation.call(req, Params::new()).await
                })
                .await
                .expect_err("a traversal or invalid policy name must be rejected");
                assert_eq!(error.code(), &S3ErrorCode::InvalidArgument, "{uri}");
            }
        }

        let policy = Policy::parse_config(POLICY_BODY).expect("parse test policy");
        for raw_name in ["../policies/readwrite", "./readwrite", "readwrite/", r"..\policies\readwrite"] {
            assert!(matches!(
                fixture.iam.set_policy(raw_name, policy.clone()).await,
                Err(rustfs_iam::error::Error::InvalidArgument)
            ));
            assert!(matches!(
                fixture.iam.get_policy_doc(raw_name).await,
                Err(rustfs_iam::error::Error::InvalidArgument)
            ));
            assert!(matches!(
                fixture.iam.delete_policy(raw_name, true).await,
                Err(rustfs_iam::error::Error::InvalidArgument)
            ));
            assert!(!fixture.iam.policy_exists(raw_name).await.expect("policy_exists"));
        }
        assert!(
            !fixture
                .iam
                .policy_exists(r"EXAMPLE\Domain Users")
                .await
                .expect("directory group lookup")
        );

        let valid_put = request(
            Method::PUT,
            "/rustfs/admin/v3/add-canned-policy?name=v9wq-valid-policy".to_string(),
            POLICY_BODY.to_vec(),
        );
        crate::runtime_sources::with_test_global_app_context(Arc::clone(&fixture.context), async {
            add.call(valid_put, Params::new()).await
        })
        .await
        .expect("valid policy name with the same body must succeed");

        let reloaded_docs = fixture.iam.list_policy_docs("").await.expect("reload policy docs");
        assert!(reloaded_docs.contains_key("v9wq-valid-policy"));
        let reloaded_readwrite = reloaded_docs.get("readwrite").expect("reloaded built-in readwrite");
        let expected_readwrite = serde_json::to_value(&readwrite_before.policy).expect("serialize before");
        assert_eq!(
            serde_json::to_value(&reloaded_readwrite.policy).expect("serialize reloaded"),
            expected_readwrite
        );
        let readwrite_after = fixture
            .iam
            .get_policy_doc("readwrite")
            .await
            .expect("built-in readwrite after");
        assert_eq!(
            serde_json::to_value(&readwrite_after.policy).expect("serialize after"),
            expected_readwrite
        );
    }
}
