// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Group creation, enumeration and authorized membership details for Admin v5.

use super::admin_v5::{read_json_body_with_validated_query, single_node_deployment};
use super::iam_directory_v5::{authorize, member, name, page};
use super::iam_error::iam_error_to_s3_error;
use super::pagination_v5::{parse_query, valid_id};
use super::site_replication::SiteReplicationLifecycleGuard;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{app_context_from_envelope, object_store_from_envelope};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::error::Error as IamError;
use rustfs_iam::sys::{STATUS_DISABLED, STATUS_ENABLED};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

pub(super) struct ListGroupsV5Handler;
pub(super) struct CreateGroupV5Handler;
pub(super) struct GetGroupV5Handler;

// The policy mapping stores "{id}.json" in a single 255-byte path component.
const MAX_IAM_PATH_SEGMENT_BYTES: usize = 255;
const MAX_NEW_GROUP_ID_BYTES: usize = MAX_IAM_PATH_SEGMENT_BYTES - ".json".len();

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateGroupQuery {
    group_id: String,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct CreateGroupRequest {
    #[serde(default)]
    members: Vec<String>,
}

fn create_group_id(query: Option<&str>) -> S3Result<String> {
    let CreateGroupQuery { group_id } = parse_query(query)?;
    if !valid_id(&group_id) || group_id.len() > MAX_NEW_GROUP_ID_BYTES || group_id.chars().any(char::is_whitespace) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(group_id)
}

fn group_members(request: CreateGroupRequest, root: &str) -> S3Result<Vec<String>> {
    request
        .members
        .into_iter()
        .map(|resource| {
            let id = resource
                .strip_prefix("users/")
                .filter(|id| valid_id(id) && id.len() <= MAX_IAM_PATH_SEGMENT_BYTES)
                .ok_or_else(|| s3_error!(InvalidArgument))?;
            if crate::auth::constant_time_eq(root, id) {
                return Err(s3_error!(InvalidArgument));
            }
            Ok(id.to_owned())
        })
        .collect()
}

fn create_error(error: IamError) -> S3Error {
    match error {
        IamError::GroupAlreadyExists => {
            let mut conflict = S3Error::new(S3ErrorCode::Custom("GroupAlreadyExists".into()));
            conflict.set_status_code(StatusCode::CONFLICT);
            conflict
        }
        IamError::IAMActionNotAllowed => s3_error!(InvalidArgument),
        other => iam_error_to_s3_error(other),
    }
}

#[async_trait::async_trait]
impl Operation for CreateGroupV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let iam = authorize(&req, AdminAction::AddUserToGroupAdminAction).await?;
        let store = object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let id = create_group_id(req.uri().query())?;
        let request = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let context = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let root = context
            .action_credentials()
            .get()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let members = group_members(request, &root.access_key)?;

        // The peer protocol merges members into existing groups. Keep this create-only
        // operation local and serialize it with site add, join and removal.
        if !single_node_deployment(&store) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let _lifecycle = SiteReplicationLifecycleGuard::acquire().await?;
        if !single_node_deployment(&store) || !crate::site_replication::site_replication_inactive_on(store).await? {
            return Err(s3_error!(ServiceUnavailable));
        }
        let created = iam.create_group(&id, members).await.map_err(create_error)?;
        // Creating a group does not grant GetGroup or access to its policy bindings.
        owned_json_response(StatusCode::OK, &Group::from_status(&id, &created.status)?)
    }
}

#[derive(Serialize)]
struct Group {
    name: String,
    status: &'static str,
}

impl Group {
    fn from_status(id: &str, status: &str) -> S3Result<Self> {
        let status = match status {
            STATUS_ENABLED => "ENABLED",
            STATUS_DISABLED => "DISABLED",
            _ => return Err(s3_error!(ServiceUnavailable)),
        };
        Ok(Self {
            name: name("groups", id),
            status,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListGroupsResponse {
    groups: Vec<Group>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct GroupDetails {
    #[serde(flatten)]
    group: Group,
    members: Vec<String>,
    member_count: String,
    policies: Vec<String>,
}

#[async_trait::async_trait]
impl Operation for ListGroupsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let iam = authorize(&req, AdminAction::ListGroupsAdminAction).await?;
        let rows = iam
            .group_statuses()
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .into_iter()
            .map(|(id, status)| Group::from_status(&id, &status).map(|group| (id, group)))
            .collect::<S3Result<BTreeMap<_, _>>>()?;
        let (groups, next_page_token) = page(&req, "ListGroups", rows)?;
        owned_json_response(StatusCode::OK, &ListGroupsResponse { groups, next_page_token })
    }
}

#[async_trait::async_trait]
impl Operation for GetGroupV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let iam = authorize(&req, AdminAction::GetGroupAdminAction).await?;
        let id = member(&req, "groups")?;
        let desc = iam.get_group_description(&id).await.map_err(iam_error_to_s3_error)?;
        // GetGroup allows these references, not the corresponding users or
        // policy documents. A group's update timestamp can be its binding time.
        let mut members = desc.members.iter().map(|id| name("users", id)).collect::<Vec<_>>();
        members.sort_unstable();
        members.dedup();
        let mut policies = desc
            .policy
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(|id| name("policies", id))
            .collect::<Vec<_>>();
        policies.sort_unstable();
        policies.dedup();
        owned_json_response(
            StatusCode::OK,
            &GroupDetails {
                group: Group::from_status(&id, &desc.status)?,
                member_count: members.len().to_string(),
                members,
                policies,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn create_group_requires_one_id_and_explicit_user_references() {
        assert_eq!(create_group_id(Some("groupId=team%2B1")).unwrap(), "team+1");
        for query in [
            "",
            "groupId=",
            "groupId=a&groupId=b",
            "groupId=a&requestId=unused",
            "groupId=a%2Fb",
            "groupId=..",
            "groupId=x+y",
        ] {
            assert!(create_group_id(Some(query)).is_err(), "{query}");
        }
        for id in ["a".repeat(250), format!("{}a", "组".repeat(83))] {
            assert_eq!(create_group_id(Some(&format!("groupId={id}"))).unwrap(), id);
        }
        for id in ["a".repeat(251), "a".repeat(256), format!("{}aa", "组".repeat(83))] {
            assert!(create_group_id(Some(&format!("groupId={id}"))).is_err());
        }
        for invalid in [
            r#"{"members":null}"#,
            r#"{"members":[],"members":[]}"#,
            r#"{"status":"DISABLED"}"#,
        ] {
            assert!(serde_json::from_str::<CreateGroupRequest>(invalid).is_err());
        }
        for invalid in ["users/", "users/..", "users/a/b", "groups/a", "users/root", "plain"] {
            let input = CreateGroupRequest {
                members: vec!["users/test".to_owned(), invalid.to_owned()],
            };
            assert!(group_members(input, "root").is_err());
        }
        for length in [255, 256] {
            let input = CreateGroupRequest {
                members: vec![format!("users/{}", "a".repeat(length))],
            };
            assert_eq!(group_members(input, "root").is_ok(), length == 255);
        }
    }

    proptest! {
        #[test]
        fn create_group_selectors_do_not_change_resource_identity(raw in ".{0,300}", user in ".{0,256}") {
            if let Ok(id) = create_group_id(Some(&raw)) {
                prop_assert!(valid_id(&id) && id.len() <= 250 && !id.chars().any(char::is_whitespace));
                let pairs = serde_urlencoded::from_str::<Vec<(String, String)>>(&raw).unwrap();
                prop_assert_eq!(pairs, vec![("groupId".to_owned(), id)]);
            }
            let input = CreateGroupRequest { members: vec![name("users", &user)] };
            let result = group_members(input, "root");
            if valid_id(&user) && user.len() <= 255 && user != "root" {
                prop_assert_eq!(result.unwrap(), vec![user]);
            } else {
                prop_assert!(result.is_err());
            }
        }
    }
}
