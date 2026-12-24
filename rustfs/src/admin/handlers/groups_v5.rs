// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Group enumeration and authorized membership details for Admin v5.

use super::iam_directory_v5::{authorize, member, name, page};
use super::iam_error::iam_error_to_s3_error;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_iam::sys::{STATUS_DISABLED, STATUS_ENABLED};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use std::collections::BTreeMap;

pub(super) struct ListGroupsV5Handler;
pub(super) struct GetGroupV5Handler;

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
