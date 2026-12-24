// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Policy enumeration and single-document reads for Admin v5.

use super::iam_directory_v5::{authorize, member, name, page};
use super::iam_error::iam_error_to_s3_error;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::{action::AdminAction, default::DEFAULT_POLICIES};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use serde_json::Value;

pub(super) struct ListPoliciesV5Handler;
pub(super) struct GetPolicyV5Handler;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Policy {
    name: String,
    built_in: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    document: Option<Value>,
}

impl Policy {
    fn summary(id: &str) -> Self {
        Self {
            name: name("policies", id),
            built_in: DEFAULT_POLICIES.iter().any(|(reserved, _)| *reserved == id),
            document: None,
        }
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListPoliciesResponse {
    policies: Vec<Policy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[async_trait::async_trait]
impl Operation for ListPoliciesV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let iam = authorize(&req, AdminAction::ListUserPoliciesAdminAction).await?;
        let rows = iam
            .policy_names()
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .into_iter()
            .map(|id| {
                let row = Policy::summary(&id);
                (id, row)
            })
            .collect();
        let (policies, next_page_token) = page(&req, "ListPolicies", rows)?;
        owned_json_response(
            StatusCode::OK,
            &ListPoliciesResponse {
                policies,
                next_page_token,
            },
        )
    }
}

#[async_trait::async_trait]
impl Operation for GetPolicyV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let iam = authorize(&req, AdminAction::GetPolicyAdminAction).await?;
        let id = member(&req, "policies")?;
        if id.contains(',') {
            return Err(s3_error!(InvalidArgument));
        }
        // Use the same export representation as the existing policy API.
        let info = iam.info_policy(&id).await.map_err(iam_error_to_s3_error)?;
        let policy = Policy {
            document: Some(info.policy),
            ..Policy::summary(&id)
        };
        owned_json_response(StatusCode::OK, &policy)
    }
}
