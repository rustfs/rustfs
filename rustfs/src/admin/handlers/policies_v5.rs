// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Policy enumeration and single-document reads for Admin v5.

use super::admin_v5::supports_revisioned_writes;
use super::iam_directory_v5::{DirectoryRequest, authorize, member, name, page};
use super::iam_error::iam_error_to_s3_error;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::object_store_from_envelope;
use crate::admin::utils::owned_json_response;
use futures::{StreamExt as _, stream};
use http::StatusCode;
use matchit::Params;
use rustfs_iam::{store::object::ObjectStore, sys::IamSys};
use rustfs_policy::policy::{action::AdminAction, default::DEFAULT_POLICIES};
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use serde_json::Value;
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(super) struct ListPoliciesV5Handler;
pub(super) struct GetPolicyV5Handler;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Policy {
    name: String,
    built_in: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    document: Option<Value>,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
}

pub(super) fn policy_etag(deployment: Uuid, id: &str, revision: [u8; 16]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"policies/");
    digest.update(deployment.as_bytes());
    digest.update(revision);
    digest.update(id.as_bytes());
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

impl Policy {
    async fn with_revision(mut self, iam: &IamSys<ObjectStore>, deployment: Uuid) -> Self {
        if !self.built_in
            && let Some(id) = self.name.strip_prefix("policies/")
            && let Ok((_, Some(revision))) = iam.policy_with_revision(id).await
        {
            self.etag = Some(policy_etag(deployment, id, revision));
        }
        self
    }

    fn summary(id: &str) -> Self {
        Self {
            name: name("policies", id),
            built_in: DEFAULT_POLICIES.iter().any(|(reserved, _)| *reserved == id),
            document: None,
            etag: None,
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
        let directory = DirectoryRequest::resolve(&req).await?;
        directory.require(AdminAction::ListUserPoliciesAdminAction, None).await?;
        let iam = directory.context()?.iam().handle();
        let rows = iam
            .policy_names()
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .into_iter()
            .map(|id| {
                let row = Policy::summary(&id);
                (id, row)
            })
            .collect();
        let (mut policies, next_page_token) = page(&req, "ListPolicies", rows)?;
        let store = directory.context()?.object_store();
        // A principal may delete a policy without being allowed to read its document.
        if supports_revisioned_writes(&store)
            && !directory.disabled("DeletePolicy")
            && directory.require(AdminAction::DeletePolicyAdminAction, None).await.is_ok()
            && crate::site_replication::site_replication_inactive_on(store.clone())
                .await
                .unwrap_or(false)
        {
            policies = stream::iter(policies.into_iter().map(|row| row.with_revision(&iam, store.id)))
                .buffered(8)
                .collect()
                .await;
            directory.context()?;
        }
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
        let mut policy = Policy::summary(&id);
        if !policy.built_in
            && let Some(store) = object_store_from_envelope(req.envelope()).filter(|s| supports_revisioned_writes(s))
        {
            // Read the document with its generation. Pairing a cached policy with
            // a newer on-disk generation could authorize a stale replacement.
            let (document, revision) = iam.policy_with_revision(&id).await.map_err(iam_error_to_s3_error)?;
            policy.document = Some(document.to_export_value().map_err(|_| s3_error!(ServiceUnavailable))?);
            policy.etag = revision.map(|r| policy_etag(store.id, &id, r));
        } else {
            policy.document = Some(iam.info_policy(&id).await.map_err(iam_error_to_s3_error)?.policy);
        }
        owned_json_response(StatusCode::OK, &policy)
    }
}
