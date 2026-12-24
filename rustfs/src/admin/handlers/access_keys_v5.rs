// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::json_headers;
use super::iam_directory_v5::{DirectoryRequest, member, name};
use crate::admin::access_key_identity::directory_identity;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_iam::error::{is_err_no_such_account, is_err_no_such_user};
use rustfs_iam::sys::with_scoped_root_credentials;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::Serialize;
use time::{UtcOffset, format_description::well_known::Rfc3339};

const COLLECTION: &str = "accessKeys";
const READ: AdminAction = AdminAction::ListServiceAccountsAdminAction;

pub(super) struct GetAccessKeyV5Handler;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AccessKey<'a> {
    name: String,
    parent: &'a str,
    provider: &'static str,
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    expire_time: Option<String>,
}

#[async_trait::async_trait]
impl Operation for GetAccessKeyV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let directory = DirectoryRequest::resolve(&req).await?;
        let id = member(&req, COLLECTION)?;
        let owner_only = match directory.require(READ, None).await {
            Ok(()) => false,
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => {
                let caller = directory.service_account_self_target().ok_or(error)?;
                directory.require(READ, Some(caller)).await?;
                true
            }
            Err(error) => return Err(error),
        };
        let context = directory.context()?;
        let root = context
            .action_credentials()
            .get()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let iam = context.iam().handle();
        let loaded = if id == root.access_key {
            Ok(None)
        } else {
            with_scoped_root_credentials(Some(root), iam.check_key(&id))
                .await
                .map(|(identity, _)| identity.map(|identity| identity.credentials))
                .or_else(|error| {
                    if is_err_no_such_account(&error) || is_err_no_such_user(&error) {
                        Ok(None)
                    } else {
                        Err(error)
                    }
                })
        };
        let loaded = loaded.map(|account| {
            account.filter(|account| account.session_token.is_empty() || account.is_service_account() || account.is_temp())
        });
        if owner_only
            && !loaded
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .is_some_and(|account| directory.owns_access_key(account))
        {
            return Err(s3_error!(AccessDenied));
        }
        let account = loaded
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .ok_or_else(|| s3_error!(NoSuchResource))?;
        if id != account.access_key {
            return Err(s3_error!(ServiceUnavailable));
        }
        let (parent, provider, kind) = directory_identity(&account);
        if parent.is_empty() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let expire_time = account
            .expiration
            .map(|time| time.to_offset(UtcOffset::UTC).format(&Rfc3339))
            .transpose()
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        directory.context()?;
        let resource = AccessKey {
            name: name(COLLECTION, &id),
            parent,
            provider,
            kind,
            expire_time,
        };
        let (status, mut headers, body) = owned_json_response(StatusCode::OK, &resource)?.into_parts();
        json_headers(&mut headers);
        Ok(AdminResponse::with_headers(status, body, headers))
    }
}
