// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::json_headers;
use super::iam_directory_v5::{DirectoryRequest, member, name};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_iam::error::{is_err_no_such_account, is_err_no_such_temp_account};
use rustfs_iam::sys::with_scoped_root_credentials;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Result, s3_error};
use serde::Serialize;
use time::{UtcOffset, format_description::well_known::Rfc3339};

const COLLECTION: &str = "temporaryAccounts";

pub(super) struct GetTemporaryAccountV5Handler;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct TemporaryAccount {
    name: String,
    parent: String,
    expire_time: String,
}

#[async_trait::async_trait]
impl Operation for GetTemporaryAccountV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let directory = DirectoryRequest::resolve(&req).await?;
        let id = member(&req, COLLECTION)?;
        directory.require(AdminAction::ListTemporaryAccountsAdminAction, None).await?;
        let context = directory.context()?;
        let iam = context.iam().handle();
        let root = context
            .action_credentials()
            .get()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let (account, _) = with_scoped_root_credentials(Some(root), iam.get_temporary_account(&id))
            .await
            .map_err(|error| {
                if is_err_no_such_temp_account(&error) || is_err_no_such_account(&error) {
                    s3_error!(NoSuchResource)
                } else {
                    s3_error!(ServiceUnavailable)
                }
            })?;
        if account.access_key != id || account.parent_user.is_empty() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let expire_time = account
            .expiration
            .ok_or_else(|| s3_error!(ServiceUnavailable))?
            .to_offset(UtcOffset::UTC)
            .format(&Rfc3339)
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        directory.context()?;
        let response = TemporaryAccount {
            name: name(COLLECTION, &id),
            parent: account.parent_user,
            expire_time,
        };
        let (status, mut headers, body) = owned_json_response(StatusCode::OK, &response)?.into_parts();
        json_headers(&mut headers);
        Ok(AdminResponse::with_headers(status, headers, body))
    }
}
