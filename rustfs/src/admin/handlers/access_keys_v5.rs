// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::json_headers;
use super::iam_directory_v5::{DirectoryRequest, member, name};
use super::pagination_v5::{DirectoryPage, parse_query};
use crate::admin::access_key_identity::{directory_identity, guess_sts_user_provider, guess_user_provider};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_iam::error::{is_err_no_such_account, is_err_no_such_user};
use rustfs_iam::sys::with_scoped_root_credentials;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};

const COLLECTION: &str = "accessKeys";
const READ: AdminAction = AdminAction::ListServiceAccountsAdminAction;

pub(super) struct GetAccessKeyV5Handler;
pub(super) struct ListAccessKeysV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ListQuery {
    provider: Option<String>,
    parent: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListResponse {
    access_keys: Vec<AccessKey>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct AccessKey {
    name: String,
    parent: String,
    provider: &'static str,
    kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    expire_time: Option<String>,
}

impl AccessKey {
    fn new(
        id: &str,
        parent: &str,
        provider: &'static str,
        kind: &'static str,
        expiration: Option<OffsetDateTime>,
    ) -> S3Result<Self> {
        if parent.is_empty() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let expire_time = expiration
            .map(|time| time.to_offset(UtcOffset::UTC).format(&Rfc3339))
            .transpose()
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        Ok(Self {
            name: name(COLLECTION, id),
            parent: parent.to_owned(),
            provider,
            kind,
            expire_time,
        })
    }
}

fn metadata_response(value: &impl Serialize) -> S3Result<AdminResponse> {
    let (status, mut headers, body) = owned_json_response(StatusCode::OK, value)?.into_parts();
    json_headers(&mut headers);
    Ok(AdminResponse::with_headers(status, body, headers))
}

#[async_trait::async_trait]
impl Operation for ListAccessKeysV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let directory = DirectoryRequest::resolve(&req).await?;
        let query: ListQuery = parse_query(req.uri().query())?;
        let caller_provider = directory.access_key_provider();
        let provider = query.provider.as_deref().unwrap_or(caller_provider);
        let parent = query.parent.as_deref().unwrap_or_else(|| directory.parent_key());
        if !matches!(provider, "builtin" | "ldap" | "openid") || parent.is_empty() || parent.chars().any(char::is_control) {
            return Err(s3_error!(InvalidArgument, "invalid access-key scope"));
        }
        let own_scope = provider == caller_provider && parent == directory.parent_key();
        if !own_scope {
            directory.require(AdminAction::ListUsersAdminAction, None).await?;
        }
        // The LDAP and OpenID legacy methods always require the full IAM action.
        let self_target = (own_scope && provider == "builtin").then(|| directory.signing_key());
        directory.require(READ, self_target).await?;

        let page = DirectoryPage::new(COLLECTION, None, false, query.page_size.as_deref(), query.page_token)?;
        let iam = directory.context()?.iam().handle();
        let sts = iam
            .list_sts_accounts(parent)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let service_accounts = iam
            .list_service_accounts(parent)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let keys = sts.into_iter().map(|key| (guess_sts_user_provider(&key), "STS", key)).chain(
            service_accounts
                .into_iter()
                .map(|key| (guess_user_provider(&key), "SERVICE_ACCOUNT", key)),
        );
        let rows = keys
            .filter(|(source, _, _)| *source == provider)
            .map(|(source, kind, key)| {
                let value = AccessKey::new(&key.access_key, &key.parent_user, source, kind, key.expiration)?;
                Ok((key.access_key, value))
            })
            .collect::<S3Result<BTreeMap<_, _>>>()?;
        directory.context()?;
        let (access_keys, next_page_token) = page.select(&req, "ListAccessKeys", &(provider, parent), rows)?;
        metadata_response(&ListResponse {
            access_keys,
            next_page_token,
        })
    }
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
        let resource = AccessKey::new(&id, parent, provider, kind, account.expiration)?;
        directory.context()?;
        metadata_response(&resource)
    }
}
