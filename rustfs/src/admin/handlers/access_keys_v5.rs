// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::admin_v5::{json_headers, read_json_body};
use super::iam_directory_v5::{DirectoryRequest, member, name};
use super::pagination_v5::{DirectoryPage, parse_query};
use crate::admin::access_key_identity::{directory_identity, guess_sts_user_provider, guess_user_provider};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use rustfs_credentials::Credentials;
use rustfs_iam::error::{is_err_no_such_account, is_err_no_such_user};
use rustfs_iam::sys::with_scoped_root_credentials;
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashSet};
use time::{OffsetDateTime, UtcOffset, format_description::well_known::Rfc3339};

const COLLECTION: &str = "accessKeys";
const READ: AdminAction = AdminAction::ListServiceAccountsAdminAction;

pub(super) struct GetAccessKeyV5Handler;
pub(super) struct ListAccessKeysV5Handler;
pub(super) struct SearchAccessKeysV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ListQuery {
    provider: Option<String>,
    parent: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Clone, Copy, Deserialize, PartialEq, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum DerivedKeyKind {
    ServiceAccount,
    Sts,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct SearchQuery {
    provider: String,
    principals: BTreeSet<String>,
    kind: Option<DerivedKeyKind>,
    page_size: Option<u32>,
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

fn valid_provider(provider: &str) -> bool {
    matches!(provider, "builtin" | "ldap" | "openid")
}

fn valid_principal(id: &str) -> bool {
    !id.is_empty() && !id.chars().any(char::is_control)
}

async fn require_list(directory: &DirectoryRequest<'_>, provider: &str, only_parent: Option<&str>) -> S3Result<()> {
    let own_scope = provider == directory.access_key_provider() && only_parent == Some(directory.parent_key());
    if !own_scope {
        directory.require(AdminAction::ListUsersAdminAction, None).await?;
    }
    // The LDAP and OpenID legacy methods always require the full IAM action.
    let self_target = (own_scope && provider == "builtin").then(|| directory.signing_key());
    directory.require(READ, self_target).await
}

fn access_key_rows(
    provider: &str,
    sts: Vec<Credentials>,
    service_accounts: Vec<Credentials>,
) -> S3Result<BTreeMap<String, AccessKey>> {
    let keys = sts.into_iter().map(|key| (guess_sts_user_provider(&key), "STS", key)).chain(
        service_accounts
            .into_iter()
            .map(|key| (guess_user_provider(&key), "SERVICE_ACCOUNT", key)),
    );
    keys.filter(|(source, _, _)| *source == provider)
        .map(|(source, kind, key)| {
            let value = AccessKey::new(&key.access_key, &key.parent_user, source, kind, key.expiration)?;
            Ok((key.access_key, value))
        })
        .collect()
}

pub(super) struct RevokeAccessKeySessionsV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RevokeSessions {
    provider: String,
    parent: String,
}

#[async_trait::async_trait]
impl Operation for RevokeAccessKeySessionsV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let input: RevokeSessions = super::admin_v5::read_json_body(&mut req).await?;
        if !valid_provider(&input.provider) || !valid_principal(&input.parent) {
            return Err(s3_error!(InvalidArgument));
        }
        super::supervise_admin_mutation("revoke temporary sessions", async move {
            let directory = DirectoryRequest::resolve(&req).await?;
            directory.require(AdminAction::RemoveServiceAccountAdminAction, None).await?;
            if input.parent != directory.parent_key() || input.provider != directory.access_key_provider() {
                directory.require(AdminAction::ListUsersAdminAction, None).await?;
            }
            let app = directory.shared_context()?;
            if !super::admin_v5::deployment_methods(&req, &app.object_store())
                .await
                .contains(&"RevokeAccessKeySessions")
            {
                return Err(s3_error!(ServiceUnavailable));
            }
            let iam = directory.context()?.iam().handle();
            let mut keys = Vec::new();
            let committed = iam
                .revoke_parent_sessions_tracked(
                    &input.parent,
                    |account| guess_sts_user_provider(account) == input.provider,
                    &mut keys,
                )
                .await
                .map_err(|_| s3_error!(ServiceUnavailable));
            let count = super::iam_directory_v5::confirm_iam_change(
                committed,
                !keys.is_empty(),
                crate::app::express_usecase::revoke_express_principal_cluster_wide(Some(&app), keys.iter().map(String::as_str)),
            )
            .await?;
            metadata_response(&serde_json::json!({"revokedCount":count.to_string()}))
        })
        .await
    }
}

#[async_trait::async_trait]
impl Operation for ListAccessKeysV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let directory = DirectoryRequest::resolve(&req).await?;
        let query: ListQuery = parse_query(req.uri().query())?;
        let provider = query.provider.as_deref().unwrap_or_else(|| directory.access_key_provider());
        let parent = query.parent.as_deref().unwrap_or_else(|| directory.parent_key());
        if !valid_provider(provider) || !valid_principal(parent) {
            return Err(s3_error!(InvalidArgument, "invalid access-key scope"));
        }
        require_list(&directory, provider, Some(parent)).await?;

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
        let rows = access_key_rows(provider, sts, service_accounts)?;
        directory.context()?;
        let (access_keys, next_page_token) = page.select(&req, "ListAccessKeys", &(provider, parent), rows)?;
        metadata_response(&ListResponse {
            access_keys,
            next_page_token,
        })
    }
}

#[async_trait::async_trait]
impl Operation for SearchAccessKeysV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query: SearchQuery = read_json_body(&mut req).await?;
        let directory = DirectoryRequest::resolve(&req).await?;
        if !valid_provider(&query.provider) || query.principals.iter().any(|id| !valid_principal(id)) {
            return Err(s3_error!(InvalidArgument, "invalid access-key scope"));
        }
        let only_parent = query
            .principals
            .first()
            .map(String::as_str)
            .filter(|_| query.principals.len() == 1);
        require_list(&directory, &query.provider, only_parent).await?;
        let page_size = query.page_size.map(|size| size.to_string());
        let page = DirectoryPage::new(COLLECTION, None, false, page_size.as_deref(), query.page_token)?;
        let context = directory.context()?;
        let iam = context.iam().handle();
        let parents = if query.principals.is_empty() {
            let mut parents: HashSet<String> = iam
                .list_users()
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?
                .into_keys()
                .collect();
            if query.provider == "builtin" {
                let root = context
                    .action_credentials()
                    .get()
                    .ok_or_else(|| s3_error!(ServiceUnavailable))?;
                parents.insert(root.access_key);
            }
            parents
        } else {
            query.principals.iter().cloned().collect()
        };
        let sts = if query.kind != Some(DerivedKeyKind::ServiceAccount) {
            iam.list_sts_accounts_for_parents(&parents)
        } else {
            Vec::new()
        };
        let service_accounts = if query.kind != Some(DerivedKeyKind::Sts) {
            iam.list_service_accounts_for_parents(&parents)
        } else {
            Vec::new()
        };
        let rows = access_key_rows(&query.provider, sts, service_accounts)?;
        directory.context()?;
        let scope = (&query.provider, &query.principals, query.kind);
        let (access_keys, next_page_token) = page.select(&req, "SearchAccessKeys", &scope, rows)?;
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

#[cfg(test)]
mod tests {
    use super::{RevokeSessions, SearchQuery};
    use proptest::prelude::*;
    use serde_json::json;

    proptest! {
        #[test]
        fn revocation_rejects_extra_fields(field in "[a-z]{1,24}") {
            prop_assume!(field != "parent" && field != "provider");
            let body = serde_json::json!({"provider":"builtin", "parent":"alice", (field):true});
            prop_assert!(serde_json::from_value::<RevokeSessions>(body).is_err());
        }

        #[test]
        fn access_key_search_rejects_unknown_fields(value in any::<String>()) {
            let body = json!({"provider":"builtin","principals":[],"extra":value});
            prop_assert!(serde_json::from_value::<SearchQuery>(body).is_err());
        }
    }
}
