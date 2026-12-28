// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Service account snapshots using the existing IAM directory and self-service rules.

use super::iam_directory_v5::{DirectoryRequest, name, service_account};
use super::pagination_v5::{DirectoryPage, parse_query, valid_id};
use super::policy_preview_v5;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use futures::{StreamExt as _, stream};
use http::StatusCode;
use matchit::Params;
use rustfs_iam::sys::ServiceAccountSummary;
use rustfs_policy::policy::{Policy, action::AdminAction};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use time::{UtcOffset, format_description::well_known::Rfc3339};
use uuid::Uuid;

const COLLECTION: &str = "serviceAccounts";
const LIST_ACTION: AdminAction = AdminAction::ListServiceAccountsAdminAction;

pub(super) struct ListServiceAccountsV5Handler;
pub(super) struct GetServiceAccountV5Handler;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct ListQuery {
    parent: Option<String>,
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase")]
pub(super) struct Summary {
    name: String,
    access_key: String,
    parent: String,
    enabled: bool,
    implied_policy: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    description: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    expire_time: Option<String>,
}

pub(super) fn service_etag(deployment: Uuid, id: &str, revision: [u8; 16]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"serviceAccounts/");
    digest.update(deployment.as_bytes());
    digest.update(revision);
    digest.update(id.as_bytes());
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

impl TryFrom<ServiceAccountSummary> for Summary {
    type Error = rustfs_s3_types::S3Error;

    fn try_from(account: ServiceAccountSummary) -> S3Result<Self> {
        if !valid_id(&account.access_key) || !valid_id(&account.parent_user) {
            return Err(s3_error!(ServiceUnavailable));
        }
        let expire_time = account
            .expiration
            .map(|time| time.to_offset(UtcOffset::UTC).format(&Rfc3339))
            .transpose()
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        Ok(Self {
            name: name(COLLECTION, &account.access_key),
            access_key: account.access_key,
            parent: name("users", &account.parent_user),
            enabled: account.enabled,
            implied_policy: account.implied_policy,
            display_name: account.name,
            description: account.description,
            expire_time,
        })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListedAccount {
    #[serde(flatten)]
    summary: Summary,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListResponse {
    service_accounts: Vec<ListedAccount>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Detail {
    #[serde(flatten)]
    summary: Summary,
    etag: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    policy: Option<Policy>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_policy_status: Option<policy_preview_v5::Status>,
    #[serde(skip_serializing_if = "Option::is_none")]
    parent_policy: Option<policy_preview_v5::PolicyPreview>,
}

#[async_trait::async_trait]
impl Operation for ListServiceAccountsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let directory = DirectoryRequest::resolve(&req).await?;
        let query: ListQuery = parse_query(req.uri().query())?;
        let requested = query
            .parent
            .as_deref()
            .map(|parent| {
                parent
                    .strip_prefix("users/")
                    .filter(|id| valid_id(id))
                    .ok_or_else(|| s3_error!(InvalidArgument, "invalid service account parent"))
            })
            .transpose()?
            .unwrap_or_else(|| directory.signing_key());
        directory.require(LIST_ACTION, Some(requested)).await?;
        let parent = if requested == directory.signing_key() {
            directory.parent_key()
        } else {
            requested
        };
        let page = DirectoryPage::new(COLLECTION, query.filter.as_deref(), false, query.page_size.as_deref(), query.page_token)?;
        let rows = directory
            .context()?
            .iam()
            .handle()
            .service_account_summaries(parent)
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .into_iter()
            .map(|account| Ok((account.access_key.clone(), Summary::try_from(account)?)))
            .collect::<S3Result<BTreeMap<_, _>>>()?;
        let (service_accounts, next_page_token) =
            page.select_searching(&req, "ListServiceAccounts", &parent, rows, |account, term| {
                let term = term.to_lowercase();
                [&account.display_name, &account.description]
                    .into_iter()
                    .flatten()
                    .any(|value| value.to_lowercase().contains(&term))
            })?;
        let ctx = directory.context()?;
        let store = ctx.object_store();
        let iam = ctx.iam().handle();
        let root = ctx.action_credentials().get();
        // Look up a generation only for an already authorized, selected row.
        // Omit it if the owner or projected metadata changed since selection.
        let deployment = super::admin_v5::can_write_local_settings(&store).then_some(store.id);
        let service_accounts = stream::iter(service_accounts.into_iter().map(|summary| {
            let iam = &iam;
            let root = root.as_ref();
            async move {
                let mut etag = None;
                if let (Some(deployment), Some(root)) = (deployment, root)
                    && let Ok(Some(record)) = iam.service_account_version(&summary.access_key, root).await
                    && let Some(generation) = record.generation
                    && record.summary.parent_user == parent
                    && Summary::try_from(record.summary).is_ok_and(|current| current == summary)
                {
                    etag = Some(service_etag(deployment, &summary.access_key, generation));
                }
                ListedAccount { summary, etag }
            }
        }))
        .buffered(8)
        .collect()
        .await;
        directory.context()?;
        owned_json_response(
            StatusCode::OK,
            &ListResponse {
                service_accounts,
                next_page_token,
            },
        )
    }
}

#[async_trait::async_trait]
impl Operation for GetServiceAccountV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let directory = DirectoryRequest::resolve(&req).await?;
        let (id, with_parent_policy) = service_account(&req)?;
        let owned_only = match directory.require(LIST_ACTION, None).await {
            Ok(()) => false,
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => {
                let target = directory.service_account_self_target().ok_or(error)?;
                directory.require(LIST_ACTION, Some(target)).await?;
                true
            }
            Err(error) => return Err(error),
        };
        let context = directory.context()?;
        let root = context
            .action_credentials()
            .get()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let loaded = context.iam().handle().service_account_version(&id, &root).await;
        if owned_only
            && !loaded
                .as_ref()
                .ok()
                .and_then(Option::as_ref)
                .is_some_and(|record| record.summary.parent_user == directory.parent_key())
        {
            return Err(s3_error!(AccessDenied));
        }
        let rustfs_iam::sys::ServiceAccountVersion {
            summary: account,
            revision,
            generation,
            policy,
        } = loaded
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .ok_or_else(|| s3_error!(NoSuchResource))?;
        if !revision.bytes().all(|b| b.is_ascii_graphic() && b != b'"') {
            return Err(s3_error!(ServiceUnavailable));
        }
        let (parent_policy_status, parent_policy) = if with_parent_policy {
            let (status, preview) = policy_preview_v5::parent_preview(&directory, &account.parent_user).await;
            (Some(status), preview)
        } else {
            (None, None)
        };
        directory.context()?;
        owned_json_response(
            StatusCode::OK,
            &Detail {
                summary: account.try_into()?,
                etag: generation.map_or_else(
                    || format!("\"{revision}\""),
                    |revision| service_etag(context.object_store().id, &id, revision),
                ),
                policy,
                parent_policy_status,
                parent_policy,
            },
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn golden_v5_service_account() {
        let account = ServiceAccountSummary {
            access_key: "ci-deploy".into(),
            parent_user: "alice".into(),
            enabled: true,
            implied_policy: true,
            expiration: None,
            name: Some("ci-deploy-key".into()),
            description: Some("Read-only deployment key".into()),
        };
        let detail = Detail {
            summary: account.try_into().expect("service account projection"),
            etag: "\"revision-1\"".into(),
            policy: None,
            parent_policy_status: None,
            parent_policy: None,
        };
        super::super::assert_v5_golden("service_account.json", &detail);
    }
}
