// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! User state is versioned by the identity object, independently of direct
//! or inherited policy changes and the legacy UserInfo timestamp.

mod access;
mod credentials;
mod mutations;
mod reset_mfa;
use super::admin_v5::{can_write_local_settings, single_node_deployment, supports_revisioned_writes};
pub(super) use access::SetUserAccessV5Handler;
pub(super) use credentials::UserCredentialV5Handler;
pub(super) use mutations::UserMutationV5Handler;
pub(super) use reset_mfa::ResetUserMfaV5Handler;

use super::iam_directory_v5::{self, DirectoryRequest, UserView};
use super::pagination_v5::valid_id;
use super::policy_preview_v5;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use futures::{StreamExt as _, stream};
use http::StatusCode;
use matchit::Params;
use rustfs_iam::error::Error as IamError;
use rustfs_iam::mfa::store::admin_enrollment_with_revision;
use rustfs_iam::store::object::ObjectStore;
use rustfs_iam::sys::IamSys;
use rustfs_madmin::{AccountStatus, UserInfo};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::Serialize;
use sha2::{Digest, Sha256};
use time::{UtcOffset, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(super) struct ListUsersV5Handler;
pub(super) struct GetUserV5Handler;
pub(super) struct GetUserMfaV5Handler;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct User {
    name: String,
    access_key: String,
    status: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    access_etag: Option<String>,
}

pub(super) fn user_etag(deployment: Uuid, id: &str, revision: [u8; 16]) -> String {
    let mut digest = Sha256::new();
    digest.update(b"users/");
    digest.update(deployment.as_bytes());
    digest.update(revision);
    digest.update(id.as_bytes());
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

impl User {
    fn basic(access_key: String, status: AccountStatus) -> Self {
        Self {
            name: iam_directory_v5::name("users", &access_key),
            access_key,
            etag: None,
            access_etag: None,
            status: match status {
                AccountStatus::Enabled => "ENABLED",
                AccountStatus::Disabled => "DISABLED",
            },
        }
    }
    async fn with_revision(mut self, iam: &IamSys<ObjectStore>, deployment: Option<Uuid>) -> Self {
        // A legacy record without a physical generation can still be read.
        // Never bind an old cache projection to a different stored status.
        if let Some(deployment) = deployment
            && let Ok((status, Some(revision))) = iam.user_status_with_revision(&self.access_key).await
            && (status == AccountStatus::Enabled) == (self.status == "ENABLED")
        {
            self.etag = Some(user_etag(deployment, &self.access_key, revision));
        }
        self
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct ListUsersResponse {
    users: Vec<User>,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

#[async_trait::async_trait]
impl Operation for ListUsersV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let directory = DirectoryRequest::resolve(&req).await?;
        directory.require(AdminAction::ListUsersAdminAction, None).await?;
        let iam = directory.context()?.iam().handle();
        let store = directory.context()?.object_store();
        let deployment = can_write_local_settings(&store).then_some(store.id);
        // Filter and page a single cache snapshot before reading generations.
        // No lookups for rows outside this page or for related policies.
        let rows = iam
            .list_users()
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?
            .into_iter()
            .map(|(id, info)| (id.clone(), User::basic(id, info.status)))
            .collect();
        let (users, next_page_token) = iam_directory_v5::page(&req, "ListUsers", rows)?;
        let users = stream::iter(users.into_iter().map(|user| user.with_revision(&iam, deployment)))
            .buffered(8)
            .collect()
            .await;
        directory.context()?;
        owned_json_response(StatusCode::OK, &ListUsersResponse { users, next_page_token })
    }
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UserMfa {
    name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    enabled: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    activated_at: Option<String>,
}

#[derive(Serialize)]
struct SectionStatus {
    state: &'static str,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UserAccess {
    #[serde(flatten)]
    user: User,
    policy_status: policy_preview_v5::Status,
    #[serde(skip_serializing_if = "Option::is_none")]
    policy_preview: Option<policy_preview_v5::PolicyPreview>,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct UserDetail {
    #[serde(flatten)]
    user: User,
    mfa_status: SectionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    mfa: Option<UserMfa>,
    key_status: SectionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    service_account_count: Option<String>,
    group_status: SectionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    group_names: Option<Vec<String>>,
    policy_status: SectionStatus,
    #[serde(skip_serializing_if = "Option::is_none")]
    policies: Option<Vec<String>>,
}

async fn user_info(directory: &DirectoryRequest<'_>, id: &str) -> S3Result<UserInfo> {
    directory
        .context()?
        .iam()
        .handle()
        .get_user_info(id)
        .await
        .map_err(|error| match error {
            // Service accounts and STS keys are outside the users collection.
            IamError::NoSuchUser(_) | IamError::IAMActionNotAllowed => s3_error!(NoSuchResource),
            _ => s3_error!(ServiceUnavailable),
        })
}

async fn user_mfa(directory: &DirectoryRequest<'_>, user: &User) -> S3Result<UserMfa> {
    let id = &user.access_key;
    let (enrollment, revision) = admin_enrollment_with_revision(directory.context()?.object_store(), id)
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    // Use the identity actually displayed by this response. A second user
    // read could bind a stale profile to a replacement account's MFA.
    let etag = user
        .etag
        .as_deref()
        .filter(|_| !directory.disabled("ResetUserMfa"))
        .zip(revision)
        .map(|(user, mfa)| reset_mfa::etag(user, mfa));
    let activated_at = enrollment
        .activated_at
        .map(|time| {
            time.checked_to_offset(UtcOffset::UTC)
                .and_then(|utc| utc.format(&Rfc3339).ok())
                .ok_or_else(|| s3_error!(ServiceUnavailable))
        })
        .transpose()?;
    Ok(UserMfa {
        name: format!("users/{id}/mfa"),
        etag,
        enabled: enrollment.enabled,
        activated_at,
    })
}

/// Poll the read only after its own authorization succeeds. The parent user's
/// self-service exception never authorizes an unrelated directory action.
async fn section<T>(
    directory: &DirectoryRequest<'_>,
    method: &str,
    action: AdminAction,
    self_target: Option<&str>,
    read: impl Future<Output = S3Result<T>>,
) -> (SectionStatus, Option<T>) {
    if directory.disabled(method) {
        return (SectionStatus { state: "UNSUPPORTED" }, None);
    }
    if let Err(error) = directory.require(action, self_target).await {
        let state = if error.code() == &S3ErrorCode::AccessDenied {
            "PERMISSION_DENIED"
        } else {
            "UNAVAILABLE"
        };
        return (SectionStatus { state }, None);
    }
    match read.await {
        Ok(value) => (SectionStatus { state: "AVAILABLE" }, Some(value)),
        Err(_) => (SectionStatus { state: "UNAVAILABLE" }, None),
    }
}

fn references<'a>(collection: &str, ids: impl Iterator<Item = &'a str>) -> S3Result<Vec<String>> {
    let mut names = Vec::new();
    for id in ids {
        if !valid_id(id) {
            return Err(s3_error!(ServiceUnavailable));
        }
        names.push(iam_directory_v5::name(collection, id));
    }
    names.sort_unstable();
    names.dedup();
    Ok(names)
}

#[async_trait::async_trait]
impl Operation for GetUserV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (id, view) = iam_directory_v5::user(&req)?;
        let directory = DirectoryRequest::resolve(&req).await?;
        directory.require(AdminAction::GetUserAdminAction, Some(&id)).await?;
        let iam = directory.context()?.iam().handle();
        let store = directory.context()?.object_store();
        let deployment = supports_revisioned_writes(&store).then_some(store.id);
        if view == UserView::Access {
            let snapshot = policy_preview_v5::user_snapshot(&directory, &id)?;
            let user = User::basic(id.clone(), snapshot.info.status.clone())
                .with_revision(&iam, deployment)
                .await;
            let (policy_status, policy_preview) = policy_preview_v5::user_preview(&directory, &id, &snapshot).await;
            directory.context()?;
            return owned_json_response(
                StatusCode::OK,
                &UserAccess {
                    user,
                    policy_status,
                    policy_preview,
                },
            );
        }
        let info = user_info(&directory, &id).await?;
        let mut user = User::basic(id.clone(), info.status).with_revision(&iam, deployment).await;
        if view == UserView::Basic {
            directory.context()?;
            return owned_json_response(StatusCode::OK, &user);
        }

        let (mfa_status, mfa) = section(
            &directory,
            "GetUserMfa",
            AdminAction::GetUserAdminAction,
            None,
            user_mfa(&directory, &user),
        )
        .await;
        let (key_status, service_account_count) = section(
            &directory,
            "ListServiceAccounts",
            AdminAction::ListServiceAccountsAdminAction,
            Some(&id),
            async {
                directory
                    .context()?
                    .iam()
                    .handle()
                    .count_service_accounts(&id)
                    .map(|count| count.to_string())
                    .map_err(|_| s3_error!(ServiceUnavailable))
            },
        )
        .await;
        let (group_status, group_names) = section(&directory, "GetGroup", AdminAction::GetGroupAdminAction, None, async {
            references("groups", info.member_of.iter().flatten().map(String::as_str))
        })
        .await;
        let (policy_status, policies) = section(&directory, "GetPolicy", AdminAction::GetPolicyAdminAction, None, async {
            // IAM stores direct bindings as a comma-separated list. Inherited
            // policies and policy documents are not part of this view.
            references(
                "policies",
                info.policy_name
                    .iter()
                    .flat_map(|names| names.split(','))
                    .map(str::trim)
                    .filter(|id| !id.is_empty()),
            )
        })
        .await;
        if let (Some(deployment), Some(groups), Some(direct)) = (deployment, group_names.as_deref(), policies.as_deref())
            && !directory.disabled("SetUserAccess")
            && let Ok(record) = (if single_node_deployment(&store) {
                iam.user_access_record(&id).await
            } else {
                iam.distributed_user_access_record(&id).await
            })
        {
            user.access_etag = access::matching_revision(deployment, &user, groups, direct, &record);
        }
        directory.context()?;
        owned_json_response(
            StatusCode::OK,
            &UserDetail {
                user,
                mfa_status,
                mfa,
                key_status,
                service_account_count,
                group_status,
                group_names,
                policy_status,
                policies,
            },
        )
    }
}

#[async_trait::async_trait]
impl Operation for GetUserMfaV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let id = iam_directory_v5::mfa_user(&req)?;
        let directory = DirectoryRequest::resolve(&req).await?;
        directory.require(AdminAction::GetUserAdminAction, None).await?;
        let info = user_info(&directory, &id).await?;
        let context = directory.context()?;
        let store = context.object_store();
        let iam = context.iam().handle();
        let user = User::basic(id, info.status)
            .with_revision(&iam, can_write_local_settings(&store).then_some(store.id))
            .await;
        let mfa = user_mfa(&directory, &user).await?;
        directory.context()?;
        owned_json_response(StatusCode::OK, &mfa)
    }
}
