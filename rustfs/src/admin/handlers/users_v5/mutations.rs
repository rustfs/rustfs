// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{DirectoryRequest, User, user_etag};
use crate::admin::handlers::admin_v5::{etag_mismatch, read_limited_json_body, valid_etag};
use crate::admin::handlers::bucket_settings_v5::authenticate_settings_request;
use crate::admin::handlers::groups_v5::batch;
use crate::admin::handlers::iam_directory_v5::IamWrite;
use crate::admin::handlers::iam_directory_v5::user_action_id;
use crate::admin::handlers::mutation_receipt_v5::{Admission, Request};
use crate::admin::handlers::mutation_v5::present_request_id;
use crate::admin::handlers::pagination_v5::parse_query;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use crate::app::express_usecase::revoke_express_principal_cluster_wide;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_iam::error::Error as IamError;
use rustfs_iam::sys::{SITE_REPLICATOR_SERVICE_ACCOUNT, UserChange};
use rustfs_madmin::AccountStatus;
use rustfs_policy::policy::action::AdminAction;
use rustfs_protos::IamCacheRevision;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};

#[derive(Clone, Copy)]
pub(in crate::admin::handlers) enum UserMutationV5Handler {
    Enable,
    Disable,
    Delete,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Condition {
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

impl Condition {
    fn checked(self) -> S3Result<Self> {
        if !valid_etag(&self.etag) {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(self)
    }
}

fn delete_condition(req: &AdminRequest) -> S3Result<Condition> {
    if req.method() != Method::DELETE || !req.body_is_known_empty() {
        return Err(s3_error!(InvalidRequest));
    }
    parse_query::<Condition>(req.uri().query())?.checked()
}

async fn status_condition(req: &mut AdminRequest) -> S3Result<Condition> {
    if req.method() != Method::POST {
        return Err(s3_error!(InvalidRequest));
    }
    read_limited_json_body::<Condition>(req, 16 * 1024).await?.checked()
}

impl UserMutationV5Handler {
    fn status(self) -> Option<AccountStatus> {
        match self {
            Self::Enable => Some(AccountStatus::Enabled),
            Self::Disable => Some(AccountStatus::Disabled),
            Self::Delete => None,
        }
    }

    fn reply(self, id: &str, receipt: &Value) -> S3Result<AdminResponse> {
        let fields = receipt.as_object().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let Some(status) = self.status() else {
            if !fields.is_empty() {
                return Err(s3_error!(ServiceUnavailable));
            }
            return owned_json_response(StatusCode::OK, receipt);
        };
        let etag = fields
            .get("etag")
            .and_then(Value::as_str)
            .filter(|value| fields.len() == 1 && valid_etag(value))
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let mut user = User::basic(id.to_owned(), status);
        user.etag = Some(etag.to_owned());
        owned_json_response(StatusCode::OK, &user)
    }
}

pub(super) fn write_error(error: IamError) -> S3Error {
    match error {
        IamError::UserRevisionMismatch => etag_mismatch(),
        IamError::NoSuchUser(_) | IamError::NoSuchGroup(_) | IamError::NoSuchPolicy | IamError::IAMActionNotAllowed => {
            s3_error!(NoSuchResource)
        }
        IamError::InvalidArgument => s3_error!(InvalidArgument),
        IamError::AccessKeyAlreadyExists => {
            let mut error = S3Error::new(S3ErrorCode::Custom("UserAlreadyExists".into()));
            error.set_status_code(StatusCode::CONFLICT);
            error
        }
        IamError::UserInUse => {
            let mut error = S3Error::new(S3ErrorCode::Custom("UserInUse".into()));
            error.set_status_code(StatusCode::PRECONDITION_FAILED);
            error
        }
        _ => s3_error!(ServiceUnavailable),
    }
}

#[async_trait::async_trait]
impl Operation for UserMutationV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let operation = *self;
        let (method, suffix, action) = match self {
            Self::Enable => ("EnableUser", ":enable", AdminAction::EnableUserAdminAction),
            Self::Disable => ("DisableUser", ":disable", AdminAction::DisableUserAdminAction),
            Self::Delete => ("DeleteUser", "", AdminAction::DeleteUserAdminAction),
        };
        let store = authenticate_settings_request(&mut req).await?;
        DirectoryRequest::resolve(&req).await?.require(action, None).await?;
        let id = user_action_id(req.uri().path(), suffix)?;
        let Condition { etag, request_id } = match self {
            Self::Delete => delete_condition(&req)?,
            Self::Enable | Self::Disable => status_condition(&mut req).await?,
        };
        let mut guards = IamWrite::acquire(&req, &store, method, true).await?;
        // Recheck both the caller and the actual operation after any wait,
        // before consulting a receipt, even when the target was deleted.
        let current = authenticate_settings_request(&mut req).await?;
        guards.check(&current)?;
        let directory = DirectoryRequest::resolve(&req).await?;
        directory.require(action, None).await?;
        let context = directory.shared_context()?;
        let root = context
            .action_credentials()
            .get()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if id == root.access_key || id == SITE_REPLICATOR_SERVICE_ACCOUNT || directory.is_current_user(&id) {
            return Err(s3_error!(InvalidArgument));
        }
        let iam = context.iam().handle();
        let owner = if request_id.is_some() {
            Some(batch::owner(&req).await?)
        } else {
            None
        };
        let replay = Request::for_owner(&req, method, request_id.as_deref(), &(&id, &etag), || {
            owner.ok_or_else(|| s3_error!(AccessDenied))
        })?;
        if let Some(value) = guards.lookup(&replay, &context, &id).await? {
            return operation.reply(&id, &value);
        }

        // Keep the guards through publication and receipt completion even if
        // the client disconnects after the durable claim was written.
        tokio::spawn(async move {
            let change = operation.status().map_or(UserChange::Delete, UserChange::Status);
            let mut removal = None;
            let edit = iam
                .prepare_user_change(&id, change, |revision| {
                    if matches!(operation, Self::Delete) {
                        removal = Some(rustfs_site_replication::PendingIamRemoval {
                            user: id.clone(),
                            principal: revision,
                            mapping: None,
                            started: time::OffsetDateTime::now_utc(),
                        });
                    }
                    user_etag(store.id, &id, revision) == etag
                })
                .await
                .map_err(write_error)?;
            guards.prepare_replication(removal).await?;
            let permit = match replay.begin(&store).await? {
                Admission::Replay(value) => return operation.reply(&id, &value),
                Admission::Fresh(permit) => permit,
            };
            let mut changed = false;
            let next = guards
                .confirm(
                    match guards.site() {
                        Some(site) => edit.commit_fenced(&mut changed, site).await,
                        None => edit.commit_tracked(&mut changed).await,
                    }
                    .map_err(write_error),
                    changed,
                    revoke_express_principal_cluster_wide(Some(&context), [id.as_str()]),
                )
                .await?;
            let receipt = match next {
                Some(rev) => json!({"etag":user_etag(store.id, &id, rev)}),
                None => json!({}),
            };
            guards
                .finish(permit, &context, &id, IamCacheRevision::User(next), &receipt)
                .await?;
            operation.reply(&id, &receipt)
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
    }
}

#[cfg(test)]
mod tests;
