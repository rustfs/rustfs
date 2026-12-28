// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! IAM batches share the group worker and durable per-index intent. Only the
//! original authenticated request may supply an item, never a saved result.

use super::{
    Actions, DirectoryRequest, Entry, Key, LIMIT, MAX_IAM_PATH_SEGMENT_BYTES, OPERATION_PREFIX, Outcome, Receipt, owner, submit,
};
use crate::admin::handlers::{
    admin_v5::{can_write_local_settings, read_limited_json_body, valid_etag},
    bucket_settings_v5::{authenticate_settings_request, named_fields},
    iam_directory_v5::confirm_iam_change,
    iam_error::iam_error_to_s3_error,
    pagination_v5::valid_id,
    policies::bindings_v5::{
        PolicyBinding,
        edit::{Mutation, revoke_express_binding},
    },
    service_accounts_v5::service_etag,
    upload_v5::canonical_id,
    users_v5::user_etag,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::runtime::ECStore;
use crate::app::express_usecase::revoke_express_principal_cluster_wide;
use http::Method;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::{
    error::Error as IamError,
    sys::{BindingChange, SITE_REPLICATOR_SERVICE_ACCOUNT, UserChange, with_scoped_root_credentials},
};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::{collections::HashSet, sync::Arc};
use uuid::Uuid;

#[derive(Clone, Copy, Debug, Default, Deserialize, Eq, PartialEq, Serialize)]
pub(in crate::admin::handlers) enum Kind {
    #[default]
    Groups,
    DeleteUsers,
    DeleteServiceAccounts,
    ReplaceBindings,
}

impl Kind {
    pub(super) fn is_groups(&self) -> bool {
        *self == Self::Groups
    }

    pub(super) fn prefix(self) -> &'static str {
        match self {
            Self::Groups => OPERATION_PREFIX,
            Self::DeleteUsers => "batch-delete-users-",
            Self::DeleteServiceAccounts => "batch-delete-service-accounts-",
            Self::ReplaceBindings => "batch-replace-policy-bindings-",
        }
    }

    pub(in crate::admin::handlers) fn target(self) -> &'static str {
        match self {
            Self::Groups => "groups",
            Self::DeleteUsers => "users",
            Self::DeleteServiceAccounts => "serviceAccounts",
            Self::ReplaceBindings => "policyBindings",
        }
    }
}

pub(in crate::admin::handlers) enum PrincipalBatchV5Handler {
    ReplaceBindings,
    DeleteUsers,
    DeleteServiceAccounts,
}

// A worker admitted for self-service stays owner-only even if a grant is
// added later. Losing an administrator grant does not enable a fallback.
#[derive(Clone, Copy, Debug, Deserialize, Eq, PartialEq, Serialize)]
pub(super) enum Grant {
    ReplaceBindings,
    DeleteUsers,
    DeleteServiceAccounts,
    DeleteOwnedAccounts,
}

impl Grant {
    pub(super) fn kind(self) -> Kind {
        match self {
            Self::ReplaceBindings => Kind::ReplaceBindings,
            Self::DeleteUsers => Kind::DeleteUsers,
            Self::DeleteServiceAccounts | Self::DeleteOwnedAccounts => Kind::DeleteServiceAccounts,
        }
    }

    pub(super) async fn require(self, directory: &DirectoryRequest<'_>) -> S3Result<()> {
        let action = match self {
            Self::ReplaceBindings => AdminAction::AttachPolicyAdminAction,
            Self::DeleteUsers => AdminAction::DeleteUserAdminAction,
            Self::DeleteServiceAccounts | Self::DeleteOwnedAccounts => AdminAction::RemoveServiceAccountAdminAction,
        };
        let target = if self == Self::DeleteOwnedAccounts {
            Some(
                directory
                    .service_account_self_target()
                    .ok_or_else(|| s3_error!(AccessDenied))?,
            )
        } else {
            None
        };
        directory.require(action, target).await
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Batch {
    request_id: String,
    requests: Vec<NamedItem>,
}

#[derive(Deserialize, Serialize)]
struct NamedItem(#[serde(deserialize_with = "named_fields")] Item);

#[derive(Deserialize, Serialize)]
#[serde(untagged)]
pub(super) enum Item {
    Delete(DeletePrincipal),
    Replace(Mutation),
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DeletePrincipal {
    name: String,
    etag: String,
}

impl Batch {
    fn normalize(&mut self, kind: Kind) -> S3Result<(Uuid, [u8; 32])> {
        let id = canonical_id(&self.request_id).ok_or_else(|| s3_error!(InvalidArgument))?;
        if !(1..=LIMIT).contains(&self.requests.len()) {
            return Err(s3_error!(InvalidArgument));
        }
        let mut targets = HashSet::new();
        for NamedItem(item) in &mut self.requests {
            let target = match (item, kind) {
                (Item::Replace(binding), Kind::ReplaceBindings) => binding.normalize_batch()?,
                (Item::Delete(target), Kind::DeleteUsers | Kind::DeleteServiceAccounts) => {
                    let id = target
                        .name
                        .strip_prefix(kind.target())
                        .and_then(|name| name.strip_prefix('/'))
                        .filter(|id| {
                            valid_id(id)
                                && id.len() <= MAX_IAM_PATH_SEGMENT_BYTES
                                && !id.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
                        })
                        .ok_or_else(|| s3_error!(InvalidArgument))?;
                    if !valid_etag(&target.etag) {
                        return Err(s3_error!(InvalidArgument));
                    }
                    id
                }
                _ => return Err(s3_error!(InvalidArgument)),
            };
            if !targets.insert(target) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        let canonical = serde_json::to_vec(&(kind, &self.requests)).map_err(|_| s3_error!(ServiceUnavailable))?;
        Ok((id, Sha256::digest(canonical).into()))
    }
}

#[async_trait::async_trait]
impl Operation for PrincipalBatchV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(MethodNotAllowed));
        }
        let (mut grant, action) = match self {
            Self::ReplaceBindings => (Grant::ReplaceBindings, AdminAction::AttachPolicyAdminAction),
            Self::DeleteUsers => (Grant::DeleteUsers, AdminAction::DeleteUserAdminAction),
            Self::DeleteServiceAccounts => (Grant::DeleteServiceAccounts, AdminAction::RemoveServiceAccountAdminAction),
        };
        let store = authenticate_settings_request(&mut req).await?;
        let directory = DirectoryRequest::resolve(&req).await?;
        if let Err(error) = directory.require(action, None).await {
            if grant != Grant::DeleteServiceAccounts || error.code() != &S3ErrorCode::AccessDenied {
                return Err(error);
            }
            grant = Grant::DeleteOwnedAccounts;
            grant.require(&directory).await?;
        }
        let required = match grant {
            Grant::DeleteUsers => "ListUsers",
            Grant::DeleteServiceAccounts | Grant::DeleteOwnedAccounts => "ListServiceAccounts",
            Grant::ReplaceBindings => "SearchPolicyBindings",
        };
        if !can_write_local_settings(&store)
            || [
                required,
                "GetOperation",
                "ListOperations",
                "ListOperationResults",
                "CancelOperation",
            ]
            .into_iter()
            .any(|method| directory.disabled(method))
        {
            return Err(s3_error!(ServiceUnavailable));
        }
        let mut batch: Batch = read_limited_json_body(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
        let (id, digest) = batch.normalize(grant.kind())?;
        let key = Key::new(&store, owner(&req).await?, id, grant.kind());
        let actions = Actions {
            grant: Some(grant),
            ..Actions::default()
        };
        let entries = batch
            .requests
            .into_iter()
            .map(|NamedItem(item)| Entry::Principal(item))
            .collect();
        submit(req, store, key, digest, actions, entries).await
    }
}

fn failed(error: IamError) -> Outcome {
    match error {
        IamError::UserRevisionMismatch | IamError::PolicyRevisionMismatch => Outcome::Conflict,
        IamError::NoSuchUser(_) | IamError::NoSuchServiceAccount(_) | IamError::NoSuchGroup(_) | IamError::NoSuchPolicy => {
            Outcome::NotFound
        }
        IamError::IAMActionNotAllowed => Outcome::Denied,
        IamError::UserInUse => Outcome::InUse,
        IamError::InvalidArgument => Outcome::Invalid,
        _ => Outcome::Unavailable,
    }
}

// After the IAM commit starts, a lost publication cannot be reported as a
// failure before execution. Unchanged bindings need no publication.
async fn confirm_change<T>(committed: Result<T, IamError>, changed: bool, revoke: impl Future<Output = S3Result<()>>) -> Outcome {
    match confirm_iam_change(committed.map_err(iam_error_to_s3_error), changed, revoke).await {
        Ok(_) => Outcome::Succeeded,
        Err(_) => Outcome::Unconfirmed,
    }
}

async fn recheck(req: &mut AdminRequest, store: &Arc<ECStore>, receipt: &Receipt) -> S3Result<()> {
    let current = authenticate_settings_request(req).await?;
    if !Arc::ptr_eq(&current, store) || owner(req).await? != receipt.key.caller {
        return Err(s3_error!(AccessDenied));
    }
    receipt.authorize(req).await
}

pub(super) async fn apply(req: &mut AdminRequest, store: &Arc<ECStore>, receipt: &Receipt, item: Item) -> S3Result<Outcome> {
    let grant = receipt.actions.grant.ok_or_else(|| s3_error!(AccessDenied))?;
    let directory = DirectoryRequest::resolve(req).await?;
    grant.require(&directory).await?;
    let ctx = directory.shared_context()?;
    let root = ctx.action_credentials().get().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let iam = ctx.iam().handle();
    if !can_write_local_settings(store) {
        return Ok(Outcome::Unavailable);
    }
    match (item, grant) {
        (Item::Replace(binding), Grant::ReplaceBindings) => {
            let (principal, policies, etag) = binding.into_batch();
            let (kind, id) = principal.split_once('/').ok_or_else(|| s3_error!(InvalidArgument))?;
            if kind == "users" && id == root.access_key {
                return Ok(Outcome::Invalid);
            }
            let target = match iam.lock_binding_target(id, kind == "groups").await {
                Ok(target) => target,
                Err(error) => return Ok(failed(error)),
            };
            recheck(req, store, receipt).await?;
            let edit = match target
                .prepare(BindingChange::Replace, &policies, |record| {
                    PolicyBinding::revision(store.id, &principal, record) == etag
                })
                .await
            {
                Ok(edit) => edit,
                Err(error) => return Ok(failed(error)),
            };
            let mut changed = false;
            let result = edit.commit_tracked(&mut changed).await;
            Ok(confirm_change(result, changed, revoke_express_binding(&ctx, id, kind == "groups")).await)
        }
        (Item::Delete(target), Grant::DeleteUsers) => {
            let id = target.name.strip_prefix("users/").ok_or_else(|| s3_error!(InvalidArgument))?;
            if id == root.access_key || id == SITE_REPLICATOR_SERVICE_ACCOUNT || directory.is_current_user(id) {
                return Ok(Outcome::Invalid);
            }
            let edit = match iam
                .prepare_user_change(id, UserChange::Delete, |rev| user_etag(store.id, id, rev) == target.etag)
                .await
            {
                Ok(edit) => edit,
                Err(error) => return Ok(failed(error)),
            };
            recheck(req, store, receipt).await?;
            let mut changed = false;
            let result = edit.commit_tracked(&mut changed).await;
            Ok(confirm_change(result, changed, revoke_express_principal_cluster_wide(Some(&ctx), [id])).await)
        }
        (Item::Delete(target), Grant::DeleteServiceAccounts | Grant::DeleteOwnedAccounts) => {
            let id = target
                .name
                .strip_prefix("serviceAccounts/")
                .ok_or_else(|| s3_error!(InvalidArgument))?;
            let caller = directory.caller().credentials.clone();
            with_scoped_root_credentials(Some(root.clone()), async {
                let locked = match iam.lock_service_account(id, &caller, None).await {
                    Ok(locked) => locked,
                    Err(error) => return Ok(failed(error)),
                };
                recheck(req, store, receipt).await?;
                let account = match locked.current(&root) {
                    Ok(account) => account,
                    Err(error) => return Ok(failed(error)),
                };
                if grant == Grant::DeleteOwnedAccounts
                    && !crate::admin::handlers::service_account::non_admin_may_access_owned_service_account(
                        &caller,
                        account.as_ref().map(|a| a.parent_user.as_str()),
                        true,
                    )
                {
                    return Ok(Outcome::Denied);
                }
                let edit = match locked.change(None, |rev| service_etag(store.id, id, rev) == target.etag) {
                    Ok(edit) => edit,
                    Err(error) => return Ok(failed(error)),
                };
                let mut changed = false;
                let result = edit.commit_tracked(&mut changed).await;
                Ok(confirm_change(result, changed, revoke_express_principal_cluster_wide(Some(&ctx), [id])).await)
            })
            .await
        }
        _ => Ok(Outcome::Denied),
    }
}

#[cfg(test)]
mod tests;
