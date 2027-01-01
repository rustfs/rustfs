// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Update exactly the direct assignments shown for one local user. Neither
//! group policy documents nor inherited permissions are part of this edit.

use super::{DirectoryRequest, User, mutations::write_error, user_etag};
use crate::admin::handlers::iam_directory_v5::IamWrite;
use crate::admin::handlers::{
    admin_v5::{read_limited_json_body, valid_etag},
    bucket_settings_v5::{authenticate_settings_request, present_request_id, present_value},
    groups_v5::batch,
    iam_directory_v5::{MAX_IAM_PATH_SEGMENT_BYTES, user_action_id},
    mutation_receipt_v5::{Admission, Request},
    pagination_v5::valid_id,
    policies::bindings_v5::PolicyBinding,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::utils::owned_json_response;
use crate::app::express_usecase::revoke_express_principal_cluster_wide;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_iam::sys::{PolicyBindingRecord, SITE_REPLICATOR_SERVICE_ACCOUNT, UserAccessRecord};
use rustfs_madmin::AccountStatus;
use rustfs_policy::policy::action::AdminAction;
use rustfs_protos::IamCacheRevision;
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_site_replication::PendingIamRemoval;
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(in crate::admin::handlers) struct SetUserAccessV5Handler;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Change {
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    policies: Option<Vec<String>>,
    #[serde(default)]
    add_groups: Vec<String>,
    #[serde(default)]
    remove_groups: Vec<String>,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

fn checked_names(items: &mut [String], prefix: &str) -> S3Result<()> {
    if items.len() > 100 {
        return Err(s3_error!(InvalidArgument));
    }
    for item in items.iter_mut() {
        let id = item
            .strip_prefix(prefix)
            .filter(|id| {
                valid_id(id)
                    && id.len() <= MAX_IAM_PATH_SEGMENT_BYTES
                    && !id.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
                    && !(prefix == "policies/" && id.contains(','))
            })
            .ok_or_else(|| s3_error!(InvalidArgument))?;
        *item = id.to_owned();
    }
    items.sort_unstable();
    if items.windows(2).any(|p| p[0] == p[1]) {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(())
}

impl Change {
    fn normalize(&mut self) -> S3Result<()> {
        if !valid_etag(&self.etag)
            || self.add_groups.len() + self.remove_groups.len() > 100
            || (self.add_groups.is_empty() && self.remove_groups.is_empty() && self.policies.is_none())
        {
            return Err(s3_error!(InvalidArgument));
        }
        checked_names(&mut self.add_groups, "groups/")?;
        checked_names(&mut self.remove_groups, "groups/")?;
        if self.add_groups.iter().any(|g| self.remove_groups.binary_search(g).is_ok()) {
            return Err(s3_error!(InvalidArgument));
        }
        if let Some(items) = &mut self.policies {
            checked_names(items, "policies/")?;
        }
        Ok(())
    }
}
async fn authorize(directory: &DirectoryRequest<'_>, actions: &[(AdminAction, usize)]) -> S3Result<()> {
    for &(action, count) in actions {
        for _ in 0..count {
            directory.require(action, None).await?;
        }
    }
    Ok(())
}

/// What the peers are told when the policies of a user are cleared, with the time of the record that this leaves here.
/// `None` if nothing is stored that could be cleared.
fn cleared_assignment(id: &str, direct: &PolicyBindingRecord) -> Option<PendingIamRemoval> {
    Some(PendingIamRemoval {
        user: id.to_owned(),
        principal: direct.principal_revision,
        mapping: Some(direct.mapping_revision?),
        started: direct.edit_at,
    })
}

fn access_etag(deployment: Uuid, id: &str, current: &UserAccessRecord) -> String {
    let mut hash = Sha256::new();
    hash.update(b"rustfs.admin.v5.user-access.v1");
    hash.update(PolicyBinding::revision(deployment, &format!("users/{id}"), &current.direct));
    for group in &current.groups {
        hash.update([0]);
        hash.update(group.as_bytes());
    }
    format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
}

pub(super) fn matching_revision(
    deployment: Uuid,
    user: &User,
    groups: &[String],
    policies: &[String],
    record: &UserAccessRecord,
) -> Option<String> {
    let id = &user.access_key;
    let expected = user_etag(deployment, id, record.direct.principal_revision);
    (user.etag.as_deref() == Some(expected.as_str())
        && record
            .groups
            .iter()
            .map(|id| format!("groups/{id}"))
            .eq(groups.iter().cloned())
        && record
            .direct
            .policies
            .iter()
            .map(|id| format!("policies/{id}"))
            .eq(policies.iter().cloned()))
    .then(|| access_etag(deployment, id, record))
}

fn response(id: &str, value: Value) -> S3Result<AdminResponse> {
    let status = match value["status"].as_str() {
        Some("ENABLED") => AccountStatus::Enabled,
        Some("DISABLED") => AccountStatus::Disabled,
        _ => return Err(s3_error!(ServiceUnavailable)),
    };
    let tag = |key: &str| {
        value[key]
            .as_str()
            .filter(|tag| valid_etag(tag))
            .map(str::to_owned)
            .ok_or_else(|| s3_error!(ServiceUnavailable))
    };
    let mut user = User::basic(id.to_owned(), status);
    user.etag = Some(tag("etag")?);
    user.access_etag = Some(tag("accessEtag")?);
    owned_json_response(StatusCode::OK, &user)
}

#[async_trait::async_trait]
impl Operation for SetUserAccessV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(MethodNotAllowed));
        }
        let store = authenticate_settings_request(&mut req).await?;
        let id = user_action_id(req.uri().path(), ":setAccess")?;
        if id.len() > 250 {
            return Err(s3_error!(InvalidArgument));
        }
        let mut change: Change = read_limited_json_body(&mut req, 64 * 1024).await?;
        change.normalize()?;
        // An explicit empty policy array is a replacement, not an omission.
        let actions = [
            (AdminAction::AttachPolicyAdminAction, usize::from(change.policies.is_some())),
            (AdminAction::AddUserToGroupAdminAction, change.add_groups.len()),
            (AdminAction::RemoveUserFromGroupAdminAction, change.remove_groups.len()),
        ];
        authorize(&DirectoryRequest::resolve(&req).await?, &actions).await?;
        let mut guards = IamWrite::acquire(
            &req,
            &store,
            "SetUserAccess",
            change.policies.is_some() && change.add_groups.is_empty() && change.remove_groups.is_empty(),
        )
        .await?;
        let current = authenticate_settings_request(&mut req).await?;
        guards.check(&current)?;
        let directory = DirectoryRequest::resolve(&req).await?;
        authorize(&directory, &actions).await?;
        if directory.disabled("GetUser") {
            return Err(s3_error!(ServiceUnavailable));
        }
        let ctx = directory.shared_context()?;
        let root = ctx.action_credentials().get().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if id == root.access_key || id == SITE_REPLICATOR_SERVICE_ACCOUNT {
            return Err(s3_error!(InvalidArgument));
        }
        let iam = ctx.iam().handle();
        let caller = if change.request_id.is_some() {
            Some(batch::owner(&req).await?)
        } else {
            None
        };
        let request = Request::for_owner(
            &req,
            "SetUserAccess",
            change.request_id.as_deref(),
            &(&id, &change.etag, &change.policies, &change.add_groups, &change.remove_groups),
            || caller.ok_or_else(|| s3_error!(AccessDenied)),
        )?;
        if let Some(value) = guards.lookup(&request, &ctx, &id).await? {
            return response(&id, value);
        }
        tokio::spawn(async move {
            let mut removal = None;
            let clearing = change.policies.as_ref().is_some_and(Vec::is_empty);
            let matches = |record: &UserAccessRecord| {
                if clearing && !record.direct.policies.is_empty() {
                    removal = cleared_assignment(&id, &record.direct);
                    if removal.is_none() {
                        return false;
                    }
                }
                access_etag(store.id, &id, record) == change.etag
            };
            let mut changed = false;
            let (permit, committed) = if let Some(site) = guards.site().cloned() {
                let policies = change.policies.as_deref().ok_or_else(|| s3_error!(InvalidArgument))?;
                let plan = iam
                    .prepare_user_policy_replacement(&id, policies, matches)
                    .await
                    .map_err(write_error)?;
                guards.prepare_replication(removal).await?;
                let permit = match request.begin(&store).await? {
                    Admission::Replay(value) => return response(&id, value),
                    Admission::Fresh(permit) => permit,
                };
                (permit, plan.commit_fenced(&mut changed, &site).await)
            } else {
                let plan = iam
                    .prepare_user_access(&id, &change.add_groups, &change.remove_groups, change.policies.as_deref(), matches)
                    .await
                    .map_err(write_error)?;
                guards.prepare_replication(removal).await?;
                let permit = match request.begin(&store).await? {
                    Admission::Replay(value) => return response(&id, value),
                    Admission::Fresh(permit) => permit,
                };
                (permit, plan.commit_tracked(&mut changed).await)
            };
            let next = guards
                .confirm(
                    committed.map_err(write_error),
                    changed,
                    revoke_express_principal_cluster_wide(Some(&ctx), [id.as_str()]),
                )
                .await?;
            let receipt = json!({
                "status":if next.status==AccountStatus::Enabled {"ENABLED"}else{"DISABLED"},
                "etag":user_etag(store.id,&id,next.direct.principal_revision),
                "accessEtag":access_etag(store.id, &id, &next),
            });
            let revision = IamCacheRevision::UserAccess {
                principal: next.direct.principal_revision,
                mapping: next.direct.mapping_revision,
            };
            guards.finish(permit, &ctx, &id, revision, &receipt).await?;
            response(&id, receipt)
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
    }
}

#[cfg(test)]
mod tests;
