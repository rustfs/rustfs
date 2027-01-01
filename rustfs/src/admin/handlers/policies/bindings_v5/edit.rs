// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Conditional direct assignments on the local IAM provider.

use super::{PolicyBinding, valid_segment};
use crate::admin::handlers::admin_v5::{etag_mismatch, read_limited_json_body, valid_etag};
use crate::admin::handlers::bucket_settings_v5::authenticate_settings_request;
use crate::admin::handlers::groups_v5::batch;
use crate::admin::handlers::iam_directory_v5::{DirectoryRequest, IamWrite, authorize};
use crate::admin::handlers::iam_error::iam_error_to_s3_error;
use crate::admin::handlers::mutation_receipt_v5::{Admission, Request};
use crate::admin::handlers::mutation_v5::present_request_id;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::AppContext;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::app::express_usecase::{revoke_express_iam_policy_cluster_wide, revoke_express_principal_cluster_wide};
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_iam::error::Error as IamError;
use rustfs_iam::sys::BindingChange;
use rustfs_policy::policy::action::AdminAction;
use rustfs_protos::IamCacheRevision;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::Deserialize;
use serde_json::Value;
use std::sync::Arc;

pub(in crate::admin::handlers) struct AttachPoliciesV5Handler;
pub(in crate::admin::handlers) struct DetachPoliciesV5Handler;
pub(in crate::admin::handlers) struct ReplacePolicyBindingsV5Handler;

#[derive(Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(in crate::admin::handlers) struct Mutation {
    principal: String,
    policies: Vec<String>,
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

impl Mutation {
    pub(in crate::admin::handlers) fn normalize_batch(&mut self) -> S3Result<&str> {
        if self.request_id.is_some() {
            return Err(s3_error!(InvalidArgument));
        }
        self.normalize(BindingChange::Replace)?;
        Ok(&self.principal)
    }

    pub(in crate::admin::handlers) fn into_batch(self) -> (String, Vec<String>, String) {
        (self.principal, self.policies, self.etag)
    }

    fn normalize(&mut self, change: BindingChange) -> S3Result<(&str, bool)> {
        if !valid_etag(&self.etag) || self.policies.len() > 100 || (change != BindingChange::Replace && self.policies.is_empty())
        {
            return Err(s3_error!(InvalidArgument));
        }
        let (kind, id) = self.principal.split_once('/').ok_or_else(|| s3_error!(InvalidArgument))?;
        if !matches!(kind, "users" | "groups")
            || id.len() > 250
            || !valid_segment(id)
            || id.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
        {
            return Err(s3_error!(InvalidArgument));
        }
        for policy in &mut self.policies {
            let key = policy
                .strip_prefix("policies/")
                .filter(|id| valid_segment(id) && !id.contains(',') && !id.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX))
                .ok_or_else(|| s3_error!(InvalidArgument))?;
            *policy = key.to_owned();
        }
        self.policies.sort_unstable();
        if self.policies.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(s3_error!(InvalidArgument));
        }
        Ok((id, kind == "groups"))
    }
}

fn write_error(error: IamError) -> S3Error {
    match error {
        IamError::PolicyRevisionMismatch => etag_mismatch(),
        IamError::IAMActionNotAllowed => s3_error!(InvalidArgument),
        IamError::NoSuchPolicy | IamError::NoSuchUser(_) | IamError::NoSuchGroup(_) | IamError::InvalidArgument => {
            iam_error_to_s3_error(error)
        }
        _ => s3_error!(ServiceUnavailable),
    }
}

pub(in crate::admin::handlers) async fn revoke_express_binding(app: &AppContext, id: &str, group: bool) -> S3Result<()> {
    if !group {
        return revoke_express_principal_cluster_wide(Some(app), [id]).await;
    }
    let Ok(description) = app.iam().handle().get_group_description(id).await else {
        // The affected principals cannot be isolated if membership is unavailable.
        return revoke_express_iam_policy_cluster_wide(Some(app)).await;
    };
    revoke_express_principal_cluster_wide(Some(app), description.members.iter().map(String::as_str)).await
}

fn replay(principal: &str, value: Value) -> S3Result<AdminResponse> {
    let row: PolicyBinding = serde_json::from_value(value).map_err(|_| s3_error!(ServiceUnavailable))?;
    if row.principal != principal
        || !valid_etag(&row.etag)
        || row.policies.iter().any(|p| {
            !p.strip_prefix("policies/")
                .is_some_and(|id| valid_segment(id) && !id.contains(','))
        })
        || row.policies.windows(2).any(|pair| pair[0] >= pair[1])
    {
        return Err(s3_error!(ServiceUnavailable));
    }
    owned_json_response(StatusCode::OK, &row)
}

async fn apply(
    mut req: AdminRequest,
    store: Arc<ECStore>,
    operation: &'static str,
    change: BindingChange,
    mut mutation: Mutation,
) -> S3Result<AdminResponse> {
    let (id, group) = mutation.normalize(change)?;
    let id = id.to_owned();
    // Only user mappings have a distributed generation and peer acknowledgement.
    let guards = IamWrite::acquire(&req, &store, operation, !group).await?;
    let app = DirectoryRequest::resolve(&req).await?.shared_context()?;
    if !group {
        let root = app.action_credentials().get().ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if crate::auth::constant_time_eq(&root.access_key, &id) {
            return Err(s3_error!(InvalidArgument));
        }
    }
    let iam = app.iam().handle();
    let current = authenticate_settings_request(&mut req).await?;
    guards.check(&current)?;
    let caller = authorize(&req, AdminAction::AttachPolicyAdminAction).await?;
    if !Arc::ptr_eq(&iam, &caller) {
        return Err(s3_error!(ServiceUnavailable));
    }
    let owner = if mutation.request_id.is_some() {
        Some(batch::owner(&req).await?)
    } else {
        None
    };
    let Mutation {
        principal,
        policies,
        etag,
        request_id,
    } = mutation;
    let claim = Request::for_owner(&req, operation, request_id.as_deref(), &(&principal, &policies, &etag), || {
        owner.ok_or_else(|| s3_error!(AccessDenied))
    })?;
    if let Some(value) = guards.lookup(&claim, &app, &id).await? {
        return replay(&principal, value);
    }

    let target = iam.lock_binding_target(&id, group).await.map_err(write_error)?;
    let mut edit = target
        .prepare(change, &policies, |record| PolicyBinding::revision(store.id, &principal, record) == etag)
        .await
        .map_err(write_error)?;
    if let Some(site) = guards.site() {
        edit.fence_user(site).await.map_err(write_error)?;
    }
    let permit = match claim.begin(&store).await? {
        Admission::Replay(value) => return replay(&principal, value),
        Admission::Fresh(permit) => permit,
    };
    let mut changed = false;
    let record = guards
        .confirm(
            edit.commit_tracked(&mut changed).await.map_err(write_error),
            changed,
            revoke_express_binding(&app, &id, group),
        )
        .await?;
    let row = PolicyBinding::from_record(store.id, principal, &record)?;
    let receipt = serde_json::to_value(&row).map_err(|_| s3_error!(ServiceUnavailable))?;
    if group {
        permit.finish(&receipt).await?;
    } else {
        let revision = IamCacheRevision::UserAccess {
            principal: record.principal_revision,
            mapping: record.mapping_revision,
        };
        guards.finish(permit, &app, &id, revision, &receipt).await?;
    }
    owned_json_response(StatusCode::OK, &row)
}

async fn run(mut req: AdminRequest, operation: &'static str, change: BindingChange) -> S3Result<AdminResponse> {
    if req.method() != Method::POST {
        return Err(s3_error!(MethodNotAllowed));
    }
    let store = authenticate_settings_request(&mut req).await?;
    authorize(&req, AdminAction::AttachPolicyAdminAction).await?;
    let mutation: Mutation = read_limited_json_body(&mut req, 64 * 1024).await?;
    // Request cancellation must not abandon an admitted assignment before its
    // durable response has been written.
    tokio::spawn(apply(req, store, operation, change, mutation))
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
}

#[async_trait::async_trait]
impl Operation for AttachPoliciesV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        run(req, "AttachPolicies", BindingChange::Attach).await
    }
}

#[async_trait::async_trait]
impl Operation for DetachPoliciesV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        run(req, "DetachPolicies", BindingChange::Detach).await
    }
}

#[async_trait::async_trait]
impl Operation for ReplacePolicyBindingsV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        run(req, "ReplacePolicyBindings", BindingChange::Replace).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;
    use uuid::Uuid;

    fn accepted(value: Value, change: BindingChange) -> bool {
        serde_json::from_value::<Mutation>(value).is_ok_and(|mut request| request.normalize(change).is_ok())
    }

    #[test]
    fn binding_changes_require_explicit_sets_and_a_local_principal() {
        let etag = format!("\"{}\"", "b".repeat(64));
        let empty = json!({"principal":"groups/ops","policies":[],"etag":etag});
        assert!(!accepted(empty.clone(), BindingChange::Attach));
        assert!(!accepted(empty.clone(), BindingChange::Detach));
        assert!(accepted(empty, BindingChange::Replace));
        let valid = json!({"principal":"users/test","policies":["policies/readonly"],"etag":etag,"requestId":Uuid::new_v4()});
        for change in [BindingChange::Attach, BindingChange::Detach, BindingChange::Replace] {
            assert!(accepted(valid.clone(), change));
            for (field, value) in [
                ("principal", json!("ldap/users/owner")),
                ("principal", json!("serviceAccounts/owner")),
                ("principal", json!("users/..")),
                ("principal", json!("users/user/group")),
                ("principal", json!(format!("groups/{}", "x".repeat(251)))),
                ("provider", json!("ldap")),
                ("policies", Value::Null),
                ("policies", json!(["policies/p", "policies/p"])),
                ("policies", json!(["p"])),
                ("policies", json!(["policies/p,q"])),
                ("policies", json!(["policies/ bad"])),
                ("policies", json!((0..101).map(|i| format!("policies/p{i}")).collect::<Vec<_>>())),
                ("requestId", Value::Null),
                ("requestId", json!(Uuid::nil())),
                ("etag", json!("*")),
            ] {
                let mut invalid = valid.clone();
                invalid[field] = value;
                assert!(!accepted(invalid, change));
            }
            for field in ["principal", "etag", "policies"] {
                let mut invalid = valid.clone();
                invalid.as_object_mut().unwrap().remove(field);
                assert!(!accepted(invalid, change));
            }
        }
        let upper = json!({"principal":format!("groups/{}", "é".repeat(125)),"policies":(0..100).map(|i|format!("policies/p{i}")).collect::<Vec<_>>(),"etag":etag});
        assert!(accepted(upper, BindingChange::Attach));
        let bad = json!({"principal":"users/example","etag":etag,"policies":["policies/readonly"]});
        assert!(replay("groups/example", bad).is_err());
    }

    proptest! {
        #[test]
        fn binding_changes_never_accept_extra_path_segments_or_duplicate_policies(id in "[A-Za-z0-9]{1,48}") {
            let etag = format!("\"{}\"", "a".repeat(64));
            let extra = json!({"principal":format!("groups/{id}/other"),"etag":etag,"policies":[]});
            prop_assert!(!accepted(extra, BindingChange::Replace));
            let duplicate = format!(r#"{{"principal":"users/{id}","etag":{},"policies":[],"policies":["policies/a"]}}"#, serde_json::to_string(&etag).unwrap());
            prop_assert!(serde_json::from_str::<Mutation>(&duplicate).is_err());
        }
    }
}
