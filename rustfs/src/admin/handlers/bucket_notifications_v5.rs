// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The bucket's subscriptions and independently authorized notification settings.

use super::bucket_settings_v5::iam_access;
use super::module_switch::module_switch_etag;
use super::notification_rules_v5::subscriptions;
use super::target_lists_v5::notification_choices;
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope, current_region};
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata, metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict,
};
use crate::admin::utils::owned_json_response;
use crate::server::PersistedModuleSwitches;
use crate::storage::authorization::authorize_bucket_setting_read;
use crate::storage::req_info::ReqInfo;
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(super) struct GetBucketNotificationsV5Handler;

const RULES_ACTION: S3Action = S3Action::GetBucketNotificationAction;

fn rules(row: &BucketMetadata) -> S3Result<Value> {
    let name = format!("buckets/{}/notifications", row.name);
    let raw = &row.notification_config_xml;
    let mut digest = Sha256::new();
    digest.update(name.as_bytes());
    digest.update(row.bucket_incarnation_id.as_bytes());
    digest.update(row.notification_config_updated_at.unix_timestamp_nanos().to_be_bytes());
    digest.update(raw);
    let etag = format!("\"{}\"", faster_hex::hex_string(&digest.finalize()));
    let mut output = json!({"name":name, "rules":{"state":"NOT_CONFIGURED","canEdit":false,"etag":etag}});
    if !raw.is_empty() {
        match subscriptions(raw) {
            Ok(items) => {
                output["rules"]["state"] = json!("AVAILABLE");
                output["subscriptions"] = json!(items);
            }
            Err(err) if err.code() == &S3ErrorCode::NotImplemented => {
                output["rules"] = json!({"state":"UNSUPPORTED","canEdit":false});
            }
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        }
    }
    Ok(output)
}

// A bucket grant never authorizes a server-wide target list or module state.
async fn section_access(req: &AdminRequest, method: &str, action: AdminAction) -> Result<(), &'static str> {
    if req
        .disabled_v5_methods
        .as_deref()
        .is_some_and(|disabled| disabled.iter().any(|m| m == method))
    {
        return Err("UNSUPPORTED");
    }
    let info = req.req_info().ok_or("UNAVAILABLE")?;
    let cred = info.cred.as_ref().ok_or("UNAVAILABLE")?;
    authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        cred,
        info.is_owner && cred.session_token.is_empty() && !cred.is_service_account(),
        vec![Action::AdminAction(action)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await
    .map_err(|error| {
        if error.code() == &S3ErrorCode::AccessDenied {
            "PERMISSION_DENIED"
        } else {
            "UNAVAILABLE"
        }
    })
}

async fn module(req: &AdminRequest, app: &AppContext, output: &mut Value) -> Result<(), &'static str> {
    section_access(req, "GetModuleSwitches", AdminAction::ServerInfoAdminAction).await?;
    let store = app.object_store();
    let id = store.id;
    if id.is_nil() {
        return Err("UNAVAILABLE");
    }
    let state = PersistedModuleSwitches::observe_from(store)
        .await
        .map_err(|_| "UNAVAILABLE")?;
    let etag = module_switch_etag(id, state.persisted.map(|(_, generation)| generation));
    output["module"] = json!({"state":"AVAILABLE","etag":etag});
    output["notifyEnabled"] = json!(state.notify_enabled);
    Ok(())
}

async fn targets(req: &AdminRequest, app: &AppContext, output: &mut Value) -> Result<(), &'static str> {
    section_access(req, "ListNotificationTargets", AdminAction::GetBucketTargetAction).await?;
    let (choices, next) = notification_choices(req, app).await.map_err(|_| "UNAVAILABLE")?;
    output["targets"] = json!({"state":"AVAILABLE"});
    output["targetChoices"] = json!(choices);
    if let Some(token) = next {
        output["nextTargetPageToken"] = json!(token);
    }
    Ok(())
}

#[async_trait::async_trait]
impl Operation for GetBucketNotificationsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument));
        }
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let input = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
        let (cred, is_owner) = authenticate_envelope_credentials_with_context(input, req.envelope()).await?;
        req.install_req_info(ReqInfo {
            cred: Some(cred),
            is_owner,
            region: current_region(),
            ..Default::default()
        });
        let Ok(snapshot) = BucketSettingsSnapshot::read(app.object_store(), bucket).await else {
            iam_access(&req, bucket, vec![Action::S3Action(RULES_ACTION)]).await?;
            return Err(s3_error!(ServiceUnavailable));
        };
        if let Err(error) = authorize_bucket_setting_read(req.envelope_mut(), bucket, RULES_ACTION, &snapshot).await {
            if error.code() == &S3ErrorCode::AccessDenied {
                return Err(error);
            }
            // A corrupt policy must not reveal a bucket to an unrelated caller.
            iam_access(&req, bucket, vec![Action::S3Action(RULES_ACTION)]).await?;
            return Err(s3_error!(ServiceUnavailable));
        }
        let mut output = rules(snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?)?;
        if let Err(state) = module(&req, &app, &mut output).await {
            output["module"] = json!({"state":state});
        }
        if let Err(state) = targets(&req, &app, &mut output).await {
            output["targets"] = json!({"state":state});
        }
        if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &app)) {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(StatusCode::OK, &output)
    }
}
