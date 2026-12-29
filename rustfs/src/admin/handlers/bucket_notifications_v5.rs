// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! The bucket's subscriptions and independently authorized notification settings.

use super::admin_v5::read_json_body;
use super::bucket_settings_v5::{authenticate_settings_request, iam_access, settings_etag_mismatch, valid_settings_etag};
use super::module_switch::module_switch_etag;
use super::notification_rules_v5::{NotificationRule, RuleEdit, prepare_edit, subscriptions};
use super::target_directory_v5::validate_notification_binding;
use super::target_lists_v5::notification_choices;
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata, metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict,
};
use crate::admin::storage_api::error::StorageError;
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::notify_bucket_metadata_reload_with_context;
use crate::error::ApiError;
use crate::server::PersistedModuleSwitches;
use crate::storage::authorization::{authorize_bucket_setting_read, authorize_bucket_setting_write};
use http::StatusCode;
use matchit::Params;
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::sync::Arc;

pub(super) struct GetBucketNotificationsV5Handler;
pub(super) struct SaveBucketNotificationRuleV5Handler;
pub(super) struct RemoveBucketNotificationRuleV5Handler;

const RULES_ACTION: S3Action = S3Action::GetBucketNotificationAction;
const WRITE_ACTION: S3Action = S3Action::PutBucketNotificationAction;
const SAVE_METHOD: &str = "SaveBucketNotificationRule";
const REMOVE_METHOD: &str = "RemoveBucketNotificationRule";

#[derive(Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum Intent {
    Create,
    Update,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SaveRequest {
    intent: Intent,
    rule_id: Option<String>,
    rule: NotificationRule,
    etag: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RemoveRequest {
    rule_id: String,
    etag: String,
}

pub(super) fn revision(row: &BucketMetadata) -> String {
    let name = format!("buckets/{}/notifications", row.name);
    let mut digest = Sha256::new();
    digest.update(name.as_bytes());
    digest.update(row.bucket_incarnation_id.as_bytes());
    digest.update(row.notification_config_updated_at.unix_timestamp_nanos().to_be_bytes());
    digest.update(&row.notification_config_xml);
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

fn rules(row: &BucketMetadata, can_edit: bool, output: &mut Value) -> S3Result<()> {
    let raw = &row.notification_config_xml;
    let etag = revision(row);
    output["rules"] = json!({"state":"NOT_CONFIGURED","canEdit":can_edit,"etag":etag});
    if !raw.is_empty() {
        match subscriptions(raw, can_edit) {
            Ok((items, writable)) => {
                output["rules"]["state"] = json!("AVAILABLE");
                output["rules"]["canEdit"] = json!(writable);
                output["subscriptions"] = json!(items);
            }
            Err(err) if err.code() == &S3ErrorCode::NotImplemented => {
                output["rules"] = json!({"state":"UNSUPPORTED","canEdit":false});
            }
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        }
    }
    Ok(())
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
        let store = authenticate_settings_request(&mut req).await?;
        let Ok(snapshot) = BucketSettingsSnapshot::read(store, bucket).await else {
            iam_access(&req, bucket, vec![Action::S3Action(RULES_ACTION)]).await?;
            return Err(s3_error!(ServiceUnavailable));
        };
        response(&mut req, &app, bucket, &snapshot).await
    }
}

async fn response(
    req: &mut AdminRequest,
    app: &Arc<AppContext>,
    bucket: &str,
    snapshot: &BucketSettingsSnapshot,
) -> S3Result<AdminResponse> {
    if let Err(error) = authorize_bucket_setting_read(req.envelope_mut(), bucket, RULES_ACTION, snapshot).await {
        if error.code() == &S3ErrorCode::AccessDenied {
            return Err(error);
        }
        // A corrupt policy must not reveal a bucket to an unrelated caller.
        iam_access(req, bucket, vec![Action::S3Action(RULES_ACTION)]).await?;
        return Err(s3_error!(ServiceUnavailable));
    }
    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    let mut output = json!({"name":format!("buckets/{bucket}/notifications")});
    if let Err(state) = module(req, app, &mut output).await {
        output["module"] = json!({"state":state});
    }
    if let Err(state) = targets(req, app, &mut output).await {
        output["targets"] = json!({"state":state});
    }
    let writes_enabled = req.disabled_v5_methods.as_deref().is_none_or(|disabled| {
        [SAVE_METHOD, REMOVE_METHOD]
            .iter()
            .any(|method| !disabled.iter().any(|name| name.as_str() == *method))
    });
    let can_edit = writes_enabled
        && output["notifyEnabled"].as_bool() == Some(true)
        && authorize_bucket_setting_write(req.envelope_mut(), bucket, WRITE_ACTION, snapshot)
            .await
            .is_ok();
    rules(row, can_edit, &mut output)?;
    if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, app)) {
        return Err(s3_error!(ServiceUnavailable));
    }
    owned_json_response(StatusCode::OK, &output)
}

#[async_trait::async_trait]
impl Operation for SaveBucketNotificationRuleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let body: SaveRequest = read_json_body(&mut req).await?;
        if !valid_settings_etag(&body.etag) {
            return Err(s3_error!(InvalidArgument));
        }
        let edit = match (body.intent, body.rule_id) {
            (Intent::Create, id) => RuleEdit::Create(id, body.rule),
            (Intent::Update, Some(id)) if !id.trim().is_empty() => RuleEdit::Update(id, body.rule),
            _ => return Err(s3_error!(InvalidArgument, "UPDATE requires a ruleId")),
        };
        mutate(&mut req, bucket, &body.etag, edit).await
    }
}

#[async_trait::async_trait]
impl Operation for RemoveBucketNotificationRuleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let body: RemoveRequest = read_json_body(&mut req).await?;
        if !valid_settings_etag(&body.etag) {
            return Err(s3_error!(InvalidArgument));
        }
        if body.rule_id.trim().is_empty() {
            return Err(s3_error!(InvalidArgument, "ruleId is required"));
        }
        mutate(&mut req, bucket, &body.etag, RuleEdit::Remove(body.rule_id)).await
    }
}

async fn mutate(req: &mut AdminRequest, bucket: &str, etag: &str, edit: RuleEdit) -> S3Result<AdminResponse> {
    check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
    let store = authenticate_settings_request(req).await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let Ok(snapshot) = BucketSettingsSnapshot::read(store.clone(), bucket).await else {
        iam_access(req, bucket, vec![Action::S3Action(WRITE_ACTION)]).await?;
        return Err(s3_error!(ServiceUnavailable));
    };
    authorize_bucket_setting_write(req.envelope_mut(), bucket, WRITE_ACTION, &snapshot).await?;
    authorize_bucket_setting_read(req.envelope_mut(), bucket, RULES_ACTION, &snapshot).await?;
    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    if revision(row) != etag {
        return Err(settings_etag_mismatch());
    }
    let state = PersistedModuleSwitches::observe_from(store.clone())
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    if !state.notify_enabled {
        return Err(s3_error!(InvalidRequest, "notification module is disabled"));
    }
    let change = prepare_edit(&row.notification_config_xml, edit)?;
    if let Some(target) = &change.new_target {
        validate_notification_binding(req, &app, target).await?;
    }
    snapshot.replace_notification(change.xml).await.map_err(|error| match error {
        StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => settings_etag_mismatch(),
        _ => ApiError::from(error).into(),
    })?;
    notify_bucket_metadata_reload_with_context(
        bucket.to_owned(),
        "update bucket notification rule",
        req.envelope().request_context().cloned(),
        false,
        Some(app.clone()),
    )
    .await;
    let committed = BucketSettingsSnapshot::read(store, bucket).await.map_err(ApiError::from)?;
    if !committed
        .metadata()
        .is_some_and(|current| current.bucket_incarnation_id == row.bucket_incarnation_id)
    {
        return Err(settings_etag_mismatch());
    }
    response(req, &app, bucket, &committed).await
}
