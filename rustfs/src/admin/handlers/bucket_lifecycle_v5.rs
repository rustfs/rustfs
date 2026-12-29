// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read independent lifecycle sections and change one rule from its revision.

mod rule_input;

use super::admin_v5::read_json_body;
use super::bucket_settings_v5::{authenticate_settings_request, config_section, iam_access, present_request_id, without_nulls};
use super::hourly_lifecycle::require_hourly_lifecycle_support;
use super::mutation_receipt_v5::{Admission, Request};
use super::tier_lists_v5::{authorize_list_tiers, lifecycle_tier_choices};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata,
    metadata_sys::{BucketSettingsSnapshot, HourlyLifecycleRule, HourlyLifecycleUpdate},
    utils::{check_valid_bucket_name_strict, deserialize},
};
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::{publish_hourly_lifecycle_update, replace_bucket_standard_lifecycle};
use crate::error::ApiError;
use crate::storage::authorization::{authorize_bucket_setting_read, authorize_bucket_setting_write};
use http::StatusCode;
use matchit::Params;
use rule_input::StandardRule;
use rustfs_gateway_types::persistence::{
    PersistedLifecycleAnd, PersistedLifecycleConfiguration, PersistedLifecycleFilter, PersistedLifecycleRule,
    PersistedLifecycleTag,
};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::sync::Arc;
use uuid::Uuid;

pub(super) struct GetBucketLifecycleV5Handler;
pub(super) struct SaveBucketLifecycleRuleV5Handler;
pub(super) struct RemoveBucketLifecycleRuleV5Handler;

const READ_RULES: S3Action = S3Action::GetBucketLifecycleAction;
const WRITE_RULES: S3Action = S3Action::PutBucketLifecycleAction;
const READ_VERSIONING: S3Action = S3Action::GetBucketVersioningAction;

#[derive(Clone, Copy, Deserialize, Serialize)]
#[serde(rename_all = "UPPERCASE")]
enum LifecycleKind {
    Standard,
    Hourly,
}

#[derive(Clone, Copy, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
enum SaveIntent {
    Create,
    Update,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SaveRuleRequest {
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
    kind: LifecycleKind,
    intent: SaveIntent,
    rule_id: Option<String>,
    rule: Box<RawValue>,
    etag: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RemoveRuleRequest {
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
    kind: LifecycleKind,
    rule_id: String,
    etag: String,
}

#[derive(Serialize)]
enum RuleEdit<'a> {
    Create(&'a RawValue),
    Update(&'a str, &'a RawValue),
    Remove(&'a str),
}

fn tag(tag: &PersistedLifecycleTag) -> Value {
    without_nulls(json!({"key": tag.key, "value": tag.value}))
}

fn conjunction(and: &PersistedLifecycleAnd) -> Value {
    without_nulls(json!({
        "prefix": and.prefix,
        "tags": and.tags.as_ref().map(|tags| tags.iter().map(tag).collect::<Vec<_>>()),
        "objectSizeGreaterThan": and.object_size_greater_than.map(|size| size.to_string()),
        "objectSizeLessThan": and.object_size_less_than.map(|size| size.to_string()),
    }))
}

fn filter(filter: &PersistedLifecycleFilter) -> Value {
    without_nulls(json!({
        "prefix": filter.prefix,
        "tag": filter.tag.as_ref().map(tag),
        "and": filter.and.as_ref().map(conjunction),
        "objectSizeGreaterThan": filter.object_size_greater_than.map(|size| size.to_string()),
        "objectSizeLessThan": filter.object_size_less_than.map(|size| size.to_string()),
    }))
}

fn standard_rule(rule: &PersistedLifecycleRule) -> Value {
    without_nulls(json!({
        "id": rule.id,
        "status": rule.status,
        "prefix": rule.prefix,
        "filter": rule.filter.as_ref().map(filter),
        "expiration": rule.expiration.as_ref().map(|value| without_nulls(json!({
            "date":value.date, "days":value.days,
            "expiredObjectDeleteMarker":value.expired_object_delete_marker,
            "expiredObjectAllVersions":value.expired_object_all_versions,
        }))),
        "noncurrentVersionExpiration": rule.noncurrent_version_expiration.as_ref().map(|value| without_nulls(json!({
            "noncurrentDays":value.noncurrent_days, "newerNoncurrentVersions":value.newer_noncurrent_versions,
        }))),
        "transitions": rule.transitions.as_ref().map(|values| values.iter().map(|value| without_nulls(json!({
            "date":value.date, "days":value.days, "storageClass":value.storage_class,
        }))).collect::<Vec<_>>()),
        "noncurrentVersionTransitions": rule.noncurrent_version_transitions.as_ref().map(|values| {
            values.iter().map(|value| without_nulls(json!({
                "noncurrentDays":value.noncurrent_days, "newerNoncurrentVersions":value.newer_noncurrent_versions,
                "storageClass":value.storage_class,
            }))).collect::<Vec<_>>()
        }),
        "abortIncompleteMultipartUpload": rule.abort_incomplete_multipart_upload.as_ref().map(|value| {
            without_nulls(json!({"daysAfterInitiation":value.days_after_initiation}))
        }),
        "delMarkerExpiration": rule.del_marker_expiration.as_ref().map(|value| {
            without_nulls(json!({"days":value.days}))
        }),
    }))
}

fn standard_revision(row: &BucketMetadata) -> String {
    let mut hash = Sha256::new();
    hash.update(format!("buckets/{}/lifecycle/standard", row.name));
    hash.update(row.bucket_incarnation_id.as_bytes());
    hash.update(row.lifecycle_config_updated_at.unix_timestamp_nanos().to_be_bytes());
    hash.update(&row.lifecycle_config_xml);
    format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
}

fn anonymous_rule_handle(rule: &PersistedLifecycleRule, revision: &str) -> String {
    let mut hash = Sha256::new();
    hash.update(revision);
    hash.update(standard_rule(rule).to_string());
    format!("anonymous:{}", faster_hex::hex_string(&hash.finalize()))
}

fn standard(row: &BucketMetadata, output: &mut Value) -> Option<PersistedLifecycleConfiguration> {
    let raw = &row.lifecycle_config_xml;
    let etag = standard_revision(row);

    if raw.is_empty() {
        output["sections"]["standard"] = json!({"state":"NOT_CONFIGURED", "etag":etag});
        return None;
    }

    match deserialize::<PersistedLifecycleConfiguration>(raw) {
        Ok(config) if !config.rules.is_empty() => {
            output["sections"]["standard"] = json!({"state":"AVAILABLE", "etag":etag});
            if !standard_document_is_editable(raw) {
                output["sections"]["standard"]["editable"] = json!(false);
            }
            output["standardRules"] = json!(
                config
                    .rules
                    .iter()
                    .map(|rule| {
                        let mut output = standard_rule(rule);
                        if rule.id.as_deref().is_none_or(str::is_empty) {
                            output["ruleHandle"] = json!(anonymous_rule_handle(rule, &etag));
                        }
                        output
                    })
                    .collect::<Vec<_>>()
            );
            if let Some(minimum) = config.transition_default_minimum_object_size {
                output["transitionDefaultMinimumObjectSize"] = json!(minimum.as_str());
            }
            Some(config)
        }
        _ => {
            output["sections"]["standard"] = json!({"state":"UNAVAILABLE"});
            None
        }
    }
}

fn hourly_access(app: &AppContext) -> S3Result<()> {
    crate::license::license_check_for(Some(app)).map_err(|error| {
        if error.kind() == std::io::ErrorKind::PermissionDenied {
            s3_error!(AccessDenied)
        } else {
            s3_error!(ServiceUnavailable)
        }
    })?;
    Ok(())
}

async fn hourly(app: &AppContext, row: &BucketMetadata, output: &mut Value) -> Result<(), &'static str> {
    hourly_access(app).map_err(|error| access_state(&error))?;
    let metadata = app
        .object_store()
        .instance_bucket_metadata_sys()
        .await
        .map_err(|_| "UNAVAILABLE")?;
    let config = metadata
        .read_hourly_lifecycle_config(&row.name, row.bucket_incarnation_id)
        .await
        .map_err(|_| "UNAVAILABLE")?;
    let state = if config.rules.is_empty() {
        "NOT_CONFIGURED"
    } else {
        "AVAILABLE"
    };
    output["sections"]["hourly"] = json!({"state":state, "etag":format!("\"{}\"", config.revision)});
    output["hourly"] = json!(config);
    Ok(())
}

async fn tier_access(req: &AdminRequest) -> Result<(), &'static str> {
    if req
        .disabled_v5_methods
        .as_deref()
        .is_some_and(|methods| methods.iter().any(|name| name == "ListTiers"))
    {
        return Err("UNSUPPORTED");
    }
    let info = req.req_info().ok_or("UNAVAILABLE")?;
    let cred = info.cred.as_ref().ok_or("UNAVAILABLE")?;
    let owner = info.is_owner && cred.session_token.is_empty() && !cred.is_service_account();
    authorize_list_tiers(req, cred, owner)
        .await
        .map_err(|error| access_state(&error))?;
    Ok(())
}

async fn tiers(
    req: &AdminRequest,
    app: &AppContext,
    standard: Option<&PersistedLifecycleConfiguration>,
    output: &mut Value,
) -> Result<(), &'static str> {
    tier_access(req).await?;
    let mut references = BTreeSet::new();
    if let Some(config) = standard {
        for rule in &config.rules {
            references.extend(
                rule.transitions
                    .iter()
                    .flatten()
                    .filter_map(|value| value.storage_class.as_deref()),
            );
            references.extend(
                rule.noncurrent_version_transitions
                    .iter()
                    .flatten()
                    .filter_map(|value| value.storage_class.as_deref()),
            );
        }
    }
    let (choices, linked, token) = lifecycle_tier_choices(req, app, &references)
        .await
        .map_err(|_| "UNAVAILABLE")?;
    output["sections"]["tiers"] = json!({"state":"AVAILABLE"});
    output["tierChoices"] = json!(choices);
    output["referencedTiers"] = json!(linked);
    if let Some(token) = token {
        output["nextTierPageToken"] = json!(token);
    }
    Ok(())
}

fn access_state(error: &S3Error) -> &'static str {
    if error.code() == &S3ErrorCode::AccessDenied {
        "PERMISSION_DENIED"
    } else {
        "UNAVAILABLE"
    }
}

async fn unavailable<T>(req: &AdminRequest, bucket: &str, actions: impl IntoIterator<Item = S3Action>) -> S3Result<T> {
    for action in actions {
        if iam_access(req, bucket, vec![Action::S3Action(action)]).await.is_ok() {
            return Err(s3_error!(ServiceUnavailable));
        }
    }
    Err(s3_error!(AccessDenied))
}

#[async_trait::async_trait]
impl Operation for GetBucketLifecycleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument));
        }
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let store = authenticate_settings_request(&mut req).await?;
        let Ok(snapshot) = BucketSettingsSnapshot::read(store, bucket).await else {
            return unavailable(&req, bucket, [READ_RULES, READ_VERSIONING]).await;
        };
        let result = lifecycle_value(&mut req, &app, bucket, &snapshot).await?;
        owned_json_response(StatusCode::OK, &result)
    }
}

async fn lifecycle_value(
    req: &mut AdminRequest,
    app: &Arc<AppContext>,
    bucket: &str,
    snapshot: &BucketSettingsSnapshot,
) -> S3Result<Value> {
    let rules_access = authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_RULES, snapshot).await;
    let versioning_access = authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_VERSIONING, snapshot).await;
    if let (Err(rules), Err(versioning)) = (&rules_access, &versioning_access) {
        let failed = [
            (rules.code() != &S3ErrorCode::AccessDenied).then_some(READ_RULES),
            (versioning.code() != &S3ErrorCode::AccessDenied).then_some(READ_VERSIONING),
        ];
        return unavailable(req, bucket, failed.into_iter().flatten()).await;
    }
    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    let mut output = json!({"name":format!("buckets/{bucket}/lifecycle"), "sections":{}});
    let standard = match rules_access {
        Ok(()) => {
            let standard = standard(row, &mut output);
            if let Err(state) = hourly(app, row, &mut output).await {
                output["sections"]["hourly"] = json!({"state":state});
            }
            standard
        }
        Err(error) => {
            let state = access_state(&error);
            output["sections"]["standard"] = json!({"state":state});
            output["sections"]["hourly"] = json!({"state":state});
            None
        }
    };
    match versioning_access
        .map_err(|error| access_state(&error))
        .and_then(|()| config_section(snapshot, row, "versioning"))
    {
        Ok((status, value)) => {
            output["sections"]["versioning"] = status;
            if let Some(value) = value {
                output["versioning"] = value;
            }
        }
        Err(state) => output["sections"]["versioning"] = json!({"state":state}),
    }
    if let Err(state) = tiers(req, app, standard.as_ref(), &mut output).await {
        output["sections"]["tiers"] = json!({"state":state});
    }
    if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, app)) {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(output)
}

#[async_trait::async_trait]
impl Operation for SaveBucketLifecycleRuleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let store = authenticate_settings_request(&mut req).await?;
        let body: SaveRuleRequest = read_json_body(&mut req).await?;
        let edit = match (body.intent, body.rule_id.as_deref()) {
            (SaveIntent::Create, None) => RuleEdit::Create(&body.rule),
            (SaveIntent::Update, Some(id)) if !id.is_empty() => RuleEdit::Update(id, &body.rule),
            _ => return Err(s3_error!(InvalidArgument, "only UPDATE requires a ruleId")),
        };
        mutate(&mut req, store, bucket, body.kind, &body.etag, edit, body.request_id.as_deref()).await
    }
}

#[async_trait::async_trait]
impl Operation for RemoveBucketLifecycleRuleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let store = authenticate_settings_request(&mut req).await?;
        let body: RemoveRuleRequest = read_json_body(&mut req).await?;
        if body.rule_id.is_empty() {
            return Err(s3_error!(InvalidArgument, "ruleId is required"));
        }
        mutate(
            &mut req,
            store,
            bucket,
            body.kind,
            &body.etag,
            RuleEdit::Remove(&body.rule_id),
            body.request_id.as_deref(),
        )
        .await
    }
}

fn conflict() -> S3Error {
    let mut error = S3Error::new(S3ErrorCode::Custom("EtagMismatch".into()));
    error.set_status_code(StatusCode::CONFLICT);
    error
}

fn rule_index<T>(rules: &[T], matches: impl Fn(&T) -> bool) -> S3Result<usize> {
    let mut found = rules.iter().enumerate().filter(|(_, rule)| matches(rule));
    let (index, _) = found.next().ok_or_else(|| s3_error!(NoSuchKey, "lifecycle rule not found"))?;
    if found.next().is_some() {
        return Err(s3_error!(InvalidArgument, "lifecycle rule identifier is ambiguous"));
    }
    Ok(index)
}

fn standard_rule_from_json(input: &RawValue) -> S3Result<PersistedLifecycleRule> {
    serde_json::from_str::<StandardRule>(input.get())
        .map(Into::into)
        .map_err(|_| s3_error!(InvalidArgument, "invalid standard lifecycle rule"))
}

fn edit_standard(next: &mut PersistedLifecycleConfiguration, revision: &str, edit: RuleEdit<'_>) -> S3Result<()> {
    let rules = &mut next.rules;
    let index = |id: &str| {
        rule_index(rules, |rule| {
            rule.id
                .as_deref()
                .filter(|id| !id.is_empty())
                .map_or_else(|| anonymous_rule_handle(rule, revision) == id, |native_id| native_id == id)
        })
    };
    match edit {
        RuleEdit::Create(input) => {
            let mut rule = standard_rule_from_json(input)?;
            let id = rule.id.get_or_insert_with(|| uuid::Uuid::new_v4().to_string());
            if id.is_empty() || id.chars().count() > 255 || rules.iter().any(|rule| rule.id.as_deref() == Some(id.as_str())) {
                return Err(s3_error!(InvalidArgument, "invalid or duplicate lifecycle rule ID"));
            }
            rules.push(rule);
        }
        RuleEdit::Update(id, input) => {
            let index = index(id)?;
            let mut rule = standard_rule_from_json(input)?;
            let previous = &rules[index];
            if rule.id.is_some() && rule.id != previous.id {
                return Err(s3_error!(InvalidArgument, "lifecycle rule ID cannot be changed"));
            }
            rule.id.clone_from(&previous.id);
            rules[index] = rule;
        }
        RuleEdit::Remove(id) => {
            let index = index(id)?;
            rules.remove(index);
        }
    }
    Ok(())
}

// The typed lifecycle codec rejects unknown rule elements. Also reject root
// extensions and attributes that could be dropped when rewriting the document.
fn standard_document_is_editable(raw: &[u8]) -> bool {
    use quick_xml::events::Event;

    let mut reader = quick_xml::Reader::from_reader(raw);
    let mut depth = 0usize;
    loop {
        let (element, has_children) = match reader.read_event() {
            Ok(Event::Start(element)) => (element, true),
            Ok(Event::Empty(element)) => (element, false),
            Ok(Event::End(_)) if depth != 0 => {
                depth -= 1;
                continue;
            }
            Ok(Event::End(_) | Event::DocType(_)) | Err(_) => return false,
            Ok(Event::Eof) => return depth == 0,
            _ => continue,
        };
        if element.attributes().any(|attribute| {
            attribute.map_or(true, |attribute| {
                let key = attribute.key;
                let name = key.as_ref();
                name != "xmlns" && !name.starts_with("xmlns:")
            })
        }) {
            return false;
        }
        if depth == 1
            && !matches!(
                element.local_name().as_ref(),
                "Rule" | "ExpiryUpdatedAt" | "TransitionDefaultMinimumObjectSize"
            )
        {
            return false;
        }
        if has_children {
            depth += 1;
        }
    }
}

fn parse_hourly_rule(input: &RawValue) -> S3Result<HourlyLifecycleRule> {
    serde_json::from_str(input.get()).map_err(|_| s3_error!(InvalidArgument, "invalid hourly lifecycle rule"))
}

enum PreparedRule {
    Standard(PersistedLifecycleConfiguration, PersistedLifecycleConfiguration),
    Hourly(Uuid, u64, HourlyLifecycleUpdate),
}

fn prepare_standard(row: &BucketMetadata, etag: &str, edit: RuleEdit<'_>) -> S3Result<PreparedRule> {
    let current = standard_revision(row);
    if current != etag {
        return Err(conflict());
    }
    let raw = &row.lifecycle_config_xml;
    let previous = if raw.is_empty() {
        PersistedLifecycleConfiguration::default()
    } else {
        if !standard_document_is_editable(raw) {
            return Err(s3_error!(InvalidRequest, "stored standard lifecycle configuration is read-only"));
        }
        deserialize(raw).map_err(|_| s3_error!(ServiceUnavailable, "standard lifecycle configuration unavailable"))?
    };
    let mut next = previous.clone();
    edit_standard(&mut next, &current, edit)?;
    Ok(PreparedRule::Standard(previous, next))
}

async fn prepare_hourly(
    req: &AdminRequest,
    app: &Arc<AppContext>,
    row: &BucketMetadata,
    etag: &str,
    edit: RuleEdit<'_>,
) -> S3Result<PreparedRule> {
    let store = app.object_store();
    let generation = store.topology_generation();
    let metadata = store.instance_bucket_metadata_sys().await.map_err(ApiError::from)?;
    let current = metadata
        .read_hourly_lifecycle_config(&row.name, row.bucket_incarnation_id)
        .await
        .map_err(ApiError::from)?;
    if etag != format!("\"{}\"", current.revision) {
        return Err(conflict());
    }
    let mut update = HourlyLifecycleUpdate {
        version: current.version,
        rules: current.rules.clone(),
    };
    match edit {
        RuleEdit::Create(input) => update.rules.push(parse_hourly_rule(input)?),
        RuleEdit::Update(id, input) => {
            let index = rule_index(&update.rules, |rule| rule.id == id)?;
            let rule = parse_hourly_rule(input)?;
            if rule.id != id {
                return Err(s3_error!(InvalidArgument, "lifecycle rule ID cannot be changed"));
            }
            update.rules[index] = rule;
        }
        RuleEdit::Remove(id) => {
            let index = rule_index(&update.rules, |rule| rule.id == id)?;
            update.rules.remove(index);
        }
    }
    update.validate().map_err(|error| s3_error!(InvalidArgument, "{error}"))?;
    let server = req.envelope().server_context().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    require_hourly_lifecycle_support(app, &store, server).await?;
    Ok(PreparedRule::Hourly(current.revision, generation, update))
}

fn restrict_section(value: &mut Value, section: &str, state: &str) {
    value["sections"][section] = json!({"state":state});
    if let Some(object) = value.as_object_mut() {
        if section == "tiers" {
            for field in ["tierChoices", "referencedTiers", "nextTierPageToken"] {
                object.remove(field);
            }
        } else {
            object.remove(section);
        }
    }
}

async fn replay_lifecycle(
    req: &mut AdminRequest,
    app: &Arc<AppContext>,
    bucket: &str,
    incarnation: Uuid,
    mut saved: Value,
) -> S3Result<AdminResponse> {
    let latest = BucketSettingsSnapshot::read(app.object_store(), bucket)
        .await
        .map_err(ApiError::from)?;
    authorize_bucket_setting_write(req.envelope_mut(), bucket, WRITE_RULES, &latest).await?;
    authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_RULES, &latest).await?;
    let row = latest.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    if row.bucket_incarnation_id != incarnation {
        return Err(super::upload_v5::request_id_reused());
    }
    if let Err(error) = authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_VERSIONING, &latest).await {
        restrict_section(&mut saved, "versioning", access_state(&error));
    }
    if let Err(error) = hourly_access(app) {
        restrict_section(&mut saved, "hourly", access_state(&error));
    }
    if let Err(state) = tier_access(req).await {
        restrict_section(&mut saved, "tiers", state);
    }
    if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, app)) {
        return Err(s3_error!(ServiceUnavailable));
    }
    owned_json_response(StatusCode::OK, &saved)
}

async fn mutate(
    req: &mut AdminRequest,
    store: Arc<ECStore>,
    bucket: &str,
    kind: LifecycleKind,
    etag: &str,
    edit: RuleEdit<'_>,
    request_id: Option<&str>,
) -> S3Result<AdminResponse> {
    let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let Ok(snapshot) = BucketSettingsSnapshot::read(store.clone(), bucket).await else {
        return unavailable(req, bucket, [WRITE_RULES]).await;
    };
    authorize_bucket_setting_write(req.envelope_mut(), bucket, WRITE_RULES, &snapshot).await?;
    authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_RULES, &snapshot).await?;
    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    if matches!(kind, LifecycleKind::Hourly) {
        hourly_access(&app)?;
    }
    let incarnation = row.bucket_incarnation_id;
    let method = if matches!(edit, RuleEdit::Remove(_)) {
        "RemoveBucketLifecycleRule"
    } else {
        "SaveBucketLifecycleRule"
    };
    let replay = Request::new(req, method, request_id, &(bucket, incarnation, kind, etag, &edit))?;
    if let Some(saved) = replay.lookup(&store).await? {
        return replay_lifecycle(req, &app, bucket, incarnation, saved).await;
    }
    let change = match kind {
        LifecycleKind::Standard => prepare_standard(row, etag, edit),
        LifecycleKind::Hourly => prepare_hourly(req, &app, row, etag, edit).await,
    };
    let change = match change {
        Ok(change) => change,
        Err(error) if error.status_code() == Some(StatusCode::CONFLICT) => {
            let saved = replay.lookup(&store).await?.ok_or(error)?;
            return replay_lifecycle(req, &app, bucket, incarnation, saved).await;
        }
        Err(error) => return Err(error),
    };
    let permit = match replay.begin(&store).await? {
        Admission::Replay(saved) => return replay_lifecycle(req, &app, bucket, incarnation, saved).await,
        Admission::Fresh(permit) => permit,
    };
    match change {
        PreparedRule::Standard(previous, next) => {
            replace_bucket_standard_lifecycle(req.envelope(), bucket, &snapshot, &previous, next).await?;
        }
        PreparedRule::Hourly(revision, generation, update) => {
            let config = snapshot
                .replace_hourly_lifecycle(revision, generation, update)
                .await
                .map_err(|error| match error {
                    StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => conflict(),
                    _ => ApiError::from(error).into(),
                })?;
            publish_hourly_lifecycle_update(
                bucket.to_owned(),
                store.clone(),
                app.clone(),
                req.request_context().cloned(),
                &config,
            )
            .await;
        }
    }
    let committed = BucketSettingsSnapshot::read(store, bucket).await.map_err(ApiError::from)?;
    if request_id.is_some()
        && committed
            .metadata()
            .is_none_or(|current| current.bucket_incarnation_id != incarnation)
    {
        return Err(conflict());
    }
    let result = lifecycle_value(req, &app, bucket, &committed).await?;
    permit.finish(&result).await?;
    owned_json_response(StatusCode::OK, &result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lifecycle_replay_hides_revoked_details_and_tier_cursors() {
        let mut result = json!({
            "name":"buckets/archive/lifecycle",
            "sections":{
                "standard":{"state":"AVAILABLE","etag":"original"},
                "hourly":{"state":"AVAILABLE","etag":"hourly-version"},
                "versioning":{"state":"AVAILABLE","etag":"version"},
                "tiers":{"state":"AVAILABLE","sampleTime":"old"}
            },
            "standardRules":[{"id":"keep"}],
            "hourly":{"rules":[{}]},
            "versioning":"ENABLED",
            "tierChoices":[{"name":"cold"}],
            "referencedTiers":["cold"],
            "nextTierPageToken":"old"
        });
        restrict_section(&mut result, "versioning", "PERMISSION_DENIED");
        restrict_section(&mut result, "hourly", "UNAVAILABLE");
        restrict_section(&mut result, "tiers", "UNSUPPORTED");
        assert_eq!(
            result,
            json!({
                "name":"buckets/archive/lifecycle",
                "sections":{
                    "standard":{"state":"AVAILABLE","etag":"original"},
                    "hourly":{"state":"UNAVAILABLE"},
                    "versioning":{"state":"PERMISSION_DENIED"},
                    "tiers":{"state":"UNSUPPORTED"}
                },
                "standardRules":[{"id":"keep"}]
            })
        );
    }

    #[test]
    fn lifecycle_rule_request_ids_are_optional_and_canonical() {
        let save = json!({"kind":"STANDARD","intent":"CREATE","etag":"old","rule":{"id":"keep"}});
        let remove = json!({"kind":"HOURLY","ruleId":"keep","etag":"old"});
        assert!(
            serde_json::from_value::<SaveRuleRequest>(save.clone())
                .unwrap()
                .request_id
                .is_none()
        );
        assert!(
            serde_json::from_value::<RemoveRuleRequest>(remove.clone())
                .unwrap()
                .request_id
                .is_none()
        );
        let valid = Uuid::new_v4().to_string();
        for id in [json!(&valid), Value::Null, json!(""), json!(Uuid::nil()), json!("not-an-id")] {
            let expected = id.as_str() == Some(valid.as_str());
            let (mut update, mut delete) = (save.clone(), remove.clone());
            update["requestId"] = id.clone();
            delete["requestId"] = id;
            assert_eq!(serde_json::from_value::<SaveRuleRequest>(update).is_ok(), expected);
            assert_eq!(serde_json::from_value::<RemoveRuleRequest>(delete).is_ok(), expected);
        }
    }

    proptest::proptest! {
        #[test]
        fn standard_rule_edit_preserves_other_rules(days in 1i32..=365) {
            let raw = format!(r#"<LifecycleConfiguration><Rule><Status>Enabled</Status><Filter><Prefix>reports/</Prefix></Filter><Expiration><Days>{days}</Days></Expiration></Rule><Rule><ID>independent</ID><Status>Disabled</Status><Filter><Prefix>archive/</Prefix></Filter><AbortIncompleteMultipartUpload><DaysAfterInitiation>9</DaysAfterInitiation></AbortIncompleteMultipartUpload></Rule></LifecycleConfiguration>"#);
            proptest::prop_assert!(standard_document_is_editable(raw.as_bytes()));
            let original = deserialize::<PersistedLifecycleConfiguration>(raw.as_bytes()).expect("stored standard rules");
            let handle = anonymous_rule_handle(&original.rules[0], "first revision");
            proptest::prop_assert_ne!(&handle, &anonymous_rule_handle(&original.rules[0], "next revision"));
            let mut updated = original.clone();
            let input = serde_json::value::RawValue::from_string(
                format!(r#"{{"status":"Disabled","filter":{{"prefix":"reports/"}},"expiration":{{"days":{days}}}}}"#)
            ).expect("standard rule JSON");
            edit_standard(&mut updated, "first revision", RuleEdit::Update(&handle, &input)).expect("update anonymous rule");
            proptest::prop_assert_eq!(&updated.rules[1], &original.rules[1]);
            proptest::prop_assert_eq!(&updated.rules[0].expiration, &original.rules[0].expiration);
            proptest::prop_assert_eq!(updated.rules[0].status.as_str(), "Disabled");
            proptest::prop_assert!(updated.rules[0].id.is_none());

            let new_handle = anonymous_rule_handle(&updated.rules[0], "next revision");
            proptest::prop_assert!(edit_standard(&mut updated, "next revision", RuleEdit::Remove(&handle)).is_err());
            edit_standard(&mut updated, "next revision", RuleEdit::Remove(&new_handle)).expect("remove anonymous rule");
            proptest::prop_assert_eq!(&updated.rules, &original.rules[1..]);
        }

        #[test]
        fn standard_document_with_unknown_fields_stays_read_only(extension in "[A-Z][A-Za-z]{3,12}") {
            proptest::prop_assume!(!matches!(extension.as_str(), "Rule" | "ExpiryUpdatedAt"));
            let raw = format!("<LifecycleConfiguration><{extension}/></LifecycleConfiguration>");
            proptest::prop_assert!(!standard_document_is_editable(raw.as_bytes()));
            let raw = format!(r#"<LifecycleConfiguration><Rule {extension}="true"/></LifecycleConfiguration>"#);
            proptest::prop_assert!(!standard_document_is_editable(raw.as_bytes()));
        }
    }
}
