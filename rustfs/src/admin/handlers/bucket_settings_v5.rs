// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! Independent projections and access checks over one immutable bucket revision.

pub(super) use super::admin_v5::{etag_mismatch as settings_etag_mismatch, valid_etag as valid_settings_etag};
use super::admin_v5::{read_json_body, read_json_body_with_validated_query};
use super::mutation_receipt_v5::{Admission, Request};
use super::quota::{BucketQuotaV5, quota_read_actions_for_bucket};
use crate::admin::auth::{
    AdminResourceScope, authenticate_envelope_credentials_with_context,
    authorize_authenticated_admin_envelope_with_context_and_scope,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{current_region, object_store_from_envelope};
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata, metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict,
};
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::{
    replace_bucket_cors, replace_bucket_encryption, replace_bucket_object_lock_retention, replace_bucket_policy,
    replace_bucket_tags, replace_bucket_versioning_status,
};
use crate::storage::authorization::{authorize_bucket_setting_read, authorize_bucket_setting_write, bucket_navigation_hint};
use crate::storage::req_info::ReqInfo;
use http::StatusCode;
use matchit::Params;
use rustfs_bucket_engine::{BucketEngineBinding, OBJECT_ENGINE};
use rustfs_gateway_types::cors_tagging::{PersistedTag, PersistedTagging, parse_cors};
use rustfs_gateway_types::dto::{CorsConfiguration, CorsRule};
use rustfs_gateway_types::persistence::{
    PersistedBlockedEncryptionTypes, PersistedBucketEncryptionConfiguration, PersistedBucketEncryptionRule,
    PersistedDefaultRetention, PersistedEncryptionByDefault, PersistedObjectLockConfiguration, PersistedObjectLockRule,
    parse_bucket_encryption, parse_versioning,
};
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{marker::PhantomData, sync::Arc, time::Duration};
use url::form_urlencoded;

pub(crate) struct GetBucketSettingsV5Handler;
pub(crate) struct UpdateBucketSettingsV5Handler;
pub(crate) struct ClearBucketSettingV5Handler;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateTagsRequest {
    name: String,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    binding_etag: Option<String>,
    tags: Vec<BucketTag>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct UpdateCorsRequest {
    name: String,
    etag: String,
    #[serde(deserialize_with = "named_fields")]
    cors: CorsDocument,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CorsDocument {
    rules: Vec<NamedCorsRule>,
}

#[derive(Deserialize, Serialize)]
#[serde(transparent)]
struct NamedCorsRule(#[serde(deserialize_with = "named_fields")] CorsRuleRequest);

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CorsRuleRequest {
    #[serde(default)]
    allowed_headers: Vec<String>,
    allowed_methods: Vec<String>,
    allowed_origins: Vec<String>,
    #[serde(default)]
    expose_headers: Vec<String>,
    #[serde(default, deserialize_with = "present_value")]
    id: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    max_age_seconds: Option<i32>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct UpdateEncryptionRequest {
    name: String,
    etag: String,
    #[serde(deserialize_with = "named_fields")]
    encryption: EncryptionDocument,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct EncryptionDocument {
    rules: Vec<NamedEncryptionRule>,
}

#[derive(Deserialize, Serialize)]
#[serde(transparent)]
struct NamedEncryptionRule(#[serde(deserialize_with = "named_fields")] EncryptionRuleRequest);

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct EncryptionRuleRequest {
    sse_algorithm: String,
    #[serde(default, deserialize_with = "present_value")]
    kms_master_key_id: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    bucket_key_enabled: Option<bool>,
    #[serde(default, deserialize_with = "present_value")]
    blocked_encryption_types: Option<Vec<String>>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdatePolicyRequest {
    name: String,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    binding_etag: Option<String>,
    policy: Box<RawValue>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateObjectLockRequest {
    name: String,
    etag: String,
    object_lock: ObjectLockRequest,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ObjectLockRequest {
    enabled: bool,
    #[serde(default, deserialize_with = "present_value")]
    default_retention: Option<DefaultRetentionRequest>,
}

#[derive(Clone, Deserialize, serde::Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct DefaultRetentionRequest {
    mode: RetentionMode,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    days: Option<i32>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    years: Option<i32>,
}

impl From<DefaultRetentionRequest> for PersistedObjectLockRule {
    fn from(retention: DefaultRetentionRequest) -> Self {
        let mode = match retention.mode {
            RetentionMode::Governance => "GOVERNANCE",
            RetentionMode::Compliance => "COMPLIANCE",
        };
        Self {
            default_retention: Some(PersistedDefaultRetention {
                mode: Some(mode.to_owned()),
                days: retention.days,
                years: retention.years,
            }),
        }
    }
}

#[derive(Clone, Deserialize, serde::Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum RetentionMode {
    Governance,
    Compliance,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct UpdateVersioningRequest {
    name: String,
    etag: String,
    versioning: VersioningStatus,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum VersioningStatus {
    Enabled,
    Suspended,
}

impl VersioningStatus {
    fn as_s3(&self) -> &'static str {
        match self {
            Self::Enabled => "Enabled",
            Self::Suspended => "Suspended",
        }
    }
}

enum SettingsMutation {
    Tags(Option<PersistedTagging>),
    Cors(Option<CorsConfiguration>),
    Encryption(Option<PersistedBucketEncryptionConfiguration>),
    Policy(Option<Box<RawValue>>),
    ObjectLock(PersistedObjectLockConfiguration),
    Versioning(VersioningStatus),
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ClearSettingRequest {
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
    section: String,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    binding_etag: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct BucketTag {
    key: String,
    value: String,
}

pub(super) fn present_value<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(decoder: D) -> Result<Option<T>, D::Error> {
    T::deserialize(decoder).map(Some)
}

pub(super) fn named_fields<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(decoder: D) -> Result<T, D::Error> {
    struct NamedFields<T>(PhantomData<T>);

    impl<'de, T: Deserialize<'de>> serde::de::Visitor<'de> for NamedFields<T> {
        type Value = T;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("a JSON object")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(self, map: M) -> Result<T, M::Error> {
            T::deserialize(serde::de::value::MapAccessDeserializer::new(map))
        }
    }

    decoder.deserialize_map(NamedFields(PhantomData))
}

type Section = (&'static str, S3Action);
const SECTIONS: [Section; 7] = [
    ("policy", S3Action::GetBucketPolicyAction),
    ("encryption", S3Action::GetBucketEncryptionAction),
    ("cors", S3Action::GetBucketCorsAction),
    ("tags", S3Action::GetBucketTaggingAction),
    ("objectLock", S3Action::GetBucketObjectLockConfigurationAction),
    ("versioning", S3Action::GetBucketVersioningAction),
    ("quota", S3Action::GetBucketQuotaAction),
];

fn sections(query: Option<&str>) -> S3Result<Vec<Section>> {
    let Some(query) = query.filter(|raw| !raw.is_empty()) else {
        return Ok(SECTIONS.to_vec());
    };
    if query.split('&').any(str::is_empty) {
        return Err(s3_error!(InvalidArgument, "empty settings query parameter"));
    }
    let mut selected = Vec::new();
    for (key, value) in form_urlencoded::parse(query.as_bytes()) {
        let Some(section) = SECTIONS.iter().find(|(name, _)| *name == value).copied() else {
            return Err(s3_error!(InvalidArgument, "unknown bucket setting"));
        };
        if key != "sections" || selected.contains(&section) {
            return Err(s3_error!(InvalidArgument, "expected distinct sections parameters"));
        }
        selected.push(section);
    }
    Ok(selected)
}

fn settings_read(query: Option<&str>) -> S3Result<(Vec<Section>, bool)> {
    if let Some(raw) = query
        && !raw.contains('&')
        && let Some((key, value)) = form_urlencoded::parse(raw.as_bytes()).next()
        && key == "view"
    {
        return match value.as_ref() {
            "NAVIGATION" => Ok((SECTIONS.to_vec(), true)),
            "ENGINE" => Ok((vec![("engine", S3Action::GetBucketLocationAction)], false)),
            _ => Err(s3_error!(InvalidArgument, "unknown bucket settings view")),
        };
    }
    Ok((sections(query)?, false))
}

/// The persisted name remains available even if this node cannot serve the engine.
pub(super) fn engine_name(row: &BucketMetadata) -> S3Result<String> {
    let Some((bytes, _)) = row.engine_config() else {
        return Ok(OBJECT_ENGINE.to_owned());
    };
    let binding = BucketEngineBinding::from_slice(bytes)
        .map_err(|_| s3_error!(ServiceUnavailable, "bucket engine metadata unavailable"))?;
    Ok(binding.engine.into())
}

pub(super) async fn iam_access(req: &AdminRequest, bucket: &str, actions: Vec<Action>) -> S3Result<()> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        cred,
        info.is_owner,
        actions,
        AdminResourceScope::bucket(bucket),
    )
    .await
}

// A failed metadata or policy read cannot establish a grant. Only report the
// failure to a caller independently entitled to at least one affected read.
async fn unavailable(req: &AdminRequest, bucket: &str, failed: &[Section]) -> S3Result<AdminResponse> {
    let actions = failed
        .iter()
        .flat_map(|&(_, action)| {
            if action == S3Action::GetBucketQuotaAction {
                quota_read_actions_for_bucket(bucket)
            } else {
                vec![Action::S3Action(action)]
            }
        })
        .collect();
    iam_access(req, bucket, actions).await?;
    Err(s3_error!(ServiceUnavailable, "bucket settings unavailable"))
}

pub(super) fn without_nulls(mut value: Value) -> Value {
    if let Some(fields) = value.as_object_mut() {
        fields.retain(|_, value| !value.is_null());
    }
    value
}

const UNAVAILABLE: &str = "UNAVAILABLE";
const UNSUPPORTED: &str = "UNSUPPORTED";
const QUOTA_PROJECTION_TIMEOUT: Duration = Duration::from_millis(2_500);

fn encryption(bytes: &[u8]) -> Result<Value, &'static str> {
    let config = parse_bucket_encryption(bytes).map_err(|_| UNAVAILABLE)?;
    if config.rules.is_empty() {
        return Err(UNAVAILABLE);
    }
    let mut rules = Vec::with_capacity(config.rules.len());
    for (algorithm, key, bucket_key, blocked) in config.encryption_behavior() {
        match algorithm.as_deref() {
            Some("AES256" | "aws:kms" | "aws:kms:dsse") => {}
            Some(_) => return Err(UNSUPPORTED),
            None if blocked.is_none() || key.is_some() => return Err(UNAVAILABLE),
            None => {}
        }
        rules.push(without_nulls(json!({
            "sseAlgorithm": algorithm, "kmsMasterKeyId": key, "bucketKeyEnabled": bucket_key, "blockedEncryptionTypes": blocked
        })));
    }
    Ok(json!({"rules":rules}))
}

fn cors(bytes: &[u8]) -> Result<Value, &'static str> {
    let config = parse_cors(bytes).map_err(|_| UNAVAILABLE)?;
    if config.cors_rules.is_empty() {
        return Err(UNAVAILABLE);
    }
    let mut rules = Vec::with_capacity(config.cors_rules.len());
    for rule in config.cors_rules {
        if rule.allowed_origins.is_empty() || rule.allowed_methods.is_empty() || rule.max_age_seconds.is_some_and(|n| n < 0) {
            return Err(UNAVAILABLE);
        }
        rules.push(without_nulls(json!({
            "id":rule.id, "allowedOrigins":rule.allowed_origins, "allowedMethods":rule.allowed_methods,
            "allowedHeaders":rule.allowed_headers, "exposeHeaders":rule.expose_headers, "maxAgeSeconds":rule.max_age_seconds
        })));
    }
    Ok(json!({"rules":rules}))
}

fn object_lock(snapshot: &BucketSettingsSnapshot) -> Result<Value, &'static str> {
    let lock = snapshot.object_lock().map_err(|_| UNAVAILABLE)?.ok_or(UNAVAILABLE)?;
    let mut value = json!({"enabled":true});
    if let Some(retention) = lock.rule.and_then(|rule| rule.default_retention) {
        value["defaultRetention"] = without_nulls(json!({
            "mode":retention.mode, "days":retention.days, "years":retention.years
        }));
    }
    Ok(value)
}

pub(super) fn config_section(
    snapshot: &BucketSettingsSnapshot,
    row: &BucketMetadata,
    section: &str,
) -> Result<(Value, Option<Value>), &'static str> {
    let (raw, updated) = match section {
        "policy" => (&row.policy_config_json, row.policy_config_updated_at),
        "encryption" => (&row.encryption_config_xml, row.encryption_config_updated_at),
        "cors" => (&row.cors_config_xml, row.cors_config_updated_at),
        "tags" => (&row.tagging_config_xml, row.tagging_config_updated_at),
        "objectLock" => (&row.object_lock_config_xml, row.object_lock_config_updated_at),
        "versioning" => (&row.versioning_config_xml, row.versioning_config_updated_at),
        _ => return Err(UNSUPPORTED),
    };
    // An absent section also has a revision, used to protect first-time edits.
    let mut hash = Sha256::new();
    hash.update(format!("buckets/{}/settings/{section}", row.name));
    hash.update(row.bucket_incarnation_id.as_bytes());
    hash.update(updated.unix_timestamp_nanos().to_be_bytes());
    if section == "objectLock" {
        hash.update([u8::from(row.lock_enabled)]);
    }
    hash.update(raw);
    let etag = format!("\"{}\"", faster_hex::hex_string(&hash.finalize()));
    if raw.is_empty() && !(section == "objectLock" && row.lock_enabled) {
        return Ok((json!({"state":"NOT_CONFIGURED", "etag":etag}), None));
    }
    let value = match section {
        // The policy was decoded and validated by the shared authorization gate.
        // Project the original document to preserve AWS keys and ARN spelling.
        "policy" => serde_json::from_slice(raw).map_err(|_| UNAVAILABLE)?,
        "encryption" => encryption(raw)?,
        "cors" => cors(raw)?,
        "tags" => {
            let tags = snapshot.s3_tags().map_err(|_| UNAVAILABLE)?;
            if tags.tag_set.is_empty() {
                return Ok((json!({"state":"NOT_CONFIGURED", "etag":etag}), None));
            }
            Value::Array(
                tags.tag_set
                    .into_iter()
                    .map(|tag| json!({"key":tag.key, "value":tag.value}))
                    .collect(),
            )
        }
        "objectLock" => object_lock(snapshot)?,
        "versioning" => match parse_versioning(raw).map_err(|_| UNAVAILABLE)?.status.as_deref() {
            Some("Enabled") => json!("ENABLED"),
            Some("Suspended") => json!("SUSPENDED"),
            Some(_) => return Err(UNSUPPORTED),
            None => return Ok((json!({"state":"NOT_CONFIGURED", "etag":etag}), None)),
        },
        _ => return Err(UNSUPPORTED),
    };
    Ok((json!({"state":"AVAILABLE", "etag":etag}), Some(value)))
}

async fn quota_section(snapshot: &BucketSettingsSnapshot, bucket: &str) -> Result<(Value, Option<Value>), &'static str> {
    let (quota, sample_time) = snapshot.quota().await.map_err(|_| UNAVAILABLE)?;
    if quota.config.has_unsupported_reservation_protocol() {
        return Err(UNSUPPORTED);
    }
    let value = BucketQuotaV5::from_snapshot(bucket, &quota).map_err(|_| UNAVAILABLE)?;
    let mut status = json!({"state":"AVAILABLE", "etag":value.etag});
    if let Some(time) = sample_time.and_then(|time| jiff::Timestamp::try_from(time).ok()) {
        status["sampleTime"] = json!(time);
    }
    Ok((status, Some(serde_json::to_value(value).map_err(|_| UNAVAILABLE)?)))
}

#[cfg(feature = "bucket-engines")]
fn settings_binding_etag(row: &BucketMetadata, store: &Arc<crate::admin::storage_api::runtime::ECStore>) -> Option<String> {
    use crate::admin::runtime_sources::current_object_store_handle;
    use crate::admin::storage_api::bucket::metadata_sys::BucketEngineSnapshot;
    use crate::bucket_engine::dispatch;
    use crate::kvcache_engine::KV_CACHE_ENGINE;

    let (binding, updated_at) = row.engine_config()?;
    if !Arc::ptr_eq(store, &current_object_store_handle()?) {
        return None;
    }
    let bound = dispatch::bound_bucket(&row.name).ok()??;
    if bound.context.binding.engine.as_str() != KV_CACHE_ENGINE {
        return None;
    }
    let snapshot = BucketEngineSnapshot {
        binding: binding.to_vec(),
        bucket_incarnation: row.bucket_incarnation_id,
        updated_at,
    };
    super::kv_overview::verify_binding(&row.name, &snapshot, &bound).ok()?;
    Some(super::kv_overview::binding_etag(&row.name, &snapshot))
}

// Only the full settings view needs the editing controls. These are display
// hints for this caller and revision. Every mutation authorizes again.
async fn allowed_actions(req: &mut AdminRequest, bucket: &str, snapshot: &BucketSettingsSnapshot) -> Vec<&'static str> {
    let mut allowed = Vec::new();
    for action in [
        S3Action::PutBucketPolicyAction,
        S3Action::DeleteBucketPolicyAction,
        S3Action::PutBucketEncryptionAction,
        S3Action::PutBucketCorsAction,
        S3Action::DeleteBucketCorsAction,
        S3Action::PutBucketTaggingAction,
        S3Action::PutBucketObjectLockConfigurationAction,
        S3Action::PutBucketVersioningAction,
    ] {
        if authorize_bucket_setting_write(req.envelope_mut(), bucket, action, snapshot)
            .await
            .is_ok()
        {
            allowed.push(action.into());
        }
    }
    for action in [
        AdminAction::SetBucketQuotaAdminAction,
        AdminAction::GetBucketOnDemandMigrationAction,
    ] {
        if iam_access(req, bucket, vec![Action::AdminAction(action)]).await.is_ok() {
            allowed.push(action.into());
        }
    }
    allowed
}

// Match the signed S3 requests that the adjacent bucket pages would make.
// Only the objects entry may be shown on a potential, key-scoped upload grant.
async fn navigation(req: &AdminRequest, bucket: &str, snapshot: &BucketSettingsSnapshot) -> Vec<&'static str> {
    let Some(caller) = req.req_info() else { return Vec::new() };
    let mut entries = Vec::new();
    for (entry, action) in [
        ("OBJECTS", S3Action::ListBucketAction),
        ("OBJECTS", S3Action::PutObjectAction),
        ("EVENTS", S3Action::GetBucketNotificationAction),
        ("LIFECYCLE", S3Action::GetBucketLifecycleAction),
        ("REPLICATION", S3Action::GetReplicationConfigurationAction),
    ] {
        if entries.last() == Some(&entry) {
            continue;
        }
        let method = if action == S3Action::PutObjectAction {
            http::Method::PUT
        } else {
            http::Method::GET
        };
        let path = if action == S3Action::ListBucketAction {
            "/?prefix="
        } else {
            "/"
        };
        let info = ReqInfo {
            cred: caller.cred.clone(),
            is_owner: caller.is_owner,
            bucket: Some(bucket.to_owned()),
            suppress_denial_log: true,
            suppress_denial_audit: true,
            ..Default::default()
        };
        let mut probe = req
            .envelope()
            .fork_for_permission_probe(method, http::Uri::from_static(path), info);
        probe.set_permission_probe_auth_type(crate::auth::facts::AuthTypeCondition::RestHeader);
        if bucket_navigation_hint(&mut probe, action, snapshot).await {
            entries.push(entry);
        }
    }
    entries
}

#[async_trait::async_trait]
impl Operation for GetBucketSettingsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let (selected, include_navigation) = settings_read(req.uri().query())?;
        let store = if matches!(selected.as_slice(), [("engine", _)]) {
            authenticate_engine_request(&mut req).await?
        } else {
            authenticate_settings_request(&mut req).await?
        };
        let Ok(snapshot) = BucketSettingsSnapshot::read(Arc::clone(&store), bucket).await else {
            return unavailable(&req, bucket, &selected).await;
        };
        let mut result = json!({"name":format!("buckets/{bucket}/settings"), "sections":{}});
        let mut granted = false;
        let mut failed = Vec::new();
        for (name, action) in selected {
            let access = if action == S3Action::GetBucketQuotaAction {
                iam_access(&req, bucket, quota_read_actions_for_bucket(bucket)).await
            } else {
                authorize_bucket_setting_read(req.envelope_mut(), bucket, action, &snapshot).await
            };
            if let Err(error) = access {
                let state = if error.code() == &S3ErrorCode::AccessDenied {
                    "PERMISSION_DENIED"
                } else {
                    failed.push((name, action));
                    UNAVAILABLE
                };
                result["sections"][name] = json!({"state":state});
                continue;
            }
            granted = true;
            let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
            if name == "engine" {
                result["engine"] = json!(engine_name(row)?);
                result["sections"][name] = json!({"state":"AVAILABLE"});
                continue;
            }
            let projection = if name == "quota" {
                // Quota samples can wait on storage after the settings snapshot is available.
                tokio::time::timeout(QUOTA_PROJECTION_TIMEOUT, quota_section(&snapshot, bucket))
                    .await
                    .unwrap_or(Err(UNAVAILABLE))
            } else {
                config_section(&snapshot, row, name)
            };
            match projection {
                Ok((status, value)) => {
                    result["sections"][name] = status;
                    if let Some(value) = value {
                        result[name] = value;
                    }
                }
                Err(state) => result["sections"][name] = json!({"state":state}),
            }
        }
        if !granted {
            if !failed.is_empty() {
                return unavailable(&req, bucket, &failed).await;
            }
            if !include_navigation {
                return Err(s3_error!(AccessDenied));
            }
        }
        if include_navigation || req.uri().query().is_none_or(str::is_empty) {
            let actions = allowed_actions(&mut req, bucket, &snapshot).await;
            // A quota editor may open the configuration editor, but cannot see
            // quota usage, data or revisions from denied settings.
            if !granted && !actions.contains(&"admin:SetBucketQuota") {
                return Err(s3_error!(AccessDenied));
            }
            result["allowedActions"] = json!(actions);
        }
        if include_navigation {
            result["navigation"] = json!(navigation(&req, bucket, &snapshot).await);
        }
        #[cfg(feature = "bucket-engines")]
        if ["policy", "tags"]
            .iter()
            .any(|section| result["sections"][*section]["etag"].is_string())
            && let Some(etag) = snapshot.metadata().and_then(|row| settings_binding_etag(row, &store))
        {
            result["bindingEtag"] = Value::String(etag);
        }
        owned_json_response(StatusCode::OK, &result)
    }
}

/// Only the direct root identity can skip policy evaluation on an Admin request.
pub(super) async fn authenticate_engine_request(
    req: &mut AdminRequest,
) -> S3Result<Arc<crate::admin::storage_api::runtime::ECStore>> {
    let store = authenticate_settings_request(req).await?;
    let info = req.req_info_mut().ok_or_else(|| s3_error!(AccessDenied))?;
    let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    info.is_owner = info.is_owner && cred.session_token.is_empty() && !cred.is_service_account();
    Ok(store)
}

pub(super) async fn authenticate_settings_request(
    req: &mut AdminRequest,
) -> S3Result<Arc<crate::admin::storage_api::runtime::ECStore>> {
    if req.envelope().server_context().is_none() {
        return Err(s3_error!(ServiceUnavailable, "request context unavailable"));
    }
    let credentials = req.credentials().ok_or_else(|| s3_error!(AccessDenied))?;
    let (cred, is_owner) = authenticate_envelope_credentials_with_context(credentials, req.envelope()).await?;
    req.install_req_info(ReqInfo {
        cred: Some(cred),
        is_owner,
        region: current_region(),
        ..Default::default()
    });
    object_store_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))
}

pub(super) fn present_request_id<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Option<String>, D::Error> {
    let value = String::deserialize(decoder)?;
    if super::upload_v5::canonical_id(&value).is_none() {
        return Err(serde::de::Error::custom("requestId must be a canonical UUIDv4"));
    }
    Ok(Some(value))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateSettingsQuery {
    update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

fn update_settings_query(query: Option<&str>) -> S3Result<UpdateSettingsQuery> {
    let query: UpdateSettingsQuery = super::pagination_v5::parse_query(query)?;
    if !matches!(
        query.update_mask.as_str(),
        "tags" | "cors" | "encryption" | "policy" | "objectLock" | "versioning"
    ) {
        return Err(s3_error!(
            InvalidArgument,
            "updateMask must select tags, cors, encryption, policy, objectLock or versioning"
        ));
    }
    Ok(query)
}

struct SettingsRequest<'a> {
    method: &'static str,
    id: Option<&'a str>,
    update_digest: Option<[u8; 32]>,
}

impl SettingsRequest<'_> {
    async fn read_json_body_for_update<T: serde::de::DeserializeOwned + Serialize>(
        &mut self,
        req: &mut AdminRequest,
        limit: usize,
    ) -> S3Result<T> {
        let body = read_json_body_with_validated_query(req, limit).await?;
        // Bind the complete typed input before conversion consumes its fields.
        if self.id.is_some() {
            let bytes = zeroize::Zeroizing::new(serde_json::to_vec(&body).map_err(|_| s3_error!(ServiceUnavailable))?);
            self.update_digest = Some(Sha256::digest(bytes.as_slice()).into());
        }
        Ok(body)
    }
}

fn check_settings_binding(
    row: &BucketMetadata,
    _store: &Arc<crate::admin::storage_api::runtime::ECStore>,
    supplied: Option<&str>,
) -> S3Result<()> {
    if row.engine_config().is_none() {
        return if supplied.is_none() {
            Ok(())
        } else {
            Err(settings_etag_mismatch())
        };
    }
    #[cfg(feature = "bucket-engines")]
    if let Some(expected) = settings_binding_etag(row, _store) {
        if supplied == Some(expected.as_str()) {
            return Ok(());
        }
        return if supplied.is_some() {
            Err(settings_etag_mismatch())
        } else {
            Err(s3_error!(InvalidArgument, "bindingEtag is required for KV buckets"))
        };
    }
    Err(s3_error!(ServiceUnavailable, "bucket binding could not be verified"))
}

#[async_trait::async_trait]
impl Operation for UpdateBucketSettingsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let store = authenticate_settings_request(&mut req).await?;
        let expected_name = format!("buckets/{bucket}/settings");
        let query = update_settings_query(req.uri().query())?;
        let section = query.update_mask.as_str();
        let mut request = SettingsRequest {
            method: "UpdateBucketSettings",
            id: query.request_id.as_deref(),
            update_digest: None,
        };
        let (etag, binding, mutation) = if section == "tags" {
            let body: UpdateTagsRequest = request.read_json_body_for_update(&mut req, 16 * 1024).await?;
            if body.name != expected_name || body.tags.is_empty() {
                return Err(s3_error!(InvalidArgument, "a matching settings name and a nonempty tag set are required"));
            }
            let tagging = PersistedTagging {
                tag_set: body
                    .tags
                    .into_iter()
                    .map(|tag| PersistedTag {
                        key: Some(tag.key),
                        value: Some(tag.value),
                    })
                    .collect(),
            };
            (body.etag, body.binding_etag, SettingsMutation::Tags(Some(tagging)))
        } else if section == "cors" {
            let body: UpdateCorsRequest = request.read_json_body_for_update(&mut req, 128 * 1024).await?;
            if body.name != expected_name || body.cors.rules.is_empty() {
                return Err(s3_error!(
                    InvalidArgument,
                    "a matching settings name and at least one CORS rule are required"
                ));
            }
            let cors_rules = body
                .cors
                .rules
                .into_iter()
                .map(|NamedCorsRule(rule)| CorsRule {
                    allowed_headers: rule.allowed_headers,
                    allowed_methods: rule.allowed_methods,
                    allowed_origins: rule.allowed_origins,
                    expose_headers: rule.expose_headers,
                    id: rule.id,
                    max_age_seconds: rule.max_age_seconds,
                })
                .collect();
            (body.etag, None, SettingsMutation::Cors(Some(CorsConfiguration { cors_rules })))
        } else if section == "encryption" {
            let body: UpdateEncryptionRequest = request.read_json_body_for_update(&mut req, 128 * 1024).await?;
            if body.name != expected_name || body.encryption.rules.is_empty() {
                return Err(s3_error!(
                    InvalidArgument,
                    "a matching settings name and at least one encryption rule are required"
                ));
            }
            let rules = body
                .encryption
                .rules
                .into_iter()
                .map(|NamedEncryptionRule(rule)| PersistedBucketEncryptionRule {
                    apply_server_side_encryption_by_default: Some(PersistedEncryptionByDefault {
                        sse_algorithm: rule.sse_algorithm,
                        kms_master_key_id: rule.kms_master_key_id,
                    }),
                    bucket_key_enabled: rule.bucket_key_enabled,
                    blocked_encryption_types: rule
                        .blocked_encryption_types
                        .map(|encryption_types| PersistedBlockedEncryptionTypes { encryption_types }),
                })
                .collect();
            (
                body.etag,
                None,
                SettingsMutation::Encryption(Some(PersistedBucketEncryptionConfiguration { rules })),
            )
        } else if section == "policy" {
            let body: UpdatePolicyRequest = request.read_json_body_for_update(&mut req, 128 * 1024).await?;
            if body.name != expected_name || !body.policy.get().trim_start().starts_with('{') {
                return Err(s3_error!(InvalidArgument, "a matching settings name and a policy object are required"));
            }
            (body.etag, body.binding_etag, SettingsMutation::Policy(Some(body.policy)))
        } else if section == "objectLock" {
            let body: UpdateObjectLockRequest = request.read_json_body_for_update(&mut req, 128 * 1024).await?;
            if body.name != expected_name || !body.object_lock.enabled {
                return Err(s3_error!(
                    InvalidArgument,
                    "a matching settings name and enabled Object Lock are required"
                ));
            }
            let rule = body.object_lock.default_retention.map(PersistedObjectLockRule::from);
            (
                body.etag,
                None,
                SettingsMutation::ObjectLock(PersistedObjectLockConfiguration {
                    object_lock_enabled: Some("Enabled".to_owned()),
                    rule,
                }),
            )
        } else {
            let body: UpdateVersioningRequest = request.read_json_body_for_update(&mut req, 128 * 1024).await?;
            if body.name != expected_name {
                return Err(s3_error!(InvalidArgument, "a matching settings name is required"));
            }
            (body.etag, None, SettingsMutation::Versioning(body.versioning))
        };
        mutate_bucket_settings(&mut req, store, bucket, &etag, binding.as_deref(), mutation, request).await
    }
}

#[async_trait::async_trait]
impl Operation for ClearBucketSettingV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let store = authenticate_settings_request(&mut req).await?;
        let body: ClearSettingRequest = read_json_body(&mut req).await?;
        let mutation = match body.section.as_str() {
            "tags" => SettingsMutation::Tags(None),
            "cors" if body.binding_etag.is_none() => SettingsMutation::Cors(None),
            "encryption" if body.binding_etag.is_none() => SettingsMutation::Encryption(None),
            "policy" => SettingsMutation::Policy(None),
            "cors" | "encryption" => return Err(s3_error!(InvalidArgument, "bindingEtag is only supported for tags and policy")),
            _ => return Err(s3_error!(InvalidArgument, "only tags, cors, encryption and policy can be cleared")),
        };
        let request = SettingsRequest {
            method: "ClearBucketSetting",
            id: body.request_id.as_deref(),
            update_digest: None,
        };
        mutate_bucket_settings(&mut req, store, bucket, &body.etag, body.binding_etag.as_deref(), mutation, request).await
    }
}

fn hidden_setting(bucket: &str, section: &str, state: &str) -> Value {
    json!({
        "name":format!("buckets/{bucket}/settings"),
        "sections":{(section):{"state":state}}
    })
}

async fn mutate_bucket_settings(
    req: &mut AdminRequest,
    store: Arc<crate::admin::storage_api::runtime::ECStore>,
    bucket: &str,
    etag: &str,
    binding: Option<&str>,
    mutation: SettingsMutation,
    request: SettingsRequest<'_>,
) -> S3Result<AdminResponse> {
    if !valid_settings_etag(etag) || binding.is_some_and(|tag| !valid_settings_etag(tag)) {
        return Err(s3_error!(InvalidArgument, "invalid bucket settings etag"));
    }
    let (section, write_action, read_action) = match &mutation {
        SettingsMutation::Tags(_) => ("tags", S3Action::PutBucketTaggingAction, S3Action::GetBucketTaggingAction),
        SettingsMutation::Cors(Some(_)) => ("cors", S3Action::PutBucketCorsAction, S3Action::GetBucketCorsAction),
        SettingsMutation::Cors(None) => ("cors", S3Action::DeleteBucketCorsAction, S3Action::GetBucketCorsAction),
        SettingsMutation::Encryption(_) => {
            ("encryption", S3Action::PutBucketEncryptionAction, S3Action::GetBucketEncryptionAction)
        }
        SettingsMutation::Policy(Some(_)) => ("policy", S3Action::PutBucketPolicyAction, S3Action::GetBucketPolicyAction),
        SettingsMutation::Policy(None) => ("policy", S3Action::DeleteBucketPolicyAction, S3Action::GetBucketPolicyAction),
        SettingsMutation::ObjectLock(_) => (
            "objectLock",
            S3Action::PutBucketObjectLockConfigurationAction,
            S3Action::GetBucketObjectLockConfigurationAction,
        ),
        SettingsMutation::Versioning(_) => {
            ("versioning", S3Action::PutBucketVersioningAction, S3Action::GetBucketVersioningAction)
        }
    };
    let Ok(snapshot) = BucketSettingsSnapshot::read(store.clone(), bucket).await else {
        return unavailable(req, bucket, &[(section, write_action)]).await;
    };
    authorize_bucket_setting_write(req.envelope_mut(), bucket, write_action, &snapshot).await?;
    let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
    let expected_incarnation = row.bucket_incarnation_id;
    let replay = Request::new(
        req,
        request.method,
        request.id,
        &(bucket, expected_incarnation, section, etag, binding, request.update_digest),
    )?;
    let admission = if let Some(value) = replay.lookup(&store).await? {
        Admission::Replay(value)
    } else {
        let (status, _) =
            config_section(&snapshot, row, section).map_err(|_| s3_error!(ServiceUnavailable, "bucket settings unavailable"))?;
        if status["etag"].as_str() != Some(etag) {
            Admission::Replay(replay.lookup(&store).await?.ok_or_else(settings_etag_mismatch)?)
        } else {
            if matches!(section, "tags" | "policy") {
                check_settings_binding(row, &store, binding)?;
            }
            replay.begin(&store).await?
        }
    };
    let permit = match admission {
        Admission::Fresh(permit) => permit,
        Admission::Replay(value) => {
            // A racing write can change the bucket policy while the receipt is being read.
            let latest = BucketSettingsSnapshot::read(store.clone(), bucket)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?;
            authorize_bucket_setting_write(req.envelope_mut(), bucket, write_action, &latest).await?;
            let current = latest.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
            if current.bucket_incarnation_id != expected_incarnation {
                return Err(super::upload_v5::request_id_reused());
            }
            if matches!(section, "tags" | "policy") {
                check_settings_binding(current, &store, binding)?;
            }
            let projected = match authorize_bucket_setting_read(req.envelope_mut(), bucket, read_action, &latest).await {
                Ok(()) => value,
                Err(error) if error.code() == &S3ErrorCode::AccessDenied => hidden_setting(bucket, section, "PERMISSION_DENIED"),
                Err(_) => hidden_setting(bucket, section, UNAVAILABLE),
            };
            return owned_json_response(StatusCode::OK, &projected);
        }
    };
    let (revision, revision_of): (_, fn(&BucketMetadata) -> _) = match mutation {
        SettingsMutation::Tags(tags) => (replace_bucket_tags(req.envelope(), bucket, &snapshot, tags).await?, |row| {
            row.tagging_config_updated_at
        }),
        SettingsMutation::Cors(cors) => (replace_bucket_cors(req.envelope(), bucket, &snapshot, cors).await?, |row| {
            row.cors_config_updated_at
        }),
        SettingsMutation::Encryption(encryption) => {
            (replace_bucket_encryption(req.envelope(), bucket, &snapshot, encryption).await?, |row| {
                row.encryption_config_updated_at
            })
        }
        SettingsMutation::Policy(policy) => (
            replace_bucket_policy(req.envelope(), bucket, &snapshot, policy.as_deref().map(RawValue::get)).await?,
            |row| row.policy_config_updated_at,
        ),
        SettingsMutation::ObjectLock(config) => (
            replace_bucket_object_lock_retention(req.envelope(), bucket, &snapshot, &config).await?,
            |row| row.object_lock_config_updated_at,
        ),
        SettingsMutation::Versioning(status) => (
            replace_bucket_versioning_status(req.envelope(), bucket, &snapshot, status.as_s3()).await?,
            |row| row.versioning_config_updated_at,
        ),
    };

    let mut result = hidden_setting(bucket, section, UNAVAILABLE);
    // A readback failure or a later write cannot undo the completed mutation.
    if let Ok(committed) = BucketSettingsSnapshot::read(store.clone(), bucket).await
        && let Some(row) = committed.metadata()
        && row.bucket_incarnation_id == expected_incarnation
        && revision_of(row) == revision
    {
        match authorize_bucket_setting_read(req.envelope_mut(), bucket, read_action, &committed).await {
            Ok(()) => {
                if let Ok((status, value)) = config_section(&committed, row, section) {
                    result["sections"][section] = status;
                    if let Some(value) = value {
                        result[section] = value;
                    }
                    #[cfg(feature = "bucket-engines")]
                    if matches!(section, "tags" | "policy")
                        && let Some(etag) = settings_binding_etag(row, &store)
                    {
                        result["bindingEtag"] = Value::String(etag);
                    }
                }
            }
            Err(error) if error.code() == &S3ErrorCode::AccessDenied => {
                result["sections"][section]["state"] = json!("PERMISSION_DENIED");
            }
            Err(_) => {}
        }
    }
    permit.finish(&result).await?;
    owned_json_response(StatusCode::OK, &result)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn settings_update_receipt_binds_values_before_conversion() {
        use crate::admin::operation::test_support::TestRequest;
        use http::Method;

        async fn digest(body: &str, id: Option<&str>) -> S3Result<Option<[u8; 32]>> {
            let mut req = TestRequest::new(Method::PATCH, "/rustfs/admin/v5/buckets/archive/settings?updateMask=tags")
                .header("content-type", "application/json")
                .body(body.as_bytes().to_vec())
                .build();
            let mut update = SettingsRequest {
                method: "UpdateBucketSettings",
                id,
                update_digest: None,
            };
            let _: UpdateTagsRequest = update.read_json_body_for_update(&mut req, 16 * 1024).await?;
            Ok(update.update_digest)
        }
        let raw = r#"{"name":"buckets/archive/settings","etag":"old","tags":[{"key":"k","value":"v"}]}"#;
        let reordered = r#"{"tags":[{"value":"v","key":"k"}],"name":"buckets/archive/settings","etag":"old"}"#;
        let id = uuid::Uuid::new_v4().to_string();
        let supplied = Some(id.as_str());
        let binding = digest(raw, supplied).await.unwrap();
        assert!(binding.is_some());
        assert_eq!(binding, digest(reordered, supplied).await.unwrap());
        assert_ne!(binding, digest(&raw.replace("\"v\"", "\"other\""), supplied).await.unwrap());
        assert_ne!(binding, digest(&raw.replace("old", "new"), supplied).await.unwrap());
        assert!(digest(raw, None).await.unwrap().is_none());
        assert!(
            digest(&raw.replace("\"v\"", "\"v\",\"value\":\"again\""), supplied)
                .await
                .is_err()
        );
    }

    #[test]
    fn settings_only_accept_one_canonical_request_id_in_the_expected_location() {
        let id = "de305d54-75b4-431b-adb2-eb6b9e546014";
        for query in [
            format!("updateMask=tags&requestId={id}"),
            format!("requestId={id}&updateMask=tags"),
        ] {
            let parsed = update_settings_query(Some(&query)).unwrap();
            assert_eq!(parsed.update_mask, "tags");
            assert_eq!(parsed.request_id.as_deref(), Some(id));
            for extra in ["requestId", "updateMask", "other"] {
                let duplicated = format!("{query}&{extra}={id}");
                assert!(update_settings_query(Some(&duplicated)).is_err());
            }
        }
        let clear = json!({"section":"tags","etag":"old","requestId":id});
        assert_eq!(
            serde_json::from_value::<ClearSettingRequest>(clear)
                .unwrap()
                .request_id
                .as_deref(),
            Some(id)
        );
        for bad in [
            "",
            "null",
            "DE305D54-75B4-431B-ADB2-EB6B9E546014",
            "de305d54-75b4-131b-adb2-eb6b9e546014",
        ] {
            assert!(update_settings_query(Some(&format!("updateMask=tags&requestId={bad}"))).is_err());
        }
        assert!(serde_json::from_value::<ClearSettingRequest>(json!({"section":"tags","etag":"old","requestId":null})).is_err());
    }

    #[test]
    fn quota_projection_timeout_preserves_other_settings() {
        crate::app::gating_test_env::run_large_stack_test("bucket-settings-quota-timeout", || async {
            use crate::admin::operation::test_support::TestRequest;
            use crate::admin::runtime_sources::{AppContext, ServerContextSlot};
            use crate::admin::storage_api::contract::bucket::{BucketOperations as _, MakeBucketOptions};
            use crate::storage::storage_api::contract::namespace::NamespaceLocking as _;
            use crate::storage::storage_api::ecstore_disk::{BUCKET_META_PREFIX, RUSTFS_META_BUCKET};
            use http::Method;
            use rustfs_iam::store::Store as _;

            let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            let bucket = "quota-projection-timeout";
            store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
            BucketSettingsSnapshot::read(Arc::clone(&store), bucket)
                .await
                .unwrap()
                .replace_versioning_status("Enabled")
                .await
                .unwrap();

            rustfs_iam::store::object::ObjectStore::new(Arc::clone(&store))
                .save_iam_config(
                    json!({"version": 1}),
                    format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
                )
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(Arc::clone(&store)).await.unwrap();
            let context = Arc::new(AppContext::with_default_interfaces(
                Arc::clone(&store),
                iam,
                Arc::new(rustfs_kms::KmsServiceManager::new()),
            ));
            let access_key = "settings-test-root";
            let secret_key = "settings-test-secret";
            assert!(context.publish_action_credentials(rustfs_credentials::Credentials {
                access_key: access_key.to_owned(),
                secret_key: secret_key.to_owned(),
                status: "on".to_owned(),
                ..Default::default()
            }));
            let slot = ServerContextSlot::new();
            assert!(slot.install(context));

            let mut routes = matchit::Router::new();
            routes.insert("/rustfs/admin/v5/buckets/{bucket}/settings", ()).unwrap();
            let path = format!("/rustfs/admin/v5/buckets/{bucket}/settings");
            let read_settings = || async {
                let request = TestRequest::new(Method::GET, format!("{path}?sections=quota&sections=versioning&sections=tags"))
                    .extension(Arc::clone(&slot))
                    .credentials(access_key, secret_key, None)
                    .console_enabled(true)
                    .build();
                let (status, _, mut body) = tokio::time::timeout(
                    Duration::from_secs(8),
                    GetBucketSettingsV5Handler.call(request, routes.at(&path).unwrap().params),
                )
                .await
                .expect("settings request should complete")
                .unwrap()
                .into_parts();
                assert_eq!(status, StatusCode::OK);
                serde_json::from_slice::<Value>(&body.store_all_limited(4096).await.unwrap()).unwrap()
            };

            // Block the real quota usage reader while leaving bucket metadata readable.
            let usage_object = format!("{BUCKET_META_PREFIX}/{}", rustfs_data_usage::DATA_USAGE_OBJECT_NAME);
            let usage_lock = store.new_ns_lock(RUSTFS_META_BUCKET, &usage_object).await.unwrap();
            let mut writer = usage_lock.get_write_lock(Duration::from_secs(1)).await.unwrap();
            let partial = read_settings().await;
            assert_eq!(partial["sections"]["quota"], json!({"state": "UNAVAILABLE"}));
            assert!(partial.get("quota").is_none());
            assert_eq!(partial["versioning"], "ENABLED");
            assert!(partial["sections"]["versioning"]["etag"].is_string());
            assert_eq!(partial["sections"]["tags"]["state"], "NOT_CONFIGURED");
            assert!(partial.get("tags").is_none());
            assert!(writer.release());

            let recovered = read_settings().await;
            assert_eq!(recovered["sections"]["quota"]["state"], "AVAILABLE");
            assert_eq!(recovered["quota"]["mode"], "UNLIMITED");
            assert_eq!(recovered["sections"]["versioning"], partial["sections"]["versioning"]);
        });
    }

    proptest::proptest! {
        #[test]
        fn settings_query_requires_distinct_known_sections(
            value in "[a-zA-Z0-9_ %,+.-]{0,42}",
            index in 0usize..SECTIONS.len()
        ) {
            let (first, _) = SECTIONS[index];
            let mut query = form_urlencoded::Serializer::new(String::new());
            query.append_pair("sections", first).append_pair("sections", &value);
            let query = query.finish();
            let valid = first != value && SECTIONS.iter().any(|&(name, _)| name == value);
            proptest::prop_assert_eq!(sections(Some(&query)).is_ok(), valid);
            proptest::prop_assert_eq!(settings_read(Some(&query)).is_ok(), valid);
            let view = form_urlencoded::Serializer::new(String::new()).append_pair("view", &value).finish();
            proptest::prop_assert_eq!(settings_read(Some(&view)).is_ok(), matches!(value.as_str(), "NAVIGATION" | "ENGINE"));
            let mixed = format!("view=NAVIGATION&{query}");
            proptest::prop_assert!(settings_read(Some(&mixed)).is_err());
            let trailing = format!("{query}&");
            proptest::prop_assert!(sections(Some(&trailing)).is_err());
        }
    }

    proptest::proptest! {
        #[test]
        fn bucket_settings_update_mask_rejects_additional_query_pairs(extra in ".{0,128}") {
            for section in ["tags", "cors", "encryption", "policy", "objectLock", "versioning"] {
                let valid = format!("updateMask={section}");
                let selected = update_settings_query(Some(&valid)).unwrap();
                proptest::prop_assert_eq!(selected.update_mask, section);
                proptest::prop_assert!(selected.request_id.is_none());
                let invalid = format!("{valid}&requestId=de305d54-75b4-431b-adb2-eb6b9e546014&{extra}");
                proptest::prop_assert!(update_settings_query(Some(&invalid)).is_err());
            }
        }

        #[test]
        fn bucket_policy_requests_preserve_document_and_reject_duplicate_fields(id in "[a-z0-9]{1,32}") {
            let document = format!(r#"{{ "Id": "{id}", "Statement": [] }}"#);
            let base = r#""name":"buckets/photos/settings","etag":"a""#;
            let input = format!(r#"{{{base},"policy":{document}}}"#);
            let request: UpdatePolicyRequest = serde_json::from_str(&input).unwrap();
            proptest::prop_assert_eq!(request.policy.get(), document.as_str());
            let duplicate = format!(r#"{{{base},"policy":{document},"policy":{{}}}}"#);
            proptest::prop_assert!(serde_json::from_str::<UpdatePolicyRequest>(&duplicate).is_err());
            let absent = format!("{{{base}}}");
            proptest::prop_assert!(serde_json::from_str::<UpdatePolicyRequest>(&absent).is_err());
        }

        #[test]
        fn bucket_versioning_requests_only_accept_a_status(unknown in "[a-z]{1,32}") {
            let mut input = json!({
                "name":"buckets/photos/settings", "etag":"revision", "versioning":"ENABLED"
            });
            let request: UpdateVersioningRequest = serde_json::from_value(input.clone()).unwrap();
            proptest::prop_assert_eq!(request.versioning.as_s3(), "Enabled");
            input["versioning"] = Value::String(unknown);
            proptest::prop_assert!(serde_json::from_value::<UpdateVersioningRequest>(input.clone()).is_err());
            input["versioning"] = json!({"status":"SUSPENDED", "mfaDelete":"Disabled"});
            proptest::prop_assert!(serde_json::from_value::<UpdateVersioningRequest>(input).is_err());
        }

        #[test]
        fn bucket_object_lock_requests_require_named_retention_fields(days in 1i32..=36_500) {
            let mut input = json!({
                "name":"buckets/photos/settings", "etag":"revision",
                "objectLock":{"enabled":true, "defaultRetention":{"mode":"GOVERNANCE","days":days}}
            });
            let request: UpdateObjectLockRequest = serde_json::from_value(input.clone()).unwrap();
            proptest::prop_assert_eq!(request.object_lock.default_retention.unwrap().days, Some(days));
            input["objectLock"]["defaultRetention"]["extra"] = json!(false);
            proptest::prop_assert!(serde_json::from_value::<UpdateObjectLockRequest>(input.clone()).is_err());
            input["objectLock"]["defaultRetention"] = Value::Null;
            proptest::prop_assert!(serde_json::from_value::<UpdateObjectLockRequest>(input).is_err());
        }

        #[test]
        fn bucket_encryption_requests_require_named_nested_fields(key in "[a-z0-9]{1,32}") {
            let rule = json!({"sseAlgorithm":"aws:kms","kmsMasterKeyId":key,"bucketKeyEnabled":false});
            let mut body = json!({"name":"buckets/photos/settings","etag":"a","encryption":{"rules":[rule]}});
            proptest::prop_assert!(serde_json::from_value::<UpdateEncryptionRequest>(body.clone()).is_ok());
            for invalid in [
                json!([[rule]]),
                json!({"rules":[["aws:kms", "key", false, []]]}),
                json!({"rules":[rule],"extra":true}),
                json!({"rules":[{"sseAlgorithm":"aws:kms","kmsMasterKeyId":null}]}),
            ] {
                body["encryption"] = invalid;
                proptest::prop_assert!(serde_json::from_value::<UpdateEncryptionRequest>(body.clone()).is_err());
            }
        }

        #[test]
        fn bucket_cors_requests_require_named_nested_fields(origin in "[a-z]{1,24}") {
            let rule = json!({"allowedOrigins":[format!("https://{origin}.example")],"allowedMethods":["GET"]});
            let mut body = json!({"name":"buckets/photos/settings","etag":"a","cors":{"rules":[rule]}});
            proptest::prop_assert!(serde_json::from_value::<UpdateCorsRequest>(body.clone()).is_ok());
            for invalid in [
                json!([[rule]]),
                json!({"rules":[[[], ["GET"], ["https://example.test"], [], "rule", 0]]}),
                json!({"rules":[rule],"extra":true}),
                json!({"rules":[{"allowedOrigins":["https://example.test"],"allowedMethods":["GET"],"id":null}]}),
            ] {
                body["cors"] = invalid;
                proptest::prop_assert!(serde_json::from_value::<UpdateCorsRequest>(body.clone()).is_err());
            }
        }

        #[test]
        fn bucket_tag_write_requests_accept_only_expected_fields(extra in "[a-zA-Z0-9_]{1,32}") {
            let mut valid = json!({"name":"buckets/photos/settings","etag":"a","tags":[{"key":"team","value":"storage"}]});
            proptest::prop_assert!(serde_json::from_value::<UpdateTagsRequest>(valid.clone()).is_ok());
            if !valid.as_object().unwrap().contains_key(&extra) {
                valid[extra] = json!(true);
                proptest::prop_assert!(serde_json::from_value::<UpdateTagsRequest>(valid).is_err());
            }
        }
    }

    #[test]
    fn bucket_cors_requests_reject_duplicate_fields_and_mixed_sections() {
        for invalid in [
            r#"{"name":"buckets/photos/settings","etag":"a","cors":{"rules":[],"rules":[]}}"#,
            r#"{"name":"buckets/photos/settings","etag":"a","cors":{"rules":[{"allowedOrigins":["*"],"allowedMethods":["GET"],"id":"a","id":"b"}]}}"#,
            r#"{"name":"buckets/photos/settings","etag":"a","cors":{"rules":[]},"tags":[]}"#,
            r#"{"name":"buckets/photos/settings","etag":"a","cors":{"rules":[]},"bindingEtag":"b"}"#,
        ] {
            assert!(serde_json::from_str::<UpdateCorsRequest>(invalid).is_err(), "{invalid}");
        }
    }

    #[test]
    fn bucket_tag_writes_refuse_null_or_duplicate_preconditions() {
        for invalid in [
            r#"{"section":"tags","etag":"a","bindingEtag":null}"#,
            r#"{"section":"tags","etag":"a","etag":"b"}"#,
            r#"{"section":"tags","etag":"a","requestId":"retry"}"#,
            r#"{"section":"tags","etag":"a","requestId":null}"#,
        ] {
            assert!(serde_json::from_str::<ClearSettingRequest>(invalid).is_err(), "{invalid}");
        }
        assert!(valid_settings_etag(&format!("\"{}\"", "a".repeat(64))));
        assert!(!valid_settings_etag(&format!("\"{}\"", "g".repeat(64))));
    }

    #[test]
    fn settings_query_keeps_aws_names_out_of_section_identifiers() {
        assert_eq!(sections(None).unwrap(), SECTIONS);
        assert_eq!(sections(Some("sections=objectLock&sections=tags")).unwrap(), [SECTIONS[4], SECTIONS[3]]);
        for invalid in [
            "sections=Policy",
            "sections=tags,quota",
            "sections=%FF",
            "sections=tags&sect%69ons=tags",
            "section=tags",
        ] {
            assert!(sections(Some(invalid)).is_err(), "{invalid}");
        }
    }
}
