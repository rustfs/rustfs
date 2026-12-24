// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read the bucket lifecycle page without combining the grants of its sections.

use super::bucket_settings_v5::{authenticate_settings_request, config_section, iam_access, without_nulls};
use super::tier_lists_v5::{authorize_list_tiers, lifecycle_tier_choices};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata,
    metadata_sys::BucketSettingsSnapshot,
    utils::{check_valid_bucket_name_strict, deserialize},
};
use crate::admin::utils::owned_json_response;
use crate::storage::authorization::authorize_bucket_setting_read;
use http::StatusCode;
use matchit::Params;
use rustfs_gateway_types::persistence::{
    PersistedLifecycleAnd, PersistedLifecycleConfiguration, PersistedLifecycleFilter, PersistedLifecycleRule,
    PersistedLifecycleTag,
};
use rustfs_policy::policy::action::{Action, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::BTreeSet;
use std::sync::Arc;

pub(super) struct GetBucketLifecycleV5Handler;

const READ_RULES: S3Action = S3Action::GetBucketLifecycleAction;
const READ_VERSIONING: S3Action = S3Action::GetBucketVersioningAction;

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

fn standard(row: &BucketMetadata, output: &mut Value) -> Option<PersistedLifecycleConfiguration> {
    let raw = &row.lifecycle_config_xml;
    let mut hash = Sha256::new();
    hash.update(format!("buckets/{}/lifecycle/standard", row.name));
    hash.update(row.bucket_incarnation_id.as_bytes());
    hash.update(row.lifecycle_config_updated_at.unix_timestamp_nanos().to_be_bytes());
    hash.update(raw);
    let etag = format!("\"{}\"", faster_hex::hex_string(&hash.finalize()));

    if raw.is_empty() {
        output["sections"]["standard"] = json!({"state":"NOT_CONFIGURED", "etag":etag});
        return None;
    }

    match deserialize::<PersistedLifecycleConfiguration>(raw) {
        Ok(config) if !config.rules.is_empty() => {
            output["sections"]["standard"] = json!({"state":"AVAILABLE", "etag":etag});
            output["standardRules"] = json!(config.rules.iter().map(standard_rule).collect::<Vec<_>>());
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

async fn hourly(app: &AppContext, row: &BucketMetadata, output: &mut Value) -> Result<(), &'static str> {
    crate::license::license_check().map_err(|error| {
        if error.kind() == std::io::ErrorKind::PermissionDenied {
            "PERMISSION_DENIED"
        } else {
            "UNAVAILABLE"
        }
    })?;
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

async fn tiers(
    req: &AdminRequest,
    app: &AppContext,
    standard: Option<&PersistedLifecycleConfiguration>,
    output: &mut Value,
) -> Result<(), &'static str> {
    if req
        .disabled_v5_methods
        .as_deref()
        .is_some_and(|methods| methods.iter().any(|name| name == "ListTiers"))
    {
        return Err("UNSUPPORTED");
    }
    let info = req.req_info().ok_or("UNAVAILABLE")?;
    authorize_list_tiers(req, info.cred.as_ref().ok_or("UNAVAILABLE")?, info.is_owner)
        .await
        .map_err(|error| access_state(&error))?;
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

async fn unavailable(req: &AdminRequest, bucket: &str, actions: impl IntoIterator<Item = S3Action>) -> S3Result<AdminResponse> {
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
        let rules_access = authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_RULES, &snapshot).await;
        let versioning_access = authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_VERSIONING, &snapshot).await;
        if let (Err(rules), Err(versioning)) = (&rules_access, &versioning_access) {
            let failed = [
                (rules.code() != &S3ErrorCode::AccessDenied).then_some(READ_RULES),
                (versioning.code() != &S3ErrorCode::AccessDenied).then_some(READ_VERSIONING),
            ];
            return unavailable(&req, bucket, failed.into_iter().flatten()).await;
        }
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        let mut output = json!({"name":format!("buckets/{bucket}/lifecycle"), "sections":{}});
        let standard = match rules_access {
            Ok(()) => {
                let standard = standard(row, &mut output);
                if let Err(state) = hourly(&app, row, &mut output).await {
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
            .and_then(|()| config_section(&snapshot, row, "versioning"))
        {
            Ok((status, value)) => {
                output["sections"]["versioning"] = status;
                if let Some(value) = value {
                    output["versioning"] = value;
                }
            }
            Err(state) => output["sections"]["versioning"] = json!({"state":state}),
        }
        if let Err(state) = tiers(&req, &app, standard.as_ref(), &mut output).await {
            output["sections"]["tiers"] = json!({"state":state});
        }
        if !app_context_from_envelope(req.envelope()).is_some_and(|current| Arc::ptr_eq(&current, &app)) {
            return Err(s3_error!(ServiceUnavailable));
        }
        owned_json_response(StatusCode::OK, &output)
    }
}
