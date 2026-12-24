// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read a bucket's replication rules and configured target references from the same metadata revision.

use super::bucket_settings_v5::{authenticate_settings_request, iam_access, without_nulls};
use super::pagination_v5::{DirectoryPage, parse_query, valid_id};
use super::system::ReplicationCapabilities;
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata,
    metadata_sys::BucketSettingsSnapshot,
    replication::{effective_role_target_arn, site_replication_rule_deployment_id},
    target::{BucketTarget, BucketTargetType},
    utils::check_valid_bucket_name_strict,
};
use crate::admin::utils::owned_json_response;
use crate::storage::authorization::authorize_bucket_setting_read;
use http::StatusCode;
use matchit::Params;
use rustfs_gateway_types::persistence::{PersistedReplicationRule, PersistedReplicationTag};
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use time::OffsetDateTime;

pub(super) struct GetBucketReplicationV5Handler;
pub(super) struct ListReplicationTargetsV5Handler;

const READ_RULES: S3Action = S3Action::GetReplicationConfigurationAction;
const LIST_METHOD: &str = "ListReplicationTargets";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListQuery {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

fn state(error: &S3Error) -> Value {
    json!({"state": if error.code() == &S3ErrorCode::AccessDenied { "PERMISSION_DENIED" } else { "UNAVAILABLE" }})
}

fn revision(row: &BucketMetadata, name: &str, updated: OffsetDateTime, value: &[u8]) -> String {
    let mut digest = Sha256::new();
    digest.update(row.bucket_incarnation_id.as_bytes());
    digest.update(updated.unix_timestamp_nanos().to_be_bytes());
    digest.update(name.as_bytes());
    digest.update(value);
    format!("\"{}\"", faster_hex::hex_string(&digest.finalize()))
}

fn tag(value: &PersistedReplicationTag) -> Value {
    without_nulls(json!({"key": value.key, "value": value.value}))
}

fn rule_entry(rule: &PersistedReplicationRule, id: &str, arn: &str) -> Value {
    let filter = rule.filter.as_ref().map(|filter| {
        without_nulls(json!({
            "prefix": filter.prefix,
            "tag": filter.tag.as_ref().map(tag),
            "and": filter.and.as_ref().map(|and| without_nulls(json!({
                "prefix": and.prefix,
                "tags": and.tags.as_ref().map(|tags| tags.iter().map(tag).collect::<Vec<_>>()),
            }))),
        }))
    });
    without_nulls(json!({
        "ruleId": id,
        "readOnly": true,
        "targetArn": (!arn.is_empty()).then_some(arn),
        "rule": without_nulls(json!({
            "id": rule.id,
            "status": rule.status,
            "priority": rule.priority,
            "prefix": rule.prefix,
            "filter": filter,
            "destination": without_nulls(json!({
                "bucket": rule.destination.bucket,
                "storageClass": rule.destination.storage_class,
            })),
            "deleteMarkerReplication": rule.delete_marker_replication.as_ref().map(|v| without_nulls(json!({"status":v.status}))),
            "deleteReplication": rule.delete_replication.as_ref().map(|v| json!({"status":v.status})),
            "existingObjectReplication": rule.existing_object_replication.as_ref().map(|v| json!({"status":v.status})),
        })),
    }))
}

fn rule_target<'a>(role_target: Option<&'a str>, rule: &'a PersistedReplicationRule) -> &'a str {
    if site_replication_rule_deployment_id(rule).is_some() {
        rule.destination.bucket.trim()
    } else {
        role_target.unwrap_or_else(|| rule.destination.bucket.trim())
    }
}

fn rules<'a>(row: &'a BucketMetadata, output: &mut Value) -> Option<BTreeMap<&'a str, usize>> {
    let name = format!("buckets/{}/replication", row.name);
    let config = row.replication_config.as_ref().filter(|c| !c.rules.is_empty());
    if config.is_none() && !row.replication_config_xml.is_empty() {
        output["rules"] = json!({"state": "UNAVAILABLE"});
        return None;
    }
    let etag = revision(row, &name, row.replication_config_updated_at, &row.replication_config_xml);
    let Some(config) = config else {
        output["rules"] = json!({"state": "NOT_CONFIGURED", "etag": etag, "canEdit": false});
        return Some(BTreeMap::new());
    };
    let role = config.role.trim();
    if !role.is_empty() {
        output["role"] = json!(role);
    }
    let mut refs = BTreeMap::new();
    let role_target = effective_role_target_arn(config);
    let entries = config
        .rules
        .iter()
        .enumerate()
        .map(|(index, rule)| {
            let arn = rule_target(role_target, rule);
            *refs.entry(arn).or_default() += 1;
            let anonymous;
            let id = match rule.id.as_deref().filter(|id| !id.is_empty()) {
                Some(id) => id,
                None => {
                    anonymous = format!("anonymous:{index}:{}", etag.trim_matches('"'));
                    &anonymous
                }
            };
            rule_entry(rule, id, arn)
        })
        .collect::<Vec<_>>();
    output["rules"] = json!({"state": "AVAILABLE", "etag": etag, "canEdit": false});
    output["ruleEntries"] = json!(entries);
    Some(refs)
}

fn target(row: &BucketMetadata, target: &BucketTarget) -> Value {
    let name = format!("buckets/{}/replicationTargets/{}", row.name, target.arn);
    let etag = revision(row, &name, row.bucket_targets_config_updated_at, &[]);
    let endpoint = target.url().ok().map(|url| url.origin().ascii_serialization());
    without_nulls(json!({
        "name": name,
        "arn": target.arn,
        "source": without_nulls(json!({
            "provider": "S3",
            "endpoint": endpoint,
            "bucket": target.target_bucket,
            "region": (!target.region.is_empty()).then_some(&target.region),
        })),
        "options": {"replicationSync": target.replication_sync},
        "state": "UNKNOWN",
        "etag": etag,
    }))
}

fn target_rows(row: &BucketMetadata) -> S3Result<BTreeMap<String, Value>> {
    if row.bucket_targets_unreadable() {
        return Err(s3_error!(ServiceUnavailable));
    }
    let mut output = BTreeMap::new();
    for item in row.bucket_target_config.iter().flat_map(|config| &config.targets) {
        if item.target_type == BucketTargetType::ReplicationService
            && (!valid_id(&item.arn) || output.insert(item.arn.clone(), target(row, item)).is_some())
        {
            return Err(s3_error!(ServiceUnavailable));
        }
    }
    Ok(output)
}

async fn authorize_admin(req: &AdminRequest, scope: AdminResourceScope<'_>, action: AdminAction) -> S3Result<()> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let cred = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        cred,
        info.is_owner && cred.session_token.is_empty() && !cred.is_service_account(),
        vec![Action::AdminAction(action)],
        scope,
    )
    .await
}

fn valid_bucket(bucket: &str) -> S3Result<()> {
    check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
    if BucketMetadata::is_canonical_vector_storage_bucket_id(bucket) {
        return Err(s3_error!(NoSuchBucket));
    }
    Ok(())
}

fn page(
    req: &AdminRequest,
    row: &BucketMetadata,
    query: ListQuery,
    rows: BTreeMap<String, Value>,
) -> S3Result<(Vec<Value>, Option<String>)> {
    DirectoryPage::new(
        &format!("buckets/{}/replicationTargets", row.name),
        query.filter.as_deref(),
        false,
        query.page_size.as_deref(),
        query.page_token,
    )?
    .select(req, LIST_METHOD, &(&row.name, row.bucket_incarnation_id), rows)
}

fn include_targets(
    req: &AdminRequest,
    row: &BucketMetadata,
    refs: Option<&BTreeMap<&str, usize>>,
    output: &mut Value,
) -> S3Result<()> {
    let rows = target_rows(row)?;
    let linked = refs
        .into_iter()
        .flat_map(|refs| refs.keys())
        .filter_map(|arn| rows.get(*arn).map(|value| (*arn, value.clone())))
        .collect::<BTreeMap<_, _>>();
    let mut choices = BTreeSet::new();
    let (mut targets, next) = page(req, row, parse_query(None)?, rows)?;
    for value in &mut targets {
        if let Some(arn) = value["arn"].as_str() {
            choices.insert(arn.to_owned());
            if let Some(refs) = refs {
                value["referenceCount"] = json!(refs.get(arn).copied().unwrap_or(0));
            }
        }
    }
    output["targets"] = json!({"state":"AVAILABLE"});
    output["targetChoices"] = json!(targets);
    output["referencedTargets"] = json!(
        linked
            .into_iter()
            .filter(|(arn, _)| !choices.contains(*arn))
            .map(|(arn, mut value)| {
                value["referenceCount"] = json!(refs.and_then(|refs| refs.get(arn)).copied().unwrap_or(0));
                value
            })
            .collect::<Vec<_>>()
    );
    if let Some(next) = next {
        output["nextTargetPageToken"] = json!(next);
    }
    Ok(())
}

#[async_trait::async_trait]
impl Operation for GetBucketReplicationV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        if req.uri().query().is_some_and(|query| !query.is_empty()) {
            return Err(s3_error!(InvalidArgument));
        }
        let store = authenticate_settings_request(&mut req).await?;
        valid_bucket(bucket)?;
        let target_access = authorize_admin(&req, AdminResourceScope::bucket(bucket), AdminAction::GetBucketTargetAction).await;
        let snapshot = match BucketSettingsSnapshot::read(store, bucket).await {
            Ok(snapshot) => snapshot,
            Err(_) => {
                if target_access.is_ok() || iam_access(&req, bucket, vec![Action::S3Action(READ_RULES)]).await.is_ok() {
                    return Err(s3_error!(ServiceUnavailable));
                }
                return Err(s3_error!(AccessDenied));
            }
        };
        let rule_access = authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_RULES, &snapshot).await;
        if rule_access.is_err() && target_access.is_err() {
            if iam_access(&req, bucket, vec![Action::S3Action(READ_RULES)]).await.is_ok()
                && rule_access
                    .as_ref()
                    .is_err_and(|error| error.code() != &S3ErrorCode::AccessDenied)
            {
                return Err(s3_error!(ServiceUnavailable));
            }
            return Err(s3_error!(AccessDenied));
        }
        let snapshot = snapshot.with_replication_configs();
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        let mut output = json!({"name": format!("buckets/{bucket}/replication")});
        let refs = match rule_access {
            Ok(()) => rules(row, &mut output),
            Err(error) => {
                output["rules"] = state(&error);
                None
            }
        };
        if let Err(error) = target_access {
            output["targets"] = state(&error);
        } else if req
            .disabled_v5_methods
            .as_deref()
            .is_some_and(|methods| methods.iter().any(|name| name == LIST_METHOD))
        {
            output["targets"] = json!({"state":"UNSUPPORTED"});
        } else if include_targets(&req, row, refs.as_ref(), &mut output).is_err() {
            output["targets"] = json!({"state":"UNAVAILABLE"});
        }
        match authorize_admin(&req, AdminResourceScope::bucket(""), AdminAction::ServerInfoAdminAction).await {
            Ok(()) => {
                let capabilities = ReplicationCapabilities::current();
                output["capabilities"] = json!({"state":"AVAILABLE"});
                output["replicationCapabilities"] = json!(capabilities);
                output["supportedActions"] = if output["targets"]["state"] == "AVAILABLE" {
                    json!(["GetBucketReplication", LIST_METHOD])
                } else {
                    json!(["GetBucketReplication"])
                };
            }
            Err(error) => output["capabilities"] = state(&error),
        }
        owned_json_response(StatusCode::OK, &output)
    }
}

#[async_trait::async_trait]
impl Operation for ListReplicationTargetsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let store = authenticate_settings_request(&mut req).await?;
        if bucket == "-" {
            authorize_admin(&req, AdminResourceScope::bucket(""), AdminAction::GetBucketTargetAction).await?;
            return Err(s3_error!(NotImplemented, "cross-bucket replication target listing is unavailable"));
        }
        valid_bucket(bucket)?;
        authorize_admin(&req, AdminResourceScope::bucket(bucket), AdminAction::GetBucketTargetAction).await?;
        let query = parse_query(req.uri().query())?;
        let snapshot = BucketSettingsSnapshot::read(store, bucket)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let snapshot = snapshot.with_replication_configs();
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        let (targets, next) = page(&req, row, query, target_rows(row)?)?;
        let mut output = json!({"replicationTargets":targets});
        if let Some(next) = next {
            output["nextPageToken"] = json!(next);
        }
        owned_json_response(StatusCode::OK, &output)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::storage_api::bucket::target::{BucketTargets, Credentials};

    #[test]
    fn target_projection_keeps_only_the_endpoint_origin_and_public_fields() {
        let row = BucketMetadata::new("replicated");
        let mut item = BucketTarget {
            arn: "arn:rustfs:replication::id:destination".to_owned(),
            endpoint: "remote.test:9000".to_owned(),
            target_bucket: "destination".to_owned(),
            secure: true,
            credentials: Some(Credentials {
                secret_key: "redacted".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let projection = target(&row, &item);
        assert_eq!(projection["source"]["endpoint"], "https://remote.test:9000");
        assert!(!projection.to_string().contains("redacted"));
        item.endpoint = "https://user:redacted@remote.test".to_owned();
        assert!(target(&row, &item)["source"].get("endpoint").is_none());
    }

    #[test]
    fn bad_target_metadata_never_looks_empty() {
        let mut row = BucketMetadata::new("replicated");
        row.bucket_targets_config_json = b"{broken".to_vec();
        assert!(target_rows(&row).is_err());
        let item = BucketTarget {
            arn: "duplicate".to_owned(),
            target_type: BucketTargetType::ReplicationService,
            ..Default::default()
        };
        row.bucket_target_config = Some(BucketTargets {
            targets: vec![item.clone(), item],
        });
        assert!(target_rows(&row).is_err());
        row.bucket_targets_config_json.clear();
        row.bucket_target_config = None;
        assert!(target_rows(&row).unwrap().is_empty());
    }
}
