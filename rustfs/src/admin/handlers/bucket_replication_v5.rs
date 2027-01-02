// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read and conditionally update bucket replication rules and remote targets.

use super::admin_v5::read_json_body;
use super::bucket_settings_v5::{
    authenticate_settings_request, iam_access, present_value, settings_etag_mismatch, valid_settings_etag, without_nulls,
};
use super::mutation_receipt_v5::{Admission, Request};
use super::pagination_v5::{DirectoryPage, parse_query, valid_id};
use super::replication::remove_remote_target;
use super::system::ReplicationCapabilities;
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata,
    metadata_sys::BucketSettingsSnapshot,
    replication::{OperatorRuleContract, effective_role_target_arn, site_replication_rule_deployment_id},
    target::{BucketTarget, BucketTargetType},
    target_sys::BucketTargetSys,
    utils::check_valid_bucket_name_strict,
};
use crate::admin::storage_api::error::StorageError;
use crate::admin::utils::owned_json_response;
use crate::app::bucket_usecase::{notify_bucket_metadata_reload_with_context, sr_bucket_meta_item};
use crate::error::ApiError;
use crate::site_replication::{acquire_site_removal_read_admission, site_replication_bucket_meta_hook};
use crate::storage::access_owned::bucket_replication_lifecycle::prepare_replication_config_edit;
use crate::storage::authorization::{authorize_bucket_setting_read, authorize_bucket_setting_write};
use crate::storage::storage_api::lock_bucket_targets_metadata;
use http::StatusCode;
use matchit::Params;
use percent_encoding::percent_decode_str;
use rustfs_gateway_types::persistence::{
    PersistedReplicationConfiguration, PersistedReplicationRule, PersistedReplicationTag, parse_replication,
};
use rustfs_policy::policy::action::{Action, AdminAction, S3Action};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::Deserialize;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use time::OffsetDateTime;

mod cross_bucket;
mod operation;
mod save;
mod save_request;

pub(super) use operation::{GetOperationV5Handler, ListOperationResultsV5Handler, ListOperationsV5Handler};
pub(super) use save::{SaveBucketReplicationRuleV5Handler, check_target_not_owned_by_site};
pub(super) use save_request::target_write::{CreateReplicationTargetV5Handler, UpdateReplicationTargetV5Handler};

pub(super) struct GetBucketReplicationV5Handler;
pub(super) struct ListReplicationTargetsV5Handler;
pub(super) struct DeleteReplicationTargetV5Handler;
pub(super) struct RemoveBucketReplicationRuleV5Handler;

const READ_RULES: S3Action = S3Action::GetReplicationConfigurationAction;
const WRITE_RULES: S3Action = S3Action::PutReplicationConfigurationAction;
const LIST_METHOD: &str = "ListReplicationTargets";
const REMOVE_METHOD: &str = "RemoveBucketReplicationRule";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ListQuery {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RemoveRequest {
    rule_id: String,
    etag: String,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DeleteTargetQuery {
    etag: String,
    request_id: Option<String>,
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

fn rule_id(rule: &PersistedReplicationRule, index: usize, etag: &str) -> String {
    match rule.id.as_deref().filter(|id| !id.is_empty()) {
        Some(id) => id.to_owned(),
        None => format!("anonymous:{index}:{}", etag.trim_matches('"')),
    }
}

fn rule_entry(rule: &PersistedReplicationRule, id: &str, arn: &str, read_only: bool) -> Value {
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
        "readOnly": read_only,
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

fn rules<'a>(row: &'a BucketMetadata, can_remove: bool, output: &mut Value) -> Option<BTreeMap<&'a str, usize>> {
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
    let ids = config
        .rules
        .iter()
        .enumerate()
        .map(|(index, rule)| rule_id(rule, index, &etag))
        .collect::<Vec<_>>();
    let mut counts = BTreeMap::new();
    for id in &ids {
        *counts.entry(id).or_insert(0usize) += 1;
    }
    let mut can_edit = false;
    let entries = config
        .rules
        .iter()
        .zip(&ids)
        .map(|(rule, id)| {
            let arn = rule_target(role_target, rule);
            *refs.entry(arn).or_default() += 1;
            let removable = can_remove && counts[id] == 1 && site_replication_rule_deployment_id(rule).is_none();
            can_edit |= removable;
            rule_entry(rule, id, arn, !removable)
        })
        .collect::<Vec<_>>();
    output["rules"] = json!({"state": "AVAILABLE", "etag": etag, "canEdit": can_edit});
    output["ruleEntries"] = json!(entries);
    Some(refs)
}

fn remove_rule(row: &BucketMetadata, id: &str, etag: &str) -> S3Result<Vec<u8>> {
    let raw = &row.replication_config_xml;
    let config = row.replication_config.as_ref().ok_or_else(|| {
        if raw.is_empty() {
            s3_error!(NoSuchKey, "replication rule not found")
        } else {
            s3_error!(ServiceUnavailable)
        }
    })?;
    let (index, _) = find_operator_rule(config, id, etag)?;
    remove_rule_xml(raw, config, index).ok_or_else(|| s3_error!(InvalidRequest, "replication document cannot be edited safely"))
}

fn find_operator_rule<'a>(
    config: &'a PersistedReplicationConfiguration,
    id: &str,
    etag: &str,
) -> S3Result<(usize, &'a PersistedReplicationRule)> {
    let mut matches = config
        .rules
        .iter()
        .enumerate()
        .filter(|(index, rule)| rule_id(rule, *index, etag) == id);
    let (index, rule) = matches
        .next()
        .ok_or_else(|| s3_error!(NoSuchKey, "replication rule not found"))?;
    if matches.next().is_some() {
        return Err(s3_error!(InvalidArgument, "replication rule identifier is ambiguous"));
    }
    if site_replication_rule_deployment_id(rule).is_some() {
        return Err(s3_error!(InvalidRequest, "site replication rules are managed by the site topology"));
    }
    Ok((index, rule))
}

// The typed reader can ignore top-level extensions. Keep everything outside
// the selected Rule byte-for-byte, and refuse to clear a document with extensions.
fn remove_rule_xml(raw: &[u8], config: &PersistedReplicationConfiguration, index: usize) -> Option<Vec<u8>> {
    let clear = config.rules.len() == 1;
    let range = rule_xml_range(raw, config.rules.len(), Some(index), clear, false)?;
    if clear {
        return Some(Vec::new());
    }
    let mut edited = raw.to_vec();
    edited.drain(range);
    let mut expected = config.clone();
    expected.rules.remove(index);
    (parse_replication(&edited).ok()? == expected).then_some(edited)
}

fn rule_xml_range(
    raw: &[u8],
    expected_rules: usize,
    index: Option<usize>,
    clear: bool,
    reject_qualified: bool,
) -> Option<std::ops::Range<usize>> {
    use quick_xml::events::Event;

    let mut reader = quick_xml::Reader::from_reader(raw);
    let mut depth = 0usize;
    let mut rule_count = 0usize;
    let mut start = None;
    let mut end = None;
    let mut root_end = None;
    let has_extension_attributes = |element: &quick_xml::events::BytesStart<'_>| {
        element.attributes().any(|attribute| {
            attribute.map_or(true, |attribute| {
                let name = attribute.key.as_ref();
                name != "xmlns" && !name.starts_with("xmlns:")
            })
        })
    };
    let has_unrepresented_markup = |element: &quick_xml::events::BytesStart<'_>| {
        element.name().as_ref() != element.local_name().as_ref() || element.attributes().next().is_some()
    };
    loop {
        let position = usize::try_from(reader.buffer_position()).ok()?;
        match reader.read_event().ok()? {
            Event::Start(element) => {
                let name = element.local_name();
                if depth == 0 && reject_qualified && element.name().as_ref() != "ReplicationConfiguration" {
                    return None;
                }
                if reject_qualified && start.is_some() && end.is_none() && has_unrepresented_markup(&element) {
                    return None;
                }
                if depth == 1 && name.as_ref() == "Rule" {
                    if Some(rule_count) == index {
                        if reject_qualified && has_unrepresented_markup(&element) {
                            return None;
                        }
                        start = Some(position);
                    }
                    rule_count += 1;
                } else if clear && depth == 1 && name.as_ref() != "Role" {
                    return None;
                }
                if clear && depth <= 1 && name.as_ref() != "Rule" && has_extension_attributes(&element) {
                    return None;
                }
                depth += 1;
            }
            Event::Empty(element)
                if reject_qualified && start.is_some() && end.is_none() && has_unrepresented_markup(&element) =>
            {
                return None;
            }
            Event::Empty(element)
                if depth == 1
                    && (element.local_name().as_ref() == "Rule"
                        || (clear && (element.local_name().as_ref() != "Role" || has_extension_attributes(&element)))) =>
            {
                return None;
            }
            Event::Text(text) if clear && depth == 1 && !text.as_ref().bytes().all(|byte| byte.is_ascii_whitespace()) => {
                return None;
            }
            Event::CData(_) | Event::GeneralRef(_) if clear && depth == 1 => return None,
            Event::End(_) => {
                depth = depth.checked_sub(1)?;
                if depth == 1 && start.is_some() && end.is_none() {
                    end = Some(usize::try_from(reader.buffer_position()).ok()?);
                } else if depth == 0 {
                    root_end = Some(position);
                }
            }
            Event::DocType(_) => return None,
            Event::Eof => break,
            _ => {}
        }
    }
    if depth != 0 || rule_count != expected_rules {
        return None;
    }
    if index.is_some() {
        Some(start?..end?)
    } else {
        let position = root_end?;
        Some(position..position)
    }
}

fn edit_replication_rule(
    row: &BucketMetadata,
    etag: &str,
    selected_rule: Option<&str>,
    mut edited: PersistedReplicationRule,
    target_arn: &str,
    fallback_id: uuid::Uuid,
) -> S3Result<(Vec<u8>, String)> {
    let empty = PersistedReplicationConfiguration::default();
    let config = match &row.replication_config {
        Some(config) => config,
        None if row.replication_config_xml.is_empty() => &empty,
        None => return Err(s3_error!(ServiceUnavailable)),
    };
    let role_target = effective_role_target_arn(config);
    if role_target.is_some_and(|role| role != target_arn) {
        return Err(s3_error!(InvalidRequest, "the rule must use the existing replication Role target"));
    }
    let index = if let Some(id) = selected_rule {
        let (index, current) = find_operator_rule(config, id, etag)?;
        if let Some(current_id) = current.id.as_deref().filter(|id| !id.is_empty()) {
            if edited.id.as_deref().is_some_and(|id| id != current_id) {
                return Err(s3_error!(InvalidArgument, "an existing replication rule ID is immutable"));
            }
            edited.id = Some(current_id.to_owned());
        }
        edited
            .source_selection_criteria
            .clone_from(&current.source_selection_criteria);
        let storage_class = edited.destination.storage_class.take();
        edited.destination.clone_from(&current.destination);
        edited.destination.storage_class = storage_class;
        Some(index)
    } else {
        None
    };
    let id = edited.id.take().unwrap_or_else(|| fallback_id.to_string());
    if id.is_empty() || id.len() > 255 || id.chars().any(char::is_control) {
        return Err(s3_error!(InvalidArgument, "invalid replication rule ID"));
    }
    if config
        .rules
        .iter()
        .enumerate()
        .any(|(position, rule)| Some(position) != index && rule.id.as_deref() == Some(id.as_str()))
    {
        return Err(s3_error!(InvalidRequest, "replication rule ID already exists"));
    }
    edited.id = Some(id.clone());
    if role_target.is_some() {
        let original = index.and_then(|index| config.rules.get(index)).or_else(|| {
            config
                .rules
                .iter()
                .find(|rule| site_replication_rule_deployment_id(rule).is_none())
        });
        edited.destination.bucket = original.map_or_else(|| target_arn.to_owned(), |rule| rule.destination.bucket.clone());
    } else {
        edited.destination.bucket = target_arn.to_owned();
    }
    if site_replication_rule_deployment_id(&edited).is_some() {
        return Err(s3_error!(InvalidRequest, "site replication rules are managed by the site topology"));
    }
    let data = save_rule_xml(&row.replication_config_xml, config, index, edited)
        .ok_or_else(|| s3_error!(InvalidRequest, "replication document cannot be edited safely"))?;
    Ok((data, id))
}

fn save_rule_xml(
    raw: &[u8],
    config: &PersistedReplicationConfiguration,
    index: Option<usize>,
    rule: PersistedReplicationRule,
) -> Option<Vec<u8>> {
    use rustfs_gateway_types::persistence::serialize_replication;

    if raw.is_empty() {
        if index.is_some() || !config.rules.is_empty() || !config.role.is_empty() {
            return None;
        }
        return serialize_replication(&PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![rule],
        })
        .ok();
    }
    // Validate the original bytes before replacing any rule the codec cannot represent.
    if &parse_replication(raw).ok()? != config {
        return None;
    }
    let range = rule_xml_range(raw, config.rules.len(), index, false, true)?;
    let single = serialize_replication(&PersistedReplicationConfiguration {
        role: String::new(),
        rules: vec![rule.clone()],
    })
    .ok()?;
    let replacement = rule_xml_range(&single, 1, Some(0), false, true)?;
    let mut edited = raw.to_vec();
    edited.splice(range, single[replacement].iter().copied());
    let mut expected = config.clone();
    if let Some(index) = index {
        *expected.rules.get_mut(index)? = rule;
    } else {
        expected.rules.push(rule);
    }
    (parse_replication(&edited).ok()? == expected).then_some(edited)
}

fn target_etag(row: &BucketMetadata, arn: &str) -> String {
    let name = format!("buckets/{}/replicationTargets/{arn}", row.name);
    revision(row, &name, row.bucket_targets_config_updated_at, &[])
}

fn target(row: &BucketMetadata, target: &BucketTarget) -> Value {
    target_at(row, target, row.bucket_targets_config_updated_at)
}

fn target_at(row: &BucketMetadata, target: &BucketTarget, updated: OffsetDateTime) -> Value {
    let name = format!("buckets/{}/replicationTargets/{}", row.name, target.arn);
    let etag = revision(row, &name, updated, &[]);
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
        "options": without_nulls(json!({
            "replicationSync": target.replication_sync,
            "skipTlsVerify": target.skip_tls_verify,
            "hasCaCert": !target.ca_cert_pem.is_empty(),
            "hasCredentials": target.credentials.is_some(),
            "deploymentId": target.deployment_id,
            "accessKeyFingerprint": target.credentials.as_ref().map(|credentials| {
                faster_hex::hex_string(&Sha256::digest(credentials.access_key.as_bytes()))
            }),
            "healthCheckDuration": target.health_check_duration.as_nanos().to_string(),
            "storageClass": target.storage_class,
            "bandwidthLimit": target.bandwidth_limit,
            "disableProxy": target.disable_proxy,
            "path": target.path,
            "adminEndpoint": target.replica_repair_endpoint.as_ref().and_then(|endpoint| endpoint.deployment_id.map(|_| &endpoint.origin)),
        })),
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
            Ok(()) => {
                let enabled = req
                    .disabled_v5_methods
                    .as_deref()
                    .is_none_or(|disabled| !disabled.iter().any(|name| name == REMOVE_METHOD));
                let can_remove = enabled
                    && authorize_bucket_setting_write(req.envelope_mut(), bucket, WRITE_RULES, &snapshot)
                        .await
                        .is_ok();
                rules(row, can_remove, &mut output)
            }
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
                let mut actions = vec!["GetBucketReplication"];
                if output["targets"]["state"] == "AVAILABLE" {
                    actions.push(LIST_METHOD);
                }
                if output["rules"]["canEdit"] == true {
                    actions.push(REMOVE_METHOD);
                }
                output["supportedActions"] = json!(actions);
            }
            Err(error) => output["capabilities"] = state(&error),
        }
        owned_json_response(StatusCode::OK, &output)
    }
}

#[async_trait::async_trait]
impl Operation for RemoveBucketReplicationRuleV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let body: RemoveRequest = read_json_body(&mut req).await?;
        if body.rule_id.is_empty() || !valid_settings_etag(&body.etag) {
            return Err(s3_error!(InvalidArgument, "ruleId and a valid etag are required"));
        }
        let store = authenticate_settings_request(&mut req).await?;
        valid_bucket(bucket)?;
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let Ok(snapshot) = BucketSettingsSnapshot::read(store.clone(), bucket).await else {
            iam_access(&req, bucket, vec![Action::S3Action(WRITE_RULES)]).await?;
            return Err(s3_error!(ServiceUnavailable));
        };
        authorize_bucket_setting_write(req.envelope_mut(), bucket, WRITE_RULES, &snapshot).await?;
        authorize_bucket_setting_read(req.envelope_mut(), bucket, READ_RULES, &snapshot).await?;
        let snapshot = snapshot.with_replication_configs();
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        let replay = Request::new(
            &req,
            REMOVE_METHOD,
            body.request_id.as_deref(),
            &(bucket, row.bucket_incarnation_id, &body.rule_id, &body.etag),
        )?;
        if let Some(value) = replay.lookup(&store).await? {
            return owned_json_response(StatusCode::OK, &value);
        }
        let name = format!("buckets/{bucket}/replication");
        if revision(row, &name, row.replication_config_updated_at, &row.replication_config_xml) != body.etag {
            return Err(settings_etag_mismatch());
        }

        let _admission = acquire_site_removal_read_admission(store.clone()).await?;
        let (peers, contract) = prepare_replication_config_edit(req.envelope()).await?;
        if contract == OperatorRuleContract::Legacy {
            return Err(s3_error!(InvalidRequest, "site peers must support preserving replication rules"));
        }
        let data = remove_rule(row, &body.rule_id, &body.etag)?;
        let replication_config = (!peers.is_empty() && !data.is_empty())
            .then(|| String::from_utf8(data.clone()))
            .transpose()
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let permit = match replay.begin(&store).await? {
            Admission::Fresh(permit) => permit,
            Admission::Replay(value) => return owned_json_response(StatusCode::OK, &value),
        };
        let targets_guard = lock_bucket_targets_metadata(bucket).await;
        let updated = snapshot.replace_replication(data).await.map_err(|error| match error {
            StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => settings_etag_mismatch(),
            _ => ApiError::from(error).into(),
        })?;
        drop(targets_guard);

        notify_bucket_metadata_reload_with_context(
            bucket.to_owned(),
            "remove bucket replication rule",
            req.envelope().request_context().cloned(),
            true,
            Some(app),
        )
        .await;

        let mut steps = vec![json!({"step":"REMOVE_RULE", "state":"SUCCEEDED"})];
        let mut state = "SUCCEEDED";
        if !peers.is_empty() {
            let mut item = sr_bucket_meta_item(bucket.to_owned(), "replication-config", updated);
            item.replication_config = replication_config;
            if site_replication_bucket_meta_hook(item).await.is_err() {
                state = "PARTIAL";
                steps.push(json!({"step":"SITE_REPLICATION", "state":"FAILED", "reason":"PEER_UPDATE_FAILED"}));
            } else {
                steps.push(json!({"step":"SITE_REPLICATION", "state":"SUCCEEDED"}));
            }
        }
        let result = json!({"state":state, "steps":steps, "ruleId":body.rule_id});
        permit.finish(&result).await?;
        owned_json_response(StatusCode::OK, &result)
    }
}

fn check_target_deletion(row: &BucketMetadata, arn: &str, etag: &str) -> S3Result<()> {
    if target_etag(row, arn) != etag {
        return Err(settings_etag_mismatch());
    }
    let mut entries = row
        .bucket_target_config
        .iter()
        .flat_map(|config| &config.targets)
        .filter(|entry| entry.arn == arn);
    let entry = entries
        .next()
        .ok_or_else(|| s3_error!(NoSuchKey, "replication target not found"))?;
    if entries.next().is_some() {
        return Err(s3_error!(ServiceUnavailable));
    }
    if entry.target_type != BucketTargetType::ReplicationService {
        return Err(s3_error!(NoSuchKey, "replication target not found"));
    }
    if !row.replication_config_xml.is_empty() && row.replication_config.is_none() {
        return Err(s3_error!(ServiceUnavailable));
    }
    // Disabled rules and explicit legacy destinations still hold references.
    if row
        .replication_config
        .as_ref()
        .is_some_and(|config| config.role.trim() == arn || config.rules.iter().any(|rule| rule.destination.bucket.trim() == arn))
    {
        let mut error = S3Error::new(S3ErrorCode::Custom("ReplicationTargetInUse".into()));
        error.set_status_code(StatusCode::CONFLICT);
        return Err(error);
    }
    Ok(())
}

#[async_trait::async_trait]
impl Operation for DeleteReplicationTargetV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let store = authenticate_settings_request(&mut req).await?;
        valid_bucket(bucket)?;
        authorize_admin(&req, AdminResourceScope::bucket(bucket), AdminAction::SetBucketTargetAction).await?;
        let arn = percent_decode_str(params.get("target").unwrap_or_default())
            .decode_utf8()
            .map_err(|_| s3_error!(InvalidArgument, "invalid replication target identifier"))?;
        if !valid_id(&arn) {
            return Err(s3_error!(InvalidArgument, "invalid replication target identifier"));
        }
        let query: DeleteTargetQuery = parse_query(req.uri().query())?;
        if !valid_settings_etag(&query.etag) {
            return Err(s3_error!(InvalidArgument, "a valid etag is required"));
        }
        let permit = if let Some(id) = query.request_id.as_deref() {
            let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket)
                .await
                .map_err(|_| s3_error!(ServiceUnavailable))?
                .with_replication_configs();
            let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
            let replay = Request::new(
                &req,
                "DeleteReplicationTarget",
                Some(id),
                &(bucket, row.bucket_incarnation_id, arn.as_ref(), &query.etag),
            )?;
            if let Some(value) = replay.lookup(&store).await? {
                return owned_json_response(StatusCode::OK, &value);
            }
            // Check before reserving the ID and again under the target transaction lock.
            check_target_deletion(row, &arn, &query.etag)?;
            match replay.begin(&store).await? {
                Admission::Fresh(permit) => Some(permit),
                Admission::Replay(value) => return owned_json_response(StatusCode::OK, &value),
            }
        } else {
            None
        };
        let app = app_context_from_envelope(req.envelope());
        remove_remote_target(bucket, &arn, app, |row| check_target_deletion(row, &arn, &query.etag))
            .await
            .map_err(|error| {
                if error.code() == &S3ErrorCode::PreconditionFailed {
                    settings_etag_mismatch()
                } else {
                    error
                }
            })?;
        let result = json!({});
        if let Some(permit) = permit {
            permit.finish(&result).await?;
        }
        owned_json_response(StatusCode::OK, &result)
    }
}

#[async_trait::async_trait]
impl Operation for ListReplicationTargetsV5Handler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
        let store = authenticate_settings_request(&mut req).await?;
        if bucket == "-" {
            authorize_admin(&req, AdminResourceScope::bucket(""), AdminAction::GetBucketTargetAction).await?;
            return cross_bucket::list(&req, &store, parse_query(req.uri().query())?).await;
        }
        valid_bucket(bucket)?;
        authorize_admin(&req, AdminResourceScope::bucket(bucket), AdminAction::GetBucketTargetAction).await?;
        let query = parse_query(req.uri().query())?;
        let snapshot = BucketSettingsSnapshot::read(store, bucket)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        let snapshot = snapshot.with_replication_configs();
        let row = snapshot.metadata().ok_or_else(|| s3_error!(NoSuchBucket))?;
        let (mut targets, next) = page(&req, row, query, target_rows(row)?)?;
        // Heartbeats are observations, not configuration revisions. Attach
        // them only to the selected page, after validating the snapshot.
        for target in &mut targets {
            if let Some(arn) = target["arn"].as_str()
                && let Some(origin) = target["source"]["endpoint"].as_str().and_then(|s| url::Url::parse(s).ok())
                && let Some(last) = BucketTargetSys::get().target_last_online(bucket, arn, &origin).await
            {
                let timestamp = last
                    .format(&time::format_description::well_known::Rfc3339)
                    .map_err(|_| s3_error!(ServiceUnavailable))?;
                target["lastOnline"] = json!(timestamp);
            }
        }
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
    use proptest::prelude::*;

    #[test]
    fn removal_request_ids_are_optional_single_values_on_the_original_wire_surface() {
        let id = "5bf11a27-968b-4db9-93a2-bd53a014bfaf";
        let old = json!({"ruleId": "keep", "etag": "version"});
        let mut body = old.clone();
        body["requestId"] = json!(id);
        assert_eq!(serde_json::from_value::<RemoveRequest>(old).unwrap().request_id, None);
        assert_eq!(
            serde_json::from_value::<RemoveRequest>(body.clone())
                .unwrap()
                .request_id
                .as_deref(),
            Some(id)
        );
        for invalid in [Value::Null, json!(true), json!([id])] {
            body["requestId"] = invalid;
            assert!(serde_json::from_value::<RemoveRequest>(body.clone()).is_err());
        }
        assert!(
            serde_json::from_str::<RemoveRequest>(r#"{"ruleId":"keep","etag":"value","requestId":"a","requestId":"b"}"#).is_err()
        );
        assert_eq!(parse_query::<DeleteTargetQuery>(Some("etag=old")).unwrap().request_id, None);
        let query = format!("etag=version&requestId={id}");
        assert_eq!(parse_query::<DeleteTargetQuery>(Some(&query)).unwrap().request_id.as_deref(), Some(id));
        for extra in ["requestId=x", "request%49d=x", "request_id=x", "force=true", "etag=other"] {
            assert!(parse_query::<DeleteTargetQuery>(Some(&format!("{query}&{extra}"))).is_err());
        }
    }

    fn rule_xml(id: &str, arn: &str) -> String {
        format!("<Rule><ID>{id}</ID><Destination><Bucket>{arn}</Bucket></Destination><Status>Enabled</Status></Rule>")
    }

    #[test]
    fn remove_replication_rule_keeps_role_extensions_and_the_other_rule() {
        let kept = rule_xml("keep", "arn:rustfs:replication::other:destination");
        let removed = rule_xml("remove", "arn:rustfs:replication::next:destination");
        let head = r#"<ReplicationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Role>arn:rustfs:replication::legacy:destination</Role><LegacyExtension>keep</LegacyExtension>"#;
        let mut row = BucketMetadata::new("replicated");
        row.replication_config_xml = format!("{head}{removed}{kept}</ReplicationConfiguration>").into_bytes();
        row.replication_config = Some(parse_replication(&row.replication_config_xml).unwrap());
        let remaining = remove_rule(&row, "remove", "\"revision\"").unwrap();
        assert_eq!(remaining, format!("{head}{kept}</ReplicationConfiguration>").into_bytes());
        row.replication_config_xml = remaining;
        row.replication_config = Some(parse_replication(&row.replication_config_xml).unwrap());
        assert_eq!(
            remove_rule(&row, "keep", "\"revision\"").unwrap_err().code(),
            &S3ErrorCode::InvalidRequest
        );
    }

    #[test]
    fn save_replication_xml_preserves_legacy_role_and_unrelated_bytes() {
        let arn = "arn:rustfs:replication::legacy:destination";
        let first = rule_xml("first", arn);
        let second = rule_xml("second", arn);
        let head = format!(
            r#"<ReplicationConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Role>{arn}</Role><LegacyExtension>keep</LegacyExtension>"#
        );
        let raw = format!("{head}{first}{second}</ReplicationConfiguration>");
        let config = parse_replication(raw.as_bytes()).unwrap();
        let mut updated = config.rules[0].clone();
        updated.status = "Disabled".to_owned();
        let edited = save_rule_xml(raw.as_bytes(), &config, Some(0), updated.clone()).unwrap();
        let edited = std::str::from_utf8(&edited).unwrap();
        assert!(edited.starts_with(&head));
        assert!(edited.ends_with(&format!("{second}</ReplicationConfiguration>")));
        assert_eq!(parse_replication(edited.as_bytes()).unwrap().rules[0], updated);

        let mut added = config.rules[1].clone();
        added.id = Some("added & escaped".to_owned());
        let appended = save_rule_xml(raw.as_bytes(), &config, None, added.clone()).unwrap();
        let appended = std::str::from_utf8(&appended).unwrap();
        assert!(appended.starts_with(&format!("{head}{first}{second}")));
        assert_eq!(parse_replication(appended.as_bytes()).unwrap().rules[2], added);
        let attributed = raw.replacen("<Rule>", r#"<Rule extension="keep">"#, 1);
        assert!(save_rule_xml(attributed.as_bytes(), &config, Some(0), updated.clone()).is_none());
        let nested_attribute = raw.replacen("<Destination>", r#"<Destination extension="keep">"#, 1);
        assert!(save_rule_xml(nested_attribute.as_bytes(), &config, Some(0), updated.clone()).is_none());
        let unknown_element = raw.replacen("<Destination>", "<Destination><Extension>keep</Extension>", 1);
        assert!(parse_replication(unknown_element.as_bytes()).is_err());
        assert!(save_rule_xml(unknown_element.as_bytes(), &config, Some(0), updated).is_none());
        assert!(save_rule_xml(&raw.as_bytes()[..raw.len() - 1], &config, None, added).is_none());
    }

    #[test]
    fn replica_rule_edit_keeps_legacy_destination_and_refuses_replacing_the_role_target() {
        let arn = "arn:rustfs:replication::legacy:destination";
        let original =
            rule_xml("selected", "arn:aws:s3:::destination").replace("<Destination>", "<Destination><Account>123456</Account>");
        let other = rule_xml("other", "arn:aws:s3:::destination");
        let mut row = BucketMetadata::new("replicated");
        row.replication_config_xml =
            format!("<ReplicationConfiguration><Role>{arn}</Role>{original}{other}</ReplicationConfiguration>").into_bytes();
        let config = parse_replication(&row.replication_config_xml).unwrap();
        let mut edited = config.rules[0].clone();
        edited.id = None;
        edited.destination.account = None;
        edited.status = "Disabled".to_owned();
        row.replication_config = Some(config);
        let fallback = uuid::Uuid::new_v4();
        let (saved, id) = edit_replication_rule(&row, "\"revision\"", Some("selected"), edited.clone(), arn, fallback).unwrap();
        let saved = parse_replication(&saved).unwrap();
        assert_eq!(id, "selected");
        assert_eq!(saved.role, arn);
        assert_eq!(saved.rules[0].id.as_deref(), Some("selected"));
        assert_eq!(saved.rules[0].status, "Disabled");
        assert_eq!(saved.rules[0].destination.bucket, "arn:aws:s3:::destination");
        assert_eq!(saved.rules[0].destination.account.as_deref(), Some("123456"));
        assert_eq!(saved.rules[1], row.replication_config.as_ref().unwrap().rules[1]);
        assert!(
            edit_replication_rule(
                &row,
                "\"revision\"",
                Some("selected"),
                edited.clone(),
                "arn:rustfs:replication::another:destination",
                fallback,
            )
            .is_err()
        );
        let anonymous = std::str::from_utf8(&row.replication_config_xml)
            .unwrap()
            .replace("<ID>selected</ID>", "");
        row.replication_config_xml = anonymous.into_bytes();
        row.replication_config = Some(parse_replication(&row.replication_config_xml).unwrap());
        let (saved, id) =
            edit_replication_rule(&row, "\"revision\"", Some("anonymous:0:revision"), edited, arn, fallback).unwrap();
        assert_eq!(id, fallback.to_string());
        assert_eq!(parse_replication(&saved).unwrap().rules[0].id.as_deref(), Some(id.as_str()));
    }

    #[test]
    fn remove_replication_rule_rejects_site_rules_and_duplicate_ids() {
        let site = rule_xml("site-repl-peer", "arn:rustfs:replication::peer:destination");
        let duplicate = rule_xml("duplicate", "arn:rustfs:replication::other:destination");
        let mut row = BucketMetadata::new("replicated");
        row.replication_config_xml =
            format!("<ReplicationConfiguration><Role/>{site}{duplicate}{duplicate}</ReplicationConfiguration>").into_bytes();
        row.replication_config = Some(parse_replication(&row.replication_config_xml).unwrap());
        assert_eq!(
            remove_rule(&row, "site-repl-peer", "\"revision\"").unwrap_err().code(),
            &S3ErrorCode::InvalidRequest
        );
        assert_eq!(
            remove_rule(&row, "duplicate", "\"revision\"").unwrap_err().code(),
            &S3ErrorCode::InvalidArgument
        );
    }

    proptest! {
        #[test]
        fn remove_replication_xml_preserves_nested_bytes_and_rejects_truncation(
            ids in prop::collection::vec("[a-zA-Z0-9]{1,30}", 1..8),
            selector in any::<usize>(),
            truncate in any::<usize>(),
        ) {
            let index = selector % ids.len();
            let mut rules: Vec<_> = ids.iter().map(|id| rule_xml(id, "arn:rustfs:replication::other:destination")).collect();
            let wrap = |rules: &[String]| format!("<ReplicationConfiguration>\n<Role/>\n{}\n</ReplicationConfiguration>", rules.join(""));
            let raw = wrap(&rules);
            let config = parse_replication(raw.as_bytes()).unwrap();
            rules.remove(index);
            let result = remove_rule_xml(raw.as_bytes(), &config, index).unwrap();
            let expected = if rules.is_empty() { Vec::new() } else { wrap(&rules).into_bytes() };
            prop_assert_eq!(result, expected);
            let shortened = &raw.as_bytes()[..truncate % raw.len()];
            prop_assert!(remove_rule_xml(shortened, &config, index).is_none());
        }
    }

    #[test]
    fn target_deletion_checks_disabled_rules_legacy_role_and_current_revision() {
        let arn = "arn:rustfs:replication::id:destination";
        let mut row = BucketMetadata::new("replicated");
        row.bucket_target_config = Some(BucketTargets {
            targets: vec![BucketTarget {
                arn: arn.to_owned(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            }],
        });
        let etag = target_etag(&row, arn);
        assert!(check_target_deletion(&row, arn, &etag).is_ok());

        let disabled = format!("<Role/>{}", rule_xml("disabled", arn).replace(">Enabled<", ">Disabled<"));
        let role = format!("<Role>{arn}</Role>{}", rule_xml("legacy", "arn:aws:s3:::destination"));
        for referenced in [disabled, role] {
            row.replication_config_xml =
                format!("<ReplicationConfiguration>{referenced}</ReplicationConfiguration>").into_bytes();
            row.replication_config = Some(parse_replication(&row.replication_config_xml).unwrap());
            assert_eq!(
                check_target_deletion(&row, arn, &etag).unwrap_err().code().as_str(),
                "ReplicationTargetInUse"
            );
        }

        row.replication_config = None;
        assert_eq!(
            check_target_deletion(&row, arn, &etag).unwrap_err().code(),
            &S3ErrorCode::ServiceUnavailable
        );
        row.bucket_targets_config_updated_at += time::Duration::nanoseconds(1);
        assert_eq!(check_target_deletion(&row, arn, &etag).unwrap_err().code().as_str(), "EtagMismatch");
    }

    #[test]
    fn target_projection_keeps_only_the_endpoint_origin_and_public_fields() {
        let row = BucketMetadata::new("replicated");
        let mut item = BucketTarget {
            arn: "arn:rustfs:replication::id:destination".to_owned(),
            endpoint: "remote.test:9000".to_owned(),
            target_bucket: "destination".to_owned(),
            secure: true,
            deployment_id: "peer-1".to_owned(),
            credentials: Some(Credentials {
                access_key: "remote-access-id".to_owned(),
                secret_key: "redacted".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        item.health_check_duration = std::time::Duration::from_nanos(9_007_199_254_740_993);
        item.storage_class = "STANDARD".to_owned();
        item.bandwidth_limit = 1024;
        item.disable_proxy = true;
        let projection = target(&row, &item);
        assert_eq!(projection["options"]["healthCheckDuration"], "9007199254740993");
        assert_eq!(projection["options"]["storageClass"], "STANDARD");
        assert_eq!(projection["options"]["bandwidthLimit"], 1024);
        assert_eq!(projection["options"]["disableProxy"], true);
        assert_eq!(projection["source"]["endpoint"], "https://remote.test:9000");
        assert_eq!(projection["options"]["deploymentId"], "peer-1");
        assert_eq!(
            projection["options"]["accessKeyFingerprint"],
            faster_hex::hex_string(&Sha256::digest(b"remote-access-id"))
        );
        assert!(!projection.to_string().contains("remote-access-id"));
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
