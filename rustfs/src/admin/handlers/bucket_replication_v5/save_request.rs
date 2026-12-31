// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{
    BucketMetadata, S3Result, edit_replication_rule, effective_role_target_arn, find_operator_rule, revision, rule_target,
    settings_etag_mismatch, site_replication_rule_deployment_id, target_etag, valid_id, valid_settings_etag,
};
use crate::admin::handlers::replication::validate_remote_target_tls_settings;
use crate::admin::storage_api::bucket::{
    target::{BucketTarget, BucketTargetType, BucketTargets, Credentials, ReplicaRepairEndpoint},
    target_sys::BucketTargetSys,
    utils::check_valid_bucket_name_strict,
};
use crate::app::bucket_usecase::validate_replication_config_targets;
use crate::app::storage_api::bucket::replication::validate_replication_config_structure;
use rustfs_gateway_types::dto::StorageClass;
use rustfs_gateway_types::persistence::{
    PersistedOptionalReplicationStatus, PersistedReplicationAnd, PersistedReplicationDestination, PersistedReplicationFilter,
    PersistedReplicationRule, PersistedReplicationStatus, PersistedReplicationTag, parse_replication,
};
use rustfs_s3_types::s3_error;
use serde::{Deserialize, Serialize};
use uuid::{Uuid, Variant, Version};

pub(super) mod target_write;

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct SaveRuleRequest {
    intent: SaveIntent,
    rule_id: Option<String>,
    rule: RuleInput,
    destination: DestinationInput,
    etag: String,
    pub(super) request_id: Uuid,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum SaveIntent {
    Create,
    Update,
}

pub(super) struct PreparedSave {
    pub(super) rules: Vec<u8>,
    pub(super) rule_id: String,
    pub(super) target_arn: String,
    pub(super) destination: PreparedDestination,
}

impl SaveRuleRequest {
    pub(super) fn validate(&self) -> S3Result<()> {
        if self.request_id.get_version() != Some(Version::Random)
            || self.request_id.get_variant() != Variant::RFC4122
            || !valid_settings_etag(&self.etag)
        {
            return Err(s3_error!(InvalidArgument, "a UUIDv4 requestId and a valid etag are required"));
        }
        if self
            .rule
            .destination
            .as_ref()
            .and_then(|destination| destination.storage_class.as_deref())
            .is_some_and(|class| class != StorageClass::STANDARD.as_str())
        {
            return Err(s3_error!(InvalidRequest, "replication field Destination.StorageClass is not supported"));
        }
        match (&self.intent, self.rule_id.as_deref()) {
            (SaveIntent::Create, None) => Ok(()),
            (SaveIntent::Update, Some(id)) if !id.is_empty() && id.len() <= 255 => Ok(()),
            _ => Err(s3_error!(InvalidArgument, "ruleId is required for UPDATE and omitted for CREATE")),
        }
    }

    pub(super) fn changes_target(&self) -> bool {
        self.destination.new_target.is_some() || self.destination.target_patch.is_some()
    }

    pub(super) fn prepare(self, row: &BucketMetadata) -> S3Result<PreparedSave> {
        self.validate()?;
        let name = format!("buckets/{}/replication", row.name);
        if revision(row, &name, row.replication_config_updated_at, &row.replication_config_xml) != self.etag {
            return Err(settings_etag_mismatch());
        }
        let selected_rule = match (&row.replication_config, self.rule_id.as_deref()) {
            (Some(config), Some(id)) => Some(find_operator_rule(config, id, &self.etag)?.0),
            (None, Some(_)) if row.replication_config_xml.is_empty() => {
                return Err(s3_error!(NoSuchKey, "replication rule not found"));
            }
            (None, _) if !row.replication_config_xml.is_empty() => return Err(s3_error!(ServiceUnavailable)),
            _ => None,
        };
        let destination = self.destination.resolve(&row.name)?.prepare(row, selected_rule)?;
        let (target_arn, targets) = match &destination {
            PreparedDestination::Existing(arn) => (
                arn.as_str(),
                row.bucket_target_config
                    .as_ref()
                    .ok_or_else(|| s3_error!(ServiceUnavailable))?,
            ),
            PreparedDestination::Replace { targets, index } => (targets.targets[*index].arn.as_str(), targets),
        };
        let (rules, rule_id) =
            edit_replication_rule(row, &self.etag, self.rule_id.as_deref(), self.rule.into(), target_arn, self.request_id)?;
        let config = parse_replication(&rules).map_err(|_| s3_error!(ServiceUnavailable))?;
        validate_replication_config_structure(&config).map_err(|error| s3_error!(InvalidRequest, "{}", error.message()))?;
        validate_replication_config_targets(targets, &config)?;
        Ok(PreparedSave {
            rules,
            rule_id,
            target_arn: target_arn.to_owned(),
            destination,
        })
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RuleInput {
    id: Option<String>,
    status: RuleStatus,
    priority: Option<i32>,
    prefix: Option<String>,
    filter: Option<RuleFilter>,
    destination: Option<RuleDestinationOptions>,
    delete_marker_replication: Option<OptionalRuleStatus>,
    delete_replication: Option<RequiredRuleStatus>,
    existing_object_replication: Option<RequiredRuleStatus>,
}

#[derive(Deserialize, Serialize)]
enum RuleStatus {
    Enabled,
    Disabled,
}

impl RuleStatus {
    fn into_string(self) -> String {
        match self {
            Self::Enabled => "Enabled".to_owned(),
            Self::Disabled => "Disabled".to_owned(),
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct OptionalRuleStatus {
    status: Option<RuleStatus>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RequiredRuleStatus {
    status: RuleStatus,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RuleDestinationOptions {
    storage_class: Option<String>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RuleFilter {
    prefix: Option<String>,
    tag: Option<RuleTag>,
    and: Option<RuleAnd>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RuleAnd {
    prefix: Option<String>,
    tags: Option<Vec<RuleTag>>,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct RuleTag {
    key: String,
    value: String,
}

impl From<RuleTag> for PersistedReplicationTag {
    fn from(tag: RuleTag) -> Self {
        Self {
            key: Some(tag.key),
            value: Some(tag.value),
        }
    }
}

impl From<RuleInput> for PersistedReplicationRule {
    fn from(rule: RuleInput) -> Self {
        let status = |state: RequiredRuleStatus| PersistedReplicationStatus {
            status: state.status.into_string(),
        };
        Self {
            id: rule.id,
            status: rule.status.into_string(),
            priority: rule.priority,
            prefix: rule.prefix,
            filter: rule.filter.map(|filter| PersistedReplicationFilter {
                prefix: filter.prefix,
                tag: filter.tag.map(Into::into),
                and: filter.and.map(|and| PersistedReplicationAnd {
                    prefix: and.prefix,
                    tags: and.tags.map(|tags| tags.into_iter().map(Into::into).collect()),
                }),
            }),
            destination: PersistedReplicationDestination {
                storage_class: rule.destination.and_then(|destination| destination.storage_class),
                ..Default::default()
            },
            delete_marker_replication: rule
                .delete_marker_replication
                .map(|state| PersistedOptionalReplicationStatus {
                    status: state.status.map(RuleStatus::into_string),
                }),
            delete_replication: rule.delete_replication.map(status),
            existing_object_replication: rule.existing_object_replication.map(status),
            source_selection_criteria: None,
        }
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct DestinationInput {
    target: Option<String>,
    new_target: Option<TargetInput>,
    target_patch: Option<TargetPatch>,
    target_etag: Option<String>,
    confirm_shared_change: Option<bool>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TargetInput {
    source: TargetSource,
    credentials: TargetCredentials,
    options: Option<TargetOptions>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TargetPatch {
    source: Option<TargetSource>,
    credentials: Option<TargetCredentials>,
    options: Option<TargetOptions>,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TargetSource {
    provider: TargetProvider,
    endpoint: String,
    bucket: String,
    region: Option<String>,
}

#[derive(Deserialize, Serialize)]
enum TargetProvider {
    S3,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TargetCredentials {
    access_key: String,
    secret_key: String,
    session_token: Option<String>,
    expiration: Option<jiff::Timestamp>,
}

impl TargetCredentials {
    fn validate(self) -> S3Result<Credentials> {
        let credentials = Credentials {
            access_key: self.access_key,
            secret_key: self.secret_key,
            session_token: self.session_token,
            expiration: self.expiration,
        };
        if credentials.access_key.trim().is_empty() || credentials.secret_key.trim().is_empty() {
            return Err(s3_error!(InvalidArgument, "target credentials need accessKey and secretKey"));
        }
        if let Some(expiration) = credentials.expiration
            && (credentials.effective_session_token().is_none() || expiration <= jiff::Timestamp::now())
        {
            return Err(s3_error!(
                InvalidArgument,
                "target credential expiration must be in the future and requires a session token"
            ));
        }
        Ok(credentials)
    }
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TargetOptions {
    replication_sync: Option<bool>,
    #[serde(
        default,
        deserialize_with = "crate::admin::handlers::bucket_settings_v5::present_value",
        skip_serializing_if = "Option::is_none"
    )]
    health_check_duration: Option<String>,
    #[serde(
        default,
        deserialize_with = "crate::admin::handlers::bucket_settings_v5::present_value",
        skip_serializing_if = "Option::is_none"
    )]
    storage_class: Option<String>,
    bandwidth_limit: Option<i64>,
    disable_proxy: Option<bool>,
    skip_tls_verify: Option<bool>,
    ca_cert_pem: Option<String>,
    path: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    admin_endpoint: Option<String>,
}

impl TargetOptions {
    fn is_empty(&self) -> bool {
        self.replication_sync.is_none()
            && self.health_check_duration.is_none()
            && self.storage_class.is_none()
            && self.bandwidth_limit.is_none()
            && self.disable_proxy.is_none()
            && self.skip_tls_verify.is_none()
            && self.ca_cert_pem.is_none()
            && self.path.is_none()
            && self.admin_endpoint.is_none()
    }

    fn apply(self, target: &mut BucketTarget) -> S3Result<()> {
        if let Some(raw) = self.health_check_duration {
            let nanos = raw
                .parse::<u64>()
                .ok()
                .filter(|nanos| nanos.to_string() == raw)
                .ok_or_else(|| s3_error!(InvalidArgument, "healthCheckDuration must be a decimal nanosecond count"))?;
            target.health_check_duration = std::time::Duration::from_nanos(nanos);
        }
        if let Some(class) = self.storage_class {
            if class.chars().any(char::is_control) {
                return Err(s3_error!(InvalidArgument, "invalid storageClass"));
            }
            target.storage_class = class;
        }
        if let Some(limit) = self.bandwidth_limit {
            if limit < 0 {
                return Err(s3_error!(InvalidArgument, "bandwidthLimit cannot be negative"));
            }
            target.bandwidth_limit = limit;
        }
        if let Some(sync) = self.replication_sync {
            target.replication_sync = sync;
        }
        if let Some(disabled) = self.disable_proxy {
            target.disable_proxy = disabled;
        }
        if let Some(skip) = self.skip_tls_verify {
            target.skip_tls_verify = skip;
        }
        if let Some(ca) = self.ca_cert_pem {
            target.ca_cert_pem = ca;
        }
        if let Some(path) = self.path {
            target.path = path;
        }
        if let Some(origin) = self.admin_endpoint {
            target.replica_repair_endpoint = if origin.is_empty() {
                None
            } else {
                let mut binding = ReplicaRepairEndpoint::parse(&origin)
                    .map_err(|_| s3_error!(InvalidArgument, "adminEndpoint must be an HTTP or HTTPS origin"))?;
                binding.deployment_id = target
                    .replica_repair_endpoint
                    .as_ref()
                    .and_then(|previous| previous.deployment_id);
                Some(binding)
            };
        }
        Ok(())
    }
}

impl TargetSource {
    fn apply(self, target: &mut BucketTarget) -> S3Result<()> {
        let TargetProvider::S3 = self.provider;
        check_valid_bucket_name_strict(&self.bucket).map_err(|_| s3_error!(InvalidArgument, "invalid destination bucket"))?;
        if !self
            .endpoint
            .trim()
            .split_once("://")
            .is_some_and(|(scheme, _)| scheme.eq_ignore_ascii_case("http") || scheme.eq_ignore_ascii_case("https"))
        {
            return Err(s3_error!(InvalidArgument, "target endpoint must include an HTTP or HTTPS scheme"));
        }
        target.endpoint = self.endpoint;
        target.target_bucket = self.bucket;
        if let Some(region) = self.region {
            target.region = region;
        }
        Ok(())
    }
}

fn validated_target_origin(target: &mut BucketTarget) -> S3Result<url::Origin> {
    let endpoint = target
        .normalize_endpoint()
        .map_err(|_| s3_error!(InvalidArgument, "target endpoint must be an HTTP or HTTPS origin"))?;
    validate_remote_target_tls_settings(target)?;
    Ok(endpoint.origin())
}

impl TargetInput {
    fn prepare(self, bucket: &str) -> S3Result<BucketTarget> {
        let mut target = BucketTarget {
            source_bucket: bucket.to_owned(),
            target_type: BucketTargetType::ReplicationService,
            credentials: Some(self.credentials.validate()?),
            ..Default::default()
        };
        self.source.apply(&mut target)?;
        if let Some(options) = self.options {
            options.apply(&mut target)?;
        }
        validated_target_origin(&mut target)?;
        Ok(target)
    }
}

impl TargetPatch {
    fn prepare(self, current: &BucketTarget) -> S3Result<BucketTarget> {
        let mut target = current.clone();
        if let Some(source) = self.source {
            source.apply(&mut target)?;
        }
        if let Some(options) = self.options {
            options.apply(&mut target)?;
        }
        let origin = validated_target_origin(&mut target)?;
        if let Some(credentials) = self.credentials {
            target.credentials = Some(credentials.validate()?);
        } else {
            let current_origin = current.url().ok().map(|url| url.origin());
            let admin_origin_changed = target.replica_repair_endpoint.as_ref().is_some_and(|binding| {
                current
                    .replica_repair_endpoint
                    .as_ref()
                    .is_none_or(|previous| previous.origin != binding.origin)
            });
            if current_origin.as_ref() != Some(&origin)
                || admin_origin_changed
                || current.skip_tls_verify != target.skip_tls_verify
                || current.ca_cert_pem != target.ca_cert_pem
            {
                return Err(s3_error!(
                    InvalidArgument,
                    "provide replacement credentials when changing a target origin or its TLS trust settings"
                ));
            }
        }
        Ok(target)
    }
}

enum Destination {
    Existing(String),
    Create(TargetInput),
    Update {
        target_arn: String,
        patch: TargetPatch,
        etag: String,
        confirm_shared_change: bool,
    },
}

pub(super) enum PreparedDestination {
    Existing(String),
    Replace { targets: BucketTargets, index: usize },
}

impl Destination {
    fn prepare(self, row: &BucketMetadata, selected_rule: Option<usize>) -> S3Result<PreparedDestination> {
        self.prepare_destination(row, selected_rule, None)
    }

    fn prepare_destination(
        self,
        row: &BucketMetadata,
        selected_rule: Option<usize>,
        binding: Option<&str>,
    ) -> S3Result<PreparedDestination> {
        if row.bucket_targets_unreadable() {
            return Err(s3_error!(ServiceUnavailable));
        }
        self.check_target_update(row, selected_rule)?;
        let current = row
            .bucket_target_config
            .as_ref()
            .map_or(&[][..], |targets| targets.targets.as_slice());
        match self {
            Self::Existing(arn) => {
                find_target(current, &arn)?;
                Ok(PreparedDestination::Existing(arn))
            }
            Self::Create(input) => {
                let mut target = input.prepare(&row.name)?;
                let (arn, exists) = BucketTargetSys::remote_arn_for_targets(current, &target, "");
                if exists {
                    return Err(s3_error!(InvalidRequest, "the destination already exists, select the existing target"));
                }
                target.arn = arn;
                let mut targets = row.bucket_target_config.clone().unwrap_or_default();
                let index = targets.targets.len();
                targets.targets.push(target);
                Ok(PreparedDestination::Replace { targets, index })
            }
            Self::Update { target_arn, patch, .. } => {
                let index = find_target(current, &target_arn)?;
                let mut targets = row.bucket_target_config.clone().unwrap_or_default();
                if !current[index].deployment_id.trim().is_empty() && binding != Some(current[index].deployment_id.as_str()) {
                    return Err(s3_error!(InvalidRequest, "site replication targets are managed by the site topology"));
                }
                targets.targets[index] = patch.prepare(&current[index])?;
                Ok(PreparedDestination::Replace { targets, index })
            }
        }
    }

    fn check_target_update(&self, row: &BucketMetadata, selected_rule: Option<usize>) -> S3Result<()> {
        let Self::Update {
            target_arn,
            etag,
            confirm_shared_change,
            ..
        } = self
        else {
            return Ok(());
        };
        if target_etag(row, target_arn) != *etag {
            return Err(settings_etag_mismatch());
        }
        if !row.replication_config_xml.is_empty() && row.replication_config.is_none() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let mut shared = false;
        if let Some(config) = &row.replication_config {
            let role = effective_role_target_arn(config);
            for (index, rule) in config.rules.iter().enumerate() {
                if rule_target(role, rule) != target_arn {
                    continue;
                }
                if site_replication_rule_deployment_id(rule).is_some() {
                    return Err(s3_error!(InvalidRequest, "site replication targets are managed by the site topology"));
                }
                shared |= Some(index) != selected_rule;
            }
        }
        if shared && !*confirm_shared_change {
            return Err(s3_error!(
                InvalidRequest,
                "confirmSharedChange is required when another rule uses this target"
            ));
        }
        Ok(())
    }
}

fn find_target(targets: &[BucketTarget], arn: &str) -> S3Result<usize> {
    let mut matches = targets.iter().enumerate().filter(|(_, target)| target.arn == arn);
    let (index, target) = matches
        .next()
        .ok_or_else(|| s3_error!(NoSuchKey, "replication target not found"))?;
    if matches.next().is_some() {
        return Err(s3_error!(ServiceUnavailable));
    }
    if target.target_type != BucketTargetType::ReplicationService {
        return Err(s3_error!(NoSuchKey, "replication target not found"));
    }
    Ok(index)
}

impl DestinationInput {
    fn resolve(self, bucket: &str) -> S3Result<Destination> {
        let Self {
            target,
            new_target,
            target_patch,
            target_etag,
            confirm_shared_change,
        } = self;
        let prefix = format!("buckets/{bucket}/replicationTargets/");
        let target_arn = target
            .as_deref()
            .map(|name| {
                name.strip_prefix(&prefix)
                    .filter(|arn| valid_id(arn))
                    .map(str::to_owned)
                    .ok_or_else(|| s3_error!(InvalidArgument, "target must name a replication target in this bucket"))
            })
            .transpose()?;
        match (target_arn, new_target, target_patch, target_etag, confirm_shared_change) {
            (Some(arn), None, None, None, None) => Ok(Destination::Existing(arn)),
            (None, Some(target), None, None, None) => Ok(Destination::Create(target)),
            (Some(target_arn), None, Some(patch), Some(etag), confirm) if valid_settings_etag(&etag) => {
                if patch.source.is_none()
                    && patch.credentials.is_none()
                    && patch.options.as_ref().is_none_or(TargetOptions::is_empty)
                {
                    return Err(s3_error!(InvalidArgument, "targetPatch must include a change"));
                }
                Ok(Destination::Update {
                    target_arn,
                    patch,
                    etag,
                    confirm_shared_change: confirm.unwrap_or(false),
                })
            }
            _ => Err(s3_error!(
                InvalidArgument,
                "destination must select an existing target, a new target, or a target patch with its etag"
            )),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use serde_json::json;

    const BUCKET: &str = "source";
    const ARN: &str = "arn:rustfs:replication::id:destination";

    #[test]
    fn save_preflight_preserves_unrelated_rules_and_rejects_stale_etags_or_duplicate_priorities() {
        let mut row = BucketMetadata::new(BUCKET);
        let unrelated = format!(
            "<Rule><ID>other</ID><Priority>1</Priority><Status>Enabled</Status><Destination><Bucket>{ARN}</Bucket></Destination></Rule>"
        );
        row.replication_config_xml =
            format!("<ReplicationConfiguration><Role/>{unrelated}</ReplicationConfiguration>").into_bytes();
        row.replication_config =
            Some(parse_replication(&row.replication_config_xml).expect("existing replication configuration"));
        row.bucket_target_config = Some(BucketTargets {
            targets: vec![BucketTarget {
                arn: ARN.to_owned(),
                target_type: BucketTargetType::ReplicationService,
                ..Default::default()
            }],
        });
        let etag = revision(
            &row,
            "buckets/source/replication",
            row.replication_config_updated_at,
            &row.replication_config_xml,
        );
        let id = Uuid::new_v4();
        let prepare = |etag: &str, priority: i32| {
            serde_json::from_value::<SaveRuleRequest>(json!({
                "intent":"CREATE", "requestId":id, "etag":etag,
                "rule":{"status":"Enabled", "priority":priority},
                "destination":{"target":format!("buckets/{BUCKET}/replicationTargets/{ARN}")},
            }))
            .unwrap()
            .prepare(&row)
        };
        let plan = prepare(&etag, 2).ok().unwrap();
        assert_eq!(plan.rule_id, id.to_string());
        assert_eq!(plan.target_arn, ARN);
        assert!(matches!(plan.destination, PreparedDestination::Existing(arn) if arn == ARN));
        assert!(std::str::from_utf8(&plan.rules).unwrap().contains(&unrelated));
        let config = parse_replication(&plan.rules).unwrap();
        assert_eq!(config.rules.len(), 2);
        assert_eq!(config.rules[1].id.as_deref(), Some(plan.rule_id.as_str()));
        assert!(prepare(&etag, 1).is_err());
        let previous_revision = format!("\"{}\"", "0".repeat(64));
        assert!(prepare(&previous_revision, 2).is_err());
    }

    #[test]
    fn save_preflight_cannot_patch_a_site_owned_target() {
        let mut row = BucketMetadata::new(BUCKET);
        row.bucket_target_config = Some(BucketTargets {
            targets: vec![BucketTarget {
                arn: ARN.to_owned(),
                target_type: BucketTargetType::ReplicationService,
                deployment_id: Uuid::new_v4().to_string(),
                ..Default::default()
            }],
        });
        let request: SaveRuleRequest = serde_json::from_value(json!({
            "intent":"CREATE", "requestId":Uuid::new_v4(),
            "etag":revision(&row, "buckets/source/replication", row.replication_config_updated_at, &[]),
            "rule":{"status":"Enabled"},
            "destination":{
                "target":format!("buckets/{BUCKET}/replicationTargets/{ARN}"),
                "targetEtag":target_etag(&row, ARN),
                "targetPatch":{"options":{"disableProxy":true}},
                "confirmSharedChange":true,
            },
        }))
        .unwrap();
        let error = request.prepare(&row).err().unwrap();
        assert_eq!(error.code(), &rustfs_s3_types::S3ErrorCode::InvalidRequest);
        assert_eq!(error.message(), Some("site replication targets are managed by the site topology"));
    }

    #[test]
    fn save_request_binds_intent_and_preserves_distinct_delete_policies() {
        let mut body = json!({
            "intent":"UPDATE", "ruleId":"selected", "requestId":Uuid::new_v4(),
            "etag":format!("\"{}\"", "0".repeat(64)),
            "rule":{
                "status":"Enabled", "priority":5,
                "filter":{"and":{"prefix":"docs/", "tags":[{"key":"group","value":"west"}]}},
                "deleteMarkerReplication":{"status":"Disabled"}, "deleteReplication":{"status":"Enabled"},
            },
            "destination":{"target":format!("buckets/{BUCKET}/replicationTargets/{ARN}")},
        });
        let input: SaveRuleRequest = serde_json::from_value(body.clone()).unwrap();
        input.validate().unwrap();
        assert!(matches!(input.destination.resolve(BUCKET).unwrap(), Destination::Existing(arn) if arn == ARN));
        let rule = PersistedReplicationRule::from(input.rule);
        assert_eq!(rule.delete_marker_replication.unwrap().status.as_deref(), Some("Disabled"));
        assert_eq!(rule.delete_replication.unwrap().status, "Enabled");
        let filter = rule.filter.unwrap().and.unwrap();
        assert_eq!(filter.prefix.as_deref(), Some("docs/"));
        assert_eq!(filter.tags.unwrap()[0].value.as_deref(), Some("west"));

        body["intent"] = json!("CREATE");
        assert!(
            serde_json::from_value::<SaveRuleRequest>(body.clone())
                .unwrap()
                .validate()
                .is_err()
        );
        body["ruleId"] = serde_json::Value::Null;
        body["requestId"] = json!(Uuid::nil());
        assert!(
            serde_json::from_value::<SaveRuleRequest>(body.clone())
                .unwrap()
                .validate()
                .is_err()
        );
        body["rule"]["destination"] = json!({"bucket": "arn:unapproved"});
        assert!(serde_json::from_value::<SaveRuleRequest>(body).is_err());
    }

    #[test]
    fn accepts_each_exclusive_target_shape() {
        let target_name = format!("buckets/{BUCKET}/replicationTargets/{ARN}");
        let existing: DestinationInput = serde_json::from_value(json!({"target":target_name})).unwrap();
        assert!(matches!(existing.resolve(BUCKET).unwrap(), Destination::Existing(arn) if arn == ARN));
        let new: DestinationInput = serde_json::from_value(json!({
            "newTarget":{
                "source":{"provider":"S3","endpoint":"https://remote.test","bucket":"replica"},
                "credentials":{"accessKey":"replication-key","secretKey":"test-only"},
            }
        }))
        .unwrap();
        let Destination::Create(input) = new.resolve(BUCKET).unwrap() else {
            panic!("expected the new-target variant");
        };
        let created = input.prepare(BUCKET).unwrap();
        assert_eq!(created.target_bucket, "replica");
        assert_eq!(created.url().unwrap().as_str(), "https://remote.test/");
        let etag = format!("\"{}\"", "0".repeat(64));
        let update: DestinationInput = serde_json::from_value(json!({
            "target":target_name, "targetPatch":{"options":{"replicationSync":true}},
            "targetEtag":etag, "confirmSharedChange":true,
        }))
        .unwrap();
        assert!(matches!(
            update.resolve(BUCKET).unwrap(),
            Destination::Update { target_arn, patch, etag: observed, confirm_shared_change: true }
                if target_arn == ARN && observed == etag
                    && patch.options.as_ref().and_then(|options| options.replication_sync) == Some(true)
        ));
    }

    proptest::proptest! {
        #[test]
        fn health_check_interval_is_an_exact_count_of_nanoseconds(nanos in proptest::prelude::any::<u64>()) {
            let options: TargetOptions = serde_json::from_value(json!({
                "healthCheckDuration":nanos.to_string(), "storageClass":"STANDARD"
            })).unwrap();
            let mut target = BucketTarget::default();
            proptest::prop_assert!(!options.is_empty());
            options.apply(&mut target).unwrap();
            proptest::prop_assert_eq!(target.health_check_duration.as_nanos(), u128::from(nanos));
            proptest::prop_assert_eq!(target.storage_class.as_str(), "STANDARD");
        }
    }

    #[test]
    fn target_options_reject_ambiguous_intervals_and_invalid_storage_classes() {
        for raw in ["", "00", "01", "+1", "-1", "1.0", "60s", "18446744073709551616"] {
            let options: TargetOptions = serde_json::from_value(json!({"healthCheckDuration":raw})).unwrap();
            assert!(options.apply(&mut BucketTarget::default()).is_err());
        }
        for value in [
            json!({"healthCheckDuration":null}),
            json!({"healthCheckDuration":1}),
            json!({"storageClass":null}),
        ] {
            assert!(serde_json::from_value::<TargetOptions>(value).is_err());
        }
        let options: TargetOptions = serde_json::from_value(json!({"storageClass":"bad\nvalue"})).unwrap();
        assert!(options.apply(&mut BucketTarget::default()).is_err());
    }

    #[test]
    fn target_patch_preserves_credentials_without_forwarding_them_to_a_new_origin() {
        let current = BucketTarget {
            endpoint: "https://remote.test".to_owned(),
            target_bucket: "replica".to_owned(),
            target_type: BucketTargetType::ReplicationService,
            bandwidth_limit: 2048,
            credentials: Some(Credentials {
                access_key: "original".to_owned(),
                secret_key: "test-only".to_owned(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let patch: TargetPatch = serde_json::from_value(json!({"options":{"replicationSync":true}})).unwrap();
        let updated = patch.prepare(&current).unwrap();
        assert_eq!(updated.credentials, current.credentials);
        assert_eq!(updated.bandwidth_limit, 2048);
        assert!(updated.replication_sync);
        let trust_patch: TargetPatch = serde_json::from_value(json!({"options":{"skipTlsVerify":true}})).unwrap();
        assert!(trust_patch.prepare(&current).is_err());

        let mut patch = json!({"source":{"provider":"S3","endpoint":"https://other.test","bucket":"replica"}});
        assert!(
            serde_json::from_value::<TargetPatch>(patch.clone())
                .unwrap()
                .prepare(&current)
                .is_err()
        );
        patch["credentials"] = json!({"accessKey":"new-key","secretKey":"new-test-value"});
        let updated = serde_json::from_value::<TargetPatch>(patch)
            .unwrap()
            .prepare(&current)
            .unwrap();
        assert_eq!(updated.endpoint, "other.test");
        assert_eq!(updated.credentials.unwrap().access_key, "new-key");
    }

    #[test]
    fn target_admin_endpoint_changes_require_credentials_and_keep_the_expected_deployment() {
        let deployment = Uuid::from_u128(27);
        let current = BucketTarget {
            endpoint: "https://s3.example.test".to_owned(),
            replica_repair_endpoint: Some(ReplicaRepairEndpoint {
                origin: "https://old-admin.example.test".to_owned(),
                deployment_id: Some(deployment),
            }),
            ..Default::default()
        };
        let mut patch = json!({"options":{"adminEndpoint":"https://new-admin.example.test"}});
        assert!(
            serde_json::from_value::<TargetPatch>(patch.clone())
                .unwrap()
                .prepare(&current)
                .is_err()
        );
        patch["credentials"] = json!({"accessKey":"new-key","secretKey":"new-test-value"});
        let updated = serde_json::from_value::<TargetPatch>(patch)
            .unwrap()
            .prepare(&current)
            .unwrap();
        let binding = updated.replica_repair_endpoint.as_ref().unwrap();
        assert_eq!(binding.origin, "https://new-admin.example.test");
        assert_eq!(binding.deployment_id, Some(deployment));
        assert_eq!(updated.url().unwrap().origin().ascii_serialization(), "https://s3.example.test");

        let clear: TargetPatch = serde_json::from_value(json!({"options":{"adminEndpoint":""}})).unwrap();
        assert_eq!(serde_json::to_value(&clear).unwrap()["options"]["adminEndpoint"], "");
        assert!(clear.prepare(&current).unwrap().replica_repair_endpoint.is_none());

        let unchanged: TargetPatch = serde_json::from_value(json!({"options":{"replicationSync":true}})).unwrap();
        let serialized = serde_json::to_value(&unchanged).unwrap();
        assert!(serialized["options"].get("adminEndpoint").is_none());
    }

    #[test]
    fn shared_target_update_needs_a_current_etag_and_explicit_confirmation() {
        let mut row = BucketMetadata::new(BUCKET);
        row.replication_config_xml = format!(
            "<ReplicationConfiguration><Role>{ARN}</Role>
              <Rule><ID>selected</ID><Destination><Bucket>arn:aws:s3:::replica</Bucket></Destination><Status>Enabled</Status></Rule>
              <Rule><ID>other</ID><Destination><Bucket>arn:aws:s3:::replica</Bucket></Destination><Status>Disabled</Status></Rule>
             </ReplicationConfiguration>"
        )
        .into_bytes();
        row.replication_config = Some(super::super::parse_replication(&row.replication_config_xml).unwrap());
        let target = BucketTarget {
            arn: ARN.to_owned(),
            endpoint: "https://remote.test".to_owned(),
            target_bucket: "replica".to_owned(),
            target_type: BucketTargetType::ReplicationService,
            ..Default::default()
        };
        row.bucket_target_config = Some(BucketTargets {
            targets: vec![
                target.clone(),
                BucketTarget {
                    arn: "unrelated".to_owned(),
                    ..target
                },
            ],
        });
        let etag = target_etag(&row, ARN);
        let build = |confirm, etag| {
            serde_json::from_value::<DestinationInput>(json!({
                "target":format!("buckets/{BUCKET}/replicationTargets/{ARN}"),
                "targetPatch":{"options":{"replicationSync":true}},
                "targetEtag":etag, "confirmSharedChange":confirm,
            }))
            .unwrap()
            .resolve(BUCKET)
            .unwrap()
        };
        assert!(build(false, &etag).check_target_update(&row, Some(0)).is_err());
        assert!(build(true, &etag).check_target_update(&row, Some(0)).is_ok());
        let PreparedDestination::Replace { targets, index } = build(true, &etag).prepare(&row, Some(0)).unwrap() else {
            panic!("target patch must stage a replacement");
        };
        assert_eq!(index, 0);
        assert!(targets.targets[0].replication_sync);
        assert_eq!(targets.targets[1].arn, "unrelated");
        assert!(!targets.targets[1].replication_sync);
        assert!(
            matches!(Destination::Existing(ARN.to_owned()).prepare(&row, None).unwrap(), PreparedDestination::Existing(arn) if arn == ARN)
        );
        assert!(Destination::Existing("missing".to_owned()).prepare(&row, None).is_err());
        row.bucket_targets_config_updated_at += time::Duration::nanoseconds(1);
        assert_eq!(
            build(true, &etag)
                .check_target_update(&row, Some(0))
                .unwrap_err()
                .code()
                .as_str(),
            "EtagMismatch"
        );
    }

    proptest! {
        #[test]
        fn rejects_patches_with_no_change_or_no_matching_target(
            wrong_bucket in any::<bool>(),
            empty_patch in any::<bool>(),
            missing_etag in any::<bool>(),
        ) {
            let target_name = format!(
                "buckets/{}/replicationTargets/{ARN}", if wrong_bucket { "other" } else { BUCKET }
            );
            let mut input = json!({"target":target_name});
            input["targetPatch"] = if empty_patch { json!({}) } else { json!({"options":{"replicationSync":false}}) };
            if !missing_etag {
                input["targetEtag"] = json!(format!("\"{}\"", "0".repeat(64)));
            }
            let input: DestinationInput = serde_json::from_value(input).unwrap();
            prop_assert_eq!(input.resolve(BUCKET).is_ok(), !wrong_bucket && !empty_patch && !missing_etag);
        }
    }
}
