// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use futures::future::BoxFuture;
use hashbrown::HashSet as HbHashSet;
use http::{HeaderMap, HeaderValue, StatusCode, header::CONTENT_TYPE};
use rustfs_config::server_config::{Config, KVS};
use rustfs_config::{
    AMQP_QUEUE_DIR, ENABLE_KEY, EnableState, KAFKA_BROKERS, KAFKA_QUEUE_DIR, KAFKA_TOPIC, MQTT_BROKER, MQTT_PASSWORD, MQTT_QOS,
    MQTT_TLS_CA, MQTT_TLS_CLIENT_CERT, MQTT_TLS_CLIENT_KEY, MQTT_TLS_POLICY, MQTT_TLS_TRUST_LEAF_AS_CA, MQTT_TOPIC,
    MQTT_USERNAME, MQTT_WS_PATH_ALLOWLIST, MYSQL_QUEUE_DIR, POSTGRES_QUEUE_DIR, REDIS_QUEUE_DIR,
};
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_targets::{
    BuiltinTargetAdminDescriptor, SharedTarget, TargetAdminMetadata, TargetDomain, TargetError, TargetHealthReason,
    TargetHealthState, TargetRequestValidator, check_amqp_broker_available, check_kafka_broker_available,
    check_mqtt_broker_available_with_tls, check_mysql_server_available, check_nats_server_available,
    check_postgres_server_available, check_pulsar_broker_available, check_redis_server_available,
    config::{
        TargetPluginInstanceCompatDescriptor, TargetPluginInstanceRecord, build_amqp_args, build_kafka_args, build_mysql_args,
        build_nats_args, build_postgres_args, build_pulsar_args, build_redis_args, format_outbound_http_url_error,
        try_normalize_target_plugin_instances, validate_redis_config,
    },
    manifest::builtin_target_manifest,
    target::{TargetType, mqtt::MQTTTlsConfig, mysql::MySqlDsn, pulsar::validate_pulsar_broker},
};
use rustfs_utils::egress::{OutboundPolicy, validate_outbound_url};
use serde::Serialize;
use std::collections::{HashMap, HashSet};
use std::io::ErrorKind;
use std::path::Path;
use std::sync::Arc;
use tokio::time::{Duration, timeout};
use url::Url;

pub(crate) type EndpointKey = (String, String);

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RuntimeHealthStatus {
    pub status: String,
    pub state: String,
    pub reason: String,
}

impl RuntimeHealthStatus {
    fn disabled() -> Self {
        Self {
            status: TargetHealthState::Disabled.status().to_string(),
            state: TargetHealthState::Disabled.as_str().to_string(),
            reason: TargetHealthReason::Disabled.as_str().to_string(),
        }
    }

    fn not_loaded() -> Self {
        Self {
            status: TargetHealthState::Offline.status().to_string(),
            state: TargetHealthState::Offline.as_str().to_string(),
            reason: TargetHealthReason::NotLoadedInRuntime.as_str().to_string(),
        }
    }
}

type AdminRequestValidatorFn =
    Arc<dyn for<'a> Fn(&'a HashMap<String, String>, &'a str) -> BoxFuture<'a, S3Result<()>> + Send + Sync>;
type DomainScopedValidatorFn = for<'a> fn(&'a HashMap<String, String>, &'a str, TargetDomain) -> BoxFuture<'a, S3Result<()>>;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "lowercase")]
pub(crate) enum TargetEndpointSource {
    Config,
    Env,
    Mixed,
    Runtime,
}

pub(crate) struct MergedTargetEndpoint {
    pub account_id: String,
    pub service: String,
    pub status: String,
    pub health_state: String,
    pub health_reason: String,
    pub source: TargetEndpointSource,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TargetInstanceReadModel {
    pub canonical_id: String,
    pub plugin_id: String,
    pub domain: TargetDomain,
    pub subsystem: String,
    pub account_id: String,
    pub service: String,
    pub status: String,
    pub health_state: String,
    pub health_reason: String,
    pub runtime_present: bool,
    pub has_env_default: bool,
    pub source: TargetEndpointSource,
    pub enabled: bool,
    pub config: KVS,
}

struct TargetEndpointSnapshot {
    normalized_instances: Vec<TargetPluginInstanceRecord>,
    configured_keys: Vec<EndpointKey>,
    config_targets: HbHashSet<EndpointKey>,
    env_targets: HbHashSet<EndpointKey>,
}

#[derive(Clone)]
pub(crate) struct AdminTargetSpec {
    pub subsystem: &'static str,
    pub service: &'static str,
    pub valid_keys: &'static [&'static str],
    /// Config keys whose values are secrets, sourced from the plugin manifest
    /// so redaction never depends on hand-maintained per-service tables.
    pub secret_fields: &'static [&'static str],
    validator: AdminRequestValidatorFn,
}

pub(crate) fn admin_target_spec_from_builtin(descriptor: &BuiltinTargetAdminDescriptor) -> AdminTargetSpec {
    let admin = descriptor.admin_metadata();
    AdminTargetSpec {
        subsystem: admin.subsystem(),
        service: descriptor.manifest().target_type,
        valid_keys: descriptor.valid_fields(),
        secret_fields: descriptor.manifest().secret_fields,
        validator: validator_from_metadata(admin),
    }
}

fn validator_from_metadata(metadata: TargetAdminMetadata) -> AdminRequestValidatorFn {
    match metadata.request_validator() {
        TargetRequestValidator::Webhook => Arc::new(validate_webhook_request_entry),
        TargetRequestValidator::Mqtt => Arc::new(validate_mqtt_request_entry),
        TargetRequestValidator::Amqp(target_type) => {
            domain_request_validator(TargetDomain::from(target_type), validate_amqp_request)
        }
        TargetRequestValidator::Kafka(target_type) => {
            domain_request_validator(TargetDomain::from(target_type), validate_kafka_request)
        }
        TargetRequestValidator::MySql(target_type) => {
            Arc::new(move |kv_map, default_queue_dir| validate_mysql_request_entry(kv_map, default_queue_dir, target_type))
        }
        TargetRequestValidator::Nats(target_type) => {
            domain_request_validator(TargetDomain::from(target_type), validate_nats_request)
        }
        TargetRequestValidator::Postgres(target_type) => {
            domain_request_validator(TargetDomain::from(target_type), validate_postgres_request)
        }
        TargetRequestValidator::Pulsar(target_type) => {
            domain_request_validator(TargetDomain::from(target_type), validate_pulsar_request)
        }
        TargetRequestValidator::Redis {
            default_channel,
            target_type,
        } => redis_request_validator(TargetDomain::from(target_type), default_channel),
    }
}

fn domain_request_validator(domain: TargetDomain, validator: DomainScopedValidatorFn) -> AdminRequestValidatorFn {
    Arc::new(move |kv_map, default_queue_dir| validator(kv_map, default_queue_dir, domain))
}

fn redis_request_validator(domain: TargetDomain, default_channel: &'static str) -> AdminRequestValidatorFn {
    Arc::new(move |kv_map, default_queue_dir| validate_redis_request(kv_map, default_queue_dir, domain, default_channel))
}

impl std::fmt::Debug for AdminTargetSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AdminTargetSpec")
            .field("subsystem", &self.subsystem)
            .field("service", &self.service)
            .field("valid_keys", &self.valid_keys)
            .finish_non_exhaustive()
    }
}

impl AdminTargetSpec {
    pub(crate) fn validate_request<'a>(
        &'a self,
        kv_map: &'a HashMap<String, String>,
        default_queue_dir: &'a str,
    ) -> BoxFuture<'a, S3Result<()>> {
        (self.validator)(kv_map, default_queue_dir)
    }
}

pub(crate) fn normalized_endpoint_key(account_id: &str, service: &str) -> EndpointKey {
    (account_id.to_lowercase(), service.to_string())
}

pub(crate) fn target_spec<'a>(specs: &'a [AdminTargetSpec], target_type: &str) -> Option<&'a AdminTargetSpec> {
    specs.iter().find(|spec| spec.subsystem == target_type)
}

pub(crate) fn target_service_name(specs: &[AdminTargetSpec], target_type: &str) -> Option<&'static str> {
    target_spec(specs, target_type).map(|spec| spec.service)
}

pub(crate) fn extract_supported_target_params<'a>(
    specs: &[AdminTargetSpec],
    params: &'a matchit::Params<'_, '_>,
    unsupported_target_label: &str,
) -> S3Result<(&'a str, &'a str)> {
    let target_type = params
        .get("target_type")
        .ok_or_else(|| s3_error!(InvalidArgument, "missing required parameter: 'target_type'"))?;
    if target_service_name(specs, target_type).is_none() {
        return Err(s3_error!(
            InvalidArgument,
            "unsupported {} target type: '{}'",
            unsupported_target_label,
            target_type
        ));
    }
    let target_name = params
        .get("target_name")
        .ok_or_else(|| s3_error!(InvalidArgument, "missing required parameter: 'target_name'"))?;
    Ok((target_type, target_name))
}

pub(crate) fn classify_endpoint_source(
    config_targets: &HbHashSet<EndpointKey>,
    env_targets: &HbHashSet<EndpointKey>,
    key: &EndpointKey,
) -> TargetEndpointSource {
    classify_endpoint_source_flags(config_targets.contains(key), env_targets.contains(key))
}

fn classify_endpoint_source_flags(has_config_source: bool, has_env_source: bool) -> TargetEndpointSource {
    match (has_config_source, has_env_source) {
        (true, true) => TargetEndpointSource::Mixed,
        (true, false) => TargetEndpointSource::Config,
        (false, true) => TargetEndpointSource::Env,
        (false, false) => TargetEndpointSource::Runtime,
    }
}

pub(crate) fn endpoint_source(
    specs: &[AdminTargetSpec],
    route_prefix: &str,
    config: &Config,
    target_type: &str,
    target_name: &str,
) -> S3Result<TargetEndpointSource> {
    let snapshot = collect_endpoint_snapshot(specs, route_prefix, config)?;
    let service = target_service_name(specs, target_type).unwrap_or_default();
    let key = normalized_endpoint_key(target_name, service);
    Ok(classify_endpoint_source(&snapshot.config_targets, &snapshot.env_targets, &key))
}

pub(crate) fn target_mutation_block_reason(
    specs: &[AdminTargetSpec],
    route_prefix: &str,
    config: &Config,
    target_type: &str,
    target_name: &str,
    target_label: &str,
) -> S3Result<Option<String>> {
    Ok(match endpoint_source(specs, route_prefix, config, target_type, target_name)? {
        TargetEndpointSource::Env => Some(format!(
            "{} '{}' is managed by environment variables and cannot be modified from the console",
            target_label, target_name
        )),
        TargetEndpointSource::Mixed => Some(format!(
            "{} '{}' is configured by both persisted config and environment variables; remove the environment variables first",
            target_label, target_name
        )),
        TargetEndpointSource::Config | TargetEndpointSource::Runtime => None,
    })
}

pub(crate) fn target_module_disabled_reason(module_name: &str, env_key: &str, enabled: bool, action: &str) -> Option<String> {
    (!enabled).then(|| {
        format!(
            "{module_name} module is disabled; enable the {module_name} module first in the console or set {env_key}=true before {action}"
        )
    })
}

/// Wrap an already-serialized JSON `body` as an admin response: `Content-Type:
/// application/json`, plus the caller's `x-request-id` echoed back when the
/// request carried one.
pub(crate) fn owned_build_json_response(
    status: StatusCode,
    body: rustfs_s3_types::Body,
    request_id: Option<&HeaderValue>,
) -> crate::admin::operation::AdminResponse {
    let mut header = HeaderMap::new();
    header.insert(CONTENT_TYPE, HeaderValue::from_static("application/json"));
    if let Some(v) = request_id {
        header.insert("x-request-id", v.clone());
    }
    crate::admin::operation::AdminResponse::with_headers(status, body, header)
}

pub(crate) fn collect_runtime_statuses<'a, E>(
    targets: Vec<SharedTarget<E>>,
) -> BoxFuture<'a, HashMap<EndpointKey, RuntimeHealthStatus>>
where
    E: rustfs_targets::PluginEvent + 'a,
{
    Box::pin(async move {
        rustfs_targets::health_snapshots_for_targets(targets)
            .await
            .into_iter()
            .map(|snapshot| {
                (
                    (snapshot.account_id, snapshot.target_type),
                    RuntimeHealthStatus {
                        status: snapshot.state.status().to_string(),
                        state: snapshot.state.as_str().to_string(),
                        reason: snapshot.reason.as_str().to_string(),
                    },
                )
            })
            .collect()
    })
}

pub(crate) fn merge_target_endpoints(
    specs: &[AdminTargetSpec],
    route_prefix: &str,
    config: &Config,
    runtime_statuses: HashMap<EndpointKey, RuntimeHealthStatus>,
) -> S3Result<Vec<MergedTargetEndpoint>> {
    let mut endpoints = Vec::new();
    let mut seen = HashSet::new();
    let snapshot = collect_endpoint_snapshot(specs, route_prefix, config)?;
    let mut normalized_runtime_statuses: HashMap<EndpointKey, (String, String, RuntimeHealthStatus)> = HashMap::new();

    for ((account_id, service), status) in runtime_statuses {
        let normalized = normalized_endpoint_key(&account_id, &service);
        normalized_runtime_statuses
            .entry(normalized)
            .or_insert((account_id, service, status));
    }

    for key in snapshot.configured_keys {
        let normalized = normalized_endpoint_key(&key.0, &key.1);
        if !seen.insert(normalized.clone()) {
            continue;
        }

        let health = normalized_runtime_statuses
            .remove(&normalized)
            .map(|(_, _, status)| status)
            .unwrap_or_else(RuntimeHealthStatus::not_loaded);

        endpoints.push(MergedTargetEndpoint {
            account_id: key.0,
            service: key.1,
            status: health.status,
            health_state: health.state,
            health_reason: health.reason,
            source: classify_endpoint_source(&snapshot.config_targets, &snapshot.env_targets, &normalized),
        });
    }

    for (normalized, (account_id, service, status)) in normalized_runtime_statuses {
        if seen.insert(normalized.clone()) {
            endpoints.push(MergedTargetEndpoint {
                account_id,
                service,
                status: status.status,
                health_state: status.state,
                health_reason: status.reason,
                source: classify_endpoint_source(&snapshot.config_targets, &snapshot.env_targets, &normalized),
            });
        }
    }

    for key in &snapshot.env_targets {
        if !seen.insert(key.clone()) {
            continue;
        }

        endpoints.push(MergedTargetEndpoint {
            account_id: key.0.clone(),
            service: key.1.clone(),
            status: "offline".to_string(),
            health_state: TargetHealthState::Offline.as_str().to_string(),
            health_reason: TargetHealthReason::NotLoadedInRuntime.as_str().to_string(),
            source: classify_endpoint_source(&snapshot.config_targets, &snapshot.env_targets, key),
        });
    }

    endpoints.sort_by(|a, b| a.service.cmp(&b.service).then_with(|| a.account_id.cmp(&b.account_id)));
    Ok(endpoints)
}

fn runtime_target_plugin_id(specs: &[AdminTargetSpec], service: &str) -> &'static str {
    target_spec_by_service(specs, service)
        .map(|spec| builtin_target_manifest(spec.service).plugin_id)
        .unwrap_or("custom:target")
}

pub(crate) fn collect_instance_runtime_statuses<'a, E>(
    targets: Vec<SharedTarget<E>>,
    specs: &[AdminTargetSpec],
    domain: TargetDomain,
    instance_id: &str,
) -> BoxFuture<'a, HashMap<EndpointKey, RuntimeHealthStatus>>
where
    E: rustfs_targets::PluginEvent + 'a,
{
    let targets = targets
        .into_iter()
        .filter(|target| {
            let id = target.id();
            canonical_target_instance_id(runtime_target_plugin_id(specs, &id.name), domain, &id.id) == instance_id
        })
        .collect();
    collect_runtime_statuses(targets)
}

pub(crate) fn canonical_target_instance_id(plugin_id: &str, domain: TargetDomain, instance_id: &str) -> String {
    format!("{plugin_id}:{}:{}", canonical_domain_label(domain), instance_id.to_lowercase())
}

pub(crate) fn collect_target_instances(
    specs: &[AdminTargetSpec],
    route_prefix: &str,
    config: &Config,
    runtime_statuses: HashMap<EndpointKey, RuntimeHealthStatus>,
) -> S3Result<Vec<TargetInstanceReadModel>> {
    let mut instances = Vec::new();
    let mut seen = HashSet::new();
    let mut normalized_runtime_statuses: HashMap<EndpointKey, (String, String, RuntimeHealthStatus)> = HashMap::new();
    let domain = inferred_target_domain(route_prefix);
    let snapshot = collect_endpoint_snapshot(specs, route_prefix, config)?;

    for ((account_id, service), status) in runtime_statuses {
        let normalized = normalized_endpoint_key(&account_id, &service);
        normalized_runtime_statuses
            .entry(normalized)
            .or_insert((account_id, service, status));
    }

    for instance in snapshot.normalized_instances {
        let key = normalized_endpoint_key(&instance.instance_id, &instance.target_type);
        if !seen.insert(key.clone()) {
            continue;
        }

        let runtime_present = normalized_runtime_statuses.contains_key(&key);
        let health = normalized_runtime_statuses
            .remove(&key)
            .map(|(_, _, status)| status)
            .unwrap_or_else(|| {
                if instance.enabled {
                    RuntimeHealthStatus::not_loaded()
                } else {
                    RuntimeHealthStatus::disabled()
                }
            });
        let source = classify_endpoint_source_flags(instance_has_config_entry(&instance), instance_has_env_entry(&instance));

        instances.push(TargetInstanceReadModel {
            canonical_id: canonical_target_instance_id(&instance.plugin_id, domain, &instance.instance_id),
            plugin_id: instance.plugin_id,
            domain,
            subsystem: instance.subsystem,
            account_id: instance.instance_id,
            service: instance.target_type,
            status: health.status,
            health_state: health.state,
            health_reason: health.reason,
            runtime_present,
            has_env_default: instance.source_hints.has_env_default,
            source,
            enabled: instance.enabled,
            config: instance.effective_config,
        });
    }

    for (normalized, (account_id, service, status)) in normalized_runtime_statuses {
        if !seen.insert(normalized) {
            continue;
        }

        let plugin_id = runtime_target_plugin_id(specs, &service).to_owned();
        let subsystem = target_spec_by_service(specs, &service)
            .map(|spec| spec.subsystem.to_string())
            .unwrap_or_else(|| format!("{}_{}", canonical_domain_label(domain), service));
        instances.push(TargetInstanceReadModel {
            canonical_id: canonical_target_instance_id(&plugin_id, domain, &account_id),
            plugin_id,
            domain,
            subsystem,
            account_id,
            service,
            status: status.status,
            health_state: status.state,
            health_reason: status.reason,
            runtime_present: true,
            has_env_default: false,
            source: TargetEndpointSource::Runtime,
            enabled: true,
            config: KVS::new(),
        });
    }

    instances.sort_by(|a, b| a.service.cmp(&b.service).then_with(|| a.account_id.cmp(&b.account_id)));
    Ok(instances)
}

pub(crate) fn find_target_instance(
    specs: &[AdminTargetSpec],
    route_prefix: &str,
    config: &Config,
    runtime_statuses: HashMap<EndpointKey, RuntimeHealthStatus>,
    canonical_id: &str,
) -> S3Result<Option<TargetInstanceReadModel>> {
    Ok(collect_target_instances(specs, route_prefix, config, runtime_statuses)?
        .into_iter()
        .find(|instance| instance.canonical_id == canonical_id))
}

pub(crate) fn allowed_target_keys(specs: &[AdminTargetSpec], target_type: &str) -> HashSet<&'static str> {
    target_spec(specs, target_type)
        .map(|spec| spec.valid_keys.iter().copied().collect())
        .unwrap_or_default()
}

pub(crate) fn collect_validated_key_values<'a, I>(
    key_values: I,
    allowed_keys: &HashSet<&str>,
    target_type: &str,
    target_label: &str,
) -> S3Result<HashMap<String, String>>
where
    I: IntoIterator<Item = (&'a str, &'a str)>,
{
    let mut kv_map = HashMap::new();
    let mut seen = HashSet::new();

    for (key, value) in key_values {
        if !allowed_keys.contains(key) {
            return Err(s3_error!(
                InvalidArgument,
                "key '{}' is not allowed for {} type '{}'",
                key,
                target_label,
                target_type
            ));
        }

        if !seen.insert(key) {
            return Err(s3_error!(InvalidArgument, "duplicate key '{}' in request body", key));
        }

        kv_map.insert(key.to_string(), value.to_string());
    }

    Ok(kv_map)
}

pub(crate) fn validate_queue_dir(queue_dir: &str) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        let queue_dir = rustfs_targets::store::resolve_queue_dir(queue_dir);
        let queue_dir = queue_dir.as_ref();
        if !queue_dir.is_empty() {
            if !Path::new(queue_dir).is_absolute() {
                return Err(s3_error!(InvalidArgument, "queue_dir must be an absolute path"));
            }
            rustfs_utils::retry::retry_with_backoff(
                || async { tokio::fs::metadata(queue_dir).await.map(|_| ()) },
                3,
                Duration::from_millis(100),
                rustfs_utils::retry::DEFAULT_RETRY_CAP,
            )
            .await
            .map_err(|e| match e.kind() {
                ErrorKind::NotFound => s3_error!(InvalidArgument, "queue_dir does not exist"),
                ErrorKind::PermissionDenied => s3_error!(InvalidArgument, "queue_dir exists but permission is denied"),
                _ => s3_error!(InvalidArgument, "failed to access queue_dir: {}", e),
            })?;
        }
        Ok(())
    })
}

pub(crate) fn validate_target_request<'a>(
    spec: &'a AdminTargetSpec,
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    spec.validate_request(kv_map, default_queue_dir)
}

pub(crate) fn build_enabled_target_kvs<'a, 'b, I>(
    specs: &'a [AdminTargetSpec],
    key_values: I,
    target_type: &str,
    default_queue_dir: &'a str,
    target_label: &str,
) -> BoxFuture<'a, S3Result<KVS>>
where
    I: IntoIterator<Item = (&'b str, &'b str)>,
{
    let allowed_keys = allowed_target_keys(specs, target_type);
    let prepared = collect_validated_key_values(key_values, &allowed_keys, target_type, target_label).and_then(|kv_map| {
        let spec = target_spec(specs, target_type)
            .ok_or_else(|| s3_error!(InvalidArgument, "unsupported target type: '{}'", target_type))?;
        Ok((spec, kv_map))
    });
    Box::pin(async move {
        let (spec, kv_map) = prepared?;
        build_validated_target_kvs(spec, kv_map, default_queue_dir).await
    })
}

/// Validate and build from keys already checked against the target descriptor.
pub(crate) fn build_validated_target_kvs<'a>(
    spec: &'a AdminTargetSpec,
    kv_map: HashMap<String, String>,
    default_queue_dir: &'a str,
) -> BoxFuture<'a, S3Result<KVS>> {
    Box::pin(async move {
        timeout(Duration::from_secs(10), validate_target_request(spec, &kv_map, default_queue_dir))
            .await
            .map_err(|_| s3_error!(InvalidArgument, "target validation timed out after 10s"))??;

        let mut kvs = KVS::new();
        for (key, value) in kv_map {
            kvs.insert(key, value);
        }
        kvs.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        Ok(kvs)
    })
}

fn instance_has_config_entry(instance: &TargetPluginInstanceRecord) -> bool {
    instance.source_hints.has_file_instance
}

fn instance_has_env_entry(instance: &TargetPluginInstanceRecord) -> bool {
    instance.source_hints.has_env_instance
}

fn normalized_target_instances(
    specs: &[AdminTargetSpec],
    route_prefix: &str,
    config: &Config,
) -> S3Result<Vec<TargetPluginInstanceRecord>> {
    let mut instances = Vec::new();
    for spec in specs {
        instances.extend(
            try_normalize_target_plugin_instances(
                config,
                &TargetPluginInstanceCompatDescriptor {
                    domain: inferred_target_domain(route_prefix),
                    plugin_id: builtin_target_manifest(spec.service).plugin_id,
                    target_type: spec.service,
                    subsystem: spec.subsystem,
                    route_prefix,
                    valid_fields: spec.valid_keys,
                },
            )
            .map_err(|err| s3_error!(InvalidRequest, "invalid {} target environment: {}", spec.service, err))?,
        );
    }
    Ok(instances)
}

fn inferred_target_domain(route_prefix: &str) -> TargetDomain {
    match route_prefix {
        rustfs_config::notify::NOTIFY_ROUTE_PREFIX => TargetDomain::Notify,
        rustfs_config::audit::AUDIT_ROUTE_PREFIX => TargetDomain::Audit,
        _ => TargetDomain::Notify,
    }
}

fn canonical_domain_label(domain: TargetDomain) -> &'static str {
    match domain {
        TargetDomain::Notify => "notify",
        TargetDomain::Audit => "audit",
    }
}

fn target_spec_by_service<'a>(specs: &'a [AdminTargetSpec], service: &str) -> Option<&'a AdminTargetSpec> {
    specs.iter().find(|spec| spec.service == service)
}

fn collect_endpoint_snapshot(specs: &[AdminTargetSpec], route_prefix: &str, config: &Config) -> S3Result<TargetEndpointSnapshot> {
    let normalized_instances = normalized_target_instances(specs, route_prefix, config)?;
    let mut configured_keys = Vec::new();
    let mut config_targets = HbHashSet::new();
    let mut env_targets = HbHashSet::new();

    for instance in &normalized_instances {
        let key = normalized_endpoint_key(&instance.instance_id, &instance.target_type);

        if instance_has_config_entry(instance) {
            config_targets.insert(key.clone());
            if instance.enabled {
                configured_keys.push((instance.instance_id.clone(), instance.target_type.clone()));
            }
        }

        if instance_has_env_entry(instance) {
            env_targets.insert(key);
        }
    }

    Ok(TargetEndpointSnapshot {
        normalized_instances,
        configured_keys,
        config_targets,
        env_targets,
    })
}

/// Applies the literal outbound URL guard to a non-HTTP target endpoint.
///
/// Broker-style protocols do not integrate the full HTTP(S) outbound policy or
/// DNS resolver; loopback, private, link-local, unspecified, translation, and
/// metadata literals are still rejected before any connectivity probe.
fn validate_non_http_outbound_url(url: &Url, field_label: &str) -> S3Result<()> {
    validate_outbound_url(url).map_err(|err| s3_error!(InvalidArgument, "{} is not allowed: {}", field_label, err))
}

fn parse_endpoint_url(endpoint: &str, default_scheme: &str, field_label: &str) -> S3Result<Url> {
    let trimmed = endpoint.trim();
    let parsed = if trimmed.contains("://") {
        Url::parse(trimmed)
    } else {
        Url::parse(&format!("{default_scheme}://{trimmed}"))
    };
    parsed.map_err(|err| s3_error!(InvalidArgument, "invalid {}: {}", field_label, err))
}

fn validate_webhook_request(kv_map: &HashMap<String, String>) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        let endpoint = kv_map
            .get("endpoint")
            .map(String::as_str)
            .ok_or_else(|| s3_error!(InvalidArgument, "endpoint is required"))?;
        let parsed_endpoint = Url::parse(endpoint).map_err(|e| s3_error!(InvalidArgument, "invalid endpoint URL: {}", e))?;
        match parsed_endpoint.scheme() {
            "http" | "https" => {}
            other => {
                return Err(s3_error!(
                    InvalidArgument,
                    "unsupported endpoint scheme '{}'; only http and https are allowed",
                    other
                ));
            }
        }
        let outbound_policy =
            OutboundPolicy::from_env_cached().map_err(|e| s3_error!(InvalidArgument, "invalid outbound policy: {}", e))?;
        outbound_policy.validate_url(&parsed_endpoint).map_err(|err| {
            s3_error!(InvalidArgument, "{}", format_outbound_http_url_error("endpoint", &parsed_endpoint, &err))
        })?;
        if let Some(queue_dir) = kv_map.get("queue_dir") {
            validate_queue_dir(queue_dir.as_str()).await?;
        }
        if kv_map.contains_key("client_cert") != kv_map.contains_key("client_key") {
            return Err(s3_error!(InvalidArgument, "client_cert and client_key must be specified as a pair"));
        }
        Ok(())
    })
}

fn validate_webhook_request_entry<'a>(
    kv_map: &'a HashMap<String, String>,
    _default_queue_dir: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    validate_webhook_request(kv_map)
}

fn validate_mqtt_request(kv_map: &HashMap<String, String>) -> BoxFuture<'_, S3Result<()>> {
    Box::pin(async move {
        let endpoint = kv_map
            .get(MQTT_BROKER)
            .map(String::as_str)
            .ok_or_else(|| s3_error!(InvalidArgument, "broker URL is required"))?;
        let topic = kv_map
            .get(MQTT_TOPIC)
            .map(String::as_str)
            .ok_or_else(|| s3_error!(InvalidArgument, "topic is required"))?;
        let username = kv_map.get(MQTT_USERNAME).map(String::as_str);
        let password = kv_map.get(MQTT_PASSWORD).map(String::as_str);
        let tls = MQTTTlsConfig::from_values(
            kv_map.get(MQTT_TLS_POLICY).map(String::as_str),
            kv_map.get(MQTT_TLS_CA).map(String::as_str),
            kv_map.get(MQTT_TLS_CLIENT_CERT).map(String::as_str),
            kv_map.get(MQTT_TLS_CLIENT_KEY).map(String::as_str),
            kv_map.get(MQTT_TLS_TRUST_LEAF_AS_CA).map(String::as_str),
            kv_map.get(MQTT_WS_PATH_ALLOWLIST).map(String::as_str),
        )
        .map_err(|e| s3_error!(InvalidArgument, "invalid MQTT TLS settings: {}", e))?;
        let parsed_broker = Url::parse(endpoint).map_err(|e| s3_error!(InvalidArgument, "invalid broker URL: {}", e))?;
        rustfs_targets::target::mqtt::validate_mqtt_broker_url(&parsed_broker, &tls)
            .map_err(|e| s3_error!(InvalidArgument, "invalid broker URL: {}", e))?;
        validate_non_http_outbound_url(&parsed_broker, "broker URL")?;
        check_mqtt_broker_available_with_tls(parsed_broker.as_str(), topic, username, password, &tls)
            .await
            .map_err(|e| match e {
                TargetError::Configuration(_) => s3_error!(InvalidArgument, "invalid MQTT configuration: {}", e),
                _ => s3_error!(InvalidArgument, "mqtt connectivity check failed: {}", e),
            })?;

        if let Some(queue_dir) = kv_map.get("queue_dir") {
            validate_queue_dir(queue_dir.as_str()).await?;
            if let Some(qos) = kv_map.get(MQTT_QOS) {
                match qos.parse::<u8>() {
                    Ok(1) | Ok(2) => {}
                    Ok(0) => return Err(s3_error!(InvalidArgument, "qos should be 1 or 2 if queue_dir is set")),
                    _ => return Err(s3_error!(InvalidArgument, "qos must be an integer 0, 1, or 2")),
                }
            }
        }

        Ok(())
    })
}

fn validate_mqtt_request_entry<'a>(
    kv_map: &'a HashMap<String, String>,
    _default_queue_dir: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    validate_mqtt_request(kv_map)
}

fn validate_mysql_request_entry<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    target_type: TargetType,
) -> BoxFuture<'a, S3Result<()>> {
    validate_mysql_request(kv_map, default_queue_dir, target_type)
}

fn validate_nats_request<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    validate_nats_request_impl(kv_map, default_queue_dir, domain)
}

fn validate_nats_request_impl<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(queue_dir) = kv_map.get("queue_dir") {
            validate_queue_dir(queue_dir.as_str()).await?;
        }
        let args = build_nats_args(&to_kvs(kv_map), default_queue_dir, domain.runtime_target_type())
            .map_err(|e| s3_error!(InvalidArgument, "invalid NATS configuration: {}", e))?;
        let nats_url = parse_endpoint_url(&args.address, "nats", "NATS address")?;
        validate_non_http_outbound_url(&nats_url, "NATS address")?;
        check_nats_server_available(&args).await.map_err(|e| match e {
            TargetError::Configuration(_) => s3_error!(InvalidArgument, "invalid NATS configuration: {}", e),
            _ => s3_error!(InvalidArgument, "nats connectivity check failed: {}", e),
        })
    })
}

fn validate_kafka_request<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    validate_kafka_request_impl(kv_map, default_queue_dir, domain)
}

fn validate_kafka_request_impl<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(queue_dir) = kv_map.get(KAFKA_QUEUE_DIR) {
            validate_queue_dir(queue_dir.as_str()).await?;
        }

        if !kv_map.contains_key(KAFKA_BROKERS) {
            return Err(s3_error!(InvalidArgument, "kafka brokers are required"));
        }
        if !kv_map.contains_key(KAFKA_TOPIC) {
            return Err(s3_error!(InvalidArgument, "kafka topic is required"));
        }

        let args = build_kafka_args(&to_kvs(kv_map), default_queue_dir, domain.runtime_target_type())
            .map_err(|e| s3_error!(InvalidArgument, "invalid Kafka configuration: {}", e))?;
        for broker in &args.brokers {
            let broker_url = parse_endpoint_url(broker, "kafka", "Kafka broker address")?;
            validate_non_http_outbound_url(&broker_url, "Kafka broker address")?;
        }
        check_kafka_broker_available(&args).await.map_err(|e| match e {
            TargetError::Configuration(_) => s3_error!(InvalidArgument, "invalid Kafka configuration: {}", e),
            _ => s3_error!(InvalidArgument, "kafka connectivity check failed: {}", e),
        })
    })
}

fn validate_amqp_request<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    validate_amqp_request_impl(kv_map, default_queue_dir, domain)
}

fn validate_amqp_request_impl<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(queue_dir) = kv_map.get(AMQP_QUEUE_DIR) {
            validate_queue_dir(queue_dir.as_str()).await?;
        }
        let args = build_amqp_args(&to_kvs(kv_map), default_queue_dir, domain.runtime_target_type())
            .map_err(|e| s3_error!(InvalidArgument, "invalid AMQP configuration: {}", e))?;
        validate_non_http_outbound_url(&args.url, "AMQP URL")?;
        check_amqp_broker_available(&args).await.map_err(|e| match e {
            TargetError::Configuration(_) => s3_error!(InvalidArgument, "invalid AMQP configuration: {}", e),
            _ => s3_error!(InvalidArgument, "amqp connectivity check failed: {}", e),
        })
    })
}

fn validate_pulsar_request<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    validate_pulsar_request_impl(kv_map, default_queue_dir, domain)
}

fn validate_pulsar_request_impl<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(queue_dir) = kv_map.get("queue_dir") {
            validate_queue_dir(queue_dir.as_str()).await?;
        }
        let args = build_pulsar_args(&to_kvs(kv_map), default_queue_dir, domain.runtime_target_type())
            .map_err(|e| s3_error!(InvalidArgument, "invalid Pulsar configuration: {}", e))?;
        let pulsar_url = validate_pulsar_broker(&args.broker)
            .map_err(|e| s3_error!(InvalidArgument, "invalid Pulsar configuration: {}", e))?;
        validate_non_http_outbound_url(&pulsar_url, "Pulsar broker URL")?;
        check_pulsar_broker_available(&args).await.map_err(|e| match e {
            TargetError::Configuration(_) => s3_error!(InvalidArgument, "invalid Pulsar configuration: {}", e),
            _ => s3_error!(InvalidArgument, "pulsar connectivity check failed: {}", e),
        })
    })
}

fn validate_mysql_request<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    target_type: TargetType,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(queue_dir) = kv_map.get(MYSQL_QUEUE_DIR) {
            validate_queue_dir(queue_dir.as_str()).await?;
        }

        let args = build_mysql_args(&to_kvs(kv_map), default_queue_dir, target_type)
            .map_err(|e| s3_error!(InvalidArgument, "invalid MySQL configuration: {}", e))?;
        let dsn =
            MySqlDsn::parse(&args.dsn_string).map_err(|e| s3_error!(InvalidArgument, "invalid MySQL configuration: {}", e))?;
        let mysql_url = Url::parse(&format!("mysql://{}:{}", dsn.host, dsn.port))
            .map_err(|e| s3_error!(InvalidArgument, "invalid MySQL host: {}", e))?;
        validate_non_http_outbound_url(&mysql_url, "MySQL host")?;
        check_mysql_server_available(&args).await.map_err(|e| match e {
            TargetError::Configuration(_) => s3_error!(InvalidArgument, "invalid MySQL configuration: {}", e),
            _ => s3_error!(InvalidArgument, "mysql connectivity check failed: {}", e),
        })
    })
}

fn validate_postgres_request<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    validate_postgres_request_impl(kv_map, default_queue_dir, domain)
}

fn validate_postgres_request_impl<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(queue_dir) = kv_map.get(POSTGRES_QUEUE_DIR) {
            validate_queue_dir(queue_dir.as_str()).await?;
        }
        let args = build_postgres_args(&to_kvs(kv_map), default_queue_dir, domain.runtime_target_type())
            .map_err(|e| s3_error!(InvalidArgument, "invalid PostgreSQL configuration: {}", e))?;
        let postgres_url =
            Url::parse(&args.dsn_string).map_err(|e| s3_error!(InvalidArgument, "invalid PostgreSQL configuration: {}", e))?;
        validate_non_http_outbound_url(&postgres_url, "PostgreSQL host")?;
        check_postgres_server_available(&args).await.map_err(|e| match e {
            TargetError::Configuration(_) => s3_error!(InvalidArgument, "invalid PostgreSQL configuration: {}", e),
            _ => s3_error!(InvalidArgument, "postgres connectivity check failed: {}", e),
        })
    })
}

fn validate_redis_request<'a>(
    kv_map: &'a HashMap<String, String>,
    default_queue_dir: &'a str,
    domain: TargetDomain,
    default_channel: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        if let Some(queue_dir) = kv_map.get(REDIS_QUEUE_DIR) {
            validate_queue_dir(queue_dir.as_str()).await?;
        }

        validate_redis_config(&to_kvs(kv_map), default_queue_dir, default_channel)
            .map_err(|e| s3_error!(InvalidArgument, "invalid Redis configuration: {}", e))?;

        let args = build_redis_args(&to_kvs(kv_map), default_queue_dir, default_channel, domain.runtime_target_type())
            .map_err(|e| s3_error!(InvalidArgument, "invalid Redis configuration: {}", e))?;
        validate_non_http_outbound_url(&args.url, "Redis URL")?;
        check_redis_server_available(&args).await.map_err(|e| match e {
            TargetError::Configuration(_) => s3_error!(InvalidArgument, "invalid Redis configuration: {}", e),
            _ => s3_error!(InvalidArgument, "redis connectivity check failed: {}", e),
        })
    })
}

fn to_kvs(kv_map: &HashMap<String, String>) -> rustfs_config::server_config::KVS {
    let mut kvs = rustfs_config::server_config::KVS::new();
    for (key, value) in kv_map {
        kvs.insert(key.clone(), value.clone());
    }
    kvs
}

#[cfg(test)]
mod webhook_request_tests {
    use super::validate_webhook_request;
    use rustfs_utils::egress::ENV_OUTBOUND_ALLOW_ORIGINS;
    use std::collections::HashMap;

    #[tokio::test]
    async fn private_webhook_request_is_rejected_with_operator_action() {
        let config = HashMap::from([("endpoint".to_string(), "http://192.168.1.2:1880/webhook/rustfs".to_string())]);

        let err = validate_webhook_request(&config)
            .await
            .expect_err("a private webhook must require an explicit outbound allowlist");
        let message = err
            .message()
            .expect("the validation error should explain the operator action");

        assert!(message.contains(&format!("add http://192.168.1.2:1880 to {ENV_OUTBOUND_ALLOW_ORIGINS}")));
        assert!(message.contains("private address"));
        assert!(message.contains("comma-separated"));
        assert!(message.contains("restart RustFS"), "unexpected message: {message}");
        assert!(!message.contains("/webhook/rustfs"));
    }

    #[tokio::test]
    async fn metadata_webhook_request_does_not_offer_allowlist_override() {
        let config = HashMap::from([("endpoint".to_string(), "http://169.254.169.254/latest/meta-data".to_string())]);

        let err = validate_webhook_request(&config)
            .await
            .expect_err("the metadata endpoint must remain permanently blocked");
        let message = err.message().expect("the validation error should explain the rejection");

        assert!(message.contains("metadata endpoint"));
        assert!(!message.contains(ENV_OUTBOUND_ALLOW_ORIGINS));
    }

    #[tokio::test]
    async fn public_webhook_still_passes_outbound_preflight() {
        let config = HashMap::from([("endpoint".to_string(), "https://hooks.example/webhook".to_string())]);

        validate_webhook_request(&config)
            .await
            .expect("a public HTTPS webhook should pass outbound preflight");
    }
}

#[cfg(test)]
mod non_http_target_egress_tests {
    use super::{parse_endpoint_url, validate_mqtt_request, validate_non_http_outbound_url};
    use rustfs_config::{MQTT_BROKER, MQTT_TOPIC};
    use std::collections::HashMap;

    #[tokio::test]
    async fn private_mqtt_broker_is_rejected_before_connectivity_check() {
        let config = HashMap::from([
            (MQTT_BROKER.to_string(), "mqtt://192.168.1.20:1883".to_string()),
            (MQTT_TOPIC.to_string(), "events".to_string()),
        ]);

        let err = validate_mqtt_request(&config)
            .await
            .expect_err("a private broker literal must require an explicit exemption");
        let message = err.message().expect("the validation error should explain the rejection");
        assert!(message.contains("private address"), "unexpected message: {message}");
        assert!(!message.contains("connectivity check failed"));
    }

    #[tokio::test]
    async fn metadata_mqtt_broker_is_rejected_before_connectivity_check() {
        let config = HashMap::from([
            (MQTT_BROKER.to_string(), "mqtt://169.254.169.254:1883".to_string()),
            (MQTT_TOPIC.to_string(), "events".to_string()),
        ]);

        let err = validate_mqtt_request(&config)
            .await
            .expect_err("a metadata endpoint must remain permanently blocked");
        let message = err.message().expect("the validation error should explain the rejection");
        assert!(message.contains("metadata endpoint"), "unexpected message: {message}");
    }

    #[test]
    fn host_only_endpoints_parse_with_default_scheme_for_guard() {
        let url = parse_endpoint_url("127.0.0.1:9092", "kafka", "broker").expect("host:port parses");
        assert!(validate_non_http_outbound_url(&url, "broker").is_err());
        let public = parse_endpoint_url("broker.example.com:9092", "kafka", "broker").expect("host:port parses");
        assert!(validate_non_http_outbound_url(&public, "broker").is_ok());
    }
}

#[cfg(test)]
mod owned_response_tests {
    use super::owned_build_json_response;

    #[tokio::test]
    async fn owned_build_json_response_sets_json_content_type_and_echoes_the_request_id() {
        let request_id = http::HeaderValue::from_static("req-42");
        for id in [None, Some(&request_id)] {
            let (status, headers, mut body) =
                owned_build_json_response(http::StatusCode::ACCEPTED, rustfs_s3_types::Body::from("{\"ok\":true}"), id)
                    .into_parts();
            assert_eq!(status, http::StatusCode::ACCEPTED);
            assert_eq!(
                headers.get(http::header::CONTENT_TYPE).and_then(|v| v.to_str().ok()),
                Some("application/json")
            );
            assert_eq!(headers.get("x-request-id"), id);
            assert_eq!(headers.len(), 1 + usize::from(id.is_some()));
            assert_eq!(body.store_all_limited(64).await.expect("body reads").as_ref(), b"{\"ok\":true}");
        }
    }
}

#[cfg(test)]
mod instance_runtime_status_tests {
    use super::{admin_target_spec_from_builtin, collect_instance_runtime_statuses};
    use rustfs_targets::{
        SharedTarget, TargetDomain, catalog::builtin::builtin_notify_target_admin_descriptors, testkit::MockTarget,
    };
    use std::sync::Arc;
    use std::time::Duration;
    use tokio::sync::Notify;

    #[tokio::test]
    async fn instance_health_only_probes_matching_canonical_targets() {
        let specs: Vec<_> = builtin_notify_target_admin_descriptors()
            .iter()
            .map(admin_target_spec_from_builtin)
            .collect();
        let wanted = MockTarget::new("Primary", "webhook");
        let unrelated = MockTarget::new("Primary", "nats").with_health_gate(Arc::new(Notify::new()));
        let unrelated_started = unrelated.health_started();
        let targets: Vec<SharedTarget<rustfs_notify::Event>> = vec![Arc::new(wanted), Arc::new(unrelated)];
        let statuses = tokio::time::timeout(
            Duration::from_secs(1),
            collect_instance_runtime_statuses(targets, &specs, TargetDomain::Notify, "builtin:webhook:notify:primary"),
        )
        .await
        .expect("unrelated blocked health must not delay instance detail");
        assert_eq!(statuses.len(), 1);
        assert!(statuses.contains_key(&("Primary".into(), "webhook".into())));
        assert!(
            tokio::time::timeout(Duration::from_millis(20), unrelated_started.notified())
                .await
                .is_err()
        );
    }

    #[tokio::test]
    async fn instance_health_preserves_unknown_runtime_identity_collisions() {
        let specs: Vec<_> = builtin_notify_target_admin_descriptors()
            .iter()
            .map(admin_target_spec_from_builtin)
            .collect();
        let targets: Vec<SharedTarget<rustfs_notify::Event>> = vec![
            Arc::new(MockTarget::new("Primary", "custom-one")),
            Arc::new(MockTarget::new("PRIMARY", "custom-two")),
            Arc::new(MockTarget::new("Primary", "webhook")),
        ];
        let statuses =
            collect_instance_runtime_statuses(targets, &specs, TargetDomain::Notify, "custom:target:notify:primary").await;
        assert_eq!(statuses.len(), 2);
        assert!(statuses.contains_key(&("Primary".into(), "custom-one".into())));
        assert!(statuses.contains_key(&("PRIMARY".into(), "custom-two".into())));
    }
}

#[cfg(test)]
mod queue_dir_resolution_tests {
    use super::validate_queue_dir;
    use rustfs_config::server_config::KVS;
    use rustfs_config::{AUDIT_DEFAULT_DIR, ENV_TARGET_STORE_DIR, EVENT_DEFAULT_DIR, REDIS_QUEUE_DIR, REDIS_URL};
    use rustfs_targets::{config::build_redis_args, target::TargetType};
    use serial_test::serial;

    fn redis_config() -> KVS {
        let mut config = KVS::new();
        config.insert(REDIS_URL.to_string(), "redis://127.0.0.1:6379/".to_string());
        config
    }

    #[tokio::test]
    #[serial]
    async fn default_queue_dirs_follow_the_target_store_root() {
        let root = tempfile::tempdir().expect("queue store root");
        let root_text = root.path().to_str().expect("UTF-8 queue store root").to_owned();
        temp_env::async_with_vars([(ENV_TARGET_STORE_DIR, Some(root_text.as_str()))], async {
            let notify = build_redis_args(&redis_config(), EVENT_DEFAULT_DIR, "events", TargetType::NotifyEvent)
                .expect("default notify queue");
            assert_eq!(notify.queue_dir, root.path().join("events").to_string_lossy());
            let audit =
                build_redis_args(&redis_config(), AUDIT_DEFAULT_DIR, "audit", TargetType::AuditLog).expect("default audit queue");
            assert_eq!(audit.queue_dir, root.path().join("audit").to_string_lossy());

            let explicit = root.path().join("operator-queue").to_string_lossy().into_owned();
            let mut config = redis_config();
            config.insert(REDIS_QUEUE_DIR.to_string(), explicit.clone());
            let args = build_redis_args(&config, EVENT_DEFAULT_DIR, "events", TargetType::NotifyEvent).expect("explicit queue");
            assert_eq!(args.queue_dir, explicit, "an operator path must not be relocated");
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn explicit_logical_default_is_validated_at_its_resolved_directory() {
        let root = tempfile::tempdir().expect("queue store root");
        let root_text = root.path().to_str().expect("UTF-8 queue store root").to_owned();
        temp_env::async_with_vars([(ENV_TARGET_STORE_DIR, Some(root_text.as_str()))], async {
            let missing = validate_queue_dir(EVENT_DEFAULT_DIR)
                .await
                .expect_err("the resolved queue directory does not exist yet");
            assert!(missing.message().is_some_and(|message| message.contains("does not exist")));
            std::fs::create_dir(root.path().join("events")).expect("resolved queue directory");
            validate_queue_dir(EVENT_DEFAULT_DIR)
                .await
                .expect("the logical default must be checked where this node stores it");
        })
        .await;
    }
}
