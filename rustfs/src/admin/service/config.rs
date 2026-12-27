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

use crate::admin::runtime_sources::{
    AppContext, current_app_context, current_notification_system_for_context, current_object_store_handle_for_context,
    current_server_config, publish_server_config, publish_storage_class_config,
};
use crate::admin::storage_api::config::{
    STORAGE_CLASS_SUB_SYS, read_existing_admin_server_config_no_lock, storageclass, with_admin_server_config_read_lock,
};
use crate::admin::storage_api::contract::admin::StorageAdminApi;
use crate::admin::storage_api::runtime::ECStore;
use crate::server::{
    MODULE_SWITCHES_SIGNAL_SUBSYSTEM, apply_audit_module_switch_for_context, is_audit_module_enabled,
    reconcile_event_notifier_from_store,
};
use futures::FutureExt as _;
use futures::future::BoxFuture;
use rustfs_audit::{AuditError, audit_system, system::AuditSystemState};
use rustfs_config::AUDIT_DEFAULT_DIR;
use rustfs_config::audit::{AUDIT_REDIS_DEFAULT_CHANNEL, AUDIT_SUB_SYSTEMS, AUDIT_WEBHOOK_SUB_SYS};
use rustfs_config::notify::{NOTIFY_ROUTE_PREFIX, NOTIFY_SUB_SYSTEMS};
use rustfs_config::oidc::IDENTITY_OPENID_SUB_SYS;
use rustfs_config::server_config::{Config as ServerConfig, KVS};
use rustfs_config::{DEFAULT_DELIMITER, ENABLE_KEY, EnableState};
use rustfs_config::{HEAL_SUB_SYS, SCANNER_SUB_SYS};
use rustfs_iam::oidc::{
    load_oidc_config_snapshot, load_oidc_provider_configs_from_server_config, validate_unique_provider_issuers,
};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result};
use rustfs_targets::config::{
    try_collect_target_configs, validate_amqp_config, validate_kafka_config, validate_mqtt_config, validate_mysql_config,
    validate_nats_config, validate_postgres_config, validate_pulsar_config, validate_redis_config, validate_webhook_config,
};
use std::future::Future;
use tokio::sync::Mutex as AsyncMutex;
use tracing::warn;
use url::Url;

static RUNTIME_CONFIG_RELOAD_MUTEX: AsyncMutex<()> = AsyncMutex::const_new(());

// Runtime publication lock order: reload mutex -> server-config local lock ->
// transaction lock -> config object lock.
pub(crate) fn with_runtime_config_reload_lock<Fut, T>(operation: Fut) -> BoxFuture<'static, S3Result<T>>
where
    Fut: Future<Output = S3Result<T>> + Send + 'static,
    T: Send + 'static,
{
    async move {
        let reload_guard = RUNTIME_CONFIG_RELOAD_MUTEX.lock().await;
        tokio::spawn(async move {
            let _reload_guard = reload_guard;
            operation.await
        })
        .await
        .map_err(|err| {
            let outcome = if err.is_cancelled() { "cancelled" } else { "panicked" };
            internal_error(format!("runtime config reload task {outcome}"))
        })?
    }
    .boxed()
}

pub fn is_dynamic_config_subsystem(sub_system: &str) -> bool {
    NOTIFY_SUB_SYSTEMS.contains(&sub_system)
        || AUDIT_SUB_SYSTEMS.contains(&sub_system)
        || matches!(sub_system, STORAGE_CLASS_SUB_SYS | SCANNER_SUB_SYS | HEAL_SUB_SYS)
}

pub(crate) const FULL_CONFIG_WORKER_SUBSYSTEMS: [&str; 2] = [AUDIT_WEBHOOK_SUB_SYS, SCANNER_SUB_SYS];
pub(crate) const EVENT_CONFIG_WORKER_RELOAD_FAILED: &str = "config_worker_reload_failed";
pub(crate) const LOG_COMPONENT_ADMIN: &str = "admin";
pub(crate) const LOG_SUBSYSTEM_CONFIG: &str = "config";
pub(crate) const CONFIG_WORKER_RELOAD_FAILURE_STATE: &str = "best_effort_reload_failed";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DynamicConfigWorkerMutation {
    None,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DynamicConfigReloadPlan {
    worker_mutation: DynamicConfigWorkerMutation,
}

fn dynamic_config_reload_plan(sub_system: &str) -> Option<DynamicConfigReloadPlan> {
    is_dynamic_config_subsystem(sub_system).then_some(DynamicConfigReloadPlan {
        worker_mutation: DynamicConfigWorkerMutation::None,
    })
}

fn internal_error(message: impl Into<String>) -> S3Error {
    S3Error::with_message(S3ErrorCode::InternalError, message.into())
}

fn invalid_request(message: impl Into<String>) -> S3Error {
    S3Error::with_message(S3ErrorCode::InvalidRequest, message.into())
}

fn resolve_runtime_config_store_for_context(context: Option<&AppContext>) -> S3Result<std::sync::Arc<ECStore>> {
    current_object_store_handle_for_context(context).ok_or_else(|| internal_error("storage layer not initialized"))
}

#[derive(Debug, Default)]
pub(crate) struct PreparedRuntimeConfig {
    storage_class: Option<storageclass::Config>,
}

impl PreparedRuntimeConfig {
    fn publish_storage_class_with(self, publish: impl FnOnce(storageclass::Config)) -> bool {
        let Some(config) = self.storage_class else {
            return false;
        };

        publish(config);
        true
    }

    fn publish_storage_class_for_context_with(
        self,
        context: Option<&AppContext>,
        publish_fallback: impl FnOnce(storageclass::Config),
    ) -> S3Result<()> {
        if self.publish_storage_class_with(|config| {
            if let Some(context) = context {
                context.storage_class().set(config);
            } else {
                publish_fallback(config);
            }
        }) {
            Ok(())
        } else {
            Err(internal_error("prepared storage class candidate is missing"))
        }
    }

    fn publish_storage_class_for_context(self, context: Option<&AppContext>) -> S3Result<()> {
        self.publish_storage_class_for_context_with(context, publish_storage_class_config)
    }
}

fn publish_server_config_for_context(context: Option<&AppContext>, config: ServerConfig) {
    if let Some(context) = context {
        context.server_config().set(config);
    } else {
        publish_server_config(config);
    }
}

fn prepare_storage_class_kvs(kvs: &KVS, set_drive_counts: &[usize]) -> S3Result<storageclass::Config> {
    if let Some((&first_width, rest)) = set_drive_counts.split_first() {
        for (pool_idx, &width) in rest.iter().enumerate() {
            if width != first_width {
                return Err(invalid_request(format!(
                    "invalid storage class config: erasure stripe width mismatch across pools (pool {} has {} drives per set, expected {} matching pool 0)",
                    pool_idx + 1,
                    width,
                    first_width
                )));
            }
        }
    }
    storageclass::lookup_config_for_pools(kvs, set_drive_counts)
        .map_err(|err| invalid_request(format!("invalid storage class config: {err}")))
}

#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct StorageClassMutationCheck<'a> {
    pub(crate) baseline: Option<&'a ServerConfig>,
    pub(crate) explicit_standard: bool,
    pub(crate) explicit_rrs: bool,
}

impl<'a> StorageClassMutationCheck<'a> {
    pub(crate) const fn new(baseline: &'a ServerConfig, explicit_standard: bool, explicit_rrs: bool) -> Self {
        Self {
            baseline: Some(baseline),
            explicit_standard,
            explicit_rrs,
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum StorageClassValidationMode<'a> {
    /// Converging runtime state from already-persisted config + process env
    /// overrides (peer dynamic reload, snapshot reload, local apply).
    RuntimeReload,
    /// Validating an admin config mutation (`set-config-kv`, `del-config-kv`,
    /// `set-config`, `restore-config-history`, or direct validation).
    Mutation(StorageClassMutationCheck<'a>),
}

fn is_default_rrs_sentinel(value: &str) -> bool {
    value.is_empty() || value == storageclass::DEFAULT_RRS_STORAGE_CLASS
}

fn rrs_values_equivalent(candidate: &str, baseline: &str) -> bool {
    candidate == baseline || (is_default_rrs_sentinel(candidate) && is_default_rrs_sentinel(baseline))
}

async fn prepare_storage_class_runtime_config_for_context(
    context: Option<&AppContext>,
    config: &ServerConfig,
    mode: StorageClassValidationMode<'_>,
) -> S3Result<storageclass::Config> {
    let store = resolve_runtime_config_store_for_context(context)?;
    let kvs = config.get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER).unwrap_or_default();
    let set_drive_counts = StorageAdminApi::set_drive_counts(store.as_ref());

    let parsed = prepare_storage_class_kvs(&kvs, &set_drive_counts)?;
    if let Some((locked_w, locked_std, locked_rrs)) = StorageAdminApi::locked_erasure_policy(store.as_ref()) {
        let width = set_drive_counts.first().copied().unwrap_or(0);
        let std_parity = parsed
            .parity_for_pool(storageclass::STANDARD, 0, width)
            .or_else(|| parsed.get_parity_for_sc(storageclass::STANDARD))
            .unwrap_or(0);
        let rrs_parity = parsed
            .parity_for_pool(storageclass::RRS, 0, width)
            .or_else(|| parsed.get_parity_for_sc(storageclass::RRS))
            .unwrap_or(0);
        if width != locked_w || std_parity != locked_std || rrs_parity != locked_rrs {
            return Err(invalid_request(format!(
                "storage class erasure width and EC parity are immutable once RustFS has started: requested W={width} STANDARD=EC:{std_parity} RRS=EC:{rrs_parity}, locked at W={locked_w} STANDARD=EC:{locked_std} RRS=EC:{locked_rrs}"
            )));
        }

        // On admin mutations, also validate persisted KVS parity changes/clears
        // without process environment overrides so an active env var cannot
        // mask a conflicting persisted write or clearing to an incompatible
        // automatic fallback, while preserving unchanged env-shadowed or
        // default entries (such as `DEFAULT_KVS`'s `rrs = "EC:1"`).
        if let StorageClassValidationMode::Mutation(check) = mode {
            let owned_baseline = if check.baseline.is_none() {
                context
                    .and_then(|ctx| ctx.server_config().get())
                    .or_else(|| if context.is_none() { current_server_config() } else { None })
            } else {
                None
            };
            let baseline = check.baseline.or(owned_baseline.as_ref());

            let cand_std = kvs.lookup(storageclass::CLASS_STANDARD).unwrap_or_default();
            let cand_std = cand_std.trim();
            let cand_rrs = kvs.lookup(storageclass::CLASS_RRS).unwrap_or_default();
            let cand_rrs = cand_rrs.trim();

            let (validate_std, validate_rrs) = if let Some(baseline_cfg) = baseline {
                let base_kvs = baseline_cfg
                    .get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER)
                    .unwrap_or_default();
                let base_std = base_kvs.lookup(storageclass::CLASS_STANDARD).unwrap_or_default();
                let base_rrs = base_kvs.lookup(storageclass::CLASS_RRS).unwrap_or_default();
                (
                    check.explicit_standard || cand_std != base_std.trim(),
                    check.explicit_rrs || !rrs_values_equivalent(cand_rrs, base_rrs.trim()),
                )
            } else {
                (
                    check.explicit_standard || !cand_std.is_empty(),
                    check.explicit_rrs || !is_default_rrs_sentinel(cand_rrs),
                )
            };

            if validate_std {
                let persisted_std = storageclass::resolve_persisted_standard_parity(cand_std, locked_w)
                    .map_err(|err| invalid_request(format!("invalid storage class config: {err}")))?;
                if persisted_std != locked_std {
                    return Err(invalid_request(format!(
                        "storage class STANDARD EC parity is immutable once RustFS has started: requested EC:{persisted_std}, locked at EC:{locked_std} (W={locked_w})"
                    )));
                }
            }
            if validate_rrs {
                let persisted_rrs = storageclass::resolve_persisted_rrs_parity(cand_rrs, locked_w)
                    .map_err(|err| invalid_request(format!("invalid storage class config: {err}")))?;
                if persisted_rrs != locked_rrs {
                    return Err(invalid_request(format!(
                        "storage class RRS EC parity is immutable once RustFS has started: requested EC:{persisted_rrs}, locked at EC:{locked_rrs} (W={locked_w})"
                    )));
                }
            }
        }
    }

    Ok(parsed)
}

async fn apply_storage_class_runtime_config_for_context(context: Option<&AppContext>, config: &ServerConfig) -> S3Result<()> {
    let parsed = prepare_storage_class_runtime_config_for_context(context, config, StorageClassValidationMode::RuntimeReload)
        .await
        .map_err(|err| internal_error(format!("failed to apply storage class config: {err}")))?;
    PreparedRuntimeConfig {
        storage_class: Some(parsed),
    }
    .publish_storage_class_for_context(context)?;
    Ok(())
}

#[cfg(test)]
fn validate_storage_class_kvs(kvs: &KVS, set_drive_counts: &[usize]) -> S3Result<()> {
    prepare_storage_class_kvs(kvs, set_drive_counts).map(|_| ())
}

fn target_enabled(kvs: &KVS) -> bool {
    kvs.lookup(ENABLE_KEY)
        .and_then(|value| value.parse::<EnableState>().ok())
        .is_some_and(|state| state.is_enabled())
}

fn target_kvs(config: &ServerConfig, sub_system: &str, target: &str) -> KVS {
    let mut kvs = config.get_value(sub_system, DEFAULT_DELIMITER).unwrap_or_default();
    if target != DEFAULT_DELIMITER
        && let Some(target_kvs) = config.0.get(sub_system).and_then(|targets| targets.get(target))
    {
        kvs.extend(target_kvs.clone());
    }

    kvs
}

fn validate_notify_subsystem_config(config: &ServerConfig, sub_system: &str) -> S3Result<()> {
    let Some(descriptor) = rustfs_notify::factory::builtin_target_descriptors()
        .into_iter()
        .find(|descriptor| descriptor.subsystem() == sub_system)
    else {
        return Ok(());
    };
    let plugin = descriptor.plugin();

    for (target, kvs) in try_collect_target_configs(config, NOTIFY_ROUTE_PREFIX, plugin.target_type(), plugin.valid_fields_set())
        .map_err(|err| invalid_request(format!("invalid {sub_system} config: {err}")))?
    {
        plugin
            .validate_config(&kvs)
            .map_err(|err| invalid_request(format!("invalid {sub_system} config for target '{target}': {err}")))?;
    }

    Ok(())
}

fn validate_audit_subsystem_config(config: &ServerConfig, sub_system: &str) -> S3Result<()> {
    let Some(targets) = config.0.get(sub_system) else {
        return Ok(());
    };

    for target in targets.keys() {
        let kvs = target_kvs(config, sub_system, target);
        if !target_enabled(&kvs) {
            continue;
        }

        let result = match sub_system {
            "audit_webhook" => validate_webhook_config(&kvs, AUDIT_DEFAULT_DIR),
            "audit_amqp" => validate_amqp_config(&kvs, AUDIT_DEFAULT_DIR),
            "audit_kafka" => validate_kafka_config(&kvs, AUDIT_DEFAULT_DIR),
            "audit_mqtt" => validate_mqtt_config(&kvs),
            "audit_mysql" => validate_mysql_config(&kvs, AUDIT_DEFAULT_DIR),
            "audit_nats" => validate_nats_config(&kvs, AUDIT_DEFAULT_DIR),
            "audit_postgres" => validate_postgres_config(&kvs, AUDIT_DEFAULT_DIR),
            "audit_pulsar" => validate_pulsar_config(&kvs, AUDIT_DEFAULT_DIR),
            "audit_redis" => validate_redis_config(&kvs, AUDIT_DEFAULT_DIR, AUDIT_REDIS_DEFAULT_CHANNEL),
            _ => return Ok(()),
        };

        result.map_err(|err| invalid_request(format!("invalid {sub_system} config for target '{target}': {err}")))?;
    }

    Ok(())
}

fn is_valid_provider_id(id: &str) -> bool {
    !id.is_empty() && id.chars().all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
}

fn is_valid_scheme(scheme: &str) -> bool {
    scheme == "http" || scheme == "https"
}

fn validate_absolute_http_url(value: &str, field_name: &str) -> S3Result<()> {
    let parsed = Url::parse(value).map_err(|_| invalid_request(format!("{field_name} must be an absolute http/https URL")))?;
    if !is_valid_scheme(parsed.scheme()) || parsed.host_str().is_none() {
        return Err(invalid_request(format!("{field_name} must be an absolute http/https URL")));
    }

    Ok(())
}

fn validate_identity_openid_config(config: &ServerConfig) -> S3Result<()> {
    if let Some(targets) = config.0.get(IDENTITY_OPENID_SUB_SYS) {
        for target in targets.keys() {
            if target == DEFAULT_DELIMITER {
                continue;
            }
            if !is_valid_provider_id(target) {
                return Err(invalid_request(format!("invalid provider_id '{target}'")));
            }
        }
    }

    for provider in load_oidc_provider_configs_from_server_config(config) {
        if !is_valid_provider_id(&provider.id) {
            return Err(invalid_request(format!("invalid provider_id '{}'", provider.id)));
        }
        if provider.config_url.trim().is_empty() {
            return Err(invalid_request(format!("identity_openid provider '{}' requires config_url", provider.id)));
        }
        validate_absolute_http_url(&provider.config_url, "config_url")?;

        if provider.client_id.trim().is_empty() {
            return Err(invalid_request(format!("identity_openid provider '{}' requires client_id", provider.id)));
        }

        if !provider.redirect_uri_dynamic {
            let Some(redirect_uri) = provider.redirect_uri.as_deref() else {
                return Err(invalid_request(format!(
                    "identity_openid provider '{}' requires redirect_uri when redirect_uri_dynamic is off",
                    provider.id
                )));
            };
            validate_absolute_http_url(redirect_uri, "redirect_uri")?;
        } else if let Some(redirect_uri) = provider.redirect_uri.as_deref() {
            validate_absolute_http_url(redirect_uri, "redirect_uri")?;
        }

        if !provider.scopes.iter().any(|scope| scope == "openid") {
            return Err(invalid_request(format!(
                "identity_openid provider '{}' scopes must include openid",
                provider.id
            )));
        }
    }

    let snapshot = load_oidc_config_snapshot(Some(config));
    validate_unique_provider_issuers(snapshot.providers())
        .map_err(|err| invalid_request(format!("invalid identity_openid config: {err}")))?;

    Ok(())
}

async fn validate_vector_maintenance_config(context: Option<&AppContext>, config: &ServerConfig) -> S3Result<()> {
    let config = crate::table_catalog::VectorMaintenanceRuntimeConfig::from_server_config(config)
        .map_err(|error| invalid_request(format!("invalid Vector maintenance config: {error}")))?;
    if config.enabled && !config.execution_account.is_empty() {
        let context = context.ok_or_else(|| invalid_request("Vector maintenance requires an initialized IAM instance"))?;
        crate::app::vector_usecase::maintenance::resolve_identity(context, &config.execution_account)
            .await
            .map_err(S3Error::from)?;
    }
    Ok(())
}

fn prepare_server_config_with_mode_for_context<'a>(
    context: Option<&'a AppContext>,
    config: &'a ServerConfig,
    sub_system: Option<&'a str>,
    storage_class_mode: StorageClassValidationMode<'a>,
) -> BoxFuture<'a, S3Result<PreparedRuntimeConfig>> {
    async move {
        let mut prepared = PreparedRuntimeConfig::default();

        match sub_system {
            Some(STORAGE_CLASS_SUB_SYS) => {
                prepared.storage_class =
                    Some(prepare_storage_class_runtime_config_for_context(context, config, storage_class_mode).await?);
            }
            Some(sub_system) if NOTIFY_SUB_SYSTEMS.contains(&sub_system) => validate_notify_subsystem_config(config, sub_system)?,
            Some(sub_system) if AUDIT_SUB_SYSTEMS.contains(&sub_system) => validate_audit_subsystem_config(config, sub_system)?,
            Some(IDENTITY_OPENID_SUB_SYS) => validate_identity_openid_config(config)?,
            Some(SCANNER_SUB_SYS | HEAL_SUB_SYS) => rustfs_scanner::validate_scanner_runtime_config(config)
                .map_err(|err| invalid_request(format!("invalid scanner config: {err}")))?,
            Some(rustfs_config::S3VECTORS_MAINTENANCE_SUB_SYS) => {
                validate_vector_maintenance_config(context, config).await?;
            }
            Some(_) => {}
            None => {
                validate_vector_maintenance_config(context, config).await?;
                prepared.storage_class =
                    Some(prepare_storage_class_runtime_config_for_context(context, config, storage_class_mode).await?);
                for sub_system in NOTIFY_SUB_SYSTEMS {
                    validate_notify_subsystem_config(config, sub_system)?;
                }
                for sub_system in AUDIT_SUB_SYSTEMS {
                    validate_audit_subsystem_config(config, sub_system)?;
                }
                validate_identity_openid_config(config)?;
                rustfs_scanner::validate_scanner_runtime_config(config)
                    .map_err(|err| invalid_request(format!("invalid scanner config: {err}")))?;
            }
        }

        Ok(prepared)
    }
    .boxed()
}

pub(crate) fn prepare_server_config_for_context<'a>(
    context: Option<&'a AppContext>,
    config: &'a ServerConfig,
    sub_system: Option<&'a str>,
) -> BoxFuture<'a, S3Result<PreparedRuntimeConfig>> {
    prepare_server_config_with_mode_for_context(
        context,
        config,
        sub_system,
        StorageClassValidationMode::Mutation(StorageClassMutationCheck::default()),
    )
}

pub(crate) fn prepare_server_config_mutation_for_context<'a>(
    context: Option<&'a AppContext>,
    config: &'a ServerConfig,
    sub_system: Option<&'a str>,
    check: StorageClassMutationCheck<'a>,
) -> BoxFuture<'a, S3Result<PreparedRuntimeConfig>> {
    prepare_server_config_with_mode_for_context(context, config, sub_system, StorageClassValidationMode::Mutation(check))
}

pub fn validate_server_config_for_context<'a>(
    context: Option<&'a AppContext>,
    config: &'a ServerConfig,
    sub_system: Option<&'a str>,
) -> BoxFuture<'a, S3Result<()>> {
    async move {
        prepare_server_config_for_context(context, config, sub_system)
            .await
            .map(|_| ())
    }
    .boxed()
}

pub(crate) fn prepare_server_config_mutation<'a>(
    config: &'a ServerConfig,
    sub_system: Option<&'a str>,
    check: StorageClassMutationCheck<'a>,
) -> BoxFuture<'a, S3Result<PreparedRuntimeConfig>> {
    async move {
        let context = current_app_context();
        prepare_server_config_mutation_for_context(context.as_deref(), config, sub_system, check).await
    }
    .boxed()
}

pub fn validate_server_config<'a>(config: &'a ServerConfig, sub_system: Option<&'a str>) -> BoxFuture<'a, S3Result<()>> {
    async move {
        let context = current_app_context();
        validate_server_config_for_context(context.as_deref(), config, sub_system).await
    }
    .boxed()
}

fn audit_reload_error(error: AuditError) -> S3Error {
    internal_error(format!("failed to reload audit config: {error}"))
}

async fn apply_audit_dynamic_config(config: &ServerConfig) -> S3Result<()> {
    let Some(system) = audit_system() else {
        return Ok(());
    };

    match system.get_state().await {
        AuditSystemState::Running | AuditSystemState::Paused | AuditSystemState::Starting => {
            system.reload_config(config.clone()).await.map_err(audit_reload_error)
        }
        AuditSystemState::Stopped | AuditSystemState::Stopping => {
            if !is_audit_module_enabled() || !crate::server::audit::has_any_collected_audit_targets(config) {
                return Ok(());
            }
            match system.start(config.clone()).await {
                Ok(()) => Ok(()),
                Err(AuditError::AlreadyInitialized) => system.reload_config(config.clone()).await.map_err(audit_reload_error),
                Err(err) => Err(audit_reload_error(err)),
            }
        }
    }
}

fn record_applied_config(context: Option<&AppContext>, config: &ServerConfig, subsystem: &str) {
    let Some(instance) = context.and_then(|app| app.object_store().weak_instance_ctx().upgrade()) else {
        return;
    };
    // These workers reload the entire family together. In particular a
    // scanner control change applies the persisted heal controls too.
    match subsystem {
        SCANNER_SUB_SYS | HEAL_SUB_SYS => instance.record_applied_config(config, &[SCANNER_SUB_SYS, HEAL_SUB_SYS]),
        name if AUDIT_SUB_SYSTEMS.contains(&name) => instance.record_applied_config(config, AUDIT_SUB_SYSTEMS),
        name if NOTIFY_SUB_SYSTEMS.contains(&name) => instance.record_applied_config(config, NOTIFY_SUB_SYSTEMS),
        name => instance.record_applied_config(config, &[name]),
    }
}

pub fn apply_dynamic_config_for_subsystem_for_context<'a>(
    context: Option<&'a AppContext>,
    config: &'a ServerConfig,
    sub_system: &'a str,
) -> BoxFuture<'a, S3Result<bool>> {
    async move {
        if dynamic_config_reload_plan(sub_system).is_none() {
            return Ok(false);
        }

        match sub_system {
            STORAGE_CLASS_SUB_SYS => apply_storage_class_runtime_config_for_context(context, config).await?,
            sub_system if AUDIT_SUB_SYSTEMS.contains(&sub_system) => apply_audit_dynamic_config(config).await?,
            sub_system if NOTIFY_SUB_SYSTEMS.contains(&sub_system) => {
                // The notify lifecycle is intentionally process-wide. The explicit
                // store keeps the persisted snapshot bound to the request context;
                // the ECStore NotificationSys resolved below is the peer-broadcast
                // service, not the notify target runtime.
                let system = rustfs_notify::ensure_live_events();
                let store = resolve_runtime_config_store_for_context(context)?;
                system
                    .reload_persisted_config_from_store(store)
                    .await
                    .map_err(|err| internal_error(format!("failed to reload notification config: {err}")))?;
            }
            SCANNER_SUB_SYS => rustfs_scanner::apply_scanner_runtime_config(config)
                .map_err(|err| internal_error(format!("failed to reload scanner config: {err}")))?,
            HEAL_SUB_SYS => rustfs_scanner::apply_scanner_runtime_config(config)
                .map_err(|err| internal_error(format!("failed to reload heal scanner controls: {err}")))?,
            _ => return Ok(false),
        }

        record_applied_config(context, config, sub_system);
        Ok(true)
    }
    .boxed()
}

pub fn apply_dynamic_config_for_subsystem<'a>(config: &'a ServerConfig, sub_system: &'a str) -> BoxFuture<'a, S3Result<bool>> {
    async move {
        let context = current_app_context();
        apply_dynamic_config_for_subsystem_for_context(context.as_deref(), config, sub_system).await
    }
    .boxed()
}

pub fn reload_dynamic_config_runtime_state_for_context(
    context: Option<&AppContext>,
    sub_system: &str,
) -> BoxFuture<'static, S3Result<()>> {
    let context = context.cloned();
    let sub_system = sub_system.to_owned();
    with_runtime_config_reload_lock(async move {
        reload_dynamic_config_runtime_state_under_reload_lock_for_context(context.as_ref(), &sub_system).await
    })
}

async fn reload_dynamic_config_runtime_state_under_reload_lock_for_context(
    context: Option<&AppContext>,
    sub_system: &str,
) -> S3Result<()> {
    if sub_system == MODULE_SWITCHES_SIGNAL_SUBSYSTEM {
        let store = resolve_runtime_config_store_for_context(context)?;
        let notify_result = reconcile_event_notifier_from_store(store).await;
        let audit_result = apply_audit_module_switch_for_context(context).await;
        return match (notify_result, audit_result) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(_), Ok(())) => Err(internal_error("failed to reconcile notification module switch")),
            (Ok(()), Err(_)) => Err(internal_error("failed to reconcile audit module switch")),
            (Err(_), Err(_)) => Err(internal_error("failed to reconcile notification and audit module switches")),
        };
    }

    if !is_dynamic_config_subsystem(sub_system) {
        return Err(internal_error(format!("unsupported dynamic config subsystem: {sub_system}")));
    }

    let store = resolve_runtime_config_store_for_context(context)?;
    let read_store = store.clone();
    let publication_context = context.cloned();
    let publication_sub_system = sub_system.to_owned();
    let notify_config = with_admin_server_config_read_lock(store, move || async move {
        let config = read_existing_admin_server_config_no_lock(read_store).await.map_err(|err| {
            warn!("peer reload_dynamic_config: failed to load server config for {publication_sub_system}: {err}");
            internal_error(format!("failed to load server config: {err}"))
        })?;
        let prepared = prepare_server_config_with_mode_for_context(
            publication_context.as_ref(),
            &config,
            Some(&publication_sub_system),
            StorageClassValidationMode::RuntimeReload,
        )
        .await
        .map_err(|err| {
            if publication_sub_system == STORAGE_CLASS_SUB_SYS {
                internal_error(format!("failed to apply storage class config: {err}"))
            } else {
                err
            }
        })?;

        if publication_sub_system == STORAGE_CLASS_SUB_SYS {
            prepared.publish_storage_class_for_context(publication_context.as_ref())?;
            record_applied_config(publication_context.as_ref(), &config, STORAGE_CLASS_SUB_SYS);
            return Ok::<Option<ServerConfig>, S3Error>(None);
        }
        if NOTIFY_SUB_SYSTEMS.contains(&publication_sub_system.as_str()) {
            return Ok(Some(config));
        }
        if matches!(publication_sub_system.as_str(), SCANNER_SUB_SYS | HEAL_SUB_SYS) {
            publish_server_config_for_context(publication_context.as_ref(), config.clone());
        }
        apply_dynamic_config_for_subsystem_for_context(publication_context.as_ref(), &config, &publication_sub_system)
            .await
            .inspect_err(|_| {
                warn!(
                    config_subsystem = publication_sub_system,
                    reason = "apply_failed",
                    "Peer dynamic config apply failed"
                );
            })?;
        Ok(None)
    })
    .await
    .map_err(|err| {
        warn!("peer reload_dynamic_config: failed to acquire server config publication fence for {sub_system}: {err}");
        internal_error(format!("failed to lock server config: {err}"))
    })??;

    let Some(config) = notify_config else {
        return Ok(());
    };
    apply_dynamic_config_for_subsystem_for_context(context, &config, sub_system)
        .await
        .inspect_err(|_| {
            warn!(config_subsystem = sub_system, reason = "apply_failed", "Peer dynamic config apply failed");
        })?;
    Ok(())
}

pub fn reload_dynamic_config_runtime_state(sub_system: &str) -> BoxFuture<'static, S3Result<()>> {
    let sub_system = sub_system.to_owned();
    async move {
        let context = current_app_context();
        reload_dynamic_config_runtime_state_for_context(context.as_deref(), &sub_system).await
    }
    .boxed()
}

async fn reload_runtime_config_snapshot_with<PublishFuture, ApplyWorkers, ApplyWorkersFuture>(
    publish_snapshot: PublishFuture,
    apply_workers: ApplyWorkers,
) -> S3Result<()>
where
    PublishFuture: Future<Output = S3Result<ServerConfig>>,
    ApplyWorkers: FnOnce(ServerConfig) -> ApplyWorkersFuture,
    ApplyWorkersFuture: Future<Output = S3Result<()>>,
{
    let config = publish_snapshot.await?;

    // Worker reloads mutate live state and have no rollback contract, so the
    // validated snapshots stay published. The RPC still reports convergence
    // failure explicitly so the originating Admin request cannot claim success.
    if let Err(err) = apply_workers(config).await {
        warn!(
            event = EVENT_CONFIG_WORKER_RELOAD_FAILED,
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_CONFIG,
            state = CONFIG_WORKER_RELOAD_FAILURE_STATE,
            reason = "apply_failed",
            "Runtime config snapshot was published but a worker reload failed"
        );
        return Err(err);
    }
    Ok(())
}

async fn publish_latest_runtime_config_snapshot_under_reload_lock_for_context<ApplyWorkers, ApplyWorkersFuture>(
    context: Option<&AppContext>,
    sub_system: Option<&str>,
    apply_workers: ApplyWorkers,
) -> S3Result<()>
where
    ApplyWorkers: FnOnce(ServerConfig) -> ApplyWorkersFuture + Send + 'static,
    ApplyWorkersFuture: Future<Output = S3Result<()>> + Send + 'static,
{
    let store = resolve_runtime_config_store_for_context(context)?;
    let read_store = store.clone();
    let publication_context = context.cloned();
    let publication_sub_system = sub_system.map(str::to_owned);

    with_admin_server_config_read_lock(store, move || async move {
        let config = read_existing_admin_server_config_no_lock(read_store).await.map_err(|err| {
            warn!("runtime config publication failed to load server config: {err}");
            internal_error(format!("failed to load server config: {err}"))
        })?;
        let prepared = prepare_server_config_with_mode_for_context(
            publication_context.as_ref(),
            &config,
            publication_sub_system.as_deref(),
            StorageClassValidationMode::RuntimeReload,
        )
        .await
        .map_err(|err| match publication_sub_system.as_deref() {
            None => {
                warn!("peer reload_runtime_config_snapshot: failed to prepare server config");
                internal_error("failed to prepare server config")
            }
            Some(STORAGE_CLASS_SUB_SYS) => internal_error(format!("failed to apply storage class config: {err}")),
            Some(_) => err,
        })?;
        reload_runtime_config_snapshot_with(
            async move {
                if publication_sub_system
                    .as_deref()
                    .is_none_or(|sub_system| sub_system == STORAGE_CLASS_SUB_SYS)
                {
                    prepared.publish_storage_class_for_context(publication_context.as_ref())?;
                    record_applied_config(publication_context.as_ref(), &config, STORAGE_CLASS_SUB_SYS);
                }
                publish_server_config_for_context(publication_context.as_ref(), config.clone());
                Ok(config)
            },
            apply_workers,
        )
        .await
    })
    .await
    .map_err(|err| {
        warn!("runtime config publication failed to acquire server config publication fence: {err}");
        internal_error(format!("failed to lock server config: {err}"))
    })?
}

pub(crate) fn publish_latest_runtime_config_snapshot_for_context(
    context: Option<&AppContext>,
    sub_system: &str,
) -> BoxFuture<'static, S3Result<()>> {
    let context = context.cloned();
    let sub_system = sub_system.to_owned();
    async move {
        with_runtime_config_reload_lock(async move {
            publish_latest_runtime_config_snapshot_under_reload_lock_for_context(context.as_ref(), Some(&sub_system), |_| async {
                Ok(())
            })
            .await
        })
        .await
    }
    .boxed()
}

pub fn reload_runtime_config_snapshot_for_context(context: Option<&AppContext>) -> BoxFuture<'static, S3Result<()>> {
    let context = context.cloned();
    with_runtime_config_reload_lock(async move {
        reload_runtime_config_snapshot_under_reload_lock_for_context(context.as_ref()).await
    })
}

async fn reload_runtime_config_snapshot_under_reload_lock_for_context(context: Option<&AppContext>) -> S3Result<()> {
    let worker_context = context.cloned();
    publish_latest_runtime_config_snapshot_under_reload_lock_for_context(context, None, move |config| async move {
        let mut failures = Vec::new();
        for sub_system in FULL_CONFIG_WORKER_SUBSYSTEMS {
            if apply_dynamic_config_for_subsystem_for_context(worker_context.as_ref(), &config, sub_system)
                .await
                .is_err()
            {
                failures.push(sub_system);
                warn!(
                    event = EVENT_CONFIG_WORKER_RELOAD_FAILED,
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_CONFIG,
                    config_subsystem = sub_system,
                    state = CONFIG_WORKER_RELOAD_FAILURE_STATE,
                    reason = "apply_failed",
                    "Peer runtime config snapshot was published but a subsystem worker reload failed"
                );
            }
        }
        if failures.is_empty() {
            Ok(())
        } else {
            Err(internal_error(format!("runtime worker reload failed: {}", failures.join("; "))))
        }
    })
    .await
}

pub fn reload_runtime_config_snapshot() -> BoxFuture<'static, S3Result<()>> {
    async move {
        let context = current_app_context();
        reload_runtime_config_snapshot_for_context(context.as_deref()).await
    }
    .boxed()
}

pub fn preflight_dynamic_config_reload_for_context<'a>(
    context: Option<&'a AppContext>,
    sub_system: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    async move {
        if sub_system != MODULE_SWITCHES_SIGNAL_SUBSYSTEM && !is_dynamic_config_subsystem(sub_system) {
            return Err(internal_error(format!("unsupported dynamic config subsystem: {sub_system}")));
        }

        let Some(notification_sys) = current_notification_system_for_context(context) else {
            return Ok(());
        };

        let mut failed = 0usize;
        for failure in notification_sys.preflight_dynamic_config(sub_system).await {
            if failure.err.is_some() {
                failed += 1;
                let host = if failure.host.is_empty() { "<unknown>" } else { &failure.host };
                warn!(
                    peer = host,
                    config_subsystem = sub_system,
                    reason = "unsupported",
                    "Peer does not support dynamic config convergence"
                );
            }
        }

        if failed == 0 {
            Ok(())
        } else {
            Err(internal_error(format!(
                "{failed} peer(s) do not support dynamic config convergence for {sub_system}"
            )))
        }
    }
    .boxed()
}

pub fn preflight_dynamic_config_reload<'a>(sub_system: &'a str) -> BoxFuture<'a, S3Result<()>> {
    async move {
        let context = current_app_context();
        preflight_dynamic_config_reload_for_context(context.as_deref(), sub_system).await
    }
    .boxed()
}

pub fn signal_dynamic_config_reload_checked_for_context<'a>(
    context: Option<&'a AppContext>,
    sub_system: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    async move {
        if sub_system != MODULE_SWITCHES_SIGNAL_SUBSYSTEM && !is_dynamic_config_subsystem(sub_system) {
            return Err(internal_error(format!("unsupported dynamic config subsystem: {sub_system}")));
        }

        let Some(notification_sys) = current_notification_system_for_context(context) else {
            return Ok(());
        };

        let mut failed = 0usize;
        for failure in notification_sys.reload_dynamic_config(sub_system).await {
            if failure.err.is_some() {
                failed += 1;
                let host = if failure.host.is_empty() { "<unknown>" } else { &failure.host };
                warn!(
                    peer = host,
                    config_subsystem = sub_system,
                    reason = "reload_failed",
                    "Peer dynamic config convergence failed"
                );
            }
        }

        if failed == 0 {
            Ok(())
        } else {
            Err(internal_error(format!("{failed} peer(s) failed dynamic config reload for {sub_system}")))
        }
    }
    .boxed()
}

pub fn signal_dynamic_config_reload_for_context<'a>(context: Option<&'a AppContext>, sub_system: &'a str) -> BoxFuture<'a, ()> {
    async move {
        if let Err(err) = signal_dynamic_config_reload_checked_for_context(context, sub_system).await {
            tracing::warn!("peer dynamic config reload for {} failed: {}", sub_system, err);
        }
    }
    .boxed()
}

pub fn signal_dynamic_config_reload<'a>(sub_system: &'a str) -> BoxFuture<'a, ()> {
    async move {
        let context = current_app_context();
        signal_dynamic_config_reload_for_context(context.as_deref(), sub_system).await;
    }
    .boxed()
}

pub fn signal_dynamic_config_reload_checked<'a>(sub_system: &'a str) -> BoxFuture<'a, S3Result<()>> {
    async move {
        let context = current_app_context();
        signal_dynamic_config_reload_checked_for_context(context.as_deref(), sub_system).await
    }
    .boxed()
}

pub fn signal_config_snapshot_reload_checked_for_context<'a>(context: Option<&'a AppContext>) -> BoxFuture<'a, S3Result<()>> {
    async move {
        let Some(notification_sys) = current_notification_system_for_context(context) else {
            return Ok(());
        };

        let mut failed = 0usize;
        for failure in notification_sys.refresh_config_snapshot().await {
            if failure.err.is_some() {
                failed += 1;
                let host = if failure.host.is_empty() { "<unknown>" } else { &failure.host };
                warn!(peer = host, reason = "reload_failed", "Peer config snapshot refresh failed");
            }
        }

        if failed == 0 {
            Ok(())
        } else {
            Err(internal_error(format!("{failed} peer(s) failed config snapshot reload")))
        }
    }
    .boxed()
}

pub fn signal_config_snapshot_reload_for_context<'a>(context: Option<&'a AppContext>) -> BoxFuture<'a, ()> {
    async move {
        if let Err(err) = signal_config_snapshot_reload_checked_for_context(context).await {
            tracing::warn!("peer config snapshot refresh failed: {err}");
        }
    }
    .boxed()
}

pub fn signal_config_snapshot_reload() -> BoxFuture<'static, ()> {
    async move {
        let context = current_app_context();
        signal_config_snapshot_reload_for_context(context.as_deref()).await;
    }
    .boxed()
}

pub fn signal_config_snapshot_reload_checked() -> BoxFuture<'static, S3Result<()>> {
    async move {
        let context = current_app_context();
        signal_config_snapshot_reload_checked_for_context(context.as_deref()).await
    }
    .boxed()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn vector_maintenance_config_preflight_is_restart_required_and_instance_bound() {
        use rustfs_config::server_config::KV;
        use rustfs_config::{S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, S3VECTORS_MAINTENANCE_SUB_SYS};
        let mut config = ServerConfig::new();
        let values = KVS(vec![
            KV {
                key: ENABLE_KEY.into(),
                value: "off".into(),
                hidden_if_empty: false,
            },
            KV {
                key: S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT.into(),
                value: "maintenance-user".into(),
                hidden_if_empty: false,
            },
        ]);
        config
            .0
            .insert(S3VECTORS_MAINTENANCE_SUB_SYS.into(), HashMap::from([(DEFAULT_DELIMITER.into(), values)]));
        validate_vector_maintenance_config(None, &config)
            .await
            .expect("disabled maintenance has no IAM dependency");
        assert!(!is_dynamic_config_subsystem(S3VECTORS_MAINTENANCE_SUB_SYS));
        assert!(dynamic_config_reload_plan(S3VECTORS_MAINTENANCE_SUB_SYS).is_none());
        config
            .0
            .get_mut(S3VECTORS_MAINTENANCE_SUB_SYS)
            .expect("subsystem")
            .get_mut(DEFAULT_DELIMITER)
            .expect("target")
            .insert(ENABLE_KEY.into(), "on".into());
        assert!(
            validate_vector_maintenance_config(None, &config).await.is_err(),
            "enabled maintenance requires its actual IAM instance"
        );
        config
            .0
            .get_mut(S3VECTORS_MAINTENANCE_SUB_SYS)
            .expect("subsystem")
            .get_mut(DEFAULT_DELIMITER)
            .expect("target")
            .insert(ENABLE_KEY.into(), "true".into());
        assert!(
            validate_vector_maintenance_config(None, &config).await.is_err(),
            "only explicit on/off values are accepted"
        );
    }

    use crate::admin::runtime_sources::{
        IamInterface, KmsInterface, NotificationSystemInterface, ServerConfigInterface, StorageClassInterface,
    };
    use crate::admin::storage_api::bucket::metadata::{BUCKET_LIFECYCLE_CONFIG, BUCKET_REPLICATION_CONFIG};
    use crate::admin::storage_api::config::{
        read_admin_config_without_migrate, read_admin_config_without_migrate_no_lock, save_admin_server_config,
        save_admin_server_config_no_lock, with_admin_server_config_write_lock,
    };
    use crate::admin::storage_api::error::StorageError;
    use crate::admin::storage_api::runtime_sources::NotificationSys;
    use crate::server::{
        ModuleSwitchSource, PersistedModuleSwitches, current_module_switch_snapshot, is_event_notifier_reconciled,
        refresh_persisted_module_switches_from, save_persisted_module_switches_to,
    };
    use crate::storage_api::cluster::{Endpoint, EndpointServerPools, Endpoints, PoolEndpoints};
    use crate::storage_api::startup::storage::{init_local_disks_with_instance_ctx, new_instance_ctx};
    use rustfs_config::audit::{AUDIT_MQTT_SUB_SYS, AUDIT_SUB_SYSTEMS, AUDIT_WEBHOOK_SUB_SYS};
    use rustfs_config::notify::{ENV_NOTIFY_WEBHOOK_ENABLE, ENV_NOTIFY_WEBHOOK_ENDPOINT, NOTIFY_WEBHOOK_SUB_SYS};
    use rustfs_config::oidc::{OIDC_CLIENT_ID, OIDC_CONFIG_URL, OIDC_SCOPES};
    use rustfs_config::{ENV_SCANNER_CYCLE, HEAL_SUB_SYS, SCANNER_CYCLE, SCANNER_SUB_SYS};
    use rustfs_config::{MQTT_BROKER, MQTT_QOS, MQTT_QUEUE_DIR, MQTT_TOPIC, WEBHOOK_ENDPOINT, WEBHOOK_QUEUE_DIR};
    use rustfs_iam::{store::object::ObjectStore, sys::IamSys};
    use rustfs_kms::KmsServiceManager;
    use rustfs_utils::egress::ENV_OUTBOUND_ALLOW_ORIGINS;
    use std::collections::HashMap;
    use std::future::{Future, poll_fn};
    use std::path::Path;
    use std::sync::{
        Arc, Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use std::task::Poll;
    use tempfile::TempDir;
    use tokio_util::sync::CancellationToken;

    const LIFECYCLE_RELOAD_LABEL: &str = "lifecycle";
    const REAL_STORE_TEST_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(30);
    const REPLICATION_RELOAD_LABEL: &str = "replication";

    struct TestNotificationSystemInterface(Arc<NotificationSys>);

    impl NotificationSystemInterface for TestNotificationSystemInterface {
        fn handle(&self) -> Option<Arc<NotificationSys>> {
            Some(self.0.clone())
        }
    }

    #[tokio::test]
    async fn runtime_reload_waiter_cancellation_does_not_leave_queued_work() {
        let _blocker = RUNTIME_CONFIG_RELOAD_MUTEX.lock().await;
        let (operation_started_tx, mut operation_started_rx) = tokio::sync::oneshot::channel();
        let mut reload = Box::pin(with_runtime_config_reload_lock(async move {
            let _ = operation_started_tx.send(());
            Ok(())
        }));

        poll_fn(|cx| match reload.as_mut().poll(cx) {
            Poll::Pending => Poll::Ready(()),
            Poll::Ready(_) => panic!("reload must wait while the mutex is held"),
        })
        .await;
        drop(reload);

        assert!(
            matches!(operation_started_rx.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Closed)),
            "cancelling a queued reload must drop its work instead of detaching it"
        );
    }

    #[tokio::test]
    async fn runtime_reload_lock_survives_waiter_cancellation() {
        let (started_tx, started_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = tokio::sync::oneshot::channel();
        let (completed_tx, completed_rx) = tokio::sync::oneshot::channel();

        let waiter = tokio::spawn(async move {
            with_runtime_config_reload_lock(async move {
                started_tx.send(()).expect("signal runtime reload start");
                release_rx.await.expect("release supervised runtime reload");
                completed_tx.send(()).expect("signal runtime reload completion");
                Ok(())
            })
            .await
        });

        started_rx.await.expect("supervised runtime reload started");
        waiter.abort();
        assert!(waiter.await.expect_err("reload waiter should be cancelled").is_cancelled());

        let (contender_polled_tx, contender_polled_rx) = tokio::sync::oneshot::channel();
        let (contender_entered_tx, mut contender_entered_rx) = tokio::sync::oneshot::channel();
        let contender = tokio::spawn(async move {
            let mut lock = Box::pin(RUNTIME_CONFIG_RELOAD_MUTEX.lock());
            let mut contender_polled_tx = Some(contender_polled_tx);
            let _guard = poll_fn(|cx| {
                if let Some(tx) = contender_polled_tx.take() {
                    let _ = tx.send(());
                }
                lock.as_mut().poll(cx)
            })
            .await;
            let _ = contender_entered_tx.send(());
        });

        contender_polled_rx.await.expect("contending reload should be polled");
        assert!(
            matches!(contender_entered_rx.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)),
            "a cancelled waiter must not release the reload mutex while its detached reload is still running"
        );

        release_tx.send(()).expect("release detached runtime reload");
        completed_rx.await.expect("detached runtime reload should complete");
        contender_entered_rx
            .await
            .expect("contending reload should enter after completion");
        contender.await.expect("contending reload task should not panic");
    }

    #[tokio::test]
    async fn checked_scanner_reload_reports_unreachable_peer() {
        let temp_dir = TempDir::new().expect("scanner reload temp dir");
        let store = build_isolated_two_pool_store(temp_dir.path()).await;
        let mut notification_system = NotificationSys::new(EndpointServerPools::default()).await;
        notification_system.peer_clients.push(None);
        let context = AppContext::new(
            store,
            Arc::new(TestIamInterface),
            Arc::new(TestKmsInterface {
                manager: Arc::new(KmsServiceManager::new()),
            }),
        )
        .with_test_notification_system_interface(Arc::new(TestNotificationSystemInterface(Arc::new(notification_system))));

        let err = signal_dynamic_config_reload_checked_for_context(Some(&context), SCANNER_SUB_SYS)
            .await
            .expect_err("scanner config must not report success when a peer did not reload it");
        assert_eq!(err.code(), &S3ErrorCode::InternalError);
        assert_eq!(err.message(), Some("1 peer(s) failed dynamic config reload for scanner"));
    }

    fn without_storage_class_env<R>(f: impl FnOnce() -> R) -> R {
        temp_env::with_vars_unset(
            [
                storageclass::STANDARD_ENV,
                storageclass::RRS_ENV,
                storageclass::OPTIMIZE_ENV,
                storageclass::INLINE_BLOCK_ENV,
            ],
            f,
        )
    }

    struct TestIamInterface;

    impl IamInterface for TestIamInterface {
        fn handle(&self) -> Arc<IamSys<ObjectStore>> {
            unreachable!("runtime config reload tests do not use IAM")
        }

        fn is_ready(&self) -> bool {
            false
        }
    }

    struct TestKmsInterface {
        manager: Arc<KmsServiceManager>,
    }

    impl KmsInterface for TestKmsInterface {
        fn handle(&self) -> Arc<KmsServiceManager> {
            self.manager.clone()
        }
    }

    struct TestServerConfigInterface {
        snapshot: Arc<Mutex<Option<ServerConfig>>>,
        set_calls: Arc<AtomicUsize>,
    }

    impl ServerConfigInterface for TestServerConfigInterface {
        fn get(&self) -> Option<ServerConfig> {
            self.snapshot.lock().expect("server config snapshot lock").clone()
        }

        fn set(&self, config: ServerConfig) {
            self.set_calls.fetch_add(1, Ordering::SeqCst);
            *self.snapshot.lock().expect("server config snapshot lock") = Some(config);
        }
    }

    struct TestStorageClassInterface {
        snapshot: Arc<Mutex<Arc<storageclass::Config>>>,
        set_calls: Arc<AtomicUsize>,
    }

    impl StorageClassInterface for TestStorageClassInterface {
        fn set(&self, config: storageclass::Config) {
            self.set_calls.fetch_add(1, Ordering::SeqCst);
            *self.snapshot.lock().expect("storage class snapshot lock") = Arc::new(config);
        }
    }

    struct RuntimeConfigReloadFixture {
        _temp_dir: TempDir,
        context: AppContext,
        baseline_server: ServerConfig,
        baseline_storage_class: Arc<storageclass::Config>,
        server_snapshot: Arc<Mutex<Option<ServerConfig>>>,
        storage_class_snapshot: Arc<Mutex<Arc<storageclass::Config>>>,
        server_set_calls: Arc<AtomicUsize>,
        storage_class_set_calls: Arc<AtomicUsize>,
    }

    impl RuntimeConfigReloadFixture {
        fn assert_snapshots_unchanged(&self) {
            assert_eq!(self.server_set_calls.load(Ordering::SeqCst), 0);
            assert_eq!(self.storage_class_set_calls.load(Ordering::SeqCst), 0);
            assert_eq!(
                *self.server_snapshot.lock().expect("server config result lock"),
                Some(self.baseline_server.clone())
            );
            let storage_class_snapshot = self.storage_class_snapshot.lock().expect("storage class result lock");
            assert!(Arc::ptr_eq(&*storage_class_snapshot, &self.baseline_storage_class));
            for storage_class in [storageclass::STANDARD, storageclass::RRS] {
                assert_eq!(
                    storage_class_snapshot.parities_for_sc(storage_class),
                    self.baseline_storage_class.parities_for_sc(storage_class),
                    "{storage_class} snapshot changed"
                );
            }
        }
    }

    fn storage_class_server_config(standard: &str) -> ServerConfig {
        let mut config = ServerConfig::new();
        let mut kvs = KVS::new();
        kvs.insert(storageclass::CLASS_STANDARD.to_string(), standard.to_string());
        config
            .0
            .insert(STORAGE_CLASS_SUB_SYS.to_string(), HashMap::from([(DEFAULT_DELIMITER.to_string(), kvs)]));
        config
    }

    fn scanner_server_config(cycle: &str) -> ServerConfig {
        let mut config = ServerConfig::new();
        let mut kvs = KVS::new();
        kvs.insert(SCANNER_CYCLE.to_string(), cycle.to_string());
        config
            .0
            .insert(SCANNER_SUB_SYS.to_string(), HashMap::from([(DEFAULT_DELIMITER.to_string(), kvs)]));
        config
    }

    fn audit_webhook_server_config(target: &str, queue_dir: &Path) -> ServerConfig {
        let mut config = ServerConfig::new();
        let mut kvs = KVS::new();
        kvs.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        kvs.insert(WEBHOOK_ENDPOINT.to_string(), "https://audit.invalid/hook".to_string());
        kvs.insert(WEBHOOK_QUEUE_DIR.to_string(), queue_dir.to_string_lossy().into_owned());
        config
            .0
            .insert(AUDIT_WEBHOOK_SUB_SYS.to_string(), HashMap::from([(target.to_string(), kvs)]));
        config
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn stopped_audit_config_reload_obeys_module_switch_and_starts_when_enabled() {
        let temp_dir = TempDir::new().expect("audit config temp dir");
        let previous_module_enabled = is_audit_module_enabled();
        let system = rustfs_audit::init_audit_system();
        system.close().await.expect("reset audit runtime to stopped");
        let config = audit_webhook_server_config("primary", temp_dir.path());

        crate::module_switches::set_audit_module_enabled(false);
        let applied = apply_dynamic_config_for_subsystem_for_context(None, &config, AUDIT_WEBHOOK_SUB_SYS)
            .await
            .expect("stopped audit config reload should succeed while the audit module is disabled");
        assert!(applied);
        assert_eq!(system.get_state().await, AuditSystemState::Stopped);
        assert!(system.list_targets().await.is_empty());

        crate::module_switches::set_audit_module_enabled(true);
        let applied = apply_dynamic_config_for_subsystem_for_context(None, &config, AUDIT_WEBHOOK_SUB_SYS)
            .await
            .expect("stopped audit config reload should start the runtime once the audit module is enabled");
        assert!(applied);
        assert_eq!(system.get_state().await, AuditSystemState::Running);
        assert_eq!(system.list_targets().await, vec!["primary:webhook".to_string()]);

        system.close().await.expect("close audit runtime");
        crate::module_switches::set_audit_module_enabled(previous_module_enabled);
    }

    #[tokio::test]
    #[serial_test::serial]
    #[serial_test::serial(storage_class_env)]
    async fn stopped_audit_runtime_converges_across_dynamic_and_snapshot_reloads() {
        temp_env::async_with_vars(
            [
                (storageclass::STANDARD_ENV, None::<&str>),
                (storageclass::RRS_ENV, None::<&str>),
                (storageclass::OPTIMIZE_ENV, None::<&str>),
                (storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                let fixture = runtime_config_reload_fixture().await;
                let temp_dir = TempDir::new().expect("audit snapshot queue temp dir");
                let previous_module_enabled = is_audit_module_enabled();
                crate::module_switches::set_audit_module_enabled(true);
                let system = rustfs_audit::init_audit_system();
                system.close().await.expect("reset audit runtime to stopped");

                let audit_config = audit_webhook_server_config("snapshot", temp_dir.path());
                save_admin_server_config(fixture.context.object_store(), &audit_config)
                    .await
                    .expect("persist audit target config");
                reload_dynamic_config_runtime_state_for_context(Some(&fixture.context), AUDIT_WEBHOOK_SUB_SYS)
                    .await
                    .expect("targeted audit reload must start a stopped runtime");
                assert_eq!(system.get_state().await, AuditSystemState::Running);
                assert_eq!(system.list_targets().await, vec!["snapshot:webhook".to_string()]);

                system.close().await.expect("stop audit runtime before snapshot checks");
                assert_eq!(system.get_state().await, AuditSystemState::Stopped);

                save_admin_server_config(fixture.context.object_store(), &ServerConfig::new())
                    .await
                    .expect("persist empty audit config");
                reload_runtime_config_snapshot_for_context(Some(&fixture.context))
                    .await
                    .expect("full snapshot reload must stop the audit runtime when targets are removed");
                assert_eq!(system.get_state().await, AuditSystemState::Stopped);
                assert!(system.list_targets().await.is_empty());

                reload_runtime_config_snapshot_for_context(Some(&fixture.context))
                    .await
                    .expect("full snapshot reload must keep succeeding while the audit runtime is stopped");
                assert_eq!(system.get_state().await, AuditSystemState::Stopped);

                save_admin_server_config(fixture.context.object_store(), &audit_config)
                    .await
                    .expect("persist audit target config while stopped");
                reload_runtime_config_snapshot_for_context(Some(&fixture.context))
                    .await
                    .expect("full snapshot reload must restart a stopped audit runtime with targets");
                assert_eq!(system.get_state().await, AuditSystemState::Running);
                assert_eq!(system.list_targets().await, vec!["snapshot:webhook".to_string()]);

                crate::module_switches::set_audit_module_enabled(false);
                system.close().await.expect("stop audit runtime before disabled module check");
                save_admin_server_config(fixture.context.object_store(), &audit_config)
                    .await
                    .expect("persist audit target config for disabled module check");
                reload_runtime_config_snapshot_for_context(Some(&fixture.context))
                    .await
                    .expect("full snapshot reload must succeed while audit runtime is stopped and module disabled");
                assert_eq!(system.get_state().await, AuditSystemState::Stopped);
                assert!(system.list_targets().await.is_empty());

                system.close().await.expect("close audit runtime after test");
                crate::module_switches::set_audit_module_enabled(previous_module_enabled);
                rustfs_scanner::apply_scanner_runtime_config(&ServerConfig::new()).expect("restore scanner runtime defaults");
            },
        )
        .await;
    }

    async fn build_isolated_two_pool_store(temp_dir: &Path) -> Arc<ECStore> {
        build_isolated_multi_pool_store_with_widths(temp_dir, &[4, 4]).await
    }

    async fn build_isolated_multi_pool_store_with_widths(temp_dir: &Path, widths: &[usize]) -> Arc<ECStore> {
        let mut pools = Vec::new();
        for (pool_index, &drives_per_set) in widths.iter().enumerate() {
            let mut endpoints = Vec::new();
            for disk_index in 0..drives_per_set {
                let disk_path = temp_dir.join(format!("pool{pool_index}/disk{disk_index}"));
                tokio::fs::create_dir_all(&disk_path)
                    .await
                    .expect("create test disk directory");
                let mut endpoint = Endpoint::try_from(disk_path.to_str().expect("utf-8 test disk path")).expect("local endpoint");
                endpoint.set_pool_index(pool_index);
                endpoint.set_set_index(0);
                endpoint.set_disk_index(disk_index);
                endpoints.push(endpoint);
            }
            pools.push(PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set,
                endpoints: Endpoints::from(endpoints),
                cmd_line: format!("runtime-config-pool-{pool_index}"),
                platform: "test".to_string(),
            });
        }

        let endpoint_pools = EndpointServerPools::from(pools);
        let instance_ctx = new_instance_ctx();
        init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone())
            .await
            .expect("register isolated test disks");
        ECStore::new_with_instance_ctx(
            "127.0.0.1:0".parse().expect("test address"),
            endpoint_pools,
            CancellationToken::new(),
            instance_ctx,
        )
        .await
        .expect("build isolated two-pool store")
    }

    async fn runtime_config_reload_fixture() -> RuntimeConfigReloadFixture {
        let temp_dir = TempDir::new().expect("runtime config reload temp dir");
        let store = build_isolated_two_pool_store(temp_dir.path()).await;
        assert_eq!(StorageAdminApi::set_drive_counts(store.as_ref()), vec![4, 4]);

        let rejected_server = storage_class_server_config("EC:3");
        save_admin_server_config(store.clone(), &rejected_server)
            .await
            .expect("persist rejected storage class config");

        let baseline_server = storage_class_server_config("EC:2");
        let baseline_kvs = baseline_server
            .get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER)
            .expect("baseline storage class KVS");
        let baseline_storage_class = Arc::new(prepare_storage_class_kvs(&baseline_kvs, &[4, 4]).expect("baseline storage class"));
        let server_snapshot = Arc::new(Mutex::new(Some(baseline_server.clone())));
        let storage_class_snapshot = Arc::new(Mutex::new(baseline_storage_class.clone()));
        let server_set_calls = Arc::new(AtomicUsize::new(0));
        let storage_class_set_calls = Arc::new(AtomicUsize::new(0));
        let context = AppContext::new(
            store,
            Arc::new(TestIamInterface),
            Arc::new(TestKmsInterface {
                manager: Arc::new(KmsServiceManager::new()),
            }),
        )
        .with_test_runtime_config_interfaces(
            Arc::new(TestServerConfigInterface {
                snapshot: server_snapshot.clone(),
                set_calls: server_set_calls.clone(),
            }),
            Arc::new(TestStorageClassInterface {
                snapshot: storage_class_snapshot.clone(),
                set_calls: storage_class_set_calls.clone(),
            }),
        );

        RuntimeConfigReloadFixture {
            _temp_dir: temp_dir,
            context,
            baseline_server,
            baseline_storage_class,
            server_snapshot,
            storage_class_snapshot,
            server_set_calls,
            storage_class_set_calls,
        }
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_real_store_config_rmw_preserves_notify_and_oidc_updates() {
        let temp_dir = TempDir::new().expect("server config RMW temp dir");
        let store = build_isolated_two_pool_store(temp_dir.path()).await;
        save_admin_server_config(store.clone(), &ServerConfig::new())
            .await
            .expect("persist baseline server config");

        let notify_entered = Arc::new(tokio::sync::Notify::new());
        let release_notify = Arc::new(tokio::sync::Notify::new());
        let (oidc_polled_tx, oidc_polled_rx) = tokio::sync::oneshot::channel();
        let (oidc_entered_tx, mut oidc_entered_rx) = tokio::sync::oneshot::channel();
        let transaction_order = Arc::new(Mutex::new(Vec::new()));

        let notify_task = {
            let store = store.clone();
            let notify_entered = notify_entered.clone();
            let release_notify = release_notify.clone();
            let transaction_order = transaction_order.clone();
            tokio::spawn(async move {
                let transaction_store = store.clone();
                with_admin_server_config_write_lock(store, move |write_guard| async move {
                    let mut config = read_admin_config_without_migrate_no_lock(transaction_store.clone(), &write_guard).await?;
                    transaction_order.lock().expect("transaction order lock").push("notify-read");
                    notify_entered.notify_one();
                    release_notify.notified().await;

                    let mut target = KVS::new();
                    target.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
                    target.insert(WEBHOOK_ENDPOINT.to_string(), "https://notify.example.test/hook".to_string());
                    config
                        .0
                        .entry(NOTIFY_WEBHOOK_SUB_SYS.to_string())
                        .or_default()
                        .insert("concurrent-notify".to_string(), target);
                    save_admin_server_config_no_lock(transaction_store, &config, &write_guard).await?;
                    transaction_order.lock().expect("transaction order lock").push("notify-save");
                    Ok::<(), StorageError>(())
                })
                .await
                .expect("notify transaction should acquire config locks")
                .expect("notify transaction should persist");
            })
        };

        tokio::time::timeout(REAL_STORE_TEST_TIMEOUT, notify_entered.notified())
            .await
            .expect("notify transaction should enter");

        let oidc_task = {
            let store = store.clone();
            let transaction_order = transaction_order.clone();
            tokio::spawn(async move {
                let transaction_store = store.clone();
                let transaction = with_admin_server_config_write_lock(store, move |write_guard| async move {
                    let _ = oidc_entered_tx.send(());
                    let mut config = read_admin_config_without_migrate_no_lock(transaction_store.clone(), &write_guard).await?;
                    transaction_order.lock().expect("transaction order lock").push("oidc-read");

                    let mut provider = KVS::new();
                    provider.insert(
                        OIDC_CONFIG_URL.to_string(),
                        "https://identity.example.test/.well-known/openid-configuration".to_string(),
                    );
                    provider.insert(OIDC_CLIENT_ID.to_string(), "console".to_string());
                    config
                        .0
                        .entry(IDENTITY_OPENID_SUB_SYS.to_string())
                        .or_default()
                        .insert("concurrent-oidc".to_string(), provider);
                    save_admin_server_config_no_lock(transaction_store, &config, &write_guard).await?;
                    transaction_order.lock().expect("transaction order lock").push("oidc-save");
                    Ok::<(), StorageError>(())
                });
                tokio::pin!(transaction);
                let mut oidc_polled_tx = Some(oidc_polled_tx);
                poll_fn(|cx| match transaction.as_mut().poll(cx) {
                    Poll::Pending => {
                        if let Some(tx) = oidc_polled_tx.take() {
                            let _ = tx.send(());
                        }
                        Poll::Ready(())
                    }
                    Poll::Ready(_) => panic!("OIDC transaction entered while notify held the config lock"),
                })
                .await;
                transaction
                    .await
                    .expect("OIDC transaction should acquire config locks")
                    .expect("OIDC transaction should persist");
            })
        };

        tokio::time::timeout(REAL_STORE_TEST_TIMEOUT, oidc_polled_rx)
            .await
            .expect("OIDC transaction should be polled")
            .expect("OIDC transaction poll signal should be delivered");
        assert!(
            matches!(oidc_entered_rx.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)),
            "OIDC RMW must not enter while the notify RMW owns the server-config transaction"
        );

        release_notify.notify_one();
        tokio::time::timeout(REAL_STORE_TEST_TIMEOUT, async {
            notify_task.await.expect("notify task should not panic");
            oidc_task.await.expect("OIDC task should not panic");
        })
        .await
        .expect("both server-config transactions should finish");

        let persisted = read_admin_config_without_migrate(store)
            .await
            .expect("read final server config");
        assert_eq!(
            persisted
                .get_value(NOTIFY_WEBHOOK_SUB_SYS, "concurrent-notify")
                .expect("notify update should survive")
                .get(WEBHOOK_ENDPOINT),
            "https://notify.example.test/hook"
        );
        assert_eq!(
            persisted
                .get_value(IDENTITY_OPENID_SUB_SYS, "concurrent-oidc")
                .expect("OIDC update should survive")
                .get(OIDC_CLIENT_ID),
            "console"
        );
        assert_eq!(
            *transaction_order.lock().expect("transaction order lock"),
            vec!["notify-read", "notify-save", "oidc-read", "oidc-save"]
        );
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn peer_dynamic_reload_rejects_invalid_parity_without_publishing() {
        temp_env::async_with_vars(
            [
                (storageclass::STANDARD_ENV, None::<&str>),
                (storageclass::RRS_ENV, None::<&str>),
                (storageclass::OPTIMIZE_ENV, None::<&str>),
                (storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                let fixture = runtime_config_reload_fixture().await;
                let err = reload_dynamic_config_runtime_state_for_context(Some(&fixture.context), STORAGE_CLASS_SUB_SYS)
                    .await
                    .expect_err("invalid parity must reject peer dynamic reload");

                assert!(
                    err.message()
                        .is_some_and(|message| message.contains("storage class validation failed for pool 0 (4 drives)")),
                    "unexpected dynamic reload error: {err:?}"
                );
                fixture.assert_snapshots_unchanged();
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn peer_dynamic_reload_publishes_valid_per_pool_storage_snapshot() {
        temp_env::async_with_vars(
            [
                (storageclass::STANDARD_ENV, None::<&str>),
                (storageclass::RRS_ENV, None::<&str>),
                (storageclass::OPTIMIZE_ENV, None::<&str>),
                (storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                let fixture = runtime_config_reload_fixture().await;
                let candidate = storage_class_server_config("");
                save_admin_server_config(fixture.context.object_store(), &candidate)
                    .await
                    .expect("persist valid automatic storage class config");

                reload_dynamic_config_runtime_state_for_context(Some(&fixture.context), STORAGE_CLASS_SUB_SYS)
                    .await
                    .expect("valid peer dynamic reload must publish its prepared storage snapshot");

                assert_eq!(fixture.server_set_calls.load(Ordering::SeqCst), 0);
                assert_eq!(fixture.storage_class_set_calls.load(Ordering::SeqCst), 1);
                assert_eq!(
                    *fixture.server_snapshot.lock().expect("server config result lock"),
                    Some(fixture.baseline_server.clone()),
                    "dynamic reload must not replace the server-config snapshot"
                );
                let storage_class = fixture.storage_class_snapshot.lock().expect("storage class result lock");
                assert_eq!(storage_class.parities_for_sc(storageclass::STANDARD), Some(vec![2, 2]));
                assert_eq!(storage_class.parities_for_sc(storageclass::RRS), Some(vec![1, 1]));
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn runtime_storage_class_reload_rejects_ec_parity_mutation_after_startup() {
        temp_env::async_with_vars(
            [
                (storageclass::STANDARD_ENV, None::<&str>),
                (storageclass::RRS_ENV, None::<&str>),
                (storageclass::OPTIMIZE_ENV, None::<&str>),
                (storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                let fixture = runtime_config_reload_fixture().await;

                // Attempting to mutate STANDARD EC:2 -> EC:1 after startup must be rejected.
                let mutated_std = storage_class_server_config("EC:1");
                let err = prepare_server_config_for_context(Some(&fixture.context), &mutated_std, Some(STORAGE_CLASS_SUB_SYS))
                    .await
                    .expect_err("mutating STANDARD EC parity after startup must fail closed");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                assert!(
                    err.message().is_some_and(|m| m.contains("immutable once RustFS has started")),
                    "unexpected error: {err:?}"
                );

                // Attempting to mutate RRS EC:1 -> EC:0 after startup must also be rejected.
                let mut mutated_rrs = storage_class_server_config("EC:2");
                mutated_rrs
                    .0
                    .get_mut(STORAGE_CLASS_SUB_SYS)
                    .expect("storage_class")
                    .get_mut(DEFAULT_DELIMITER)
                    .expect("default")
                    .insert(storageclass::CLASS_RRS.to_string(), "EC:0".to_string());
                let err = prepare_server_config_for_context(Some(&fixture.context), &mutated_rrs, Some(STORAGE_CLASS_SUB_SYS))
                    .await
                    .expect_err("mutating RRS EC parity after startup must fail closed");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                assert!(
                    err.message().is_some_and(|m| m.contains("immutable once RustFS has started")),
                    "unexpected error: {err:?}"
                );

                // Non-EC storage_class updates (e.g. optimize/inline_block) keeping locked EC:2/EC:1 remain allowed.
                let mut non_ec_update = storage_class_server_config("EC:2");
                let kvs = non_ec_update
                    .0
                    .get_mut(STORAGE_CLASS_SUB_SYS)
                    .expect("storage_class")
                    .get_mut(DEFAULT_DELIMITER)
                    .expect("default");
                kvs.insert(storageclass::OPTIMIZE.to_string(), "capacity".to_string());
                kvs.insert(storageclass::INLINE_BLOCK.to_string(), "64KiB".to_string());
                prepare_server_config_for_context(Some(&fixture.context), &non_ec_update, Some(STORAGE_CLASS_SUB_SYS))
                    .await
                    .expect("non-EC storage class settings keeping locked EC parity must remain accepted");

                fixture.assert_snapshots_unchanged();
            },
        )
        .await;
    }

    async fn runtime_config_reload_fixture_with_w8_env(
        standard_env: Option<&str>,
        rrs_env: Option<&str>,
        baseline_server: ServerConfig,
    ) -> RuntimeConfigReloadFixture {
        let temp_dir = TempDir::new().expect("w8 runtime config reload temp dir");
        let store = build_isolated_multi_pool_store_with_widths(temp_dir.path(), &[8, 8]).await;
        assert_eq!(StorageAdminApi::set_drive_counts(store.as_ref()), vec![8, 8]);

        // Persist the real cluster erasure policy lock matching the active env vars.
        let startup_kvs = baseline_server
            .get_value(STORAGE_CLASS_SUB_SYS, DEFAULT_DELIMITER)
            .unwrap_or_default();
        let startup_sc = prepare_storage_class_kvs(&startup_kvs, &[8, 8]).expect("resolve startup W=8 storage class");
        store
            .enforce_and_persist_erasure_policy_lock(&startup_sc)
            .await
            .expect("persist startup W=8 erasure policy lock");
        let _ = (standard_env, rrs_env);

        let server_snapshot = Arc::new(Mutex::new(Some(baseline_server.clone())));
        let baseline_storage_class = Arc::new(startup_sc);
        let storage_class_snapshot = Arc::new(Mutex::new(baseline_storage_class.clone()));
        let server_set_calls = Arc::new(AtomicUsize::new(0));
        let storage_class_set_calls = Arc::new(AtomicUsize::new(0));
        let context = AppContext::new(
            store,
            Arc::new(TestIamInterface),
            Arc::new(TestKmsInterface {
                manager: Arc::new(KmsServiceManager::new()),
            }),
        )
        .with_test_runtime_config_interfaces(
            Arc::new(TestServerConfigInterface {
                snapshot: server_snapshot.clone(),
                set_calls: server_set_calls.clone(),
            }),
            Arc::new(TestStorageClassInterface {
                snapshot: storage_class_snapshot.clone(),
                set_calls: storage_class_set_calls.clone(),
            }),
        );

        RuntimeConfigReloadFixture {
            _temp_dir: temp_dir,
            context,
            baseline_server,
            baseline_storage_class,
            server_snapshot,
            storage_class_snapshot,
            server_set_calls,
            storage_class_set_calls,
        }
    }

    fn default_storage_class_server_config() -> ServerConfig {
        let mut config = ServerConfig::new();
        let mut kvs = KVS::new();
        kvs.insert(storageclass::CLASS_STANDARD.to_string(), String::new());
        kvs.insert(storageclass::CLASS_RRS.to_string(), storageclass::DEFAULT_RRS_STORAGE_CLASS.to_string());
        kvs.insert(storageclass::OPTIMIZE.to_string(), "availability".to_string());
        kvs.insert(storageclass::INLINE_BLOCK.to_string(), String::new());
        config
            .0
            .insert(STORAGE_CLASS_SUB_SYS.to_string(), HashMap::from([(DEFAULT_DELIMITER.to_string(), kvs)]));
        config
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn runtime_storage_class_env_rrs_override_allows_non_ec_updates_reloads_and_rejects_mutations() {
        for (rrs_env_val, expected_rrs, other_rrs) in [("EC:2", 2usize, "EC:3"), ("EC:0", 0usize, "EC:2")] {
            temp_env::async_with_vars(
                [
                    (storageclass::STANDARD_ENV, None::<&str>),
                    (storageclass::RRS_ENV, Some(rrs_env_val)),
                    (storageclass::OPTIMIZE_ENV, None::<&str>),
                    (storageclass::INLINE_BLOCK_ENV, None::<&str>),
                ],
                async {
                    let default_baseline = default_storage_class_server_config();
                    let fixture =
                        runtime_config_reload_fixture_with_w8_env(None, Some(rrs_env_val), default_baseline.clone()).await;
                    assert_eq!(
                        StorageAdminApi::locked_erasure_policy(fixture.context.object_store().as_ref()),
                        Some((8, 4, expected_rrs))
                    );

                    // Unrelated storage_class updates (optimize/inline_block) carrying DEFAULT_KVS rrs="EC:1"
                    // must succeed on W>=2 clusters booted with RUSTFS_STORAGE_CLASS_RRS=EC:2 or EC:0.
                    let mut optimize_update = default_baseline.clone();
                    let sc_kvs = optimize_update
                        .0
                        .get_mut(STORAGE_CLASS_SUB_SYS)
                        .expect("storage_class")
                        .get_mut(DEFAULT_DELIMITER)
                        .expect("default");
                    sc_kvs.insert(storageclass::OPTIMIZE.to_string(), "capacity".to_string());
                    sc_kvs.insert(storageclass::INLINE_BLOCK.to_string(), "64KiB".to_string());

                    prepare_server_config_mutation_for_context(
                        Some(&fixture.context),
                        &optimize_update,
                        Some(STORAGE_CLASS_SUB_SYS),
                        StorageClassMutationCheck::new(&default_baseline, false, false),
                    )
                    .await
                    .expect("non-EC storage_class update with untouched DEFAULT_KVS rrs=EC:1 must succeed");

                    // Direct validation without explicit mutation baseline must also accept untouched defaults.
                    prepare_server_config_for_context(Some(&fixture.context), &optimize_update, Some(STORAGE_CLASS_SUB_SYS))
                        .await
                        .expect("direct storage_class validation with untouched DEFAULT_KVS rrs=EC:1 must succeed");

                    // Full-config import and history restore carrying untouched DEFAULT_KVS rrs="EC:1" must succeed.
                    prepare_server_config_mutation_for_context(
                        Some(&fixture.context),
                        &optimize_update,
                        None,
                        StorageClassMutationCheck::new(&default_baseline, false, false),
                    )
                    .await
                    .expect("full-config import/history restore with untouched DEFAULT_KVS rrs=EC:1 must succeed");

                    // Whole-subsystem delete resetting to DEFAULT_KVS when baseline was already default must succeed.
                    prepare_server_config_mutation_for_context(
                        Some(&fixture.context),
                        &default_baseline,
                        Some(STORAGE_CLASS_SUB_SYS),
                        StorageClassMutationCheck::new(&optimize_update, false, false),
                    )
                    .await
                    .expect("unrelated delete keeping default rrs=EC:1 must succeed");

                    // Peer dynamic reload and full snapshot reload must succeed when persisted config keeps rrs="EC:1".
                    save_admin_server_config(fixture.context.object_store(), &optimize_update)
                        .await
                        .expect("persist optimize update with default rrs=EC:1");
                    reload_dynamic_config_runtime_state_for_context(Some(&fixture.context), STORAGE_CLASS_SUB_SYS)
                        .await
                        .expect("peer dynamic reload with env RRS override must succeed");
                    reload_runtime_config_snapshot_for_context(Some(&fixture.context))
                        .await
                        .expect("peer full snapshot reload with env RRS override must succeed");
                    {
                        let published = fixture.storage_class_snapshot.lock().expect("storage class snapshot lock");
                        assert_eq!(published.parities_for_sc(storageclass::STANDARD), Some(vec![4, 4]));
                        assert_eq!(published.parities_for_sc(storageclass::RRS), Some(vec![expected_rrs, expected_rrs]));
                    }

                    // Explicit set-config-kv targeting rrs=EC:1 must fail closed when locked RRS != EC:1.
                    let err = prepare_server_config_mutation_for_context(
                        Some(&fixture.context),
                        &default_baseline,
                        Some(STORAGE_CLASS_SUB_SYS),
                        StorageClassMutationCheck::new(&default_baseline, false, true),
                    )
                    .await
                    .expect_err("explicitly setting rrs=EC:1 when locked at another parity must fail closed");
                    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                    assert!(
                        err.message().is_some_and(|m| m.contains("RRS EC parity is immutable")),
                        "unexpected error: {err:?}"
                    );

                    // Mutating persisted rrs to another parity (even while shadowed by env) must fail closed.
                    let mut mutated_rrs = default_baseline.clone();
                    mutated_rrs
                        .0
                        .get_mut(STORAGE_CLASS_SUB_SYS)
                        .expect("storage_class")
                        .get_mut(DEFAULT_DELIMITER)
                        .expect("default")
                        .insert(storageclass::CLASS_RRS.to_string(), other_rrs.to_string());
                    let err = prepare_server_config_mutation_for_context(
                        Some(&fixture.context),
                        &mutated_rrs,
                        Some(STORAGE_CLASS_SUB_SYS),
                        StorageClassMutationCheck::new(&default_baseline, false, true),
                    )
                    .await
                    .expect_err("mutating persisted RRS under env override must fail closed");
                    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

                    // Explicitly persisting the locked RRS parity must succeed.
                    let mut persisted_locked_rrs = default_baseline.clone();
                    persisted_locked_rrs
                        .0
                        .get_mut(STORAGE_CLASS_SUB_SYS)
                        .expect("storage_class")
                        .get_mut(DEFAULT_DELIMITER)
                        .expect("default")
                        .insert(storageclass::CLASS_RRS.to_string(), rrs_env_val.to_string());
                    prepare_server_config_mutation_for_context(
                        Some(&fixture.context),
                        &persisted_locked_rrs,
                        Some(STORAGE_CLASS_SUB_SYS),
                        StorageClassMutationCheck::new(&default_baseline, false, true),
                    )
                    .await
                    .expect("persisting locked RRS parity must succeed");

                    // Clearing/deleting persisted locked RRS back to default EC:1 must fail closed because
                    // removing the env override later would fall back to EC:1 != locked RRS.
                    let err = prepare_server_config_mutation_for_context(
                        Some(&fixture.context),
                        &default_baseline,
                        Some(STORAGE_CLASS_SUB_SYS),
                        StorageClassMutationCheck::new(&persisted_locked_rrs, false, true),
                    )
                    .await
                    .expect_err("clearing persisted locked RRS to incompatible EC:1 fallback must fail closed");
                    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                },
            )
            .await;
        }
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn runtime_storage_class_env_standard_override_preserves_unchanged_and_rejects_clear_or_mutation() {
        temp_env::async_with_vars(
            [
                (storageclass::STANDARD_ENV, Some("EC:2")),
                (storageclass::RRS_ENV, None::<&str>),
                (storageclass::OPTIMIZE_ENV, None::<&str>),
                (storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                // Case 1: Persisted standard="EC:2" matching locked W=8 STANDARD=EC:2 under env override.
                let mut persisted_ec2 = default_storage_class_server_config();
                persisted_ec2
                    .0
                    .get_mut(STORAGE_CLASS_SUB_SYS)
                    .expect("storage_class")
                    .get_mut(DEFAULT_DELIMITER)
                    .expect("default")
                    .insert(storageclass::CLASS_STANDARD.to_string(), "EC:2".to_string());
                let fixture = runtime_config_reload_fixture_with_w8_env(Some("EC:2"), None, persisted_ec2.clone()).await;
                assert_eq!(
                    StorageAdminApi::locked_erasure_policy(fixture.context.object_store().as_ref()),
                    Some((8, 2, 1))
                );

                // Clearing persisted standard="EC:2" -> "" leaves an automatic EC:4 fallback on W=8 and must be rejected.
                let cleared_std = default_storage_class_server_config();
                let err = prepare_server_config_mutation_for_context(
                    Some(&fixture.context),
                    &cleared_std,
                    Some(STORAGE_CLASS_SUB_SYS),
                    StorageClassMutationCheck::new(&persisted_ec2, true, false),
                )
                .await
                .expect_err("clearing persisted standard=EC:2 to automatic EC:4 fallback must fail closed");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                assert!(
                    err.message().is_some_and(|m| m.contains("STANDARD EC parity is immutable")),
                    "unexpected error: {err:?}"
                );

                // Even full-config import / whole-subsystem delete clearing standard="EC:2" -> "" must fail closed.
                let err = prepare_server_config_mutation_for_context(
                    Some(&fixture.context),
                    &cleared_std,
                    None,
                    StorageClassMutationCheck::new(&persisted_ec2, false, false),
                )
                .await
                .expect_err("full-config import clearing persisted standard=EC:2 must fail closed");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

                // Case 2: Pre-existing shadowed persisted standard="EC:3" accepted at boot via env STANDARD=EC:2.
                let mut shadowed_ec3 = default_storage_class_server_config();
                shadowed_ec3
                    .0
                    .get_mut(STORAGE_CLASS_SUB_SYS)
                    .expect("storage_class")
                    .get_mut(DEFAULT_DELIMITER)
                    .expect("default")
                    .insert(storageclass::CLASS_STANDARD.to_string(), "EC:3".to_string());
                let fixture_shadowed = runtime_config_reload_fixture_with_w8_env(Some("EC:2"), None, shadowed_ec3.clone()).await;

                // Unrelated optimize update preserving unchanged shadowed standard="EC:3" must succeed.
                let mut shadowed_opt = shadowed_ec3.clone();
                shadowed_opt
                    .0
                    .get_mut(STORAGE_CLASS_SUB_SYS)
                    .expect("storage_class")
                    .get_mut(DEFAULT_DELIMITER)
                    .expect("default")
                    .insert(storageclass::OPTIMIZE.to_string(), "capacity".to_string());
                prepare_server_config_mutation_for_context(
                    Some(&fixture_shadowed.context),
                    &shadowed_opt,
                    Some(STORAGE_CLASS_SUB_SYS),
                    StorageClassMutationCheck::new(&shadowed_ec3, false, false),
                )
                .await
                .expect("unrelated update preserving unchanged env-shadowed standard must succeed");

                // Peer dynamic reload with shadowed persisted standard="EC:3" must also succeed.
                save_admin_server_config(fixture_shadowed.context.object_store(), &shadowed_opt)
                    .await
                    .expect("persist optimize update with shadowed standard");
                reload_dynamic_config_runtime_state_for_context(Some(&fixture_shadowed.context), STORAGE_CLASS_SUB_SYS)
                    .await
                    .expect("peer dynamic reload with shadowed persisted standard must succeed");

                // Mutating shadowed standard="EC:3" -> "EC:4" must fail closed.
                let mut mutated_ec4 = shadowed_ec3.clone();
                mutated_ec4
                    .0
                    .get_mut(STORAGE_CLASS_SUB_SYS)
                    .expect("storage_class")
                    .get_mut(DEFAULT_DELIMITER)
                    .expect("default")
                    .insert(storageclass::CLASS_STANDARD.to_string(), "EC:4".to_string());
                let err = prepare_server_config_mutation_for_context(
                    Some(&fixture_shadowed.context),
                    &mutated_ec4,
                    Some(STORAGE_CLASS_SUB_SYS),
                    StorageClassMutationCheck::new(&shadowed_ec3, true, false),
                )
                .await
                .expect_err("mutating shadowed standard to conflicting EC:4 must fail closed");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);

                // Normalizing shadowed standard="EC:3" -> locked "EC:2" must succeed.
                prepare_server_config_mutation_for_context(
                    Some(&fixture_shadowed.context),
                    &persisted_ec2,
                    Some(STORAGE_CLASS_SUB_SYS),
                    StorageClassMutationCheck::new(&shadowed_ec3, true, false),
                )
                .await
                .expect("normalizing shadowed standard to locked EC:2 must succeed");
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn peer_module_switch_reload_uses_its_explicit_context_store() {
        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_NOTIFY_ENABLE, None::<&str>),
                (rustfs_config::ENV_AUDIT_ENABLE, None::<&str>),
            ],
            async {
                let selected = runtime_config_reload_fixture().await;
                let fallback = runtime_config_reload_fixture().await;
                save_persisted_module_switches_to(
                    selected.context.object_store(),
                    PersistedModuleSwitches {
                        notify_enabled: true,
                        audit_enabled: true,
                    },
                    || (),
                )
                .await
                .expect("persist selected module switches");

                refresh_persisted_module_switches_from(fallback.context.object_store())
                    .await
                    .expect("refresh absent fallback module switches");
                assert!(
                    !current_module_switch_snapshot().notify_enabled,
                    "fallback store should resolve the default"
                );

                reload_dynamic_config_runtime_state_for_context(Some(&selected.context), MODULE_SWITCHES_SIGNAL_SUBSYSTEM)
                    .await
                    .expect("peer module switch reload should converge");

                let selected_snapshot = current_module_switch_snapshot();
                assert!(selected_snapshot.notify_enabled);
                assert!(selected_snapshot.persisted_audit_enabled);
                assert_eq!(selected_snapshot.notify_source, ModuleSwitchSource::Console);
                assert!(matches!(
                    rustfs_notify::notification_system()
                        .expect("notification singleton should exist")
                        .runtime_lifecycle_state(),
                    rustfs_notify::NotificationRuntimeState::TargetsEnabled { .. }
                ));
                assert!(is_event_notifier_reconciled());

                reload_dynamic_config_runtime_state_for_context(Some(&fallback.context), MODULE_SWITCHES_SIGNAL_SUBSYSTEM)
                    .await
                    .expect("restore default module switch state");
                assert!(!current_module_switch_snapshot().notify_enabled);
                assert_eq!(
                    rustfs_notify::notification_system()
                        .expect("notification singleton should remain stable")
                        .runtime_lifecycle_state(),
                    rustfs_notify::NotificationRuntimeState::LiveOnly
                );
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(scanner_env)]
    async fn peer_scanner_reload_publishes_server_snapshot_used_by_cycle_refresh() {
        temp_env::async_with_vars([(ENV_SCANNER_CYCLE, None::<&str>)], async {
            let fixture = runtime_config_reload_fixture().await;
            let candidate = scanner_server_config("61");
            save_admin_server_config(fixture.context.object_store(), &candidate)
                .await
                .expect("persist scanner config");

            reload_dynamic_config_runtime_state_for_context(Some(&fixture.context), SCANNER_SUB_SYS)
                .await
                .expect("scanner peer reload should apply persisted config");

            assert_eq!(fixture.server_set_calls.load(Ordering::SeqCst), 1);
            let snapshot = fixture
                .server_snapshot
                .lock()
                .expect("server config result lock")
                .clone()
                .expect("scanner peer reload should publish a server config snapshot");
            assert_eq!(
                snapshot
                    .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                    .expect("scanner defaults should be present")
                    .get(SCANNER_CYCLE),
                "61",
                "scanner peer reload must keep the process-wide config source current"
            );
            let runtime = rustfs_scanner::scanner_runtime_config_status();
            assert_eq!(runtime.cycle_interval_seconds.value, 61);
            assert_eq!(
                runtime.cycle_interval_seconds.source,
                rustfs_scanner::runtime_config::ScannerRuntimeConfigSource::Config
            );

            rustfs_scanner::apply_scanner_runtime_config(&ServerConfig::new()).expect("restore scanner runtime defaults");
        })
        .await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial_test::serial(storage_class_env)]
    async fn full_reload_keeps_worker_apply_inside_durable_read_fence() {
        temp_env::async_with_vars(
            [
                (storageclass::STANDARD_ENV, None::<&str>),
                (storageclass::RRS_ENV, None::<&str>),
                (storageclass::OPTIMIZE_ENV, None::<&str>),
                (storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                let fixture = runtime_config_reload_fixture().await;
                let older = scanner_server_config("41");
                save_admin_server_config(fixture.context.object_store(), &older)
                    .await
                    .expect("persist older scanner config");

                let (worker_entered_tx, worker_entered_rx) = tokio::sync::oneshot::channel();
                let (release_worker_tx, release_worker_rx) = tokio::sync::oneshot::channel();
                let reload_context = fixture.context.clone();
                let reload = tokio::spawn(async move {
                    publish_latest_runtime_config_snapshot_under_reload_lock_for_context(
                        Some(&reload_context),
                        None,
                        move |config| async move {
                            worker_entered_tx.send(config).expect("signal runtime config worker entry");
                            release_worker_rx.await.expect("release runtime config worker");
                            Ok(())
                        },
                    )
                    .await
                });

                let worker_config = tokio::time::timeout(REAL_STORE_TEST_TIMEOUT, worker_entered_rx)
                    .await
                    .expect("worker apply should enter")
                    .expect("worker apply entry signal should be delivered");
                assert_eq!(
                    worker_config
                        .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                        .expect("older scanner config should be loaded")
                        .get(SCANNER_CYCLE),
                    "41"
                );

                let latest = scanner_server_config("71");
                let writer_store = fixture.context.object_store();
                let (writer_polled_tx, writer_polled_rx) = tokio::sync::oneshot::channel();
                let (writer_entered_tx, mut writer_entered_rx) = tokio::sync::oneshot::channel();
                let writer = tokio::spawn(async move {
                    let transaction_store = writer_store.clone();
                    let transaction = with_admin_server_config_write_lock(writer_store, move |write_guard| async move {
                        writer_entered_tx.send(()).expect("signal writer entry");
                        save_admin_server_config_no_lock(transaction_store, &latest, &write_guard).await
                    });
                    tokio::pin!(transaction);
                    let mut writer_polled_tx = Some(writer_polled_tx);
                    poll_fn(|cx| match transaction.as_mut().poll(cx) {
                        Poll::Pending => {
                            if let Some(tx) = writer_polled_tx.take() {
                                let _ = tx.send(());
                            }
                            Poll::Ready(())
                        }
                        Poll::Ready(_) => panic!("writer entered before the worker apply released its read fence"),
                    })
                    .await;
                    transaction
                        .await
                        .expect("writer should acquire the server-config locks")
                        .expect("writer should persist the latest config");
                });

                tokio::time::timeout(REAL_STORE_TEST_TIMEOUT, writer_polled_rx)
                    .await
                    .expect("writer should be polled")
                    .expect("writer poll signal should be delivered");
                assert!(
                    matches!(writer_entered_rx.try_recv(), Err(tokio::sync::oneshot::error::TryRecvError::Empty)),
                    "a server-config writer must wait until the old worker apply completes"
                );

                release_worker_tx.send(()).expect("release worker apply");
                tokio::time::timeout(REAL_STORE_TEST_TIMEOUT, async {
                    reload
                        .await
                        .expect("full reload task should not panic")
                        .expect("full reload should finish");
                    writer.await.expect("writer task should not panic");
                })
                .await
                .expect("reload and writer should finish");

                reload_runtime_config_snapshot_for_context(Some(&fixture.context))
                    .await
                    .expect("a later full reload should publish the latest durable config");
                let snapshot = fixture
                    .server_snapshot
                    .lock()
                    .expect("server config result lock")
                    .clone()
                    .expect("latest server config should be published");
                assert_eq!(
                    snapshot
                        .get_value(SCANNER_SUB_SYS, DEFAULT_DELIMITER)
                        .expect("latest scanner config should be present")
                        .get(SCANNER_CYCLE),
                    "71"
                );
                assert_eq!(rustfs_scanner::scanner_runtime_config_status().cycle_interval_seconds.value, 71);

                rustfs_scanner::apply_scanner_runtime_config(&ServerConfig::new()).expect("restore scanner runtime defaults");
            },
        )
        .await;
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn peer_full_reload_rejects_invalid_parity_without_publishing() {
        temp_env::async_with_vars(
            [
                (storageclass::STANDARD_ENV, None::<&str>),
                (storageclass::RRS_ENV, None::<&str>),
                (storageclass::OPTIMIZE_ENV, None::<&str>),
                (storageclass::INLINE_BLOCK_ENV, None::<&str>),
            ],
            async {
                let fixture = runtime_config_reload_fixture().await;
                let err = reload_runtime_config_snapshot_for_context(Some(&fixture.context))
                    .await
                    .expect_err("invalid parity must reject peer full reload");

                assert_eq!(err.message(), Some("failed to prepare server config"));
                fixture.assert_snapshots_unchanged();
            },
        )
        .await;
    }

    #[tokio::test]
    async fn full_reload_publishes_snapshots_before_reporting_worker_failure() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let publish_events = events.clone();
        let worker_events = events.clone();

        let err = reload_runtime_config_snapshot_with(
            async move {
                publish_events.lock().expect("reload event lock").push("publish");
                Ok(ServerConfig::new())
            },
            move |_config| async move {
                let mut events = worker_events.lock().expect("reload event lock");
                events.push("worker-1-applied");
                events.push("worker-2-failed");
                Err(internal_error("injected worker reload failure"))
            },
        )
        .await
        .expect_err("worker failure must be reported after publishing validated snapshots");

        assert_eq!(err.message(), Some("injected worker reload failure"));
        assert_eq!(
            *events.lock().expect("reload result lock"),
            ["publish", "worker-1-applied", "worker-2-failed"]
        );
    }

    #[test]
    fn dynamic_config_subsystems_match_runtime_apply_support() {
        for sub_system in AUDIT_SUB_SYSTEMS {
            assert!(is_dynamic_config_subsystem(sub_system), "{sub_system} must reload dynamically");
        }
        assert!(is_dynamic_config_subsystem(AUDIT_WEBHOOK_SUB_SYS));
        assert!(is_dynamic_config_subsystem(AUDIT_MQTT_SUB_SYS));
        assert!(is_dynamic_config_subsystem(SCANNER_SUB_SYS));
        assert!(is_dynamic_config_subsystem(HEAL_SUB_SYS));
        assert!(is_dynamic_config_subsystem(STORAGE_CLASS_SUB_SYS));
        assert!(!is_dynamic_config_subsystem("identity_openid"));
        for sub_system in NOTIFY_SUB_SYSTEMS {
            assert!(is_dynamic_config_subsystem(sub_system));
        }
    }

    #[test]
    fn full_config_worker_reload_uses_one_representative_per_worker_family() {
        assert_eq!(FULL_CONFIG_WORKER_SUBSYSTEMS, [AUDIT_WEBHOOK_SUB_SYS, SCANNER_SUB_SYS]);
    }

    #[test]
    fn background_config_reload_plan_never_mutates_workers() {
        for sub_system in [
            STORAGE_CLASS_SUB_SYS,
            AUDIT_WEBHOOK_SUB_SYS,
            AUDIT_MQTT_SUB_SYS,
            NOTIFY_WEBHOOK_SUB_SYS,
            SCANNER_SUB_SYS,
            HEAL_SUB_SYS,
        ] {
            assert_eq!(
                dynamic_config_reload_plan(sub_system).map(|plan| plan.worker_mutation),
                Some(DynamicConfigWorkerMutation::None)
            );
        }

        for bucket_config in [
            BUCKET_LIFECYCLE_CONFIG,
            BUCKET_REPLICATION_CONFIG,
            LIFECYCLE_RELOAD_LABEL,
            REPLICATION_RELOAD_LABEL,
        ] {
            assert_eq!(dynamic_config_reload_plan(bucket_config), None);
        }
    }

    #[test]
    #[serial_test::serial(storage_class_env)]
    fn validate_storage_class_kvs_rejects_invalid_parity() {
        let mut kvs = KVS::new();
        kvs.insert("standard".to_string(), "EC:5".to_string());

        without_storage_class_env(|| {
            let err = validate_storage_class_kvs(&kvs, &[4]).expect_err("invalid parity should fail");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        });
    }

    #[test]
    #[serial_test::serial(storage_class_env)]
    fn prepare_storage_class_kvs_keeps_all_pool_geometry() {
        without_storage_class_env(|| {
            let prepared = prepare_storage_class_kvs(&KVS::new(), &[4, 4]).expect("prepare uniform multi-pool geometry");
            assert_eq!(prepared.parities_for_sc(storageclass::STANDARD), Some(vec![2, 2]));

            let err = prepare_storage_class_kvs(&KVS::new(), &[4, 2]).expect_err("mixed-width pools must be rejected");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            assert!(err.message().unwrap_or_default().contains("erasure stripe width mismatch"));
        });
    }

    #[test]
    #[serial_test::serial(storage_class_env)]
    fn prepare_storage_class_kvs_rejects_explicit_parity_exceeding_width() {
        let mut kvs = KVS::new();
        kvs.insert(storageclass::CLASS_STANDARD.to_string(), "EC:3".to_string());

        without_storage_class_env(|| {
            let err = prepare_storage_class_kvs(&kvs, &[4, 4]).expect_err("EC:3 exceeds W/2 for 4-drive pools");

            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            assert!(err.message().unwrap_or_default().contains("pool 0 (4 drives)"));
        });
    }

    #[test]
    #[serial_test::serial(storage_class_env)]
    fn prepare_storage_class_kvs_rejects_empty_topology() {
        without_storage_class_env(|| {
            let err = prepare_storage_class_kvs(&KVS::new(), &[]).expect_err("empty topology must fail closed");

            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            assert!(err.message().unwrap_or_default().contains("at least one pool"));
        });
    }

    #[test]
    fn missing_prepared_storage_class_fails_without_publishing() {
        let publish_calls = std::cell::Cell::new(0);

        let err = PreparedRuntimeConfig::default()
            .publish_storage_class_for_context(None)
            .expect_err("production publisher must reject a missing candidate");
        let injected_err = PreparedRuntimeConfig::default()
            .publish_storage_class_for_context_with(None, |_| publish_calls.set(publish_calls.get() + 1))
            .expect_err("missing candidate must fail closed");

        assert_eq!(err.code(), &S3ErrorCode::InternalError);
        assert_eq!(injected_err.code(), &S3ErrorCode::InternalError);
        assert_eq!(publish_calls.get(), 0);
    }

    #[test]
    #[serial_test::serial(storage_class_env)]
    fn prepared_storage_class_publishes_exact_candidate_without_reparse() {
        let candidate = without_storage_class_env(|| prepare_storage_class_kvs(&KVS::new(), &[4, 4]).expect("prepare candidate"));
        let mut published = None;

        temp_env::with_vars([(storageclass::STANDARD_ENV, Some("EC:1"))], || {
            PreparedRuntimeConfig {
                storage_class: Some(candidate),
            }
            .publish_storage_class_with(|storage_class| published = Some(storage_class));
        });

        assert_eq!(
            published.and_then(|storage_class| storage_class.parities_for_sc(storageclass::STANDARD)),
            Some(vec![2, 2])
        );
    }

    #[test]
    #[serial_test::serial(storage_class_env)]
    fn rejected_storage_class_candidate_does_not_publish() {
        without_storage_class_env(|| {
            let mut published = prepare_storage_class_kvs(&KVS::new(), &[4, 4]).expect("prepare baseline");
            let mut invalid_kvs = KVS::new();
            invalid_kvs.insert(storageclass::CLASS_STANDARD.to_string(), "EC:3".to_string());

            let rejected = match prepare_storage_class_kvs(&invalid_kvs, &[4, 4]) {
                Ok(storage_class) => {
                    PreparedRuntimeConfig {
                        storage_class: Some(storage_class),
                    }
                    .publish_storage_class_with(|storage_class| published = storage_class);
                    false
                }
                Err(err) => {
                    assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                    true
                }
            };

            assert!(rejected);
            assert_eq!(published.parities_for_sc(storageclass::STANDARD), Some(vec![2, 2]));
        });
    }

    #[test]
    #[serial_test::serial(notify_config_env)]
    fn validate_notify_subsystem_config_rejects_invalid_webhook_endpoint() {
        crate::admin::storage_api::config::init_admin_config_defaults();
        let mut config = ServerConfig::new();
        let targets = config.0.get_mut(NOTIFY_WEBHOOK_SUB_SYS).expect("notify webhook defaults");
        let kvs = targets.entry("primary".to_string()).or_default();
        kvs.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        kvs.insert(WEBHOOK_ENDPOINT.to_string(), "not-a-url".to_string());
        kvs.insert(WEBHOOK_QUEUE_DIR.to_string(), "/tmp/rustfs-notify".to_string());

        temp_env::with_vars_unset(
            [
                format!("{ENV_NOTIFY_WEBHOOK_ENABLE}_PRIMARY"),
                format!("{ENV_NOTIFY_WEBHOOK_ENDPOINT}_PRIMARY"),
            ],
            || {
                let err =
                    validate_notify_subsystem_config(&config, NOTIFY_WEBHOOK_SUB_SYS).expect_err("invalid endpoint should fail");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            },
        );
    }

    #[test]
    #[serial_test::serial(notify_config_env)]
    fn validate_notify_subsystem_config_uses_enabled_env_overlay() {
        crate::admin::storage_api::config::init_admin_config_defaults();
        let mut config = ServerConfig::new();
        let targets = config.0.get_mut(NOTIFY_WEBHOOK_SUB_SYS).expect("notify webhook defaults");
        let kvs = targets.entry("primary".to_string()).or_default();
        kvs.insert(ENABLE_KEY.to_string(), EnableState::Off.to_string());
        kvs.insert(WEBHOOK_ENDPOINT.to_string(), "https://example.com/hook".to_string());
        kvs.insert(WEBHOOK_QUEUE_DIR.to_string(), "/tmp/rustfs-notify".to_string());

        temp_env::with_vars(
            [
                (format!("{ENV_NOTIFY_WEBHOOK_ENABLE}_PRIMARY"), Some("on")),
                (format!("{ENV_NOTIFY_WEBHOOK_ENDPOINT}_PRIMARY"), Some("not-a-url")),
            ],
            || {
                let err = validate_notify_subsystem_config(&config, NOTIFY_WEBHOOK_SUB_SYS)
                    .expect_err("invalid environment endpoint should fail");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                assert!(err.message().is_some_and(|message| message.contains("target 'primary'")));
            },
        );
    }

    fn mqtt_target_config(sub_system: &str, target_name: &str, broker: &str) -> ServerConfig {
        let mut kvs = KVS::new();
        kvs.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        kvs.insert(MQTT_BROKER.to_string(), broker.to_string());
        kvs.insert(MQTT_TOPIC.to_string(), "events".to_string());
        // The notify defaults pair QoS 0 with a queue_dir, which is rejected before the outbound policy runs.
        kvs.insert(MQTT_QOS.to_string(), "1".to_string());
        let mut config = ServerConfig::new();
        config
            .0
            .entry(sub_system.to_string())
            .or_default()
            .insert(target_name.to_string(), kvs);
        config
    }

    #[test]
    #[serial_test::serial(notify_config_env)]
    fn validate_notify_subsystem_config_rejects_non_http_target_literal_bypasses() {
        use rustfs_config::notify::NOTIFY_MQTT_SUB_SYS;
        crate::admin::storage_api::config::init_admin_config_defaults();
        let target_name = "egress-private-notify";

        for (broker, expected) in [
            ("mqtt://2852039166:1883", "metadata endpoint"),
            ("mqtt://[64:ff9b::169.254.169.254]:1883", "metadata endpoint"),
            ("mqtt://[2002:a9fe:a9fe::1]:1883", "metadata endpoint"),
            ("mqtt://[::ffff:0:127.0.0.1]:1883", "loopback address"),
            ("mqtt://100.100.100.200:1883", "metadata endpoint"),
            ("mqtt://168.63.129.16:1883", "metadata endpoint"),
            ("mqtt://127.1:1883", "loopback address"),
            ("mqtt://192.168.1.20:1883", "private address"),
            ("mqtt://[fd12:3456::1]:1883", "private address"),
        ] {
            let config = mqtt_target_config(NOTIFY_MQTT_SUB_SYS, target_name, broker);
            let err = validate_notify_subsystem_config(&config, NOTIFY_MQTT_SUB_SYS)
                .expect_err("non-HTTP target literals must be rejected before activation");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            let message = err.message().expect("validation error message");
            assert!(
                message.contains("not allowed") && message.contains(expected),
                "unexpected error for {broker}: {message}"
            );
            if matches!(expected, "private address" | "loopback address") {
                assert!(message.contains("add mqtt://"), "missing allowlist hint: {message}");
            } else {
                assert!(
                    !message.contains(ENV_OUTBOUND_ALLOW_ORIGINS),
                    "non-overridable rejection must not offer allowlist: {message}"
                );
            }
        }
    }

    #[test]
    fn validate_audit_subsystem_config_rejects_private_non_http_target() {
        crate::admin::storage_api::config::init_admin_config_defaults();
        let target_name = "egress-private-audit";
        for (broker, expected) in [
            ("mqtt://2852039166:1883", "metadata endpoint"),
            ("mqtt://127.1:1883", "loopback address"),
            ("mqtt://192.168.1.20:1883", "private address"),
        ] {
            let config = mqtt_target_config(AUDIT_MQTT_SUB_SYS, target_name, broker);
            let err = validate_audit_subsystem_config(&config, AUDIT_MQTT_SUB_SYS)
                .expect_err("audit non-HTTP targets must enforce the outbound policy");
            assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
            let message = err.message().expect("validation error message");
            assert!(
                message.contains("not allowed") && message.contains(expected),
                "unexpected error for {broker}: {message}"
            );
        }
    }

    #[test]
    fn validate_audit_subsystem_config_rejects_relative_queue_dir() {
        crate::admin::storage_api::config::init_admin_config_defaults();
        let mut config = ServerConfig::new();
        let targets = config.0.get_mut(AUDIT_MQTT_SUB_SYS).expect("audit mqtt defaults");
        let kvs = targets.get_mut(DEFAULT_DELIMITER).expect("default target");
        kvs.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        kvs.insert(MQTT_BROKER.to_string(), "mqtt://localhost:1883".to_string());
        kvs.insert(MQTT_TOPIC.to_string(), "audit-events".to_string());
        kvs.insert(MQTT_QUEUE_DIR.to_string(), "relative/dir".to_string());

        let err = validate_audit_subsystem_config(&config, AUDIT_MQTT_SUB_SYS).expect_err("relative queue dir should fail");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    }

    #[test]
    fn validate_identity_openid_config_rejects_missing_openid_scope() {
        crate::admin::storage_api::config::init_admin_config_defaults();
        let mut config = ServerConfig::new();
        let targets = config.0.get_mut(IDENTITY_OPENID_SUB_SYS).expect("openid defaults");
        let kvs = targets.get_mut(DEFAULT_DELIMITER).expect("default target");
        kvs.insert(
            OIDC_CONFIG_URL.to_string(),
            "https://issuer.example/.well-known/openid-configuration".to_string(),
        );
        kvs.insert(OIDC_CLIENT_ID.to_string(), "console".to_string());
        kvs.insert(OIDC_SCOPES.to_string(), "profile,email".to_string());

        let err = validate_identity_openid_config(&config).expect_err("openid scope should be required");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    }

    #[test]
    fn validate_identity_openid_config_rejects_duplicate_enabled_issuers() {
        crate::admin::storage_api::config::init_admin_config_defaults();
        let mut config = ServerConfig::new();
        let targets = config.0.get_mut(IDENTITY_OPENID_SUB_SYS).expect("openid defaults");
        let default_kvs = targets.get_mut(DEFAULT_DELIMITER).expect("default target");
        default_kvs.insert(ENABLE_KEY.to_string(), EnableState::On.to_string());
        default_kvs.insert(
            OIDC_CONFIG_URL.to_string(),
            "https://issuer.example/.well-known/openid-configuration".to_string(),
        );
        default_kvs.insert(OIDC_CLIENT_ID.to_string(), "console".to_string());
        let mut named_kvs = default_kvs.clone();
        named_kvs.insert(OIDC_CLIENT_ID.to_string(), "second".to_string());
        targets.insert("second".to_string(), named_kvs);

        let err = validate_identity_openid_config(&config).expect_err("duplicate enabled issuers should be rejected");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
        assert!(
            err.message().is_some_and(|message| message.contains("duplicate OIDC issuer")),
            "unexpected error: {:?}",
            err.message()
        );
    }

    #[test]
    fn validate_identity_openid_config_rejects_invalid_named_provider_id() {
        crate::admin::storage_api::config::init_admin_config_defaults();
        let mut config = ServerConfig::new();
        let targets = config.0.get_mut(IDENTITY_OPENID_SUB_SYS).expect("openid defaults");
        let default_kvs = targets.get(DEFAULT_DELIMITER).cloned().expect("default target");
        let mut named_kvs = default_kvs;
        named_kvs.insert(
            OIDC_CONFIG_URL.to_string(),
            "https://issuer.example/.well-known/openid-configuration".to_string(),
        );
        named_kvs.insert(OIDC_CLIENT_ID.to_string(), "console".to_string());
        targets.insert("bad$id".to_string(), named_kvs);

        let err = validate_identity_openid_config(&config).expect_err("provider id should be validated");
        assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
    }
}
