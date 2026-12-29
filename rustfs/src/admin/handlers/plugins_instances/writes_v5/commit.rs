// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::{
    Config, KVS, PluginContractDomain, TargetEndpointSource, TargetInstanceReadModel, audit_target_specs, find_target_instance,
    get_notification_system, module_disabled_block_reason,
    reads_v5::{PluginInstance, registrations},
    stored_instance_config, validate_instance_update,
};
use super::{
    AdminRequest, AppContext, Arc, Edit, Request, S3Result, Target, Value, blocked, confirm, invalid, may_read, restrict,
    revision_key, unavailable,
};
use crate::admin::handlers::{
    admin_v5::etag_mismatch,
    audit_runtime_config::apply_audit_runtime_config,
    mutation_receipt_v5::{Admission, Permit},
};
use crate::admin::service::config::{
    preflight_dynamic_config_reload_for_context, signal_dynamic_config_reload_checked_for_context,
};
use crate::admin::storage_api::config::{
    read_admin_server_config_snapshot, read_existing_admin_server_config_no_lock, read_optional_admin_server_config,
    save_admin_server_config_snapshot, with_admin_server_config_read_lock,
};
use crate::server::with_notify_runtime_reconcile_lock;
use rustfs_notify::{NotificationSystem, runtime_target_id_for_subsystem};
use rustfs_s3_types::{S3Error, S3ErrorCode, s3_error};
use serde_json::json;
use uuid::Uuid;

pub(super) struct Prepared {
    generation: Option<Uuid>,
    replacement: Option<KVS>,
    notifier: Option<Arc<NotificationSystem>>,
}

impl Target {
    fn exists(&self) -> S3Error {
        let code = if self.resource.is_some() {
            "TargetAlreadyExists"
        } else {
            "PluginInstanceAlreadyExists"
        };
        let mut error = S3Error::new(S3ErrorCode::Custom(code.into()));
        error.set_status_code(http::StatusCode::CONFLICT);
        error
    }

    pub(super) fn enabled(&self) -> S3Result<()> {
        if module_disabled_block_reason(self.resolved.context.domain, "managing plugin instances").is_some() {
            return Err(blocked());
        }
        Ok(())
    }

    fn instance(&self, config: &Config) -> S3Result<Option<TargetInstanceReadModel>> {
        let resolved = &self.resolved;
        let entry = find_target_instance(
            std::slice::from_ref(&resolved.target_spec),
            resolved.context.route_prefix,
            config,
            Default::default(),
            &self.id,
        )
        .map_err(|_| unavailable())?;
        if entry
            .as_ref()
            .is_some_and(|row| row.source != TargetEndpointSource::Config || row.has_env_default)
        {
            return Err(blocked());
        }
        Ok(entry)
    }

    fn stored_name(&self, config: &Config) -> S3Result<Option<String>> {
        let mut names = config
            .0
            .get(self.resolved.target_spec.subsystem)
            .into_iter()
            .flat_map(|values| values.keys())
            .filter(|name| name.eq_ignore_ascii_case(&self.resolved.target_name));
        let name = names.next().cloned();
        if names.next().is_some() {
            return Err(blocked());
        }
        Ok(name)
    }

    fn check_version(
        &self,
        current: Option<&TargetInstanceReadModel>,
        generation: Option<Uuid>,
        edit: &Edit,
        key: &[u8],
    ) -> S3Result<()> {
        match edit {
            Edit::Create(_) if current.is_some() => Err(self.exists()),
            Edit::Create(_) => Ok(()),
            Edit::Update(expected, _) | Edit::Delete(expected) => {
                let row = current.ok_or_else(|| s3_error!(NoSuchResource))?;
                if generation.is_none() {
                    return Err(blocked());
                }
                let observed = match &self.resource {
                    Some(resource) => resource.revision(row, generation)?,
                    None => PluginInstance::project(row.clone(), generation, key)?.etag,
                };
                if observed != *expected {
                    return Err(etag_mismatch());
                }
                Ok(())
            }
        }
    }

    fn replace(&self, config: &mut Config, replacement: Option<KVS>) -> S3Result<()> {
        let subsystem = self.resolved.target_spec.subsystem;
        let key = self.stored_name(config)?.unwrap_or_else(|| self.resolved.target_name.clone());
        if let Some(kvs) = replacement {
            config.0.entry(subsystem.to_owned()).or_default().insert(key, kvs);
        } else {
            let targets = config.0.get_mut(subsystem).ok_or_else(blocked)?;
            targets.remove(&key).ok_or_else(blocked)?;
            if targets.is_empty() {
                config.0.remove(subsystem);
            }
        }
        Ok(())
    }

    async fn validate(&self, edit: Edit, config: &Config, current: Option<TargetInstanceReadModel>) -> S3Result<Option<KVS>> {
        let stored = stored_instance_config(config, self.resolved.target_spec.subsystem, &self.resolved.target_name);
        let mut requested = match edit {
            Edit::Delete(_) => return Ok(None),
            Edit::Create(fields) => {
                // A named record inherits the subsystem defaults. Never attach
                // an existing account's credentials to a new destination.
                if let Some(defaults) =
                    stored_instance_config(config, self.resolved.target_spec.subsystem, rustfs_config::DEFAULT_DELIMITER)
                    && self.resolved.target_spec.secret_fields.iter().any(|&key| {
                        defaults.lookup(key).is_some_and(|value| !value.is_empty())
                            && !fields.iter().any(|field| field.key == key)
                    })
                {
                    return Err(blocked());
                }
                fields
            }
            Edit::Update(_, fields) => fields,
        };
        // Only the typed target update can add an enable flag. Disabling a
        // broken endpoint does not require a successful connectivity probe.
        let switch = requested
            .iter()
            .position(|field| field.key == rustfs_config::ENABLE_KEY)
            .map(|index| requested.remove(index));
        if requested.is_empty() && switch.as_ref().is_some_and(|flag| flag.value == "off") {
            let mut result = stored.ok_or_else(blocked)?.clone();
            result.insert(rustfs_config::ENABLE_KEY.to_owned(), "off".to_owned());
            return Ok(Some(result));
        }
        let effective = current.as_ref().map(|instance| &instance.config);
        // A field-only edit retains unsupplied credentials. The v4 validator
        // checks their destination and TLS binding before any network probe.
        let validated = validate_instance_update(&self.resolved, &mut requested, effective, effective)
            .await
            .map_err(|_| invalid())?;
        let Some(original) = stored else { return Ok(Some(validated)) };
        let mut result = original.clone();
        for field in requested {
            let value = validated.lookup(&field.key).ok_or_else(invalid)?;
            result.insert(field.key, value);
        }
        if let Some(flag) = switch {
            result.insert(flag.key, flag.value);
        }
        Ok(Some(result))
    }
}

/// Target validation can connect to a remote broker. Do it outside both
/// publication and configuration locks and bind the result to the full generation.
pub(super) async fn prepare(app: &AppContext, target: &Target, edit: Edit) -> S3Result<Prepared> {
    let store = app.object_store();
    let persisted = read_optional_admin_server_config(store).await.map_err(|_| unavailable())?;
    let (config, generation) = persisted.map(|s| (s.config, s.generation)).unwrap_or_default();
    let current = target.instance(&config)?;
    target.check_version(current.as_ref(), generation, &edit, &revision_key(app)?)?;
    let resolved = &target.resolved;
    let subsystem = resolved.target_spec.subsystem;
    let domain = resolved.context.domain;
    let notifier = match domain {
        // A disconnected target may itself prevent runtime convergence.
        // Use the installed rule authority without redialling it for removal.
        PluginContractDomain::Notify if matches!(edit, Edit::Delete(_)) || edit.disables_only() => {
            Some(rustfs_notify::notification_system().ok_or_else(unavailable)?)
        }
        PluginContractDomain::Notify => Some(get_notification_system().await.map_err(|_| unavailable())?),
        PluginContractDomain::Audit => None,
    };
    if matches!(edit, Edit::Create(_)) {
        if target.stored_name(&config)?.is_some()
            || registrations(app, domain).await.iter().any(|runtime| {
                runtime.name == resolved.target_spec.service && runtime.id.eq_ignore_ascii_case(&resolved.target_name)
            })
        {
            return Err(target.exists());
        }
    } else if target.stored_name(&config)?.is_none() {
        return Err(blocked());
    }
    let replacement = target.validate(edit, &config, current).await?;
    preflight_dynamic_config_reload_for_context(Some(app), subsystem)
        .await
        .map_err(|_| unavailable())?;
    Ok(Prepared {
        generation,
        replacement,
        notifier,
    })
}

enum Saved {
    Replay(Value),
    Published(Permit, Value),
}

async fn save(
    req: &mut AdminRequest,
    app: &Arc<AppContext>,
    target: &Target,
    prepared: &mut Prepared,
    receipt: Request,
    caller: [u8; 32],
) -> S3Result<Saved> {
    let store = app.object_store();
    let snapshot = read_admin_server_config_snapshot(store.clone())
        .await
        .map_err(|_| unavailable())?;
    confirm(req, app, &target.id, caller).await?;
    if let Some(value) = receipt.lookup(&store).await? {
        return Ok(Saved::Replay(value));
    }
    target.enabled()?;
    if prepared.generation != snapshot.generation() || snapshot.object_exists() != prepared.generation.is_some() {
        return Err(etag_mismatch());
    }
    let mut config = snapshot.config.clone();
    let deleting = prepared.replacement.is_none();
    target.replace(&mut config, prepared.replacement.take())?;
    let projected = if deleting {
        None
    } else {
        Some(target.instance(&config)?.ok_or_else(blocked)?)
    };
    let allowed = may_read(req, &target.id).await?;
    let key = revision_key(app)?;
    if deleting && let Some(system) = &prepared.notifier {
        let mut id = runtime_target_id_for_subsystem(target.resolved.target_spec.subsystem, &target.resolved.target_name);
        // Older files can preserve mixed-case target names. The configured
        // ARN and the runtime's normalized ID must both be free.
        if system.is_target_bound(&id).await {
            return Err(blocked());
        }
        let actual = target.stored_name(&snapshot.config)?.ok_or_else(blocked)?;
        if actual != id.id {
            id.id = actual;
            if system.is_target_bound(&id).await {
                return Err(blocked());
            }
        }
    }
    snapshot.ensure_lock_held().map_err(|_| unavailable())?;
    let permit = match receipt.begin(&store).await? {
        Admission::Replay(value) => return Ok(Saved::Replay(value)),
        Admission::Fresh(permit) => permit,
    };
    let written = save_admin_server_config_snapshot(store, &config, &snapshot)
        .await
        .map_err(|_| unavailable())?;
    let mut value = match projected {
        Some(row) => {
            let generation = written.generation().ok_or_else(unavailable)?;
            match &target.resource {
                Some(resource) => resource.response(row.enabled, generation)?,
                None => serde_json::to_value(PluginInstance::project(row, Some(generation), &key)?).map_err(|_| unavailable())?,
            }
        }
        None => json!({}),
    };
    restrict(&mut value, allowed);
    Ok(Saved::Published(permit, value))
}

async fn publish(app: &AppContext, subsystem: &str, system: Option<Arc<NotificationSystem>>) -> S3Result<()> {
    let store = app.object_store();
    if let Some(system) = system {
        system
            .reload_persisted_config_from_store(store)
            .await
            .map_err(|_| unavailable())?;
    } else {
        let read = store.clone();
        let latest = with_admin_server_config_read_lock(store, move || read_existing_admin_server_config_no_lock(read))
            .await
            .map_err(|_| unavailable())?
            .map_err(|_| unavailable())?;
        apply_audit_runtime_config(audit_target_specs(), latest)
            .await
            .map_err(|_| unavailable())?;
    }
    signal_dynamic_config_reload_checked_for_context(Some(app), subsystem)
        .await
        .map_err(|_| unavailable())
}

/// Called under the runtime reload mutex. Release the server-config
/// transaction before applying the latest durable configuration.
pub(super) async fn apply(
    req: &mut AdminRequest,
    app: &Arc<AppContext>,
    target: &Target,
    mut prepared: Prepared,
    receipt: Request,
    caller: [u8; 32],
) -> S3Result<Value> {
    with_notify_runtime_reconcile_lock(async {
        let result = save(req, app, target, &mut prepared, receipt, caller).await?;
        let (permit, value) = match result {
            Saved::Replay(value) => return Ok(value),
            Saved::Published(permit, value) => (permit, value),
        };
        if publish(app, target.resolved.target_spec.subsystem, prepared.notifier)
            .await
            .is_err()
        {
            permit.finish(&json!({"incomplete":true})).await?;
            return Err(unavailable());
        }
        permit.finish(&value).await?;
        Ok(value)
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::handlers::plugins_instances::{KeyValue, REDACTED_SECRET_VALUE};
    use rustfs_config::{ENABLE_KEY, WEBHOOK_AUTH_TOKEN, WEBHOOK_ENDPOINT, notify::NOTIFY_WEBHOOK_SUB_SYS};

    fn field(key: &str, value: &str) -> KeyValue {
        KeyValue {
            key: key.to_owned(),
            value: value.to_owned(),
        }
    }

    fn settings() -> KVS {
        let mut fields = KVS::new();
        fields.insert(WEBHOOK_ENDPOINT.to_owned(), "https://original.test/events".to_owned());
        fields.insert(WEBHOOK_AUTH_TOKEN.to_owned(), "example".to_owned());
        fields.insert(ENABLE_KEY.to_owned(), "on".to_owned());
        fields
    }

    #[test]
    fn plugin_writes_v5_refuse_stale_generation_ambiguous_names_and_duplicate_creation() {
        let target = Target::resolve("builtin:webhook:notify:primary".to_owned()).unwrap();
        let mut config = Config::default();
        target.replace(&mut config, Some(settings())).unwrap();
        let current = target.instance(&config).unwrap().unwrap();
        let generation = Some(Uuid::new_v4());
        let key = b"sample";
        let etag = PluginInstance::project(current.clone(), generation, key).unwrap().etag;
        let edit = Edit::Delete(etag);
        assert!(target.check_version(Some(&current), generation, &edit, key).is_ok());
        assert!(
            target
                .check_version(Some(&current), Some(Uuid::new_v4()), &edit, key)
                .is_err()
        );
        assert!(target.check_version(Some(&current), None, &edit, key).is_err());
        assert!(target.check_version(None, generation, &edit, key).is_err());
        let error = target
            .check_version(Some(&current), generation, &Edit::Create(Vec::new()), key)
            .unwrap_err();
        assert_eq!(error.code().as_str(), "PluginInstanceAlreadyExists");
        config
            .0
            .get_mut(NOTIFY_WEBHOOK_SUB_SYS)
            .unwrap()
            .insert("PRIMARY".to_owned(), settings());
        assert!(target.replace(&mut config, None).is_err());
        assert_eq!(config.0[NOTIFY_WEBHOOK_SUB_SYS].len(), 2);
    }

    #[tokio::test]
    async fn target_writes_v5_disabling_preserves_unreachable_settings_and_unrecognized_keys() {
        let target = Target::resolve("builtin:webhook:notify:primary".to_owned()).unwrap();
        let mut config = Config::default();
        let mut original = settings();
        original.insert(WEBHOOK_ENDPOINT.to_owned(), "not-a-valid-destination".to_owned());
        original.insert("compatibility".to_owned(), "preserve".to_owned());
        target.replace(&mut config, Some(original.clone())).unwrap();
        let current = target.instance(&config).unwrap().unwrap();
        let change = Edit::Update(String::new(), vec![field(ENABLE_KEY, "off")]);
        let mut expected = original;
        expected.insert(ENABLE_KEY.to_owned(), "off".to_owned());
        assert_eq!(target.validate(change, &config, Some(current)).await.unwrap(), Some(expected));
    }

    #[tokio::test]
    async fn plugin_writes_v5_never_move_saved_or_inherited_credentials_to_another_destination() {
        let target = Target::resolve("builtin:webhook:notify:primary".to_owned()).unwrap();
        let mut config = Config::default();
        let replacement = || field(WEBHOOK_ENDPOINT, "https://changed.test/events");
        config
            .0
            .entry(NOTIFY_WEBHOOK_SUB_SYS.to_owned())
            .or_default()
            .insert(rustfs_config::DEFAULT_DELIMITER.to_owned(), settings());
        let inherited = target
            .validate(Edit::Create(vec![replacement()]), &config, None)
            .await
            .unwrap_err();
        assert_eq!(inherited.code(), &S3ErrorCode::PreconditionFailed);
        target.replace(&mut config, Some(settings())).unwrap();
        let current = target.instance(&config).unwrap().unwrap();
        for fields in [
            vec![replacement()],
            vec![replacement(), field(WEBHOOK_AUTH_TOKEN, REDACTED_SECRET_VALUE)],
        ] {
            let edit = Edit::Update(String::new(), fields);
            let error = target.validate(edit, &config, Some(current.clone())).await.unwrap_err();
            assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
        }
        target.replace(&mut config, None).unwrap();
        let entries = &config.0[NOTIFY_WEBHOOK_SUB_SYS];
        assert_eq!(entries.len(), 1);
        assert!(entries.contains_key(rustfs_config::DEFAULT_DELIMITER));
    }
}
