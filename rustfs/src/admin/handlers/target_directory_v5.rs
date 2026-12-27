// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read-only directory for authorized target requests. No target construction,
//! credential validation or network probes.

use super::target_descriptor::normalized_endpoint_key;
use crate::admin::operation::AdminRequest;
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::storage_api::config::read_optional_admin_server_config;
use rustfs_config::audit::AUDIT_ROUTE_PREFIX;
use rustfs_config::notify::NOTIFY_ROUTE_PREFIX;
use rustfs_config::server_config::Config;
use rustfs_config::{DEFAULT_DELIMITER, ENABLE_KEY, ENV_PREFIX, EnableState};
use rustfs_s3_types::{Region, S3Error, S3Result, s3_error};
use rustfs_targets::TargetDomain;
use rustfs_targets::arn::{ARN, TargetID};
use rustfs_targets::catalog::builtin::{builtin_audit_target_admin_descriptors, builtin_notify_target_admin_descriptors};
use rustfs_targets::config::{TargetPluginInstanceCompatDescriptor, normalize_target_plugin_instances_from_env};
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashSet};
use std::ffi::OsString;
use uuid::Uuid;

#[derive(Serialize)]
pub(super) struct Target {
    pub(super) name: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    arn: Option<String>,
    pub(super) kind: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    etag: Option<String>,
    settings: Settings,
    state: &'static str,
    enabled: bool,
    source: &'static str,
    #[serde(skip)]
    registered: bool,
    #[serde(rename = "lastError", skip_serializing_if = "Option::is_none")]
    last_error: Option<Finding>,
}

// Server-config generations change even on secret-only edits. Never hash
// connection details or credentials into a public target revision.
pub(super) fn revision(name: &str, generation: Option<Uuid>, source: &str, enabled: bool) -> String {
    let mut hash = Sha256::new();
    hash.update(b"rustfs.admin.v5.target.v1\0");
    hash.update(generation.unwrap_or_default().as_bytes());
    hash.update([u8::from(enabled)]);
    hash.update(source);
    hash.update([0]);
    hash.update(name);
    format!("\"{}\"", faster_hex::hex_string(&hash.finalize()))
}

impl Target {
    fn set_revision(&mut self, generation: Option<Uuid>) {
        self.etag = Some(revision(&self.name, generation, self.source, self.enabled));
    }

    pub(super) fn persisted(name: String, kind: &'static str, arn: Option<String>, enabled: bool, generation: Uuid) -> Self {
        let mut row = Self {
            name,
            arn,
            kind,
            etag: None,
            settings: Settings {},
            enabled,
            state: if enabled { "UNKNOWN" } else { "DISABLED" },
            source: "CONFIG",
            registered: false,
            last_error: None,
        };
        row.set_revision(Some(generation));
        row
    }
}

#[derive(Serialize)]
pub(super) struct TargetChoice {
    name: String,
    arn: String,
    selectable: bool,
}

impl TryFrom<Target> for TargetChoice {
    type Error = S3Error;

    fn try_from(target: Target) -> S3Result<Self> {
        if !target.enabled || !target.registered || target.last_error.is_some() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let arn = target
            .arn
            .filter(|value| !value.is_empty())
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        Ok(Self {
            name: target.name,
            arn,
            selectable: true,
        })
    }
}

// Never serialize a KVS or a provider-specific descriptor. No provider setting
// has been approved for the directory view.
#[derive(Serialize)]
struct Settings {}

#[derive(Serialize)]
struct Finding {
    field: &'static str,
    reason: &'static str,
}

enum View {
    Audit,
    Notification { region: Option<Region> },
}

pub(super) async fn audit_targets(req: &AdminRequest, app: &AppContext) -> S3Result<BTreeMap<String, Target>> {
    let (config, generation) = read_config(req, app).await?;
    let mut rows = project(View::Audit, config, std::env::vars_os())?;
    for target in rows.values_mut() {
        target.set_revision(generation);
    }
    Ok(rows)
}

pub(super) async fn notification_targets(
    req: &AdminRequest,
    app: &AppContext,
    arn_only: bool,
) -> S3Result<BTreeMap<String, Target>> {
    let (mut rows, generation) = notification_directory(req, app).await?;
    if arn_only {
        retain_registered(&mut rows, app.notify().registered_targets().await)?;
    } else {
        for target in rows.values_mut() {
            target.set_revision(generation);
        }
    }
    Ok(rows)
}

async fn notification_directory(
    req: &AdminRequest,
    app: &AppContext,
) -> S3Result<(BTreeMap<String, Target>, Option<uuid::Uuid>)> {
    let (config, generation) = read_config(req, app).await?;
    let region = app.region().get().or_else(|| req.region()?.parse().ok());
    Ok((project(View::Notification { region }, config, std::env::vars_os())?, generation))
}

/// A disabled or unreachable destination can still own subscriptions.
pub(super) async fn subscription_target(
    req: &AdminRequest,
    app: &AppContext,
    key: &str,
) -> S3Result<(String, Option<uuid::Uuid>)> {
    let Some((kind, id)) = key.split_once(':') else { return Err(s3_error!(InvalidArgument)) };
    if !valid_id(kind) || !valid_id(id) {
        return Err(s3_error!(InvalidArgument));
    }
    let (mut directory, generation) = notification_directory(req, app).await?;
    let target = directory.remove(key).ok_or_else(|| s3_error!(NoSuchKey))?;
    let manifest = rustfs_targets::builtin_target_marketplace_manifest(target.kind);
    let instance = super::target_descriptor::canonical_target_instance_id(manifest.plugin_id, TargetDomain::Notify, id);
    super::plugins_instances::reads_v5::require_target(req, &instance).await?;
    let arn = target.arn.ok_or_else(|| s3_error!(ServiceUnavailable))?;
    Ok((arn, generation))
}

fn retain_registered(rows: &mut BTreeMap<String, Target>, active: Option<Vec<TargetID>>) -> S3Result<()> {
    if active.is_none() && rows.values().any(|target| target.enabled || target.last_error.is_some()) {
        return Err(s3_error!(ServiceUnavailable));
    }
    let active = active.unwrap_or_default().into_iter().collect::<HashSet<_>>();
    rows.retain(|_, target| {
        let id = target
            .arn
            .as_deref()
            .and_then(|arn| ARN::parse(arn).ok())
            .map(|arn| arn.target_id);
        target.registered = target.enabled && target.last_error.is_none() && id.is_some_and(|id| active.contains(&id));
        target.registered
    });
    Ok(())
}

pub(super) async fn validate_notification_binding(req: &AdminRequest, app: &AppContext, arn: &ARN) -> S3Result<()> {
    let targets = notification_targets(req, app, true).await?;
    let key = format!("{}:{}", arn.target_id.name, arn.target_id.id);
    let bound = targets
        .get(&key)
        .is_some_and(|target| target.arn.as_deref() == Some(arn.to_string().as_str()));
    if !bound {
        return Err(s3_error!(InvalidArgument, "notification target is unavailable"));
    }
    Ok(())
}

async fn read_config(req: &AdminRequest, app: &AppContext) -> S3Result<(Config, Option<uuid::Uuid>)> {
    // A missing object means environment-only configuration. The older
    // read-without-migration helper can initialize a missing object on a GET.
    let persisted = read_optional_admin_server_config(app.object_store())
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?;
    if !app_context_from_envelope(req.envelope()).is_some_and(|current| std::ptr::eq(current.as_ref(), app)) {
        return Err(s3_error!(ServiceUnavailable));
    }
    Ok(persisted
        .map(|snapshot| (snapshot.config, snapshot.generation))
        .unwrap_or_default())
}

fn safe_enable(value: &str) -> &'static str {
    match value.parse::<EnableState>() {
        Ok(state) if state.is_enabled() => "on",
        Ok(_) => "off",
        Err(_) => "invalid",
    }
}

// The shared target loader records diagnostic details about merged settings.
// Pass it only canonical enable flags and the presence of other environment
// keys. Even an invalid enable value may contain arbitrary secret text.
fn directory_env(route: &str, env: impl IntoIterator<Item = (OsString, OsString)>) -> Vec<(String, String)> {
    let prefix = format!("{ENV_PREFIX}{route}").to_ascii_uppercase();
    env.into_iter()
        .filter_map(|(key, value)| {
            let key = key.into_string().ok()?;
            let (_, field) = key.strip_prefix(&prefix)?.split_once(DEFAULT_DELIMITER)?;
            let value = if field.split(DEFAULT_DELIMITER).next()?.eq_ignore_ascii_case(ENABLE_KEY) {
                safe_enable(value.to_str().unwrap_or("invalid"))
            } else {
                ""
            };
            Some((key, value.to_owned()))
        })
        .collect()
}

pub(super) fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && !matches!(id, "." | "..") && !id.contains([':', '/', '\\']) && !id.chars().any(char::is_control)
}

fn project(
    view: View,
    mut config: Config,
    env: impl IntoIterator<Item = (OsString, OsString)>,
) -> S3Result<BTreeMap<String, Target>> {
    let (collection, domain, route, descriptors) = match view {
        View::Audit => (
            "auditTargets",
            TargetDomain::Audit,
            AUDIT_ROUTE_PREFIX,
            builtin_audit_target_admin_descriptors(),
        ),
        View::Notification { .. } => (
            "notificationTargets",
            TargetDomain::Notify,
            NOTIFY_ROUTE_PREFIX,
            builtin_notify_target_admin_descriptors(),
        ),
    };
    let env = directory_env(route, env);
    let mut seen = HashSet::new();
    let mut rows = BTreeMap::new();
    for descriptor in descriptors {
        let kind = descriptor.manifest().target_type;
        let subsystem = descriptor.admin_metadata().subsystem();
        if let Some(instances) = config.0.get_mut(subsystem) {
            for (id, settings) in instances {
                if !valid_id(id) {
                    return Err(s3_error!(ServiceUnavailable));
                }
                settings.0.retain(|kv| kv.key == ENABLE_KEY);
                let duplicate = settings.0.len() > 1;
                settings.0.truncate(1);
                if let Some(kv) = settings.0.first_mut() {
                    kv.value = if duplicate { "invalid" } else { safe_enable(&kv.value) }.to_owned();
                }
            }
        }

        let spec = TargetPluginInstanceCompatDescriptor {
            domain,
            plugin_id: descriptor.manifest().plugin_id,
            target_type: kind,
            subsystem,
            route_prefix: route,
            valid_fields: descriptor.valid_fields(),
        };
        for instance in normalize_target_plugin_instances_from_env(&config, &spec, env.iter().cloned()) {
            let id = instance.instance_id;
            if !valid_id(&id) || !seen.insert(normalized_endpoint_key(&id, kind)) {
                return Err(s3_error!(ServiceUnavailable));
            }
            let invalid = instance.effective_config.get(ENABLE_KEY) == "invalid";
            let arn = match &view {
                View::Audit => None,
                View::Notification { region } => {
                    let region = region.as_ref().ok_or_else(|| s3_error!(ServiceUnavailable))?;
                    Some(TargetID::new(id.clone(), kind.to_owned()).to_arn(region.as_str()).to_string())
                }
            };
            let hints = instance.source_hints;
            let source = match (hints.has_file_instance, hints.has_env_source()) {
                (true, true) => "MIXED",
                (true, false) => "CONFIG",
                (false, true) => "ENV",
                (false, false) => return Err(s3_error!(ServiceUnavailable)),
            };
            let state = if invalid {
                "ERROR"
            } else if instance.enabled {
                "UNKNOWN"
            } else {
                "DISABLED"
            };
            let key = format!("{kind}:{id}");
            let row = Target {
                name: format!("{collection}/{key}"),
                arn,
                kind,
                etag: None,
                settings: Settings {},
                state,
                enabled: instance.enabled,
                source,
                registered: false,
                last_error: invalid.then_some(Finding {
                    field: "enabled",
                    reason: "CONFIGURATION_INVALID",
                }),
            };
            rows.insert(key, row);
        }
    }
    Ok(rows)
}

#[cfg(test)]
pub(super) fn synthetic_online_directory(count: usize) -> BTreeMap<String, Target> {
    (0..count)
        .map(|i| {
            let id = format!("target-{i:03}");
            let key = format!("webhook:{id}");
            let target = Target {
                name: format!("notificationTargets/{key}"),
                arn: Some(TargetID::new(id, "webhook".to_owned()).to_arn("eu-west-2").to_string()),
                kind: "webhook",
                etag: None,
                settings: Settings {},
                state: "ONLINE",
                enabled: true,
                source: "CONFIG",
                registered: true,
                last_error: None,
            };
            (key, target)
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rustfs_config::audit::AUDIT_WEBHOOK_SUB_SYS;
    use rustfs_config::notify::{NOTIFY_KAFKA_SUB_SYS, NOTIFY_WEBHOOK_SUB_SYS};
    use rustfs_config::server_config::KVS;
    use rustfs_config::{WEBHOOK_AUTH_TOKEN, WEBHOOK_ENDPOINT};
    use rustfs_s3_types::S3ErrorCode;
    use serde_json::json;

    fn notifications() -> View {
        View::Notification {
            region: Some(Region::new("eu-west-2").unwrap()),
        }
    }

    fn add(config: &mut Config, provider: &str, id: &str, enabled: &str) {
        let mut settings = KVS::new();
        settings.insert(ENABLE_KEY.to_owned(), enabled.to_owned());
        settings.insert(WEBHOOK_AUTH_TOKEN.to_owned(), "must-not-leak-token".to_owned());
        settings.insert(WEBHOOK_ENDPOINT.to_owned(), "https://user:secret@private.invalid/path".to_owned());
        settings.insert("unrecognized_key".to_owned(), "private-pem".to_owned());
        config
            .0
            .entry(provider.to_owned())
            .or_default()
            .insert(id.to_owned(), settings);
    }

    #[test]
    fn directory_isolates_domains_providers_and_bad_instances() {
        let mut config = Config::new();
        add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, "good +%组", "yes");
        add(&mut config, NOTIFY_KAFKA_SUB_SYS, "good +%组", "off");
        add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, "bad", "raw-provider-failure");
        add(&mut config, AUDIT_WEBHOOK_SUB_SYS, "good +%组", "off");
        let rows = project(notifications(), config.clone(), []).unwrap();
        assert_eq!(rows.len(), 3);
        assert_eq!(
            serde_json::to_value(&rows["webhook:good +%组"]).unwrap(),
            json!({
                "name": "notificationTargets/webhook:good +%组",
                "arn": "arn:rustfs:sqs:eu-west-2:good +%组:webhook",
                "kind": "webhook", "source": "CONFIG", "settings": {}, "enabled": true, "state": "UNKNOWN"
            })
        );
        assert_eq!(rows["kafka:good +%组"].state, "DISABLED");
        assert_eq!(
            serde_json::to_value(&rows["webhook:bad"]).unwrap(),
            json!({
                "name": "notificationTargets/webhook:bad",
                "arn": "arn:rustfs:sqs:eu-west-2:bad:webhook",
                "kind": "webhook", "source": "CONFIG", "settings": {}, "enabled": false, "state": "ERROR",
                "lastError": {"field":"enabled", "reason":"CONFIGURATION_INVALID"}
            })
        );
        let audit = project(View::Audit, config, []).unwrap();
        assert_eq!(audit.len(), 1);
        assert_eq!(
            serde_json::to_value(&audit["webhook:good +%组"]).unwrap(),
            json!({
                "name": "auditTargets/webhook:good +%组",
                "kind": "webhook", "source": "CONFIG", "settings": {}, "enabled": false, "state": "DISABLED"
            })
        );
    }

    #[test]
    fn directory_resolves_overrides_without_exposing_environment_values() {
        let mut config = Config::new();
        add(&mut config, AUDIT_WEBHOOK_SUB_SYS, "override", "on");
        add(&mut config, AUDIT_WEBHOOK_SUB_SYS, "address", "on");
        let env = [
            ("RUSTFS_AUDIT_WEBHOOK_ENABLE_OVERRIDE", "false"),
            ("RUSTFS_AUDIT_WEBHOOK_ENDPOINT_ADDRESS", "https://secret.invalid/token"),
            ("RUSTFS_AUDIT_WEBHOOK_ENABLE_NEW", "ON"),
            ("RUSTFS_AUDIT_WEBHOOK_AUTH_TOKEN_NEW", "secret-from-env"),
            ("RUSTFS_AUDIT_WEBHOOK_ENABLE_BROKEN", "secret-error"),
            ("RUSTFS_AUDIT_WEBHOOK_ENDPOINT_INCOMPLETE", "invalid"),
            ("RUSTFS_NOTIFY_WEBHOOK_ENABLE_OTHER", "true"),
        ]
        .map(|(key, value)| (key.into(), value.into()));
        let rows = project(View::Audit, config, env).unwrap();
        assert_eq!(rows.len(), 4);
        assert_eq!(rows["webhook:override"].source, "MIXED");
        assert_eq!(rows["webhook:override"].state, "DISABLED");
        assert_eq!(rows["webhook:address"].source, "MIXED");
        assert_eq!(rows["webhook:new"].source, "ENV");
        assert!(rows["webhook:new"].enabled);
        assert_eq!(rows["webhook:broken"].state, "ERROR");
        assert!(!serde_json::to_string(&rows).unwrap().contains("secret"));
    }

    #[test]
    fn directory_honors_environment_defaults_and_rejects_duplicate_activation_flags() {
        let mut config = Config::new();
        let instances = config.0.entry(AUDIT_WEBHOOK_SUB_SYS.to_owned()).or_default();
        instances.insert("inherited".to_owned(), KVS::new());
        let mut duplicate = KVS::new();
        duplicate.insert(ENABLE_KEY.to_owned(), "on".to_owned());
        duplicate.0.push(duplicate.0[0].clone());
        duplicate.0[1].value = "off".to_owned();
        instances.insert("ambiguous".to_owned(), duplicate);
        let env = [("RUSTFS_AUDIT_WEBHOOK_ENABLE".into(), "true".into())];
        let rows = project(View::Audit, config, env).unwrap();
        assert_eq!(rows["webhook:inherited"].source, "MIXED");
        assert!(rows["webhook:inherited"].enabled);
        assert_eq!(rows["webhook:ambiguous"].state, "ERROR");
    }

    #[test]
    fn arn_view_requires_registered_target_id_and_type() {
        let mut config = Config::new();
        add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, "off", "false");
        let mut rows = project(notifications(), config.clone(), []).unwrap();
        retain_registered(&mut rows, None).unwrap();
        assert!(rows.is_empty());
        add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, "confirmed", "on");
        add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, "unconfirmed", "on");
        add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, "invalid", "malformed");
        let mut rows = project(notifications(), config, []).unwrap();
        assert_eq!(retain_registered(&mut rows, None).unwrap_err().code(), &S3ErrorCode::ServiceUnavailable);
        retain_registered(
            &mut rows,
            Some(vec![
                TargetID::new("confirmed".to_owned(), "webhook".to_owned()),
                TargetID::new("unconfirmed".to_owned(), "kafka".to_owned()),
                TargetID::new("off".to_owned(), "webhook".to_owned()),
                TargetID::new("invalid".to_owned(), "webhook".to_owned()),
            ]),
        )
        .unwrap();
        assert_eq!(rows.keys().collect::<Vec<_>>(), ["webhook:confirmed"]);
    }

    #[test]
    fn configured_notification_rows_are_never_selectable_without_online_evidence() {
        let mut config = Config::new();
        for (id, flag) in [("enabled", "on"), ("disabled", "off"), ("invalid", "invalid")] {
            add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, id, flag);
        }
        let targets = project(notifications(), config, []).unwrap();
        assert_eq!(targets.len(), 3);
        for row in targets.into_values() {
            assert!(TargetChoice::try_from(row).is_err());
        }
        let mut missing = synthetic_online_directory(1).pop_first().unwrap().1;
        missing.arn = None;
        assert!(TargetChoice::try_from(missing).is_err());
    }

    #[test]
    fn directory_rejects_missing_or_ambiguous_identities() {
        for invalid in ["", ".", "..", "   ", "a:b", "a/b", "a\\b", "a\0b"] {
            let mut config = Config::new();
            add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, invalid, "true");
            assert!(project(notifications(), config, []).is_err());
        }
        let mut config = Config::new();
        add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, "Case", "on");
        add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, "case", "off");
        assert!(project(notifications(), config, []).is_err());
    }

    proptest! {
        #[test]
        fn directory_masks_arbitrary_enable_values_and_preserves_valid_ids(
            raw in ".{0,128}",
            id in "[a-zA-Z0-9][-a-zA-Z0-9+%_]{0,64}",
        ) {
            let mut config = Config::new();
            add(&mut config, NOTIFY_WEBHOOK_SUB_SYS, &id, &raw);
            let rows = project(notifications(), config, []).unwrap();
            let row = &rows[&format!("webhook:{id}")];
            let expected = raw.parse::<EnableState>();
            prop_assert_eq!(row.enabled, expected.is_ok_and(EnableState::is_enabled));
            prop_assert_eq!(row.last_error.is_some(), expected.is_err());
            let arn = rustfs_targets::arn::ARN::parse(row.arn.as_deref().unwrap()).unwrap();
            prop_assert_eq!(arn.target_id.id, id);
            prop_assert_eq!(arn.target_id.name, "webhook");
            let settings = serde_json::to_value(&row.settings).unwrap();
            prop_assert!(settings.as_object().is_some_and(serde_json::Map::is_empty));
        }
    }
}
