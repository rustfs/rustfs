// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Read the durable configuration, never environment overrides or a fallback
//! runtime snapshot. Schema metadata controls which keys may leave the server.
use super::*;
use crate::admin::handlers::{
    cluster_v5,
    iam_directory_v5::member,
    pagination_v5::valid_id,
    plugins_instances::{
        config_target_spec,
        reads_v5::{public_value, revision_key},
    },
};
use crate::admin::runtime_sources::AppContext;
use crate::admin::service::config::is_dynamic_config_subsystem;
use crate::admin::storage_api::config::{init_admin_config_defaults, read_optional_admin_server_config};
use crate::admin::utils::owned_json_response;
use rustfs_s3_types::s3_error;
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac};
use std::collections::BTreeMap;
use std::sync::Arc;

mod history;
pub(in crate::admin::handlers) use history::ListConfigRevisionsV5Handler;
pub(in crate::admin::handlers) struct GetConfigSectionV5Handler;
pub(in crate::admin::handlers) struct GetConfigSchemaV5Handler;

pub(super) fn invalid() -> S3Error {
    s3_error!(InvalidArgument, "invalid configuration selector")
}
pub(super) fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable, "configuration unavailable")
}
pub(super) fn missing() -> S3Error {
    s3_error!(NoSuchKey, "configuration resource not found")
}

async fn authorize(req: &AdminRequest, list: bool) -> S3Result<Arc<AppContext>> {
    if req.method() != Method::GET {
        return Err(s3_error!(MethodNotAllowed));
    }
    if !req.body_is_known_empty() || (!list && req.uri().query().is_some()) {
        return Err(invalid());
    }
    if req.credentials().is_none() {
        return Err(s3_error!(AccessDenied));
    }
    cluster_v5::authorize(req, AdminAction::ConfigUpdateAdminAction).await
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Field {
    pub(super) key: String,
    #[serde(rename = "type")]
    pub(super) kind: &'static str,
    pub(super) sensitive: bool,
    restart_required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub(super) choices: Option<Vec<&'static str>>,
}

impl Field {
    pub(super) fn is_public_value(&self, value: &str) -> bool {
        // Legacy KV entries can contain malformed URLs. A parse failure must
        // not turn embedded userinfo or a query string into a public setting.
        let private_url = (matches!(self.kind, "url" | "uri") || value.contains("://")) && value.contains(['@', '?', '#']);
        !private_url && public_value(value)
    }
}

#[derive(Serialize)]
pub(super) struct Schema {
    name: String,
    pub(super) fields: Vec<Field>,
}

pub(super) fn defaults() -> S3Result<&'static HashMap<String, KVS>> {
    if DEFAULT_KVS.get().is_none() {
        init_admin_config_defaults();
    }
    DEFAULT_KVS.get().ok_or_else(unavailable)
}

pub(super) fn schema(subsystem: &str) -> S3Result<Schema> {
    let kvs = defaults()?.get(subsystem).ok_or_else(missing)?;
    let help = lookup_help_subsystem(subsystem);
    let target = config_target_spec(subsystem);
    if help.is_none() && target.is_none() {
        return Err(missing());
    }
    let mut keys = kvs.0.iter().map(|kv| kv.key.as_str()).collect::<BTreeSet<_>>();
    keys.insert(COMMENT_KEY);
    if let Some(help) = help {
        keys.extend(help.keys.iter().map(|field| field.key));
        if help.multiple_targets {
            keys.insert(ENABLE_KEY);
        }
    }
    if let Some(spec) = target {
        keys.extend(spec.valid_keys.iter().copied());
    }
    let restart_required = !is_dynamic_config_subsystem(subsystem);
    let fields = keys
        .into_iter()
        .map(|key| {
            let hint = help
                .and_then(|entry| entry.keys.iter().find(|item| item.key == key))
                .map(|item| item.type_name);
            let (kind, choices) = match (key, hint) {
                (ENABLE_KEY, _) | (_, Some("on|off")) => ("string", Some(vec!["on", "off"])),
                (_, Some(options @ "fastest|fast|default|slow|slowest")) => ("string", Some(options.split('|').collect())),
                (_, Some(kind)) => (kind, None),
                _ => ("string", None),
            };
            Field {
                key: key.to_owned(),
                kind,
                choices,
                sensitive: is_sensitive_config_key(subsystem, key)
                    || target.is_some_and(|spec| spec.secret_fields.iter().any(|secret| secret.eq_ignore_ascii_case(key))),
                restart_required,
            }
        })
        .collect();
    Ok(Schema {
        name: format!("configSchemas/{subsystem}"),
        fields,
    })
}

pub(super) fn selector(id: &str) -> S3Result<(&str, &str)> {
    let Some((subsystem, target)) = id.split_once(':') else {
        return valid_id(id).then_some((id, DEFAULT_DELIMITER)).ok_or_else(invalid);
    };
    if !valid_id(subsystem)
        || !valid_id(target)
        || target.chars().any(char::is_whitespace)
        || matches!(target, "default" | DEFAULT_DELIMITER)
        || !lookup_help_subsystem(subsystem).is_some_and(|help| help.multiple_targets) && config_target_spec(subsystem).is_none()
    {
        return Err(invalid());
    }
    Ok((subsystem, target))
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct Section<'a> {
    name: String,
    values: BTreeMap<&'a str, &'a str>,
    secret_keys: Vec<&'a str>,
    pub(super) etag: String,
}

pub(super) fn section<'a>(
    id: &str,
    kvs: &'a KVS,
    schema: &Schema,
    deployment: Uuid,
    generation: Option<Uuid>,
    key: &[u8],
) -> S3Result<Section<'a>> {
    // Include hidden and unknown fields in the revision fence. Never expose
    // a bare hash of low-entropy configuration secrets.
    let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| unavailable())?;
    mac.update(b"rustfs.admin.v5.config-section.v1\0");
    mac.update(deployment.as_bytes());
    mac.update(generation.unwrap_or_default().as_bytes());
    mac.update(&(id.len() as u64).to_be_bytes());
    mac.update(id.as_bytes());
    let mut entries = BTreeMap::new();
    for kv in &kvs.0 {
        if entries.insert(kv.key.as_str(), kv).is_some() {
            return Err(unavailable());
        }
    }
    let mut values = BTreeMap::new();
    let mut secret_keys = Vec::new();
    for (name, kv) in entries {
        for field in [name, kv.value.as_str()] {
            mac.update(&(field.len() as u64).to_be_bytes());
            mac.update(field.as_bytes());
        }
        mac.update(&[u8::from(kv.hidden_if_empty)]);
        let Ok(index) = schema.fields.binary_search_by(|f| f.key.as_str().cmp(name)) else { continue };
        let field = &schema.fields[index];
        if field.sensitive || kv.hidden_if_empty || !field.is_public_value(&kv.value) {
            if !kv.value.trim().is_empty() {
                secret_keys.push(name);
            }
        } else {
            values.insert(name, kv.value.as_str());
        }
    }
    Ok(Section {
        name: format!("configSections/{id}"),
        values,
        secret_keys,
        etag: format!("\"{}\"", faster_hex::hex_string(&mac.finalize().into_bytes())),
    })
}

#[async_trait::async_trait]
impl Operation for GetConfigSchemaV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        authorize(&req, false).await?;
        let subsystem = member(&req, "configSchemas")?;
        owned_json_response(StatusCode::OK, &schema(&subsystem)?)
    }
}

#[async_trait::async_trait]
impl Operation for GetConfigSectionV5Handler {
    async fn call(&self, req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&req, false).await?;
        let id = member(&req, "configSections")?;
        let (subsystem, target) = selector(&id)?;
        let schema = schema(subsystem)?;
        let store = app.object_store();
        let persisted = read_optional_admin_server_config(store.clone())
            .await
            .map_err(|_| unavailable())?;
        let (config, generation) = persisted.map(|row| (row.config, row.generation)).unwrap_or_default();
        let kvs = config
            .0
            .get(subsystem)
            .and_then(|section| section.get(target))
            .ok_or_else(missing)?;
        let response = section(&id, kvs, &schema, store.id, generation, &revision_key(&app)?)?;
        owned_json_response(StatusCode::OK, &response)
    }
}

#[cfg(test)]
mod tests;
