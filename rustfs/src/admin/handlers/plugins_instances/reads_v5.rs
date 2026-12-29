// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Local built-in catalogs and authorized instance projections. Listing an instance
//! does not construct its target, probe the endpoint or authorize execution.

use super::{
    PluginContractDomain, TargetEndpointSource, TargetInstanceReadModel, collect_target_instances, map_instance_config,
    module_disabled_block_reason, plugin_instance_domain_context,
};
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::handlers::{
    admin_v5::single_node_deployment,
    bucket_settings_v5::authenticate_settings_request,
    cluster_v5::{self, detail},
    extensions,
    iam_directory_v5::{member, name},
    pagination_v5::{DirectoryPage, parse_query, valid_id},
    target_descriptor::RuntimeHealthStatus,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::{AppContext, app_context_from_envelope};
use crate::admin::storage_api::config::read_optional_admin_server_config;
use crate::admin::utils::owned_json_response;
use crate::server::refresh_persisted_module_switches_from;
use http::StatusCode;
use matchit::Params;
use rustfs_extension_schema::ExtensionSchema;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_targets::{TargetDomain, arn::TargetID, builtin_extension_schemas, builtin_target_extension_schemas};
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, sync::Arc};
use uuid::Uuid;
use zeroize::Zeroizing;

pub(in crate::admin::handlers) struct ListExtensionsV5Handler;
pub(in crate::admin::handlers) struct ListExtensionInstancesV5Handler;
pub(in crate::admin::handlers) struct ListPluginsV5Handler;
pub(in crate::admin::handlers) struct ListPluginInstancesV5Handler;
pub(in crate::admin::handlers) struct GetPluginInstanceV5Handler;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn invalid() -> S3Error {
    s3_error!(InvalidArgument, "invalid plugin directory selector")
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    filter: Option<String>,
    page_size: Option<String>,
    page_token: Option<String>,
}

#[derive(Serialize)]
enum Predicate {
    Domain(String),
    Service(String),
    Source(String),
    State(String),
}

impl Predicate {
    fn parse(raw: &str) -> S3Result<Self> {
        let (key, literal) = raw.split_once('=').ok_or_else(invalid)?;
        let value: String = serde_json::from_str(literal.trim()).map_err(|_| invalid())?;
        match key.trim() {
            "domain" if matches!(value.as_str(), "NOTIFY" | "AUDIT") => Ok(Self::Domain(value)),
            "service" if !value.is_empty() && value.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_') => {
                Ok(Self::Service(value))
            }
            "source" if matches!(value.as_str(), "CONFIG" | "ENV" | "MIXED" | "RUNTIME") => Ok(Self::Source(value)),
            "state" if matches!(value.as_str(), "DISABLED" | "UNKNOWN") => Ok(Self::State(value)),
            _ => Err(invalid()),
        }
    }

    fn matches(&self, instance: &TargetInstanceReadModel) -> bool {
        match self {
            Self::Domain(value) => {
                value
                    == match instance.domain {
                        TargetDomain::Audit => "AUDIT",
                        TargetDomain::Notify => "NOTIFY",
                    }
            }
            Self::Service(value) => value == &instance.service,
            Self::Source(value) => value == source(instance),
            Self::State(value) => value == state(instance),
        }
    }
}

fn selection(collection: &str, raw: Option<&str>) -> S3Result<(DirectoryPage, Option<Predicate>)> {
    let query: Query = parse_query(raw)?;
    let (filter, field) = match query.filter.as_deref() {
        Some(raw) if matches!(collection, "pluginInstances" | "extensionInstances") && !raw.trim_start().starts_with("name") => {
            (None, Some(Predicate::parse(raw)?))
        }
        other => (other, None),
    };
    Ok((
        DirectoryPage::new(collection, filter, false, query.page_size.as_deref(), query.page_token)?,
        field,
    ))
}

#[derive(Serialize)]
struct CatalogItem {
    name: String,
    version: String,
    capabilities: Vec<String>,
}

#[derive(Serialize)]
struct ExtensionInstance {
    name: String,
    extension: String,
    state: &'static str,
}

#[derive(Serialize)]
struct Tag {
    key: String,
    value: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
pub(super) struct PluginInstance {
    name: String,
    plugin: String,
    key_values: Vec<Tag>,
    state: &'static str,
    pub(super) etag: String,
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
enum Rows {
    Extensions(Vec<CatalogItem>),
    Plugins(Vec<CatalogItem>),
    ExtensionInstances(Vec<ExtensionInstance>),
    PluginInstances(Vec<PluginInstance>),
}

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct Page {
    #[serde(flatten)]
    rows: Rows,
    #[serde(skip_serializing_if = "Option::is_none")]
    next_page_token: Option<String>,
}

fn catalog_items(collection: &str, schemas: Vec<ExtensionSchema>) -> S3Result<BTreeMap<String, CatalogItem>> {
    let mut items = BTreeMap::new();
    for schema in schemas {
        let mut capabilities = schema.capabilities.iter().map(|c| c.as_str().to_owned()).collect::<Vec<_>>();
        capabilities.sort_unstable();
        let item = CatalogItem {
            name: name(collection, &schema.extension_id),
            version: schema.version,
            capabilities,
        };
        if items.insert(schema.extension_id, item).is_some() {
            return Err(unavailable());
        }
    }
    Ok(items)
}

async fn catalog_access(req: &AdminRequest) -> S3Result<Arc<AppContext>> {
    let app = cluster_v5::authorize(req, AdminAction::ServerInfoAdminAction).await?;
    if !single_node_deployment(&app.object_store()) {
        return Err(unavailable());
    }
    Ok(app)
}

#[async_trait::async_trait]
impl Operation for ListExtensionsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = catalog_access(&req).await?;
        if detail::requested(&req)? {
            detail::require_enabled(&req, detail::SNAPSHOT_METHODS)?;
            detail::require_enabled(&req, &["GetRuntimeCapabilities", "GetClusterSnapshot"])?;
            detail::require_snapshot_data_access(&req, &app).await?;
            let mut catalog = detail::running(&req, &app, async {
                extensions::build_extension_catalog_response()
                    .await
                    .map_err(|_| unavailable())
            })
            .await?;
            catalog.cluster_snapshot.path = detail::SNAPSHOT.into();
            catalog.runtime_capabilities.ops_diagnostics.runtime_capability_path = Some(detail::CAPABILITIES.into());
            catalog.runtime_capabilities.ops_profiler.runtime_capability_path = Some(detail::CAPABILITIES.into());
            return owned_json_response(StatusCode::OK, &catalog);
        }
        let (page, _) = selection("extensions", req.uri().query())?;
        let entries = catalog_items("extensions", builtin_extension_schemas())?;
        let (rows, next_page_token) = page.select(&req, "ListExtensions", &(), entries)?;
        owned_json_response(
            StatusCode::OK,
            &Page {
                rows: Rows::Extensions(rows),
                next_page_token,
            },
        )
    }
}

#[async_trait::async_trait]
impl Operation for ListPluginsV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        catalog_access(&req).await?;
        let (page, _) = selection("plugins", req.uri().query())?;
        let entries = catalog_items("plugins", builtin_target_extension_schemas())?;
        let (rows, next_page_token) = page.select(&req, "ListPlugins", &(), entries)?;
        owned_json_response(
            StatusCode::OK,
            &Page {
                rows: Rows::Plugins(rows),
                next_page_token,
            },
        )
    }
}

// Preserve the v4 directory gate. Resource and NotResource additionally apply
// to the same canonical instance ID for extension and plugin projections.
pub(in crate::admin::handlers) async fn require_target(req: &AdminRequest, id: &str) -> S3Result<()> {
    require_action(req, id, AdminAction::GetBucketTargetAction).await
}

pub(in crate::admin::handlers) async fn require_action(req: &AdminRequest, id: &str, action: AdminAction) -> S3Result<()> {
    let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
    let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
    authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        caller,
        info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
        vec![Action::AdminAction(action)],
        AdminResourceScope::bucket(id),
    )
    .await
}

async fn instance_access(req: &mut AdminRequest) -> S3Result<Arc<AppContext>> {
    let store = authenticate_settings_request(req).await?;
    require_target(req, "").await?;
    let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
    if !Arc::ptr_eq(&store, &app.object_store()) || !single_node_deployment(&store) {
        return Err(unavailable());
    }
    Ok(app)
}

fn source(instance: &TargetInstanceReadModel) -> &'static str {
    match instance.source {
        TargetEndpointSource::Config => "CONFIG",
        TargetEndpointSource::Env => "ENV",
        TargetEndpointSource::Mixed => "MIXED",
        TargetEndpointSource::Runtime => "RUNTIME",
    }
}

fn state(instance: &TargetInstanceReadModel) -> &'static str {
    if instance.enabled { "UNKNOWN" } else { "DISABLED" }
}

pub(super) fn instance_domain(id: &str) -> Option<PluginContractDomain> {
    let mut parts = id.rsplitn(3, ':');
    parts.next().filter(|id| valid_id(id))?;
    let domain = parts.next()?;
    parts.next().filter(|id| valid_id(id))?;
    match domain {
        "audit" => Some(PluginContractDomain::Audit),
        "notify" => Some(PluginContractDomain::Notify),
        _ => None,
    }
}

// Only inspect runtime registrations. The v4 health snapshot actively probes
// targets and can make a single directory read contact every destination.
pub(super) async fn registrations(app: &AppContext, domain: PluginContractDomain) -> Vec<TargetID> {
    if module_disabled_block_reason(domain, "listing plugin instances").is_some() {
        return Vec::new();
    }
    match domain {
        PluginContractDomain::Notify => app.notify().registered_targets().await.unwrap_or_default(),
        PluginContractDomain::Audit => match rustfs_audit::audit_system() {
            Some(system) => system
                .get_target_values()
                .await
                .into_iter()
                .map(|target| target.id())
                .collect(),
            None => Vec::new(),
        },
    }
}

struct Snapshot {
    generation: Option<Uuid>,
    instances: BTreeMap<String, TargetInstanceReadModel>,
}

impl Snapshot {
    async fn read(req: &AdminRequest, app: &AppContext, detail: Option<&str>, filter: Option<&Predicate>) -> S3Result<Self> {
        refresh_persisted_module_switches_from(app.object_store())
            .await
            .map_err(|_| unavailable())?;
        let persisted = read_optional_admin_server_config(app.object_store())
            .await
            .map_err(|_| unavailable())?;
        let (config, generation) = persisted.map(|s| (s.config, s.generation)).unwrap_or_default();
        let mut instances = BTreeMap::new();
        for domain in [PluginContractDomain::Notify, PluginContractDomain::Audit] {
            if detail.is_some_and(|id| instance_domain(id) != Some(domain)) {
                continue;
            }
            let context = plugin_instance_domain_context(domain);
            let runtime = registrations(app, domain)
                .await
                .into_iter()
                .map(|id| {
                    (
                        (id.id, id.name),
                        RuntimeHealthStatus {
                            status: "unknown".to_owned(),
                            state: "unknown".to_owned(),
                            reason: String::new(),
                        },
                    )
                })
                .collect();
            let rows =
                collect_target_instances(context.specs, context.route_prefix, &config, runtime).map_err(|_| unavailable())?;
            for instance in rows {
                // A runtime-only custom target has no built-in schema or redaction policy.
                if !context
                    .specs
                    .iter()
                    .any(|spec| spec.service == instance.service && spec.subsystem == instance.subsystem)
                {
                    continue;
                }
                let id = &instance.canonical_id;
                if detail.is_some_and(|wanted| wanted != id) || filter.is_some_and(|filter| !filter.matches(&instance)) {
                    continue;
                }
                if detail.is_none() {
                    match require_target(req, id).await {
                        Err(e) if e.code() == &S3ErrorCode::AccessDenied => continue,
                        result => result?,
                    }
                }
                if instance_domain(id) != Some(domain) || instances.insert(id.clone(), instance).is_some() {
                    return Err(unavailable());
                }
            }
        }
        if !app_context_from_envelope(req.envelope()).is_some_and(|current| std::ptr::eq(current.as_ref(), app)) {
            return Err(unavailable());
        }
        Ok(Self { generation, instances })
    }
}

impl From<TargetInstanceReadModel> for ExtensionInstance {
    fn from(instance: TargetInstanceReadModel) -> Self {
        Self {
            name: name("extensionInstances", &instance.canonical_id),
            extension: name("extensions", &instance.plugin_id),
            state: state(&instance),
        }
    }
}

pub(in crate::admin::handlers) fn revision_key(app: &AppContext) -> S3Result<Zeroizing<Vec<u8>>> {
    let root = app.action_credentials().get().ok_or_else(unavailable)?;
    let key = Zeroizing::new(root.secret_key.into_bytes());
    if key.is_empty() {
        return Err(unavailable());
    }
    Ok(key)
}

pub(in crate::admin::handlers) fn public_value(value: &str) -> bool {
    !url::Url::parse(value)
        .is_ok_and(|u| !u.username().is_empty() || u.password().is_some() || u.query().is_some() || u.fragment().is_some())
}

impl PluginInstance {
    pub(super) fn project(mut instance: TargetInstanceReadModel, generation: Option<Uuid>, key: &[u8]) -> S3Result<Self> {
        let context = plugin_instance_domain_context(instance.domain.into());
        let spec = context
            .specs
            .iter()
            .find(|spec| spec.subsystem == instance.subsystem && spec.service == instance.service)
            .ok_or_else(unavailable)?;
        // Effective environment settings can change with no server-config
        // generation. Bind both, without publishing a digest of a bare secret.
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| unavailable())?;
        mac.update(b"rustfs.admin.v5.plugin-instance.v1\0");
        mac.update(generation.unwrap_or_default().as_bytes());
        mac.update(&[u8::from(instance.enabled), u8::from(instance.has_env_default)]);
        mac.update(source(&instance).as_bytes());
        instance.config.0.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        for field in std::iter::once(instance.canonical_id.as_str())
            .chain(instance.config.0.iter().flat_map(|kv| [kv.key.as_str(), kv.value.as_str()]))
        {
            mac.update(&(field.len() as u64).to_be_bytes());
            mac.update(field.as_bytes());
        }
        let state = state(&instance);
        let etag = format!("\"{}\"", faster_hex::hex_string(&mac.finalize().into_bytes()));
        let mut key_values = map_instance_config(instance.config, spec.secret_fields)
            .into_iter()
            .filter(|(key, _)| spec.valid_keys.contains(&key.as_str()))
            .filter(|(_, value)| public_value(value))
            .map(|(key, value)| Tag { key, value })
            .collect::<Vec<_>>();
        key_values.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        Ok(Self {
            name: name("pluginInstances", &instance.canonical_id),
            plugin: name("plugins", &instance.plugin_id),
            key_values,
            state,
            etag,
        })
    }
}

#[async_trait::async_trait]
impl Operation for ListExtensionInstancesV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = instance_access(&mut req).await?;
        let (page, filter) = selection("extensionInstances", req.uri().query())?;
        let snapshot = Snapshot::read(&req, &app, None, filter.as_ref()).await?;
        let entries = snapshot
            .instances
            .into_iter()
            .map(|(id, row)| (id, ExtensionInstance::from(row)))
            .collect();
        let (rows, next_page_token) = page.select(&req, "ListExtensionInstances", &filter, entries)?;
        owned_json_response(
            StatusCode::OK,
            &Page {
                rows: Rows::ExtensionInstances(rows),
                next_page_token,
            },
        )
    }
}

#[async_trait::async_trait]
impl Operation for ListPluginInstancesV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = instance_access(&mut req).await?;
        let (page, filter) = selection("pluginInstances", req.uri().query())?;
        let snapshot = Snapshot::read(&req, &app, None, filter.as_ref()).await?;
        let key = revision_key(&app)?;
        let entries = snapshot
            .instances
            .into_iter()
            .map(|(id, row)| Ok((id, PluginInstance::project(row, snapshot.generation, &key)?)))
            .collect::<S3Result<_>>()?;
        let (rows, next_page_token) = page.select(&req, "ListPluginInstances", &filter, entries)?;
        owned_json_response(
            StatusCode::OK,
            &Page {
                rows: Rows::PluginInstances(rows),
                next_page_token,
            },
        )
    }
}

#[async_trait::async_trait]
impl Operation for GetPluginInstanceV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = instance_access(&mut req).await?;
        let id = member(&req, "pluginInstances")?;
        if instance_domain(&id).is_none() {
            return Err(invalid());
        }
        require_target(&req, &id).await?;
        let mut snapshot = Snapshot::read(&req, &app, Some(&id), None).await?;
        let row = snapshot.instances.remove(&id).ok_or_else(|| s3_error!(NoSuchResource))?;
        owned_json_response(StatusCode::OK, &PluginInstance::project(row, snapshot.generation, &revision_key(&app)?)?)
    }
}

#[cfg(test)]
mod tests;
