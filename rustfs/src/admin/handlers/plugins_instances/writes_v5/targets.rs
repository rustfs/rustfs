// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Typed audit and notification resources share the plugin's authorization,
//! credential checks, server-config transaction and durable request receipts.

use super::super::{PluginContractDomain, TargetInstanceReadModel, plugin_instance_domain_context};
use super::request::{CreateBody, Tag, member_id};
use super::{
    AdminRequest, AdminResponse, AppContext, Arc, DeleteQuery, Edit, KeyValue, MAX_ADMIN_REQUEST_BODY_SIZE, Method, Operation,
    Params, S3Result, Target, UpdateQuery, Value, authorize, execute, invalid, parse_query, read_json_body_with_validated_query,
    unavailable,
};
use crate::admin::handlers::{
    admin_v5::{etag_mismatch, valid_etag},
    bucket_settings_v5::present_request_id,
    target_descriptor::canonical_target_instance_id,
    target_directory_v5::{self, valid_id},
};
use rustfs_s3_types::s3_error;
use rustfs_targets::{TargetDomain, arn::TargetID, builtin_target_marketplace_manifest};
use serde::{
    Deserialize,
    de::{MapAccess, Visitor},
};
use uuid::Uuid;

#[cfg(test)]
mod tests;

#[derive(Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
struct CreateTargetQuery {
    target_id: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

// Preserve duplicate settings until the shared provider-field validator can
// reject them. A generic JSON object would collapse an earlier value.
struct Settings(Vec<Tag>);

impl<'de> Deserialize<'de> for Settings {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct Entries;
        impl<'input> Visitor<'input> for Entries {
            type Value = Settings;
            fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                fmt.write_str("an object of provider setting names and string values")
            }
            fn visit_map<A: MapAccess<'input>>(self, mut map: A) -> Result<Settings, A::Error> {
                let mut entries = Vec::new();
                while let Some((key, value)) = map.next_entry()? {
                    entries.push(Tag(KeyValue { key, value }));
                }
                Ok(Settings(entries))
            }
        }
        de.deserialize_map(Entries)
    }
}

fn present<'de, D: serde::Deserializer<'de>, T: Deserialize<'de>>(de: D) -> Result<Option<T>, D::Error> {
    T::deserialize(de).map(Some)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Create {
    kind: String,
    settings: Settings,
    #[serde(default, deserialize_with = "present")]
    credentials: Option<Vec<Tag>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    name: String,
    etag: String,
    #[serde(default, deserialize_with = "present")]
    settings: Option<Settings>,
    #[serde(default, deserialize_with = "present")]
    credentials: Option<Vec<Tag>>,
    #[serde(default, deserialize_with = "present")]
    enabled: Option<bool>,
}

fn collection(domain: TargetDomain) -> &'static str {
    match domain {
        TargetDomain::Audit => "auditTargets",
        TargetDomain::Notify => "notificationTargets",
    }
}

pub(super) struct Resource {
    pub(super) name: String,
    domain: TargetDomain,
    kind: &'static str,
    arn: Option<String>,
}

impl Resource {
    pub(super) fn method(&self, edit: &Edit) -> &'static str {
        match (self.domain, edit) {
            (TargetDomain::Audit, Edit::Create(_)) => "CreateAuditTarget",
            (TargetDomain::Audit, Edit::Update(..)) => "UpdateAuditTarget",
            (TargetDomain::Audit, Edit::Delete(_)) => "DeleteAuditTarget",
            (TargetDomain::Notify, Edit::Create(_)) => "CreateNotificationTarget",
            (TargetDomain::Notify, Edit::Update(..)) => "UpdateNotificationTarget",
            (TargetDomain::Notify, Edit::Delete(_)) => "DeleteNotificationTarget",
        }
    }

    pub(super) fn revision(&self, row: &TargetInstanceReadModel, generation: Option<Uuid>) -> S3Result<String> {
        if self.name != format!("{}/{}:{}", collection(row.domain), row.service, row.account_id) {
            return Err(etag_mismatch());
        }
        Ok(target_directory_v5::revision(&self.name, generation, "CONFIG", row.enabled))
    }

    pub(super) fn response(&self, enabled: bool, generation: Uuid) -> S3Result<Value> {
        let target = target_directory_v5::Target::persisted(self.name.clone(), self.kind, self.arn.clone(), enabled, generation);
        serde_json::to_value(target).map_err(|_| unavailable())
    }
}

fn identity(domain: TargetDomain, key: &str) -> S3Result<(&'static str, &str, String)> {
    let (kind, account) = key.split_once(':').ok_or_else(invalid)?;
    if !valid_id(kind) || !valid_id(account) || account == rustfs_config::DEFAULT_DELIMITER || account.trim() != account {
        return Err(invalid());
    }
    let context = plugin_instance_domain_context(PluginContractDomain::from(domain));
    let spec = context.specs.iter().find(|spec| spec.service == kind).ok_or_else(invalid)?;
    let manifest = builtin_target_marketplace_manifest(spec.service);
    Ok((spec.service, account, canonical_target_instance_id(manifest.plugin_id, domain, account)))
}

async fn resolve(req: &AdminRequest, app: &AppContext, domain: TargetDomain, key: &str) -> S3Result<Target> {
    let (kind, account, id) = identity(domain, key)?;
    let mut target = Target::authorized(req, id).await?;
    let arn = match domain {
        TargetDomain::Audit => None,
        TargetDomain::Notify => {
            let region = app
                .region()
                .get()
                .or_else(|| req.region()?.parse().ok())
                .ok_or_else(unavailable)?;
            Some(
                TargetID::new(account.to_owned(), kind.to_owned())
                    .to_arn(region.as_str())
                    .to_string(),
            )
        }
    };
    target.resource = Some(Resource {
        domain,
        name: format!("{}/{key}", collection(domain)),
        kind,
        arn,
    });
    Ok(target)
}

impl Target {
    fn create_target(&self, body: Create) -> S3Result<Edit> {
        let resource = self.resource.as_ref().ok_or_else(invalid)?;
        if body.kind != resource.kind
            || resource.name.rsplit_once(':').map(|(_, id)| id) != Some(self.resolved.target_name.as_str())
        {
            return Err(invalid());
        }
        let manifest = builtin_target_marketplace_manifest(resource.kind);
        self.create(CreateBody {
            plugin: format!("plugins/{}", manifest.plugin_id),
            key_values: body.settings.0,
            secrets: body.credentials,
        })
    }

    fn update_target(&self, mask: &str, mut body: Update) -> S3Result<Edit> {
        let resource = self.resource.as_ref().ok_or_else(invalid)?;
        if body.name != resource.name || !valid_etag(&body.etag) {
            return Err(invalid());
        }
        let mut settings = None;
        let mut credentials = None;
        let mut enabled = None;
        for key in mask.split(',') {
            match key {
                "settings" => settings = Some(body.settings.take().ok_or_else(invalid)?.0),
                "credentials" => credentials = Some(body.credentials.take().ok_or_else(invalid)?),
                "enabled" => enabled = Some(body.enabled.take().ok_or_else(invalid)?),
                _ => return Err(invalid()),
            }
        }
        if body.settings.is_some() || body.credentials.is_some() || body.enabled.is_some() {
            return Err(invalid());
        }
        let mut fields = if settings.is_none() && credentials.is_none() {
            Vec::new()
        } else {
            self.fields(settings, credentials)?
        };
        if let Some(enabled) = enabled {
            fields.push(KeyValue {
                key: rustfs_config::ENABLE_KEY.to_owned(),
                value: if enabled { "on" } else { "off" }.to_owned(),
            });
        }
        Ok(Edit::Update(body.etag, fields))
    }
}

async fn create(mut req: AdminRequest, app: Arc<AppContext>, domain: TargetDomain) -> S3Result<AdminResponse> {
    let query: CreateTargetQuery = parse_query(req.uri().query())?;
    let target = resolve(&req, &app, domain, &query.target_id).await?;
    let body = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
    let edit = target.create_target(body)?;
    execute(req, app, target, edit, query.request_id).await
}

async fn update(mut req: AdminRequest, app: Arc<AppContext>, domain: TargetDomain) -> S3Result<AdminResponse> {
    let query: UpdateQuery = parse_query(req.uri().query())?;
    let key = member_id(req.uri().path(), collection(domain))?;
    let target = resolve(&req, &app, domain, &key).await?;
    let body = read_json_body_with_validated_query(&mut req, MAX_ADMIN_REQUEST_BODY_SIZE).await?;
    let edit = target.update_target(&query.update_mask, body)?;
    execute(req, app, target, edit, query.request_id).await
}

async fn delete(req: AdminRequest, app: Arc<AppContext>, domain: TargetDomain) -> S3Result<AdminResponse> {
    if req.method() != Method::DELETE || !req.body_is_known_empty() {
        return Err(s3_error!(InvalidRequest));
    }
    let query: DeleteQuery = parse_query(req.uri().query())?;
    let key = member_id(req.uri().path(), collection(domain))?;
    let target = resolve(&req, &app, domain, &key).await?;
    let edit = Edit::delete(query.etag)?;
    execute(req, app, target, edit, query.request_id).await
}

pub(in crate::admin::handlers) struct CreateAuditTargetV5Handler;

#[async_trait::async_trait]
impl Operation for CreateAuditTargetV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        create(req, app, TargetDomain::Audit).await
    }
}

pub(in crate::admin::handlers) struct UpdateAuditTargetV5Handler;

#[async_trait::async_trait]
impl Operation for UpdateAuditTargetV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        update(req, app, TargetDomain::Audit).await
    }
}

pub(in crate::admin::handlers) struct DeleteAuditTargetV5Handler;

#[async_trait::async_trait]
impl Operation for DeleteAuditTargetV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        delete(req, app, TargetDomain::Audit).await
    }
}

pub(in crate::admin::handlers) struct CreateNotificationTargetV5Handler;

#[async_trait::async_trait]
impl Operation for CreateNotificationTargetV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        create(req, app, TargetDomain::Notify).await
    }
}

pub(in crate::admin::handlers) struct UpdateNotificationTargetV5Handler;

#[async_trait::async_trait]
impl Operation for UpdateNotificationTargetV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        update(req, app, TargetDomain::Notify).await
    }
}

pub(in crate::admin::handlers) struct DeleteNotificationTargetV5Handler;

#[async_trait::async_trait]
impl Operation for DeleteNotificationTargetV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let app = authorize(&mut req).await?;
        delete(req, app, TargetDomain::Notify).await
    }
}
