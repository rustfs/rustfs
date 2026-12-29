// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::super::{
    PluginContractDomain, REDACTED_SECRET_VALUE,
    reads_v5::{instance_domain, public_value},
    resolve_plugin_instance_target,
};
use super::{AdminAction, AdminRequest, Edit, KeyValue, S3Result, Target, invalid, require_action, unavailable};
use crate::admin::handlers::{
    admin_v5::valid_etag, bucket_settings_v5::present_request_id, pagination_v5::valid_escapes,
    target_descriptor::canonical_target_instance_id,
};
use percent_encoding::percent_decode_str;
use rustfs_targets::{
    SUPPORTED_PLUGIN_API_COMPATIBILITY_VERSION, TargetDomain, TargetPluginPackaging, builtin_target_extension_schemas,
    builtin_target_marketplace_manifest,
};
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac};
use serde::Deserialize;
use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct CreateQuery {
    pub instance_id: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct UpdateQuery {
    pub update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct DeleteQuery {
    pub etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

// A Tag is an object. Serde's derived struct deserializer also accepts
// positional arrays, which have no field names for the caller to sign.
pub(super) struct Tag(pub(super) KeyValue);

impl<'de> Deserialize<'de> for Tag {
    fn deserialize<D: serde::Deserializer<'de>>(de: D) -> Result<Self, D::Error> {
        struct NamedTag;
        impl<'input> Visitor<'input> for NamedTag {
            type Value = Tag;
            fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                fmt.write_str("a key/value object")
            }
            fn visit_map<A: MapAccess<'input>>(self, map: A) -> Result<Tag, A::Error> {
                KeyValue::deserialize(MapAccessDeserializer::new(map)).map(Tag)
            }
        }
        de.deserialize_map(NamedTag)
    }
}

fn present_tags<'de, D: serde::Deserializer<'de>>(de: D) -> Result<Option<Vec<Tag>>, D::Error> {
    Vec::deserialize(de).map(Some)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct CreateBody {
    pub(super) plugin: String,
    pub(super) key_values: Vec<Tag>,
    #[serde(default, deserialize_with = "present_tags")]
    pub(super) secrets: Option<Vec<Tag>>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct UpdateBody {
    name: String,
    etag: String,
    #[serde(default, deserialize_with = "present_tags")]
    key_values: Option<Vec<Tag>>,
    #[serde(default, deserialize_with = "present_tags")]
    secrets: Option<Vec<Tag>>,
}

pub(super) fn path_id(path: &str) -> S3Result<String> {
    member_id(path, "pluginInstances")
}

pub(super) fn member_id(path: &str, collection: &str) -> S3Result<String> {
    let raw = path
        .strip_prefix("/rustfs/admin/v5/")
        .and_then(|tail| tail.strip_prefix(collection))
        .and_then(|tail| tail.strip_prefix('/'))
        .filter(|id| valid_escapes(id))
        .ok_or_else(invalid)?;
    let id = percent_decode_str(raw).decode_utf8().map_err(|_| invalid())?;
    Ok(id.into_owned())
}

impl Target {
    pub(super) fn resolve(id: String) -> S3Result<Self> {
        let domain = match instance_domain(&id).ok_or_else(invalid)? {
            PluginContractDomain::Notify => TargetDomain::Notify,
            PluginContractDomain::Audit => TargetDomain::Audit,
        };
        let resolved = resolve_plugin_instance_target(&id).map_err(|_| invalid())?;
        let manifest = builtin_target_marketplace_manifest(resolved.target_spec.service);
        if resolved.target_name == rustfs_config::DEFAULT_DELIMITER
            || canonical_target_instance_id(manifest.plugin_id, domain, &resolved.target_name) != id
            || !manifest.supported_domains.contains(&domain)
        {
            return Err(invalid());
        }
        Ok(Self {
            id,
            resolved,
            resource: None,
        })
    }

    pub(super) async fn authorized(req: &AdminRequest, id: String) -> S3Result<Self> {
        let target = Self::resolve(id)?;
        require_action(req, &target.id, AdminAction::SetBucketTargetAction).await?;
        Ok(target)
    }

    pub(super) fn fields(&self, values: Option<Vec<Tag>>, secrets: Option<Vec<Tag>>) -> S3Result<Vec<KeyValue>> {
        let spec = &self.resolved.target_spec;
        let mut fields = Vec::new();
        for (secret, selection) in [(false, values), (true, secrets)] {
            let Some(tags) = selection else { continue };
            if tags.is_empty() {
                return Err(invalid());
            }
            for Tag(field) in tags {
                let key = field.key.as_str();
                let declared_secret = spec.secret_fields.contains(&key);
                // Preserve the existing redacted read/edit round trip. Actual
                // credentials must be supplied in the write-only selection.
                let masked = field.value == REDACTED_SECRET_VALUE;
                if !spec.valid_keys.contains(&key)
                    || key == rustfs_config::ENABLE_KEY
                    || (!declared_secret && (secret || masked || !public_value(&field.value)))
                    || (declared_secret && !secret && !masked)
                {
                    return Err(invalid());
                }
                fields.push(field);
            }
        }
        fields.sort_unstable_by(|a, b| a.key.cmp(&b.key));
        if fields.is_empty() || fields.windows(2).any(|items| items[0].key == items[1].key) {
            return Err(invalid());
        }
        Ok(fields)
    }

    pub(super) fn create(&self, body: CreateBody) -> S3Result<Edit> {
        let manifest = builtin_target_marketplace_manifest(self.resolved.target_spec.service);
        if body.plugin != format!("plugins/{}", manifest.plugin_id) {
            return Err(invalid());
        }
        let installed = builtin_target_extension_schemas();
        rustfs_extension_schema::validate_extension_schemas(&installed).map_err(|_| unavailable())?;
        if manifest.packaging != TargetPluginPackaging::Builtin
            || !installed.iter().any(|schema| {
                schema.extension_id == manifest.plugin_id
                    && schema.version == manifest.version
                    && schema.runtime.api_version == SUPPORTED_PLUGIN_API_COMPATIBILITY_VERSION
            })
        {
            return Err(super::blocked());
        }
        // Some plugins, including AMQP, declare the address itself secret.
        let public = (!body.key_values.is_empty()).then_some(body.key_values);
        let fields = self.fields(public, body.secrets)?;
        if fields.iter().any(|field| field.value == REDACTED_SECRET_VALUE) {
            return Err(invalid());
        }
        Ok(Edit::Create(fields))
    }

    pub(super) fn update(&self, mask: &str, body: UpdateBody) -> S3Result<Edit> {
        let matches_mask = match mask {
            "keyValues" => body.key_values.is_some() && body.secrets.is_none(),
            "secrets" => body.secrets.is_some() && body.key_values.is_none(),
            "keyValues,secrets" | "secrets,keyValues" => body.key_values.is_some() && body.secrets.is_some(),
            _ => false,
        };
        if !matches_mask || !valid_etag(&body.etag) || body.name != format!("pluginInstances/{}", self.id) {
            return Err(invalid());
        }
        Ok(Edit::Update(body.etag, self.fields(body.key_values, body.secrets)?))
    }
}

impl Edit {
    pub(super) fn method(&self) -> &'static str {
        match self {
            Self::Create(_) => "CreatePluginInstance",
            Self::Update(..) => "UpdatePluginInstance",
            Self::Delete(_) => "DeletePluginInstance",
        }
    }

    pub(super) fn disables_only(&self) -> bool {
        matches!(self,Self::Update(_,fields) if matches!(fields.as_slice(),[flag] if flag.key==rustfs_config::ENABLE_KEY && flag.value=="off"))
    }

    pub(super) fn delete(etag: String) -> S3Result<Self> {
        if !valid_etag(&etag) {
            return Err(invalid());
        }
        Ok(Self::Delete(etag))
    }

    /// Bind the plan without writing the secret fields or an unkeyed digest of them.
    pub(super) fn binding(&self, id: &str, key: &[u8]) -> S3Result<[u8; 32]> {
        let (etag, fields) = match self {
            Self::Create(fields) => ("", fields.as_slice()),
            Self::Update(etag, fields) => (etag.as_str(), fields.as_slice()),
            Self::Delete(etag) => (etag.as_str(), &[][..]),
        };
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| unavailable())?;
        mac.update(b"rustfs.admin.v5.plugin-mutation.v1\0");
        for part in [id, etag]
            .into_iter()
            .chain(fields.iter().flat_map(|entry| [entry.key.as_str(), entry.value.as_str()]))
        {
            mac.update(&(part.len() as u64).to_be_bytes());
            mac.update(part.as_bytes());
        }
        Ok(mac.finalize().into_bytes().into())
    }
}
