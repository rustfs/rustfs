// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{
    Edit, Field, HEAL_SUB_SYS, IDENTITY_OPENID_SUB_SYS, SCANNER_SUB_SYS, STORAGE_CLASS_SUB_SYS, invalid, schema, selector,
    unavailable,
};
use crate::admin::handlers::{admin_v5::valid_etag, bucket_settings_v5::present_request_id, pagination_v5::valid_escapes};
use percent_encoding::percent_decode_str;
use rustfs_config::{COMMENT_KEY, S3VECTORS_MAINTENANCE_SUB_SYS};
use rustfs_s3_types::S3Result;
use rustfs_utils::crypto::{HmacSha256, KeyInit, Mac};
use serde::{
    Deserialize,
    de::{Error as _, MapAccess, Visitor},
};
use std::collections::{BTreeMap, BTreeSet};
use zeroize::Zeroizing;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct PatchQuery {
    pub update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

// Deserialize entries directly. A normal String map silently keeps the last
// value on duplicate keys, including a second spelling using JSON escapes.
fn distinct_map<'de, D: serde::Deserializer<'de>>(de: D) -> Result<BTreeMap<String, String>, D::Error> {
    struct Fields;
    impl<'input> Visitor<'input> for Fields {
        type Value = BTreeMap<String, String>;

        fn expecting(&self, fmt: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            fmt.write_str("configuration object with distinct keys")
        }

        fn visit_map<A: MapAccess<'input>>(self, mut map: A) -> Result<Self::Value, A::Error> {
            let mut fields = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, String>()? {
                if fields.insert(key, value).is_some() {
                    return Err(A::Error::custom("duplicate configuration key"));
                }
            }
            Ok(fields)
        }
    }
    de.deserialize_map(Fields)
}

fn present_map<'de, D: serde::Deserializer<'de>>(de: D) -> Result<BTreeMap<String, String>, D::Error> {
    let fields = distinct_map(de)?;
    if fields.is_empty() {
        return Err(D::Error::custom("empty configuration object"));
    }
    Ok(fields)
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct SectionInput {
    section: String,
    #[serde(deserialize_with = "distinct_map")]
    values: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "present_map")]
    secrets: BTreeMap<String, String>,
}

impl SectionInput {
    pub(super) fn edit(self, etag: &str) -> S3Result<Edit> {
        let id = self.section.strip_prefix("configSections/").ok_or_else(invalid)?;
        editable(id)?;
        let mask = self
            .values
            .keys()
            .map(|key| format!("values.{key}"))
            .chain(self.secrets.keys().map(|key| format!("secrets.{key}")))
            .collect::<Vec<_>>()
            .join(",");
        Edit::from_fields(
            id.to_owned(),
            &mask,
            Patch {
                name: self.section,
                etag: etag.to_owned(),
                values: self.values,
                secrets: self.secrets,
            },
        )
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Patch {
    name: String,
    etag: String,
    #[serde(default, deserialize_with = "present_map")]
    values: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "present_map")]
    secrets: BTreeMap<String, String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Reset {
    etag: String,
    keys: Vec<String>,
    #[serde(default, deserialize_with = "present_request_id")]
    pub request_id: Option<String>,
}

fn path_id(path: &str, suffix: &str) -> S3Result<String> {
    let raw = path
        .strip_prefix("/rustfs/admin/v5/configSections/")
        .and_then(|tail| tail.strip_suffix(suffix))
        .filter(|raw| valid_escapes(raw))
        .ok_or_else(invalid)?;
    let id = percent_decode_str(raw).decode_utf8().map_err(|_| invalid())?;
    editable(&id)?;
    Ok(id.into_owned())
}

pub(super) fn editable_subsystem(subsystem: &str) -> bool {
    matches!(
        subsystem,
        SCANNER_SUB_SYS | HEAL_SUB_SYS | STORAGE_CLASS_SUB_SYS | S3VECTORS_MAINTENANCE_SUB_SYS | IDENTITY_OPENID_SUB_SYS
    )
}

pub(super) fn editable(id: &str) -> S3Result<()> {
    let (subsystem, _) = selector(id)?;
    // Target edits require destination and subscription checks performed by
    // the dedicated plugin operations. Do not route them through generic KV.
    if !editable_subsystem(subsystem) {
        return Err(invalid());
    }
    Ok(())
}

pub(super) fn valid_value(field: &Field, value: &str) -> bool {
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed != value
        || value.chars().any(char::is_control)
        || trimmed.chars().all(|ch| matches!(ch, '*' | '•'))
        || trimmed
            .trim_matches(['*', '<', '>', '[', ']'])
            .eq_ignore_ascii_case("redacted")
        || (!field.sensitive && !field.is_public_value(value))
        || field.choices.as_ref().is_some_and(|choices| !choices.contains(&value))
    {
        return false;
    }
    match field.kind {
        "number" | "seconds" => value.parse::<u64>().is_ok(),
        "seconds|off" => value == "off" || value.parse::<u64>().is_ok(),
        "float" => value.parse::<f64>().is_ok_and(|v| v.is_finite() && v >= 0.0),
        "url" => url::Url::parse(value).is_ok_and(|url| matches!(url.scheme(), "http" | "https") && url.has_host()),
        "csv" => value.split(',').all(|part| !part.is_empty() && part.trim() == part),
        _ => true,
    }
}

pub(super) fn valid_section_etag(etag: &str) -> bool {
    valid_etag(etag) && !etag.bytes().any(|b| b.is_ascii_uppercase())
}

impl Edit {
    pub(super) fn patch(path: &str, mask: &str, body: Patch) -> S3Result<Self> {
        Self::from_fields(path_id(path, "")?, mask, body)
    }

    fn from_fields(id: String, mask: &str, body: Patch) -> S3Result<Self> {
        if body.name != format!("configSections/{id}") || !valid_section_etag(&body.etag) {
            return Err(invalid());
        }
        let shape = schema(selector(&id)?.0)?;
        let mut requested = BTreeSet::new();
        for path in mask.split(',') {
            if !requested.insert(path) {
                return Err(invalid());
            }
        }
        let mut changes = BTreeMap::new();
        for (group, entries) in [("values", body.values), ("secrets", body.secrets)] {
            for (key, value) in entries {
                let field = shape.fields.iter().find(|f| f.key == key).ok_or_else(invalid)?;
                if key == COMMENT_KEY
                    || !requested.remove(format!("{group}.{key}").as_str())
                    || field.sensitive != (group == "secrets")
                    || !valid_value(field, &value)
                {
                    return Err(invalid());
                }
                changes.insert(key, Some(value));
            }
        }
        if changes.is_empty() || !requested.is_empty() {
            return Err(invalid());
        }
        Ok(Self {
            id,
            etag: body.etag,
            changes,
            method: "UpdateConfigSection",
        })
    }

    pub(super) fn reset(path: &str, body: Reset) -> S3Result<Self> {
        let id = path_id(path, ":reset")?;
        if !valid_section_etag(&body.etag) || body.keys.is_empty() {
            return Err(invalid());
        }
        let shape = schema(selector(&id)?.0)?;
        let mut changes = BTreeMap::new();
        for key in body.keys {
            if key == COMMENT_KEY || !shape.fields.iter().any(|f| f.key == key) || changes.insert(key, None).is_some() {
                return Err(invalid());
            }
        }
        Ok(Self {
            id,
            etag: body.etag,
            changes,
            method: "ResetConfigSection",
        })
    }

    // The durable receipt stores a binding, never an unkeyed digest of a
    // password, nor the request itself. JSON key order is immaterial.
    pub(super) fn binding(&self, key: &[u8]) -> S3Result<[u8; 32]> {
        let bytes = Zeroizing::new(serde_json::to_vec(&(&self.id, &self.etag, &self.changes)).map_err(|_| unavailable())?);
        let mut mac = <HmacSha256 as KeyInit>::new_from_slice(key).map_err(|_| unavailable())?;
        mac.update(b"rustfs.admin.v5.config-change.v1\0");
        mac.update(&bytes);
        Ok(mac.finalize().into_bytes().into())
    }
}
