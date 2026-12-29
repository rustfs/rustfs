// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::app::storage_api::object_meta_usecase::validate_tag_set_entries;
use crate::storage::storage_api::contract::multipart::MAX_MULTIPART_PART_NUMBER;
use base64_simd::STANDARD;
use rustfs_gateway_types::cors_tagging::PersistedTag;
use rustfs_s3_types::s3_error;

const MIB: u64 = 1024 * 1024;
const MAX_PART: u64 = 5 * 1024 * MIB;

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Create {
    #[serde(deserialize_with = "named_fields")]
    pub file: File,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub bucket_etag: Option<String>,
    pub request_id: String,
}

#[derive(Clone, Copy, Default, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum WritePolicy {
    #[default]
    CreateOnly,
    Overwrite,
}

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(deny_unknown_fields)]
pub(super) struct Tag {
    pub key: String,
    pub value: String,
}

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(transparent)]
pub(super) struct NamedTag(#[serde(deserialize_with = "named_fields")] pub Tag);

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Retention {
    pub mode: String,
    pub retain_until_time: String,
}

fn retention<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<Option<Retention>, D::Error> {
    named_fields(decoder).map(Some)
}

fn metadata<'de, D: serde::Deserializer<'de>>(decoder: D) -> Result<BTreeMap<String, String>, D::Error> {
    struct Unique;
    impl<'de> serde::de::Visitor<'de> for Unique {
        type Value = BTreeMap<String, String>;

        fn expecting(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            f.write_str("an object with unique metadata names")
        }

        fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> Result<Self::Value, M::Error> {
            let mut entries = BTreeMap::new();
            while let Some((key, value)) = map.next_entry::<String, String>()? {
                if entries.insert(key.to_ascii_lowercase(), value).is_some() {
                    return Err(serde::de::Error::custom("duplicate metadata name"));
                }
            }
            Ok(entries)
        }
    }
    decoder.deserialize_map(Unique)
}

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct File {
    pub object: String,
    pub size_bytes: String,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub part_size_bytes: Option<String>,
    #[serde(default)]
    pub write_policy: WritePolicy,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub if_none_match: Option<String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub content_type: Option<String>,
    #[serde(default, deserialize_with = "metadata")]
    pub metadata: BTreeMap<String, String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub tags: Option<Vec<NamedTag>>,
    #[serde(default, deserialize_with = "retention", skip_serializing_if = "Option::is_none")]
    pub retention: Option<Retention>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub legal_hold_enabled: Option<bool>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub server_side_encryption: Option<String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub ssekms_key_id: Option<String>,
}

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Plan {
    pub bucket: String,
    pub bucket_etag: Option<String>,
    pub file: File,
    pub size: u64,
    pub part_size: u64,
    pub part_count: u32,
}

fn decimal(raw: &str) -> S3Result<u64> {
    let n = raw.parse::<u64>().map_err(|_| invalid())?;
    if n.to_string() != raw {
        return Err(invalid());
    }
    Ok(n)
}

pub(super) fn part_number(raw: &str) -> S3Result<u32> {
    let n = decimal(raw)?;
    if !(1..=MAX_MULTIPART_PART_NUMBER as u64).contains(&n) {
        return Err(s3_error!(InvalidPart));
    }
    Ok(n as u32)
}

pub(super) fn valid_digest(raw: &str) -> bool {
    raw.len() == 64 && raw.bytes().all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

fn one<'a>(headers: &'a HeaderMap, name: &'static str) -> S3Result<&'a str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next().and_then(|value| value.to_str().ok()).ok_or_else(invalid)?;
    if values.next().is_some() {
        return Err(invalid());
    }
    Ok(value)
}

pub(super) fn content_digest(headers: &HeaderMap) -> S3Result<String> {
    if !one(headers, "content-type")?.eq_ignore_ascii_case("application/octet-stream")
        || headers.contains_key(header::CONTENT_ENCODING)
    {
        return Err(s3_error!(InvalidRequest));
    }
    let digest = one(headers, "content-digest")?
        .strip_prefix("sha-256=:")
        .and_then(|raw| raw.strip_suffix(':'))
        .filter(|raw| raw.len() == 44)
        .ok_or_else(invalid)?;
    let bytes = STANDARD.decode_to_vec(digest).map_err(|_| invalid())?;
    if bytes.len() != 32 || STANDARD.encode_to_string(&bytes) != digest {
        return Err(invalid());
    }
    Ok(faster_hex::hex_string(&bytes))
}

pub(super) fn check_length(headers: &HeaderMap, size: u64) -> S3Result<()> {
    if headers.contains_key(header::CONTENT_LENGTH) && decimal(one(headers, "content-length")?)? != size {
        return Err(s3_error!(InvalidRequest));
    }
    Ok(())
}

impl File {
    pub fn retain_until(&self) -> S3Result<Option<OffsetDateTime>> {
        self.retention
            .as_ref()
            .map(|r| OffsetDateTime::parse(&r.retain_until_time, &Rfc3339).map_err(|_| invalid()))
            .transpose()
    }

    pub fn tagging(&self) -> Option<String> {
        self.tags.as_ref().map(|tags| {
            let mut encoder = url::form_urlencoded::Serializer::new(String::new());
            for NamedTag(tag) in tags {
                encoder.append_pair(&tag.key, &tag.value);
            }
            encoder.finish()
        })
    }

    pub fn legal_hold(&self) -> Option<String> {
        self.legal_hold_enabled.map(|on| if on { "ON" } else { "OFF" }.to_owned())
    }

    fn validate(&self, bucket: &str) -> S3Result<()> {
        Inspect {
            object: self.object.clone(),
            version_id: None,
        }
        .validate(bucket)?;
        if self.object.is_empty()
            || self.object.len() > 1024
            || self.sha256.as_deref().is_some_and(|raw| !valid_digest(raw))
            || self
                .if_none_match
                .as_deref()
                .is_some_and(|tag| tag != "*" || self.write_policy != WritePolicy::CreateOnly)
            || self
                .retention
                .as_ref()
                .is_some_and(|r| !matches!(r.mode.as_str(), "GOVERNANCE" | "COMPLIANCE"))
            || self
                .server_side_encryption
                .as_deref()
                .is_some_and(|s| !matches!(s, "AES256" | "aws:kms"))
            || self
                .ssekms_key_id
                .as_ref()
                .is_some_and(|k| k.is_empty() || self.server_side_encryption.as_deref() != Some("aws:kms"))
            || self.content_type.as_ref().is_some_and(|s| s.is_empty() || s.len() > 1024)
        {
            return Err(invalid());
        }
        self.retain_until()?;
        let mut size = 0;
        for (name, value) in &self.metadata {
            size += name.len() + value.len();
            if size > 2048
                || name.is_empty()
                || http::HeaderName::try_from(name.as_str()).is_err()
                || HeaderValue::try_from(value.as_str()).is_err()
            {
                return Err(invalid());
            }
        }
        if let Some(tags) = &self.tags {
            if !(1..=10).contains(&tags.len()) {
                return Err(s3_error!(InvalidTag));
            }
            let entries: Vec<_> = tags
                .iter()
                .map(|NamedTag(tag)| PersistedTag {
                    key: Some(tag.key.clone()),
                    value: Some(tag.value.clone()),
                })
                .collect();
            validate_tag_set_entries(&entries).map_err(|_| s3_error!(InvalidTag))?;
        }
        Ok(())
    }
}

impl Plan {
    pub fn new(bucket: String, input: Create) -> S3Result<Self> {
        check_valid_bucket_name_strict(&bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        let file = input.file;
        file.validate(&bucket)?;
        let size = decimal(&file.size_bytes)?;
        let max_count = MAX_MULTIPART_PART_NUMBER as u64;
        let part_size = match file.part_size_bytes.as_deref() {
            Some(raw) => decimal(raw)?,
            None => size.div_ceil(max_count).div_ceil(MIB).max(8) * MIB,
        };
        if !(5 * MIB..=MAX_PART).contains(&part_size) || size.div_ceil(part_size) > max_count {
            return Err(invalid());
        }
        let part_count = size.div_ceil(part_size) as u32;
        Ok(Self {
            bucket,
            bucket_etag: input.bucket_etag,
            file,
            size,
            part_size,
            part_count,
        })
    }

    pub fn bytes(&self, number: u32) -> S3Result<u64> {
        if !(1..=self.part_count).contains(&number) {
            return Err(s3_error!(InvalidPart));
        }
        Ok(self.part_size.min(self.size - u64::from(number - 1) * self.part_size))
    }

    pub fn multipart(&self) -> bool {
        self.part_count > 1
    }
}

#[derive(Clone, Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Complete {
    pub etag: String,
    pub request_id: String,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
}

impl Complete {
    pub fn validate(&self) -> S3Result<()> {
        if canonical_id(&self.request_id).is_none()
            || self.etag.is_empty()
            || self.etag.len() > 128
            || self.sha256.as_deref().is_some_and(|raw| !valid_digest(raw))
        {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Cancel {
    pub etag: String,
    pub request_id: String,
}

impl Cancel {
    pub fn validate(&self) -> S3Result<()> {
        if canonical_id(&self.request_id).is_none() || self.etag.is_empty() || self.etag.len() > 128 {
            return Err(invalid());
        }
        Ok(())
    }
}

#[derive(Default, Copy, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(super) enum View {
    #[default]
    Session,
    CancelCondition,
    CancelResult,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct Get {
    pub page_size: Option<String>,
    pub page_token: Option<String>,
    pub parts_revision: Option<String>,
    #[serde(default)]
    pub view: View,
    pub cancel_request_id: Option<String>,
}

impl Get {
    pub fn validate(&self, minimal: bool) -> S3Result<()> {
        if minimal != (self.view != View::Session)
            || (minimal && (self.page_size.is_some() || self.page_token.is_some() || self.parts_revision.is_some()))
            || self.cancel_request_id.is_some() != (self.view == View::CancelResult)
            || self.cancel_request_id.as_deref().is_some_and(|id| canonical_id(id).is_none())
        {
            return Err(invalid());
        }
        Ok(())
    }
}
