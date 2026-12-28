// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::bucket_settings_v5::{named_fields, present_value};
use crate::admin::storage_api::bucket::metadata_sys::{
    HourlyLifecycleFilter, HourlyLifecycleRule, HourlyLifecycleStatus, HourlyLifecycleTag,
};
use rustfs_s3_types::s3_error;

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Resource {
    pub(super) name: String,
    pub(super) etag: String,
    rules: Vec<NamedRule>,
}

#[derive(Deserialize, Serialize)]
struct NamedRule(#[serde(deserialize_with = "named_fields")] Rule);

#[derive(Deserialize, Serialize)]
struct NamedTag(#[serde(deserialize_with = "named_fields")] HourlyLifecycleTag);

// Hourly execution only supports expiration. In particular, never accept
// transitionHours or tier and silently turn them into an expiration.
#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Rule {
    id: String,
    enabled: bool,
    expire_hours: u32,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    tags: Vec<NamedTag>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    object_size_greater_than: Option<String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    object_size_less_than: Option<String>,
}

fn size(value: Option<String>) -> S3Result<Option<i64>> {
    value
        .map(|raw| {
            raw.parse::<i64>()
                .ok()
                .filter(|n| *n >= 0 && raw == n.to_string())
                .ok_or_else(|| s3_error!(InvalidArgument))
        })
        .transpose()
}

impl NamedRule {
    fn into_rule(self) -> S3Result<HourlyLifecycleRule> {
        let rule = self.0;
        Ok(HourlyLifecycleRule {
            id: rule.id,
            status: if rule.enabled {
                HourlyLifecycleStatus::Enabled
            } else {
                HourlyLifecycleStatus::Disabled
            },
            hours: rule.expire_hours,
            filter: HourlyLifecycleFilter {
                prefix: rule.prefix,
                tags: rule.tags.into_iter().map(|tag| tag.0).collect(),
                object_size_greater_than: size(rule.object_size_greater_than)?,
                object_size_less_than: size(rule.object_size_less_than)?,
            },
        })
    }
}

impl Resource {
    pub(super) fn into_update(self) -> S3Result<HourlyLifecycleUpdate> {
        let update = HourlyLifecycleUpdate {
            version: 1,
            rules: self.rules.into_iter().map(NamedRule::into_rule).collect::<S3Result<_>>()?,
        };
        update.validate().map_err(|_| s3_error!(InvalidArgument))?;
        Ok(update)
    }

    pub(super) fn from_config(bucket: &str, config: HourlyLifecycleConfiguration) -> Self {
        Self {
            name: name(bucket),
            etag: etag(config.revision),
            rules: config
                .rules
                .into_iter()
                .map(|rule| {
                    NamedRule(Rule {
                        id: rule.id,
                        enabled: rule.status == HourlyLifecycleStatus::Enabled,
                        expire_hours: rule.hours,
                        prefix: rule.filter.prefix,
                        tags: rule.filter.tags.into_iter().map(NamedTag).collect(),
                        object_size_greater_than: rule.filter.object_size_greater_than.map(|value| value.to_string()),
                        object_size_less_than: rule.filter.object_size_less_than.map(|value| value.to_string()),
                    })
                })
                .collect(),
        }
    }
}
