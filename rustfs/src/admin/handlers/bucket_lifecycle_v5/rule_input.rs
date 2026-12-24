// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use rustfs_gateway_types::persistence::{
    PersistedAbortIncompleteMultipartUpload, PersistedDelMarkerExpiration, PersistedLifecycleAnd, PersistedLifecycleExpiration,
    PersistedLifecycleFilter, PersistedLifecycleRule, PersistedLifecycleTag, PersistedNoncurrentVersionExpiration,
    PersistedNoncurrentVersionTransition, PersistedTransition,
};
use serde::{Deserialize, Deserializer};

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct StandardRule {
    id: Option<String>,
    status: String,
    prefix: Option<String>,
    filter: Option<Filter>,
    expiration: Option<Expiration>,
    noncurrent_version_expiration: Option<NoncurrentExpiration>,
    transitions: Option<Vec<Transition>>,
    noncurrent_version_transitions: Option<Vec<NoncurrentTransition>>,
    abort_incomplete_multipart_upload: Option<AbortMultipart>,
    del_marker_expiration: Option<DeleteMarkerExpiration>,
}

impl From<StandardRule> for PersistedLifecycleRule {
    fn from(rule: StandardRule) -> Self {
        Self {
            id: rule.id,
            status: rule.status,
            prefix: rule.prefix,
            filter: rule.filter.map(|filter| PersistedLifecycleFilter {
                prefix: filter.prefix,
                tag: filter.tag.map(Tag::persisted),
                and: filter.and.map(|and| PersistedLifecycleAnd {
                    prefix: and.prefix,
                    tags: and.tags.map(|tags| tags.into_iter().map(Tag::persisted).collect()),
                    object_size_greater_than: and.object_size_greater_than,
                    object_size_less_than: and.object_size_less_than,
                }),
                object_size_greater_than: filter.object_size_greater_than,
                object_size_less_than: filter.object_size_less_than,
            }),
            expiration: rule.expiration.map(|expiration| PersistedLifecycleExpiration {
                date: expiration.date,
                days: expiration.days,
                expired_object_delete_marker: expiration.expired_object_delete_marker,
                expired_object_all_versions: expiration.expired_object_all_versions,
            }),
            noncurrent_version_expiration: rule.noncurrent_version_expiration.map(|expiration| {
                PersistedNoncurrentVersionExpiration {
                    noncurrent_days: expiration.noncurrent_days,
                    newer_noncurrent_versions: expiration.newer_noncurrent_versions,
                }
            }),
            transitions: rule.transitions.map(|transitions| {
                transitions
                    .into_iter()
                    .map(|transition| PersistedTransition {
                        date: transition.date,
                        days: transition.days,
                        storage_class: transition.storage_class,
                    })
                    .collect()
            }),
            noncurrent_version_transitions: rule.noncurrent_version_transitions.map(|transitions| {
                transitions
                    .into_iter()
                    .map(|transition| PersistedNoncurrentVersionTransition {
                        noncurrent_days: transition.noncurrent_days,
                        newer_noncurrent_versions: transition.newer_noncurrent_versions,
                        storage_class: transition.storage_class,
                    })
                    .collect()
            }),
            abort_incomplete_multipart_upload: rule.abort_incomplete_multipart_upload.map(|abort| {
                PersistedAbortIncompleteMultipartUpload {
                    days_after_initiation: abort.days_after_initiation,
                }
            }),
            del_marker_expiration: rule
                .del_marker_expiration
                .map(|expiration| PersistedDelMarkerExpiration { days: expiration.days }),
        }
    }
}

fn decimal<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Option<i64>, D::Error> {
    Option::<String>::deserialize(deserializer)?
        .map(|value| value.parse().map_err(serde::de::Error::custom))
        .transpose()
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Filter {
    prefix: Option<String>,
    tag: Option<Tag>,
    and: Option<Conjunction>,
    #[serde(default, deserialize_with = "decimal")]
    object_size_greater_than: Option<i64>,
    #[serde(default, deserialize_with = "decimal")]
    object_size_less_than: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Conjunction {
    prefix: Option<String>,
    tags: Option<Vec<Tag>>,
    #[serde(default, deserialize_with = "decimal")]
    object_size_greater_than: Option<i64>,
    #[serde(default, deserialize_with = "decimal")]
    object_size_less_than: Option<i64>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Tag {
    key: Option<String>,
    value: Option<String>,
}

impl Tag {
    fn persisted(self) -> PersistedLifecycleTag {
        PersistedLifecycleTag {
            key: self.key,
            value: self.value,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Expiration {
    date: Option<String>,
    days: Option<i32>,
    expired_object_delete_marker: Option<bool>,
    expired_object_all_versions: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NoncurrentExpiration {
    noncurrent_days: Option<i32>,
    newer_noncurrent_versions: Option<i32>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Transition {
    date: Option<String>,
    days: Option<i32>,
    storage_class: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct NoncurrentTransition {
    noncurrent_days: Option<i32>,
    newer_noncurrent_versions: Option<i32>,
    storage_class: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AbortMultipart {
    days_after_initiation: Option<i32>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct DeleteMarkerExpiration {
    days: Option<i32>,
}

#[cfg(test)]
mod tests {
    use super::*;

    proptest::proptest! {
        #[test]
        fn lifecycle_rule_size_preserves_decimal_strings_and_rejects_number_and_unknown_field(size in 0i64..=i64::MAX) {
            let raw = format!(r#"{{"status":"Enabled","filter":{{"objectSizeGreaterThan":"{size}"}}}}"#);
            let rule = serde_json::from_str::<StandardRule>(&raw).expect("decimal size");
            proptest::prop_assert_eq!(PersistedLifecycleRule::from(rule).filter.unwrap().object_size_greater_than, Some(size));
            let raw = format!(r#"{{"status":"Enabled","filter":{{"objectSizeGreaterThan":{size}}}}}"#);
            proptest::prop_assert!(serde_json::from_str::<StandardRule>(&raw).is_err());
            let raw = format!(r#"{{"status":"Enabled","filter":{{"objectSizeGreaterThan":"{size}","unknown":true}}}}"#);
            proptest::prop_assert!(serde_json::from_str::<StandardRule>(&raw).is_err());
        }
    }
}
