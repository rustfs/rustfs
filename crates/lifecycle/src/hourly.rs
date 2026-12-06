// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::collections::HashSet;
use std::io;
use std::sync::Arc;

use rustfs_gateway_types::persistence::PersistedLifecycleConfiguration;
use serde::{Deserialize, Serialize};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

use crate::core::{ilm_action_priority_rank, lifecycle_mod_time};
use crate::{Event, ExpiryPolicySnapshot, IlmAction, ObjectOpts};

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HourlyLifecycleConfiguration {
    pub version: u32,
    pub revision: Uuid,
    pub rules: Vec<HourlyLifecycleRule>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HourlyLifecycleUpdate {
    pub version: u32,
    pub rules: Vec<HourlyLifecycleRule>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HourlyLifecycleRule {
    pub id: String,
    pub status: HourlyLifecycleStatus,
    pub hours: u32,
    #[serde(default)]
    pub filter: HourlyLifecycleFilter,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum HourlyLifecycleStatus {
    Enabled,
    Disabled,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HourlyLifecycleFilter {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<HourlyLifecycleTag>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_size_greater_than: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub object_size_less_than: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HourlyLifecycleTag {
    pub key: String,
    pub value: String,
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidInput, message)
}

fn validate_rules(version: u32, rules: &[HourlyLifecycleRule]) -> io::Result<()> {
    if version != 1 {
        return Err(invalid("unsupported hourly lifecycle configuration version"));
    }
    if rules.len() > 1000 {
        return Err(invalid("too many hourly lifecycle rules"));
    }
    let mut ids = HashSet::with_capacity(rules.len());
    for rule in rules {
        if rule.id.is_empty()
            || rule.id.len() > 255
            || rule.id.chars().any(|c| c.is_control() || matches!(c, '"' | '\\'))
            || !ids.insert(&rule.id)
        {
            return Err(invalid("invalid or duplicate hourly lifecycle rule ID"));
        }
        if rule.hours == 0 || rule.hours > i32::MAX.unsigned_abs() {
            return Err(invalid("hours must be a positive 32-bit integer"));
        }
        let filter = &rule.filter;
        if filter.prefix.as_ref().is_some_and(|prefix| prefix.len() > 1024) {
            return Err(invalid("invalid lifecycle prefix"));
        }
        if filter.tags.len() > 10 {
            return Err(invalid("too many lifecycle filter tags"));
        }
        let mut keys = HashSet::with_capacity(filter.tags.len());
        for tag in &filter.tags {
            if tag.key.is_empty() || tag.key.chars().count() > 128 || tag.value.chars().count() > 256 || !keys.insert(&tag.key) {
                return Err(invalid("invalid or duplicate lifecycle filter tag"));
            }
        }
        // Console and other JSON clients must be able to read and write these
        // byte thresholds without rounding them to a different predicate.
        const MAX_EXACT_JSON_INTEGER: i64 = (1_i64 << 53) - 1;
        if [filter.object_size_greater_than, filter.object_size_less_than]
            .into_iter()
            .flatten()
            .any(|size| size > MAX_EXACT_JSON_INTEGER)
        {
            return Err(invalid("hourly lifecycle size exceeds the largest exact JSON integer"));
        }
        crate::core::validate_lifecycle_size_bounds(filter.object_size_greater_than, filter.object_size_less_than)?;
    }
    Ok(())
}

impl HourlyLifecycleUpdate {
    /// Check the document version, bounded rule count and filter semantics.
    pub fn validate(&self) -> io::Result<()> {
        validate_rules(self.version, &self.rules)
    }
}

impl HourlyLifecycleConfiguration {
    /// Validate persisted rules before making them eligible for execution.
    pub fn validate(&self) -> io::Result<()> {
        validate_rules(self.version, &self.rules)
    }

    /// A directory must be visited when it contains, or is contained in, a matching prefix.
    pub fn has_active_rules(&self, prefix: &str) -> bool {
        self.rules.iter().any(|rule| {
            let p = rule.filter.prefix.as_deref().unwrap_or_default();
            rule.status == HourlyLifecycleStatus::Enabled && (prefix.starts_with(p) || p.starts_with(prefix))
        })
    }

    fn expiration<'a>(&'a self, obj: &ObjectOpts) -> Option<(&'a HourlyLifecycleRule, OffsetDateTime)> {
        if self.rules.is_empty() || !obj.is_latest || obj.delete_marker || obj.name.is_empty() {
            return None;
        }
        let modified = lifecycle_mod_time(obj)?;
        let size = obj.hourly_logical_size.filter(|size| *size >= 0);
        let mut tags = None;
        self.rules
            .iter()
            .filter_map(|rule| {
                let f = &rule.filter;
                if rule.status != HourlyLifecycleStatus::Enabled
                    || !obj.name.starts_with(f.prefix.as_deref().unwrap_or_default())
                    || f.object_size_greater_than.is_some_and(|min| size.is_none_or(|s| s <= min))
                    || f.object_size_less_than.is_some_and(|max| size.is_none_or(|s| s >= max))
                {
                    return None;
                }
                if !f.tags.is_empty() {
                    let values = tags.get_or_insert_with(|| crate::tagging::decode_tags_to_map(&obj.user_tags));
                    if !f.tags.iter().all(|tag| values.get(&tag.key) == Some(&tag.value)) {
                        return None;
                    }
                }
                modified
                    .checked_add(Duration::hours(i64::from(rule.hours)))
                    .map(|due| (rule, due))
            })
            .min_by_key(|(_, due)| *due)
    }

    /// Combine the earliest hourly deadline with a standard S3 expiry prediction.
    pub fn predict_expiration(&self, obj: &ObjectOpts, standard: Event) -> Event {
        self.choose(obj, standard, None, None)
    }

    pub(crate) fn evaluate(
        &self,
        obj: &ObjectOpts,
        standard_event: Event,
        now: OffsetDateTime,
        standard_config: &Arc<PersistedLifecycleConfiguration>,
    ) -> Event {
        self.choose(obj, standard_event, Some(now), Some(standard_config))
    }

    fn choose(
        &self,
        obj: &ObjectOpts,
        standard_event: Event,
        now: Option<OffsetDateTime>,
        standard_config: Option<&Arc<PersistedLifecycleConfiguration>>,
    ) -> Event {
        let Some((rule, due)) = self.expiration(obj) else {
            return standard_event;
        };
        if now.is_some_and(|now| now < due)
            || (ilm_action_priority_rank(&standard_event.action) == 0
                && standard_event.due.is_some_and(|standard_due| standard_due <= due))
        {
            return standard_event;
        }
        let size_filtered = rule.filter.object_size_greater_than.is_some() || rule.filter.object_size_less_than.is_some();
        Event {
            action: IlmAction::DeleteAction,
            rule_id: rule.id.clone(),
            due: Some(due),
            expiry_policy: standard_config
                .map(|policy| ExpiryPolicySnapshot::hourly(Arc::clone(policy), self.revision, size_filtered)),
            ..Event::default()
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use time::macros::datetime;

    fn config() -> HourlyLifecycleConfiguration {
        HourlyLifecycleConfiguration {
            version: 1,
            revision: Uuid::new_v4(),
            rules: vec![HourlyLifecycleRule {
                id: "runner-cache".into(),
                hours: 6,
                status: HourlyLifecycleStatus::Enabled,
                filter: HourlyLifecycleFilter {
                    prefix: Some("runners/cache/".into()),
                    tags: vec![HourlyLifecycleTag {
                        key: "team".into(),
                        value: "dev ops".into(),
                    }],
                    object_size_greater_than: Some(10),
                    object_size_less_than: Some(100),
                },
            }],
        }
    }

    fn object() -> ObjectOpts {
        ObjectOpts {
            is_latest: true,
            num_versions: 1,
            mod_time: Some(datetime!(2026-12-03 22:15:12.123 UTC)),
            name: "runners/cache/key".into(),
            hourly_logical_size: Some(20),
            user_tags: "team=dev%20ops".into(),
            ..Default::default()
        }
    }

    #[test]
    fn hourly_deadline_is_exact_across_midnight_and_predicts_the_executed_action() {
        let hourly = config();
        let object = object();
        let standard = Arc::default();
        let due = datetime!(2026-12-04 04:15:12.123 UTC);
        assert_eq!(hourly.predict_expiration(&object, Event::default()).due, Some(due));
        assert_eq!(
            hourly
                .evaluate(&object, Event::default(), due - Duration::nanoseconds(1), &standard)
                .action,
            IlmAction::NoneAction
        );
        let event = hourly.evaluate(&object, Event::default(), due, &standard);
        assert_eq!(event.action, IlmAction::DeleteAction);
        assert_eq!(event.due, Some(due));
        let proof = event.expiry_policy.expect("hourly delete proof");
        assert_eq!(proof.hourly_revision(), Some(hourly.revision));
        assert!(proof.matches_configuration(None));
        assert!(proof.hourly_size_filtered());
    }

    #[test]
    fn hourly_filters_status_and_version_are_all_required() {
        let mut policy = config();
        assert!(policy.has_active_rules("runners"));
        assert!(policy.has_active_rules("runners/cache/nested"));
        assert!(!policy.has_active_rules("unrelated"));
        for obj in [
            ObjectOpts {
                name: "other/key".into(),
                ..object()
            },
            ObjectOpts {
                user_tags: "team=other".into(),
                ..object()
            },
            ObjectOpts {
                hourly_logical_size: None,
                ..object()
            },
            ObjectOpts {
                hourly_logical_size: Some(10),
                ..object()
            },
            ObjectOpts {
                hourly_logical_size: Some(100),
                ..object()
            },
            ObjectOpts {
                delete_marker: true,
                ..object()
            },
            ObjectOpts {
                is_latest: false,
                ..object()
            },
        ] {
            assert_eq!(policy.predict_expiration(&obj, Event::default()).action, IlmAction::NoneAction);
        }
        policy.rules[0].status = HourlyLifecycleStatus::Disabled;
        assert!(!policy.has_active_rules(""));
        assert_eq!(policy.predict_expiration(&object(), Event::default()).action, IlmAction::NoneAction);
    }

    #[test]
    fn hourly_overlapping_rules_prefer_expiry_then_earliest_deadline() {
        let config = config();
        let earlier = datetime!(2026-12-04 02:00 UTC);
        let later = datetime!(2026-12-04 06:00 UTC);
        let event = |action, due| Event {
            action,
            due: Some(due),
            rule_id: "standard".into(),
            ..Event::default()
        };
        assert_eq!(
            config
                .predict_expiration(&object(), event(IlmAction::DeleteAction, earlier))
                .rule_id,
            "standard"
        );
        assert_eq!(
            config
                .predict_expiration(&object(), event(IlmAction::DeleteAction, later))
                .rule_id,
            "runner-cache"
        );
        assert_eq!(
            config
                .evaluate(&object(), event(IlmAction::TransitionAction, earlier), later, &Arc::default())
                .rule_id,
            "runner-cache"
        );
    }

    #[tokio::test]
    async fn hourly_evaluator_obeys_object_lock_and_replication_guards() {
        let evaluator = crate::Evaluator::new(Arc::default()).with_hourly(Some(Arc::new(config())));
        let old_object = || ObjectOpts {
            mod_time: Some(OffsetDateTime::now_utc() - Duration::hours(8)),
            ..object()
        };
        let locked = ObjectOpts {
            user_defined: std::collections::HashMap::from([(
                rustfs_storage_api::metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(),
                "ON".to_string(),
            )]),
            ..old_object()
        };
        for obj in [
            locked,
            ObjectOpts {
                replication_status: crate::ReplicationStatusType::Pending,
                ..old_object()
            },
        ] {
            let result = evaluator.eval(&[obj]).await.expect("valid version group");
            assert_eq!(result[0].action, IlmAction::NoneAction);
        }
        let ready = evaluator.eval(&[old_object()]).await.expect("valid version group");
        assert_eq!(ready[0].action, IlmAction::DeleteAction);
        assert!(ready[0].expiry_policy.as_ref().is_some_and(|s| s.hourly_revision().is_some()));
    }

    #[test]
    fn hourly_size_bounds_round_trip_at_the_javascript_safe_integer_boundary() {
        let mut policy = config();
        for greater_than in [false, true] {
            let limit = (1_i64 << 53) - 1;
            for size in [limit, limit + 1] {
                let filter = &mut policy.rules[0].filter;
                filter.object_size_greater_than = greater_than.then_some(size);
                filter.object_size_less_than = (!greater_than).then_some(size);
                assert_eq!(policy.validate().is_ok(), size == limit);
            }
        }
    }

    #[test]
    fn hourly_configuration_validation_rejects_ambiguous_rules() {
        let policy = config();
        let mut duplicate_rule = policy.clone();
        duplicate_rule.rules.push(policy.rules[0].clone());
        let mut reversed_bounds = policy.clone();
        reversed_bounds.rules[0].filter.object_size_less_than = Some(10);
        let mut duplicate_tag = policy.clone();
        duplicate_tag.rules[0]
            .filter
            .tags
            .push(policy.rules[0].filter.tags[0].clone());
        let mut unsupported_version = policy.clone();
        unsupported_version.version = 2;
        for invalid in [duplicate_rule, reversed_bounds, duplicate_tag, unsupported_version] {
            assert!(invalid.validate().is_err());
        }
        assert!(policy.validate().is_ok());
        assert_eq!(
            serde_json::from_value::<HourlyLifecycleConfiguration>(serde_json::to_value(&policy).expect("serialize policy"))
                .expect("restore policy"),
            policy
        );
    }

    proptest! {
        #[test]
        fn hourly_wire_rejects_invalid_hours_and_unknown_members(
            hours in any::<i64>().prop_filter("outside positive i32", |value| {
                *value <= 0 || *value > i64::from(i32::MAX)
            }),
            unknown in "[a-zA-Z]{1,20}".prop_filter("unknown field", |key| {
                !["hours", "id", "status", "filter"].contains(&key.as_str())
            }),
        ) {
            let mut rule = serde_json::json!({ "id": "r", "status": "Enabled", "hours": hours });
            let update = |rule| {
                serde_json::from_value::<HourlyLifecycleUpdate>(serde_json::json!({ "version": 1, "rules": [rule] }))
            };
            prop_assert!(!update(rule.clone()).is_ok_and(|config| config.validate().is_ok()));
            rule["hours"] = 1.into();
            rule[unknown] = true.into();
            prop_assert!(update(rule).is_err());
        }
    }
}
