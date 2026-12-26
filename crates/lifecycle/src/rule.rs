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
use rustfs_gateway_types::persistence::{
    PersistedLifecycleAnd, PersistedLifecycleFilter, PersistedLifecycleTag, PersistedNoncurrentVersionTransition,
    PersistedTransition,
};

use time::OffsetDateTime;

use crate::tagging;

const _ERR_TRANSITION_INVALID_DAYS: &str = "Days must be 0 or greater when used with Transition";
const _ERR_TRANSITION_INVALID_DATE: &str = "Date must be provided in ISO 8601 format";
const ERR_TRANSITION_INVALID: &str =
    "Exactly one of Days (0 or greater) or Date (positive ISO 8601 format) should be present in Transition.";
const _ERR_TRANSITION_DATE_NOT_MIDNIGHT: &str = "'Date' must be at midnight GMT";

pub trait Filter {
    fn test_tags(&self, user_tags: &str) -> bool;
    fn by_size(&self, sz: i64) -> bool;
}

impl Filter for PersistedLifecycleFilter {
    fn test_tags(&self, user_tags: &str) -> bool {
        if !requires_tag_matching(self) {
            return true;
        }

        let user_tags = tagging::decode_tags_to_map(user_tags);
        test_tags_with_map(self, &user_tags)
    }

    fn by_size(&self, sz: i64) -> bool {
        let sz = sz.max(0);

        self.object_size_greater_than.is_none_or(|min| sz > min)
            && self.object_size_less_than.is_none_or(|max| sz < max)
            && self.and.as_ref().is_none_or(|and| and_size_matches(and, sz))
    }
}

pub(crate) fn requires_tag_matching(filter: &PersistedLifecycleFilter) -> bool {
    filter.tag.is_some()
        || filter
            .and
            .as_ref()
            .and_then(|and| and.tags.as_ref())
            .is_some_and(|tags| !tags.is_empty())
}

pub(crate) fn test_tags_with_map(
    filter: &PersistedLifecycleFilter,
    user_tags: &std::collections::HashMap<String, String>,
) -> bool {
    filter.tag.as_ref().is_none_or(|tag| tag_matches(tag, user_tags))
        && filter.and.as_ref().is_none_or(|and| and_tags_match(and, user_tags))
}

fn tag_matches(tag: &PersistedLifecycleTag, user_tags: &std::collections::HashMap<String, String>) -> bool {
    let Some(key) = tag.key.as_deref() else {
        return false;
    };
    let Some(value) = tag.value.as_deref() else {
        return false;
    };

    user_tags.get(key).is_some_and(|actual| actual == value)
}

fn and_tags_match(and: &PersistedLifecycleAnd, user_tags: &std::collections::HashMap<String, String>) -> bool {
    and.tags
        .as_ref()
        .is_none_or(|tags| tags.iter().all(|tag| tag_matches(tag, user_tags)))
}

fn and_size_matches(and: &PersistedLifecycleAnd, sz: i64) -> bool {
    and.object_size_greater_than.is_none_or(|min| sz > min) && and.object_size_less_than.is_none_or(|max| sz < max)
}

pub trait TransitionOps {
    fn validate(&self) -> Result<(), std::io::Error>;
}

pub trait NoncurrentVersionTransitionOps {
    fn validate(&self) -> Result<(), std::io::Error>;
}

/// Whether the instant is exactly midnight UTC; the written offset may differ from UTC.
pub(crate) fn is_midnight(date: OffsetDateTime) -> bool {
    let utc = date.to_offset(time::UtcOffset::UTC);
    utc.hour() == 0 && utc.minute() == 0 && utc.second() == 0 && utc.nanosecond() == 0
}

impl TransitionOps for PersistedTransition {
    fn validate(&self) -> Result<(), std::io::Error> {
        if self
            .storage_class
            .as_ref()
            .is_none_or(|storage_class| storage_class.as_str().is_empty())
        {
            return Err(std::io::Error::other("ERR_XML_NOT_WELL_FORMED"));
        }
        if self.date.is_some() == self.days.is_some() {
            return Err(std::io::Error::other(ERR_TRANSITION_INVALID));
        }
        if self.days.is_some_and(|days| days < 0) {
            return Err(std::io::Error::other(ERR_TRANSITION_INVALID));
        }
        if let Some(date) = self.date.as_deref() {
            let date = crate::core::parse_lifecycle_date(date).map_err(|_| std::io::Error::other(ERR_TRANSITION_INVALID))?;
            if date.unix_timestamp() <= 0 || !is_midnight(date) {
                return Err(std::io::Error::other(ERR_TRANSITION_INVALID));
            }
        }
        Ok(())
    }
}

impl NoncurrentVersionTransitionOps for PersistedNoncurrentVersionTransition {
    fn validate(&self) -> Result<(), std::io::Error> {
        if self
            .storage_class
            .as_ref()
            .is_none_or(|storage_class| storage_class.as_str().is_empty())
        {
            return Err(std::io::Error::other("ERR_XML_NOT_WELL_FORMED"));
        }
        if self.noncurrent_days.is_none() {
            return Err(std::io::Error::other(ERR_TRANSITION_INVALID));
        }
        if self.noncurrent_days.is_some_and(|days| days < 0)
            || self.newer_noncurrent_versions.is_some_and(|versions| versions < 0)
        {
            return Err(std::io::Error::other(ERR_TRANSITION_INVALID));
        }
        Ok(())
    }
}

#[cfg(test)]
mod test {
    use super::*;

    #[test]
    fn lifecycle_rule_filter_matches_single_tag() {
        let filter = PersistedLifecycleFilter {
            tag: Some(PersistedLifecycleTag {
                key: Some("env".to_string()),
                value: Some("prod".to_string()),
            }),
            ..Default::default()
        };

        assert!(<PersistedLifecycleFilter as Filter>::test_tags(&filter, "env=prod&team=storage"));
        assert!(!<PersistedLifecycleFilter as Filter>::test_tags(&filter, "env=dev&team=storage"));
        assert!(!<PersistedLifecycleFilter as Filter>::test_tags(&filter, "team=storage"));
    }

    #[test]
    fn lifecycle_rule_filter_matches_all_and_tags() {
        let filter = PersistedLifecycleFilter {
            and: Some(PersistedLifecycleAnd {
                tags: Some(vec![
                    PersistedLifecycleTag {
                        key: Some("env".to_string()),
                        value: Some("prod".to_string()),
                    },
                    PersistedLifecycleTag {
                        key: Some("team".to_string()),
                        value: Some("storage".to_string()),
                    },
                ]),
                ..Default::default()
            }),
            ..Default::default()
        };

        assert!(<PersistedLifecycleFilter as Filter>::test_tags(&filter, "env=prod&team=storage"));
        assert!(!<PersistedLifecycleFilter as Filter>::test_tags(&filter, "env=prod&team=platform"));
    }

    #[test]
    fn lifecycle_rule_filter_respects_size_bounds() {
        let filter = PersistedLifecycleFilter {
            object_size_greater_than: Some(5),
            object_size_less_than: Some(10),
            ..Default::default()
        };

        assert!(!filter.by_size(5));
        assert!(filter.by_size(6));
        assert!(!filter.by_size(10));
    }

    #[test]
    fn lifecycle_rule_filter_without_tag_constraints_accepts_any_tags() {
        let filter = PersistedLifecycleFilter {
            object_size_greater_than: Some(5),
            ..Default::default()
        };

        assert!(<PersistedLifecycleFilter as Filter>::test_tags(&filter, "env=prod&team=storage"));
        assert!(<PersistedLifecycleFilter as Filter>::test_tags(&filter, ""));
    }
}
