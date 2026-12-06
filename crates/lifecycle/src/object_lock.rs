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

use std::collections::HashMap;

use rustfs_gateway_types::persistence::PersistedObjectLockConfiguration as ObjectLockConfiguration;
use rustfs_storage_api::metadata_keys;
use time::{OffsetDateTime, format_description};

pub fn is_object_locked_by_metadata(user_defined: &HashMap<String, String>, is_delete_marker: bool) -> bool {
    if is_delete_marker || user_defined.is_empty() {
        return false;
    }

    if user_defined
        .get(metadata_keys::OBJECT_LOCK_LEGAL_HOLD)
        .is_some_and(|value| value.eq_ignore_ascii_case("ON"))
    {
        return true;
    }

    let Some(mode) = user_defined.get(metadata_keys::OBJECT_LOCK_MODE) else {
        return false;
    };
    if !is_retention_mode(mode) {
        return false;
    }

    user_defined
        .get(metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE)
        .and_then(|value| OffsetDateTime::parse(value, &format_description::well_known::Iso8601::DEFAULT).ok())
        .is_some_and(|retain_until| retain_until.unix_timestamp() > OffsetDateTime::now_utc().unix_timestamp())
}

/// Check persisted object-lock metadata and the bucket default retention.
///
/// A configured default retention with missing or malformed input is treated
/// as locked so a lifecycle worker cannot turn incomplete metadata into an
/// unsafe delete.
pub fn is_object_locked(
    user_defined: &HashMap<String, String>,
    is_delete_marker: bool,
    config: Option<&ObjectLockConfiguration>,
    mod_time: Option<OffsetDateTime>,
) -> bool {
    if is_delete_marker {
        return false;
    }
    if !user_defined.is_empty() {
        let legal_hold = persisted_lock_value(user_defined, metadata_keys::OBJECT_LOCK_LEGAL_HOLD);
        if legal_hold.is_some_and(|value| value.eq_ignore_ascii_case("ON")) {
            return true;
        }
        let mode = persisted_lock_value(user_defined, metadata_keys::OBJECT_LOCK_MODE);
        let retain_until = persisted_lock_value(user_defined, metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE);
        if let (Some(mode_val), Some(retain_val)) = (mode, retain_until)
            && is_retention_mode(mode_val)
            && let Ok(parsed_until) = OffsetDateTime::parse(retain_val, &format_description::well_known::Iso8601::DEFAULT)
        {
            if parsed_until.unix_timestamp() > OffsetDateTime::now_utc().unix_timestamp() {
                return true;
            }
            return legal_hold.is_some_and(|value| !value.eq_ignore_ascii_case("OFF"));
        } else if legal_hold.is_some_and(|value| !value.eq_ignore_ascii_case("OFF")) || mode.is_some() || retain_until.is_some() {
            return true;
        }
    }

    let Some(default_retention) = config.and_then(|config| config.rule.as_ref()?.default_retention.as_ref()) else {
        return false;
    };
    let Some(mode) = default_retention.mode.as_ref() else {
        return true;
    };
    if !is_retention_mode(mode.as_str()) {
        return true;
    }

    let Some(mod_time) = mod_time else {
        return true;
    };
    let Some(retain_until) = default_retention_until(mod_time, default_retention) else {
        return true;
    };

    retain_until.unix_timestamp() > OffsetDateTime::now_utc().unix_timestamp()
}

fn persisted_lock_value<'a>(user_defined: &'a HashMap<String, String>, key: &str) -> Option<&'a String> {
    user_defined.get(key).filter(|value| !value.is_empty())
}

fn default_retention_until(
    mod_time: OffsetDateTime,
    retention: &rustfs_gateway_types::persistence::PersistedDefaultRetention,
) -> Option<OffsetDateTime> {
    match (retention.days, retention.years) {
        (Some(days), None) if days > 0 => Some(mod_time.saturating_add(time::Duration::days(i64::from(days)))),
        (None, Some(years)) if years > 0 => add_years(mod_time, years),
        _ => None,
    }
}

fn add_years(mod_time: OffsetDateTime, years: i32) -> Option<OffsetDateTime> {
    let target_year = mod_time.year().checked_add(years)?;
    mod_time
        .replace_year(target_year)
        .or_else(|_| mod_time.replace_day(28).and_then(|date| date.replace_year(target_year)))
        .ok()
}

fn is_retention_mode(mode: &str) -> bool {
    mode.eq_ignore_ascii_case("COMPLIANCE") || mode.eq_ignore_ascii_case("GOVERNANCE")
}

#[cfg(test)]
mod tests {
    use super::*;

    use rustfs_gateway_types::persistence::{
        PersistedDefaultRetention as DefaultRetention, PersistedObjectLockRule as ObjectLockRule,
    };

    use time::Duration;

    #[test]
    fn is_object_locked_by_metadata_preserves_object_lock_parser_behavior() {
        let mut user_defined = HashMap::new();
        user_defined.insert(metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "ON".to_string());

        assert!(is_object_locked_by_metadata(&user_defined, false));
        assert!(!is_object_locked_by_metadata(&user_defined, true));
    }

    fn default_retention_config(days: i32) -> ObjectLockConfiguration {
        ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(ObjectLockRule {
                default_retention: Some(DefaultRetention {
                    days: Some(days),
                    mode: Some("GOVERNANCE".to_owned()),
                    years: None,
                }),
            }),
        }
    }

    #[test]
    fn default_retention_blocks_lifecycle_delete_until_expired() {
        let config = default_retention_config(30);
        let created = OffsetDateTime::now_utc() - Duration::days(1);

        assert!(is_object_locked(&HashMap::new(), false, Some(&config), Some(created)));
    }

    #[test]
    fn expired_default_retention_allows_lifecycle_delete() {
        let config = default_retention_config(1);
        let created = OffsetDateTime::now_utc() - Duration::days(2);

        assert!(!is_object_locked(&HashMap::new(), false, Some(&config), Some(created)));
    }

    #[test]
    fn missing_mod_time_blocks_default_retention_delete() {
        let config = default_retention_config(30);

        assert!(is_object_locked(&HashMap::new(), false, Some(&config), None));
    }

    #[test]
    fn zero_default_retention_days_fail_closed() {
        let config = default_retention_config(0);
        let created = OffsetDateTime::now_utc() - Duration::days(2);

        assert!(is_object_locked(&HashMap::new(), false, Some(&config), Some(created)));
    }

    #[test]
    fn zero_default_retention_years_fail_closed() {
        let config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(ObjectLockRule {
                default_retention: Some(DefaultRetention {
                    days: None,
                    mode: Some("GOVERNANCE".to_owned()),
                    years: Some(0),
                }),
            }),
        };
        let created = OffsetDateTime::now_utc() - Duration::days(2);

        assert!(is_object_locked(&HashMap::new(), false, Some(&config), Some(created)));
    }

    #[test]
    fn default_retention_years_block_lifecycle_delete_until_expired() {
        let config = ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(ObjectLockRule {
                default_retention: Some(DefaultRetention {
                    days: None,
                    mode: Some("COMPLIANCE".to_owned()),
                    years: Some(1),
                }),
            }),
        };
        let created = OffsetDateTime::now_utc() - Duration::days(1);

        assert!(is_object_locked(&HashMap::new(), false, Some(&config), Some(created)));
    }

    #[test]
    fn expired_explicit_retention_does_not_reapply_default_retention() {
        let config = default_retention_config(30);
        let mut user_defined = HashMap::new();
        user_defined.insert(metadata_keys::OBJECT_LOCK_MODE.to_string(), "GOVERNANCE".to_owned());
        user_defined.insert(
            metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(),
            (OffsetDateTime::now_utc() - Duration::days(1))
                .format(&format_description::well_known::Iso8601::DEFAULT)
                .expect("expired retention date should format"),
        );

        assert!(!is_object_locked(&user_defined, false, Some(&config), Some(OffsetDateTime::now_utc())));
    }

    #[test]
    fn malformed_explicit_retention_fails_closed() {
        let config = default_retention_config(1);
        let mut user_defined = HashMap::new();
        user_defined.insert(metadata_keys::OBJECT_LOCK_MODE.to_string(), "GOVERNANCE".to_owned());
        let created = OffsetDateTime::now_utc() - Duration::days(2);

        assert!(is_object_locked(&user_defined, false, Some(&config), Some(created)));
    }

    #[test]
    fn delete_markers_are_not_locked_by_default_retention() {
        let config = default_retention_config(30);

        assert!(!is_object_locked(&HashMap::new(), true, Some(&config), None));
    }

    /// The metadata PutObjectRetention persists when it clears a retention.
    fn cleared_retention_metadata() -> HashMap<String, String> {
        HashMap::from([
            (metadata_keys::OBJECT_LOCK_MODE.to_string(), String::new()),
            (metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(), String::new()),
        ])
    }

    fn with_legal_hold(mut user_defined: HashMap<String, String>, status: &str) -> HashMap<String, String> {
        user_defined.insert(metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), status.to_owned());
        user_defined
    }

    #[test]
    fn cleared_retention_does_not_lock() {
        assert!(!is_object_locked(
            &cleared_retention_metadata(),
            false,
            None,
            Some(OffsetDateTime::now_utc())
        ));
    }

    #[test]
    fn cleared_retention_falls_back_to_default_retention() {
        let user_defined = cleared_retention_metadata();

        let expired = OffsetDateTime::now_utc() - Duration::days(2);
        assert!(!is_object_locked(&user_defined, false, Some(&default_retention_config(1)), Some(expired)));

        let active = OffsetDateTime::now_utc() - Duration::days(1);
        assert!(is_object_locked(&user_defined, false, Some(&default_retention_config(30)), Some(active)));
    }

    #[test]
    fn released_legal_hold_does_not_mask_default_retention() {
        let active = OffsetDateTime::now_utc() - Duration::days(1);
        let config = default_retention_config(30);

        assert!(is_object_locked(
            &with_legal_hold(HashMap::new(), "OFF"),
            false,
            Some(&config),
            Some(active)
        ));
        assert!(is_object_locked(
            &with_legal_hold(cleared_retention_metadata(), "OFF"),
            false,
            Some(&config),
            Some(active)
        ));

        let expired = OffsetDateTime::now_utc() - Duration::days(2);
        assert!(!is_object_locked(
            &with_legal_hold(cleared_retention_metadata(), "OFF"),
            false,
            Some(&default_retention_config(1)),
            Some(expired)
        ));
    }

    #[test]
    fn legal_hold_on_and_malformed_legal_hold_lock() {
        assert!(is_object_locked(&with_legal_hold(HashMap::new(), "ON"), false, None, None));
        assert!(is_object_locked(&with_legal_hold(cleared_retention_metadata(), "ON"), false, None, None));
        assert!(is_object_locked(&with_legal_hold(HashMap::new(), "MAYBE"), false, None, None));
    }

    #[test]
    fn empty_legal_hold_reads_as_absent() {
        assert!(!is_object_locked(&with_legal_hold(HashMap::new(), ""), false, None, None));
    }
}
