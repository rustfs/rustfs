// Copyright 2026 RustFS Team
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

//! Exercises Lifecycle rule matching and expiration decisions for one ordered version group.

use std::io::ErrorKind;
use std::sync::Arc;

use rustfs_ecstore::fuzz_exports::persistence::{
    PersistedLifecycleAnd, PersistedLifecycleConfiguration, PersistedLifecycleFilter, PersistedLifecycleRule,
    PersistedLifecycleTag, PersistedNoncurrentVersionExpiration, PersistedObjectLockConfiguration,
};
use rustfs_filemeta::metadata_keys::OBJECT_LOCK_LEGAL_HOLD;
use rustfs_lifecycle::{Evaluator, IlmAction, Lifecycle, ObjectOpts, ReplicationStatusType, VersionPurgeStatusType};
use time::{Duration, macros::datetime};
use uuid::Uuid;

use crate::shared_runtime;

const MAX_HISTORICAL_VERSIONS: usize = 12;
const RULE_ID: &str = "retain-history";

fn count_only_policy(prefix: String, size_floor: u8, keep: u8, enabled: bool) -> PersistedLifecycleConfiguration {
    PersistedLifecycleConfiguration {
        transition_default_minimum_object_size: None,
        expiry_updated_at: None,
        rules: vec![PersistedLifecycleRule {
            id: Some(RULE_ID.to_owned()),
            status: if enabled { "Enabled" } else { "Disabled" }.to_owned(),
            filter: Some(PersistedLifecycleFilter {
                and: Some(PersistedLifecycleAnd {
                    prefix: Some(prefix),
                    object_size_greater_than: Some(i64::from(size_floor)),
                    object_size_less_than: Some(i64::from(size_floor) + 2),
                    tags: Some(vec![
                        PersistedLifecycleTag {
                            key: Some("class".to_owned()),
                            value: Some("long+term".to_owned()),
                        },
                        PersistedLifecycleTag {
                            key: Some("team".to_owned()),
                            value: Some("archive".to_owned()),
                        },
                    ]),
                }),
                ..Default::default()
            }),
            noncurrent_version_expiration: Some(PersistedNoncurrentVersionExpiration {
                noncurrent_days: None,
                newer_noncurrent_versions: Some(i32::from(keep)),
            }),
            prefix: None,
            expiration: None,
            transitions: None,
            noncurrent_version_transitions: None,
            del_marker_expiration: None,
            abort_incomplete_multipart_upload: None,
        }],
    }
}

/// Checks count-only noncurrent expiration through the production group evaluator.
pub fn fuzz_lifecycle_version_selection(data: &[u8]) {
    let [scope, size_floor, keep_selector, flags, history @ ..] = data else {
        return;
    };
    let history = &history[..history.len().min(MAX_HISTORICAL_VERSIONS)];
    if history.is_empty() {
        return;
    }

    let prefix = format!("records/{}/", scope >> 1);
    let in_scope = scope & 1 == 0;
    let name = if in_scope {
        format!("{prefix}item")
    } else {
        format!("records/{}-other/item", scope >> 1)
    };
    let enabled = flags & 1 == 0;
    let keep = keep_selector % 8 + 1;
    let null_slot = usize::from((flags & 0x3F) >> 1) % history.len() + 1;
    let purge_slot = usize::from(keep_selector >> 3) % history.len() + 1;
    let purge_status = match flags >> 6 {
        1 => VersionPurgeStatusType::Pending,
        2 => VersionPurgeStatusType::Failed,
        3 => VersionPurgeStatusType::Complete,
        _ => VersionPurgeStatusType::Empty,
    };
    let num_versions = history.len() + 1;

    let (objects, expected): (Vec<_>, Vec<_>) = std::iter::once(1)
        .chain(history.iter().copied())
        .enumerate()
        .map(|(index, state)| {
            let size_offset = state & 3;
            let tags_match = state & 4 == 0;
            let legal_hold = state & 8 != 0;
            let replication_status = match (state >> 4) & 3 {
                1 => ReplicationStatusType::Pending,
                2 => ReplicationStatusType::Failed,
                _ => ReplicationStatusType::Completed,
            };
            let version_purge_status = if index == purge_slot {
                purge_status.clone()
            } else {
                VersionPurgeStatusType::Empty
            };
            let has_identity = state & 64 == 0;
            let has_successor = index > 0 && state & 128 == 0;
            let version_id = has_identity.then(|| {
                if index == null_slot {
                    Uuid::nil()
                } else {
                    Uuid::from_u128((index + 1) as u128)
                }
            });

            let selected = enabled && in_scope && tags_match && size_offset == 1;
            // With this policy the newest N historical positions always survive.
            // Older positions may expire independently once those slots are filled.
            let expires = selected
                && index > usize::from(keep)
                && has_identity
                && has_successor
                && !legal_hold
                && matches!(replication_status, ReplicationStatusType::Completed)
                && matches!(version_purge_status, VersionPurgeStatusType::Empty | VersionPurgeStatusType::Complete);
            let mod_time = datetime!(2020-01-01 0:00 UTC) - Duration::hours(index as i64);
            let mut object = ObjectOpts {
                name: name.clone(),
                user_tags: if tags_match {
                    "team=archive&class=long%2Bterm"
                } else {
                    "team=archive&class=long+term"
                }
                .to_owned(),
                size: usize::from(*size_floor) + usize::from(size_offset),
                mod_time: Some(mod_time),
                successor_mod_time: has_successor.then_some(mod_time + Duration::hours(1)),
                version_id,
                is_latest: index == 0,
                num_versions,
                versioned: true,
                replication_status,
                version_purge_status,
                ..Default::default()
            };
            if legal_hold {
                object.user_defined.insert(OBJECT_LOCK_LEGAL_HOLD.to_owned(), "ON".to_owned());
            }
            (object, (selected, expires))
        })
        .unzip();

    let changed_retention_policy = count_only_policy(prefix.clone(), *size_floor, keep + 1, enabled);
    let disabled_policy = count_only_policy(prefix.clone(), *size_floor, keep, false);
    let unchanged_policy = count_only_policy(prefix, *size_floor, keep, enabled);
    let policy = Arc::new(unchanged_policy.clone());
    shared_runtime().block_on(async {
        policy
            .validate(&PersistedObjectLockConfiguration::default())
            .await
            .expect("generated lifecycle configuration must be valid");
        for (index, (object, (selected, _))) in objects.iter().zip(&expected).enumerate() {
            let matches = policy.filter_rules(object).await.expect("object key is present");
            let ids: Vec<_> = matches.iter().map(|rule| rule.id.as_deref()).collect();
            let expected_ids: &[_] = if *selected { &[Some(RULE_ID)] } else { &[] };
            assert_eq!(ids.as_slice(), expected_ids, "filtered rule IDs at version index {index}");
        }

        let evaluator = Evaluator::new(Arc::clone(&policy));
        let events = evaluator.eval(&objects).await.expect("complete version group evaluates");
        assert_eq!(events.len(), num_versions);
        for (index, (event, (_, expires))) in events.iter().zip(expected).enumerate() {
            if expires {
                assert_eq!(event.action, IlmAction::DeleteVersionAction, "version index {index}");
                assert_eq!(event.rule_id, RULE_ID);
                let snapshot = event
                    .expiry_policy
                    .as_ref()
                    .expect("exact-version expiration must carry its policy");
                assert!(
                    snapshot.matches_configuration(Some(&unchanged_policy)),
                    "a separately loaded equivalent policy must authorize expiration"
                );
                for current in [None, Some(&disabled_policy), Some(&changed_retention_policy)] {
                    assert!(
                        !snapshot.matches_configuration(current),
                        "a removed or changed policy must invalidate the expiration"
                    );
                }
            } else {
                assert_eq!(event.action, IlmAction::NoneAction, "version index {index}");
                assert!(
                    event.expiry_policy.is_none(),
                    "non-expiring version index {index} carried expiry authority"
                );
            }
        }

        let partial = &objects[..num_versions - 1];
        let error = evaluator
            .eval(partial)
            .await
            .expect_err("incomplete version group must be rejected");
        assert_eq!(error.kind(), ErrorKind::InvalidInput);
    });
}
