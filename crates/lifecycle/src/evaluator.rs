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

use std::sync::Arc;

use rustfs_gateway_types::persistence::PersistedLifecycleConfiguration;
use rustfs_gateway_types::persistence::PersistedObjectLockConfiguration as ObjectLockConfiguration;
use time::OffsetDateTime;
use tracing::info;

use rustfs_replication::ReplicationStatusType;
use rustfs_scanner_metrics::metrics::IlmAction;

use crate::object_lock;
use crate::{
    Event, LIFECYCLE_CORRUPT_RULE_ERROR_KIND, Lifecycle, ObjectOpts, TRANSITION_COMPLETE, expiration_action_has_valid_target,
    lifecycle_has_corrupt_retention_count,
};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_LIFECYCLE: &str = "lifecycle";
const EVENT_LIFECYCLE_VERSION_SCAN_SKIPPED: &str = "lifecycle_version_scan_skipped";

/// Evaluator - evaluates lifecycle policy on objects for the given lifecycle
/// configuration and lock retention configuration.
pub struct Evaluator {
    policy: Arc<PersistedLifecycleConfiguration>,
    lock_retention: Option<Arc<ObjectLockConfiguration>>,
    hourly: Option<Arc<crate::HourlyLifecycleConfiguration>>,
}

impl Evaluator {
    /// NewEvaluator - creates a new evaluator with the given lifecycle
    pub fn new(policy: Arc<PersistedLifecycleConfiguration>) -> Self {
        Self {
            policy,
            lock_retention: None,
            hourly: None,
        }
    }

    /// Add the bucket-specific RustFS rules to the same guarded evaluation.
    pub fn with_hourly(mut self, hourly: Option<Arc<crate::HourlyLifecycleConfiguration>>) -> Self {
        self.hourly = hourly;
        self
    }

    /// WithLockRetention - sets the lock retention configuration for the evaluator
    pub fn with_lock_retention(mut self, lr: Option<Arc<ObjectLockConfiguration>>) -> Self {
        self.lock_retention = lr;
        self
    }

    /// WithReplicationConfig is retained for caller compatibility.
    /// Lifecycle replication guards are evaluated from per-object replication state.
    pub fn with_replication_config<T>(self, _rcfg: Option<Arc<T>>) -> Self {
        self
    }

    /// IsPendingReplication checks if the object is pending replication.
    pub fn is_pending_replication(&self, obj: &ObjectOpts) -> bool {
        has_pending_lifecycle_replication(obj)
    }

    fn any_version_has_pending_replication(&self, objs: &[ObjectOpts]) -> bool {
        objs.iter().any(|obj| self.is_pending_replication(obj))
    }

    /// IsObjectLocked checks if it is appropriate to remove an
    /// object according to its persisted object-lock metadata and the bucket
    /// default retention.
    pub fn is_object_locked(&self, obj: &ObjectOpts) -> bool {
        object_lock::is_object_locked(&obj.user_defined, obj.delete_marker, self.lock_retention.as_deref(), obj.mod_time)
    }

    /// Whether every rule this evaluator can run is a transition-only action.
    fn only_transition_actions(&self) -> bool {
        self.hourly.is_none() && self.policy.has_only_transition_actions()
    }

    /// Whether lifecycle evaluation has nothing to do for `obj`.
    ///
    /// Only callers that keep walking a bucket every cycle can skip such an
    /// object: the remote copy is already transitioned, the bucket carries no
    /// expiration action, and no restore is pending. A rule change (an added
    /// expiration, for example) or a restore turns this back into `false`, so
    /// the object is re-evaluated.
    pub fn skips_already_transitioned(&self, obj: &ObjectOpts) -> bool {
        self.only_transition_actions() && already_transitioned_without_pending_action(obj)
    }

    /// eval will return a lifecycle event for each object in objs for a given time.
    async fn eval_inner(&self, objs: &[ObjectOpts], now: OffsetDateTime) -> Vec<Event> {
        let mut events = vec![Event::default(); objs.len()];
        let mut newer_noncurrent_versions = 0;
        let only_transition_actions = self.only_transition_actions();

        'top_loop: {
            for (i, obj) in objs.iter().enumerate() {
                // The version still takes part in the newest-noncurrent
                // bookkeeping below; only the rule walk is skipped.
                let mut event = if only_transition_actions && already_transitioned_without_pending_action(obj) {
                    Event::default()
                } else {
                    self.policy.eval_inner(obj, now, newer_noncurrent_versions).await
                };
                if let Some(hourly) = &self.hourly {
                    event = hourly.evaluate(obj, event, now, &self.policy);
                }
                if !expiration_action_has_valid_target(event.action, obj.version_id, obj.is_latest, obj.delete_marker) {
                    event = Event::default();
                }
                if lifecycle_action_waits_for_replication(event.action) && self.is_pending_replication(obj) {
                    event = Event::default();
                }
                match event.action {
                    IlmAction::DeleteAllVersionsAction | IlmAction::DelMarkerDeleteAllVersionsAction => {
                        // Skip if bucket has object locking enabled; To prevent the
                        // possibility of violating an object retention on one of the
                        // noncurrent versions of this object.
                        if self
                            .lock_retention
                            .as_ref()
                            .is_some_and(|v| v.object_lock_enabled.as_ref().is_some_and(|v| v == "Enabled"))
                            || objs.iter().any(|obj| self.is_object_locked(obj))
                            || self.any_version_has_pending_replication(objs)
                        {
                            event = Event::default();
                        } else {
                            // No need to evaluate remaining versions' lifecycle
                            // events after DeleteAllVersionsAction*
                            events[i] = event;

                            info!(
                                event = EVENT_LIFECYCLE_VERSION_SCAN_SKIPPED,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                                reason = "delete_all_versions_action",
                                action = ?events[i].action,
                                "Skipped remaining lifecycle version scan"
                            );

                            break 'top_loop;
                        }
                    }
                    // Restore expiry removes only the temporary local copy; the
                    // retained logical version and its remote data remain intact.
                    IlmAction::DeleteAction | IlmAction::DeleteVersionAction if self.is_object_locked(obj) => {
                        event = obj.restored_copy_expiry(now).unwrap_or_default();
                    }
                    _ => {}
                }

                // A version that is already being purged is not one of those to keep.
                if !obj.is_latest && !has_pending_version_purge(obj) {
                    match event.action {
                        IlmAction::DeleteVersionAction => {
                            // this noncurrent version will be expired, nothing to add
                        }
                        _ => {
                            // this noncurrent version will be spared
                            newer_noncurrent_versions += 1;
                        }
                    }
                }
                events[i] = event;
            }
        }
        for event in &mut events {
            if event.requires_expiry_policy() && event.expiry_policy.is_none() {
                event.expiry_policy = Some(Arc::clone(&self.policy).into());
            }
        }
        events
    }

    /// Eval will return a lifecycle event for each object in objs
    pub async fn eval(&self, objs: &[ObjectOpts]) -> Result<Vec<Event>, std::io::Error> {
        if objs.is_empty() {
            return Ok(vec![]);
        }
        if objs.len() != objs[0].num_versions {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidInput,
                format!("number of versions mismatch, expected {}, got {}", objs[0].num_versions, objs.len()),
            ));
        }
        // PUT validation rejects a negative retention count, so a rule that
        // carries one came from older persistence or an import. Report it
        // instead of evaluating a configuration that cannot be honoured;
        // `eval_inner` independently takes no action for such a rule
        // (backlog#2201).
        if lifecycle_has_corrupt_retention_count(&self.policy) {
            return Err(std::io::Error::new(
                LIFECYCLE_CORRUPT_RULE_ERROR_KIND,
                "lifecycle configuration carries a negative 'NewerNoncurrentVersions'",
            ));
        }
        Ok(self.eval_inner(objs, OffsetDateTime::now_utc()).await)
    }
}

fn has_pending_version_purge(obj: &ObjectOpts) -> bool {
    obj.version_purge_status.is_pending()
}

/// A completed transition on its own leaves nothing to evaluate: transition
/// actions refuse an already-transitioned copy. Restore state must keep the
/// object on the full path so a restored-copy expiry can still be cleaned up.
fn already_transitioned_without_pending_action(obj: &ObjectOpts) -> bool {
    obj.transition_status == TRANSITION_COMPLETE && !obj.restore_ongoing && obj.restore_expires.is_none()
}

fn has_pending_object_replication(obj: &ObjectOpts) -> bool {
    replication_status_blocks_lifecycle(&obj.replication_status)
}

fn has_pending_lifecycle_replication(obj: &ObjectOpts) -> bool {
    has_pending_object_replication(obj) || has_pending_version_purge(obj)
}

fn replication_status_blocks_lifecycle(status: &ReplicationStatusType) -> bool {
    matches!(status, ReplicationStatusType::Pending | ReplicationStatusType::Failed)
}

fn lifecycle_action_waits_for_replication(action: IlmAction) -> bool {
    matches!(
        action,
        IlmAction::DeleteAction
            | IlmAction::DeleteVersionAction
            | IlmAction::DeleteRestoredAction
            | IlmAction::DeleteRestoredVersionAction
            | IlmAction::DeleteAllVersionsAction
            | IlmAction::DelMarkerDeleteAllVersionsAction
            | IlmAction::TransitionAction
            | IlmAction::TransitionVersionAction
    )
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use rustfs_gateway_types::persistence::{
        PersistedDefaultRetention as DefaultRetention, PersistedObjectLockConfiguration as ObjectLockConfiguration,
        PersistedObjectLockRule as ObjectLockRule,
    };
    use rustfs_gateway_types::persistence::{
        PersistedLifecycleConfiguration, PersistedLifecycleExpiration, PersistedLifecycleRule,
        PersistedNoncurrentVersionExpiration, PersistedNoncurrentVersionTransition, PersistedTransition,
    };
    use rustfs_scanner_metrics::metrics::IlmAction;
    use rustfs_storage_api::metadata_keys;
    use time::OffsetDateTime;
    use uuid::Uuid;

    use super::*;
    use rustfs_replication::{ReplicationStatusType, VersionPurgeStatusType};

    #[tokio::test]
    async fn expiration_events_retain_the_evaluated_policy() {
        let policy = latest_expiration_lifecycle();
        let object = current_object_opts(ReplicationStatusType::Completed);
        let event = Evaluator::new(Arc::clone(&policy))
            .eval(std::slice::from_ref(&object))
            .await
            .unwrap()
            .remove(0);
        assert_eq!(event.action, IlmAction::DeleteAction);
        assert_eq!(Arc::strong_count(&policy), 2, "the event should share the evaluated policy");
        assert!(event.expiry_policy.as_ref().unwrap().matches_configuration(Some(&policy)));
        assert!(
            policy
                .eval(&object)
                .await
                .expiry_policy
                .as_ref()
                .unwrap()
                .matches_configuration(Some(&policy))
        );
        assert!(!format!("{event:?}").contains("BucketLifecycleConfiguration"));
    }

    #[tokio::test]
    async fn adversarial_restore_expiry_survives_legal_hold() {
        let mut policy = (*latest_expiration_lifecycle()).clone();
        policy.rules[0].status = "Disabled".to_owned();
        let policy = Arc::new(policy);
        policy
            .validate(&lock_enabled_without_default_retention())
            .await
            .expect("valid disabled lifecycle rule");
        let mut objects = [true, false].map(|is_latest| ObjectOpts {
            is_latest,
            num_versions: 2,
            mod_time: Some(
                OffsetDateTime::from_unix_timestamp(if is_latest { 1_200_000 } else { 1_000_000 })
                    .expect("fixed version timestamp"),
            ),
            successor_mod_time: (!is_latest)
                .then(|| OffsetDateTime::from_unix_timestamp(1_200_000).expect("fixed successor timestamp")),
            transition_status: crate::TRANSITION_COMPLETE.to_string(),
            restore_expires: Some(OffsetDateTime::from_unix_timestamp(2_000_000).expect("fixed expired restore timestamp")),
            ..current_object_opts(ReplicationStatusType::Completed)
        });
        let evaluator = Evaluator::new(policy).with_lock_retention(Some(lock_enabled_without_default_retention()));
        let expected = [IlmAction::DeleteRestoredAction, IlmAction::DeleteRestoredVersionAction];
        let unlocked = evaluator
            .eval(&objects)
            .await
            .expect("unlocked restored versions should evaluate");
        assert_eq!(unlocked.iter().map(|event| event.action).collect::<Vec<_>>(), expected);
        assert!(unlocked.iter().all(|event| event.expiry_policy.is_none()));

        for object in &mut objects {
            object
                .user_defined
                .insert(metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "ON".to_string());
        }
        let locked = evaluator
            .eval(&objects)
            .await
            .expect("locked restored versions should evaluate");
        assert_eq!(
            locked.iter().map(|event| event.action).collect::<Vec<_>>(),
            expected,
            "expiring a restored local copy preserves the retained logical version and remote object"
        );

        let mut expiring_policy = (*latest_expiration_lifecycle()).clone();
        expiring_policy.rules[0].noncurrent_version_expiration = Some(PersistedNoncurrentVersionExpiration {
            noncurrent_days: Some(1),
            newer_noncurrent_versions: None,
        });
        let expiring_evaluator =
            Evaluator::new(Arc::new(expiring_policy)).with_lock_retention(Some(lock_enabled_without_default_retention()));
        let locked = expiring_evaluator
            .eval(&objects)
            .await
            .expect("locked expired versions should evaluate");
        assert_eq!(
            locked.iter().map(|event| event.action).collect::<Vec<_>>(),
            expected,
            "blocked logical expiration must still allow an eligible restore-copy cleanup"
        );

        for status in [ReplicationStatusType::Pending, ReplicationStatusType::Failed] {
            for object in &mut objects {
                object.replication_status = status.clone();
            }
            for evaluator in [&evaluator, &expiring_evaluator] {
                let events = evaluator.eval(&objects).await.expect("pending replication should evaluate");
                assert!(events.iter().all(|event| event.action == IlmAction::NoneAction));
            }
        }
        for object in &mut objects {
            object.replication_status = ReplicationStatusType::Completed;
        }
        for transition_status in ["", crate::TRANSITION_PENDING, "unknown"] {
            for object in &mut objects {
                object.transition_status = transition_status.to_string();
            }
            for evaluator in [&evaluator, &expiring_evaluator] {
                let events = evaluator.eval(&objects).await.expect("incomplete transition should evaluate");
                assert!(
                    events.iter().all(|event| event.action == IlmAction::NoneAction),
                    "restore metadata cannot authorize cleanup without a completed transition"
                );
            }
        }
    }

    fn expired_marker_lifecycle() -> Arc<PersistedLifecycleConfiguration> {
        Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    expired_object_delete_marker: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expired-marker".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        })
    }

    fn latest_expiration_lifecycle() -> Arc<PersistedLifecycleConfiguration> {
        Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expire-current".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        })
    }

    fn latest_transition_lifecycle() -> Arc<PersistedLifecycleConfiguration> {
        Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("transition-current".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: Some(vec![PersistedTransition {
                    days: Some(1),
                    date: None,
                    storage_class: Some("WARM".to_owned()),
                }]),
            }],
        })
    }

    fn noncurrent_transition_lifecycle() -> Arc<PersistedLifecycleConfiguration> {
        Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("transition-noncurrent".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: Some(vec![PersistedNoncurrentVersionTransition {
                    newer_noncurrent_versions: Some(1),
                    noncurrent_days: Some(1),
                    storage_class: Some("COLD".to_owned()),
                }]),
                prefix: None,
                transitions: None,
            }],
        })
    }

    fn all_versions_expiration_lifecycle() -> Arc<PersistedLifecycleConfiguration> {
        Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(1),
                    expired_object_all_versions: Some(true),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("delete-all".to_string()),
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        })
    }

    fn lock_enabled_without_default_retention() -> Arc<ObjectLockConfiguration> {
        Arc::new(ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: None,
        })
    }

    fn lock_enabled_with_default_retention(days: i32) -> Arc<ObjectLockConfiguration> {
        Arc::new(ObjectLockConfiguration {
            object_lock_enabled: Some("Enabled".to_owned()),
            rule: Some(ObjectLockRule {
                default_retention: Some(DefaultRetention {
                    days: Some(days),
                    mode: Some("GOVERNANCE".to_owned()),
                    years: None,
                }),
            }),
        })
    }

    fn noncurrent_expiration_lifecycle() -> Arc<PersistedLifecycleConfiguration> {
        Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: None,
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expire-noncurrent".to_string()),
                noncurrent_version_expiration: Some(PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        })
    }

    fn current_and_noncurrent_expiration_lifecycle() -> Arc<PersistedLifecycleConfiguration> {
        Arc::new(PersistedLifecycleConfiguration {
            transition_default_minimum_object_size: None,
            expiry_updated_at: None,
            rules: vec![PersistedLifecycleRule {
                status: "Enabled".to_owned(),
                expiration: Some(PersistedLifecycleExpiration {
                    days: Some(30),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                filter: None,
                id: Some("expire-current-and-noncurrent".to_string()),
                noncurrent_version_expiration: Some(PersistedNoncurrentVersionExpiration {
                    noncurrent_days: Some(1),
                    newer_noncurrent_versions: None,
                }),
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
        })
    }

    fn object_opts(replication_status: ReplicationStatusType, version_purge_status: VersionPurgeStatusType) -> ObjectOpts {
        ObjectOpts {
            name: "logs/object".to_string(),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).expect("valid fixed test timestamp")),
            version_id: Some(Uuid::new_v4()),
            is_latest: true,
            delete_marker: true,
            num_versions: 1,
            replication_status,
            version_purge_status,
            ..Default::default()
        }
    }

    fn current_object_opts(replication_status: ReplicationStatusType) -> ObjectOpts {
        ObjectOpts {
            name: "logs/object".to_string(),
            mod_time: Some(OffsetDateTime::from_unix_timestamp(1_000_000).expect("valid fixed test timestamp")),
            version_id: Some(Uuid::new_v4()),
            is_latest: true,
            num_versions: 1,
            replication_status,
            ..Default::default()
        }
    }

    fn locked_current_object_opts(replication_status: ReplicationStatusType) -> ObjectOpts {
        let mut user_defined = HashMap::new();
        user_defined.insert(metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "ON".to_string());

        ObjectOpts {
            user_defined,
            ..current_object_opts(replication_status)
        }
    }

    fn versioned_object_opts(replication_status: ReplicationStatusType, is_latest: bool) -> ObjectOpts {
        ObjectOpts {
            num_versions: 2,
            is_latest,
            ..current_object_opts(replication_status)
        }
    }

    fn locked_versioned_object_opts(replication_status: ReplicationStatusType, is_latest: bool) -> ObjectOpts {
        let retain_until = (OffsetDateTime::now_utc() + time::Duration::days(30))
            .format(&time::format_description::well_known::Rfc3339)
            .expect("future retain-until date should format");
        let mut user_defined = HashMap::new();
        user_defined.insert(metadata_keys::OBJECT_LOCK_MODE.to_string(), "COMPLIANCE".to_owned());
        user_defined.insert(metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(), retain_until);

        ObjectOpts {
            user_defined,
            ..versioned_object_opts(replication_status, is_latest)
        }
    }

    #[tokio::test]
    async fn evaluator_allows_expired_delete_marker_after_replication_completed() {
        let evaluator = Evaluator::new(expired_marker_lifecycle());

        let events = evaluator
            .eval(&[object_opts(
                ReplicationStatusType::Completed,
                VersionPurgeStatusType::Complete,
            )])
            .await
            .expect("completed replication should allow lifecycle evaluation");

        assert_eq!(events[0].action, IlmAction::DeleteVersionAction);
    }

    #[tokio::test]
    async fn evaluator_skips_expired_delete_marker_while_replication_pending() {
        let evaluator = Evaluator::new(expired_marker_lifecycle());

        let events = evaluator
            .eval(&[object_opts(ReplicationStatusType::Pending, VersionPurgeStatusType::default())])
            .await
            .expect("pending replication should still return a lifecycle decision");

        assert_eq!(events[0].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_skips_expired_delete_marker_while_version_purge_pending() {
        let evaluator = Evaluator::new(expired_marker_lifecycle());

        let events = evaluator
            .eval(&[object_opts(ReplicationStatusType::Completed, VersionPurgeStatusType::Pending)])
            .await
            .expect("pending version purge should still return a lifecycle decision");

        assert_eq!(events[0].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_skips_expiration_days_delete_marker_while_replication_pending() {
        let evaluator = Evaluator::new(latest_expiration_lifecycle());

        let events = evaluator
            .eval(&[object_opts(ReplicationStatusType::Pending, VersionPurgeStatusType::default())])
            .await
            .expect("pending replication should still return a lifecycle decision");

        assert_eq!(events[0].action, IlmAction::NoneAction);

        let events = evaluator
            .eval(&[object_opts(
                ReplicationStatusType::Completed,
                VersionPurgeStatusType::Complete,
            )])
            .await
            .expect("completed replication should allow delete-marker expiration");

        assert_eq!(events[0].action, IlmAction::DeleteVersionAction);
    }

    #[tokio::test]
    async fn evaluator_skips_latest_expiration_while_replication_failed() {
        let evaluator = Evaluator::new(latest_expiration_lifecycle());

        let events = evaluator
            .eval(&[current_object_opts(ReplicationStatusType::Failed)])
            .await
            .expect("failed replication should still return a lifecycle decision");

        assert_eq!(events[0].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_allows_latest_expiration_after_replication_completed() {
        let evaluator = Evaluator::new(latest_expiration_lifecycle());

        let events = evaluator
            .eval(&[current_object_opts(ReplicationStatusType::Completed)])
            .await
            .expect("completed replication should allow latest expiration");

        assert_eq!(events[0].action, IlmAction::DeleteAction);
    }

    #[tokio::test]
    async fn evaluator_skips_latest_expiration_for_explicit_legal_hold_without_default_retention() {
        let evaluator =
            Evaluator::new(latest_expiration_lifecycle()).with_lock_retention(Some(lock_enabled_without_default_retention()));

        let events = evaluator
            .eval(&[locked_current_object_opts(ReplicationStatusType::Completed)])
            .await
            .expect("explicit legal hold should still produce a lifecycle decision");

        assert_eq!(events[0].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_skips_noncurrent_expiration_during_default_retention() {
        let evaluator =
            Evaluator::new(noncurrent_expiration_lifecycle()).with_lock_retention(Some(lock_enabled_with_default_retention(30)));
        let successor_time = OffsetDateTime::now_utc() - time::Duration::days(2);
        let noncurrent = ObjectOpts {
            name: "logs/object".to_string(),
            mod_time: Some(successor_time - time::Duration::days(1)),
            successor_mod_time: Some(successor_time),
            version_id: Some(Uuid::new_v4()),
            is_latest: false,
            num_versions: 1,
            ..Default::default()
        };

        let events = evaluator
            .eval(&[noncurrent])
            .await
            .expect("lifecycle evaluation should succeed");

        assert_eq!(events[0].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_allows_noncurrent_expiration_after_default_retention() {
        let evaluator =
            Evaluator::new(noncurrent_expiration_lifecycle()).with_lock_retention(Some(lock_enabled_with_default_retention(1)));
        let successor_time = OffsetDateTime::now_utc() - time::Duration::days(2);
        let noncurrent = ObjectOpts {
            name: "logs/object".to_string(),
            mod_time: Some(successor_time - time::Duration::days(1)),
            successor_mod_time: Some(successor_time),
            version_id: Some(Uuid::new_v4()),
            is_latest: false,
            num_versions: 1,
            ..Default::default()
        };

        let events = evaluator
            .eval(&[noncurrent])
            .await
            .expect("lifecycle evaluation should succeed");

        assert_eq!(events[0].action, IlmAction::DeleteVersionAction);
    }

    #[tokio::test]
    async fn evaluator_allows_noncurrent_expiration_after_retention_is_cleared() {
        let evaluator =
            Evaluator::new(noncurrent_expiration_lifecycle()).with_lock_retention(Some(lock_enabled_without_default_retention()));
        let successor_time = OffsetDateTime::now_utc() - time::Duration::days(2);
        // PutObjectRetention persists a cleared retention as empty values.
        let user_defined = HashMap::from([
            (metadata_keys::OBJECT_LOCK_MODE.to_string(), String::new()),
            (metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(), String::new()),
        ]);
        let noncurrent = ObjectOpts {
            name: "logs/object".to_string(),
            mod_time: Some(successor_time - time::Duration::days(1)),
            successor_mod_time: Some(successor_time),
            version_id: Some(Uuid::new_v4()),
            is_latest: false,
            num_versions: 1,
            user_defined,
            ..Default::default()
        };

        let events = evaluator
            .eval(&[noncurrent])
            .await
            .expect("lifecycle evaluation should succeed");

        assert_eq!(events[0].action, IlmAction::DeleteVersionAction);
    }

    #[tokio::test]
    async fn evaluator_treats_explicit_null_as_an_exact_noncurrent_identity() {
        let lifecycle = current_and_noncurrent_expiration_lifecycle();
        let now = OffsetDateTime::now_utc();
        let version_group =
            |version_id: Option<Uuid>, replication_status: ReplicationStatusType, user_defined: HashMap<String, String>| {
                vec![
                    ObjectOpts {
                        name: "logs/object".to_string(),
                        mod_time: Some(now),
                        version_id: Some(Uuid::new_v4()),
                        is_latest: true,
                        num_versions: 2,
                        replication_status: ReplicationStatusType::Completed,
                        ..Default::default()
                    },
                    ObjectOpts {
                        name: "logs/object".to_string(),
                        mod_time: Some(now - time::Duration::days(40)),
                        successor_mod_time: Some(now - time::Duration::days(3)),
                        version_id,
                        is_latest: false,
                        num_versions: 2,
                        versioned: true,
                        replication_status,
                        user_defined,
                        ..Default::default()
                    },
                ]
            };

        let events = Evaluator::new(lifecycle.clone())
            .eval(&version_group(Some(Uuid::nil()), ReplicationStatusType::Completed, HashMap::new()))
            .await
            .expect("explicit null-version lifecycle evaluation should succeed");
        assert_eq!(events[0].action, IlmAction::NoneAction);
        assert_eq!(events[1].action, IlmAction::DeleteVersionAction);

        let events = Evaluator::new(lifecycle.clone())
            .eval(&version_group(None, ReplicationStatusType::Completed, HashMap::new()))
            .await
            .expect("missing historical identity should fail closed without aborting evaluation");
        assert_eq!(events[1].action, IlmAction::NoneAction);

        let events = Evaluator::new(lifecycle.clone())
            .eval(&version_group(Some(Uuid::nil()), ReplicationStatusType::Pending, HashMap::new()))
            .await
            .expect("pending null-version replication should fail closed without aborting evaluation");
        assert_eq!(events[1].action, IlmAction::NoneAction);

        let events = Evaluator::new(lifecycle)
            .with_lock_retention(Some(lock_enabled_without_default_retention()))
            .eval(&version_group(
                Some(Uuid::nil()),
                ReplicationStatusType::Completed,
                HashMap::from([(metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "ON".to_string())]),
            ))
            .await
            .expect("locked null-version lifecycle evaluation should fail closed without aborting evaluation");
        assert_eq!(events[1].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_skips_transition_while_replication_pending() {
        let evaluator = Evaluator::new(latest_transition_lifecycle());

        let events = evaluator
            .eval(&[current_object_opts(ReplicationStatusType::Pending)])
            .await
            .expect("pending replication should still return a lifecycle decision");

        assert_eq!(events[0].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_allows_transition_after_replication_completed() {
        let evaluator = Evaluator::new(latest_transition_lifecycle());

        let events = evaluator
            .eval(&[current_object_opts(ReplicationStatusType::Completed)])
            .await
            .expect("completed replication should allow transition");

        assert_eq!(events[0].action, IlmAction::TransitionAction);
    }

    #[test]
    fn evaluator_skips_only_settled_transitioned_objects_for_transition_only_rules() {
        let transition_only = Evaluator::new(latest_transition_lifecycle());
        let transitioned = |transition_status: &str| ObjectOpts {
            transition_status: transition_status.to_string(),
            ..current_object_opts(ReplicationStatusType::Completed)
        };
        assert!(transition_only.skips_already_transitioned(&transitioned(TRANSITION_COMPLETE)));

        assert!(!transition_only.skips_already_transitioned(&transitioned(crate::TRANSITION_PENDING)));

        let restoring = ObjectOpts {
            restore_ongoing: true,
            ..transitioned(TRANSITION_COMPLETE)
        };
        assert!(!transition_only.skips_already_transitioned(&restoring));

        let restored = ObjectOpts {
            restore_expires: Some(OffsetDateTime::now_utc() + time::Duration::days(1)),
            ..transitioned(TRANSITION_COMPLETE)
        };
        assert!(!transition_only.skips_already_transitioned(&restored));

        assert!(!Evaluator::new(latest_expiration_lifecycle()).skips_already_transitioned(&transitioned(TRANSITION_COMPLETE)));
        assert!(!Evaluator::new(expired_marker_lifecycle()).skips_already_transitioned(&transitioned(TRANSITION_COMPLETE)));

        let hourly =
            Evaluator::new(latest_transition_lifecycle()).with_hourly(Some(Arc::new(crate::HourlyLifecycleConfiguration {
                version: 1,
                revision: Uuid::new_v4(),
                rules: vec![],
            })));
        assert!(!hourly.skips_already_transitioned(&transitioned(TRANSITION_COMPLETE)));

        let mut disabled_expiration = (*latest_expiration_lifecycle()).clone();
        disabled_expiration.rules[0].status = "Disabled".to_owned();
        assert!(
            Evaluator::new(Arc::new(disabled_expiration)).skips_already_transitioned(&transitioned(TRANSITION_COMPLETE)),
            "a disabled expiration rule cannot act on the object"
        );
    }

    #[tokio::test]
    async fn evaluator_still_expires_transitioned_objects_under_expiration_rules() {
        let evaluator = Evaluator::new(latest_expiration_lifecycle());
        let transitioned = ObjectOpts {
            transition_status: TRANSITION_COMPLETE.to_string(),
            ..current_object_opts(ReplicationStatusType::Completed)
        };
        assert!(!evaluator.skips_already_transitioned(&transitioned));

        let events = evaluator
            .eval(std::slice::from_ref(&transitioned))
            .await
            .expect("expiration rules must keep evaluating transitioned objects");

        assert_eq!(events[0].action, IlmAction::DeleteAction);
    }

    #[tokio::test]
    async fn evaluator_still_cleans_up_expired_restore_for_transitioned_object() {
        let evaluator = Evaluator::new(latest_transition_lifecycle());
        let transitioned = ObjectOpts {
            transition_status: TRANSITION_COMPLETE.to_string(),
            restore_expires: Some(OffsetDateTime::now_utc() - time::Duration::days(1)),
            ..current_object_opts(ReplicationStatusType::Completed)
        };
        assert!(!evaluator.skips_already_transitioned(&transitioned));

        let events = evaluator
            .eval(std::slice::from_ref(&transitioned))
            .await
            .expect("an expired restored copy must still be cleaned up");

        assert_eq!(events[0].action, IlmAction::DeleteRestoredAction);
    }

    #[tokio::test]
    async fn evaluator_counts_a_skipped_transitioned_version_as_a_newer_version() {
        let evaluator = Evaluator::new(noncurrent_transition_lifecycle());
        let now = OffsetDateTime::now_utc();
        let successor_mod_time = now - time::Duration::days(2);
        let noncurrent = |transition_status: &str| ObjectOpts {
            name: "logs/object".to_string(),
            mod_time: Some(successor_mod_time - time::Duration::days(1)),
            successor_mod_time: Some(successor_mod_time),
            version_id: Some(Uuid::new_v4()),
            is_latest: false,
            num_versions: 3,
            transition_status: transition_status.to_string(),
            replication_status: ReplicationStatusType::Completed,
            ..Default::default()
        };
        let latest = || ObjectOpts {
            version_id: Some(Uuid::new_v4()),
            is_latest: true,
            num_versions: 3,
            transition_status: TRANSITION_COMPLETE.to_string(),
            replication_status: ReplicationStatusType::Completed,
            ..Default::default()
        };
        let skipped_newer = noncurrent(TRANSITION_COMPLETE);
        let older = noncurrent("");
        assert!(evaluator.skips_already_transitioned(&latest()));
        assert!(evaluator.skips_already_transitioned(&skipped_newer));
        assert!(!evaluator.skips_already_transitioned(&older));

        let purged_newer = ObjectOpts {
            version_purge_status: VersionPurgeStatusType::Pending,
            ..noncurrent("")
        };
        let events = evaluator
            .eval(&[latest(), purged_newer, noncurrent("")])
            .await
            .expect("transition-only rules should still evaluate the older versions");
        assert_eq!(
            events[2].action,
            IlmAction::NoneAction,
            "a version that is being purged must not take the place of one to keep"
        );

        let events = evaluator
            .eval(&[latest(), skipped_newer, older])
            .await
            .expect("transition-only rules should still evaluate the older versions");

        assert_eq!(events[0].action, IlmAction::NoneAction);
        assert_eq!(events[1].action, IlmAction::NoneAction);
        assert_eq!(
            events[2].action,
            IlmAction::TransitionVersionAction,
            "an already-transitioned newer version still satisfies `NewerNoncurrentVersions`"
        );
    }

    #[tokio::test]
    async fn evaluator_skips_delete_all_versions_when_any_version_replication_pending() {
        let evaluator = Evaluator::new(all_versions_expiration_lifecycle());
        let latest = versioned_object_opts(ReplicationStatusType::Completed, true);
        let noncurrent = versioned_object_opts(ReplicationStatusType::Pending, false);

        let events = evaluator
            .eval(&[latest, noncurrent])
            .await
            .expect("pending noncurrent replication should still return lifecycle decisions");

        assert_eq!(events[0].action, IlmAction::NoneAction);
        assert_eq!(events[1].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_allows_delete_all_versions_when_all_versions_replication_completed() {
        let evaluator = Evaluator::new(all_versions_expiration_lifecycle());
        let latest = versioned_object_opts(ReplicationStatusType::Completed, true);
        let noncurrent = versioned_object_opts(ReplicationStatusType::Completed, false);

        let events = evaluator
            .eval(&[latest, noncurrent])
            .await
            .expect("completed replication should allow delete-all lifecycle decision");

        assert_eq!(events[0].action, IlmAction::DeleteAllVersionsAction);
        assert_eq!(events[1].action, IlmAction::NoneAction);
    }

    #[tokio::test]
    async fn evaluator_skips_delete_all_versions_for_explicit_retention_without_default_retention() {
        let evaluator = Evaluator::new(all_versions_expiration_lifecycle())
            .with_lock_retention(Some(lock_enabled_without_default_retention()));
        let latest = versioned_object_opts(ReplicationStatusType::Completed, true);
        let noncurrent = locked_versioned_object_opts(ReplicationStatusType::Completed, false);

        let events = evaluator
            .eval(&[latest, noncurrent])
            .await
            .expect("explicit retention should still produce lifecycle decisions");

        assert_eq!(events[0].action, IlmAction::NoneAction);
        assert_eq!(events[1].action, IlmAction::NoneAction);
    }
}
