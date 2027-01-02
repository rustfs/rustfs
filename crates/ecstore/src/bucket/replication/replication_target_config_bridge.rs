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

use rustfs_gateway_types::persistence::PersistedReplicationConfiguration;
use std::collections::HashSet;

use super::replication_config_boundary::{ObjectOpts, ReplicationConfigurationExt, is_derived_deployment_id};
use super::replication_filemeta_boundary::ReplicationType;
use super::replication_target_boundary::{BucketTarget, BucketTargets};

pub(crate) struct ReplicationTargetConfigBridge;

impl ReplicationTargetConfigBridge {
    /// The targets the enabled rules replicate to. A target named only by a
    /// disabled rule may be removed, so it is not counted as in use.
    pub(crate) fn rule_target_arns(config: &PersistedReplicationConfiguration) -> HashSet<String> {
        config
            .filter_target_arns(&ObjectOpts {
                op_type: ReplicationType::All,
                ..Default::default()
            })
            .into_iter()
            .collect()
    }

    /// The targets a version's unfinished replication is still owed to: those
    /// an enabled rule replicates to, and those a disabled rule names while
    /// the target is still defined (the rule is paused, and re-enabling it
    /// resumes them).
    ///
    /// Every other target has been given up by the operator, whether the
    /// target definition was kept or not: its rule was removed, or its rule
    /// is disabled and the target itself is gone. No new work is decided for
    /// it, so its stored status is dropped at the next writeback that did not
    /// reach it, a retry journal stops replaying to it, and a version purge
    /// pending on it is abandoned. This one rule decides all three, for an
    /// object version, a delete marker and a version purge alike.
    pub(crate) fn owed_target_arns(
        config: &PersistedReplicationConfiguration,
        defined_targets: &HashSet<String>,
    ) -> HashSet<String> {
        let mut owed = Self::rule_target_arns(config);
        owed.extend(
            config
                .configured_target_arns()
                .into_iter()
                .filter(|arn| defined_targets.contains(arn)),
        );
        owed
    }

    /// The targets a pending version purge is still owed to: the
    /// [owed](Self::owed_target_arns) ones, and the former targets of a site.
    ///
    /// Site replication can list a peer under an ID derived from its endpoint
    /// until it learns the real one. Then the rule names a new target for the
    /// same destination, and the former one stays defined without a rule. The
    /// operator did not give it up. Objects and delete markers are replicated
    /// again through the new target. A purge is bound to the ARN it was
    /// admitted for, so it has to be delivered through the former one: finished
    /// locally, it would leave the version on the peer for good.
    pub(crate) fn purge_owed_target_arns(config: &PersistedReplicationConfiguration, targets: &BucketTargets) -> HashSet<String> {
        let defined: HashSet<String> = targets.targets.iter().map(|target| target.arn.clone()).collect();
        let owed = Self::owed_target_arns(config, &defined);
        let former = targets
            .targets
            .iter()
            .filter(|target| {
                targets
                    .targets
                    .iter()
                    .any(|current| owed.contains(&current.arn) && is_former_target_of(target, current))
            })
            .map(|target| target.arn.clone());
        former.chain(owed.iter().cloned()).collect()
    }

    pub(crate) fn target_is_used_by_rules(config: &PersistedReplicationConfiguration, arn: &str) -> bool {
        Self::rule_target_arns(config).contains(arn)
    }
}

/// Whether site replication defined `target` for the destination of `current`
/// before it knew the real deployment ID of that site. Both then use the
/// account of site replication, which an operator target does not.
fn is_former_target_of(target: &BucketTarget, current: &BucketTarget) -> bool {
    let account = |target: &BucketTarget| target.credentials.as_ref().map(|credentials| credentials.access_key.clone());
    is_derived_deployment_id(target.deployment_id.trim())
        && !current.deployment_id.trim().is_empty()
        && !is_derived_deployment_id(current.deployment_id.trim())
        && target.target_type == current.target_type
        && target.target_bucket == current.target_bucket
        && target.secure == current.secure
        && target.endpoint == current.endpoint
        && account(target).is_some()
        && account(target) == account(current)
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_gateway_types::persistence::{PersistedReplicationDestination, PersistedReplicationRule};

    #[test]
    fn target_config_bridge_matches_role_target() {
        let config = PersistedReplicationConfiguration {
            role: " arn:target ".to_string(),
            rules: Vec::new(),
        };

        assert!(ReplicationTargetConfigBridge::target_is_used_by_rules(&config, "arn:target"));
        assert!(!ReplicationTargetConfigBridge::target_is_used_by_rules(&config, "arn:other"));
    }

    #[test]
    fn a_target_named_only_by_a_disabled_rule_is_not_in_use() {
        let rule = |id: &str, arn: &str, status: &str| PersistedReplicationRule {
            delete_marker_replication: None,
            delete_replication: None,
            destination: PersistedReplicationDestination {
                bucket: arn.to_string(),
                ..Default::default()
            },
            existing_object_replication: None,
            filter: None,
            id: Some(id.to_string()),
            prefix: Some(String::new()),
            priority: Some(1),
            source_selection_criteria: None,
            status: status.to_string(),
        };
        let config = PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![rule("live", "arn:live", "Enabled"), rule("off", "arn:off", "Disabled")],
        };

        assert_eq!(
            ReplicationTargetConfigBridge::rule_target_arns(&config),
            HashSet::from(["arn:live".to_string()])
        );
        assert!(!ReplicationTargetConfigBridge::target_is_used_by_rules(&config, "arn:off"));

        // A purge stays owed to the disabled rule's target only while that
        // target is still defined.
        assert_eq!(
            ReplicationTargetConfigBridge::owed_target_arns(&config, &HashSet::new()),
            HashSet::from(["arn:live".to_string()])
        );
        assert_eq!(
            ReplicationTargetConfigBridge::owed_target_arns(&config, &HashSet::from(["arn:off".to_string()])),
            HashSet::from(["arn:live".to_string(), "arn:off".to_string()])
        );
    }

    /// A purge is also owed to the former target of a site that an enabled or a
    /// paused rule still names. Objects and markers are not: the current target
    /// gets them again.
    #[test]
    fn a_purge_is_owed_to_the_former_target_of_a_site() {
        use super::super::replication_target_boundary::{BucketTargetType, Credentials};

        const FORMER: &str = "arn:minio:replication::0f3c9a5be1d27486:photos";
        const CURRENT: &str = "arn:minio:replication::9f0c6b1e-5a77-4d2e-8f3b-1c2d3e4f5a6b:photos";
        let target = |arn: &str| BucketTarget {
            arn: arn.to_string(),
            deployment_id: arn.split(':').nth(4).expect("deployment ID").to_string(),
            endpoint: "site-b.example.com:9000".to_string(),
            secure: true,
            target_bucket: "photos".to_string(),
            target_type: BucketTargetType::ReplicationService,
            credentials: Some(Credentials {
                access_key: "site-replicator-0".to_string(),
                secret_key: "secret".to_string(),
                session_token: None,
                expiration: None,
            }),
            ..Default::default()
        };
        let config = |status: &str| PersistedReplicationConfiguration {
            role: String::new(),
            rules: vec![PersistedReplicationRule {
                delete_marker_replication: None,
                delete_replication: None,
                destination: PersistedReplicationDestination {
                    bucket: CURRENT.to_string(),
                    ..Default::default()
                },
                existing_object_replication: None,
                filter: None,
                id: Some("site-repl-9f0c6b1e-5a77-4d2e-8f3b-1c2d3e4f5a6b".to_string()),
                prefix: Some(String::new()),
                priority: Some(1),
                source_selection_criteria: None,
                status: status.to_string(),
            }],
        };
        let arns = |arns: &[&str]| arns.iter().map(|arn| (*arn).to_string()).collect::<HashSet<_>>();
        let both = BucketTargets {
            targets: vec![target(FORMER), target(CURRENT)],
        };
        for status in ["Enabled", "Disabled"] {
            let config = config(status);
            assert_eq!(
                ReplicationTargetConfigBridge::purge_owed_target_arns(&config, &both),
                arns(&[FORMER, CURRENT])
            );
            assert_eq!(
                ReplicationTargetConfigBridge::owed_target_arns(&config, &arns(&[FORMER, CURRENT])),
                arns(&[CURRENT])
            );
        }

        // The site left: no rule names its current target any more.
        let removed = PersistedReplicationConfiguration {
            role: String::new(),
            rules: Vec::new(),
        };
        assert!(ReplicationTargetConfigBridge::purge_owed_target_arns(&removed, &both).is_empty());
        // Only the former target is kept: nothing says where the site is now.
        let former = BucketTargets {
            targets: vec![target(FORMER)],
        };
        assert_eq!(
            ReplicationTargetConfigBridge::purge_owed_target_arns(&config("Enabled"), &former),
            arns(&[CURRENT])
        );
    }
}
