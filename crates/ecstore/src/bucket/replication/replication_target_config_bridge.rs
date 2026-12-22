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

use super::replication_config_boundary::{ObjectOpts, ReplicationConfigurationExt};
use super::replication_filemeta_boundary::ReplicationType;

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

    pub(crate) fn target_is_used_by_rules(config: &PersistedReplicationConfiguration, arn: &str) -> bool {
        Self::rule_target_arns(config).contains(arn)
    }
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
}
