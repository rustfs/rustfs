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

use crate::config::ObjectOpts;
use rustfs_gateway_types::dto::Status;
use rustfs_gateway_types::persistence::PersistedReplicationRule;

pub trait ReplicationRuleExt {
    fn prefix(&self) -> &str;
    fn metadata_replicate(&self, obj: &ObjectOpts) -> bool;
}

impl ReplicationRuleExt for PersistedReplicationRule {
    /// The rule's key prefix: `Filter.Prefix`, else `Filter.And.Prefix`, else
    /// the deprecated top-level `Prefix` of a V1 rule written without a
    /// `<Filter>` (backlog#2367 C-2). A rule that carries both keeps AWS's
    /// precedence: the `<Filter>` is authoritative.
    ///
    /// An empty `Filter.Prefix` counts as absent, as in MinIO's
    /// `Rule.Prefix()`: minio-go writes `<Prefix></Prefix>` into every
    /// filter and puts the prefix a user asked for inside `<And>`.
    fn prefix(&self) -> &str {
        let Some(filter) = &self.filter else {
            return self.prefix.as_deref().unwrap_or("");
        };
        match filter.prefix.as_deref() {
            Some(prefix) if !prefix.is_empty() => prefix,
            _ => filter.and.as_ref().and_then(|and| and.prefix.as_deref()).unwrap_or(""),
        }
    }

    fn metadata_replicate(&self, obj: &ObjectOpts) -> bool {
        if !obj.replica {
            return true;
        }

        self.source_selection_criteria.as_ref().is_some_and(|s| {
            s.replica_modifications
                .as_ref()
                .is_some_and(|r| r.status == Status::ENABLED.as_str())
        })
    }
}
