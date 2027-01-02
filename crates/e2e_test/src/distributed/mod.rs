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

//! 4-node 4-drive distributed e2e coverage.
//!
//! Selected by `[profile.e2e-distributed]` and run from
//! `.github/workflows/e2e-distributed.yml`. Excluded from `e2e-full` because
//! each case starts four real `rustfs` processes.

#[cfg(all(feature = "catalog-fault-worker", unix))]
mod catalog_fault_acceptance_test;
#[cfg(all(feature = "catalog-fault-worker", unix))]
mod catalog_fault_worker;
mod chaos_test;
mod compression_observability_shutdown_test;
mod concurrency_stability_test;
mod concurrent_data_movement_test;
mod data_integrity_movement_test;
mod expand_decommission_rebalance_test;
mod extra_test;
mod harness;
mod heal_test;
mod internode_tls_test;
mod multipart_fence_acceptance_test;
mod multipart_rpc_delay_test;
mod object_lock_test;
mod observability_test;
mod overwrite_rollback_test;
mod protocol_switch_distributed_test;
mod publication_log;
mod replication_delete_marker_test;
mod replication_quota_test;
mod rpc_secret_rotation_test;
mod s3_basic_test;
mod s3_during_data_movement_test;
mod scanner_cluster_observation_test;
mod scanner_heal_topology_fixture;
mod scanner_heal_topology_test;
mod scanner_heal_topology_tier_test;
mod scanner_peer_bucket_fixture;
pub(crate) use scanner_peer_bucket_fixture::ScannerBarrier;
mod scanner_peer_bucket_test;
mod scanner_remote_progress_test;
mod site_replication_test;
mod table_catalog_test;
mod upgrade_test;
mod versioning_test;
