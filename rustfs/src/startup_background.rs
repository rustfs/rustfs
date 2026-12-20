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

use crate::bitrot_selftest::run_startup_bitrot_self_test;
use crate::module_switches::{
    bitrot_selftest_enabled_from_env, bitrot_selftest_strict_from_env, heal_enabled_from_env,
    is_on_demand_migration_module_enabled, scanner_enabled_from_env,
};
use crate::on_demand_migration::OnDemandMigrationSys;
use crate::on_demand_migration::backfill::{
    BackfillRunner, EcstoreBackfillStorage, SysBackfillContexts, install_global_backfill_runner, spawn_backfill_recovery_loop,
};
use crate::storage_api::startup::background::{ECStore, set_workload_admission_snapshot_provider};
use crate::workload_admission::RustFsWorkloadAdmissionSnapshotProvider;
use rustfs_concurrency::WorkloadAdmissionSnapshotProvider;
use rustfs_heal::{
    create_ahm_services_cancel_token, heal::storage::ECStoreHealStorage, init_heal_manager_with_workload_provider,
};
use std::{
    io::Result,
    sync::{Arc, OnceLock},
};
use tracing::{debug, info};

const LOG_COMPONENT_MAIN: &str = "main";
const LOG_SUBSYSTEM_STARTUP: &str = "startup";
const EVENT_BACKGROUND_SERVICES_CONFIGURED: &str = "background_services_configured";
const EVENT_ODM_BACKFILL_RECOVERY_CONFIGURED: &str = "odm_backfill_recovery_configured";

static BACKGROUND_NODE_ADMISSION: OnceLock<Arc<rustfs_concurrency::adaptive::NodeAdmission>> = OnceLock::new();

pub(crate) fn background_node_admission() -> Option<Arc<rustfs_concurrency::adaptive::NodeAdmission>> {
    BACKGROUND_NODE_ADMISSION.get().cloned()
}

#[cfg(test)]
pub(crate) fn install_background_node_admission_for_test(owner: Arc<rustfs_concurrency::adaptive::NodeAdmission>) {
    assert!(
        BACKGROUND_NODE_ADMISSION.set(owner).is_ok(),
        "test requires an unpublished background owner"
    );
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
struct BackgroundServicePlan {
    scanner_enabled: bool,
    heal_enabled: bool,
    heal_manager_enabled: bool,
}

fn resolve_background_service_plan(scanner_enabled: bool, heal_enabled: bool) -> BackgroundServicePlan {
    BackgroundServicePlan {
        scanner_enabled,
        heal_enabled,
        heal_manager_enabled: scanner_enabled || heal_enabled,
    }
}

pub(crate) async fn init_background_service_runtime(store: Arc<ECStore>) -> Result<bool> {
    // Pin the bitrot algorithms before anything can write or verify a shard:
    // the check costs well under a millisecond, and in strict mode a drifted
    // build must abort here rather than after it has touched data
    // (rustfs/backlog#1873).
    run_startup_bitrot_self_test(bitrot_selftest_enabled_from_env(), bitrot_selftest_strict_from_env()).await?;

    let background_cancel = create_ahm_services_cancel_token();

    let plan = resolve_background_service_plan(scanner_enabled_from_env(), heal_enabled_from_env());

    let workload_provider: Arc<dyn WorkloadAdmissionSnapshotProvider + Send + Sync> =
        Arc::new(RustFsWorkloadAdmissionSnapshotProvider);
    let _ = set_workload_admission_snapshot_provider(workload_provider.clone());
    rustfs_scanner::set_scanner_workload_admission_snapshot_provider(workload_provider.clone());

    if plan.heal_manager_enabled {
        let adaptive = rustfs_utils::get_env_bool("RUSTFS_HEAL_ADAPTIVE_ADMISSION", false);
        #[cfg(not(any(target_os = "linux", all(test, unix))))]
        if adaptive {
            return Err(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "adaptive heal admission requires Linux cgroup v2",
            ));
        }
        #[cfg(any(target_os = "linux", all(test, unix)))]
        let admission = adaptive.then(|| rustfs_concurrency::adaptive::NodeAdmission::new(crate::background_admission::MAXIMUM));
        #[cfg(not(any(target_os = "linux", all(test, unix))))]
        let admission = None;
        #[cfg(any(target_os = "linux", all(test, unix)))]
        let memory = admission
            .as_ref()
            .map(|_| crate::storage_api::startup::background::BackgroundMemoryBudget::new());
        #[cfg(any(target_os = "linux", all(test, unix)))]
        if let Some(memory) = &memory
            && !memory.install()
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "background memory admission is already initialized",
            ));
        }
        let heal_storage = Arc::new(ECStoreHealStorage::new(store.clone()).with_admission(admission.clone()));
        init_heal_manager_with_workload_provider(heal_storage, None, Some(workload_provider.clone())).await?;
        if let Some(admission) = &admission
            && (BACKGROUND_NODE_ADMISSION.set(admission.clone()).is_err()
                || !rustfs_scanner::set_scanner_node_admission(admission.clone()))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::AlreadyExists,
                "background node admission is already initialized",
            ));
        }
        #[cfg(any(target_os = "linux", all(test, unix)))]
        if let (Some(admission), Some(memory)) = (admission, memory) {
            crate::background_admission::start(admission, memory, store.clone(), background_cancel.clone(), workload_provider);
        }
        if plan.heal_enabled {
            let recovery_store = Arc::clone(&store);
            let cancel = background_cancel.clone();
            tokio::spawn(async move {
                if !cancel.is_cancelled() && recovery_store.setup_is_dist_erasure().await {
                    recovery_store
                        .repair_quota_replicas_on_startup(&cancel, background_node_admission().as_ref())
                        .await;
                }
            });
        }
    }

    let heal_manager_reason = if plan.heal_enabled {
        "heal_switch"
    } else if plan.scanner_enabled {
        "scanner_dependency"
    } else {
        "disabled"
    };
    info!(
        target: "rustfs::main::run",
        event = EVENT_BACKGROUND_SERVICES_CONFIGURED,
        component = LOG_COMPONENT_MAIN,
        subsystem = LOG_SUBSYSTEM_STARTUP,
        configured_scanner = plan.scanner_enabled,
        configured_heal = plan.heal_enabled,
        scanner = if plan.scanner_enabled { "enabled" } else { "disabled" },
        scanner_usage_lifecycle_replication = if plan.scanner_enabled { "enabled" } else { "paused" },
        heal_manager = if plan.heal_manager_enabled { "started" } else { "not_started" },
        mrf_consumer = if plan.heal_manager_enabled { "started" } else { "not_started" },
        heal_manager_reason,
        "Background service startup resolved"
    );

    init_on_demand_migration_backfill_runtime(store).await;

    if plan.heal_manager_enabled {
        let _ = crate::foreground_observation::start_sampler(background_cancel);
    }

    Ok(plan.scanner_enabled)
}

/// Installs the backfill runner (admin start/cancel/status need it even
/// while the module switch is off, to read checkpoints) and, with the switch
/// on, the recovery loop that takes over expired leases (rustfs/backlog#2159).
async fn init_on_demand_migration_backfill_runtime(store: Arc<ECStore>) {
    let storage = EcstoreBackfillStorage::new(store);
    let contexts = Arc::new(SysBackfillContexts::new(storage.clone(), OnDemandMigrationSys::get()));
    let runner = BackfillRunner::for_local_node(storage, contexts).await;
    if !install_global_backfill_runner(runner.clone()) {
        debug!(
            target: "rustfs::main::run",
            event = EVENT_ODM_BACKFILL_RECOVERY_CONFIGURED,
            component = LOG_COMPONENT_MAIN,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            state = "already_installed",
            "On-demand migration backfill runner already installed"
        );
        return;
    }
    let module_enabled = is_on_demand_migration_module_enabled();
    let node = runner.node().to_string();
    let state = if !module_enabled {
        "skipped_module_disabled"
    } else if spawn_backfill_recovery_loop(runner) {
        "started"
    } else {
        "skipped_no_cancel_token"
    };
    info!(
        target: "rustfs::main::run",
        event = EVENT_ODM_BACKFILL_RECOVERY_CONFIGURED,
        component = LOG_COMPONENT_MAIN,
        subsystem = LOG_SUBSYSTEM_STARTUP,
        state = state,
        module_enabled = module_enabled,
        node = %node,
        "On-demand migration backfill recovery configured"
    );
}

#[cfg(test)]
mod tests {
    use super::{BackgroundServicePlan, resolve_background_service_plan};

    #[test]
    fn enabling_both_switches_starts_scanner_and_heal_manager() {
        assert_eq!(
            resolve_background_service_plan(true, true),
            BackgroundServicePlan {
                scanner_enabled: true,
                heal_enabled: true,
                heal_manager_enabled: true,
            }
        );
    }

    #[test]
    fn scanner_requires_the_heal_manager_and_mrf_consumer() {
        assert_eq!(
            resolve_background_service_plan(true, false),
            BackgroundServicePlan {
                scanner_enabled: true,
                heal_enabled: false,
                heal_manager_enabled: true,
            }
        );
    }

    #[test]
    fn disabling_scanner_keeps_heal_manager_when_explicitly_enabled() {
        assert_eq!(
            resolve_background_service_plan(false, true),
            BackgroundServicePlan {
                scanner_enabled: false,
                heal_enabled: true,
                heal_manager_enabled: true,
            }
        );
    }

    #[test]
    fn disabling_both_background_switches_skips_heal_manager() {
        assert_eq!(
            resolve_background_service_plan(false, false),
            BackgroundServicePlan {
                scanner_enabled: false,
                heal_enabled: false,
                heal_manager_enabled: false,
            }
        );
    }
}
