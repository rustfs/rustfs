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

mod config;
#[cfg(any(test, feature = "test-support"))]
pub mod fault_observation;
mod periodic;
mod periodic_runtime;
mod worker;

pub use config::*;
pub use periodic::{
    VectorMaintenanceActiveBucketCursor, VectorMaintenanceDiscoveryCursor, VectorMaintenanceDiscoveryFailure,
    VectorMaintenancePreparationKind, VectorMaintenanceResourceGcStage, VectorMaintenanceResourceStage, VectorMaintenanceSource,
    VectorMaintenanceTarget, VectorMaintenanceTargetPage, VectorTextBuildRequests,
};
#[cfg(any(test, feature = "test-support"))]
pub use periodic::{VectorMaintenancePassReport, VectorMaintenanceQueuedTarget, VectorMaintenanceScheduler};
#[cfg(any(test, feature = "test-support"))]
pub use periodic_runtime::run_vector;
pub use periodic_runtime::{finish_owned_catalog_pass, spawn_vector_maintenance, tick_delay, wait_for_tick};
pub use worker::*;

#[cfg(any(test, feature = "test-support"))]
pub use fault_observation::{
    VectorMaintenanceCompletionObserver, VectorMaintenanceCompletionSnapshot, VectorMaintenanceGcLockSnapshot,
    VectorMaintenanceObservedSourceKind,
};
