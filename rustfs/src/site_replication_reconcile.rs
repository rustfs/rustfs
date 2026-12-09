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

//! Startup and periodic reconciliation of site-replication wiring.
//!
//! The reconcilers themselves live in `admin::handlers::site_replication`, next to the
//! site-replication state they repair. Startup runs in this (infra) layer and must not
//! reach up into the admin (interface) layer, so the direction is inverted here: this
//! module owns the schedule and the contract, and the admin layer registers its
//! implementations into it from `register_site_replication_route`. That registration
//! happens while the admin router is built, which `init_startup_http_servers` does before
//! `init_startup_runtime_services` calls in — so the hooks are always installed by the
//! time startup reconciles.

use std::future::Future;
use std::pin::Pin;
use std::sync::OnceLock;
use std::time::Duration;

use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::warn;

pub(crate) const RECONCILE_INTERVAL: Duration = Duration::from_secs(600);
pub(crate) const RETRY_DRAIN_INTERVAL: Duration = Duration::from_secs(30);

/// A reconciler reports its own failures; the outcome carries no value because neither
/// caller can act on one — a site that cannot repair its replication wiring still serves S3.
type ReconcileHook = fn() -> Pin<Box<dyn Future<Output = ()> + Send>>;

static RECONCILER: OnceLock<ReconcileHook> = OnceLock::new();
static RETRY_DRAINER: OnceLock<ReconcileHook> = OnceLock::new();

/// Install the admin layer's reconciler. Idempotent: a second call is ignored, which keeps
/// repeated router construction (tests, the embedded server) from panicking.
pub(crate) fn register_site_replication_reconciler(reconcile: ReconcileHook) {
    let _ = RECONCILER.set(reconcile);
}

/// Install the admin layer's lightweight retry drain. Idempotent for the same
/// reason as [`register_site_replication_reconciler`].
pub(crate) fn register_site_replication_retry_drainer(drain: ReconcileHook) {
    let _ = RETRY_DRAINER.set(drain);
}

/// Repair drifted site-replication wiring, immediately and then on a timer.
///
/// The first pass runs inside the spawned task rather than on the caller's path: it walks
/// every bucket, so awaiting it would delay the rest of startup in proportion to bucket
/// count. It is also spawned unconditionally, including when IAM bootstrap was deferred —
/// a node that recovers IAM in the background would otherwise keep self-pointing rules
/// until someone restarted it. The reconciler itself returns early while IAM or the object
/// store are still unavailable, so an early tick is silent rather than noisy.
///
/// Later passes are no-ops once the wiring matches — the bucket pass compares the serialized
/// targets and rule set before writing — so a healthy deployment reads and writes nothing.
#[allow(dead_code)]
pub(crate) fn spawn_site_replication_reconcile_task(ctx: CancellationToken) {
    spawn_site_replication_reconcile_task_with_immediate(ctx, true);
}

pub(crate) fn spawn_site_replication_reconcile_task_for_endpoints(
    ctx: CancellationToken,
    endpoint_pools: &crate::storage_api::cluster::EndpointServerPools,
) {
    let total_drives: usize = endpoint_pools.as_ref().iter().map(|p| p.endpoints.as_ref().len()).sum();
    let is_pool0_leader = endpoint_pools
        .as_ref()
        .first()
        .is_some_and(|p| p.endpoints.as_ref().first().is_some_and(|e| e.is_local));
    if total_drives >= 256 && !is_pool0_leader {
        // On large clusters (>=256 drives), every node running the 30s retry
        // drainer and periodic reconciler contends on the single erasure set
        // owning `.rustfs.sys/config/site-replication/state.json`. Gate the
        // cluster-wide background loops to the pool-0 leader; admin API calls
        // on any node still read and mutate state directly.
        return;
    }
    let startup_delay = if total_drives >= 256 {
        Some(Duration::from_secs(60))
    } else {
        None
    };
    spawn_site_replication_reconcile_task_with_schedule(ctx, startup_delay.is_none(), startup_delay);
}

fn spawn_site_replication_reconcile_task_with_immediate(ctx: CancellationToken, run_immediately: bool) {
    spawn_site_replication_reconcile_task_with_schedule(ctx, run_immediately, None);
}

fn spawn_site_replication_reconcile_task_with_schedule(
    ctx: CancellationToken,
    run_immediately: bool,
    startup_delay: Option<Duration>,
) {
    if RECONCILER.get().is_none() {
        warn!("site replication reconciler is not registered; periodic reconcile disabled");
        return;
    }

    spawn_reconcile_loop(
        ctx.clone(),
        RECONCILE_INTERVAL,
        &RECONCILER,
        if run_immediately {
            Duration::ZERO
        } else {
            startup_delay.unwrap_or(RECONCILE_INTERVAL)
        },
    );

    if RETRY_DRAINER.get().is_none() {
        warn!("site replication retry drainer is not registered; periodic retry drain disabled");
        return;
    }
    spawn_reconcile_loop(ctx, RETRY_DRAIN_INTERVAL, &RETRY_DRAINER, startup_delay.unwrap_or(RETRY_DRAIN_INTERVAL));
}

fn spawn_reconcile_loop(
    ctx: CancellationToken,
    interval: Duration,
    hook: &'static OnceLock<ReconcileHook>,
    initial_delay: Duration,
) {
    tokio::spawn(async move {
        let first_tick = Instant::now() + initial_delay;
        let mut ticker = tokio::time::interval_at(first_tick, interval);
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);

        loop {
            tokio::select! {
                _ = ctx.cancelled() => break,
                // The heavy reconciler owns the startup repair pass. The lightweight
                // retry drain starts on its normal cadence so it cannot steal that
                // first lifecycle lock and defer bucket/IAM repair for a full interval.
                _ = ticker.tick() => {
                    if let Some(reconcile) = hook.get() {
                        reconcile().await;
                    }
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn retry_drain_runs_faster_than_heavy_reconcile() {
        assert!(RETRY_DRAIN_INTERVAL < RECONCILE_INTERVAL);
        assert!(RETRY_DRAIN_INTERVAL <= Duration::from_secs(60));
    }
}
