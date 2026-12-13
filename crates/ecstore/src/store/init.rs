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

use super::*;
use crate::core::pools::{
    PoolMetaReplicaState, PoolMetaWriteState, local_decommission_queue_prefix, persist_pool_meta_identity_for_attested_pools,
    persist_pool_meta_identity_for_startup, pool_meta_has_active_decommission,
};
use crate::disk::format::{FormatBackend, FormatV3};
use crate::erasure::coding::encode::init_encode_queue_budget;
use crate::layout::{disks_layout::DisksLayout, endpoints::SetupType};
use crate::runtime::instance::InstanceContext;
use crate::runtime::sources as runtime_sources;
use crate::storage_api_contracts::{namespace::NamespaceLocking as _, object::EcstoreObjectIO};
use rustfs_config::server_config::KVS;
use rustfs_credentials::{RPC_SECRET_REQUIRED_OPERATOR_MESSAGE, try_get_rpc_token};
use std::collections::HashSet;
use std::future::Future;
use std::path::Path;
use tracing::{Instrument as _, debug, error, info, warn};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_STORE_INIT: &str = "store_init";
const EVENT_DECOMMISSION_RESUME_RETRY: &str = "decommission_resume_retry";
const EVENT_STORE_FORMAT_RETRY: &str = "store_format_retry";
const EVENT_ECSTORE_INIT_STATUS: &str = "ecstore_init_status";
const EVENT_STORE_RPC_SECRET_PREFLIGHT_FAILED: &str = "store_rpc_secret_preflight_failed";

pub(super) fn pool_first_endpoint_is_local(pool: &crate::layout::endpoints::PoolEndpoints) -> bool {
    pool.endpoints.as_ref().first().is_some_and(|endpoint| endpoint.is_local)
}

fn startup_pool_drive_counts(endpoint_pools: &EndpointServerPools) -> Vec<usize> {
    endpoint_pools.as_ref().iter().map(|pool| pool.drives_per_set).collect()
}

pub(super) fn resolve_startup_pool_defaults(endpoint_pools: &EndpointServerPools) -> Result<Vec<usize>> {
    resolve_startup_pool_defaults_with(endpoint_pools, ECStore::validate_startup_storage_class)
}

fn resolve_startup_pool_defaults_with(
    endpoint_pools: &EndpointServerPools,
    validate: impl FnOnce(&EndpointServerPools) -> Result<()>,
) -> Result<Vec<usize>> {
    validate(endpoint_pools)?;
    let drive_counts = startup_pool_drive_counts(endpoint_pools);
    drive_counts.into_iter().map(ec_drives_no_config).collect()
}

/// Fail fast when the topology spans remote nodes but no internode RPC secret
/// resolves. Every remote format read would otherwise fail client-side with
/// "No valid auth token" and startup would retry for minutes before dying with
/// a misleading "erasure read quorum" error (issues #4939, #5153).
pub(super) fn preflight_startup_rpc_secret(endpoint_pools: &EndpointServerPools) -> Result<()> {
    preflight_startup_rpc_secret_with(endpoint_pools, try_get_rpc_token)
}

fn preflight_startup_rpc_secret_with(
    endpoint_pools: &EndpointServerPools,
    resolve_rpc_token: impl FnOnce() -> std::io::Result<String>,
) -> Result<()> {
    let has_remote_endpoint = endpoint_pools
        .as_ref()
        .iter()
        .flat_map(|pool| pool.endpoints.as_ref().iter())
        .any(|endpoint| !endpoint.is_local);

    if !has_remote_endpoint {
        return Ok(());
    }

    match resolve_rpc_token() {
        Ok(_) => Ok(()),
        Err(err) => {
            // The message prefix must stay aligned with the runtime log in
            // cluster/rpc/http_auth.rs: the log-analyzer `rpc-secret-resolution`
            // rule anchors on it, and this preflight aborts before that log
            // would ever be emitted.
            error!(
                event = EVENT_STORE_RPC_SECRET_PREFLIGHT_FAILED,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_STORE_INIT,
                "RPC auth secret resolution failed: {err}; {RPC_SECRET_REQUIRED_OPERATOR_MESSAGE}"
            );
            Err(Error::other(format!(
                "store init aborted: endpoints include remote nodes but {err}; {RPC_SECRET_REQUIRED_OPERATOR_MESSAGE}"
            )))
        }
    }
}

const LOCAL_DECOMMISSION_RESUME_RETRY_DELAY: Duration = Duration::from_secs(5);
const LOCAL_DECOMMISSION_WATCHDOG_INTERVAL: Duration = Duration::from_secs(5);
const LOCAL_DECOMMISSION_WATCHDOG_LARGE_CLUSTER_INTERVAL: Duration = Duration::from_secs(60);
const LOCAL_DECOMMISSION_WATCHDOG_MAX_RETRY_DELAY: Duration = Duration::from_secs(60 * 5);
const REBALANCE_INITIAL_RESUME_DELAY: Duration = Duration::from_secs(10);
const REBALANCE_RESUME_RETRY_DELAY: Duration = Duration::from_secs(10);

pub(super) fn should_retry_format_load(err: &Error) -> bool {
    !matches!(
        err,
        Error::CorruptedFormat | Error::UnsupportedSnsdExpansion { .. } | Error::PoolTopologyMismatch { .. }
    )
}

pub(super) fn format_load_retry_exhausted(err: &Error, retries: u32) -> bool {
    retries >= 10 && !matches!(err, Error::ErasureReadQuorum | Error::FirstDiskWait | Error::NotFirstDisk)
}

fn should_auto_start_rebalance_after_init(decommission_running: bool, rebalance_resume_required: bool) -> bool {
    rebalance_resume_required && !decommission_running
}

fn should_defer_rebalance_auto_start(distributed: bool, fleet_proof_available: bool) -> bool {
    distributed && !fleet_proof_available
}

async fn wait_for_local_decommission_resume_delay(rx: &CancellationToken, delay: Duration) -> bool {
    tokio::select! {
        _ = rx.cancelled() => false,
        _ = tokio::time::sleep(delay) => true,
    }
}

fn local_decommission_watchdog_retry_delay(consecutive_failures: u32) -> Duration {
    let exponent = consecutive_failures.saturating_sub(1).min(6);
    LOCAL_DECOMMISSION_RESUME_RETRY_DELAY
        .saturating_mul(1_u32 << exponent)
        .min(LOCAL_DECOMMISSION_WATCHDOG_MAX_RETRY_DELAY)
}

async fn wait_for_rebalance_resume_delay(rx: &CancellationToken, delay: Duration) -> bool {
    tokio::select! {
        _ = rx.cancelled() => false,
        _ = tokio::time::sleep(delay) => true,
    }
}

async fn wait_for_rebalance_resume_retry(rx: &CancellationToken) -> bool {
    wait_for_rebalance_resume_delay(rx, REBALANCE_RESUME_RETRY_DELAY).await
}

fn resolve_store_init_stage_result(result: Result<()>, stage: &str) -> Result<()> {
    result.map_err(|err| Error::other(format!("store init failed during {stage}: {err}")))
}

async fn load_pool_meta_for_startup<S>(
    pools: Vec<Arc<S>>,
    write_state: &mut PoolMetaWriteState,
) -> Result<(PoolMeta, PoolMetaReplicaState)>
where
    S: EcstoreObjectIO,
{
    let mut meta = PoolMeta::default();
    let replica_state = meta
        .load_for_startup_observing(pools, write_state)
        .await
        .map_err(|err| Error::other_with_context("store init failed during load_pool_meta", err))?;
    write_state.observe_replicas(replica_state);
    write_state
        .ensure_missing_metadata_can_initialize()
        .map_err(|err| Error::other(format!("store init failed during classify_pool_meta_absence: {err}")))?;
    Ok((meta, replica_state))
}

async fn establish_pool_meta_bootstrap_identity_if_proven<S>(
    pools: Vec<Arc<S>>,
    write_state: &mut PoolMetaWriteState,
    elected_writer: bool,
) -> Result<()>
where
    S: EcstoreObjectIO,
{
    if elected_writer && write_state.bootstrap_identity_proven() {
        return persist_pool_meta_identity_for_startup(pools, write_state, false).await;
    }
    if write_state.bootstrap_identity_proven() {
        return Ok(());
    }
    // Multi-pool bootstrap whose pools were formatted by different nodes: no
    // single process can prove the whole deployment fresh in memory, so each
    // creator attests the pools it formatted first-hand with the shared nonce
    // and the elected writer waits for a complete, agreeing pending set.
    let attested = write_state.attested_pool_indices();
    if attested.is_empty() {
        return Ok(());
    }
    persist_pool_meta_identity_for_attested_pools(pools, write_state, &attested).await
}

async fn save_validated_pool_meta_for_startup<S>(
    meta: &PoolMeta,
    pools: Vec<Arc<S>>,
    write_state: &mut PoolMetaWriteState,
) -> Result<PoolMeta>
where
    S: EcstoreObjectIO,
{
    meta.save_for_startup_observing(pools, write_state)
        .await
        .map_err(|err| Error::other(format!("store init failed during save_validated_pool_meta: {err}")))
}

async fn persist_startup_identity_with_guard<S>(
    pools: Vec<Arc<S>>,
    state: &mut PoolMetaWriteState,
    initialized: bool,
    writer: Option<&Arc<rustfs_lock::NamespaceLockGuard>>,
) -> Result<()>
where
    S: EcstoreObjectIO,
{
    match writer {
        Some(guard) => {
            crate::core::pools::persist_pool_meta_identity_for_startup_guarded(pools, state, initialized, Arc::clone(guard)).await
        }
        None => persist_pool_meta_identity_for_startup(pools, state, initialized).await,
    }
}

#[cfg(test)]
async fn persist_pool_meta_for_startup_if_safe<S>(
    meta: &PoolMeta,
    pools: Vec<Arc<S>>,
    replica_state: PoolMetaReplicaState,
    write_state: &mut PoolMetaWriteState,
    topology_update: bool,
    elected_writer: bool,
) -> Result<PoolMeta>
where
    S: EcstoreObjectIO,
{
    let mut retirement = std::pin::pin!(std::future::ready(Ok(())));
    if write_state.startup_identity_precedes_metadata_write() {
        complete_pool_meta_for_startup(pools.clone(), write_state, elected_writer, None, retirement.as_mut()).await?;
    }
    let committed = persist_pool_meta_for_startup_guarded(
        meta,
        pools.clone(),
        replica_state,
        write_state,
        topology_update,
        elected_writer,
        None,
    )
    .await?;
    complete_pool_meta_for_startup(pools, write_state, elected_writer, None, retirement.as_mut()).await?;
    Ok(committed)
}

async fn persist_pool_meta_for_startup_guarded<S>(
    meta: &PoolMeta,
    pools: Vec<Arc<S>>,
    replica_state: PoolMetaReplicaState,
    write_state: &mut PoolMetaWriteState,
    topology_update: bool,
    elected_writer: bool,
    writer: Option<Arc<rustfs_lock::NamespaceLockGuard>>,
) -> Result<PoolMeta>
where
    S: EcstoreObjectIO,
{
    if !elected_writer {
        if topology_update {
            return Err(Error::other(
                "pool metadata bootstrap pending: waiting for the elected writer to commit the configured topology",
            ));
        }
        return Ok(meta.clone());
    }
    let should_write = topology_update || (replica_state.needs_repair && replica_state.repair_write_safe);
    if topology_update {
        replica_state.ensure_write_safe("store init failed during save_validated_pool_meta")?;
    }
    if should_write || write_state.identity_requires_repair() {
        write_state.ensure_write_safe("store init failed during save_validated_pool_meta")?;
    }
    let mut committed = meta.clone();
    if should_write {
        if write_state.bootstrap_identity_proven() || write_state.identity_is_pending() {
            persist_startup_identity_with_guard(pools.clone(), write_state, false, writer.as_ref())
                .await
                .map_err(|err| Error::other(format!("store init failed during prepare_pool_meta_identity: {err}")))?;
        }
        committed = match writer.as_ref() {
            Some(guard) => {
                meta.save_for_startup_guarded(pools.clone(), write_state, Arc::clone(guard))
                    .await?
            }
            None => save_validated_pool_meta_for_startup(meta, pools.clone(), write_state).await?,
        };
    }
    Ok(committed)
}

async fn complete_pool_meta_for_startup<S>(
    pools: Vec<Arc<S>>,
    write_state: &mut PoolMetaWriteState,
    elected_writer: bool,
    writer: Option<&Arc<rustfs_lock::NamespaceLockGuard>>,
    before_identity_commit: impl Future<Output = Result<()>>,
) -> Result<()>
where
    S: EcstoreObjectIO,
{
    if elected_writer && write_state.identity_requires_repair() {
        write_state.ensure_write_safe("store init failed during prepare_pool_meta_identity")?;
        // A committed predecessor or initial metadata commit makes retirement
        // recoverable. Every node requires the committed configured topology
        // and complete initialized identity before publication.
        before_identity_commit.await?;
        persist_startup_identity_with_guard(pools, write_state, true, writer)
            .await
            .map_err(|err| Error::other(format!("store init failed during commit_pool_meta_identity: {err}")))?;
    }
    write_state.ensure_startup_identity_initialized()
}

#[cfg(test)]
async fn run_local_decommission_watchdog<F, Fut, W, Wait>(rx: CancellationToken, reconcile: F, wait_for_fleet_proof: W)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<()>>,
    W: FnMut(CancellationToken) -> Wait,
    Wait: Future<Output = bool>,
{
    run_local_decommission_watchdog_with_schedule(
        rx,
        reconcile,
        wait_for_fleet_proof,
        Duration::ZERO,
        LOCAL_DECOMMISSION_WATCHDOG_INTERVAL,
    )
    .await;
}

async fn run_local_decommission_watchdog_with_schedule<F, Fut, W, Wait>(
    rx: CancellationToken,
    mut reconcile: F,
    mut wait_for_fleet_proof: W,
    initial_delay: Duration,
    idle_interval: Duration,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<()>>,
    W: FnMut(CancellationToken) -> Wait,
    Wait: Future<Output = bool>,
{
    let mut consecutive_failures = 0_u32;

    if !initial_delay.is_zero() && !wait_for_local_decommission_resume_delay(&rx, initial_delay).await {
        return;
    }

    loop {
        if rx.is_cancelled() {
            return;
        }

        let delay = match reconcile().await {
            Ok(()) => {
                consecutive_failures = 0;
                idle_interval
            }
            Err(err) if crate::core::pools::is_pool_activation_fleet_proof_error(&err) => {
                info!(
                    event = EVENT_DECOMMISSION_RESUME_RETRY,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_STORE_INIT,
                    state = "waiting_for_fleet_proof",
                    error = %err,
                    "Decommission worker recovery waiting for fleet capability proof"
                );
                // Peer readiness has its own probe and publication signal. Do
                // not back off disk recovery or repeatedly reread pool metadata
                // while that proof remains unavailable.
                if !wait_for_fleet_proof(rx.clone()).await {
                    return;
                }
                continue;
            }
            Err(err) => {
                consecutive_failures = consecutive_failures.saturating_add(1);
                let retry_delay = local_decommission_watchdog_retry_delay(consecutive_failures);
                warn!(
                    event = EVENT_DECOMMISSION_RESUME_RETRY,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_STORE_INIT,
                    consecutive_failures,
                    retry_delay_secs = retry_delay.as_secs(),
                    error = %err,
                    "Retrying decommission worker recovery"
                );
                retry_delay
            }
        };

        if !wait_for_local_decommission_resume_delay(&rx, delay).await {
            return;
        }
    }
}

async fn reconcile_local_decommission_after_init(store: &Arc<ECStore>, rx: CancellationToken) -> Result<()> {
    store
        .ensure_pool_meta_side_effects_safe("decommission worker recovery blocked while pool metadata requires recovery")
        .await?;
    if store.has_active_local_decommission_worker().await {
        return Ok(());
    }
    let (pool_meta, published) = store.try_refresh_pool_status_meta().await?;
    let resume_required = pool_meta_has_active_decommission(&pool_meta);
    if !resume_required {
        return Ok(());
    }
    if !published && !pool_meta_has_active_decommission(&*store.pool_meta.read().await) {
        return Err(Error::other(
            "decommission worker recovery deferred while data movement operation gate is busy",
        ));
    }
    crate::core::pools::acquire_pool_activation_fleet_proof(&store.ctx).await?;
    store.spawn_missing_local_decommission_routines_with_token(rx).await
}

async fn supervise_local_decommission_after_init(store: Arc<ECStore>, rx: CancellationToken) {
    let total_drives: usize = store
        .pools
        .iter()
        .map(|pool| pool.disk_set.iter().map(|set| set.set_drive_count).sum::<usize>())
        .sum();
    let has_active_decommission = pool_meta_has_active_decommission(&*store.pool_meta.read().await);
    let (initial_delay, idle_interval) = if total_drives >= 256 {
        let initial = if has_active_decommission {
            Duration::ZERO
        } else {
            LOCAL_DECOMMISSION_WATCHDOG_LARGE_CLUSTER_INTERVAL
        };
        (initial, LOCAL_DECOMMISSION_WATCHDOG_LARGE_CLUSTER_INTERVAL)
    } else {
        (Duration::ZERO, LOCAL_DECOMMISSION_WATCHDOG_INTERVAL)
    };
    run_local_decommission_watchdog_with_schedule(
        rx.clone(),
        || {
            let store = store.clone();
            let worker_rx = rx.clone();
            async move { reconcile_local_decommission_after_init(&store, worker_rx).await }
        },
        crate::services::notification_sys::wait_for_cross_pool_fence_fleet_proof,
        initial_delay,
        idle_interval,
    )
    .await;
}

async fn resume_rebalance_after_init(store: Arc<ECStore>, rx: CancellationToken) {
    if !wait_for_rebalance_resume_delay(&rx, REBALANCE_INITIAL_RESUME_DELAY).await {
        return;
    }

    loop {
        if rx.is_cancelled() {
            return;
        }

        let resume_required = store
            .rebalance_meta
            .read()
            .await
            .as_ref()
            .is_some_and(crate::services::rebalance::rebalance_requires_worker_activation);
        if !resume_required {
            return;
        }

        if should_defer_rebalance_auto_start(
            store.ctx.is_dist_erasure().await,
            crate::services::notification_sys::acquire_cross_pool_fence_fleet_proof().is_some(),
        ) {
            if !wait_for_rebalance_resume_retry(&rx).await {
                return;
            }
            continue;
        }

        match store.start_rebalance().await {
            Ok(()) => return,
            Err(err)
                if crate::core::pools::is_pool_activation_fleet_proof_error(&err)
                    || crate::services::rebalance::is_transient_rebalance_error(&err) =>
            {
                let reason = if crate::core::pools::is_pool_activation_fleet_proof_error(&err) {
                    "fleet_capability_proof_unavailable"
                } else {
                    "transient_rebalance_error"
                };
                warn!(
                    event = EVENT_ECSTORE_INIT_STATUS,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_STORE_INIT,
                    stage = "start_rebalance",
                    state = "retrying",
                    reason = reason,
                    error = %err,
                    retry_delay_secs = REBALANCE_RESUME_RETRY_DELAY.as_secs(),
                    "Retrying deferred rebalance auto-start"
                );
                if !wait_for_rebalance_resume_retry(&rx).await {
                    return;
                }
            }
            Err(err) => {
                error!(
                    event = EVENT_ECSTORE_INIT_STATUS,
                    component = LOG_COMPONENT_ECSTORE,
                    subsystem = LOG_SUBSYSTEM_STORE_INIT,
                    stage = "start_rebalance",
                    state = "failed",
                    reason = "deferred_resume_failed",
                    error = %err,
                    "Failed to resume rebalance after store initialization"
                );
                return;
            }
        }
    }
}

fn mixed_width_error(detail: &str) -> Error {
    Error::InvalidArgument(
        "pool".to_owned(),
        "topology".to_owned(),
        format!("erasure stripe width mismatch: a mixed-width restart requires an unchanged deployment ({detail})"),
    )
}

/// Unlike ordinary quorum recovery, a restart exception requires every disk in its original slot.
fn verify_mixed_width_formats<'a>(
    formats: &'a [Option<FormatV3>],
    set_count: usize,
    width: usize,
    disk_ids: &mut HashSet<Uuid>,
) -> Result<&'a FormatV3> {
    let Some(Some(reference)) = formats.first() else {
        return Err(mixed_width_error("missing disk format"));
    };
    if width < 2
        || reference.format != FormatBackend::Erasure
        || reference.erasure.sets.len() != set_count
        || formats.iter().any(Option::is_none)
        || init_format::check_format_erasure_values(formats, width).is_err()
        || !init_format::formats_match_reference_slots(formats, reference, 0)
        || !reference.erasure.sets.iter().flatten().all(|id| disk_ids.insert(*id))
    {
        return Err(mixed_width_error("incomplete or conflicting disk identities"));
    }
    Ok(reference)
}

/// Before cross-pool width inheritance, each ellipsis was expanded independently.
/// A fresh 4+8 still gets 4+2x4. Only persisted 4+8 disks select the old layout.
async fn existing_mixed_width_layout(volumes: &[String]) -> Result<Option<(DisksLayout, Vec<FormatV3>)>> {
    if volumes.len() < 2 || !volumes.iter().all(|volume| Path::new(volume).is_absolute()) {
        return Ok(None);
    }
    let current = DisksLayout::from_volumes(volumes)?;
    if current.legacy {
        return Ok(None);
    }
    let mut layout = DisksLayout::default();
    for volume in volumes {
        let pool = DisksLayout::from_volumes(std::slice::from_ref(volume))?;
        layout.pools.extend(pool.pools);
    }
    let widths: Vec<_> = (0..layout.pools.len()).map(|i| layout.get_drives_per_set(i)).collect();
    let Some(divergent) = widths.iter().position(|width| *width != widths[0]) else {
        return Ok(None);
    };
    tokio::task::spawn_blocking(move || {
        let read_pool = |i: usize| {
            layout.pools[i]
                .iter()
                .flatten()
                .map(|path| crate::disk::local::existing_local_format(Path::new(path)).ok().flatten())
                .collect::<Vec<_>>()
        };
        let mut probe = read_pool(divergent);
        // A missing or damaged disk must not make a healthy uniform cluster change
        // layout. The ordinary path retains its existing quorum and repair rules.
        let witnessed = probe
            .iter()
            .flatten()
            .any(|fm| fm.erasure.sets.first().is_some_and(|set| set.len() == widths[divergent]));
        if !witnessed {
            return Ok(None);
        }
        let mut ids = HashSet::new();
        let mut references = Vec::with_capacity(widths.len());
        for (i, &width) in widths.iter().enumerate() {
            let formats = if i == divergent {
                std::mem::take(&mut probe)
            } else {
                read_pool(i)
            };
            let reference = verify_mixed_width_formats(&formats, layout.get_set_count(i), width, &mut ids)?;
            if references.first().is_some_and(|first: &FormatV3| first.id != reference.id) {
                return Err(mixed_width_error("different deployment IDs"));
            }
            references.push(reference.clone());
        }
        storageclass::lookup_config_for_pools(&KVS::new(), &widths)?;
        Ok(Some((layout, references)))
    })
    .await
    .map_err(Error::other)?
}

fn validate_uniform_pool_stripe_and_parity_raw(pools: &[(&str, usize)], config: &storageclass::Config) -> Result<()> {
    let Some(&(first_cmd_line, expected_width)) = pools.first() else {
        return Err(Error::other("storage topology requires at least one pool"));
    };
    let expected_standard = config
        .parity_for_pool(storageclass::STANDARD, 0, expected_width)
        .unwrap_or_else(|| storageclass::default_parity_count(expected_width));
    let expected_rrs = config
        .parity_for_pool(storageclass::RRS, 0, expected_width)
        .unwrap_or(if expected_width == 1 {
            0
        } else {
            storageclass::DEFAULT_RRS_PARITY
        });

    for (pool_idx, &(cmd_line, drives_per_set)) in pools.iter().enumerate().skip(1) {
        if drives_per_set != expected_width {
            return Err(Error::InvalidArgument(
                "pool".to_owned(),
                "topology".to_owned(),
                format!(
                    "erasure stripe width mismatch across storage pools: pool {pool_idx} (`{cmd_line}`) has {drives_per_set} drive(s) per erasure set, expected {expected_width} matching pool 0 (`{first_cmd_line}`)"
                ),
            ));
        }
        let standard = config
            .parity_for_pool(storageclass::STANDARD, pool_idx, drives_per_set)
            .unwrap_or_else(|| storageclass::default_parity_count(drives_per_set));
        if standard != expected_standard {
            return Err(Error::InvalidArgument(
                "pool".to_owned(),
                "topology".to_owned(),
                format!(
                    "storage class parity mismatch across storage pools: pool {pool_idx} (`{cmd_line}`) resolves STANDARD EC:{standard}, expected EC:{expected_standard} matching pool 0"
                ),
            ));
        }
        let rrs = config
            .parity_for_pool(storageclass::RRS, pool_idx, drives_per_set)
            .unwrap_or(if drives_per_set == 1 {
                0
            } else {
                storageclass::DEFAULT_RRS_PARITY
            });
        if rrs != expected_rrs {
            return Err(Error::InvalidArgument(
                "pool".to_owned(),
                "topology".to_owned(),
                format!(
                    "storage class parity mismatch across storage pools: pool {pool_idx} (`{cmd_line}`) resolves RRS EC:{rrs}, expected EC:{expected_rrs} matching pool 0"
                ),
            ));
        }
    }
    Ok(())
}

fn validate_uniform_pool_stripe_and_parity(endpoint_pools: &EndpointServerPools, config: &storageclass::Config) -> Result<()> {
    let raw: Vec<(&str, usize)> = endpoint_pools
        .as_ref()
        .iter()
        .map(|pool| (pool.cmd_line.as_str(), pool.drives_per_set))
        .collect();
    validate_uniform_pool_stripe_and_parity_raw(&raw, config)
}

impl ECStore {
    /// Shutdown token owned by this store instance.
    pub fn background_cancel_token(&self) -> Option<CancellationToken> {
        self.ctx.background_cancel_token()
    }

    /// Restore the independent widths used by older local deployments. A restart
    /// still goes through ordinary endpoint parsing and filesystem protection.
    /// Returns `None` for ordinary startup. A matching format is only a candidate:
    /// the store must verify every open disk and the committed pool metadata again.
    ///
    /// # Errors
    /// Rejects incomplete or conflicting layouts and invalid storage classes.
    pub async fn existing_mixed_width_restart(
        address: &str,
        volumes: &[String],
    ) -> Result<Option<(EndpointServerPools, SetupType)>> {
        let Some((layout, _)) = existing_mixed_width_layout(volumes).await? else {
            return Ok(None);
        };
        Ok(Some(EndpointServerPools::create_server_endpoints(address, &layout).await?))
    }

    /// Validate pool stripe-width uniformity and process storage-class overrides
    /// directly from raw volume specifications BEFORE remote peer DNS resolution.
    ///
    /// Rejecting invalid mixed-width or out-of-range parity configurations before
    /// DNS lookup prevents surviving nodes from blocking on startup DNS retries
    /// when peers have already exited on the same invalid topology.
    pub fn validate_startup_storage_class_for_volumes(volumes: &[String]) -> Result<()> {
        let layouts = crate::layout::disks_layout::DisksLayout::from_volumes(volumes).map_err(Error::other)?;
        if layouts.legacy {
            return Ok(());
        }
        let raw_pools: Vec<(&str, usize)> = layouts
            .pools
            .iter()
            .map(|pool| (pool.cmd_line(), pool.iter().next().map_or(0, Vec::len)))
            .collect();
        let drive_counts: Vec<usize> = raw_pools.iter().map(|&(_, width)| width).collect();
        let merged = runtime_sources::server_config()
            .and_then(|cfg| cfg.get_value(crate::config::com::STORAGE_CLASS_SUB_SYS, rustfs_config::DEFAULT_DELIMITER))
            .unwrap_or_default();
        let config = storageclass::lookup_config_for_pools(&merged, &drive_counts)?;
        validate_uniform_pool_stripe_and_parity_raw(&raw_pools, &config)?;
        Ok(())
    }

    /// Validate topology and process storage-class overrides before any disk is opened.
    pub fn validate_startup_storage_class(endpoint_pools: &EndpointServerPools) -> Result<()> {
        Self::validate_storage_class_with_kvs(endpoint_pools, None).map(|_| ())
    }

    /// Validate storage-class parity settings against `endpoint_pools`, merging
    /// persisted `server_config` storage-class KVS with optional candidate overrides.
    pub fn validate_storage_class_with_kvs(
        endpoint_pools: &EndpointServerPools,
        extra_kvs: Option<&KVS>,
    ) -> Result<storageclass::Config> {
        let drive_counts = startup_pool_drive_counts(endpoint_pools);
        let mut merged = runtime_sources::server_config()
            .and_then(|cfg| cfg.get_value(crate::config::com::STORAGE_CLASS_SUB_SYS, rustfs_config::DEFAULT_DELIMITER))
            .unwrap_or_default();
        if let Some(extra) = extra_kvs {
            for kv in &extra.0 {
                merged.insert(kv.key.clone(), kv.value.clone());
            }
        }
        let config = storageclass::lookup_config_for_pools(&merged, &drive_counts)?;
        validate_uniform_pool_stripe_and_parity(endpoint_pools, &config)?;
        Ok(config)
    }

    /// Validate storage-class parity settings against `endpoint_pools`, applying
    /// optional staged `STANDARD` and `RRS` overrides from a candidate env file.
    pub fn validate_storage_class_with_overrides(
        endpoint_pools: &EndpointServerPools,
        standard_override: Option<&str>,
        rrs_override: Option<&str>,
    ) -> Result<storageclass::Config> {
        let drive_counts = startup_pool_drive_counts(endpoint_pools);
        let merged = runtime_sources::server_config()
            .and_then(|cfg| cfg.get_value(crate::config::com::STORAGE_CLASS_SUB_SYS, rustfs_config::DEFAULT_DELIMITER))
            .unwrap_or_default();
        let config = storageclass::lookup_config_for_pools_with_overrides(
            &merged,
            &drive_counts,
            standard_override
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(ToOwned::to_owned),
            rrs_override.map(str::trim).filter(|s| !s.is_empty()).map(ToOwned::to_owned),
        )?;
        validate_uniform_pool_stripe_and_parity(endpoint_pools, &config)?;
        Ok(config)
    }

    /// Whether this `ECStore` generation has been superseded by a newer live
    /// topology hot-reload generation on the same [`InstanceContext`].
    pub fn is_retired(&self) -> bool {
        let active = self.ctx.active_store_ptr();
        active != 0 && active != std::ptr::from_ref(self) as usize
    }

    /// Returns the startup-locked cluster erasure policy (`W`, `STANDARD` EC,
    /// `RRS` EC) once established on this instance.
    pub fn locked_erasure_policy(&self) -> Option<storageclass::ClusterErasurePolicyLock> {
        self.ctx.locked_erasure_policy()
    }

    pub(crate) async fn init_startup_erasure_policy(self: &Arc<Self>, kvs: &KVS) -> Result<()> {
        let widths: Vec<_> = self.pools.iter().map(|pool| pool.set_drive_count()).collect();
        let resolved = storageclass::lookup_config_for_pools(kvs, &widths)?;
        if widths.windows(2).all(|pair| pair[0] == pair[1]) {
            self.enforce_and_persist_erasure_policy_lock(&resolved).await?;
            return Ok(());
        }

        // One W/M lock cannot represent a verified legacy mixed layout. Never
        // replace an existing lock or let overrides change a pool's persisted EC.
        match crate::config::com::read_config_preserve_empty(self.clone(), storageclass::CLUSTER_ERASURE_POLICY_LOCK_FILE).await {
            Err(Error::ConfigNotFound) => {}
            Err(err) => return Err(err),
            Ok(_) => return Err(mixed_width_error("cluster erasure policy is locked")),
        }
        let persisted = storageclass::lookup_config_for_pools_without_env(kvs, &widths)?;
        for class in [storageclass::STANDARD, storageclass::RRS] {
            if resolved.parities_for_sc(class) != persisted.parities_for_sc(class) {
                return Err(mixed_width_error("storage class override changes persisted EC parity"));
            }
        }
        Ok(())
    }

    /// Verify the cluster's active stripe width (`W`) and resolved `STANDARD` /
    /// `RRS` EC parities against the durable on-disk policy lock at
    /// `.rustfs.sys/config/erasure-ec-lock.json`, creating the lock once on
    /// first boot and failing closed on any subsequent drift.
    pub async fn enforce_and_persist_erasure_policy_lock(
        self: &Arc<Self>,
        resolved: &storageclass::Config,
    ) -> Result<storageclass::ClusterErasurePolicyLock> {
        let Some(first_pool) = self.pools.first() else {
            return Err(Error::other("storage topology requires at least one pool"));
        };
        let stripe_width = first_pool.set_drive_count;
        for (pool_idx, pool) in self.pools.iter().enumerate().skip(1) {
            if pool.set_drive_count != stripe_width {
                return Err(Error::InvalidArgument(
                    "pool".to_owned(),
                    "topology".to_owned(),
                    format!(
                        "erasure stripe width mismatch across storage pools: pool {pool_idx} has {} drive(s) per erasure set, expected {stripe_width} matching pool 0",
                        pool.set_drive_count
                    ),
                ));
            }
        }
        let candidate = storageclass::ClusterErasurePolicyLock::from_config(stripe_width, resolved)
            .ok_or_else(|| Error::other("storage class config is not initialized"))?;

        let parse_and_validate = |bytes: &[u8]| -> Result<storageclass::ClusterErasurePolicyLock> {
            let existing: storageclass::ClusterErasurePolicyLock = serde_json::from_slice(bytes).map_err(|err| {
                Error::InvalidArgument(
                    "storage_class".to_owned(),
                    "erasure_policy".to_owned(),
                    format!(
                        "corrupt cluster erasure policy lock `{}`: {err}",
                        storageclass::CLUSTER_ERASURE_POLICY_LOCK_FILE
                    ),
                )
            })?;
            existing.validate_against(candidate.stripe_width, candidate.standard_parity, candidate.rrs_parity)?;
            Ok(existing)
        };

        // Fast read path avoids write-lock contention on normal restarts while
        // preserving zero-byte payloads so a corrupt empty lock fails closed
        // instead of being treated as absent and overwritten.
        match crate::config::com::read_config_preserve_empty(self.clone(), storageclass::CLUSTER_ERASURE_POLICY_LOCK_FILE).await {
            Ok(bytes) => {
                let existing = parse_and_validate(&bytes)?;
                self.ctx.set_locked_erasure_policy(existing);
                return Ok(existing);
            }
            Err(Error::ConfigNotFound) => {}
            Err(err) => return Err(err),
        }

        // On wide clusters (>=256 drives), let the pool-0 elected writer create
        // `erasure-ec-lock.json` first while followers poll the shared-read path,
        // avoiding a 256-node exclusive write-lock storm on first boot (BUG-NEW-29).
        let total_drives: usize = self
            .pools
            .iter()
            .map(|pool| pool.disk_set.iter().map(|set| set.set_drive_count).sum::<usize>())
            .sum();
        let is_pool0_leader = self
            .pools
            .first()
            .is_some_and(|pool| pool_first_endpoint_is_local(&pool.endpoints));
        if total_drives >= 256 && !is_pool0_leader {
            let deadline = tokio::time::Instant::now() + Duration::from_secs(15);
            while tokio::time::Instant::now() < deadline {
                let jitter_ms = (Uuid::new_v4().as_u128() as u64) % 500;
                sleep(Duration::from_millis(500 + jitter_ms)).await;
                match crate::config::com::read_config_preserve_empty(self.clone(), storageclass::CLUSTER_ERASURE_POLICY_LOCK_FILE)
                    .await
                {
                    Ok(bytes) => {
                        let existing = parse_and_validate(&bytes)?;
                        self.ctx.set_locked_erasure_policy(existing);
                        return Ok(existing);
                    }
                    Err(Error::ConfigNotFound) => continue,
                    Err(err) => return Err(err),
                }
            }
        }

        // First boot (lock absent): acquire distributed write lock on Pool 0,
        // re-check in case a peer just created it, otherwise persist once.
        let store_for_write = self.clone();
        let locked = crate::config::com::with_config_object_write_lock(
            self.clone(),
            storageclass::CLUSTER_ERASURE_POLICY_LOCK_FILE.to_owned(),
            move |write_guard| async move {
                match crate::config::com::read_config_no_lock_preserve_empty_with_metadata(
                    store_for_write.clone(),
                    storageclass::CLUSTER_ERASURE_POLICY_LOCK_FILE,
                )
                .await
                {
                    Ok((bytes, _)) => {
                        let existing: storageclass::ClusterErasurePolicyLock = serde_json::from_slice(&bytes).map_err(|err| {
                            Error::InvalidArgument(
                                "storage_class".to_owned(),
                                "erasure_policy".to_owned(),
                                format!(
                                    "corrupt cluster erasure policy lock `{}`: {err}",
                                    storageclass::CLUSTER_ERASURE_POLICY_LOCK_FILE
                                ),
                            )
                        })?;
                        existing.validate_against(candidate.stripe_width, candidate.standard_parity, candidate.rrs_parity)?;
                        Ok(existing)
                    }
                    Err(Error::ConfigNotFound) => {
                        let payload = serde_json::to_vec(&candidate).map_err(|err| {
                            Error::InvalidArgument(
                                "storage_class".to_owned(),
                                "erasure_policy".to_owned(),
                                format!("failed to serialize cluster erasure policy lock: {err}"),
                            )
                        })?;
                        crate::config::com::save_config_no_lock(
                            store_for_write,
                            storageclass::CLUSTER_ERASURE_POLICY_LOCK_FILE,
                            payload,
                            &write_guard,
                        )
                        .await?;
                        Ok(candidate)
                    }
                    Err(err) => Err(err),
                }
            },
        )
        .await??;

        self.ctx.set_locked_erasure_policy(locked);
        Ok(locked)
    }

    pub(crate) fn ensure_not_retired(&self) -> Result<()> {
        if self.is_retired() {
            return Err(Error::other(
                "storage topology generation has been hot-reloaded; retry against active store",
            ));
        }
        Ok(())
    }

    #[allow(clippy::new_ret_no_self)]
    pub fn new(
        address: SocketAddr,
        endpoint_pools: EndpointServerPools,
        ctx: CancellationToken,
    ) -> futures::future::BoxFuture<'static, Result<Arc<Self>>> {
        let span = tracing::debug_span!("new", ?address, ?ctx);
        Box::pin(
            async move {
                Self::new_with_instance_ctx(address, endpoint_pools, ctx, crate::runtime::instance::bootstrap_ctx()).await
            }
            .instrument(span),
        )
    }

    /// Build a store around an explicit instance context (Phase 5 follow-up,
    /// backlog#1052). The legacy [`ECStore::new`] entry adopts the process
    /// bootstrap context, keeping single-instance startup byte-for-byte
    /// unchanged; a caller that owns its own context (a future second embedded
    /// server) passes it here so every construction-time write — pool sets,
    /// local-disk registry, deployment id — lands on that context instead of
    /// the shared bootstrap one.
    #[allow(clippy::new_ret_no_self)]
    pub fn new_with_instance_ctx(
        address: SocketAddr,
        endpoint_pools: EndpointServerPools,
        ctx: CancellationToken,
        instance_ctx: Arc<InstanceContext>,
    ) -> futures::future::BoxFuture<'static, Result<Arc<Self>>> {
        let span = tracing::debug_span!("new_with_instance_ctx", ?address, ?ctx);
        Box::pin(Self::new_with_instance_ctx_inner(address, endpoint_pools, ctx, instance_ctx).instrument(span))
    }

    async fn new_with_instance_ctx_inner(
        address: SocketAddr,
        endpoint_pools: EndpointServerPools,
        ctx: CancellationToken,
        instance_ctx: Arc<InstanceContext>,
    ) -> Result<Arc<Self>> {
        instance_ctx.bind_background_cancel_token(ctx.clone());

        // let layouts = DisksLayout::from_volumes(endpoints.as_slice())?;

        // Validate topology and environment overrides before opening any disk.
        // The values stored on SetDisks remain pure per-pool topology defaults;
        // payload writes use the runtime storage-class snapshot published later
        // from config before the store is marked ready.
        let widths = startup_pool_drive_counts(&endpoint_pools);
        let mixed_width = widths.windows(2).any(|pair| pair[0] != pair[1]);
        let (default_pool_parities, restart_formats) = if mixed_width {
            if instance_ctx.active_store_ptr() != 0 || instance_ctx.locked_erasure_policy().is_some() {
                return Err(mixed_width_error("not a cold restart"));
            }
            let volumes: Vec<_> = endpoint_pools.as_ref().iter().map(|pool| pool.cmd_line.clone()).collect();
            let Some((layout, references)) = existing_mixed_width_layout(&volumes).await? else {
                return Err(mixed_width_error("no existing local layout"));
            };
            if let (Some(id), Some(first)) = (instance_ctx.deployment_id(), references.first())
                && first.id != id
            {
                return Err(mixed_width_error("different deployment ID"));
            }
            for (i, pool) in endpoint_pools.as_ref().iter().enumerate() {
                if pool.set_count != layout.get_set_count(i)
                    || pool.drives_per_set != layout.get_drives_per_set(i)
                    || pool
                        .endpoints
                        .as_ref()
                        .iter()
                        .any(|ep| !ep.is_local || ep.get_type() != EndpointType::Path)
                    || !pool
                        .endpoints
                        .as_ref()
                        .iter()
                        .map(Endpoint::get_file_path)
                        .eq(layout.pools[i].iter().flatten().cloned())
                {
                    return Err(mixed_width_error("configured endpoints changed"));
                }
            }
            (widths.into_iter().map(ec_drives_no_config).collect::<Result<Vec<_>>>()?, references)
        } else {
            let defaults = resolve_startup_pool_defaults(&endpoint_pools)?;
            let startup_storage_class = Self::validate_storage_class_with_kvs(&endpoint_pools, None)?;
            if let Some(first_pool) = endpoint_pools.as_ref().first()
                && let Some(policy) =
                    storageclass::ClusterErasurePolicyLock::from_config(first_pool.drives_per_set, &startup_storage_class)
            {
                instance_ctx.set_locked_erasure_policy(policy);
            }
            (defaults, Vec::new())
        };

        preflight_startup_rpc_secret(&endpoint_pools)?;
        instance_ctx.bind_multipart_proof_topology(&endpoint_pools)?;
        init_encode_queue_budget().await;

        let mut deployment_id = None;
        let mut expected_on_disk_stripe_width: Option<usize> = None;
        let mut pool_meta_bootstrap_authorities = Vec::new();

        // let (endpoint_pools, _) = EndpointServerPools::create_server_endpoints(address.as_str(), &layouts)?;

        let mut pools = Vec::with_capacity(endpoint_pools.as_ref().len());
        let mut disk_map = HashMap::with_capacity(endpoint_pools.as_ref().len());

        let mut local_disks = Vec::new();

        debug!(
            event = EVENT_ECSTORE_INIT_STATUS,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_STORE_INIT,
            address = %address,
            "Initializing ECStore address"
        );
        let mut host = address.ip().to_string();
        if host.is_empty() {
            host = runtime_sources::rustfs_host().await
        }
        let mut port = address.port().to_string();
        if port.is_empty() {
            port = runtime_sources::rustfs_port().to_string()
        }
        debug!(
            event = EVENT_ECSTORE_INIT_STATUS,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_STORE_INIT,
            host = %host,
            port = %port,
            "Initializing ECStore host"
        );
        init_local_peer(&endpoint_pools, &host, &port).await;

        // debug!("endpoint_pools: {:?}", endpoint_pools);

        for (i, pool_eps) in endpoint_pools.as_ref().iter().enumerate() {
            let pool_first_is_local = pool_first_endpoint_is_local(pool_eps);
            let parity_drives = default_pool_parities
                .get(i)
                .copied()
                .ok_or_else(|| Error::other(format!("store init failed to resolve default parity for pool {i}")))?;

            // validate_parity(parity_count, pool_eps.drives_per_set)?;

            // Build disks with health monitoring available, but do not start
            // periodic monitoring until format loading succeeds. Startup RPC
            // failures can still spawn recovery probes for peers that come up
            // after this node.
            let (mut disks, errs) = init_format::init_disks(
                &instance_ctx,
                &pool_eps.endpoints,
                &DiskOption {
                    cleanup: true,
                    health_check: true,
                },
            )
            .await;

            check_disk_fatal_errs(&errs)?;

            let loaded_format = if let Some(reference) = restart_formats.get(i) {
                // Never initialize, migrate, or resume a bootstrap plan under the restart exception.
                let (formats, _) = init_format::load_format_erasure_all(&disks, false).await;
                if formats.iter().any(Option::is_none) || !init_format::formats_match_reference_slots(&formats, reference, 0) {
                    return Err(mixed_width_error("disk identities changed while opening the pool"));
                }
                let members = vec![true; disks.len()];
                init_format::retain_format_quorum_members(
                    &instance_ctx,
                    &mut disks,
                    reference,
                    &members,
                    None,
                    pool_eps.drives_per_set,
                )
                .await?;
                Ok(init_format::LoadedFormat {
                    format: reference.clone(),
                    pool_meta_bootstrap_authority: crate::core::pools::PoolMetaBootstrapAuthority::None,
                })
            } else {
                let mut times = 0_u32;
                let mut interval = 1;
                loop {
                    let retry_err = match init_format::connect_load_init_formats_with_instance_ctx(
                        &instance_ctx,
                        pool_first_is_local,
                        &mut disks,
                        pool_eps.set_count,
                        pool_eps.drives_per_set,
                        deployment_id,
                    )
                    .await
                    {
                        Ok(fm) => break Ok(fm),
                        Err(e) if !should_retry_format_load(&e) => break Err(e),
                        // Wrap the final error if we are giving up. Large clusters
                        // (>=256 drives) keep a wider transient retry budget so
                        // simultaneous full-cluster warm restarts converge while
                        // peers finish shutting down and reopening RPC listeners.
                        Err(e)
                            if if disks.len() >= 256 {
                                times >= 60
                                    && !matches!(&e, Error::ErasureReadQuorum | Error::FirstDiskWait | Error::NotFirstDisk)
                            } else {
                                format_load_retry_exhausted(&e, times)
                            } =>
                        {
                            break Err(Error::other(format!("store init failed to load formats after {times} retries: {e}")));
                        }
                        // Retrying so capture error summary for periodic visibility
                        Err(e) => e,
                    };
                    times = times.saturating_add(1);
                    if interval < 16 {
                        interval *= 2;
                    }
                    if disks.len() >= 256 && times.is_multiple_of(3) {
                        info!(
                            event = EVENT_STORE_FORMAT_RETRY,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_STORE_INIT,
                            retry_count = times,
                            retry_delay_secs = interval,
                            error = %retry_err,
                            "Retrying storage format load"
                        );
                    } else {
                        debug!(
                            event = EVENT_STORE_FORMAT_RETRY,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_STORE_INIT,
                            retry_count = times,
                            retry_delay_secs = interval,
                            error = %retry_err,
                            "Retrying storage format load"
                        );
                    }
                    // Spread retries across peers on large clusters so followers do not hammer
                    // the elected bootstrap creator in lockstep waves.
                    let jitter_ms = if disks.len() >= 256 {
                        let seed = u64::from(std::process::id())
                            .wrapping_mul(6364136223846793005)
                            .wrapping_add(u64::from(times).wrapping_mul(1442695040888963407));
                        (seed >> 33) % 2500
                    } else {
                        0
                    };
                    select! {
                        _ = ctx.cancelled() => {
                            return Err(Error::other(std::io::Error::new(
                                std::io::ErrorKind::Interrupted,
                                "storage format initialization cancelled",
                            )));
                        }
                        _ = tokio::signal::ctrl_c() => {
                            info!(
                                event = EVENT_STORE_FORMAT_RETRY,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_STORE_INIT,
                                reason = "ctrl_c",
                                "Interrupted storage format retry loop"
                            );
                            exit(0);
                        }
                        _ = sleep(Duration::from_secs(interval) + Duration::from_millis(jitter_ms)) => {
                        }
                    }
                    // After waiting for peers, clear transient faulty marks so the next attempt can open RPCs again
                    // (these `DiskStore` handles are reused; `is_faulty()` would otherwise short-circuit).
                    for disk in disks.iter().flatten() {
                        disk.reset_health_for_store_init_retry();
                    }
                }
            }?;
            // Creator authority for this pool only: `Fresh` when this process
            // formatted it or resumed its durable plan, `LegacyAdoption` for migration, and
            // `None` when it merely read a format another node created.
            pool_meta_bootstrap_authorities.push(loaded_format.pool_meta_bootstrap_authority);
            let fm = loaded_format.format;
            let on_disk_stripe_width = fm.erasure.sets.first().map_or(0, Vec::len);
            if let Some(expected_width) = expected_on_disk_stripe_width {
                if !mixed_width && on_disk_stripe_width != expected_width {
                    return Err(Error::InvalidArgument(
                        "pool".to_owned(),
                        "topology".to_owned(),
                        format!(
                            "store init failed: erasure stripe width mismatch across pools (pool {i} on-disk format has {on_disk_stripe_width} drives/set, expected {expected_width} matching pool 0)"
                        ),
                    ));
                }
            } else {
                expected_on_disk_stripe_width = Some(on_disk_stripe_width);
            }

            // Format loading succeeded, enable health monitoring on all disks
            for disk in disks.iter().flatten() {
                disk.enable_health_check();
            }

            if deployment_id.is_none() {
                deployment_id = Some(fm.id);
            }

            if deployment_id != Some(fm.id) {
                return Err(Error::other("store init failed: deployment IDs do not match across pools"));
            }

            if deployment_id.is_some_and(|id| id.is_nil()) {
                deployment_id = Some(Uuid::new_v4());
            }

            for disk in disks.iter() {
                if disk.is_some() && disk.as_ref().expect("operation should succeed").is_local() {
                    local_disks.push(disk.as_ref().expect("operation should succeed").clone());
                }
            }

            let sets = Sets::new_with_instance_ctx(disks.clone(), pool_eps, &fm, i, parity_drives, instance_ctx.clone()).await?;
            pools.push(sets);

            disk_map.insert(i, disks);
        }

        // Replace the local disk
        if !instance_ctx.is_dist_erasure().await {
            runtime_sources::record_local_disks(&instance_ctx, local_disks).await;
        }
        // Populate the local disk-ID lookup map now that all pools have loaded or
        // created their `format.json`, so standby joining nodes immediately accept
        // disk-ID-addressed RPCs without missing-disk races during hot-reload.
        crate::store::peer::prewarm_local_disk_id_map_with_instance_ctx(&instance_ctx).await;
        instance_ctx.mark_startup_formats_ready();

        let deployment_id = deployment_id.ok_or_else(|| Error::other("store init failed: deployment id is not initialized"))?;
        let peer_sys = S3PeerSys::new_with_instance_ctx(&endpoint_pools, instance_ctx.clone());
        let mut pool_meta = PoolMeta::new(&pools, &PoolMeta::default())?;
        pool_meta.dont_save = true;
        let elected_bootstrap_writer = pools
            .first()
            .is_some_and(|pool| pool_first_endpoint_is_local(&pool.endpoints));
        let pool_meta_write_state = PoolMetaWriteState::for_startup_with_pool_bootstrap_authorities(
            deployment_id,
            pool_meta_bootstrap_authorities,
            elected_bootstrap_writer,
        );

        let decommission_cancelers = RwLock::new(vec![None; pools.len()]);
        let ec = Arc::new(ECStore {
            id: deployment_id,
            disk_map,
            pools,
            peer_sys,
            pool_meta: RwLock::new(pool_meta),
            rebalance_meta: RwLock::new(None),
            decommission_cancelers,
            start_gate: Mutex::new(()),
            pool_meta_save_gate: crate::core::pools::PoolMetaSaveGate::new(pool_meta_write_state),
            // Adopt the caller's context (the process bootstrap one on the
            // legacy path) so startup writes (erasure type recorded before
            // this point) and later reads share one cell.
            ctx: instance_ctx.clone(),
            bucket_fence_registry: std::sync::Arc::default(),
            bucket_validation: Default::default(),
        });

        // Only set it when this instance's deployment ID is not yet configured
        if instance_ctx.deployment_id().is_none() {
            instance_ctx.set_deployment_id(deployment_id);
        }
        instance_ctx.set_live_store(&ec);

        let wait_sec = 5;
        let join_wait_timeout = Duration::from_secs(rustfs_utils::get_env_u64("RUSTFS_POOL_JOIN_WAIT_TIMEOUT_SECS", 1800));
        let join_wait_started = tokio::time::Instant::now();
        let total_drives: usize = ec
            .pools
            .iter()
            .map(|pool| pool.disk_set.iter().map(|set| set.set_drive_count).sum::<usize>())
            .sum();
        let max_init_retries: usize = if total_drives >= 256 { 60 } else { 10 };
        let mut exit_count = 0;
        let mut standby_iters = 0_u64;
        loop {
            if let Err(err) = ec.init(ctx.clone()).await {
                if matches!(err, Error::InvalidArgument(..)) {
                    error!("init err (non-retryable): {}", err);
                    return Err(err);
                }
                let bootstrap_pending = err.to_string().contains("pool metadata bootstrap pending");
                if bootstrap_pending && join_wait_started.elapsed() < join_wait_timeout {
                    let standby_poll = Duration::from_secs(2);
                    if standby_iters == 0 {
                        info!(
                            event = EVENT_ECSTORE_INIT_STATUS,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_STORE_INIT,
                            stage = "pool_join_standby",
                            retry_delay_ms = standby_poll.as_millis() as u64,
                            "Waiting in standby for elected pool writer to commit hot-reloaded topology"
                        );
                    } else if standby_iters.is_multiple_of(15) {
                        debug!(
                            event = EVENT_ECSTORE_INIT_STATUS,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_STORE_INIT,
                            stage = "pool_join_standby",
                            standby_iters,
                            elapsed_secs = join_wait_started.elapsed().as_secs(),
                            "Still waiting in standby for elected pool writer to commit hot-reloaded topology"
                        );
                    }
                    standby_iters = standby_iters.saturating_add(1);
                    select! {
                        _ = ctx.cancelled() => {
                            return Err(Error::other(std::io::Error::new(
                                std::io::ErrorKind::Interrupted,
                                "storage initialization cancelled while awaiting pool topology commit",
                            )));
                        }
                        _ = instance_ctx.wait_pool_join_wakeup() => {}
                        _ = sleep(standby_poll) => {}
                    }
                    continue;
                }
                error!("init err: {}", err);
                error!("retry after  {} second", wait_sec);
                select! {
                    _ = ctx.cancelled() => {
                        return Err(Error::other(std::io::Error::new(
                            std::io::ErrorKind::Interrupted,
                            "storage initialization cancelled",
                        )));
                    }
                    _ = sleep(Duration::from_secs(wait_sec)) => {}
                }

                if exit_count > max_init_retries {
                    return Err(Error::other("store init failed: init retry budget exhausted"));
                }

                exit_count += 1;

                continue;
            }

            break;
        }

        runtime_sources::publish_object_store(ec.clone()).await;

        Ok(ec)
    }

    pub(super) async fn init_pool_metadata_for_startup(self: &Arc<Self>) -> Result<(PoolMeta, PoolMetaReplicaState)> {
        async move {
            let should_persist_pool_meta = self
                .pools
                .first()
                .is_some_and(|pool| pool_first_endpoint_is_local(&pool.endpoints));
            // Lock order is save gate -> distributed metadata fence, matching
            // runtime mutations. RPC locks are available before ECStore publication
            // and do not depend on the later fleet proof.
            let mut startup_write_state = self.pool_meta_save_gate.write().await;
            #[cfg(feature = "e2e-test-hooks")]
            let startup_attempt = uuid::Uuid::new_v4();
            let mixed_width = self
                .pools
                .windows(2)
                .any(|pair| pair[0].set_drive_count != pair[1].set_drive_count);
            // A committed snapshot needs only a shared namespace fence. A writer
            // transition releases this reader and re-reads every observation below
            // under the existing exclusive fence before applying side effects.
            if !startup_write_state.bootstrap_identity_proven() && startup_write_state.attested_pool_indices().is_empty() {
                let pool = self
                    .pools
                    .first()
                    .ok_or_else(|| Error::other("startup has no storage pools"))?;
                let lock = pool.new_ns_lock(crate::disk::RUSTFS_META_BUCKET, "pool.bin").await?;
                let reader = lock.get_read_lock(crate::set_disk::get_lock_acquire_timeout()).await?;
                let load = load_pool_meta_for_startup(self.pools.clone(), &mut startup_write_state);
                #[cfg(feature = "e2e-test-hooks")]
                let load = crate::core::pools::startup_cas_test_scope(startup_attempt, "load", &self.pools, load);
                match load.await {
                    Ok((meta, replicas)) => {
                        let topology_update = meta.validate(self.pools.clone())?;
                        if mixed_width
                            && (topology_update
                                || replicas.needs_repair
                                || !replicas.repair_write_safe
                                || startup_write_state.ensure_startup_identity_initialized().is_err()
                                || startup_write_state.ensure_write_safe("mixed-width restart").is_err())
                        {
                            return Err(mixed_width_error("pool metadata changed or requires repair"));
                        }
                        let requires_writer = should_persist_pool_meta
                            && (topology_update
                                || (replicas.needs_repair && replicas.repair_write_safe)
                                || startup_write_state.identity_requires_repair());
                        if !topology_update && !requires_writer {
                            startup_write_state.ensure_startup_identity_initialized()?;
                            #[cfg(feature = "e2e-test-hooks")]
                            crate::core::pools::startup_cas_test_observe(serde_json::json!({
                                "kind": "startup-classifier", "attempt": startup_attempt,
                                "elected_writer": should_persist_pool_meta,
                                "needs_repair": replicas.needs_repair,
                                "repair_write_safe": replicas.repair_write_safe,
                                "topology_update": topology_update,
                            }));
                            self.install_startup_pool_metadata(&meta, Some(&reader)).await?;
                            return Ok((meta, replicas));
                        }
                    }
                    Err(_) if mixed_width => return Err(mixed_width_error("cannot verify committed pool metadata")),
                    Err(err)
                        if should_persist_pool_meta
                            && err
                                .pool_metadata_failure()
                                .is_some_and(|failure| failure.kind == crate::error::PoolMetadataFailure::ReadUnavailable) => {}
                    Err(err)
                        if !should_persist_pool_meta
                            && startup_write_state.is_non_elected_bootstrap_pending_read_unavailable()
                            && err
                                .pool_metadata_failure()
                                .is_some_and(|failure| failure.kind == crate::error::PoolMetadataFailure::ReadUnavailable) =>
                    {
                        return Err(Error::other_with_context(
                            "pool metadata bootstrap pending: waiting for elected writer to initialize pool.bin",
                            err,
                        ));
                    }
                    Err(err) => return Err(err),
                }
                drop(reader);
            }
            if mixed_width {
                return Err(mixed_width_error("pool metadata is not committed"));
            }
            let startup_pool_meta_guard = if should_persist_pool_meta {
                let pool = self
                    .pools
                    .first()
                    .ok_or_else(|| Error::other("startup has no storage pools"))?;
                let lock = pool.new_ns_lock(crate::disk::RUSTFS_META_BUCKET, "pool.bin").await?;
                Some(Arc::new(lock.get_write_lock(crate::set_disk::get_lock_acquire_timeout()).await?))
            } else {
                None
            };
            #[cfg(feature = "e2e-test-hooks")]
            let startup_attempt = uuid::Uuid::new_v4();
            let (meta, pool_meta_replica_state) = {
                let write_state = &mut *startup_write_state;
                let establish = async {
                    if should_persist_pool_meta && write_state.bootstrap_identity_proven() {
                        persist_startup_identity_with_guard(
                            self.pools.clone(),
                            write_state,
                            false,
                            startup_pool_meta_guard.as_ref(),
                        )
                        .await
                    } else {
                        establish_pool_meta_bootstrap_identity_if_proven(
                            self.pools.clone(),
                            write_state,
                            should_persist_pool_meta,
                        )
                        .await
                    }
                };
                establish.await.map_err(|err| {
                    Error::other(format!("store init failed during establish_pool_meta_bootstrap_identity: {err}"))
                })?;
                let load = load_pool_meta_for_startup(self.pools.clone(), write_state);
                #[cfg(feature = "e2e-test-hooks")]
                let load = crate::core::pools::startup_cas_test_scope(startup_attempt, "load", &self.pools, load);
                match load.await {
                    Ok(loaded) => loaded,
                    Err(err)
                        if err
                            .pool_metadata_failure()
                            .is_some_and(|failure| failure.kind == crate::error::PoolMetadataFailure::ReadUnavailable)
                            && startup_pool_meta_guard.is_some() =>
                    {
                        self.recover_native_pool_meta_for_startup(
                            write_state,
                            Arc::clone(
                                startup_pool_meta_guard
                                    .as_ref()
                                    .ok_or_else(|| Error::other("startup writer fence missing"))?,
                            ),
                        )
                        .await?;
                        load_pool_meta_for_startup(self.pools.clone(), write_state).await?
                    }
                    Err(err) => return Err(err),
                }
            };
            let update = meta.validate(self.pools.clone())?;
            #[cfg(feature = "e2e-test-hooks")]
            crate::core::pools::startup_cas_test_observe(serde_json::json!({
                "kind": "startup-classifier", "attempt": startup_attempt,
                "elected_writer": should_persist_pool_meta,
                "needs_repair": pool_meta_replica_state.needs_repair,
                "repair_write_safe": pool_meta_replica_state.repair_write_safe,
                "topology_update": update,
            }));

            let mut installed_pool_meta = if update {
                PoolMeta::new(&self.pools, &meta)?
            } else {
                meta.clone()
            };
            // Only one local node should persist validated pool metadata here; otherwise
            // distributed startup can race on the same lock and replay the prior init bug.
            {
                let write_state = &mut *startup_write_state;
                let persist = async {
                    let mut retirement = std::pin::pin!(async {
                        for pool in &self.pools {
                            let mut disks = Vec::with_capacity(pool.set_count * pool.set_drive_count);
                            for set in &pool.disk_set {
                                disks.extend(set.disk_inventory().await);
                            }
                            super::format_bootstrap::retire_format_bootstrap_authority(&disks).await?;
                        }
                        Ok(())
                    });
                    if write_state.startup_identity_precedes_metadata_write() {
                        complete_pool_meta_for_startup(
                            self.pools.clone(),
                            write_state,
                            should_persist_pool_meta,
                            startup_pool_meta_guard.as_ref(),
                            retirement.as_mut(),
                        )
                        .await?;
                    }
                    let committed = persist_pool_meta_for_startup_guarded(
                        &installed_pool_meta,
                        self.pools.clone(),
                        pool_meta_replica_state,
                        write_state,
                        update,
                        should_persist_pool_meta,
                        startup_pool_meta_guard.clone(),
                    )
                    .await?;
                    complete_pool_meta_for_startup(
                        self.pools.clone(),
                        write_state,
                        should_persist_pool_meta,
                        startup_pool_meta_guard.as_ref(),
                        retirement.as_mut(),
                    )
                    .await?;
                    Ok::<_, Error>(committed)
                };
                #[cfg(feature = "e2e-test-hooks")]
                let persist = crate::core::pools::startup_cas_test_scope(startup_attempt, "persist", &self.pools, persist);
                installed_pool_meta = persist.await?;
            }

            self.install_startup_pool_metadata(&installed_pool_meta, startup_pool_meta_guard.as_deref())
                .await?;
            drop(startup_pool_meta_guard);
            drop(startup_write_state);

            Ok((installed_pool_meta, pool_meta_replica_state))
        }
        .boxed()
        .await
    }

    async fn install_startup_pool_metadata(
        &self,
        metadata: &PoolMeta,
        fence: Option<&rustfs_lock::NamespaceLockGuard>,
    ) -> Result<()> {
        let mut pool_meta = self.pool_meta.write().await;
        if fence.is_some_and(|guard| guard.is_lock_lost() || guard.is_released()) {
            return Err(Error::other("startup pool metadata fence was lost before publication"));
        }
        *pool_meta = metadata.clone();
        Ok(())
    }

    pub fn init(self: &Arc<Self>, rx: CancellationToken) -> futures::future::BoxFuture<'_, Result<()>> {
        let span = tracing::debug_span!("init");
        Box::pin(
            async move {
                runtime_sources::ensure_boot_time().await;

                let (installed_pool_meta, pool_meta_replica_state) = self.init_pool_metadata_for_startup().await?;
                let endpoints = runtime_sources::endpoint_pools_or_default();

                resolve_store_init_stage_result(self.load_rebalance_meta().await, "load_rebalance_meta")?;
                let rebalance_resume_required = {
                    let rebalance_meta = self.rebalance_meta.read().await;
                    rebalance_meta
                        .as_ref()
                        .is_some_and(crate::services::rebalance::rebalance_requires_worker_activation)
                };
                let decommission_running =
                    pool_meta_has_active_decommission(&installed_pool_meta) || self.is_decommission_running().await;
                let distributed = self.ctx.is_dist_erasure().await;
                let fleet_proof_available = crate::services::notification_sys::acquire_cross_pool_fence_fleet_proof().is_some();
                let mut rebalance_auto_start_deferred = false;
                if should_auto_start_rebalance_after_init(decommission_running, rebalance_resume_required) {
                    if should_defer_rebalance_auto_start(distributed, fleet_proof_available) {
                        rebalance_auto_start_deferred = true;
                        warn!(
                            event = EVENT_ECSTORE_INIT_STATUS,
                            component = LOG_COMPONENT_ECSTORE,
                            subsystem = LOG_SUBSYSTEM_STORE_INIT,
                            stage = "start_rebalance",
                            state = "deferred",
                            reason = "fleet_capability_proof_unavailable",
                            retry_delay_secs = REBALANCE_RESUME_RETRY_DELAY.as_secs(),
                            "Deferred rebalance auto-start until a live fleet capability proof is available"
                        );
                    } else if let Err(err) = self.start_rebalance().await {
                        if crate::core::pools::is_pool_activation_fleet_proof_error(&err)
                            || crate::services::rebalance::is_transient_rebalance_error(&err)
                        {
                            let reason = if crate::core::pools::is_pool_activation_fleet_proof_error(&err) {
                                "fleet_capability_proof_changed"
                            } else {
                                "transient_rebalance_error"
                            };
                            rebalance_auto_start_deferred = true;
                            warn!(
                                event = EVENT_ECSTORE_INIT_STATUS,
                                component = LOG_COMPONENT_ECSTORE,
                                subsystem = LOG_SUBSYSTEM_STORE_INIT,
                                stage = "start_rebalance",
                                state = "deferred",
                                reason = reason,
                                error = %err,
                                retry_delay_secs = REBALANCE_RESUME_RETRY_DELAY.as_secs(),
                                "Deferred rebalance auto-start after transient startup failure"
                            );
                        } else {
                            return resolve_store_init_stage_result(Err(err), "start_rebalance");
                        }
                    }
                } else if decommission_running && rebalance_resume_required {
                    warn!(
                        event = EVENT_ECSTORE_INIT_STATUS,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_STORE_INIT,
                        stage = "start_rebalance",
                        reason = "active_decommission",
                        "Deferred rebalance auto-start during store init because decommission is active"
                    );
                }

                // Initialize the storage-owned scanner publication state only after
                // both movement metadata sources have been loaded. SetDisks cache
                // writers remain fail-closed until this snapshot is available.
                let _ = self.scanner_data_usage_publication_blocked().await;

                let pools = installed_pool_meta.return_resumable_pools();
                let mut pool_indices = Vec::with_capacity(pools.len());

                for p in pools.iter() {
                    if let Some(idx) = endpoints.get_pool_idx(&p.cmd_line) {
                        pool_indices.push(idx);
                    } else {
                        return Err(Error::other(format!(
                            "store init failed to resolve resumable decommission pool `{}` from current endpoints",
                            p.cmd_line
                        )));
                    }
                }

                let local_pool_indices = local_decommission_queue_prefix(&endpoints, &pool_indices)?;
                let pool_meta_write_safe = self
                    .ensure_pool_meta_side_effects_safe("decommission resume blocked while pool metadata requires recovery")
                    .await
                    .is_ok();
                if !pool_meta_replica_state.repair_write_safe || !pool_meta_write_safe {
                    warn!(
                        event = EVENT_DECOMMISSION_RESUME_RETRY,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_STORE_INIT,
                        state = "blocked",
                        pool_indices = ?local_pool_indices,
                        reason = "pool_meta_write_blocked",
                        "Decommission watchdog waiting for pool metadata recovery"
                    );
                }
                let gen_rx = self.spawn_generation_background_workers(&endpoints, &rx);

                runtime_sources::init_bucket_monitor_for_current_endpoints();
                crate::bucket::bucket_target_sys::BucketTargetSys::get().start_heartbeat();

                init_background_expiry(self.clone()).await;
                crate::bucket::lifecycle::bucket_lifecycle_ops::init_background_stale_multipart_upload_cleanup(self.clone());

                TransitionState::init(self.clone()).await;
                crate::services::tier::tier::try_migrate_tiering_config(self.clone()).await;

                // The authenticated peer handler can replay Commit as soon as
                // local storage is initialized. AppContext installation is
                // later, after this node's own replay returns.
                self.ctx.publish_startup_tier_commit_store(self);
                if let Err(err) = runtime_sources::init_tier_config_mgr(self.clone()).await {
                    info!("TierConfigMgr init error: {}", err);
                }

                if rebalance_auto_start_deferred {
                    let store = self.clone();
                    tokio::spawn(resume_rebalance_after_init(store, gen_rx));
                }

                Ok(())
            }
            .instrument(span),
        )
    }

    /// Rotate the per-generation worker cancellation token (cancelling any retired
    /// generation's loops) and spawn generation-bound supervisors (`decommission`
    /// watchdog, `pool.bin` transaction recovery, and `delete_recovery`) onto `self`.
    pub(super) fn spawn_generation_background_workers(
        self: &Arc<Self>,
        endpoints: &EndpointServerPools,
        parent_rx: &CancellationToken,
    ) -> CancellationToken {
        let gen_rx = self.ctx.rotate_generation_cancel(parent_rx);
        let has_local_decommission_leadership = endpoints.as_ref().iter().any(pool_first_endpoint_is_local);
        if has_local_decommission_leadership {
            // The watchdog checks recovery safety and retries transient failures.
            // Resume persisted work without an unconditional cold-start delay.
            tokio::spawn(supervise_local_decommission_after_init(self.clone(), gen_rx.clone()));
        }

        let recovery_store = self.clone();
        let recovery_rx = gen_rx.clone();
        tokio::spawn(async move {
            let mut delay = std::time::Duration::from_secs(5);
            loop {
                tokio::select! {
                    _ = recovery_rx.cancelled() => return,
                    _ = tokio::time::sleep(delay) => {}
                }
                let result = tokio::select! {
                    _ = recovery_rx.cancelled() => return,
                    result = tokio::time::timeout(std::time::Duration::from_secs(30), recovery_store.recover_pool_meta_transaction()) => result,
                };
                delay = match result {
                    Ok(Ok(_)) => std::time::Duration::from_secs(5),
                    failure => {
                        let error = match failure {
                            Ok(Err(error)) => error,
                            _ => Error::Timeout,
                        };
                        recovery_store.record_pool_meta_recovery_failure(error);
                        (delay * 2).min(std::time::Duration::from_secs(60))
                    }
                };
            }
        });

        super::delete_recovery_runtime::start_delete_recovery(self.clone(), gen_rx.clone());
        gen_rx
    }

    pub fn init_local_disks() {}

    pub fn single_pool(&self) -> bool {
        self.pools.len() == 1
    }

    /// The set-local create-only check is atomic only when every object
    /// mutation uses that same, enabled namespace lock domain.
    pub fn supports_atomic_create_only_write_back(&self) -> bool {
        !self.ctx.lock_manager().is_disabled() && self.pools.len() == 1 && self.pools[0].disk_set.len() == 1
    }
}

#[cfg(test)]
#[path = "init_tests.rs"]
mod tests;
