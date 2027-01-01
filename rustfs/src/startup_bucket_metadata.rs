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

use crate::app::object::OnDemandMigrationWriteBack;
use crate::module_switches::{on_demand_migration_enabled_from_env, set_on_demand_migration_module_enabled};
use crate::on_demand_migration::OnDemandMigrationSys;
use crate::storage_api::startup::bucket_metadata::{
    ECStore, Error as StorageError, Result as StorageResult, get_global_replication_pool, init_background_replication,
    init_bucket_metadata_sys, reconcile_bucket_resync_target_intents_partial, try_migrate_bucket_metadata,
    try_migrate_iam_config,
};
use std::{
    future::Future,
    io::{Error as IoError, Result as IoResult},
    sync::Arc,
    time::{Duration, Instant},
};
use tokio_util::sync::CancellationToken;

const EVENT_BUCKET_ENGINE_RUNTIME_INITIALIZED: &str = "bucket_engine_runtime_initialized";
const EVENT_ON_DEMAND_MIGRATION_RUNTIME_INITIALIZED: &str = "on_demand_migration_runtime_initialized";
const EVENT_BUCKET_METADATA_STARTUP_RETRY: &str = "bucket_metadata_startup_retry";
const EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_CANCELED: &str = "replication_resync_startup_background_canceled";
const EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_COMPLETED: &str = "replication_resync_startup_background_completed";
const EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_FAILED: &str = "replication_resync_startup_background_failed";
const EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_STARTED: &str = "replication_resync_startup_background_started";
const LOG_COMPONENT_STARTUP_BUCKET_METADATA: &str = "startup_bucket_metadata";
const LOG_SUBSYSTEM_BUCKET_ENGINE: &str = "bucket_engine";
const LOG_SUBSYSTEM_ON_DEMAND_MIGRATION: &str = "on_demand_migration";
const LOG_SUBSYSTEM_REPLICATION: &str = "replication";
const LOG_SUBSYSTEM_METADATA_STARTUP: &str = "metadata_startup";
const METADATA_STARTUP_MAX_RETRIES: usize = 15;
const METADATA_STARTUP_RETRY_INTERVAL: Duration = Duration::from_secs(1);
const BUCKET_RESYNC_STARTUP_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(500);
const BUCKET_RESYNC_STARTUP_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(30);
const METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_DURATION_SECONDS: &str =
    "rustfs_replication_resync_startup_background_duration_seconds";
const METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_EVENTS_TOTAL: &str =
    "rustfs_replication_resync_startup_background_events_total";
const METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_STATUS: &str = "rustfs_replication_resync_startup_background_status";
const STARTUP_BACKGROUND_MODE_EMBEDDED: &str = "embedded";
const STARTUP_BACKGROUND_MODE_SERVER: &str = "server";
const STARTUP_BACKGROUND_OUTCOME_CANCELED: &str = "canceled";
const STARTUP_BACKGROUND_OUTCOME_FAILED: &str = "failed";
const STARTUP_BACKGROUND_OUTCOME_STARTED: &str = "started";
const STARTUP_BACKGROUND_OUTCOME_SUCCEEDED: &str = "succeeded";
const STARTUP_BACKGROUND_STATUS_FAILED: f64 = 0.0;
const STARTUP_BACKGROUND_STATUS_SUCCEEDED: f64 = 1.0;
const STARTUP_BACKGROUND_STATUS_RUNNING: f64 = 2.0;
const STARTUP_BACKGROUND_STATUS_CANCELED: f64 = 3.0;

pub(crate) async fn init_embedded_bucket_metadata_runtime(store: Arc<ECStore>, ctx: &CancellationToken) -> IoResult<Vec<String>> {
    let buckets_list = retry_metadata_startup(ctx, "list_buckets", || async {
        store.list_buckets_for_metadata_startup().await.map_err(IoError::other)
    })
    .await?;

    let buckets: Vec<String> = buckets_list.into_iter().map(|v| v.name).collect();

    retry_metadata_startup(ctx, "bucket_migration", || try_migrate_bucket_metadata(store.clone(), &buckets)).await?;
    init_on_demand_migration_runtime();
    init_bucket_engine_runtime();
    init_bucket_metadata_sys(store.clone(), buckets.clone()).await;
    retry_metadata_startup(ctx, "iam_migration", || try_migrate_iam_config(store.clone())).await?;
    init_background_replication(store).await;
    spawn_bucket_resync_startup_reconcile(buckets.clone(), ctx.clone(), false);

    Ok(buckets)
}

pub(crate) async fn init_bucket_metadata_runtime(store: Arc<ECStore>, ctx: CancellationToken) -> IoResult<Vec<String>> {
    let total_drives: usize = store
        .instance_endpoints()
        .unwrap_or_else(|| store.endpoints())
        .as_ref()
        .iter()
        .map(|pool| pool.endpoints.as_ref().len())
        .sum();
    let (max_retries, retry_interval) = if total_drives >= 256 {
        (120, Duration::from_secs(2))
    } else {
        (METADATA_STARTUP_MAX_RETRIES, METADATA_STARTUP_RETRY_INTERVAL)
    };

    let buckets_list = retry_metadata_startup_with(
        &ctx,
        "list_buckets",
        &mut || async { store.list_buckets_for_metadata_startup().await.map_err(IoError::other) },
        max_retries,
        retry_interval,
    )
    .await?;

    let buckets: Vec<String> = buckets_list.into_iter().map(|v| v.name).collect();

    retry_metadata_startup_with(
        &ctx,
        "bucket_migration",
        &mut || try_migrate_bucket_metadata(store.clone(), &buckets),
        max_retries,
        retry_interval,
    )
    .await?;

    retry_metadata_startup_with(
        &ctx,
        "iam_migration",
        &mut || try_migrate_iam_config(store.clone()),
        max_retries,
        retry_interval,
    )
    .await?;
    init_on_demand_migration_runtime();
    init_bucket_engine_runtime();
    init_bucket_metadata_sys(store.clone(), buckets.clone()).await;
    init_background_replication(store).await;
    spawn_bucket_resync_startup_reconcile(buckets.clone(), ctx, true);

    Ok(buckets)
}

async fn retry_metadata_startup<T, Operation, OperationFuture>(
    ctx: &CancellationToken,
    stage: &'static str,
    mut operation: Operation,
) -> IoResult<T>
where
    Operation: FnMut() -> OperationFuture,
    OperationFuture: Future<Output = IoResult<T>>,
{
    retry_metadata_startup_with(ctx, stage, &mut operation, METADATA_STARTUP_MAX_RETRIES, METADATA_STARTUP_RETRY_INTERVAL).await
}

async fn retry_metadata_startup_with<T, Operation, OperationFuture>(
    ctx: &CancellationToken,
    stage: &'static str,
    operation: &mut Operation,
    max_retries: usize,
    retry_interval: Duration,
) -> IoResult<T>
where
    Operation: FnMut() -> OperationFuture,
    OperationFuture: Future<Output = IoResult<T>>,
{
    let mut retries = 0;
    loop {
        let result = tokio::select! {
            biased;
            _ = ctx.cancelled() => return Err(IoError::other(StorageError::OperationCanceled)),
            result = operation() => result,
        };
        match result {
            Ok(value) => return Ok(value),
            Err(error) if metadata_startup_error_is_retryable(&error) && retries < max_retries => {
                retries += 1;
                tracing::warn!(
                    event = EVENT_BUCKET_METADATA_STARTUP_RETRY,
                    component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
                    subsystem = LOG_SUBSYSTEM_METADATA_STARTUP,
                    state = "retrying",
                    stage,
                    retry_count = retries,
                    max_retries,
                    error = %error,
                    "Metadata startup hit a transient quorum error"
                );
                tokio::select! {
                    biased;
                    _ = ctx.cancelled() => return Err(IoError::other(StorageError::OperationCanceled)),
                    _ = tokio::time::sleep(retry_interval) => {}
                }
            }
            Err(error) => return Err(error),
        }
    }
}

fn metadata_startup_error_is_retryable(error: &IoError) -> bool {
    error
        .get_ref()
        .and_then(|source| source.downcast_ref::<StorageError>())
        .is_some_and(|err| {
            err.is_quorum_error()
                || matches!(
                    err,
                    StorageError::Timeout
                        | StorageError::FaultyRemoteDisk
                        | StorageError::FaultyDisk
                        | StorageError::DiskNotFound
                        | StorageError::Lock(_)
                        | StorageError::NamespaceLockQuorumUnavailable { .. }
                )
        })
}

/// Publishes the on-demand migration module switch, installs the app-layer
/// write-back the pull pipeline stores objects with (rustfs/backlog#2153),
/// and registers the runtime's config hook before bucket metadata is
/// loaded, so every cache install path (initial load included) reaches
/// `OnDemandMigrationSys` with a usable write-back (rustfs/backlog#2152).
/// Idempotent across embedded and server startups.
fn init_on_demand_migration_runtime() {
    crate::on_demand_migration::register_metrics();
    let enabled = on_demand_migration_enabled_from_env();
    set_on_demand_migration_module_enabled(enabled);
    let sys = OnDemandMigrationSys::get();
    sys.set_module_enabled(enabled);
    sys.set_write_back(Arc::new(OnDemandMigrationWriteBack::new()));
    let hook_registered = sys.register_config_hook();
    tracing::info!(
        event = EVENT_ON_DEMAND_MIGRATION_RUNTIME_INITIALIZED,
        component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
        subsystem = LOG_SUBSYSTEM_ON_DEMAND_MIGRATION,
        state = if enabled { "enabled" } else { "disabled" },
        hook_registered,
        "On-demand migration runtime initialized"
    );
}

/// Subscribes the bucket engine registry to engine bindings before bucket
/// metadata is loaded, so buckets bound to an engine are never served by the
/// object layer. Idempotent across embedded and server startups.
fn init_bucket_engine_runtime() {
    let hook_registered = crate::bucket_engine::init_bucket_engine_runtime();
    tracing::info!(
        event = EVENT_BUCKET_ENGINE_RUNTIME_INITIALIZED,
        component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
        subsystem = LOG_SUBSYSTEM_BUCKET_ENGINE,
        hook_registered,
        "Bucket engine runtime initialized"
    );
}

fn spawn_bucket_resync_startup_reconcile(buckets: Vec<String>, ctx: CancellationToken, init_resync_after_reconcile: bool) {
    tokio::spawn(async move {
        describe_bucket_resync_startup_background_metrics();
        let bucket_count = buckets.len();
        let mode = bucket_resync_startup_background_mode(init_resync_after_reconcile);
        let started = Instant::now();

        record_bucket_resync_startup_background_started(mode);
        tracing::info!(
            event = EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_STARTED,
            component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
            subsystem = LOG_SUBSYSTEM_REPLICATION,
            state = STARTUP_BACKGROUND_OUTCOME_STARTED,
            mode,
            bucket_count,
            init_resync_after_reconcile,
            "Bucket metadata startup resync reconcile started in background"
        );

        if let Err(error) = run_bucket_resync_startup_reconcile(buckets, ctx, init_resync_after_reconcile).await {
            if !report_bucket_resync_startup_background_error(&error) {
                record_bucket_resync_startup_background_finished(mode, STARTUP_BACKGROUND_OUTCOME_CANCELED, started.elapsed());
                tracing::debug!(
                    event = EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_CANCELED,
                    component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    result = STARTUP_BACKGROUND_OUTCOME_CANCELED,
                    mode,
                    bucket_count,
                    init_resync_after_reconcile,
                    duration_ms = started.elapsed().as_millis() as u64,
                    "Bucket metadata startup resync reconcile canceled during shutdown"
                );
                return;
            }
            record_bucket_resync_startup_background_finished(mode, STARTUP_BACKGROUND_OUTCOME_FAILED, started.elapsed());
            tracing::error!(
                event = EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_FAILED,
                component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                result = "failed",
                mode,
                bucket_count,
                init_resync_after_reconcile,
                duration_ms = started.elapsed().as_millis() as u64,
                error = %error,
                "Bucket metadata startup resync reconcile failed in background"
            );
            return;
        }

        record_bucket_resync_startup_background_finished(mode, STARTUP_BACKGROUND_OUTCOME_SUCCEEDED, started.elapsed());
        tracing::info!(
            event = EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_COMPLETED,
            component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
            subsystem = LOG_SUBSYSTEM_REPLICATION,
            result = "ok",
            mode,
            bucket_count,
            init_resync_after_reconcile,
            duration_ms = started.elapsed().as_millis() as u64,
            "Bucket metadata startup resync reconcile completed in background"
        );
    });
}

fn describe_bucket_resync_startup_background_metrics() {
    static DESCRIBE: std::sync::Once = std::sync::Once::new();
    DESCRIBE.call_once(|| {
        metrics::describe_counter!(
            METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_EVENTS_TOTAL,
            "Bucket metadata startup resync background task events, by fixed mode and outcome"
        );
        metrics::describe_histogram!(
            METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_DURATION_SECONDS,
            "Bucket metadata startup resync background task duration in seconds, by fixed mode and outcome"
        );
        metrics::describe_gauge!(
            METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_STATUS,
            "Latest bucket metadata startup resync background task status by fixed mode: 0=failed, 1=succeeded, 2=running, 3=canceled"
        );
    });
}

fn bucket_resync_startup_background_mode(init_resync_after_reconcile: bool) -> &'static str {
    if init_resync_after_reconcile {
        STARTUP_BACKGROUND_MODE_SERVER
    } else {
        STARTUP_BACKGROUND_MODE_EMBEDDED
    }
}

fn record_bucket_resync_startup_background_started(mode: &'static str) {
    metrics::counter!(
        METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_EVENTS_TOTAL,
        "mode" => mode,
        "outcome" => STARTUP_BACKGROUND_OUTCOME_STARTED
    )
    .increment(1);
    metrics::gauge!(METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_STATUS, "mode" => mode).set(STARTUP_BACKGROUND_STATUS_RUNNING);
}

fn record_bucket_resync_startup_background_finished(mode: &'static str, outcome: &'static str, duration: Duration) {
    let status = match outcome {
        STARTUP_BACKGROUND_OUTCOME_SUCCEEDED => STARTUP_BACKGROUND_STATUS_SUCCEEDED,
        STARTUP_BACKGROUND_OUTCOME_CANCELED => STARTUP_BACKGROUND_STATUS_CANCELED,
        _ => STARTUP_BACKGROUND_STATUS_FAILED,
    };
    metrics::counter!(
        METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_EVENTS_TOTAL,
        "mode" => mode,
        "outcome" => outcome
    )
    .increment(1);
    metrics::histogram!(
        METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_DURATION_SECONDS,
        "mode" => mode,
        "outcome" => outcome
    )
    .record(duration.as_secs_f64());
    metrics::gauge!(METRIC_REPLICATION_RESYNC_STARTUP_BACKGROUND_STATUS, "mode" => mode).set(status);
}

async fn run_bucket_resync_startup_reconcile(
    buckets: Vec<String>,
    ctx: CancellationToken,
    init_resync_after_reconcile: bool,
) -> StorageResult<()> {
    if init_resync_after_reconcile && let Some(pool) = get_global_replication_pool() {
        // A node without ready buckets also has to go on with the runs of nodes that stop later.
        pool.init_resync(ctx.clone(), Vec::new()).await?;
    }
    run_bucket_resync_startup_reconcile_with_retry(
        buckets,
        ctx,
        init_resync_after_reconcile,
        BUCKET_RESYNC_STARTUP_RETRY_INITIAL_BACKOFF,
        BUCKET_RESYNC_STARTUP_RETRY_MAX_BACKOFF,
        |pending, cancel| async move { reconcile_bucket_resync_target_intents_partial(&pending, &cancel).await },
        |cancel, ready_buckets| async move {
            let Some(pool) = get_global_replication_pool() else {
                return Err(StorageError::other("replication pool is not initialized"));
            };
            pool.init_resync(cancel, ready_buckets).await
        },
    )
    .await
}

async fn run_bucket_resync_startup_reconcile_with_retry<ReconcileFn, ReconcileFut, InitFn, InitFut>(
    buckets: Vec<String>,
    ctx: CancellationToken,
    init_resync_after_reconcile: bool,
    initial_backoff: Duration,
    max_backoff: Duration,
    mut reconcile: ReconcileFn,
    mut init_resync: InitFn,
) -> StorageResult<()>
where
    ReconcileFn: FnMut(Vec<String>, CancellationToken) -> ReconcileFut,
    ReconcileFut: Future<Output = StorageResult<(Vec<String>, Vec<(String, StorageError)>)>>,
    InitFn: FnMut(CancellationToken, Vec<String>) -> InitFut,
    InitFut: Future<Output = StorageResult<()>>,
{
    let mut pending_reconcile = buckets;
    let mut pending_init_resync: Vec<String> = Vec::new();
    let mut backoff = initial_backoff.max(Duration::from_millis(1));
    let max_backoff = max_backoff.max(backoff);
    let mut attempts: u32 = 0;
    let mut last_error: Option<String> = None;

    loop {
        if ctx.is_cancelled() {
            return Err(StorageError::OperationCanceled);
        }

        let mut step_error: Option<String> = None;
        if !pending_reconcile.is_empty() {
            match reconcile(pending_reconcile.clone(), ctx.clone()).await {
                Ok((reconciled, failed)) => {
                    if init_resync_after_reconcile && !reconciled.is_empty() {
                        pending_init_resync.extend(reconciled);
                    }
                    if failed.is_empty() {
                        pending_reconcile.clear();
                    } else {
                        let summary = failed
                            .iter()
                            .map(|(bucket, err)| format!("{bucket}: {err}"))
                            .collect::<Vec<_>>()
                            .join("; ");
                        pending_reconcile = failed.into_iter().map(|(bucket, _)| bucket).collect();
                        step_error = Some(format!("bucket resync target intent reconciliation deferred: {summary}"));
                    }
                }
                Err(StorageError::OperationCanceled) => return Err(StorageError::OperationCanceled),
                Err(err) => {
                    step_error = Some(err.to_string());
                }
            }
        }

        if init_resync_after_reconcile && !pending_init_resync.is_empty() {
            match init_resync(ctx.clone(), pending_init_resync.clone()).await {
                Ok(()) => pending_init_resync.clear(),
                Err(StorageError::OperationCanceled) => return Err(StorageError::OperationCanceled),
                Err(err) => {
                    step_error = Some(err.to_string());
                }
            }
        }

        if pending_reconcile.is_empty() && (!init_resync_after_reconcile || pending_init_resync.is_empty()) {
            if attempts > 0 {
                tracing::info!(
                    event = EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_COMPLETED,
                    component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
                    subsystem = LOG_SUBSYSTEM_REPLICATION,
                    attempts,
                    "Bucket metadata startup resync reconcile recovered after transient errors"
                );
            }
            return Ok(());
        }

        attempts = attempts.saturating_add(1);
        let err_text = step_error.unwrap_or_else(|| "transient startup resync reconciliation failure".to_string());
        if last_error.as_deref() != Some(err_text.as_str()) {
            tracing::warn!(
                event = EVENT_REPLICATION_RESYNC_STARTUP_BACKGROUND_FAILED,
                component = LOG_COMPONENT_STARTUP_BUCKET_METADATA,
                subsystem = LOG_SUBSYSTEM_REPLICATION,
                attempts,
                remaining_reconcile = pending_reconcile.len(),
                remaining_init_resync = pending_init_resync.len(),
                error = %err_text,
                "Bucket metadata startup resync reconcile deferred; retrying with backoff"
            );
            last_error = Some(err_text);
        }

        tokio::select! {
            _ = ctx.cancelled() => return Err(StorageError::OperationCanceled),
            _ = tokio::time::sleep(backoff) => {}
        }
        backoff = backoff.saturating_mul(2).min(max_backoff);
    }
}

fn report_bucket_resync_startup_background_error(error: &StorageError) -> bool {
    !matches!(error, StorageError::OperationCanceled)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn startup_resync_background_error_reporting_skips_shutdown() {
        assert!(!report_bucket_resync_startup_background_error(&StorageError::OperationCanceled));
        assert!(report_bucket_resync_startup_background_error(&StorageError::other(
            "replication pool is not initialized"
        )));
    }

    #[test]
    fn startup_resync_background_observability_uses_fixed_modes_and_statuses() {
        assert_eq!(bucket_resync_startup_background_mode(true), STARTUP_BACKGROUND_MODE_SERVER);
        assert_eq!(bucket_resync_startup_background_mode(false), STARTUP_BACKGROUND_MODE_EMBEDDED);
        assert_eq!(STARTUP_BACKGROUND_STATUS_FAILED, 0.0);
        assert_eq!(STARTUP_BACKGROUND_STATUS_SUCCEEDED, 1.0);
        assert_eq!(STARTUP_BACKGROUND_STATUS_RUNNING, 2.0);
        assert_eq!(STARTUP_BACKGROUND_STATUS_CANCELED, 3.0);
    }

    #[tokio::test]
    async fn metadata_startup_retries_only_quorum_errors() {
        let mut attempts = 0;
        retry_metadata_startup_with(
            &CancellationToken::new(),
            "bucket_migration",
            &mut || {
                attempts += 1;
                std::future::ready(if attempts == 1 {
                    Err(IoError::other(StorageError::InsufficientReadQuorum(
                        ".minio.sys".into(),
                        "config/iam/".into(),
                    )))
                } else {
                    Ok(())
                })
            },
            1,
            Duration::ZERO,
        )
        .await
        .expect("quorum recovery must allow startup to continue");
        assert_eq!(attempts, 2);

        let mut deterministic_attempts = 0;
        let error = retry_metadata_startup_with(
            &CancellationToken::new(),
            "iam_migration",
            &mut || {
                deterministic_attempts += 1;
                std::future::ready(Err::<(), _>(IoError::other("incompatible IAM metadata")))
            },
            1,
            Duration::ZERO,
        )
        .await
        .expect_err("deterministic migration errors must fail immediately");
        assert_eq!(error.to_string(), "incompatible IAM metadata");
        assert_eq!(deterministic_attempts, 1);
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_startup_preserves_quorum_error_when_retries_are_exhausted() {
        let mut attempts = 0;
        let error = retry_metadata_startup_with(
            &CancellationToken::new(),
            "bucket_migration",
            &mut || {
                attempts += 1;
                std::future::ready(Err::<(), _>(IoError::other(StorageError::InsufficientReadQuorum(
                    ".rustfs.sys".into(),
                    "buckets/bucket/.metadata.bin".into(),
                ))))
            },
            2,
            Duration::from_secs(1),
        )
        .await
        .expect_err("an unavailable authority must not become an empty metadata success");
        assert_eq!(attempts, 3);
        assert!(metadata_startup_error_is_retryable(&error));
    }

    #[test]
    fn metadata_startup_never_retries_corruption_or_string_only_quorum_errors() {
        for error in [
            IoError::other(StorageError::FileCorrupt),
            IoError::other(StorageError::OperationCanceled),
            IoError::new(std::io::ErrorKind::PermissionDenied, "metadata access denied"),
            IoError::other("insufficient read quorum"),
        ] {
            assert!(!metadata_startup_error_is_retryable(&error));
        }
    }

    #[tokio::test]
    async fn metadata_startup_retries_typed_timeout_and_remote_disk_errors() {
        for transient in [
            StorageError::Timeout,
            StorageError::FaultyRemoteDisk,
            StorageError::DiskNotFound,
        ] {
            assert!(
                metadata_startup_error_is_retryable(&IoError::other(transient)),
                "typed transient startup storage error must be retryable"
            );
        }

        let mut attempts = 0;
        retry_metadata_startup_with(
            &CancellationToken::new(),
            "list_buckets",
            &mut || {
                attempts += 1;
                std::future::ready(if attempts == 1 {
                    Err(IoError::other(StorageError::Timeout))
                } else {
                    Ok(())
                })
            },
            2,
            Duration::ZERO,
        )
        .await
        .expect("transient timeout during peer restart must be retried");
        assert_eq!(attempts, 2);
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_startup_cancels_inflight_operations_and_retry_waits() {
        for pending_operation in [false, true] {
            let ctx = CancellationToken::new();
            let cancel = ctx.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs(1)).await;
                cancel.cancel();
            });
            let error = retry_metadata_startup_with(
                &ctx,
                "bucket_migration",
                &mut || async {
                    if pending_operation {
                        std::future::pending::<()>().await;
                    }
                    Err::<(), _>(IoError::other(StorageError::InsufficientReadQuorum(
                        ".rustfs.sys".into(),
                        "buckets/bucket/.metadata.bin".into(),
                    )))
                },
                2,
                Duration::from_secs(20),
            )
            .await
            .expect_err("shutdown must interrupt both storage I/O and backoff");
            assert!(matches!(
                error.get_ref().and_then(|source| source.downcast_ref::<StorageError>()),
                Some(StorageError::OperationCanceled)
            ));
        }
    }

    #[tokio::test(start_paused = true)]
    async fn metadata_startup_does_not_cap_healthy_migration_duration() {
        // Large bucket inventories can legitimately take longer than a fixed
        // wall-clock deadline. Bound retry count, not a healthy migration.
        retry_metadata_startup_with(
            &CancellationToken::new(),
            "bucket_migration",
            &mut || async {
                tokio::time::sleep(Duration::from_secs(120)).await;
                Ok(())
            },
            2,
            Duration::from_secs(1),
        )
        .await
        .expect("healthy migration must not be aborted by a fleet readiness deadline");
    }

    #[tokio::test(start_paused = true)]
    async fn startup_resync_reconcile_isolates_failing_bucket_and_retries_until_recovered() {
        let ctx = CancellationToken::new();
        let mut reconcile_attempts = 0usize;
        let mut initialized_batches: Vec<Vec<String>> = Vec::new();

        run_bucket_resync_startup_reconcile_with_retry(
            vec!["healthy-a".to_string(), "transient-b".to_string()],
            ctx,
            true,
            Duration::from_millis(10),
            Duration::from_millis(40),
            |pending, _| {
                reconcile_attempts += 1;
                let attempt = reconcile_attempts;
                async move {
                    if attempt == 1 {
                        assert_eq!(pending, vec!["healthy-a".to_string(), "transient-b".to_string()]);
                        Ok((vec!["healthy-a".to_string()], vec![("transient-b".to_string(), StorageError::Timeout)]))
                    } else {
                        assert_eq!(pending, vec!["transient-b".to_string()]);
                        Ok((vec!["transient-b".to_string()], Vec::new()))
                    }
                }
            },
            |_, ready| {
                initialized_batches.push(ready);
                async { Ok(()) }
            },
        )
        .await
        .expect("transient per-bucket reconcile failure must retry and recover");

        assert_eq!(reconcile_attempts, 2);
        assert_eq!(
            initialized_batches,
            vec![vec!["healthy-a".to_string()], vec!["transient-b".to_string()]],
            "healthy buckets must initialize resync immediately while failed bucket retries and recovers"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn startup_resync_reconcile_retry_stops_cleanly_on_shutdown() {
        let ctx = CancellationToken::new();
        let cancel = ctx.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(50)).await;
            cancel.cancel();
        });

        let err = run_bucket_resync_startup_reconcile_with_retry(
            vec!["stuck-bucket".to_string()],
            ctx,
            true,
            Duration::from_secs(10),
            Duration::from_secs(30),
            |pending, _| async move { Ok((Vec::new(), vec![(pending[0].clone(), StorageError::Timeout)])) },
            |_, _| async { Ok(()) },
        )
        .await
        .expect_err("shutdown must cancel startup resync reconcile retry");

        assert!(matches!(err, StorageError::OperationCanceled));
    }

    /// A node can start before the first bucket is made. It has nothing to reconcile then, but it still has to go on with
    /// a run whose node stops later.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[serial_test::serial]
    async fn server_startup_without_buckets_takes_over_later_runs() {
        use crate::storage_api::startup::bucket_metadata::{
            BUCKET_TARGETS_FILE, BucketTarget, BucketTargets, ResyncOpts, ResyncStatusType, update_bucket_metadata_config,
        };
        let env = rustfs_test_utils::TestECStoreEnv::builder()
            .prefix("resync_takeover_startup")
            .disk_count(1)
            .build()
            .await;
        init_background_replication(env.ecstore.clone()).await;
        temp_env::async_with_vars([("RUSTFS_REPL_RESYNC_POLL_MAX_MS", Some("50"))], async {
            run_bucket_resync_startup_reconcile(Vec::new(), CancellationToken::new(), true)
                .await
                .expect("startup without buckets");
        })
        .await;

        let bucket = "bucket-made-after-the-start";
        let arn = "arn:rustfs:replication::remote:bucket-made-after-the-start";
        env.make_bucket(bucket, true).await;
        let targets = BucketTargets {
            targets: vec![BucketTarget {
                arn: arn.to_string(),
                reset_id: "run".to_string(),
                ..Default::default()
            }],
        };
        let encoded = serde_json::to_vec(&targets).expect("encode targets");
        update_bucket_metadata_config(bucket, BUCKET_TARGETS_FILE, encoded)
            .await
            .expect("write the targets");
        let pool = get_global_replication_pool().expect("replication pool");
        // Admitted but never activated, as if its node had stopped.
        pool.admit_bucket_resync(ResyncOpts {
            bucket: bucket.to_string(),
            arn: arn.to_string(),
            resync_id: "run".to_string(),
            resync_before: None,
        })
        .await
        .expect("admit the run");

        let status = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let saved = pool
                    .read_durable_bucket_resync_status(bucket)
                    .await
                    .expect("read the saved run");
                let status = saved.targets_map[arn].resync_status;
                if status != ResyncStatusType::ResyncPending {
                    break status;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the run should be taken over");
        assert_eq!(
            status,
            ResyncStatusType::ResyncFailed,
            "the bucket has no replication rule for the target"
        );
    }
}
