// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Startup and shutdown ownership for one server's Vector maintenance worker.

use super::*;
use crate::runtime_sources::ServerContextSlot;
use crate::table_catalog::{
    CatalogBackgroundTask, CatalogBackgroundTaskError, VectorMaintenanceExecutionIdentityV1, VectorMaintenanceRuntimeConfig,
    spawn_vector_maintenance,
};
use futures::future::BoxFuture;
use rustfs_config::server_config::Config;
use tokio_util::sync::CancellationToken;

const LOG_COMPONENT: &str = "vector";
const LOG_SUBSYSTEM: &str = "maintenance";
const EVENT_VECTOR_MAINTENANCE_ADMISSION: &str = "vector_maintenance_admission";

pub(crate) fn spawn(
    server: Arc<ServerContextSlot>,
    node_admission: Option<Arc<rustfs_concurrency::adaptive::NodeAdmission>>,
    shutdown: &CancellationToken,
) -> CatalogBackgroundTask {
    CatalogBackgroundTask::start_fallible(shutdown, move |cancellation| async move {
        let app = loop {
            if cancellation.is_cancelled() {
                return Ok::<(), CatalogBackgroundTaskError>(());
            }
            if let Some(app) = server.installed_app_context()
                && app.iam().is_ready()
            {
                break app;
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return Ok(()),
                _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
            }
        };
        let config = app.server_config().get().unwrap_or_default();
        let enabled = super::super::s3vectors_enabled_from_env();
        let _worker = server.track_vector_worker(&cancellation);
        if enabled {
            run_directory_pass_with_requests(&app, None, &cancellation).await;
        }
        if cancellation.is_cancelled() {
            return Ok(());
        }
        let result = admitted_runtime(app.clone(), server.clone(), config, node_admission, &cancellation).await;
        let mut worker = match result {
            Ok(Some(worker)) => worker,
            Ok(None) => return Ok(()),
            Err(error) => {
                tracing::error!(
                    event = EVENT_VECTOR_MAINTENANCE_ADMISSION,
                    component = LOG_COMPONENT, subsystem = LOG_SUBSYSTEM, error = %error,
                    "Vector maintenance startup admission failed"
                );
                return Err(CatalogBackgroundTaskError::Worker(Box::new(error)));
            }
        };
        // The outer task keeps the original owner until every admitted operation joins.
        // Its caller retains the original shutdown deadline when this takes longer.
        let period = crate::table_catalog::DEFAULT_VECTOR_BUCKET_RESERVATION_LEASE;
        let mut interval = tokio::time::interval_at(tokio::time::Instant::now() + period, period);
        interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let directory_runtime = app.vector_bucket_directory_runtime();
        let result = 'run: {
            let mut deferred_backoff_until: Option<tokio::time::Instant> = None;
            if enabled {
                let deferred_only = tokio::select! {
                    biased;
                    result = worker.join_result() => break 'run result,
                    deferred_only = run_directory_pass_with_requests(&app, Some(&server.text_build_requests), &cancellation) => deferred_only,
                };
                deferred_backoff_until =
                    deferred_only.then(|| tokio::time::Instant::now() + std::time::Duration::from_millis(100));
            }
            loop {
                tokio::select! {
                    biased;
                    result = worker.join_result() => break result,
                    _ = cancellation.cancelled() => break worker.join_result().await,
                    _ = directory_runtime.bucket_retirement_notified(), if enabled => {
                        if let Some(until) = deferred_backoff_until
                            && tokio::time::Instant::now() < until
                        {
                            tokio::select! {
                                biased;
                                result = worker.join_result() => break result,
                                _ = cancellation.cancelled() => break worker.join_result().await,
                                _ = tokio::time::sleep_until(until) => {}
                            }
                        }
                        let deferred_only = tokio::select! {
                            biased;
                            result = worker.join_result() => break result,
                            deferred_only = run_directory_pass_with_requests(&app, Some(&server.text_build_requests), &cancellation) => deferred_only,
                        };
                        deferred_backoff_until = deferred_only.then(|| tokio::time::Instant::now() + std::time::Duration::from_millis(100));
                    }
                    _ = interval.tick(), if enabled => {
                        let deferred_only = tokio::select! {
                            biased;
                            result = worker.join_result() => break result,
                            deferred_only = run_directory_pass_with_requests(&app, Some(&server.text_build_requests), &cancellation) => deferred_only,
                        };
                        deferred_backoff_until = deferred_only.then(|| tokio::time::Instant::now() + std::time::Duration::from_millis(100));
                    }
                }
            }
        };
        match result {
            Some(Ok(())) => Ok(()),
            Some(Err(error)) => {
                tracing::error!(
                    event = EVENT_VECTOR_MAINTENANCE_ADMISSION,
                    component = LOG_COMPONENT, subsystem = LOG_SUBSYSTEM, error = %error,
                    "Vector maintenance worker terminated unexpectedly"
                );
                Err(error)
            }
            None => Err(CatalogBackgroundTaskError::Worker(Box::new(std::io::Error::other(
                "Vector maintenance worker completion was not observed",
            )))),
        }
    })
}

fn admitted_runtime<'a>(
    app: Arc<AppContext>,
    server: Arc<ServerContextSlot>,
    snapshot: Config,
    node_admission: Option<Arc<rustfs_concurrency::adaptive::NodeAdmission>>,
    cancellation: &'a CancellationToken,
) -> BoxFuture<'a, Result<Option<CatalogBackgroundTask>, VectorMaintenanceExecutionError>> {
    async move {
        let mut config = VectorMaintenanceRuntimeConfig::from_server_config(&snapshot)?.with_env_overrides()?;
        let s3vectors_enabled = super::super::s3vectors_enabled_from_env();
        if s3vectors_enabled || config.enabled {
            config.text_build_requests = Some(server.text_build_requests.clone());
            config.diagnostics = Some(app.vector_diagnostics());
        } else {
            return Ok(None);
        }
        let (backend, context) = execution_context(app, &config).await?;
        spawn_vector_maintenance(config, server, backend, context, node_admission, cancellation).map_err(Into::into)
    }
    .boxed()
}

/// Requests and the background worker share the startup barrier. A failed
/// migration leaves it open for retry, so an old bucket cannot be shadowed.
pub(crate) fn ensure_directory_initialized(
    app: &Arc<AppContext>,
) -> BoxFuture<'_, Result<(), crate::app::bucket_usecase::BucketResolveError>> {
    Box::pin(async move {
        let runtime = app.vector_bucket_directory_runtime();
        runtime
            .startup
            .get_or_try_init(|| async {
                let single_node_restart = app.object_store().instance_endpoints().is_some_and(|pools| {
                    !pools.as_ref().is_empty()
                        && pools
                            .as_ref()
                            .iter()
                            .all(|pool| pool.endpoints.as_ref().iter().all(|endpoint| endpoint.is_local))
                });
                let region = directory_region(app);
                let usecase = crate::app::bucket_usecase::DefaultBucketUsecase::with_context(Some(app.clone()));
                let imported = usecase
                    .import_legacy_vector_buckets(&crate::app::storage_api::managed::AccountNamespaceId::empty(), &region)
                    .await;
                recover_directory(app, single_node_restart, None).await;
                imported
            })
            .await?;
        Ok(())
    })
}

fn directory_region(app: &AppContext) -> String {
    app.region()
        .get()
        .map(|region| region.to_string())
        .unwrap_or_else(|| rustfs_config::RUSTFS_REGION.to_owned())
}

#[cfg(test)]
pub(in crate::app::vector_usecase) async fn run_directory_pass(app: &Arc<AppContext>, cancellation: &CancellationToken) {
    let _ = run_directory_pass_with_requests(app, None, cancellation).await;
}

/// Returns `true` when the pass observed at least one `Deferred` retirement and zero
/// `CleanedUp` completions, allowing notification bursts to coalesce cleanly.
async fn run_directory_pass_with_requests(
    app: &Arc<AppContext>,
    text_build_requests: Option<&crate::table_catalog::VectorTextBuildRequests>,
    cancellation: &CancellationToken,
) -> bool {
    if cancellation.is_cancelled() {
        return false;
    }
    if app.vector_bucket_directory_runtime().startup.initialized() {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => false,
            deferred_only = recover_directory(app, false, text_build_requests) => deferred_only,
        }
    } else {
        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return false,
            result = ensure_directory_initialized(app) => result,
        };
        if let Err(error) = result {
            tracing::warn!(
                event = EVENT_VECTOR_MAINTENANCE_ADMISSION,
                component = LOG_COMPONENT, subsystem = LOG_SUBSYSTEM, result = "retry",
                error = %error,
                "Vector bucket directory initialization failed"
            );
            false
        } else if text_build_requests.is_some() && !cancellation.is_cancelled() {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => false,
                deferred_only = recover_directory(app, false, text_build_requests) => deferred_only,
            }
        } else {
            false
        }
    }
}

async fn recover_directory(
    app: &Arc<AppContext>,
    single_node_restart: bool,
    text_build_requests: Option<&crate::table_catalog::VectorTextBuildRequests>,
) -> bool {
    let usecase = crate::app::bucket_usecase::DefaultBucketUsecase::with_context(Some(app.clone()));
    match usecase
        .recover_vector_bucket_directory_with_requests(
            &crate::app::storage_api::managed::AccountNamespaceId::empty(),
            &directory_region(app),
            single_node_restart,
            text_build_requests,
        )
        .await
    {
        Ok(outcomes) => {
            let any_deferred = outcomes
                .iter()
                .any(|outcome| matches!(outcome, crate::app::bucket_usecase::VectorBucketRecoveryOutcome::Deferred));
            let any_cleaned = outcomes
                .iter()
                .any(|outcome| matches!(outcome, crate::app::bucket_usecase::VectorBucketRecoveryOutcome::CleanedUp));
            any_deferred && !any_cleaned
        }
        Err(error) => {
            tracing::warn!(
                event = EVENT_VECTOR_MAINTENANCE_ADMISSION,
                component = LOG_COMPONENT, subsystem = LOG_SUBSYSTEM, result = "retry",
                error = %error,
                "Vector bucket directory recovery incomplete"
            );
            true
        }
    }
}

pub(crate) async fn execution_context(
    app: Arc<AppContext>,
    config: &VectorMaintenanceRuntimeConfig,
) -> Result<
    (
        super::super::Backend,
        crate::table_catalog::VectorMaintenanceExecutionContext<super::super::Backend>,
    ),
    VectorMaintenanceExecutionError,
> {
    let (identity, _) = resolve_identity(&app, &config.execution_account)
        .await
        .map_err(maintenance_execution_error)?;
    let execution_identity =
        VectorMaintenanceExecutionIdentityV1::try_new(identity.account().into(), *identity.user_generation())?;
    let backend = super::super::Backend::new_with_managed_candidate_reader(
        app.object_store(),
        Arc::new(super::super::dataset::CandidateReader::default()),
    );
    let policy = config.job_policy()?;
    let source = Arc::new(source::MaintenanceSource {
        app: app.clone(),
        backend: backend.clone(),
        identity: execution_identity.clone(),
        policy,
        gc_scan: parking_lot::Mutex::new(None),
    });
    let limits = ManifestIoLimits {
        max_manifest_bytes: std::num::NonZeroU64::new(64 * 1024 * 1024).expect("positive manifest read limit"),
        max_concurrent_reads: config.io_concurrency,
    };
    let executor = Arc::new(MaintenanceExecutor::new(app, identity, limits, source.clone()));
    Ok((
        backend,
        crate::table_catalog::VectorMaintenanceExecutionContext {
            identity: execution_identity,
            source,
            executor,
        },
    ))
}

#[cfg(test)]
pub(crate) async fn run_text_build_batch(
    app: Arc<AppContext>,
    catalog: Arc<Catalog>,
    entry: &crate::table_catalog::VectorCatalogEntry,
) -> Result<crate::table_catalog::VectorMaintenanceWorkerResult, VectorMaintenanceExecutionError> {
    use crate::table_catalog::*;
    let mut config = VectorMaintenanceRuntimeConfig::default();
    let diagnostics = app.vector_diagnostics();
    config.diagnostics = Some(diagnostics.clone());
    let (_, context) = execution_context(app, &config).await?;
    let Some(checkpoint) = context
        .source
        .text_build_checkpoint(&VectorMaintenanceHeadV1::from_entry(entry)?)?
    else {
        return Ok(VectorMaintenanceWorkerResult::Skipped(VectorMaintenanceNotEligible::ResourceChanged));
    };
    let head = entry.head();
    let resource = VectorMaintenanceResourceV1::try_new(head.resource_identity(), head.namespace(), head.name())?;
    let worker = VectorMaintenanceWorker::try_new("text-build-test".into(), uuid::Uuid::new_v4(), context.identity.clone())?;
    let policy = config.job_policy()?;
    let control = VectorMaintenanceControl::new(
        CancellationToken::new(),
        tokio::time::Instant::now() + config.execution_admission_budget,
        VectorMaintenanceBudgets::new(&config, None)?,
    )
    .with_diagnostics(diagnostics);
    execute_vector_text_build((*catalog).clone(), resource, checkpoint, policy, worker, context, control).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    #[serial_test::serial]
    fn default_vector_worker_starts_with_system_identity_and_honors_explicit_off() {
        use crate::table_catalog::{ENV_S3VECTORS_MAINTENANCE_ENABLE, ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT};

        temp_env::with_vars(
            [
                (rustfs_config::ENV_S3VECTORS_ENABLE, Some("false")),
                (ENV_S3VECTORS_MAINTENANCE_ENABLE, None::<&str>),
                (ENV_S3VECTORS_MAINTENANCE_EXECUTION_ACCOUNT, None),
            ],
            || {
                crate::app::gating_test_env::run_large_stack_test("vector-worker-default-on", || async {
                    let fixture = crate::app::vector_usecase::tests::Fixture::new().await;
                    let app = fixture.app;
                    let server = fixture.service.server;
                    let shutdown = CancellationToken::new();
                    let disabled = Config::unmarshal(br#"{"s3vectors_maintenance":{"_":[{"key":"enable","value":"off"}]}}"#)
                        .expect("load explicit opt-out configuration");
                    assert!(
                        admitted_runtime(app.clone(), server.clone(), disabled, None, &shutdown)
                            .await
                            .expect("read explicitly disabled maintenance")
                            .is_none()
                    );
                    let unconfigured = Config::unmarshal(br#"{}"#).expect("load configuration without maintenance override");
                    let worker = admitted_runtime(app, server, unconfigured, None, &shutdown)
                        .await
                        .expect("admit the system maintenance identity")
                        .expect("default configuration starts the worker");
                    crate::startup_shutdown::stop_catalog_background_task(Some(worker))
                        .await
                        .expect("receive a successful maintenance shutdown receipt");
                })
            },
        );
    }

    #[test]
    #[serial_test::serial]
    fn run_directory_pass_aborts_promptly_when_cancelled_mid_pass() {
        use crate::app::bucket_usecase::{LegacyVectorBucketImportHookGuard, legacy_vector_storage_bucket_id};
        use crate::app::gating_test_env::isolated_multi_pool_ecstore;
        use crate::app::storage_api::managed::{
            AccountNamespaceId, BucketHandle, BucketIncarnation, BucketKind, BucketPublicName, make_managed_bucket,
        };
        use crate::app::storage_api::test::contract::bucket::MakeBucketOptions;

        temp_env::with_vars([(rustfs_config::ENV_S3VECTORS_ENABLE, Some("true"))], || {
            crate::app::gating_test_env::run_large_stack_test("vector-directory-pass-cancel", || async {
                let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
                let (_temp_dir, _paths, store) = isolated_multi_pool_ecstore().await;
                let app = Arc::new(AppContext::new(store.clone(), ambient.iam(), ambient.kms()));
                let region = directory_region(&app);
                let account = AccountNamespaceId::empty();
                let public_name = BucketPublicName::try_new("cancel-mid-import".to_owned()).unwrap();
                let storage_id = legacy_vector_storage_bucket_id(&account, &region, &public_name).unwrap();
                let legacy_handle = BucketHandle::try_from_parts(
                    BucketKind::Vector,
                    account,
                    region,
                    public_name,
                    storage_id.clone(),
                    BucketIncarnation::try_new(uuid::Uuid::new_v4()).unwrap(),
                )
                .unwrap();
                make_managed_bucket(&store, &legacy_handle, &[], &[], &MakeBucketOptions::default())
                    .await
                    .unwrap();

                let (entered_tx, entered_rx) = tokio::sync::oneshot::channel::<()>();
                let entered_tx = std::sync::Mutex::new(Some(entered_tx));
                let (_never_tx, never_rx) = tokio::sync::oneshot::channel::<()>();
                let never_rx = Arc::new(tokio::sync::Mutex::new(Some(never_rx)));
                let target_id = storage_id.as_str().to_owned();
                let _hook = LegacyVectorBucketImportHookGuard::install(move |observed| {
                    let tx = if observed == target_id {
                        entered_tx.lock().unwrap().take()
                    } else {
                        None
                    };
                    let never_rx = Arc::clone(&never_rx);
                    async move {
                        if let Some(tx) = tx {
                            let _ = tx.send(());
                            if let Some(rx) = never_rx.lock().await.take() {
                                let _ = rx.await;
                            }
                        }
                    }
                });

                let shutdown = CancellationToken::new();
                let pass_app = app.clone();
                let pass_cancel = shutdown.clone();
                let pass_task = tokio::spawn(async move {
                    run_directory_pass(&pass_app, &pass_cancel).await;
                });

                tokio::time::timeout(std::time::Duration::from_secs(5), entered_rx)
                    .await
                    .expect("run_directory_pass reaches legacy import hook")
                    .expect("hook entered");
                assert!(!pass_task.is_finished(), "pass must still be blocked inside import hook");

                shutdown.cancel();
                tokio::time::timeout(std::time::Duration::from_secs(2), pass_task)
                    .await
                    .expect("cancelled run_directory_pass exits promptly without waiting for blocked import")
                    .expect("pass task joined cleanly");
                assert!(
                    !app.vector_bucket_directory_runtime().startup.initialized(),
                    "cancelled startup pass must leave OnceCell uninitialized"
                );
            })
        });
    }
}
