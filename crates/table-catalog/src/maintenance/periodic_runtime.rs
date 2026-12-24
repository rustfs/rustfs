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

#[cfg(test)]
use crate::storage_api::startup::services::ServerContextSlot;
use crate::{CatalogServerContext, TableCatalogStoreResult};
use futures::future::BoxFuture;
use std::{future::Future, sync::Arc, time::Duration};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const LOG_COMPONENT: &str = "table_catalog";
const LOG_SUBSYSTEM: &str = "maintenance";

pub fn tick_delay(interval: Duration) -> Duration {
    // Delay after completion avoids catch-up bursts; jitter spreads node scans.
    interval + Duration::from_secs(rand::random_range(0..=interval.as_secs() / 10))
}

pub fn wait_for_tick(cancellation: &CancellationToken, delay: Duration) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => false,
            _ = tokio::time::sleep(delay) => true,
        }
    })
}

pub async fn finish_owned_catalog_pass<F: Future>(
    pass: F,
    cancellation: &CancellationToken,
    deadline: Instant,
    event: &'static str,
) -> F::Output {
    tokio::pin!(pass);
    tokio::select! {
        biased;
        result = &mut pass => result,
        _ = cancellation.cancelled() => pass.await,
        _ = tokio::time::sleep_until(deadline) => {
            warn!(
                event, component = LOG_COMPONENT, subsystem = LOG_SUBSYSTEM,
                state = "draining", reason = "admission_deadline",
                "Maintenance scheduler stopped admitting work while its store call drains"
            );
            pass.await
        }
    }
}

use super::config::VectorMaintenanceRuntimeConfig;
use super::periodic::{VectorMaintenancePassReport, VectorMaintenanceScheduler};
use super::worker::{VectorMaintenanceExecutionContext, VectorMaintenanceRuntimeFailure};
use crate::{CatalogBackgroundTask, TableCatalogObjectBackend};

const EVENT_VECTOR_SCHEDULER: &str = "vector_maintenance_runtime";

/// The caller supplies the selected identity after this server's IAM has become ready.
/// The returned owner must be stopped and joined through the existing shutdown path.
pub fn spawn_vector_maintenance<B, S>(
    config: VectorMaintenanceRuntimeConfig,
    server: Arc<S>,
    backend: B,
    context: VectorMaintenanceExecutionContext<B>,
    node_admission: Option<Arc<rustfs_concurrency::adaptive::NodeAdmission>>,
    shutdown: &CancellationToken,
) -> TableCatalogStoreResult<Option<CatalogBackgroundTask>>
where
    B: TableCatalogObjectBackend,
    S: CatalogServerContext + ?Sized,
{
    config.validate()?;
    if !config.enabled && config.text_build_requests.is_none() {
        return Ok(None);
    }
    let interval = config.discovery_interval;
    let pass_budget = config.pass_admission_budget;
    let VectorMaintenanceExecutionContext {
        identity,
        source,
        executor,
    } = context;
    let scheduler = VectorMaintenanceScheduler::new(config, backend, source, executor, identity, node_admission)?;
    Ok(Some(CatalogBackgroundTask::start_fallible(shutdown, move |cancellation| {
        run_vector(scheduler, server, interval, pass_budget, cancellation)
    })))
}

pub fn run_vector<B, S>(
    scheduler: VectorMaintenanceScheduler<B>,
    server: Arc<S>,
    interval: Duration,
    pass_budget: Duration,
    cancellation: CancellationToken,
) -> BoxFuture<'static, Result<(), VectorMaintenanceRuntimeFailure>>
where
    B: TableCatalogObjectBackend,
    S: CatalogServerContext + ?Sized,
{
    Box::pin(async move {
        let mut scheduler = scheduler;
        let mut next_discovery = Instant::now() + tick_delay(interval);
        let text_build_requests = scheduler.text_build_requests();
        let mut scan_text = text_build_requests.is_some();
        let mut scan_catalog = true;
        let mut paused_on_capacity = false;
        let mut degraded = false;
        loop {
            if scheduler.has_fatal_failure() {
                cancellation.cancel();
                break;
            }
            let retry_delay = scheduler.next_retry_delay();
            let retry_deadline = Instant::now() + retry_delay.unwrap_or(interval);
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => break,
                result = scheduler.join_next(), if scheduler.has_in_flight() => {
                    if let Some(report) = result {
                        observe_vector_pass(Ok(report), &mut degraded);
                    }
                    if scheduler.start_ready(&cancellation).await.is_err() {
                        observe_vector_pass(Err(()), &mut degraded);
                    }
                    if text_build_requests
                        .as_ref()
                        .is_some_and(|requests| requests.take_overflow())
                    {
                        scan_text = text_build_requests.is_some();
                        scan_catalog = true;
                    }
                    if paused_on_capacity {
                        paused_on_capacity = false;
                        scan_catalog = true;
                    }
                }
                _ = tokio::time::sleep_until(next_discovery) => {
                    scan_text = text_build_requests.is_some();
                    scan_catalog = true;
                    next_discovery = Instant::now() + tick_delay(interval);
                }
                // Startup, periodic ticks, and post-overflow recovery run bounded Catalog sweeps.
                // Each page yields to active workers and checkpoint discovery.
                _ = tokio::task::yield_now(), if scan_catalog && !scan_text => {
                    scan_catalog = false;
                    if server.has_installed_app_context() {
                        let deadline = Instant::now() + pass_budget;
                        let result = finish_owned_catalog_pass(scheduler.run_pass(&cancellation, deadline), &cancellation, deadline, EVENT_VECTOR_SCHEDULER).await;
                        if let Ok(report) = &result {
                            scan_catalog = report.more_catalog_pages;
                            paused_on_capacity |= report.paused_on_capacity;
                        }
                        observe_vector_pass(result.map_err(|_| ()), &mut degraded);
                    }
                }
                _ = tokio::time::sleep_until(retry_deadline), if retry_delay.is_some() => {
                    if scheduler.start_ready(&cancellation).await.is_err() {
                        observe_vector_pass(Err(()), &mut degraded);
                    }
                }
                _ = std::future::ready(()), if scan_text => {
                    scan_text = false;
                    if server.has_installed_app_context() {
                        let deadline = Instant::now() + pass_budget;
                        let result = finish_owned_catalog_pass(scheduler.run_discovery(&cancellation, deadline, true), &cancellation, deadline, EVENT_VECTOR_SCHEDULER).await;
                        scan_text = result.as_ref().is_ok_and(|report| report.more_text_pages);
                        observe_vector_pass(result.map_err(|_| ()), &mut degraded);
                    }
                }
                // A submission can wake queued work even when the queue is full.
                // Dispatch it without restarting discovery unless overflow just cleared with idle workers.
                _ = async {
                    if let Some(requests) = &text_build_requests {
                        requests.ready.notified().await;
                    }
                }, if text_build_requests.is_some() => {
                    if server.has_installed_app_context() && scheduler.start_ready(&cancellation).await.is_err() {
                        observe_vector_pass(Err(()), &mut degraded);
                    }
                    if !scheduler.has_in_flight()
                        && text_build_requests
                            .as_ref()
                            .is_some_and(|requests| requests.take_overflow())
                    {
                        scan_text = text_build_requests.is_some();
                        scan_catalog = true;
                    }
                }
            }
        }
        // JoinHandle owners are retained until every worker has drained its original operations.
        let report = scheduler.drain().await;
        if !scheduler.has_failure() || report.failed > 0 {
            observe_vector_pass(Ok(report), &mut degraded);
        }
        match scheduler.take_failure() {
            Some(error) => Err(error),
            None => Ok(()),
        }
    })
}

fn observe_vector_pass(result: Result<VectorMaintenancePassReport, ()>, degraded: &mut bool) {
    match result {
        Ok(report) if report.failed == 0 && report.first_error.is_none() => {
            if *degraded {
                info!(
                    event = EVENT_VECTOR_SCHEDULER,
                    component = LOG_COMPONENT,
                    subsystem = LOG_SUBSYSTEM,
                    state = "recovered",
                    "Vector maintenance resumed"
                );
                *degraded = false;
            }
            tracing::debug!(
                event = EVENT_VECTOR_SCHEDULER,
                component = LOG_COMPONENT,
                subsystem = LOG_SUBSYSTEM,
                result = "complete",
                discovered = report.discovered,
                queued = report.queued,
                started = report.started,
                completed = report.completed,
                skipped = report.skipped,
                retry_pending = report.retry_pending,
                manual_review = report.manual_review,
                "Vector maintenance pass completed"
            );
        }
        Ok(report) => {
            tracing::error!(
                event = EVENT_VECTOR_SCHEDULER,
                component = LOG_COMPONENT,
                subsystem = LOG_SUBSYSTEM,
                result = "failed",
                failed = report.failed,
                manual_review = report.manual_review,
                first_error = ?report.first_error,
                "Vector maintenance work failed"
            );
            *degraded = true;
        }
        Err(()) if !*degraded => {
            warn!(
                event = EVENT_VECTOR_SCHEDULER,
                component = LOG_COMPONENT,
                subsystem = LOG_SUBSYSTEM,
                state = "degraded",
                reason = "admission_or_discovery_failed",
                "Vector maintenance admission failed"
            );
            *degraded = true;
        }
        Err(()) => {}
    }
}

#[cfg(test)]
mod vector_runtime_tests {
    use super::*;
    use crate::test_support::TestCatalogObjectBackend;
    use crate::*;
    use std::collections::VecDeque;
    use std::sync::{
        Mutex,
        atomic::{AtomicUsize, Ordering},
    };
    use std::time::Duration;
    use tokio::time::Instant;

    struct ReadyServer;

    impl CatalogServerContext for ReadyServer {
        fn installed_object_store(&self) -> Option<Arc<crate::storage_api::startup::services::ECStore>> {
            None
        }
        fn has_installed_app_context(&self) -> bool {
            true
        }
    }

    struct Source {
        calls: AtomicUsize,
        text_calls: AtomicUsize,
        catalog_calls: AtomicUsize,
        optimization_calls: AtomicUsize,
        admission_failures: AtomicUsize,
        catalog_scanned: tokio::sync::Notify,
        text_checked: tokio::sync::Notify,
        pages: Mutex<VecDeque<VectorMaintenanceTargetPage>>,
        entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
        release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    }
    impl Source {
        fn new(pages: Vec<VectorMaintenanceTargetPage>) -> Arc<Self> {
            Arc::new(Self {
                calls: AtomicUsize::new(0),
                text_calls: AtomicUsize::new(0),
                catalog_calls: AtomicUsize::new(0),
                optimization_calls: AtomicUsize::new(0),
                admission_failures: AtomicUsize::new(0),
                catalog_scanned: tokio::sync::Notify::new(),
                text_checked: tokio::sync::Notify::new(),
                pages: Mutex::new(pages.into()),
                entered: Mutex::new(None),
                release: Mutex::new(None),
            })
        }
    }
    #[async_trait::async_trait]
    impl VectorMaintenanceSource for Source {
        fn text_build_checkpoint(&self, _: &VectorMaintenanceHeadV1) -> TableCatalogStoreResult<Option<(Uuid, u64)>> {
            self.text_checked.notify_one();
            Ok(None)
        }
        async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
            if self
                .admission_failures
                .try_update(Ordering::SeqCst, Ordering::SeqCst, |remaining| remaining.checked_sub(1))
                .is_ok()
            {
                return Err(TableCatalogStoreError::Unavailable("temporary admission failure".into()));
            }
            Ok(())
        }
        async fn authorize_preparation(
            &self,
            _: &VectorMaintenanceExecutionIdentityV1,
            _: &VectorMaintenanceResourceV1,
        ) -> TableCatalogStoreResult<()> {
            Ok(())
        }
        async fn next_targets(
            &self,
            cursor: Option<&VectorMaintenanceDiscoveryCursor>,
            _: std::num::NonZeroUsize,
            budget: &VectorMaintenanceDiscoveryBudget,
        ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            if budget.text_build_only() {
                self.text_calls.fetch_add(1, Ordering::SeqCst);
            } else {
                let catalog_call = self.catalog_calls.fetch_add(1, Ordering::SeqCst);
                if budget.include_optimizations() {
                    self.optimization_calls.fetch_add(1, Ordering::SeqCst);
                }
                if catalog_call > 0 && !self.pages.lock().unwrap().is_empty() {
                    let _ = cursor;
                }
                self.catalog_scanned.notify_one();
            }
            let entered = self.entered.lock().unwrap().take();
            let release = self.release.lock().unwrap().take();
            if let Some(entered) = entered {
                entered.send(()).unwrap();
            }
            if let Some(release) = release {
                release.await.unwrap();
            }
            Ok(self.pages.lock().unwrap().pop_front().unwrap_or(VectorMaintenanceTargetPage {
                targets: vec![],
                failures: vec![],
                next_cursor: None,
            }))
        }
    }
    struct Executor;
    #[async_trait::async_trait]
    impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for Executor {
        async fn recover_native(
            &self,
            _: Arc<ObjectTableCatalogStore<B>>,
            _: VectorMaintenanceWork,
            _: VectorMaintenanceControl,
        ) -> Result<(), VectorMaintenanceExecutionError> {
            panic!("empty discovery cannot recover native work");
        }

        async fn execute(
            &self,
            _: Arc<ObjectTableCatalogStore<B>>,
            _: VectorMaintenanceWork,
            _: VectorMaintenanceControl,
        ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
            panic!("empty discovery cannot execute work");
        }
        async fn prepare(
            &self,
            _: Arc<ObjectTableCatalogStore<B>>,
            _: VectorMaintenancePreparationAction,
            _: VectorMaintenanceControl,
        ) -> Result<(), VectorMaintenanceExecutionError> {
            panic!("empty discovery cannot prepare resources");
        }
    }
    fn identity() -> VectorMaintenanceExecutionIdentityV1 {
        VectorMaintenanceExecutionIdentityV1::try_new("maintenance-user".into(), [1; 16]).unwrap()
    }
    fn config() -> VectorMaintenanceRuntimeConfig {
        VectorMaintenanceRuntimeConfig {
            enabled: true,
            execution_account: "maintenance-user".into(),
            ..Default::default()
        }
    }
    fn page(more: bool) -> VectorMaintenanceTargetPage {
        VectorMaintenanceTargetPage {
            targets: vec![],
            failures: vec![],
            next_cursor: more.then(VectorMaintenanceDiscoveryCursor::default),
        }
    }

    #[tokio::test]
    async fn vector_default_spawn_starts_discovery_and_explicit_off_without_requests_skips_spawn() {
        let source = Source::new(vec![]);
        let disabled = spawn_vector_maintenance(
            VectorMaintenanceRuntimeConfig {
                enabled: false,
                ..Default::default()
            },
            ServerContextSlot::new(),
            TestCatalogObjectBackend::default(),
            VectorMaintenanceExecutionContext {
                identity: identity(),
                source: source.clone(),
                executor: Arc::new(Executor),
            },
            None,
            &CancellationToken::new(),
        )
        .unwrap();
        assert!(disabled.is_none());
        assert_eq!(source.calls.load(Ordering::SeqCst), 0);

        let shutdown = CancellationToken::new();
        let default_cfg = VectorMaintenanceRuntimeConfig {
            execution_account: "maintenance-user".into(),
            ..Default::default()
        };
        assert!(default_cfg.enabled);
        let runtime = spawn_vector_maintenance(
            default_cfg,
            Arc::new(ReadyServer),
            TestCatalogObjectBackend::default(),
            VectorMaintenanceExecutionContext {
                identity: identity(),
                source: source.clone(),
                executor: Arc::new(Executor),
            },
            None,
            &shutdown,
        )
        .unwrap()
        .expect("default enabled maintenance spawns worker");
        tokio::time::timeout(Duration::from_secs(5), source.catalog_scanned.notified())
            .await
            .expect("default enabled worker runs initial discovery pass");
        assert!(source.optimization_calls.load(Ordering::SeqCst) >= 1);
        shutdown.cancel();
        let mut runtime = runtime;
        tokio::time::timeout(Duration::from_secs(5), runtime.join_result())
            .await
            .expect("worker drains cleanly")
            .expect("join result")
            .expect("clean shutdown");
    }

    #[tokio::test(start_paused = true)]
    async fn vector_text_build_wakeups_leave_discovery_to_startup_and_recovery_ticks() {
        use futures::FutureExt;

        let source = Source::new(vec![page(false), page(false), page(false), page(false)]);
        let requests = Arc::new(VectorTextBuildRequests::default());
        let scheduler = VectorMaintenanceScheduler::new(
            VectorMaintenanceRuntimeConfig {
                enabled: false,
                text_build_requests: Some(requests.clone()),
                ..config()
            },
            TestCatalogObjectBackend::default(),
            source.clone(),
            Arc::new(Executor),
            identity(),
            None,
        )
        .unwrap();
        let token = CancellationToken::new();
        let mut runtime = run_vector(
            scheduler,
            Arc::new(ReadyServer),
            Duration::from_secs(300),
            Duration::from_secs(30),
            token.clone(),
        );
        tokio::select! {
            _ = source.catalog_scanned.notified() => {}
            result = runtime.as_mut() => panic!("scheduler stopped during startup: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("startup did not run necessary catalog scan"),
        }
        assert!(futures::poll!(runtime.as_mut()).is_pending());
        assert_eq!(source.text_calls.load(Ordering::SeqCst), 1);
        assert_eq!(source.catalog_calls.load(Ordering::SeqCst), 1);
        assert_eq!(source.optimization_calls.load(Ordering::SeqCst), 0);
        for _ in 0..3 {
            requests.ready.notify_one();
            assert!(futures::poll!(runtime.as_mut()).is_pending());
            assert!(requests.ready.notified().now_or_never().is_none());
            assert_eq!(source.calls.load(Ordering::SeqCst), 2);
        }
        tokio::time::advance(Duration::from_secs(331)).await;
        tokio::select! {
            _ = source.catalog_scanned.notified() => {}
            result = runtime.as_mut() => panic!("scheduler stopped during periodic sweep: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("periodic tick did not run necessary catalog scan"),
        }
        assert!(futures::poll!(runtime.as_mut()).is_pending());
        assert_eq!(source.text_calls.load(Ordering::SeqCst), 2);
        assert_eq!(source.catalog_calls.load(Ordering::SeqCst), 2);
        assert_eq!(source.optimization_calls.load(Ordering::SeqCst), 0);
        token.cancel();
        runtime.await.unwrap();
    }

    #[tokio::test(start_paused = true)]
    async fn vector_ready_retry_dispatches_after_a_transient_admission_failure() {
        let fixture = crate::tests::prepared_commit::prepared_v3_fixture().await;
        let entry = VectorCatalogEntry::from_entry(fixture.entry).expect("load active Vector index");
        let source = Source::new(vec![]);
        let requests = Arc::new(VectorTextBuildRequests::default());
        let config = VectorMaintenanceRuntimeConfig {
            enabled: false,
            text_build_requests: Some(requests.clone()),
            ..config()
        };
        let backoff = config.retry_initial_backoff;
        let scheduler =
            VectorMaintenanceScheduler::new(config, fixture.backend, source.clone(), Arc::new(Executor), identity(), None)
                .expect("create text scheduler");
        let token = CancellationToken::new();
        let mut runtime = run_vector(
            scheduler,
            Arc::new(ReadyServer),
            Duration::from_secs(300),
            Duration::from_secs(30),
            token.clone(),
        );
        // Both startup scans check admission before the notification and its first retry.
        tokio::select! {
            _ = source.catalog_scanned.notified() => {}
            result = runtime.as_mut() => panic!("scheduler stopped during startup: {result:?}"),
            _ = tokio::time::sleep(Duration::from_secs(30)) => panic!("startup did not scan for interrupted work"),
        }
        assert!(futures::poll!(runtime.as_mut()).is_pending());
        source.admission_failures.store(2, Ordering::SeqCst);
        let start = Instant::now();
        requests.submit(&entry, (Uuid::from_u128(1), 0));
        assert!(futures::poll!(runtime.as_mut()).is_pending());
        assert_eq!(source.admission_failures.load(Ordering::SeqCst), 1);
        tokio::select! {
            _ = source.text_checked.notified() => {}
            result = runtime.as_mut() => panic!("scheduler stopped before retry: {result:?}"),
            _ = tokio::time::sleep(backoff * 3) => panic!("worker did not check the queued build after admission recovered"),
        }
        assert_eq!(start.elapsed(), backoff * 2);
        assert_eq!(source.calls.load(Ordering::SeqCst), 2, "retry must not restart discovery");
        token.cancel();
        runtime.await.expect("drain text scheduler");
    }

    #[tokio::test(start_paused = true)]
    async fn vector_discovery_keeps_empty_page_continuation() {
        let source = Source::new(vec![page(true), page(false)]);
        let mut scheduler = VectorMaintenanceScheduler::new(
            config(),
            TestCatalogObjectBackend::default(),
            source.clone(),
            Arc::new(Executor),
            identity(),
            None,
        )
        .unwrap();
        let token = CancellationToken::new();
        for _ in 0..2 {
            let report = scheduler
                .run_pass(&token, Instant::now() + Duration::from_secs(30))
                .await
                .unwrap();
            assert_eq!(report.started, 0);
        }
        assert_eq!(source.calls.load(Ordering::SeqCst), 2);
    }
}
