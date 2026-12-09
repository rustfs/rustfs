// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

mod periodic_runtime {
    mod tests {
        use crate::table_catalog::{PeriodicMaintenanceRuntime, finish_owned_pass};
        use std::sync::Arc;
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::time::Duration;
        use tokio::time::Instant;
        use tokio_util::sync::CancellationToken;

        #[tokio::test(start_paused = true)]
        async fn periodic_shutdown_timeout_joins_owned_pass_and_stays_failed() {
            let cancellation = CancellationToken::new();
            let witness = cancellation.clone();
            let token = cancellation.clone();
            let completed = Arc::new(AtomicBool::new(false));
            let done = completed.clone();
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, resume) = tokio::sync::oneshot::channel();
            let task = tokio::spawn(async move {
                finish_owned_pass(
                    async move {
                        entered.send(()).expect("owned pass started");
                        resume.await.expect("owned pass released");
                        done.store(true, Ordering::SeqCst);
                    },
                    &token,
                    Instant::now() + Duration::from_secs(30),
                )
                .await;
            });
            let runtime = PeriodicMaintenanceRuntime::from_test_task(cancellation, Some(task));
            started.await.expect("real owned pass must be held");
            let mut stopping = Box::pin(crate::startup_shutdown::stop_catalog_background_task(Some(runtime)));
            tokio::select! {
                biased;
                result = stopping.as_mut() => panic!("held pass returned before shutdown was observed: {result:?}"),
                _ = witness.cancelled() => {}
            }
            tokio::time::advance(crate::server::SHUTDOWN_TIMEOUT + Duration::from_millis(1)).await;
            tokio::select! {
                biased;
                result = stopping.as_mut() => panic!("original timeout lost the held pass owner: {result:?}"),
                _ = std::future::ready(()) => {}
            }
            assert!(!completed.load(Ordering::SeqCst));
            release.send(()).expect("accepted work must not be aborted");
            let error = stopping.await.expect_err("late actual join must retain the original timeout");
            assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
            assert!(completed.load(Ordering::SeqCst), "shutdown cannot return before the owned pass completes");
            assert!(error.to_string().contains("owned task joined"));
        }

        #[tokio::test(start_paused = true)]
        async fn periodic_shutdown_preserves_join_error_before_and_after_deadline() {
            for late in [false, true] {
                let cancellation = CancellationToken::new();
                let witness = cancellation.clone();
                let (entered, started) = tokio::sync::oneshot::channel();
                let (release, resume) = tokio::sync::oneshot::channel();
                let task = tokio::spawn(async move {
                    entered.send(()).expect("task started");
                    resume.await.expect("actual task released");
                    panic!("expected maintenance task failure");
                });
                let task_id = task.id();
                let runtime = PeriodicMaintenanceRuntime::from_test_task(cancellation, Some(task));
                started.await.expect("actual task is held");
                let mut stopping = Box::pin(crate::startup_shutdown::stop_catalog_background_task(Some(runtime)));
                tokio::select! {
                    biased;
                    result = stopping.as_mut() => panic!("held task returned before stop: {result:?}"),
                    _ = witness.cancelled() => {}
                }
                if late {
                    tokio::time::advance(crate::server::SHUTDOWN_TIMEOUT + Duration::from_millis(1)).await;
                    tokio::select! {
                        biased;
                        result = stopping.as_mut() => panic!("timeout detached the actual task: {result:?}"),
                        _ = std::future::ready(()) => {}
                    }
                }
                release.send(()).expect("task must remain owned");
                let error = stopping.await.expect_err("actual task failure must survive shutdown");
                assert_eq!(
                    error.kind(),
                    if late {
                        std::io::ErrorKind::TimedOut
                    } else {
                        std::io::ErrorKind::Other
                    }
                );
                let failure = error.get_ref().expect("typed maintenance failure");
                let source = std::error::Error::source(failure).expect("background failure source");
                let source = source
                    .downcast_ref::<tokio::task::JoinError>()
                    .expect("original JoinError retained");
                assert!(source.is_panic());
                assert_eq!(source.id(), task_id, "failure must belong to the original task");
            }
        }

        #[tokio::test(start_paused = true)]
        async fn periodic_shutdown_late_ready_observation_keeps_deadline_failure_and_original_join() {
            for panics in [false, true] {
                let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
                let (release_tx, release_rx) = tokio::sync::oneshot::channel();
                let (completed_tx, completed_rx) = tokio::sync::oneshot::channel();
                let task = tokio::spawn(async move {
                    let _ = entered_tx.send(());
                    if release_rx.await.is_ok() {
                        let _ = completed_tx.send(());
                        assert!(!panics, "expected late maintenance task failure");
                    }
                });
                let task_id = task.id();
                let task_finished = task.abort_handle();
                let runtime = PeriodicMaintenanceRuntime::from_test_task(CancellationToken::new(), Some(task));
                entered_rx.await.expect("the original task must start before observation");
                let mut stopping = Box::pin(crate::startup_shutdown::stop_catalog_background_task(Some(runtime)));
                let first =
                    std::future::poll_fn(|cx| std::task::Poll::Ready(std::future::Future::poll(stopping.as_mut(), cx))).await;
                let initially_pending = first.is_pending();
                // Do not poll the owner again until the deadline and actual task exit.
                tokio::time::advance(crate::server::SHUTDOWN_TIMEOUT + Duration::from_millis(1)).await;
                let released = release_tx.send(()).is_ok();
                let completed = completed_rx.await.is_ok();
                while !task_finished.is_finished() {
                    tokio::task::yield_now().await;
                }
                let result = match first {
                    std::task::Poll::Ready(result) => result,
                    std::task::Poll::Pending => stopping.await,
                };
                let error = result.expect_err("late Ready must not restore timely maintenance success");
                // All real work is released, exited and observed before assertions.
                assert!(initially_pending && released && completed);
                assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
                if panics {
                    let failure = error.get_ref().expect("typed maintenance failure");
                    let source = std::error::Error::source(failure).expect("background failure source");
                    let source = source
                        .downcast_ref::<tokio::task::JoinError>()
                        .expect("original late JoinError retained");
                    assert!(source.is_panic());
                    assert_eq!(source.id(), task_id, "late error must identify the original task");
                } else {
                    assert!(error.to_string().contains("owned task joined"));
                }
            }
        }

        #[tokio::test]
        async fn periodic_shutdown_accepts_ready_and_disabled_but_rejects_missing_join() {
            crate::startup_shutdown::stop_catalog_background_task(None)
                .await
                .expect("disabled maintenance has no owner to drain");
            let task = tokio::spawn(async {});
            while !task.is_finished() {
                tokio::task::yield_now().await;
            }
            let runtime = PeriodicMaintenanceRuntime::from_test_task(CancellationToken::new(), Some(task));
            crate::startup_shutdown::stop_catalog_background_task(Some(runtime))
                .await
                .expect("actual promptly completed task must join");
            let runtime = PeriodicMaintenanceRuntime::from_test_task(CancellationToken::new(), None);
            let error = crate::startup_shutdown::stop_catalog_background_task(Some(runtime))
                .await
                .expect_err("configured runtime with no join observation must fail closed");
            assert_eq!(error.kind(), std::io::ErrorKind::Other);
            assert!(error.to_string().contains("actual join unconfirmed"));
        }
    }

    mod vector_runtime_tests {
        use crate::runtime_sources::ServerContextSlot;
        use crate::table_catalog::test_support::TestCatalogObjectBackend;
        use crate::table_catalog::*;
        use std::collections::VecDeque;
        use std::sync::{
            Arc, Mutex,
            atomic::{AtomicUsize, Ordering},
        };
        use std::time::Duration;
        use tokio::time::Instant;
        use tokio_util::sync::CancellationToken;

        const EVENT_VECTOR_SCHEDULER: &str = "vector_maintenance_runtime";

        struct Source {
            calls: AtomicUsize,
            pages: Mutex<VecDeque<VectorMaintenanceTargetPage>>,
            entered: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
            release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
        }
        impl Source {
            fn new(pages: Vec<VectorMaintenanceTargetPage>) -> Arc<Self> {
                Arc::new(Self {
                    calls: AtomicUsize::new(0),
                    pages: Mutex::new(pages.into()),
                    entered: Mutex::new(None),
                    release: Mutex::new(None),
                })
            }
        }
        #[async_trait::async_trait]
        impl VectorMaintenanceSource for Source {
            async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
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
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                let call = self.calls.fetch_add(1, Ordering::SeqCst);
                if call > 0 {
                    assert!(cursor.is_some());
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

        #[tokio::test(start_paused = true)]
        async fn vector_nested_runtime_preserves_worker_failure_and_original_shutdown_deadline() {
            use std::sync::atomic::AtomicBool;
            struct Owner(Arc<AtomicBool>);
            impl Drop for Owner {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            struct FailingExecutor {
                panics: bool,
                entered: Mutex<Option<tokio::sync::oneshot::Sender<tokio::task::Id>>>,
                release: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
                completed: Arc<AtomicBool>,
            }
            #[async_trait::async_trait]
            impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for FailingExecutor {
                async fn recover_native(
                    &self,
                    _: Arc<ObjectTableCatalogStore<B>>,
                    _: VectorMaintenanceWork,
                    _: VectorMaintenanceControl,
                ) -> Result<(), VectorMaintenanceExecutionError> {
                    panic!("preparation does not claim a job");
                }
                async fn execute(
                    &self,
                    _: Arc<ObjectTableCatalogStore<B>>,
                    _: VectorMaintenanceWork,
                    _: VectorMaintenanceControl,
                ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                    panic!("preparation uses its dedicated entry point");
                }
                async fn prepare(
                    &self,
                    _: Arc<ObjectTableCatalogStore<B>>,
                    _: VectorMaintenancePreparationAction,
                    control: VectorMaintenanceControl,
                ) -> Result<(), VectorMaintenanceExecutionError> {
                    let _owner = Owner(self.completed.clone());
                    let _io = control.acquire_io().await?;
                    self.entered.lock().unwrap().take().unwrap().send(tokio::task::id()).unwrap();
                    let release = self.release.lock().unwrap().take().unwrap();
                    release.await.unwrap();
                    assert!(!self.panics, "controlled execution panic");
                    Err(VectorMaintenanceExecutionError::Executor {
                        category: VectorMaintenanceFailureCode::StorageUnavailable,
                        source: Box::new(std::io::Error::from_raw_os_error(5)),
                    })
                }
            }
            for (panics, late) in [(false, false), (true, false), (false, true), (true, true)] {
                let fixture = crate::table_catalog::tests::prepared_commit::prepared_v3_fixture_for_maintenance().await;
                let namespace = Namespace::parse("indexes").unwrap();
                let name = CatalogName::parse(fixture.entry.table.clone()).unwrap();
                let resource = CatalogHead::from_vector_entry(&fixture.entry)
                    .unwrap()
                    .resource_identity()
                    .clone();
                let source = Source::new(vec![VectorMaintenanceTargetPage {
                    targets: vec![VectorMaintenanceTarget::PrepareGc {
                        resource: VectorMaintenanceResourceV1::try_new(&resource, &namespace, &name).unwrap(),
                        kind: VectorMaintenanceKind::HistoryGc,
                        expected_head: Box::new(VectorMaintenanceHeadV1::from_catalog_entry(&fixture.entry).unwrap()),
                    }],
                    failures: vec![],
                    next_cursor: None,
                }]);
                let (entered, started) = tokio::sync::oneshot::channel();
                let (release, resume) = tokio::sync::oneshot::channel();
                let completed = Arc::new(AtomicBool::new(false));
                let mut scheduler = VectorMaintenanceScheduler::new(
                    config(),
                    fixture.backend,
                    source,
                    Arc::new(FailingExecutor {
                        panics,
                        entered: Mutex::new(Some(entered)),
                        release: Mutex::new(Some(resume)),
                        completed: completed.clone(),
                    }),
                    identity(),
                    None,
                )
                .unwrap();
                let (inner_joined, observed_inner_join) = tokio::sync::oneshot::channel();
                let outer = CatalogBackgroundTask::start_fallible(&CancellationToken::new(), move |cancellation| async move {
                    let mut inner = CatalogBackgroundTask::start_fallible(&cancellation, move |cancellation| async move {
                        scheduler
                            .run_pass(&cancellation, Instant::now() + Duration::from_secs(30))
                            .await
                            .expect("initial discovery succeeds");
                        run_vector(
                            scheduler,
                            ServerContextSlot::new(),
                            Duration::from_secs(300),
                            Duration::from_secs(30),
                            cancellation,
                        )
                        .await
                    });
                    let result = inner.join_result().await.expect("original inner runtime must be joined");
                    inner_joined.send(result.is_err()).expect("inner result observer retained");
                    result
                });
                let original_worker = started.await.unwrap();
                let outer_completion = outer.test_task().unwrap().abort_handle();
                let error = if late {
                    let mut stopping = Box::pin(crate::startup_shutdown::stop_catalog_background_task(Some(outer)));
                    tokio::select! { biased; result = stopping.as_mut() => panic!("accepted worker was detached: {result:?}"), _ = tokio::task::yield_now() => {} }
                    tokio::time::advance(crate::server::SHUTDOWN_TIMEOUT + Duration::from_millis(1)).await;
                    tokio::select! { biased; result = stopping.as_mut() => panic!("timeout dropped the original owner: {result:?}"), _ = tokio::task::yield_now() => {} }
                    assert!(!completed.load(Ordering::SeqCst));
                    assert!(!outer_completion.is_finished());
                    release.send(()).unwrap();
                    let error = stopping.await.unwrap_err();
                    assert_eq!(error.kind(), std::io::ErrorKind::TimedOut);
                    error
                } else {
                    release.send(()).unwrap();
                    if !panics {
                        tokio::time::timeout(Duration::from_secs(5), async {
                            while !completed.load(Ordering::SeqCst) {
                                tokio::task::yield_now().await;
                            }
                        })
                        .await
                        .unwrap();
                        assert!(!outer_completion.is_finished(), "ordinary task failure keeps the runtime available");
                        outer.request_stop();
                    }
                    tokio::time::timeout(Duration::from_secs(5), async {
                        while !outer_completion.is_finished() {
                            tokio::task::yield_now().await;
                        }
                    })
                    .await
                    .unwrap();
                    let error = crate::startup_shutdown::stop_catalog_background_task(Some(outer))
                        .await
                        .unwrap_err();
                    assert_eq!(error.kind(), std::io::ErrorKind::Other);
                    error
                };
                assert!(completed.load(Ordering::SeqCst));
                assert!(outer_completion.is_finished());
                assert!(observed_inner_join.await.unwrap(), "actual inner owner must propagate its failed result");
                let mut source = error.get_ref().map(|source| source as &(dyn std::error::Error + 'static));
                let mut found_original = false;
                while let Some(current) = source {
                    if panics {
                        if let Some(join) = current.downcast_ref::<tokio::task::JoinError>() {
                            assert!(join.is_panic());
                            assert_eq!(join.id(), original_worker);
                            found_original = true;
                        }
                    } else if let Some(io) = current.downcast_ref::<std::io::Error>() {
                        assert_eq!(io.raw_os_error(), Some(5));
                        found_original = true;
                    }
                    source = current.source();
                }
                assert!(found_original, "original typed worker failure must survive both runtime owners");
            }
        }

        #[tokio::test(start_paused = true)]
        async fn vector_shutdown_drains_owned_discovery_and_preserves_timeout() {
            let source = Source::new(vec![page(false)]);
            let (entered, started) = tokio::sync::oneshot::channel();
            let (release, resume) = tokio::sync::oneshot::channel();
            *source.entered.lock().unwrap() = Some(entered);
            *source.release.lock().unwrap() = Some(resume);
            let mut scheduler = VectorMaintenanceScheduler::new(
                config(),
                TestCatalogObjectBackend::default(),
                source,
                Arc::new(Executor),
                identity(),
                None,
            )
            .unwrap();
            let token = CancellationToken::new();
            let runtime = CatalogBackgroundTask::start(&token, move |cancellation| async move {
                finish_owned_catalog_pass(
                    scheduler.run_pass(&cancellation, Instant::now() + Duration::from_secs(30)),
                    &cancellation,
                    Instant::now() + Duration::from_secs(30),
                    EVENT_VECTOR_SCHEDULER,
                )
                .await
                .unwrap();
                assert!(!scheduler.has_in_flight());
            });
            started.await.unwrap();
            let mut stop = Box::pin(crate::startup_shutdown::stop_catalog_background_task(Some(runtime)));
            tokio::select! { biased; result = stop.as_mut() => panic!("held discovery stopped: {result:?}"), _ = tokio::task::yield_now() => {} }
            tokio::time::advance(crate::server::SHUTDOWN_TIMEOUT + Duration::from_millis(1)).await;
            tokio::select! { biased; result = stop.as_mut() => panic!("held discovery lost owner: {result:?}"), _ = tokio::task::yield_now() => {} }
            release.send(()).unwrap();
            assert_eq!(stop.await.unwrap_err().kind(), std::io::ErrorKind::TimedOut);
        }
    }
}

mod periodic {
    mod tests {
        use std::num::NonZeroUsize;
        use std::sync::Arc;
        use std::time::Duration as StdDuration;
        use tokio::time::Instant;
        use tokio_util::sync::CancellationToken;
        use uuid::Uuid;

        use crate::storage_api::table::RUSTFS_META_BUCKET;
        use crate::storage_api::table::managed::ManagedTableId;
        use crate::table_catalog::{fault_observation, *};

        struct ControlledSource;
        #[async_trait::async_trait]
        impl VectorMaintenanceSource for ControlledSource {
            async fn check_admission(&self, _: &VectorMaintenanceExecutionIdentityV1) -> TableCatalogStoreResult<()> {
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
                _: Option<&VectorMaintenanceDiscoveryCursor>,
                _: NonZeroUsize,
                _: &VectorMaintenanceDiscoveryBudget,
            ) -> TableCatalogStoreResult<VectorMaintenanceTargetPage> {
                Ok(VectorMaintenanceTargetPage {
                    targets: vec![],
                    failures: vec![],
                    next_cursor: None,
                })
            }
        }

        fn enabled_config() -> VectorMaintenanceRuntimeConfig {
            VectorMaintenanceRuntimeConfig {
                enabled: true,
                execution_account: "maintenance-test".into(),
                ..Default::default()
            }
        }

        fn execution_identity() -> VectorMaintenanceExecutionIdentityV1 {
            VectorMaintenanceExecutionIdentityV1::try_new("maintenance-test".into(), [7; 16]).unwrap()
        }

        #[tokio::test]
        async fn vector_runtime_continues_other_resources_and_recovery_after_task_error() {
            struct Executor {
                calls: std::sync::atomic::AtomicUsize,
                entered: tokio::sync::mpsc::Sender<CatalogResourceIdentity>,
            }
            #[async_trait::async_trait]
            impl<B: TableCatalogObjectBackend> VectorMaintenanceExecutor<B> for Executor {
                async fn recover_native(
                    &self,
                    _: Arc<ObjectTableCatalogStore<B>>,
                    _: VectorMaintenanceWork,
                    _: VectorMaintenanceControl,
                ) -> Result<(), VectorMaintenanceExecutionError> {
                    panic!("control preparation has no claim")
                }
                async fn execute(
                    &self,
                    _: Arc<ObjectTableCatalogStore<B>>,
                    _: VectorMaintenanceWork,
                    _: VectorMaintenanceControl,
                ) -> Result<VectorMaintenanceExecutionOutcome, VectorMaintenanceExecutionError> {
                    panic!("control preparation has no execution claim")
                }
                async fn prepare(
                    &self,
                    store: Arc<ObjectTableCatalogStore<B>>,
                    action: VectorMaintenancePreparationAction,
                    control: VectorMaintenanceControl,
                ) -> Result<(), VectorMaintenanceExecutionError> {
                    let VectorMaintenancePreparationAction::PrepareGc {
                        resource, expected_head, ..
                    } = action
                    else {
                        panic!("expected GC preparation")
                    };
                    let current = store
                        .read_vector_maintenance_resource(
                            &resource.identity()?,
                            &Namespace::parse(resource.namespace()).unwrap(),
                            &CatalogName::parse(resource.name().clone()).unwrap(),
                        )
                        .await?;
                    assert_eq!(current.head(), Some(expected_head.as_ref()));
                    control.check_admission()?;
                    let call = self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    self.entered.send(resource.identity()?).await.unwrap();
                    if call == 0 {
                        return Err(VectorMaintenanceExecutionError::Executor {
                            category: VectorMaintenanceFailureCode::StorageUnavailable,
                            source: Box::new(std::io::Error::from_raw_os_error(5)),
                        });
                    }
                    Ok(())
                }
            }
            let mut fixture = crate::table_catalog::tests::prepared_commit::prepared_v3_fixture_for_maintenance().await;
            fixture.entry.version = 4;
            fixture.entry.vector_maintenance_binding = Some(VectorMaintenanceBindingV1::empty());
            let namespace = Namespace::parse("indexes").unwrap();
            let first = CatalogHead::from_vector_entry(&fixture.entry)
                .unwrap()
                .resource_identity()
                .clone();
            let second = CatalogResourceIdentity::try_new(
                fixture.bucket.clone(),
                ManagedTableId::try_new(Uuid::new_v4().to_string()).unwrap(),
                CatalogFormat::Lance,
            )
            .unwrap();
            let key = format!("{}_versions/{}/1.manifest", second.dataset_prefix(), Uuid::new_v4());
            fixture
                .backend
                .seed_object(fixture.bucket.storage_bucket_id().as_str(), &key, b"second-fixture-content".to_vec())
                .await;
            let object = fixture
                .backend
                .read_object(fixture.bucket.storage_bucket_id().as_str(), &key)
                .await
                .unwrap()
                .unwrap();
            let metadata = CatalogMetadataRef::from_read(CatalogObjectKey::try_new(key.clone()).unwrap(), &object).unwrap();
            let descriptor = CatalogFormatDescriptor::try_new(
                1,
                CatalogFormat::Lance,
                1,
                metadata.clone(),
                b"opaque-fixture-descriptor".to_vec(),
            )
            .unwrap();
            let mut second_entry = fixture.entry.clone();
            second_entry.table = "second.index".into();
            second_entry.table_id = second.table_id().as_str().into();
            second_entry.table_uuid = second_entry.table_id.clone();
            second_entry.metadata_location = key;
            second_entry.warehouse_location =
                format!("s3://{}/{}", second.storage_bucket_id(), second.dataset_prefix().trim_end_matches('/'));
            second_entry.vector_head_binding = Some(VectorHeadBindingV1::try_new(&second, &metadata, &descriptor).unwrap());
            for entry in [&fixture.entry, &second_entry] {
                let path = fixture.store.paths().table_entry_path(
                    fixture.bucket.storage_bucket_id().as_str(),
                    &namespace,
                    &CatalogName::parse(entry.table.clone()).unwrap(),
                );
                fixture
                    .backend
                    .seed_object(RUSTFS_META_BUCKET, &path, serde_json::to_vec(entry).unwrap())
                    .await;
            }
            let (entered, mut received) = tokio::sync::mpsc::channel(3);
            let executor = Arc::new(Executor {
                calls: std::sync::atomic::AtomicUsize::new(0),
                entered,
            });
            let mut scheduler = VectorMaintenanceScheduler::new(
                enabled_config(),
                fixture.backend,
                Arc::new(ControlledSource),
                executor,
                execution_identity(),
                None,
            )
            .unwrap();
            let observer = VectorMaintenanceCompletionObserver::new(|_| None);
            scheduler.install_completion_observer(observer.clone()).unwrap();
            for (entry, kind) in [
                (&fixture.entry, VectorMaintenanceKind::HistoryGc),
                (&second_entry, VectorMaintenanceKind::HistoryGc),
                (&fixture.entry, VectorMaintenanceKind::OrphanGc),
            ] {
                let resource = CatalogHead::from_vector_entry(entry).unwrap().resource_identity().clone();
                let target = scheduler
                    .prepare_target(
                        VectorMaintenanceTarget::PrepareGc {
                            resource: VectorMaintenanceResourceV1::try_new(
                                &resource,
                                &namespace,
                                &CatalogName::parse(entry.table.clone()).unwrap(),
                            )
                            .unwrap(),
                            kind,
                            expected_head: Box::new(VectorMaintenanceHeadV1::from_catalog_entry(entry).unwrap()),
                        },
                        &VectorMaintenanceDiscoveryBudget::new(
                            CancellationToken::new(),
                            Instant::now() + StdDuration::from_secs(30),
                            NonZeroUsize::new(64).unwrap(),
                        ),
                    )
                    .await
                    .unwrap()
                    .unwrap();
                scheduler.push_test_target(target).unwrap();
            }
            let runtime = CatalogBackgroundTask::start_fallible(&CancellationToken::new(), move |cancellation| async move {
                assert_eq!(scheduler.start_ready(&cancellation).await.unwrap(), 1);
                run_vector(
                    scheduler,
                    crate::storage_api::startup::services::ServerContextSlot::new(),
                    StdDuration::from_secs(300),
                    StdDuration::from_secs(30),
                    cancellation,
                )
                .await
            });
            for expected in [&first, &second, &first] {
                assert_eq!(
                    tokio::time::timeout(StdDuration::from_secs(5), received.recv())
                        .await
                        .unwrap()
                        .as_ref(),
                    Some(expected)
                );
            }
            assert!(
                !runtime.test_task().unwrap().is_finished(),
                "ordinary task error must retain the runtime and executor"
            );
            let error = crate::startup_shutdown::stop_catalog_background_task(Some(runtime))
                .await
                .unwrap_err();
            assert_eq!(error.kind(), std::io::ErrorKind::Other);
            let mut source = error.get_ref().map(|source| source as &(dyn std::error::Error + 'static));
            let mut retained = false;
            while let Some(current) = source {
                if let Some(failure) = current.downcast_ref::<VectorMaintenanceRuntimeFailure>() {
                    assert!(failure.fatal_failure.is_none());
                    let Some(VectorMaintenanceExecutionError::Executor { source, .. }) = &failure.task_failure else {
                        panic!("original I/O error must be retained")
                    };
                    assert_eq!(source.downcast_ref::<std::io::Error>().unwrap().raw_os_error(), Some(5));
                    retained = true;
                }
                source = current.source();
            }
            assert!(retained);
            let observation = observer.snapshot();
            assert!(!observation.overflow);
            assert_eq!(observation.next_sequence, 4);
            assert_eq!(
                observation.completions.iter().map(|item| item.sequence).collect::<Vec<_>>(),
                vec![1, 2, 3]
            );
            assert_eq!(observation.completions[0].resource.identity().unwrap(), first);
            assert!(
                observation
                    .completions
                    .iter()
                    .all(|item| item.job_id.is_none() && item.attempt.is_none())
            );
            let failure = observation.completions[0].error.as_ref().unwrap();
            assert!(matches!(failure.phase, fault_observation::VectorMaintenanceObservedPhase::Preparation));
            assert!(matches!(
                failure.variant,
                fault_observation::VectorMaintenanceObservedErrorVariant::Executor
            ));
            assert_eq!(failure.category, VectorMaintenanceFailureCode::StorageUnavailable);
            assert!(failure.sources.iter().any(|source| source.io_raw_os_error == Some(5)));
            assert!(observation.completions[1..].iter().all(|item| item.error.is_none()));
        }
    }
}

mod fault_observation {
    mod gc_tests {
        use rustfs_lock::{LockError, ObjectKey};
        use std::future::Future;
        use std::pin::Pin;
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use std::task::{Context, Poll, Wake, Waker};
        use std::time::{Duration, Instant};
        use uuid::Uuid;

        use crate::storage_api::table::contract::object::ObjectIO as _;
        use crate::storage_api::table::{
            StorageObjectOptions as ObjectOptions, StoragePutObjReader as PutObjReader, get_lock_acquire_timeout,
        };
        use crate::table_catalog::fault_observation::*;
        use crate::table_catalog::tests::prepared_commit::{native_vector_index_fixture, run_native_vector_delete_test};
        use crate::table_catalog::*;

        struct CountWake(AtomicUsize);
        impl Wake for CountWake {
            fn wake(self: Arc<Self>) {
                self.0.fetch_add(1, Ordering::Relaxed);
            }
        }

        fn observed_task(
            observer: &Arc<VectorMaintenanceCompletionObserver>,
            work: &VectorMaintenanceWork,
        ) -> VectorMaintenanceTaskObservation {
            observer.begin(
                work.snapshot().job().resource(),
                Some(work.lease().job_id()),
                Some(*work.snapshot().job().kind()),
                VectorMaintenanceObservedOperation::Job,
            )
        }

        async fn check_native_poll_passthrough(work: &VectorMaintenanceWork, binding: &VectorMaintenanceGcLockBinding) {
            let observer = VectorMaintenanceCompletionObserver::new_for_instance(|_| None, Uuid::new_v4());
            let wake = Arc::new(CountWake(AtomicUsize::new(0)));
            let waker = Waker::from(wake.clone());
            let owner = Arc::new(());
            let original_owner = owner.clone();
            scope(Some(observed_task(&observer, work)), async {
                claimed(work);
                let mut polls = 0;
                let inner = std::future::poll_fn(|cx| {
                    assert!(cx.waker().will_wake(&waker));
                    // This read also requires that the observer mutex is absent during the native poll.
                    let current = observer.gc_lock_snapshot();
                    assert_eq!(current.acquisitions[0].poll_count, polls);
                    if polls == 0 {
                        assert!(current.acquisitions[0].first_pending.is_none());
                    }
                    polls += 1;
                    if polls < 3 {
                        cx.waker().wake_by_ref();
                        Poll::Pending
                    } else {
                        Poll::Ready(Ok::<_, LockError>(original_owner.clone()))
                    }
                });
                let observed =
                    observe_native_gc_write_lock(&binding.lock_resource, "original-native-owner", Duration::from_secs(5), inner);
                let scoped = with_gc_acquisition(binding.clone(), observed);
                let mut scoped = std::pin::pin!(scoped);
                let mut cx = Context::from_waker(&waker);
                assert!(scoped.as_mut().poll(&mut cx).is_pending());
                let first = observer.gc_lock_snapshot();
                assert_eq!(first.acquisitions[0].poll_count, 1);
                assert!(first.acquisitions[0].first_pending.is_some());
                assert!(first.acquisitions[0].terminal.is_none());
                let pending_sequence = first.acquisitions[0].first_pending.unwrap().sequence;
                assert!(scoped.as_mut().poll(&mut cx).is_pending());
                assert_eq!(
                    observer.gc_lock_snapshot().acquisitions[0].first_pending.unwrap().sequence,
                    pending_sequence
                );
                let Poll::Ready(Ok(returned)) = scoped.as_mut().poll(&mut cx) else {
                    panic!("original future must complete")
                };
                assert!(Arc::ptr_eq(&returned, &owner));
                assert_eq!(wake.0.load(Ordering::Relaxed), 2);
            })
            .await;
            let snapshot = observer.gc_lock_snapshot();
            let record = &snapshot.acquisitions[0];
            assert!(!snapshot.overflow && !snapshot.context_error);
            assert_eq!(record.poll_count, 3);
            assert!(matches!(record.terminal, Some(VectorMaintenanceGcLockTerminal::ReadyOk)));
            assert!(record.first_poll.unwrap().sequence < record.first_pending.unwrap().sequence);
            assert!(record.first_pending.unwrap().sequence < record.terminal_moment.unwrap().sequence);
            assert!(!record.cancelled);
        }

        async fn check_original_errors_and_cancel(work: &VectorMaintenanceWork, binding: &VectorMaintenanceGcLockBinding) {
            let observer = VectorMaintenanceCompletionObserver::new_for_instance(|_| None, Uuid::new_v4());
            let source = Box::new(std::io::Error::from_raw_os_error(5));
            let source_address = std::ptr::from_ref(source.as_ref());
            let original = LockError::Network {
                message: "native failure".into(),
                source,
            };
            let result = scope(Some(observed_task(&observer, work)), async {
                claimed(work);
                with_gc_acquisition(
                    binding.clone(),
                    observe_native_gc_write_lock(
                        &binding.lock_resource,
                        "native-error-owner",
                        Duration::from_secs(5),
                        std::future::ready(Err::<(), _>(original)),
                    ),
                )
                .await
            })
            .await;
            let LockError::Network { source, .. } = result.unwrap_err() else { panic!("original error kind") };
            assert_eq!(std::ptr::from_ref(source.downcast_ref::<std::io::Error>().unwrap()), source_address);
            let snapshot = observer.gc_lock_snapshot();
            let record = &snapshot.acquisitions[0];
            assert!(record.first_pending.is_none());
            assert!(matches!(record.terminal, Some(VectorMaintenanceGcLockTerminal::ReadyErr)));
            let error = record.error.as_ref().unwrap();
            assert!(matches!(error.kind, VectorMaintenanceGcLockErrorKind::Network));
            assert_eq!(error.sources[0].io_raw_os_error, Some(5));

            let dropped = Arc::new(AtomicUsize::new(0));
            struct PendingOwner(Arc<AtomicUsize>);
            impl Drop for PendingOwner {
                fn drop(&mut self) {
                    self.0.fetch_add(1, Ordering::Relaxed);
                }
            }
            impl Future for PendingOwner {
                type Output = Result<(), LockError>;
                fn poll(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<Self::Output> {
                    Poll::Pending
                }
            }
            scope(Some(observed_task(&observer, work)), async {
                claimed(work);
                let waker = Waker::from(Arc::new(CountWake(AtomicUsize::new(0))));
                let mut cx = Context::from_waker(&waker);
                {
                    let original = PendingOwner(dropped.clone());
                    let observed =
                        observe_native_gc_write_lock(&binding.lock_resource, "cancelled-owner", Duration::from_secs(5), original);
                    let mut scoped = std::pin::pin!(with_gc_acquisition(binding.clone(), observed));
                    assert!(scoped.as_mut().poll(&mut cx).is_pending());
                }
                assert_eq!(dropped.load(Ordering::Relaxed), 1);
            })
            .await;
            let snapshot = observer.gc_lock_snapshot();
            assert_eq!(snapshot.acquisitions.len(), 2);
            assert!(snapshot.acquisitions[1].cancelled);
            assert!(matches!(
                snapshot.acquisitions[1].terminal,
                Some(VectorMaintenanceGcLockTerminal::Cancelled)
            ));
            assert_eq!(snapshot.acquisitions[1].poll_count, 1);
        }

        async fn check_invalid_context_and_capacity(work: &VectorMaintenanceWork, binding: &VectorMaintenanceGcLockBinding) {
            for mismatch in 0..5 {
                let observer = VectorMaintenanceCompletionObserver::new_for_instance(|_| None, Uuid::new_v4());
                let mut bad = binding.clone();
                match mismatch {
                    0 => bad.job_id = Uuid::new_v4(),
                    1 => bad.resource.table_id_mut().push_str("-other"),
                    2 => bad.kind = VectorMaintenanceKind::AnnBuild,
                    _ => (),
                }
                let task = observed_task(&observer, work);
                let result = scope(Some(task), async {
                    if mismatch != 3 {
                        claimed(work);
                    }
                    let native_key = if mismatch == 4 {
                        ObjectKey::new("other", "key")
                    } else {
                        binding.lock_resource.clone()
                    };
                    with_gc_acquisition(
                        bad,
                        observe_native_gc_write_lock(
                            &native_key,
                            "native-owner",
                            Duration::from_secs(5),
                            std::future::ready(Ok::<_, LockError>(19)),
                        ),
                    )
                    .await
                })
                .await
                .unwrap();
                assert_eq!(result, 19);
                let snapshot = observer.gc_lock_snapshot();
                assert!(snapshot.context_error);
                assert!(snapshot.acquisitions.is_empty());
            }

            let duplicate = VectorMaintenanceCompletionObserver::new_for_instance(|_| None, Uuid::new_v4());
            scope(Some(observed_task(&duplicate, work)), async {
                claimed(work);
                with_gc_acquisition(binding.clone(), async {
                    for value in [31, 32] {
                        assert_eq!(
                            observe_native_gc_write_lock(
                                &binding.lock_resource,
                                "same-scope",
                                Duration::from_secs(5),
                                std::future::ready(Ok::<_, LockError>(value))
                            )
                            .await
                            .unwrap(),
                            value
                        );
                    }
                })
                .await;
            })
            .await;
            assert!(duplicate.gc_lock_snapshot().context_error);
            assert_eq!(duplicate.gc_lock_snapshot().acquisitions.len(), 1);
            assert_eq!(
                observe_native_gc_write_lock(
                    &binding.lock_resource,
                    "outside-task",
                    Duration::from_secs(5),
                    std::future::ready(Ok::<_, LockError>(37))
                )
                .await
                .unwrap(),
                37
            );
            assert_eq!(duplicate.gc_lock_snapshot().acquisitions.len(), 1);

            let missing_instance = VectorMaintenanceCompletionObserver::new(|_| None);
            scope(Some(observed_task(&missing_instance, work)), async {
                claimed(work);
                assert!(
                    with_gc_acquisition(
                        binding.clone(),
                        observe_native_gc_write_lock(
                            &binding.lock_resource,
                            "owner",
                            Duration::from_secs(5),
                            std::future::ready(Ok::<_, LockError>(())),
                        )
                    )
                    .await
                    .is_ok()
                );
            })
            .await;
            assert!(missing_instance.gc_lock_snapshot().context_error);

            let observer = VectorMaintenanceCompletionObserver::new_for_instance(|_| None, Uuid::new_v4());
            for _ in 0..=MAX_GC_ACQUISITIONS {
                scope(Some(observed_task(&observer, work)), async {
                    claimed(work);
                    assert_eq!(
                        with_gc_acquisition(
                            binding.clone(),
                            observe_native_gc_write_lock(
                                &binding.lock_resource,
                                "owner",
                                Duration::from_secs(5),
                                std::future::ready(Ok::<_, LockError>(23)),
                            )
                        )
                        .await
                        .unwrap(),
                        23
                    );
                })
                .await;
            }
            let snapshot = observer.gc_lock_snapshot();
            assert!(snapshot.overflow);
            assert_eq!(snapshot.acquisitions.len(), MAX_GC_ACQUISITIONS);
            assert!(serde_json::to_vec(&snapshot).unwrap().len() < 4 * 1024 * 1024);

            let oversized = VectorMaintenanceCompletionObserver::new_for_instance(|_| None, Uuid::new_v4());
            let mut large = binding.clone();
            *large.targets[0].object_key_mut() = "x".repeat(MAX_GC_BINDING_BYTES);
            scope(Some(observed_task(&oversized, work)), async {
                claimed(work);
                assert!(
                    with_gc_acquisition(large, std::future::ready(Ok::<(), LockError>(())))
                        .await
                        .is_ok()
                );
            })
            .await;
            assert!(oversized.gc_lock_snapshot().overflow);
            assert!(oversized.gc_lock_snapshot().acquisitions.is_empty());
        }

        #[test]
        #[serial_test::serial]
        fn gc_lock_observer_preserves_native_wait_owner_and_bounded_context() {
            run_native_vector_delete_test("gc-lock-observer", || async {
                let (catalog, original, _fixture) = native_vector_index_fixture().await;
                let storage = crate::app::gating_test_env::shared_gating_ecstore().await;
                let entry = VectorCatalogEntry::from_entry(original).unwrap();
                let resource = entry.head().resource_identity().clone();
                let entry = catalog
                    .enroll_vector_maintenance(
                        &entry,
                        vector_maintenance_enroll_commit_id(&resource, &VectorMaintenanceHeadV1::from_entry(&entry).unwrap())
                            .unwrap(),
                    )
                    .await
                    .unwrap();
                let (preparation, _) = catalog
                    .begin_vector_operation(resource.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
                    .await
                    .unwrap();
                let key = format!("{}data/gc-observer-target.bin", resource.dataset_prefix());
                let mut reader = PutObjReader::from_vec(b"native-gc-observation".to_vec());
                storage
                    .put_object(
                        resource.storage_bucket_id(),
                        &key,
                        &mut reader,
                        &ObjectOptions {
                            mod_time: Some(time::OffsetDateTime::now_utc() - time::Duration::seconds(1800)),
                            ..Default::default()
                        },
                    )
                    .await
                    .unwrap();
                let metadata = catalog
                    .backend()
                    .object_metadata(resource.storage_bucket_id(), &key)
                    .await
                    .unwrap()
                    .unwrap();
                let target =
                    VectorRetirementTargetV1::from_object_metadata(&resource, CatalogObjectKey::try_new(key).unwrap(), &metadata)
                        .unwrap();
                let recorded_resource =
                    VectorMaintenanceResourceV1::try_new(&resource, entry.head().namespace(), entry.head().name()).unwrap();
                let evidence = VectorRetirementEvidenceV1::try_new(
                    recorded_resource.clone(),
                    VectorMaintenanceHeadV1::from_entry(&entry).unwrap(),
                    None,
                    vec![entry.head().metadata().into()],
                    vec![entry.head().metadata().into()],
                    Vec::new(),
                    VectorHistoryRetentionV1::All,
                )
                .unwrap();
                let prepared = catalog
                    .prepare_vector_retirement(&preparation, evidence, vec![target.clone()])
                    .await
                    .unwrap();
                let plan_ref = CatalogMetadataRefRecordV1::from(prepared.plan_ref());
                let spec = VectorMaintenanceJobSpec::from_semantic(
                    VectorMaintenanceSemanticSpec::try_new(
                        recorded_resource.clone(),
                        VectorMaintenanceKind::OrphanGc,
                        VectorMaintenanceOrigin::Periodic,
                        VectorMaintenanceInputV1::try_new(
                            Some(VectorMaintenanceHeadV1::from_entry(&entry).unwrap()),
                            None,
                            Some(plan_ref.clone()),
                        )
                        .unwrap(),
                        VectorMaintenanceExecutionIdentityV1::try_new("gc-observer-user".into(), [61; 16]).unwrap(),
                        None,
                        VectorMaintenancePolicyV1::default(),
                    )
                    .unwrap(),
                )
                .unwrap();
                drop(preparation);
                let queued = catalog.create_vector_maintenance_job(spec).await.unwrap();
                let (selector_guard, _) = catalog
                    .begin_vector_operation(resource.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
                    .await
                    .unwrap();
                let selector = catalog
                    .read_vector_maintenance_test_gc_lock_with_guard(&selector_guard, *queued.job().job_id())
                    .await
                    .unwrap();
                assert_eq!(selector.job_object, CatalogMetadataRefRecordV1::from(queued.observed_object()));
                assert_eq!(selector.plan_ref, plan_ref);
                assert_eq!(selector.targets, vec![target.clone()]);
                assert!(
                    catalog
                        .read_vector_maintenance_test_gc_lock_with_guard(&selector_guard, Uuid::new_v4())
                        .await
                        .is_err()
                );
                drop(selector_guard);
                let current = catalog
                    .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
                    .await
                    .unwrap();
                let worker = VectorMaintenanceWorker::try_new(
                    "gc-observer-worker".into(),
                    Uuid::new_v4(),
                    queued.job().execution_identity().clone(),
                )
                .unwrap();
                let VectorMaintenanceClaimOutcome::Acquired(work) = catalog
                    .claim_vector_maintenance_job(
                        &resource,
                        *queued.job().job_id(),
                        VectorMaintenanceClaimCondition::from_snapshot(&queued, current),
                        worker,
                        Uuid::new_v4(),
                    )
                    .await
                    .unwrap()
                else {
                    panic!("original GC claim")
                };
                let dispatch = catalog.begin_vector_maintenance_dispatch(work.lease()).await.unwrap();
                let (query, _) = catalog
                    .begin_vector_operation(resource.vector_bucket().unwrap(), entry.head().namespace(), entry.head().name())
                    .await
                    .unwrap();
                assert!(
                    catalog
                        .read_vector_maintenance_test_gc_lock_with_guard(&query, work.lease().job_id())
                        .await
                        .is_err()
                );
                let observer = VectorMaintenanceCompletionObserver::new_for_instance(|_| None, storage.id);
                let job = catalog.read_vector_maintenance_job_with_guard(&dispatch).await.unwrap();
                let task = observed_task(&observer, &work);
                let publication = scope(Some(task), async {
                    claimed(&work);
                    catalog
                        .publish_vector_retirement(
                            &dispatch,
                            prepared,
                            Uuid::new_v4(),
                            Uuid::new_v4(),
                            CatalogCommitId::try_new(Uuid::new_v4().to_string()).unwrap(),
                        )
                        .await
                });
                let watch = async {
                    let deadline = Instant::now() + Duration::from_secs(30);
                    let mut query = Some(query);
                    loop {
                        let snapshot = observer.gc_lock_snapshot();
                        assert!(!snapshot.overflow && !snapshot.context_error);
                        if let Some(record) = snapshot.acquisitions.first().filter(|record| record.first_pending.is_some()) {
                            assert!(record.terminal.is_none());
                            assert_eq!(record.binding.job_object, CatalogMetadataRefRecordV1::from(job.observed_object()));
                            assert_eq!(record.binding.job_revision, *job.job().revision());
                            assert_eq!(record.binding.lease, *work.lease());
                            assert_eq!(record.binding.resource, recorded_resource);
                            assert_eq!(record.binding.plan_ref, plan_ref);
                            assert_eq!(record.binding.targets, vec![target.clone()]);
                            assert_eq!(record.native_resource, record.binding.lock_resource);
                            assert_eq!(record.native_resource, selector.lock_resource);
                            assert_eq!(record.binding.evidence_ref, selector.evidence_ref);
                            assert!(!record.native_owner.is_empty());
                            assert_eq!(record.acquire_timeout, get_lock_acquire_timeout());
                            assert_eq!(query.as_ref().unwrap().resource_identity(), &resource);
                            query.as_ref().unwrap().check_held().unwrap();
                            drop(query.take());
                            return;
                        }
                        assert!(Instant::now() < deadline, "original native Pending must be observed");
                        tokio::task::yield_now().await;
                    }
                };
                let (result, ()) = tokio::join!(publication, watch);
                let authorization = result.unwrap();
                let snapshot = observer.gc_lock_snapshot();
                assert_eq!(snapshot.instance_id, Some(storage.id));
                assert!(!snapshot.overflow && !snapshot.context_error);
                assert_eq!(snapshot.acquisitions.len(), 1);
                let record = &snapshot.acquisitions[0];
                assert!(matches!(record.terminal, Some(VectorMaintenanceGcLockTerminal::ReadyOk)));
                assert!(record.first_pending.unwrap().sequence < record.terminal_moment.unwrap().sequence);
                assert!(!record.cancelled);
                let current = catalog
                    .read_vector_maintenance_resource(&resource, entry.head().namespace(), entry.head().name())
                    .await
                    .unwrap();
                assert_eq!(current.maintenance().unwrap().retirement_tip(), &Some((&authorization).into()));
                drop(dispatch);
                check_native_poll_passthrough(&work, &record.binding).await;
                check_original_errors_and_cancel(&work, &record.binding).await;
                check_invalid_context_and_capacity(&work, &record.binding).await;
            });
        }
    }
}
