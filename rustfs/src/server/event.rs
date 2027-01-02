//  Copyright 2024 RustFS Team
//
//  Licensed under the Apache License, Version 2.0 (the "License");
//  you may not use this file except in compliance with the License.
//  You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
//  Unless required by applicable law or agreed to in writing, software
//  distributed under the License is distributed on an "AS IS" BASIS,
//  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
//  See the License for the specific language governing permissions and
//  limitations under the License.

use super::{
    module_switch::{resolve_notify_module_state, validate_notify_module_env, with_refreshed_notify_module_state_from},
    refresh_persisted_module_switches_from, runtime_sources,
};
use crate::init::reconcile_persisted_bucket_notification_configurations;
use crate::storage_api::server::event::{
    EventArgs as EcstoreEventArgs, read_existing_server_config_no_lock, register_event_dispatch_hook, spawn_delivery,
    with_server_config_read_lock,
};
use rustfs_notify::{EventArgs as NotifyEventArgs, NotificationError, NotificationRuntimeState, NotificationSystem};
use rustfs_s3_types::EventName;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::OnceLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::spawn;
use tokio::sync::Mutex as AsyncMutex;
use tokio::task::JoinHandle;
use tokio::time::{Instant, MissedTickBehavior};
use tokio_util::sync::CancellationToken;
use tracing::{info, instrument, warn};

static NOTIFY_RUNTIME_RECONCILED: AtomicBool = AtomicBool::new(false);
static NOTIFY_BUCKET_RULES_RECONCILED: AtomicBool = AtomicBool::new(false);
static ECSTORE_EVENT_DISPATCH_HOOK: OnceLock<()> = OnceLock::new();

// Serialize local notification lifecycle publication with the periodic and
// peer-triggered reconciler. Lock order is this guard before the module-switch
// RMW/object locks and the server-config read lock; the module-switch handler's
// preliminary server-config read is released before it takes the RMW lock.
static NOTIFY_RUNTIME_RECONCILE_LOCK: AsyncMutex<()> = AsyncMutex::const_new(());

const EVENT_NOTIFIER_RECONCILE_INTERVAL: Duration = Duration::from_secs(5);
const LARGE_CLUSTER_EVENT_NOTIFIER_RECONCILE_INTERVAL: Duration = Duration::from_secs(120);
const LARGE_CLUSTER_EVENT_NOTIFIER_STARTUP_DELAY: Duration = Duration::from_secs(30);
const LARGE_CLUSTER_DRIVE_THRESHOLD: usize = 256;
const EVENT_NOTIFIER_RECONCILE_ATTEMPT_TIMEOUT: Duration = Duration::from_secs(120);
const EVENT_NOTIFY_RUNTIME_RECONCILE: &str = "notify_runtime_reconcile";

pub(crate) fn is_event_notifier_reconciled() -> bool {
    NOTIFY_RUNTIME_RECONCILED.load(Ordering::Acquire)
}

pub(crate) fn mark_event_notifier_reconciled() {
    NOTIFY_RUNTIME_RECONCILED.store(true, Ordering::Release);
}

pub(crate) fn mark_event_notifier_unreconciled() {
    NOTIFY_RUNTIME_RECONCILED.store(false, Ordering::Release);
    NOTIFY_BUCKET_RULES_RECONCILED.store(false, Ordering::Release);
}

pub(crate) async fn with_notify_runtime_reconcile_lock<Fut, T>(operation: Fut) -> T
where
    Fut: Future<Output = T>,
{
    let _guard = NOTIFY_RUNTIME_RECONCILE_LOCK.lock().await;
    operation.await
}

fn are_bucket_notification_rules_reconciled() -> bool {
    NOTIFY_BUCKET_RULES_RECONCILED.load(Ordering::Acquire)
}

fn mark_bucket_notification_rules_reconciled() {
    NOTIFY_BUCKET_RULES_RECONCILED.store(true, Ordering::Release);
}

fn should_reconcile_bucket_notification_rules(runtime_changed: bool, notify_enabled: bool) -> bool {
    // Dispatch follows store-owned metadata snapshots, including the periodic
    // metadata refresh that repairs lost peer signals. Startup validation need
    // not rescan all buckets on every five-second target-runtime tick.
    notify_enabled && (runtime_changed || !are_bucket_notification_rules_reconciled())
}

pub fn refresh_notify_module_enabled() -> bool {
    let enabled = resolve_notify_module_state().enabled;
    crate::module_switches::set_notify_module_enabled(enabled);
    enabled
}

pub use crate::module_switches::is_notify_module_enabled;

pub(crate) use crate::shared_types::convert_ecstore_object_info;

fn convert_ecstore_event_args(args: EcstoreEventArgs) -> Option<NotifyEventArgs> {
    let version_id = args.object.version_id.map(|v| v.to_string()).unwrap_or_default();
    let (host, port) = parse_host_and_port(args.host);
    let req_params = args.req_params.into_iter().collect();
    let resp_elements = args.resp_elements.into_iter().collect();
    let event_name = match EventName::try_from_event_str(args.event_name.as_str()) {
        Ok(event_name) => event_name,
        Err(err) => {
            warn!(
                event_name = args.event_name,
                bucket = args.bucket_name,
                error = %err,
                "dropping ecstore event with invalid event name"
            );
            return None;
        }
    };

    Some(NotifyEventArgs {
        bucket_incarnation_id: args.bucket_incarnation_id,
        bucket_removed_targets: None,
        event_name,
        bucket_name: args.bucket_name,
        object: convert_ecstore_object_info(args.object),
        req_params,
        resp_elements,
        version_id,
        host,
        port,
        user_agent: args.user_agent,
        multipart_upload_event_data: None,
    })
}

fn parse_host_and_port(host: String) -> (String, u16) {
    if let Ok(addr) = host.parse::<SocketAddr>() {
        return (addr.ip().to_string(), addr.port());
    }

    if host.chars().filter(|&c| c == ':').count() != 1 {
        return (host, 0);
    }

    match host.split_once(':') {
        Some((base, port)) if !base.is_empty() => match port.parse::<u16>() {
            Ok(port) => (base.to_string(), port),
            Err(_) => (host, 0),
        },
        _ => (host, 0),
    }
}

fn dispatch_ecstore_event(args: EcstoreEventArgs) {
    let Some(notify_args) = convert_ecstore_event_args(args) else {
        return;
    };
    let notify = runtime_sources::current_notify_interface();
    spawn_delivery(async move {
        notify.notify(notify_args).await;
    });
}

fn install_ecstore_event_dispatch_hook() {
    ECSTORE_EVENT_DISPATCH_HOOK.get_or_init(|| {
        let installed = register_event_dispatch_hook(dispatch_ecstore_event);

        if !installed {
            warn!("ECStore event dispatch hook was already registered");
        }
    });
}

fn ensure_live_events_initialized() -> std::sync::Arc<NotificationSystem> {
    let system = rustfs_notify::ensure_live_events();
    install_ecstore_event_dispatch_hook();
    system
}

/// A published lifecycle generation is usable even when some targets are
/// quarantined: healthy targets already carry events and per-target health is
/// reported by the admin target list. Only an unpublished generation means the
/// runtime is not available yet.
fn ensure_event_notifier_converged(system: &NotificationSystem) -> Result<(), NotificationError> {
    if system.runtime_lifecycle_is_converged() {
        Ok(())
    } else {
        Err(NotificationError::Initialization(
            "Latest notification lifecycle generation has not converged".to_string(),
        ))
    }
}

pub(crate) async fn reconcile_event_notifier_from_store(
    store: std::sync::Arc<rustfs_notify::NotifyStore>,
) -> Result<(), NotificationError> {
    with_notify_runtime_reconcile_lock(reconcile_event_notifier_from_store_unlocked(store)).await
}

async fn reconcile_event_notifier_from_store_unlocked(
    store: std::sync::Arc<rustfs_notify::NotifyStore>,
) -> Result<(), NotificationError> {
    let result = async {
        validate_notify_module_env().map_err(NotificationError::Initialization)?;
        let system = ensure_live_events_initialized();
        system.bind_bucket_metadata_source(&store);
        let transition_system = system.clone();
        let transition_store = store.clone();
        let transition = with_refreshed_notify_module_state_from(store.clone(), move |resolution| async move {
            crate::module_switches::set_notify_module_enabled(resolution.enabled);
            let read_store = transition_store.clone();
            let config_system = transition_system.clone();
            with_server_config_read_lock(transition_store, move || async move {
                let config = read_existing_server_config_no_lock(read_store)
                    .await
                    .map_err(|err| NotificationError::ReadConfig(err.to_string()))?;
                let mode_matches = match config_system.runtime_lifecycle_state() {
                    NotificationRuntimeState::LiveOnly => !resolution.enabled,
                    NotificationRuntimeState::TargetsEnabled { .. } => resolution.enabled,
                    NotificationRuntimeState::Terminated => false,
                };
                if config_system.config_snapshot().await == config
                    && mode_matches
                    && config_system.runtime_lifecycle_is_converged()
                {
                    Ok::<_, NotificationError>(None)
                } else {
                    Ok(Some(config_system.publish_targets_enabled(resolution.enabled, Some(config))))
                }
            })
            .await
            .map_err(|err| NotificationError::StorageNotAvailable(err.to_string()))?
        })
        .await
        .map_err(|err| NotificationError::Initialization(format!("failed to refresh notify module switch: {err}")))??;

        let runtime_changed = transition.is_some();
        if let Some(transition) = transition {
            transition.wait().await?;
        }

        ensure_event_notifier_converged(&system)?;
        if should_reconcile_bucket_notification_rules(runtime_changed, is_notify_module_enabled()) {
            let configured_bucket_count = reconcile_persisted_bucket_notification_configurations(store).await?;
            mark_bucket_notification_rules_reconciled();
            info!(
                event = EVENT_NOTIFY_RUNTIME_RECONCILE,
                component = "notify",
                subsystem = "bucket_rules",
                configured_bucket_count,
                "Persisted bucket notification rules reconciled"
            );
        }

        Ok(())
    }
    .await;

    if result.is_ok() {
        mark_event_notifier_reconciled();
    } else {
        mark_event_notifier_unreconciled();
    }
    result
}

pub(crate) fn start_persisted_event_notifier_reconciler(
    store: std::sync::Arc<rustfs_notify::NotifyStore>,
    cancellation: CancellationToken,
) -> JoinHandle<()> {
    let total_drives = store.active_topology_node_and_drive_counts().map_or(0, |(_, drives)| drives);
    let (initial_delay, reconcile_interval) = if total_drives >= LARGE_CLUSTER_DRIVE_THRESHOLD {
        // Stagger large-cluster reconcilers across the full 120s window so
        // hundreds of nodes do not lock `module_switches.json` and `config.json`
        // in 5s lockstep waves.
        let jitter_ms =
            (uuid::Uuid::new_v4().as_u128() as u64) % (LARGE_CLUSTER_EVENT_NOTIFIER_RECONCILE_INTERVAL.as_millis() as u64);
        (
            LARGE_CLUSTER_EVENT_NOTIFIER_STARTUP_DELAY + Duration::from_millis(jitter_ms),
            LARGE_CLUSTER_EVENT_NOTIFIER_RECONCILE_INTERVAL,
        )
    } else {
        (EVENT_NOTIFIER_RECONCILE_INTERVAL, EVENT_NOTIFIER_RECONCILE_INTERVAL)
    };
    let dynamic_store = store.dynamic_handle();
    drop(store);
    spawn(run_persisted_event_notifier_reconciler_with_delay(
        cancellation,
        initial_delay,
        reconcile_interval,
        move || {
            let store = dynamic_store.current();
            async move { reconcile_event_notifier_from_store(store).await }
        },
    ))
}

#[cfg(test)]
async fn run_persisted_event_notifier_reconciler<Reconcile, ReconcileFuture>(
    cancellation: CancellationToken,
    reconcile_interval: Duration,
    reconcile: Reconcile,
) where
    Reconcile: FnMut() -> ReconcileFuture,
    ReconcileFuture: Future<Output = Result<(), NotificationError>>,
{
    run_persisted_event_notifier_reconciler_with_delay(cancellation, reconcile_interval, reconcile_interval, reconcile).await
}

async fn run_persisted_event_notifier_reconciler_with_delay<Reconcile, ReconcileFuture>(
    cancellation: CancellationToken,
    initial_delay: Duration,
    reconcile_interval: Duration,
    mut reconcile: Reconcile,
) where
    Reconcile: FnMut() -> ReconcileFuture,
    ReconcileFuture: Future<Output = Result<(), NotificationError>>,
{
    let first_tick = Instant::now() + initial_delay;
    let mut ticker = tokio::time::interval_at(first_tick, reconcile_interval);
    ticker.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let mut failure_reported = false;

    loop {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            _ = ticker.tick() => {}
        }

        let result = tokio::select! {
            biased;
            _ = cancellation.cancelled() => break,
            result = tokio::time::timeout(EVENT_NOTIFIER_RECONCILE_ATTEMPT_TIMEOUT, reconcile()) => result,
        };

        match result {
            Ok(Ok(())) => {
                if failure_reported {
                    info!(
                        event = EVENT_NOTIFY_RUNTIME_RECONCILE,
                        component = "notify",
                        subsystem = "lifecycle",
                        state = "recovered",
                        "Persisted notification runtime reconciliation recovered"
                    );
                }
                failure_reported = false;
            }
            Ok(Err(_)) | Err(_) => {
                if !failure_reported {
                    warn!(
                        event = EVENT_NOTIFY_RUNTIME_RECONCILE,
                        component = "notify",
                        subsystem = "lifecycle",
                        state = "degraded",
                        reason = "reconcile_failed_or_timed_out",
                        "Persisted notification runtime reconciliation failed"
                    );
                }
                failure_reported = true;
            }
        }
    }
}

/// Irreversibly shuts down the event notifier target runtime for process exit.
pub async fn shutdown_event_notifier() -> Result<(), NotificationError> {
    info!("Shutting down event notifier system...");
    let Some(system) = rustfs_notify::notification_system() else {
        info!("Event notifier system is not initialized, nothing to shut down.");
        return Ok(());
    };

    system.shutdown_checked().await?;
    info!("Event notifier system shut down successfully.");
    Ok(())
}

#[instrument]
pub async fn init_event_notifier() -> Result<(), NotificationError> {
    with_notify_runtime_reconcile_lock(init_event_notifier_with_store(runtime_sources::current_object_store_handle)).await
}

async fn init_event_notifier_with_store<CurrentStore>(current_store: CurrentStore) -> Result<(), NotificationError>
where
    CurrentStore: FnOnce() -> Option<std::sync::Arc<rustfs_notify::NotifyStore>>,
{
    mark_event_notifier_unreconciled();
    validate_notify_module_env().map_err(NotificationError::Initialization)?;
    let system = ensure_live_events_initialized();

    let Some(store) = current_store() else {
        let enabled = refresh_notify_module_enabled();
        if enabled {
            return Err(NotificationError::Initialization(
                "failed to refresh notify module switch: storage layer not initialized".to_string(),
            ));
        }
        initialize_live_event_support(&system, None).await?;
        return Ok(());
    };

    system.bind_bucket_metadata_source(&store);

    refresh_persisted_module_switches_from(store.clone())
        .await
        .map_err(|err| NotificationError::Initialization(format!("failed to refresh notify module switch: {err}")))?;

    let enabled = refresh_notify_module_enabled();

    if !enabled {
        initialize_live_event_support(&system, Some(store)).await?;
        mark_event_notifier_reconciled();
        return Ok(());
    }

    info!(
        target: "rustfs::main::init_event_notifier",
        "Initializing event notifier..."
    );

    info!(
        target: "rustfs::main::init_event_notifier",
        "Event notifier configuration found, proceeding with initialization."
    );

    system.reload_persisted_config_from_store(store).await?;
    let runtime_state = system.runtime_lifecycle_state();
    if !matches!(runtime_state, NotificationRuntimeState::TargetsEnabled { .. }) {
        system.set_targets_enabled(true, None).await?;
    }
    info!(
        target: "rustfs::main::init_event_notifier",
        "Event notifier system initialized successfully."
    );
    ensure_event_notifier_converged(&system)?;
    mark_event_notifier_reconciled();
    Ok(())
}

async fn initialize_live_event_support(
    system: &NotificationSystem,
    store: Option<std::sync::Arc<rustfs_notify::NotifyStore>>,
) -> Result<(), NotificationError> {
    if store.is_some() {
        info!(
            target: "rustfs::main::init_event_notifier",
            "Notify module is disabled, initializing live event stream support only. Set {}=true to enable notification targets.",
            rustfs_config::ENV_NOTIFY_ENABLE
        );
    } else {
        info!(
            target: "rustfs::main::init_event_notifier",
            "Notify module is disabled, initializing live event stream support only. Persisted notification target reconciliation is deferred until storage is initialized. Set {}=true to enable notification targets.",
            rustfs_config::ENV_NOTIFY_ENABLE
        );
    }

    if system.runtime_lifecycle_state() != NotificationRuntimeState::LiveOnly {
        system.set_targets_enabled(false, None).await?;
    }
    if let Some(store) = store {
        system.reload_persisted_config_from_store(store).await?;
    }
    info!(
        target: "rustfs::main::init_event_notifier",
        "Live event stream support initialized successfully."
    );
    ensure_event_notifier_converged(system)
}

#[cfg(test)]
mod tests {
    use super::super::module_switch::{
        PersistedModuleSwitches, current_persisted_module_switches, persisted_module_switches_configured,
        set_persisted_module_switches,
    };
    use super::{
        convert_ecstore_object_info, init_event_notifier_with_store, install_ecstore_event_dispatch_hook,
        mark_bucket_notification_rules_reconciled, parse_host_and_port, run_persisted_event_notifier_reconciler,
        should_reconcile_bucket_notification_rules, with_notify_runtime_reconcile_lock,
    };
    use crate::runtime_sources::NotifyInterface;
    use crate::server::is_event_notifier_reconciled;
    use crate::storage_api::server::event::EventArgs as EcstoreEventArgs;
    use crate::storage_api::server::event::StorageObjectInfo;
    use crate::storage_api::server::event::contract::lifecycle::TransitionedObject;
    use crate::storage_api::server::event::send_event;
    use crate::storage_api::startup::shutdown::drain_background_deliveries;
    use jiff::Timestamp;
    use rustfs_notify::{EventArgs as NotifyEventArgs, NotificationError, NotificationRuntimeState};
    use rustfs_targets::{EventName as TargetEventName, arn::TargetID};
    use serial_test::serial;
    use std::{
        collections::HashMap,
        future::pending,
        sync::{
            Arc,
            atomic::{AtomicBool, AtomicUsize, Ordering},
        },
        time::Duration as StdDuration,
    };
    use time::{Duration, OffsetDateTime};
    use tokio::sync::Notify;
    use tokio_util::sync::CancellationToken;

    struct BlockingEventNotify {
        started: Arc<Notify>,
        release: Arc<Notify>,
        delivered: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl NotifyInterface for BlockingEventNotify {
        async fn notify(&self, _args: NotifyEventArgs) {
            self.started.notify_one();
            self.release.notified().await;
            self.delivered.store(true, Ordering::Release);
        }

        async fn validate_event_specific_rules(
            &self,
            _bucket_name: &str,
            _region: &str,
            _event_rules: &[(Vec<TargetEventName>, String, String, Vec<TargetID>)],
        ) -> Result<(), NotificationError> {
            Ok(())
        }
    }

    #[tokio::test]
    #[serial]
    async fn ecstore_event_dispatch_hook_tracks_delivery_until_notify_completes() {
        assert!(drain_background_deliveries(StdDuration::from_secs(5)).await);
        let ambient = crate::app::gating_test_env::shared_gating_ambient().await;
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let delivered = Arc::new(AtomicBool::new(false));
        let context = Arc::new(
            crate::app::gating_test_env::app_context_from_current_environment(&ambient).with_test_notify_interface(Arc::new(
                BlockingEventNotify {
                    started: Arc::clone(&started),
                    release: Arc::clone(&release),
                    delivered: Arc::clone(&delivered),
                },
            )),
        );
        crate::runtime_sources::with_test_global_app_context(context, async move {
            install_ecstore_event_dispatch_hook();
            let bucket = format!("hook-delivery-{}", uuid::Uuid::new_v4().simple());
            send_event(EcstoreEventArgs {
                event_name: "s3:ObjectCreated:Put".to_string(),
                bucket_name: bucket,
                ..Default::default()
            });
            started.notified().await;
            assert!(
                !drain_background_deliveries(StdDuration::from_millis(20)).await,
                "a pending ecstore event notification must stay tracked by the delivery drain"
            );
            release.notify_one();
            assert!(drain_background_deliveries(StdDuration::from_secs(1)).await);
            assert!(delivered.load(Ordering::Acquire));
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn disabled_notify_without_storage_initializes_live_events_without_reconcile() {
        temp_env::async_with_vars([(rustfs_config::ENV_NOTIFY_ENABLE, Some("false"))], async {
            let previous = current_persisted_module_switches();
            let previous_configured = persisted_module_switches_configured();
            set_persisted_module_switches(PersistedModuleSwitches::default(), false);

            init_event_notifier_with_store(|| None)
                .await
                .expect("disabled notify should not require storage during early bootstrap");

            let system = rustfs_notify::notification_system().expect("live event container should be initialized");
            assert_eq!(system.runtime_lifecycle_state(), NotificationRuntimeState::LiveOnly);
            assert!(
                !is_event_notifier_reconciled(),
                "early live-only bootstrap must not claim persisted notify config is reconciled"
            );

            set_persisted_module_switches(previous, previous_configured);
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn enabled_notify_without_storage_still_fails_visible() {
        temp_env::async_with_vars([(rustfs_config::ENV_NOTIFY_ENABLE, Some("true"))], async {
            let previous = current_persisted_module_switches();
            let previous_configured = persisted_module_switches_configured();
            set_persisted_module_switches(PersistedModuleSwitches::default(), false);

            let err = init_event_notifier_with_store(|| None)
                .await
                .expect_err("enabled notify should still fail when storage is unavailable");
            assert!(err.to_string().contains("storage layer not initialized"));

            set_persisted_module_switches(previous, previous_configured);
        })
        .await;
    }

    #[tokio::test]
    #[serial]
    async fn notify_runtime_reconcile_lock_serializes_overlapping_operations() {
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let second_attempted = Arc::new(Notify::new());
        let second_started = Arc::new(AtomicBool::new(false));

        let first_entered = entered.clone();
        let first_release = release.clone();
        let first = tokio::spawn(with_notify_runtime_reconcile_lock(async move {
            first_entered.notify_one();
            first_release.notified().await;
        }));
        entered.notified().await;

        let second_attempted_signal = second_attempted.clone();
        let second_started_flag = second_started.clone();
        let second = tokio::spawn(async move {
            second_attempted_signal.notify_one();
            with_notify_runtime_reconcile_lock(async move {
                second_started_flag.store(true, Ordering::Release);
            })
            .await;
        });
        second_attempted.notified().await;
        assert!(
            !second_started.load(Ordering::Acquire),
            "overlapping reconcile work must wait for the first operation"
        );

        release.notify_one();
        first.await.expect("first reconcile operation should finish");
        second.await.expect("second reconcile operation should finish");
        assert!(second_started.load(Ordering::Acquire));
    }

    #[test]
    fn parse_host_and_port_with_ipv4_and_port() {
        let (host, port) = parse_host_and_port("127.0.0.1:9000".to_string());
        assert_eq!(host, "127.0.0.1");
        assert_eq!(port, 9000);
    }

    #[test]
    fn parse_host_and_port_with_bracketed_ipv6_and_port() {
        let (host, port) = parse_host_and_port("[::1]:9000".to_string());
        assert_eq!(host, "::1");
        assert_eq!(port, 9000);
    }

    #[test]
    fn parse_host_and_port_with_ipv6_without_port() {
        let (host, port) = parse_host_and_port("::1".to_string());
        assert_eq!(host, "::1");
        assert_eq!(port, 0);
    }

    #[test]
    fn parse_host_and_port_with_hostname_and_port() {
        let (host, port) = parse_host_and_port("localhost:9001".to_string());
        assert_eq!(host, "localhost");
        assert_eq!(port, 9001);
    }

    #[test]
    fn convert_ecstore_object_info_preserves_notify_event_fields() {
        let mod_time = OffsetDateTime::UNIX_EPOCH + Duration::seconds(42);
        let restore_expires = OffsetDateTime::UNIX_EPOCH + Duration::seconds(1_700_000_000);
        let mut metadata = HashMap::new();
        metadata.insert("x-amz-meta-key".to_string(), "value".to_string());
        metadata.insert("x-amz-meta-name".to_string(), "=?UTF-8?B?w7xidW5nLnR4dA==?=".to_string());
        metadata.insert("content-disposition".to_string(), "attachment; filename=\"=?UTF-8?B?5Lit?=\"".to_string());

        let converted = convert_ecstore_object_info(StorageObjectInfo {
            bucket: "bucket".to_string(),
            name: "object".to_string(),
            size: 123,
            etag: Some("etag".to_string()),
            content_type: Some("text/plain".to_string()),
            user_defined: Arc::new(metadata),
            mod_time: Some(mod_time),
            restore_expires: Some(restore_expires),
            storage_class: Some("GLACIER".to_string()),
            transitioned_object: TransitionedObject {
                tier: "DEEP_ARCHIVE".to_string(),
                ..Default::default()
            },
            ..Default::default()
        });

        assert_eq!(converted.bucket, "bucket");
        assert_eq!(converted.name, "object");
        assert_eq!(converted.size, 123);
        assert_eq!(converted.etag.as_deref(), Some("etag"));
        assert_eq!(converted.content_type.as_deref(), Some("text/plain"));
        assert_eq!(converted.user_defined.get("x-amz-meta-key").map(String::as_str), Some("value"));
        assert_eq!(converted.user_defined.get("x-amz-meta-name").map(String::as_str), Some("übung.txt"));
        assert_eq!(
            converted.user_defined.get("content-disposition").map(String::as_str),
            Some("attachment; filename=\"=?UTF-8?B?5Lit?=\"")
        );
        assert_eq!(converted.mod_time, Timestamp::new(42, 0).ok());
        assert_eq!(converted.restore_expires, Timestamp::new(1_700_000_000, 0).ok());
        assert_eq!(converted.storage_class.as_deref(), Some("GLACIER"));
        assert_eq!(converted.transitioned_tier.as_deref(), Some("DEEP_ARCHIVE"));
    }

    #[test]
    fn bucket_rule_reconcile_runs_once_and_after_runtime_change() {
        super::mark_event_notifier_unreconciled();

        assert!(
            should_reconcile_bucket_notification_rules(false, true),
            "enabled notify must restore bucket rules until the first successful replay"
        );

        mark_bucket_notification_rules_reconciled();
        assert!(
            !should_reconcile_bucket_notification_rules(false, true),
            "steady-state reconcile must not rescan buckets every tick"
        );
        assert!(
            should_reconcile_bucket_notification_rules(true, true),
            "target runtime changes must replay persisted bucket rules"
        );
        assert!(
            !should_reconcile_bucket_notification_rules(true, false),
            "disabled notify must not load external target rules"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn persisted_reconciler_converges_after_one_injected_tick() {
        let persisted_generation = Arc::new(AtomicUsize::new(1));
        let runtime_generation = Arc::new(AtomicUsize::new(1));
        let runtime_converged = Arc::new(AtomicBool::new(true));
        let reconcile_calls = Arc::new(AtomicUsize::new(0));
        let reconciled = Arc::new(Notify::new());
        let cancellation = CancellationToken::new();

        let task = tokio::spawn(run_persisted_event_notifier_reconciler(
            cancellation.clone(),
            StdDuration::from_secs(5),
            {
                let persisted_generation = persisted_generation.clone();
                let runtime_generation = runtime_generation.clone();
                let runtime_converged = runtime_converged.clone();
                let reconcile_calls = reconcile_calls.clone();
                let reconciled = reconciled.clone();
                move || {
                    let persisted_generation = persisted_generation.clone();
                    let runtime_generation = runtime_generation.clone();
                    let runtime_converged = runtime_converged.clone();
                    let reconcile_calls = reconcile_calls.clone();
                    let reconciled = reconciled.clone();
                    async move {
                        runtime_generation.store(persisted_generation.load(Ordering::SeqCst), Ordering::SeqCst);
                        runtime_converged.store(true, Ordering::SeqCst);
                        reconcile_calls.fetch_add(1, Ordering::SeqCst);
                        reconciled.notify_one();
                        Ok(())
                    }
                }
            },
        ));
        tokio::task::yield_now().await;

        persisted_generation.store(2, Ordering::SeqCst);
        runtime_converged.store(false, Ordering::SeqCst);
        assert_eq!(
            reconcile_calls.load(Ordering::SeqCst),
            0,
            "the first tick must wait for the configured interval"
        );

        tokio::time::advance(StdDuration::from_secs(5)).await;
        reconciled.notified().await;

        assert_eq!(reconcile_calls.load(Ordering::SeqCst), 1);
        assert_eq!(runtime_generation.load(Ordering::SeqCst), 2);
        assert!(runtime_converged.load(Ordering::SeqCst));

        cancellation.cancel();
        task.await.expect("persisted reconciler should stop after cancellation");
    }

    #[tokio::test(start_paused = true)]
    async fn persisted_reconciler_cancellation_interrupts_an_inflight_attempt() {
        let entered = Arc::new(Notify::new());
        let cancellation = CancellationToken::new();
        let task = tokio::spawn(run_persisted_event_notifier_reconciler(
            cancellation.clone(),
            StdDuration::from_secs(5),
            {
                let entered = entered.clone();
                move || {
                    let entered = entered.clone();
                    async move {
                        entered.notify_one();
                        pending::<Result<(), NotificationError>>().await
                    }
                }
            },
        ));
        tokio::task::yield_now().await;
        tokio::time::advance(StdDuration::from_secs(5)).await;
        entered.notified().await;

        cancellation.cancel();
        tokio::time::timeout(StdDuration::from_secs(1), task)
            .await
            .expect("cancellation should stop an in-flight reconciliation attempt")
            .expect("persisted reconciler should not panic");
    }
}
