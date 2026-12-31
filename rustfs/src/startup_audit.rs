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

use crate::server::{init_event_notifier, start_audit_system};
use rustfs_audit::AuditResult;
use std::future::Future;
use std::sync::LazyLock;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Duration;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tracing::{error, info, warn};

const LOG_COMPONENT_MAIN: &str = "main";
const LOG_SUBSYSTEM_STARTUP: &str = "startup";
const EVENT_AUDIT_SYSTEM_STATE: &str = "audit_system_state";
const EVENT_NOTIFY_SYSTEM_STATE: &str = "notify_system_state";
const AUDIT_STARTUP_RECOVERY_INITIAL_BACKOFF: Duration = Duration::from_secs(1);
const AUDIT_STARTUP_RECOVERY_MAX_BACKOFF: Duration = Duration::from_secs(60);

static AUDIT_STARTUP_RECOVERY_PENDING: AtomicBool = AtomicBool::new(false);
static AUDIT_STARTUP_RECOVERY_NOTIFY: LazyLock<Notify> = LazyLock::new(Notify::new);

pub(crate) fn clear_audit_startup_recovery_pending() {
    AUDIT_STARTUP_RECOVERY_PENDING.store(false, Ordering::Release);
}

fn mark_audit_startup_recovery_pending() {
    AUDIT_STARTUP_RECOVERY_PENDING.store(true, Ordering::Release);
    AUDIT_STARTUP_RECOVERY_NOTIFY.notify_one();
}

pub(crate) async fn init_audit_runtime() {
    match init_event_notifier_and_audit().await {
        Ok(()) => {
            clear_audit_startup_recovery_pending();
            info!(
                target: "rustfs::main::run",
                event = EVENT_AUDIT_SYSTEM_STATE,
                component = LOG_COMPONENT_MAIN,
                subsystem = LOG_SUBSYSTEM_STARTUP,
                state = "started",
                "Audit runtime started"
            );
        }
        Err(e) => {
            mark_audit_startup_recovery_pending();
            error!(
                target: "rustfs::main::run",
                event = EVENT_AUDIT_SYSTEM_STATE,
                component = LOG_COMPONENT_MAIN,
                subsystem = LOG_SUBSYSTEM_STARTUP,
                state = "start_failed",
                error = %e,
                "Audit runtime failed to start; scheduling background recovery"
            );
        }
    }
}

pub(crate) fn start_persisted_audit_reconciler(cancellation: CancellationToken) -> tokio::task::JoinHandle<()> {
    tokio::spawn(run_persisted_audit_reconciler_with(
        cancellation,
        &AUDIT_STARTUP_RECOVERY_PENDING,
        &AUDIT_STARTUP_RECOVERY_NOTIFY,
        AUDIT_STARTUP_RECOVERY_INITIAL_BACKOFF,
        AUDIT_STARTUP_RECOVERY_MAX_BACKOFF,
        start_audit_system,
    ))
}

async fn run_persisted_audit_reconciler_with<StartFn, StartFut>(
    cancellation: CancellationToken,
    pending: &AtomicBool,
    notify: &Notify,
    initial_backoff: Duration,
    max_backoff: Duration,
    mut start_audit: StartFn,
) where
    StartFn: FnMut() -> StartFut,
    StartFut: Future<Output = AuditResult<()>>,
{
    let initial_backoff = initial_backoff.max(Duration::from_millis(1));
    let max_backoff = max_backoff.max(initial_backoff);

    loop {
        if cancellation.is_cancelled() {
            break;
        }
        if !pending.load(Ordering::Acquire) {
            let notified = notify.notified();
            if pending.load(Ordering::Acquire) {
                continue;
            }
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => break,
                _ = notified => {}
            }
            continue;
        }

        let mut backoff = initial_backoff;
        let mut attempts: u32 = 0;
        let mut last_error: Option<String> = None;
        while pending.load(Ordering::Acquire) && !cancellation.is_cancelled() {
            tokio::select! {
                biased;
                _ = cancellation.cancelled() => return,
                _ = tokio::time::sleep(backoff) => {}
            }
            if !pending.load(Ordering::Acquire) || cancellation.is_cancelled() {
                break;
            }
            attempts = attempts.saturating_add(1);
            match start_audit().await {
                Ok(()) => {
                    pending.store(false, Ordering::Release);
                    info!(
                        target: "rustfs::main::run",
                        event = EVENT_AUDIT_SYSTEM_STATE,
                        component = LOG_COMPONENT_MAIN,
                        subsystem = LOG_SUBSYSTEM_STARTUP,
                        state = "recovered",
                        attempts,
                        "Audit runtime recovered after startup retry"
                    );
                    break;
                }
                Err(err) => {
                    let err_text = err.to_string();
                    if last_error.as_deref() != Some(err_text.as_str()) {
                        warn!(
                            target: "rustfs::main::run",
                            event = EVENT_AUDIT_SYSTEM_STATE,
                            component = LOG_COMPONENT_MAIN,
                            subsystem = LOG_SUBSYSTEM_STARTUP,
                            state = "recovery_retry_failed",
                            attempts,
                            error = %err,
                            "Audit runtime startup recovery retry failed"
                        );
                        last_error = Some(err_text);
                    }
                    backoff = backoff.saturating_mul(2).min(max_backoff);
                }
            }
        }
    }
}

pub(crate) async fn init_event_notifier_and_audit() -> AuditResult<()> {
    init_event_notifier_and_audit_with(init_event_notifier, start_audit_system).await
}

async fn init_event_notifier_and_audit_with<NotifyFn, NotifyFuture, NotifyError, AuditFn, AuditFuture>(
    notify: NotifyFn,
    start_audit: AuditFn,
) -> AuditResult<()>
where
    NotifyFn: FnOnce() -> NotifyFuture,
    NotifyFuture: Future<Output = Result<(), NotifyError>>,
    NotifyError: std::fmt::Display,
    AuditFn: FnOnce() -> AuditFuture,
    AuditFuture: Future<Output = AuditResult<()>>,
{
    if let Err(err) = notify().await {
        error!(
            target: "rustfs::main::run",
            event = EVENT_NOTIFY_SYSTEM_STATE,
            component = LOG_COMPONENT_MAIN,
            subsystem = LOG_SUBSYSTEM_STARTUP,
            state = "degraded",
            error = %err,
            "Notification runtime failed to start; continuing in degraded mode"
        );
    }
    start_audit().await
}

#[cfg(test)]
mod tests {
    use super::init_event_notifier_and_audit_with;
    use rustfs_audit::AuditError;
    use std::sync::{Arc, Mutex};

    #[tokio::test]
    async fn event_notifier_runs_before_successful_audit_start() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let notify_events = events.clone();
        let audit_events = events.clone();
        let result = init_event_notifier_and_audit_with(
            move || async move {
                notify_events.lock().unwrap_or_else(|err| err.into_inner()).push("notify");
                Ok::<(), &'static str>(())
            },
            move || async move {
                audit_events.lock().unwrap_or_else(|err| err.into_inner()).push("audit");
                Ok(())
            },
        )
        .await;

        assert!(result.is_ok());
        let events = events.lock().unwrap_or_else(|err| err.into_inner()).clone();
        assert_eq!(events, ["notify", "audit"]);
    }

    #[tokio::test]
    async fn event_notifier_runs_before_failed_audit_result() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let notify_events = events.clone();
        let audit_events = events.clone();

        let result = init_event_notifier_and_audit_with(
            move || async move {
                notify_events.lock().unwrap_or_else(|err| err.into_inner()).push("notify");
                Ok::<(), &'static str>(())
            },
            move || async move {
                audit_events.lock().unwrap_or_else(|err| err.into_inner()).push("audit");
                Err(AuditError::ConfigNotLoaded)
            },
        )
        .await;

        assert!(result.is_err());
        let events = events.lock().unwrap_or_else(|err| err.into_inner()).clone();
        assert_eq!(events, ["notify", "audit"]);
    }

    #[tokio::test]
    async fn notify_failure_still_starts_audit() {
        let events = Arc::new(Mutex::new(Vec::new()));
        let notify_events = events.clone();
        let audit_events = events.clone();

        let result = init_event_notifier_and_audit_with(
            move || async move {
                notify_events.lock().unwrap_or_else(|err| err.into_inner()).push("notify");
                Err::<(), &'static str>("notify failed")
            },
            move || async move {
                audit_events.lock().unwrap_or_else(|err| err.into_inner()).push("audit");
                Ok(())
            },
        )
        .await;

        assert!(result.is_ok());
        assert_eq!(*events.lock().unwrap_or_else(|err| err.into_inner()), ["notify", "audit"]);
    }

    #[tokio::test(start_paused = true)]
    async fn persisted_audit_reconciler_retries_transient_startup_failure_until_recovered() {
        use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
        use std::time::Duration;
        use tokio::sync::Notify;
        use tokio_util::sync::CancellationToken;

        let cancel = CancellationToken::new();
        let pending = Arc::new(AtomicBool::new(true));
        let notify = Arc::new(Notify::new());
        let attempts = Arc::new(AtomicUsize::new(0));

        let task_cancel = cancel.clone();
        let task_pending = Arc::clone(&pending);
        let task_notify = Arc::clone(&notify);
        let task_attempts = Arc::clone(&attempts);
        let handle = tokio::spawn(async move {
            super::run_persisted_audit_reconciler_with(
                task_cancel,
                &task_pending,
                &task_notify,
                Duration::from_millis(10),
                Duration::from_millis(40),
                move || {
                    let task_attempts = Arc::clone(&task_attempts);
                    async move {
                        let n = task_attempts.fetch_add(1, Ordering::SeqCst) + 1;
                        if n < 3 {
                            Err(AuditError::StorageNotAvailable("transient webhook/store failure".into()))
                        } else {
                            Ok(())
                        }
                    }
                },
            )
            .await;
        });

        tokio::time::advance(Duration::from_millis(200)).await;
        for _ in 0..10 {
            tokio::task::yield_now().await;
            if !pending.load(Ordering::Acquire) {
                break;
            }
            tokio::time::advance(Duration::from_millis(20)).await;
        }

        assert!(!pending.load(Ordering::Acquire), "audit recovery must clear pending once recovered");
        assert_eq!(attempts.load(Ordering::SeqCst), 3);

        cancel.cancel();
        handle.await.expect("reconciler stops cleanly on cancel");
    }
}
