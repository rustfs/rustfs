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

use atomic_enum::atomic_enum;
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tracing::{info, warn};

// a configurable shutdown timeout
pub const SHUTDOWN_TIMEOUT: Duration = Duration::from_secs(1);

const SERVICE_STATUS_STARTING: &str = "Starting";
const SERVICE_STATUS_RUNNING: &str = "Running";
const SERVICE_STATUS_RELOADING: &str = "Reloading";
const SERVICE_STATUS_STOPPING: &str = "Stopping";
const SERVICE_STATUS_STOPPED: &str = "Stopped";

#[derive(Debug)]
pub enum ShutdownSignal {
    CtrlC,
    #[cfg(unix)]
    Sigterm,
    #[cfg(unix)]
    Sigint,
}

impl ShutdownSignal {
    // Register synchronously so a signal delivered before the first poll is retained.
    #[cfg(unix)]
    pub(crate) fn listen() -> impl Future<Output = Self> {
        use tokio::signal::unix::{SignalKind, signal};
        let sigterm = signal(SignalKind::terminate()).expect("failed to create SIGTERM signal handler");
        let sigint = signal(SignalKind::interrupt()).expect("failed to create SIGINT signal handler");
        wait_for_unix_shutdown(sigterm, sigint)
    }

    #[cfg(not(unix))]
    pub(crate) async fn listen() -> Self {
        wait_for_shutdown().await
    }

    pub fn log_label(&self) -> &'static str {
        match self {
            ShutdownSignal::CtrlC => "Ctrl-C",
            #[cfg(unix)]
            ShutdownSignal::Sigterm => "SIGTERM",
            #[cfg(unix)]
            ShutdownSignal::Sigint => "SIGINT",
        }
    }
}

#[atomic_enum]
#[derive(PartialEq)]
pub enum ServiceState {
    Starting,
    Ready,
    Stopping,
    Stopped,
}

#[cfg(unix)]
pub async fn wait_for_shutdown() -> ShutdownSignal {
    ShutdownSignal::listen().await
}

#[cfg(unix)]
async fn wait_for_unix_shutdown(
    mut sigterm: tokio::signal::unix::Signal,
    mut sigint: tokio::signal::unix::Signal,
) -> ShutdownSignal {
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("RustFS Received Ctrl-C signal");
            ShutdownSignal::CtrlC
        }
        _ = sigint.recv() => {
            info!("RustFS Received SIGINT signal");
            ShutdownSignal::Sigint
        }
        _ = sigterm.recv() => {
            info!("RustFS Received SIGTERM signal");
            ShutdownSignal::Sigterm
        }
    }
}

#[cfg(not(unix))]
pub async fn wait_for_shutdown() -> ShutdownSignal {
    tokio::select! {
        _ = tokio::signal::ctrl_c() => {
            info!("Received Ctrl-C signal");
            ShutdownSignal::CtrlC
        }
    }
}

#[derive(Clone)]
pub struct ServiceStateManager {
    state: Arc<AtomicServiceState>,
    published_state: Arc<Mutex<Option<ServiceState>>>,
}

impl ServiceStateManager {
    pub fn new() -> Self {
        Self {
            state: Arc::new(AtomicServiceState::new(ServiceState::Starting)),
            published_state: Arc::new(Mutex::new(None)),
        }
    }

    pub fn update(&self, new_state: ServiceState) {
        // Serialize transition check + state write + publish dedupe + notify as one
        // critical section to keep notification order monotonic under concurrency.
        let mut published_state = self.published_state.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        let current_state = self.current_state();
        if service_state_rank(new_state) < service_state_rank(current_state) {
            warn!(
                current = ?current_state,
                attempted = ?new_state,
                "Ignoring regressive service state transition"
            );
            return;
        }

        self.state.store(new_state, Ordering::SeqCst);

        if *published_state != Some(new_state) {
            *published_state = Some(new_state);
            self.notify_systemd(new_state);
        }
    }

    pub fn current_state(&self) -> ServiceState {
        self.state.load(Ordering::SeqCst)
    }

    /// Notify systemd that a live zero-downtime topology/configuration reload
    /// has started (`RELOADING=1` + `MONOTONIC_USEC`). Serialized under
    /// `published_state` so reload notifications never race with `Stopping`.
    pub fn notify_reloading(&self) {
        let published_state = match self.published_state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if *published_state != Some(ServiceState::Ready) || self.current_state() != ServiceState::Ready {
            return;
        }
        info!(status = SERVICE_STATUS_RELOADING, "RustFS Service is hot-reloading configuration");
        notify_systemd_reloading();
    }

    /// Notify systemd that a live reload completed or aborted and the service
    /// remains ready (`READY=1`). Serialized under `published_state` so reload
    /// completion never overwrites `Stopping`.
    pub fn notify_reloaded(&self) {
        let published_state = match self.published_state.lock() {
            Ok(guard) => guard,
            Err(poisoned) => poisoned.into_inner(),
        };
        if *published_state != Some(ServiceState::Ready) || self.current_state() != ServiceState::Ready {
            return;
        }
        info!(status = SERVICE_STATUS_RUNNING, "RustFS Service completed hot-reload and remains ready");
        notify_systemd_daemon(ServiceState::Ready);
    }

    fn notify_systemd(&self, state: ServiceState) {
        match state {
            ServiceState::Starting => {
                info!("RustFS Service is starting...");
                notify_systemd_daemon(state);
            }
            ServiceState::Ready => {
                info!("RustFS Service is running");
                notify_systemd_daemon(state);
            }
            ServiceState::Stopping => {
                info!("RustFS Service is stopping...");
                notify_systemd_daemon(state);
            }
            ServiceState::Stopped => {
                info!("RustFS Service has stopped");
                notify_systemd_daemon(state);
            }
        }
    }
}

fn service_state_rank(state: ServiceState) -> u8 {
    match state {
        ServiceState::Starting => 0,
        ServiceState::Ready => 1,
        ServiceState::Stopping => 2,
        ServiceState::Stopped => 3,
    }
}

fn systemd_status_text(state: ServiceState) -> &'static str {
    match state {
        ServiceState::Starting => SERVICE_STATUS_STARTING,
        ServiceState::Ready => SERVICE_STATUS_RUNNING,
        ServiceState::Stopping => SERVICE_STATUS_STOPPING,
        ServiceState::Stopped => SERVICE_STATUS_STOPPED,
    }
}

#[cfg(target_os = "linux")]
fn notify_systemd_daemon(state: ServiceState) {
    use libsystemd::daemon::{NotifyState, notify};
    use tracing::{debug, error};

    let status = systemd_status_text(state);
    let result = match state {
        ServiceState::Starting => notify(false, &[NotifyState::Status(status.to_string())]),
        ServiceState::Ready => notify(false, &[NotifyState::Ready, NotifyState::Status(status.to_string())]),
        ServiceState::Stopping => notify(false, &[NotifyState::Stopping, NotifyState::Status(status.to_string())]),
        ServiceState::Stopped => notify(false, &[NotifyState::Status(status.to_string())]),
    };

    if let Err(e) = result {
        error!(%status, ?state, "Failed to notify systemd: {}", e);
    } else {
        debug!(%status, ?state, "Successfully notified systemd");
    }
}

#[cfg(any(target_os = "linux", test))]
#[cfg(unix)]
fn monotonic_clock_usec() -> Option<u128> {
    let ts = rustix::time::clock_gettime(rustix::time::ClockId::Monotonic);
    let sec = u128::try_from(ts.tv_sec).ok()?;
    let nsec = u128::try_from(ts.tv_nsec).ok()?;
    Some(sec.saturating_mul(1_000_000).saturating_add(nsec / 1_000))
}

#[cfg(target_os = "linux")]
fn notify_systemd_reloading() {
    use libsystemd::daemon::{NotifyState, notify};
    use tracing::{debug, error};

    let mut states = Vec::with_capacity(3);
    states.push(NotifyState::Reloading);
    if let Some(usec) = monotonic_clock_usec() {
        states.push(NotifyState::Other(format!("MONOTONIC_USEC={usec}")));
    }
    states.push(NotifyState::Status(SERVICE_STATUS_RELOADING.to_string()));

    let result = notify(false, &states);
    if let Err(e) = result {
        error!(status = SERVICE_STATUS_RELOADING, "Failed to notify systemd reloading: {}", e);
    } else {
        debug!(status = SERVICE_STATUS_RELOADING, "Successfully notified systemd reloading");
    }
}

#[cfg(not(target_os = "linux"))]
fn notify_systemd_reloading() {
    info!(
        status = SERVICE_STATUS_RELOADING,
        "Systemd reload notifications are not available on this platform"
    );
}

#[cfg(not(target_os = "linux"))]
fn notify_systemd_daemon(state: ServiceState) {
    info!(
        status = systemd_status_text(state),
        ?state,
        "Systemd notifications are not available on this platform"
    );
}

impl Default for ServiceStateManager {
    fn default() -> Self {
        Self::new()
    }
}

// Example of use
#[cfg(test)]
mod tests {
    use super::*;

    #[cfg(unix)]
    #[tokio::test]
    async fn shutdown_listener_retains_sigterm_before_first_poll() {
        use rustix::process::{Signal, getpid, kill_process};
        use std::process::Command;

        const CHILD: &str = "RUSTFS_TEST_EARLY_TERM_CHILD";
        if std::env::var_os(CHILD).is_none() {
            // Isolate the real signal from the test runner and other tests.
            let output = Command::new(std::env::current_exe().expect("test executable"))
                .args([
                    "--exact",
                    "server::service_state::tests::shutdown_listener_retains_sigterm_before_first_poll",
                    "--nocapture",
                ])
                .env(CHILD, "1")
                .output()
                .expect("run signal test in a child process");
            assert!(
                output.status.success(),
                "child exited with {}: {}",
                output.status,
                String::from_utf8_lossy(&output.stderr)
            );
            assert!(String::from_utf8_lossy(&output.stdout).contains("received early SIGTERM"));
            return;
        }

        let listener = ShutdownSignal::listen();
        kill_process(getpid(), Signal::TERM).expect("signal this test child");
        let signal = tokio::time::timeout(Duration::from_secs(5), listener)
            .await
            .expect("SIGTERM must be retained through startup");
        assert!(matches!(signal, ShutdownSignal::Sigterm));
        println!("received early SIGTERM");
    }

    #[test]
    fn test_service_state_manager() {
        let manager = ServiceStateManager::new();

        // The initial state should be Starting
        assert_eq!(manager.current_state(), ServiceState::Starting);

        // Update the status to Ready
        manager.update(ServiceState::Ready);
        assert_eq!(manager.current_state(), ServiceState::Ready);

        // Update the status to Stopping
        manager.update(ServiceState::Stopping);
        assert_eq!(manager.current_state(), ServiceState::Stopping);

        // Update the status to Stopped
        manager.update(ServiceState::Stopped);
        assert_eq!(manager.current_state(), ServiceState::Stopped);
    }

    #[test]
    fn test_service_state_manager_ignores_regression() {
        let manager = ServiceStateManager::new();

        manager.update(ServiceState::Starting);
        manager.update(ServiceState::Ready);
        manager.update(ServiceState::Starting);
        assert_eq!(manager.current_state(), ServiceState::Ready);

        manager.update(ServiceState::Stopping);
        manager.update(ServiceState::Ready);
        assert_eq!(manager.current_state(), ServiceState::Stopping);
    }

    #[test]
    fn test_ready_maps_to_running_status() {
        assert_eq!(systemd_status_text(ServiceState::Ready), SERVICE_STATUS_RUNNING);
    }

    #[test]
    fn shutdown_signal_log_label_matches_variants() {
        assert_eq!(ShutdownSignal::CtrlC.log_label(), "Ctrl-C");
        #[cfg(unix)]
        {
            assert_eq!(ShutdownSignal::Sigterm.log_label(), "SIGTERM");
            assert_eq!(ShutdownSignal::Sigint.log_label(), "SIGINT");
            assert!(monotonic_clock_usec().is_some_and(|usec| usec > 0));
        }
    }

    #[test]
    fn reload_notifications_are_ignored_outside_ready_state() {
        let manager = ServiceStateManager::new();
        manager.notify_reloading();
        manager.notify_reloaded();
        assert_eq!(manager.current_state(), ServiceState::Starting);

        manager.update(ServiceState::Ready);
        manager.notify_reloading();
        manager.notify_reloaded();
        assert_eq!(manager.current_state(), ServiceState::Ready);

        manager.update(ServiceState::Stopping);
        manager.notify_reloading();
        manager.notify_reloaded();
        assert_eq!(manager.current_state(), ServiceState::Stopping);
    }
}
