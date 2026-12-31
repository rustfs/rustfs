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
    module_switch::resolve_audit_module_state, refresh_persisted_module_switches_from,
    refresh_persisted_module_switches_from_store, runtime_sources,
};
use crate::runtime_sources::AppContext;
use rustfs_audit::{AuditError, AuditResult, audit_system, init_audit_system, system::AuditSystemState};
use std::collections::HashSet;
use tracing::{info, warn};

fn server_config_from_context() -> Option<rustfs_config::server_config::Config> {
    runtime_sources::current_server_config()
}

fn server_config_for_context(context: Option<&AppContext>) -> Option<rustfs_config::server_config::Config> {
    match context {
        Some(context) => context.server_config().get(),
        None => server_config_from_context(),
    }
}

pub fn refresh_audit_module_enabled() -> bool {
    let enabled = resolve_audit_module_state().enabled;
    crate::module_switches::set_audit_module_enabled(enabled);
    enabled
}

pub use crate::module_switches::is_audit_module_enabled;

fn has_any_persisted_audit_targets(config: &rustfs_config::server_config::Config) -> bool {
    for &subsystem in rustfs_config::audit::AUDIT_SUB_SYSTEMS {
        let Some(targets) = config.0.get(subsystem) else {
            continue;
        };
        if targets.keys().any(|key| key != rustfs_config::DEFAULT_DELIMITER) {
            return true;
        }
    }
    false
}

pub(crate) fn has_any_collected_audit_targets(config: &rustfs_config::server_config::Config) -> bool {
    rustfs_targets::catalog::builtin::builtin_audit_target_admin_descriptors()
        .into_iter()
        .any(|descriptor| {
            let valid_fields = descriptor
                .valid_fields()
                .iter()
                .map(|field| (*field).to_string())
                .collect::<HashSet<_>>();
            let (configs, failures) = rustfs_targets::config::collect_target_config_results(
                config,
                rustfs_config::audit::AUDIT_ROUTE_PREFIX,
                descriptor.manifest().target_type,
                &valid_fields,
            );
            !configs.is_empty() || !failures.is_empty()
        })
}

fn has_any_audit_targets(config: &rustfs_config::server_config::Config) -> bool {
    has_any_persisted_audit_targets(config) || has_any_collected_audit_targets(config)
}

/// Start the audit system.
/// This function checks if the audit subsystem is configured in the global server configuration.
/// If configured, it initializes and starts the audit system.
/// If not configured, it skips the initialization.
/// It also handles cases where the audit system is already running or if the global configuration is not loaded.
pub async fn start_audit_system() -> AuditResult<()> {
    start_audit_system_for_context(None).await
}

pub(crate) async fn start_audit_system_for_context(context: Option<&AppContext>) -> AuditResult<()> {
    let refresh_result = match context {
        Some(context) => refresh_persisted_module_switches_from(context.object_store()).await,
        None => refresh_persisted_module_switches_from_store().await,
    };
    if let Err(err) = refresh_result {
        warn!("Failed to refresh persisted audit module switch from store: {}", err);
        if std::env::var(rustfs_config::ENV_AUDIT_ENABLE).is_err() {
            return Err(AuditError::StorageNotAvailable(format!(
                "failed to refresh persisted audit module switch from store: {err}"
            )));
        }
    }

    let enabled = refresh_audit_module_enabled();
    if !enabled {
        info!(
            target: "rustfs::main::start_audit_system",
            "Audit module is disabled, audit system initialization is skipped. Enable the audit module first."
        );
        crate::startup_audit::clear_audit_startup_recovery_pending();
        return Ok(());
    }

    info!(
        target: "rustfs::main::start_audit_system",
        "Initializing the audit system..."
    );

    // 1. Get the global configuration loaded by ecstore
    let server_config = match server_config_for_context(context) {
        Some(config) => config,
        None => {
            warn!(
                target: "rustfs::main::start_audit_system",
                "Audit system initialization failed: Global server configuration not loaded."
            );
            return Err(AuditError::ConfigNotLoaded);
        }
    };

    info!(
        target: "rustfs::main::start_audit_system",
        "The global server configuration is loaded"
    );
    // 2. Check if the audit subsystem exists in the configuration, and skip initialization if it doesn't
    if !has_any_audit_targets(&server_config) {
        info!(
            target: "rustfs::main::start_audit_system",
            "Audit subsystem targets are not configured, and audit system initialization is skipped."
        );
        crate::startup_audit::clear_audit_startup_recovery_pending();
        return Ok(());
    }

    info!(
        target: "rustfs::main::start_audit_system",
        "Audit subsystem configuration detected and started initializing the audit system."
    );

    let system = audit_system().unwrap_or_else(init_audit_system);
    match system.get_state().await {
        AuditSystemState::Running | AuditSystemState::Paused | AuditSystemState::Starting => {
            // Match notify behavior: prefer reloading the existing singleton
            // instead of constructing a second lifecycle path on re-enable.
            match system.reload_config(server_config).await {
                Ok(()) => {
                    crate::startup_audit::clear_audit_startup_recovery_pending();
                    info!(
                        target: "rustfs::main::start_audit_system",
                        "Audit system reloaded successfully with time: {}.",
                        jiff::ZonedDateTime::now()
                    );
                    Ok(())
                }
                Err(e) => {
                    warn!(
                        target: "rustfs::main::start_audit_system",
                        "Audit system reload failed: {:?}",
                        e
                    );
                    Err(e)
                }
            }
        }
        AuditSystemState::Stopped | AuditSystemState::Stopping => match system.start(server_config).await {
            Ok(()) => {
                crate::startup_audit::clear_audit_startup_recovery_pending();
                info!(
                    target: "rustfs::main::start_audit_system",
                    "Audit system started successfully with time: {}.",
                    jiff::ZonedDateTime::now()
                );
                Ok(())
            }
            Err(e) => {
                warn!(
                    target: "rustfs::main::start_audit_system",
                    "Audit system startup failed: {:?}",
                    e
                );
                Err(e)
            }
        },
    }
}

/// Stop the audit system.
/// This function checks if the audit system is initialized and running.
/// If it is running, it prepares to stop the system, stops it, and records the stop time.
/// If the system is already stopped or not initialized, it logs a warning and returns.
pub async fn stop_audit_system() -> AuditResult<()> {
    if let Some(system) = audit_system() {
        let state = system.get_state().await;
        if state == AuditSystemState::Stopped {
            warn!("Audit system already stopped");
            return Ok(());
        }
        // Prepare before stopping
        system.close().await?;
        // Record after stopping
        info!("Audit system stopped at {}", jiff::ZonedDateTime::now());
        Ok(())
    } else {
        warn!("Audit system not initialized, cannot stop");
        Ok(())
    }
}

pub(crate) async fn apply_audit_module_switch_for_context(context: Option<&AppContext>) -> AuditResult<()> {
    let result = if refresh_audit_module_enabled() {
        match start_audit_system_for_context(context).await {
            Ok(()) | Err(AuditError::AlreadyInitialized) => Ok(()),
            Err(err) => Err(err),
        }
    } else {
        stop_audit_system().await
    };
    if result.is_ok() {
        crate::startup_audit::clear_audit_startup_recovery_pending();
    }
    result
}

#[cfg(test)]
mod tests {
    use super::has_any_audit_targets;
    use rustfs_config::server_config::Config;

    #[test]
    fn audit_target_detection_includes_env_only_targets() {
        temp_env::with_vars(
            [
                ("RUSTFS_AUDIT_WEBHOOK_ENABLE_PRIMARY", Some("on")),
                ("RUSTFS_AUDIT_WEBHOOK_ENDPOINT_PRIMARY", Some("https://example.com/hook")),
            ],
            || {
                assert!(has_any_audit_targets(&Config::new()));
            },
        );
    }

    #[test]
    fn audit_target_detection_ignores_disabled_env_only_targets() {
        temp_env::with_vars(
            [
                ("RUSTFS_AUDIT_WEBHOOK_ENABLE_PRIMARY", Some("off")),
                ("RUSTFS_AUDIT_WEBHOOK_ENDPOINT_PRIMARY", Some("https://example.com/hook")),
            ],
            || {
                assert!(!has_any_audit_targets(&Config::new()));
            },
        );
    }

    #[tokio::test]
    async fn start_audit_system_returns_error_when_persisted_switch_refresh_fails_without_env_override() {
        // Without a store or RUSTFS_AUDIT_ENABLE env override, refresh fails and
        // start_audit_system must return StorageNotAvailable instead of silently disabling audit.
        let result = temp_env::async_with_vars([(rustfs_config::ENV_AUDIT_ENABLE, None::<&str>)], async {
            super::start_audit_system_for_context(None).await
        })
        .await;
        assert!(
            matches!(result, Err(rustfs_audit::AuditError::StorageNotAvailable(_))),
            "transient module-switch store refresh failure must propagate error rather than silently returning Ok(()), got {result:?}"
        );
    }
}
