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

use crate::admin::runtime_sources::{AppContext, current_app_context, current_object_store_handle_for_context};
use crate::admin::service::config::{
    FULL_CONFIG_WORKER_SUBSYSTEMS, StorageClassMutationCheck, is_dynamic_config_subsystem,
    preflight_dynamic_config_reload_for_context, prepare_server_config_mutation_for_context,
    publish_latest_runtime_config_snapshot_for_context, reload_dynamic_config_runtime_state_for_context,
    reload_runtime_config_snapshot_for_context, signal_config_snapshot_reload_checked_for_context,
    signal_config_snapshot_reload_for_context, signal_dynamic_config_reload_checked_for_context,
};
use crate::admin::service::config_history::{cleanup_config_history_snapshot, save_server_config_history_snapshot};
use crate::admin::storage_api::config::{
    AdminServerConfigSaveResult, AdminServerConfigSnapshot, STORAGE_CLASS_SUB_SYS, read_admin_server_config_snapshot,
    save_admin_server_config_snapshot,
};
use crate::admin::storage_api::error::StorageError;
use crate::admin::storage_api::runtime::ECStore;
use crate::error::ApiError;
use futures::future::BoxFuture;
use rustfs_config::notify::{NOTIFY_SUB_SYSTEMS, NOTIFY_WEBHOOK_SUB_SYS};
use rustfs_config::server_config::Config as ServerConfig;
use rustfs_s3_types::{S3Error, S3ErrorCode};
use std::sync::Arc;
use tracing::warn;
use uuid::Uuid;

#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub(crate) struct ConfigTransactionError {
    #[source]
    error: S3Error,
}

impl ConfigTransactionError {
    pub(crate) fn new(error: S3Error) -> Self {
        Self { error }
    }

    pub(crate) fn invalid_request(message: impl Into<String>) -> Self {
        Self::new(S3Error::with_message(S3ErrorCode::InvalidRequest, message.into()))
    }

    pub(crate) fn internal(message: impl Into<String>) -> Self {
        Self::new(S3Error::with_message(S3ErrorCode::InternalError, message.into()))
    }

    pub(crate) fn into_s3_error(self) -> S3Error {
        self.error
    }
}

impl From<S3Error> for ConfigTransactionError {
    fn from(error: S3Error) -> Self {
        Self::new(error)
    }
}

impl From<ApiError> for ConfigTransactionError {
    fn from(error: ApiError) -> Self {
        Self::new(S3Error::from(error))
    }
}

impl From<StorageError> for ConfigTransactionError {
    fn from(error: StorageError) -> Self {
        Self::new(S3Error::from(ApiError::from(error)))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ConfigConvergence {
    /// Publish the persisted snapshot to the local runtime and require peer convergence.
    Converge,
    /// Persist only; runtime services pick up the change on restart and peers are not signaled.
    PersistOnly,
}

#[derive(Debug)]
pub(crate) enum ConfigMutationFailure<E> {
    Modifier(E),
    Transaction(ConfigTransactionError),
}

#[derive(Clone)]
pub(crate) struct ServerConfigTransactionClient {
    store: Arc<ECStore>,
    context: Option<Arc<AppContext>>,
}

impl ServerConfigTransactionClient {
    pub(crate) fn from_current() -> Result<Self, ConfigTransactionError> {
        let context = current_app_context();
        let store = current_object_store_handle_for_context(context.as_deref())
            .ok_or_else(|| ConfigTransactionError::internal("server storage not initialized"))?;
        Ok(Self { store, context })
    }

    pub(crate) fn new(store: Arc<ECStore>, context: Option<Arc<AppContext>>) -> Self {
        Self { store, context }
    }

    pub(crate) fn store(&self) -> Arc<ECStore> {
        self.store.clone()
    }

    pub(crate) fn begin_server_config_mutation(
        &self,
        sub_system: Option<&str>,
    ) -> BoxFuture<'static, Result<AdminServerConfigSnapshot, ConfigTransactionError>> {
        let store = self.store.clone();
        let context = self.context.clone();
        let sub_system = sub_system.map(str::to_owned);
        Box::pin(async move {
            preflight_config_intent_for_context(context.as_deref(), sub_system.as_deref()).await?;
            read_admin_server_config_snapshot(store)
                .await
                .map_err(ConfigTransactionError::from)
        })
    }

    pub(crate) fn load_snapshot(&self) -> BoxFuture<'static, Result<AdminServerConfigSnapshot, ConfigTransactionError>> {
        let store = self.store.clone();
        Box::pin(async move {
            read_admin_server_config_snapshot(store)
                .await
                .map_err(ConfigTransactionError::from)
        })
    }

    pub(crate) fn save_snapshot<'a>(
        &self,
        config: &'a ServerConfig,
        snapshot: &'a AdminServerConfigSnapshot,
    ) -> BoxFuture<'a, Result<AdminServerConfigSaveResult, ConfigTransactionError>> {
        let store = self.store.clone();
        Box::pin(async move {
            save_admin_server_config_snapshot(store, config, snapshot)
                .await
                .map_err(ConfigTransactionError::from)
        })
    }

    pub(crate) fn prepare_mutation<'a>(
        &'a self,
        config: &'a ServerConfig,
        sub_system: Option<&'a str>,
        check: StorageClassMutationCheck<'a>,
    ) -> BoxFuture<'a, Result<(), ConfigTransactionError>> {
        let context = self.context.clone();
        Box::pin(async move {
            prepare_server_config_mutation_for_context(context.as_deref(), config, sub_system, check)
                .await
                .map(|_| ())
                .map_err(ConfigTransactionError::from)
        })
    }

    pub(crate) fn persist_mutation(
        &self,
        config: ServerConfig,
        snapshot: AdminServerConfigSnapshot,
        convergence: ConfigConvergence,
    ) -> BoxFuture<'static, Result<PersistedConfigTransaction, ConfigTransactionError>> {
        let client = self.clone();
        Box::pin(async move {
            snapshot
                .ensure_lock_held()
                .map_err(ApiError::from)
                .map_err(ConfigTransactionError::from)?;
            let previous_config = snapshot.config.clone();
            let history_restore_id = save_server_config_history_snapshot(client.store.clone(), &previous_config).await?;
            if snapshot.is_lock_lost() {
                cleanup_config_history_snapshot(client.store.clone(), &history_restore_id).await;
                return reject_lost_config_transaction(client.context.as_deref(), snapshot, "before persistence", convergence)
                    .await;
            }

            let save_result = match client.save_snapshot(&config, &snapshot).await {
                Ok(result) => result,
                Err(err) => {
                    cleanup_config_history_snapshot(client.store.clone(), &history_restore_id).await;
                    return Err(err);
                }
            };
            let persisted = save_result.persisted();
            let committed_generation = save_result.generation();
            let history_restore_id = if persisted {
                Some(history_restore_id)
            } else {
                cleanup_config_history_snapshot(client.store.clone(), &history_restore_id).await;
                None
            };
            drop(snapshot);
            Ok(PersistedConfigTransaction {
                previous_config,
                history_restore_id,
                persisted,
                committed_generation,
            })
        })
    }

    pub(crate) fn commit_mutation(
        &self,
        config: ServerConfig,
        snapshot: AdminServerConfigSnapshot,
        sub_system: Option<String>,
        convergence: ConfigConvergence,
    ) -> BoxFuture<'static, Result<bool, ConfigTransactionError>> {
        let client = self.clone();
        Box::pin(async move {
            let transaction = client.persist_mutation(config, snapshot, convergence).await?;
            if convergence == ConfigConvergence::PersistOnly {
                return Ok(false);
            }
            let result = client.reconcile_committed_config(sub_system, transaction.persisted).await;
            match (result, transaction.history_restore_id.as_deref()) {
                (Err(err), Some(restore_id)) => Err(ConfigTransactionError::internal(format!(
                    "{}; recovery snapshot restoreId={}",
                    err, restore_id
                ))),
                (result, _) => result,
            }
        })
    }

    pub(crate) fn reconcile_committed_config(
        &self,
        sub_system: Option<String>,
        persisted: bool,
    ) -> BoxFuture<'static, Result<bool, ConfigTransactionError>> {
        reconcile_committed_config(self.context.as_deref(), sub_system, persisted)
    }

    pub(crate) fn update_server_config_with_history<E, F>(
        &self,
        sub_system: &'static str,
        convergence: ConfigConvergence,
        modifier: F,
    ) -> BoxFuture<'static, Result<bool, ConfigMutationFailure<E>>>
    where
        E: Send + 'static,
        F: FnOnce(&mut ServerConfig) -> Result<(), E> + Send + 'static,
    {
        let client = self.clone();
        Box::pin(async move {
            let snapshot = client
                .begin_server_config_mutation(Some(sub_system))
                .await
                .map_err(ConfigMutationFailure::Transaction)?;
            let mut config = snapshot.config.clone();
            modifier(&mut config).map_err(ConfigMutationFailure::Modifier)?;
            client
                .prepare_mutation(&config, Some(sub_system), StorageClassMutationCheck::new(&snapshot.config, false, false))
                .await
                .map_err(ConfigMutationFailure::Transaction)?;
            client
                .commit_mutation(config, snapshot, Some(sub_system.to_string()), convergence)
                .await
                .map_err(ConfigMutationFailure::Transaction)
        })
    }
}

pub(crate) struct PersistedConfigTransaction {
    pub(crate) previous_config: ServerConfig,
    pub(crate) history_restore_id: Option<String>,
    pub(crate) persisted: bool,
    pub(crate) committed_generation: Option<Uuid>,
}

fn reject_lost_config_transaction<T>(
    context: Option<&AppContext>,
    snapshot: AdminServerConfigSnapshot,
    phase: &'static str,
    convergence: ConfigConvergence,
) -> BoxFuture<'static, Result<T, ConfigTransactionError>> {
    let context = context.cloned();
    Box::pin(async move {
        drop(snapshot);
        if convergence == ConfigConvergence::Converge {
            reload_runtime_config_snapshot_for_context(context.as_ref())
                .await
                .map_err(ConfigTransactionError::from)?;
            signal_config_snapshot_reload_for_context(context.as_ref()).await;
            return Err(ConfigTransactionError::internal(format!(
                "server config transaction lock was lost {phase}; runtime state was reloaded from durable config"
            )));
        }
        Err(ConfigTransactionError::internal(format!(
            "server config transaction lock was lost {phase}"
        )))
    })
}

pub(crate) fn config_preflight_subsystems(sub_system: Option<&str>) -> Vec<&str> {
    if let Some(sub_system) = sub_system {
        return is_dynamic_config_subsystem(sub_system)
            .then_some(sub_system)
            .into_iter()
            .collect();
    }

    let mut sub_systems = vec![NOTIFY_WEBHOOK_SUB_SYS];
    for sub_system in FULL_CONFIG_WORKER_SUBSYSTEMS {
        if !NOTIFY_SUB_SYSTEMS.contains(&sub_system) {
            sub_systems.push(sub_system);
        }
    }
    sub_systems
}

pub(crate) fn preflight_config_intent_for_context<'a>(
    context: Option<&'a AppContext>,
    sub_system: Option<&'a str>,
) -> BoxFuture<'a, Result<(), ConfigTransactionError>> {
    Box::pin(async move {
        for sub_system in config_preflight_subsystems(sub_system) {
            preflight_dynamic_config_reload_for_context(context, sub_system)
                .await
                .map_err(ConfigTransactionError::from)?;
        }
        Ok(())
    })
}

pub(crate) fn finish_config_reconciliation(errors: Vec<String>, persisted: bool) -> Result<(), ConfigTransactionError> {
    if errors.is_empty() {
        Ok(())
    } else if persisted {
        Err(ConfigTransactionError::internal(format!(
            "server config persisted but runtime convergence failed: {}",
            errors.join("; ")
        )))
    } else {
        Err(ConfigTransactionError::internal(format!(
            "server config was unchanged but runtime convergence failed: {}",
            errors.join("; ")
        )))
    }
}

fn reconcile_targeted_config(
    context: Option<&AppContext>,
    sub_system: Option<String>,
    persisted: bool,
    errors: Vec<String>,
) -> BoxFuture<'static, Result<bool, ConfigTransactionError>> {
    let context = context.cloned();
    Box::pin(async move {
        let mut errors = errors;
        let config_applied = if let Some(sub_system) = sub_system.as_deref()
            && is_dynamic_config_subsystem(sub_system)
        {
            let config_applied = match reload_dynamic_config_runtime_state_for_context(context.as_ref(), sub_system).await {
                Ok(()) => true,
                Err(_) => {
                    warn!(config_subsystem = sub_system, reason = "apply_failed", "Local config reload failed");
                    errors.push(format!("local {sub_system}"));
                    false
                }
            };
            if let Err(err) = signal_dynamic_config_reload_checked_for_context(context.as_ref(), sub_system).await {
                warn!(config_subsystem = sub_system, error = %err, "Peer config reload failed");
                errors.push(format!("peer {sub_system}"));
            }
            config_applied
        } else {
            if let Err(err) = signal_config_snapshot_reload_checked_for_context(context.as_ref()).await {
                warn!(error = %err, "Peer config snapshot reload failed");
                errors.push("peer config snapshot".to_string());
            }
            false
        };

        finish_config_reconciliation(errors, persisted)?;
        Ok(config_applied)
    })
}

fn reconcile_full_config(
    context: Option<&AppContext>,
    persisted: bool,
    errors: Vec<String>,
) -> BoxFuture<'static, Result<(), ConfigTransactionError>> {
    let context = context.cloned();
    Box::pin(async move {
        let mut errors = errors;
        if let Err(err) = reload_dynamic_config_runtime_state_for_context(context.as_ref(), NOTIFY_WEBHOOK_SUB_SYS).await {
            warn!(error = %err, "Local notification config failed to converge from durable config");
            errors.push("local notify".to_string());
        }
        if let Err(err) = signal_dynamic_config_reload_checked_for_context(context.as_ref(), STORAGE_CLASS_SUB_SYS).await {
            warn!(error = %err, "Peer storage-class reload failed");
            errors.push(format!("peer {STORAGE_CLASS_SUB_SYS}"));
        }
        if let Err(err) = signal_dynamic_config_reload_checked_for_context(context.as_ref(), NOTIFY_WEBHOOK_SUB_SYS).await {
            warn!(error = %err, "Peer notification config reload failed");
            errors.push("peer notify".to_string());
        }
        if let Err(err) = signal_config_snapshot_reload_checked_for_context(context.as_ref()).await {
            warn!(error = %err, "Peer config snapshot reload failed");
            errors.push("peer config snapshot".to_string());
        }
        finish_config_reconciliation(errors, persisted)
    })
}

pub(crate) fn reconcile_committed_config(
    context: Option<&AppContext>,
    sub_system: Option<String>,
    persisted: bool,
) -> BoxFuture<'static, Result<bool, ConfigTransactionError>> {
    let context = context.cloned();
    Box::pin(async move {
        let mut errors = Vec::new();
        let publication_result = match sub_system.as_deref() {
            Some(sub_system) => publish_latest_runtime_config_snapshot_for_context(context.as_ref(), sub_system).await,
            None => reload_runtime_config_snapshot_for_context(context.as_ref()).await,
        };
        if let Err(err) = publication_result {
            warn!(error = %err, "Failed to publish the latest durable server config");
            errors.push("local config snapshot".to_string());
        }

        if sub_system.is_none() {
            reconcile_full_config(context.as_ref(), persisted, errors).await?;
            return Ok(false);
        }

        reconcile_targeted_config(context.as_ref(), sub_system, persisted, errors).await
    })
}
