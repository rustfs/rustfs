// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::{KmsAdminSnapshot, KmsServiceManager, KmsServiceStatus, RuntimeState, ServiceVersion};
use crate::backends::{StateGatedOperation, ensure_key_state_permits};
use crate::config::{KmsBackend, KmsConfig};
use crate::error::{KmsError, Result};
use crate::service::ObjectEncryptionService;
use crate::types::{
    CreateKeyRequest, CreateKeyResponse, DescribeKeyRequest, KeyMetadata, KeyMetadataEdit, KeyStateEdit, KeyUsage, ObservedKey,
    OperationContext,
};
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::sync::MutexGuard;
use uuid::Uuid;

/// Serializes a caller's revision check and key changes with the KMS lifecycle.
/// Do not acquire another lifecycle guard or reconfigure while holding it.
pub struct KmsAdminWriteGuard<'a> {
    owner: &'a KmsServiceManager,
    _lifecycle: MutexGuard<'a, ()>,
}

impl KmsServiceManager {
    /// Hold the same lock as configure, start, stop and reconfigure.
    pub async fn admin_write(&self) -> KmsAdminWriteGuard<'_> {
        KmsAdminWriteGuard {
            owner: self,
            _lifecycle: self.lifecycle_mutex.lock().await,
        }
    }
}

fn running(state: &RuntimeState) -> Result<&ServiceVersion> {
    state
        .current_service
        .as_ref()
        .filter(|_| state.status == KmsServiceStatus::Running)
        .ok_or_else(|| KmsError::configuration_error("KMS service is not running"))
}

impl KmsAdminWriteGuard<'_> {
    /// Compare the expected provider and revision against this locked publication.
    pub fn admin_snapshot(&self, include_configuration: bool) -> KmsAdminSnapshot {
        self.owner.admin_snapshot(include_configuration)
    }

    /// Start exactly the configured instance, never a forced restart.
    pub async fn start(&mut self) -> Result<()> {
        let state = self.owner.state.load_full();
        if state.config.is_none() || state.current_service.is_some() {
            return Err(KmsError::invalid_operation("KMS must be configured and stopped"));
        }
        self.owner.start_internal().await
    }

    /// Replace the running publication under the same lock as the revision check.
    pub async fn restart(&mut self) -> Result<()> {
        running(&self.owner.state.load())?;
        self.owner.start_internal().await
    }

    /// Remove the publication. Operations holding a service Arc finish on it.
    pub async fn stop(&mut self) -> Result<()> {
        running(&self.owner.state.load())?;
        self.owner.stop_internal().await
    }

    /// Persist and publish a validated configuration under the revision check's lock.
    /// The caller must drive the future to completion and never re-enter this manager
    /// from the persistence callback. A running replacement is checked before persistence.
    ///
    /// # Errors
    /// Returns a configuration, backend or persistence error without publishing the candidate.
    pub async fn configure_with_persistence<Persist, PersistFuture>(
        &mut self,
        config: KmsConfig,
        start: bool,
        persist: Persist,
    ) -> Result<()>
    where
        Persist: FnOnce() -> PersistFuture,
        PersistFuture: Future<Output = Result<()>>,
    {
        if start {
            self.owner.reconfigure_locked(config, persist).await
        } else {
            self.owner.configure_locked(config, persist).await
        }
    }

    /// Adopt an already persisted configuration without writing it back.
    /// The old publication remains available until the candidate is healthy.
    pub async fn reload(&mut self, config: KmsConfig) -> Result<()> {
        self.owner.reconfigure_locked(config, || async { Ok(()) }).await
    }

    /// Use the same caches as a full clear. Transit bucket keys share an
    /// invalidation generation, so a scoped request must not clear it.
    pub async fn clear_cache(&mut self, key_id: Option<&str>) -> Result<()> {
        let state = self.owner.state.load_full();
        let version = running(&state)?;
        let Some(id) = key_id else {
            return version.manager.clear_cache().await;
        };
        if version.service.supports_bucket_keys() {
            return Err(KmsError::unsupported_capability("Vault Transit", "clear single-key cache"));
        }
        version.manager.invalidate_cached_metadata(id).await;
        Ok(())
    }

    /// Create through the published backend, retaining the caller's audit context.
    pub async fn create_key_with_context(
        &mut self,
        request: CreateKeyRequest,
        context: &OperationContext,
    ) -> Result<CreateKeyResponse> {
        let state = self.owner.state.load_full();
        let version = running(&state)?;
        // Static and AWS reject named creation without a backend lookup.
        let named = matches!(
            state.config.as_ref().map(|config| &config.backend),
            Some(KmsBackend::Local | KmsBackend::VaultKv2 | KmsBackend::VaultTransit)
        );
        version.manager.create_key_audited(request, context, named).await
    }

    /// Pin the running Local client under the lifecycle lock, then compare
    /// against the disk record under its per-key lock. This cannot be emulated
    /// for a remote provider by reading and subsequently writing its metadata.
    pub async fn update_local_key_metadata(
        &mut self,
        key_id: &str,
        expected: &[u8; 32],
        edit: KeyMetadataEdit<'_>,
    ) -> Result<Option<KeyMetadata>> {
        let state = self.owner.state.load_full();
        let manager = &running(&state)?.manager;
        let client = manager
            .local_backup_client()
            .ok_or_else(|| KmsError::unsupported_capability("non-local", "conditional metadata updates"))?;
        if key_id == crate::probe::PROBE_KEY_ID {
            return Err(KmsError::invalid_operation("the KMS probe key is reserved for internal health checks"));
        }
        let result = client.update_key_metadata(key_id, Some(expected), edit).await?;
        manager.invalidate_cached_metadata(key_id).await;
        Ok(result)
    }

    /// Pin the Local manager through the conditional state change. The caller
    /// checks references while holding this guard before disabling the key.
    pub async fn update_local_key_state(
        &mut self,
        key_id: &str,
        expected: &[u8; 32],
        edit: KeyStateEdit,
        context: &OperationContext,
    ) -> Result<Option<KeyMetadata>> {
        if self.admin_snapshot(false).backend != Some(KmsBackend::Local) {
            return Err(KmsError::unsupported_capability("non-local", "conditional key state changes"));
        }
        Ok(self
            .update_key_state_if_current(key_id, expected, edit, context)
            .await?
            .map(|v| v.metadata))
    }

    /// Keep service configuration stable through the provider's atomic revision check.
    pub async fn update_key_state_if_current(
        &mut self,
        key_id: &str,
        expected: &[u8; 32],
        edit: KeyStateEdit,
        context: &OperationContext,
    ) -> Result<Option<crate::types::ObservedKey>> {
        let state = self.owner.state.load_full();
        running(&state)?
            .manager
            .update_key_state_if_current(key_id, expected, edit, context)
            .await
    }

    /// Keep reconfiguration and default-key changes out of the checked
    /// destruction, including the final check of bucket references.
    pub async fn destroy_local_key(
        &mut self,
        key_id: &str,
        expected: &[u8; 32],
        confirmation: &str,
        context: &OperationContext,
    ) -> Result<Option<()>> {
        let state = self.owner.state.load_full();
        running(&state)?
            .manager
            .destroy_local_key(key_id, expected, confirmation, context)
            .await
    }

    /// Rotate the observed key generation on the still-running provider.
    /// There is no fallback to an unconditional rotation.
    pub async fn rotate_if_current(
        &mut self,
        key_id: &str,
        expected: &[u8; 32],
        context: &OperationContext,
    ) -> Result<Option<ObservedKey>> {
        let state = self.owner.state.load_full();
        running(&state)?.manager.rotate_if_current(key_id, expected, context).await
    }

    /// Validate even a no-op against the backend. For a change, persist the
    /// candidate and its exact revision before publishing either to readers.
    /// The callback runs under the lifecycle lock and must not re-enter it.
    pub async fn set_default_key_with_persistence<Persist, PersistFuture>(
        &mut self,
        key_id: &str,
        persist: Persist,
    ) -> Result<Uuid>
    where
        Persist: FnOnce(KmsConfig, Uuid) -> PersistFuture,
        PersistFuture: Future<Output = Result<()>>,
    {
        let state = self.owner.state.load_full();
        let version = running(&state)?;
        let config = state
            .config
            .as_ref()
            .ok_or_else(|| KmsError::configuration_error("KMS is not configured"))?;
        if key_id.trim().is_empty() {
            return Err(KmsError::validation_error("default key ID must not be empty"));
        }
        if key_id == crate::probe::PROBE_KEY_ID {
            return Err(KmsError::invalid_key_state("the KMS probe key is reserved for internal health checks"));
        }
        // A cached description can predate a disable or a scheduled deletion.
        let metadata = version
            .manager
            .backend()
            .describe_key(DescribeKeyRequest {
                key_id: key_id.to_owned(),
            })
            .await?
            .key_metadata;
        if metadata.key_id != key_id && config.backend != KmsBackend::Aws {
            return Err(KmsError::invalid_key_state("KMS returned a different key"));
        }
        ensure_key_state_permits(key_id, &metadata.key_state, StateGatedOperation::GenerateDataKey)?;
        if metadata.deletion_date.is_some() || metadata.key_usage != KeyUsage::EncryptDecrypt {
            return Err(KmsError::invalid_key_state("default key cannot be used for encryption"));
        }
        if config.default_key_id.as_deref() == Some(key_id) {
            return Ok(state.config_revision);
        }

        let mut candidate = config.clone();
        candidate.default_key_id = Some(key_id.to_owned());
        candidate.validate()?;
        let revision = Uuid::new_v4();
        persist(candidate.clone(), revision).await?;

        // Keep the backend and its credential renewal task. Existing readers
        // retain their previous default until they release that publication.
        let mut next = version.clone();
        let manager = (*version.manager).clone().with_default_key_id(key_id.to_owned());
        next.manager = Arc::new(manager.clone());
        next.service = Arc::new(ObjectEncryptionService::new(manager));
        next.version = self.owner.version_counter.fetch_add(1, Ordering::Relaxed) + 1;
        self.owner.publish_running(candidate, revision, next);
        Ok(revision)
    }
}

#[cfg(test)]
mod tests;
