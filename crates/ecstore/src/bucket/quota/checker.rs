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

use super::reservation::{LedgerView, read_durable_usage};
use super::{
    BucketQuota, QUOTA_RESERVATION_PROTOCOL_V2, QuotaCheckResult, QuotaError, QuotaMigrationSkipReason, QuotaOperation,
    QuotaProtocolMigration,
};
use crate::bucket::metadata_sys::{
    BucketMetadataSys, update, update_if_incarnation, update_quota_with_sys_if_incarnation_and_revision,
};
use crate::data_usage::{get_bucket_usage_for_statistics, get_bucket_usage_memory, reload_unknown_bucket_usage};
use crate::error::StorageError;
use futures::FutureExt as _;
use rustfs_config::QUOTA_CONFIG_FILE;
use rustfs_scanner_metrics::metrics::Metric;
use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock, PoisonError};
use std::time::{Duration, Instant};
use time::OffsetDateTime;
use tokio::sync::RwLock;
use tracing::{debug, info, warn};

const LOG_COMPONENT_ECSTORE: &str = "ecstore";
const LOG_SUBSYSTEM_QUOTA: &str = "quota";
const EVENT_QUOTA_USAGE_REPORT: &str = "quota_usage_report";
const EVENT_QUOTA_PROTOCOL_MIGRATION: &str = "quota_reservation_protocol_migration";
const METRIC_QUOTA_USAGE_REPORT_UNAVAILABLE_TOTAL: &str = "rustfs_quota_usage_report_unavailable_total";
const METRIC_QUOTA_PROTOCOL_MIGRATIONS_TOTAL: &str = "rustfs_quota_reservation_protocol_migrations_total";
/// A lazy migration attempt that did not settle the bucket is retried no
/// sooner than this; the admin command is not rate limited.
const LAZY_MIGRATION_RETRY_INTERVAL: Duration = Duration::from_secs(300);

pub struct QuotaChecker {
    metadata_sys: Arc<RwLock<BucketMetadataSys>>,
}

/// A read-only observation of a bucket's quota and its persisted version.
#[derive(Debug)]
pub struct BucketQuotaSnapshot {
    pub config: BucketQuota,
    pub bucket_incarnation: uuid::Uuid,
    pub quota_revision: OffsetDateTime,
    pub used_bytes: Option<u64>,
    /// Outstanding growth, available only for statistics with a verified ledger.
    pub reserved_bytes: Option<u64>,
}

impl BucketQuotaSnapshot {
    /// Read a quota without scheduling a reservation protocol migration. Usage is
    /// optional and must belong to the same bucket generation as the configuration.
    ///
    /// # Errors
    /// Returns the storage error for a missing bucket, unreadable identity or
    /// configuration, or loss of the metadata transaction lock.
    pub async fn read(store: Arc<crate::store::ECStore>, bucket: &str, include_usage: bool) -> Result<Self, StorageError> {
        Self::read_projection(store, bucket, include_usage.then_some(LedgerView::Settled)).await
    }

    /// Replace the quota from this snapshot, preserving its bucket binding.
    ///
    /// # Errors
    /// Returns a precondition or missing bucket error when the snapshot is stale
    /// and a storage error when the new quota cannot be durably committed.
    pub async fn replace_if_current(
        &self,
        store: &Arc<crate::store::ECStore>,
        bucket: &str,
        quota: &BucketQuota,
    ) -> Result<OffsetDateTime, StorageError> {
        crate::bucket::metadata_sys::replace_quota_if_current(store, bucket, self, quota, None).await
    }

    /// Save the quota and its opaque write marker in the same metadata transaction.
    ///
    /// # Errors
    /// Returns the same errors as [Self::replace_if_current] or a failed precondition
    /// if the writer lost its request lock.
    pub async fn replace_with_receipt(
        &self,
        store: &Arc<crate::store::ECStore>,
        bucket: &str,
        quota: &BucketQuota,
        marker: uuid::Uuid,
        attempt: &crate::object_api::WriteCommitGuard,
    ) -> Result<OffsetDateTime, StorageError> {
        crate::bucket::metadata_sys::replace_quota_if_current(store, bucket, self, quota, Some((marker, attempt))).await
    }

    /// Check an interrupted write against this exact revision, never by comparing limits alone.
    ///
    /// # Errors
    /// Returns a storage error if the authoritative bucket metadata cannot be read.
    pub async fn matches_receipt(
        &self,
        store: &Arc<crate::store::ECStore>,
        bucket: &str,
        marker: uuid::Uuid,
    ) -> Result<bool, StorageError> {
        crate::bucket::metadata_sys::quota_matches_receipt(store, bucket, self, marker).await
    }

    /// Project a write using the accounted ledger (including pending growth)
    /// before falling back to scanner data from the same bucket incarnation.
    /// This does not reserve space, initialize a ledger, or migrate a quota.
    ///
    /// # Errors
    /// Returns the same identity and configuration errors as [Self::read].
    pub async fn read_for_check(store: Arc<crate::store::ECStore>, bucket: &str) -> Result<Self, StorageError> {
        Self::read_projection(store, bucket, Some(LedgerView::Accounted)).await
    }

    /// Read measurements and reservations separately without initializing a
    /// ledger or migrating the bucket's reservation protocol.
    ///
    /// # Errors
    /// Returns the same identity and configuration errors as [Self::read].
    pub async fn read_stats(store: Arc<crate::store::ECStore>, bucket: &str) -> Result<Self, StorageError> {
        Self::read_projection(store, bucket, Some(LedgerView::Stats)).await
    }

    async fn read_projection(
        store: Arc<crate::store::ECStore>,
        bucket: &str,
        view: Option<LedgerView>,
    ) -> Result<Self, StorageError> {
        // Release the metadata locks before consulting the scanner or ledgers.
        let config = crate::bucket::metadata_sys::read_scoped_quota_snapshot(&store, bucket).await?;
        Ok(Self::project(store, bucket, config, view).await.0)
    }

    pub(crate) async fn from_settings(
        store: Arc<crate::store::ECStore>,
        bucket: &str,
        config: (Option<BucketQuota>, uuid::Uuid, OffsetDateTime),
    ) -> (Self, Option<std::time::SystemTime>) {
        Self::project(store, bucket, config, Some(LedgerView::Settled)).await
    }

    async fn project(
        store: Arc<crate::store::ECStore>,
        bucket: &str,
        (config, bucket_incarnation, quota_revision): (Option<BucketQuota>, uuid::Uuid, OffsetDateTime),
        view: Option<LedgerView>,
    ) -> (Self, Option<std::time::SystemTime>) {
        let mut snapshot = Self {
            config: config.unwrap_or_default(),
            bucket_incarnation,
            quota_revision,
            used_bytes: None,
            reserved_bytes: None,
        };
        let mut sample_time = None;
        if let Some(view) = view {
            if let Some((bytes, time)) = crate::data_usage::quota_usage_sample(&store, bucket, bucket_incarnation).await {
                snapshot.used_bytes = Some(bytes);
                sample_time = time;
            }
            if (view != LedgerView::Settled || snapshot.used_bytes.is_none())
                && let Some(ledger) =
                    read_durable_usage(store, bucket, bucket_incarnation, quota_revision, &snapshot.config, view).await
            {
                snapshot.used_bytes = if view == LedgerView::Accounted {
                    ledger.used_bytes.or(snapshot.used_bytes)
                } else {
                    snapshot.used_bytes.or(ledger.used_bytes)
                };
                snapshot.reserved_bytes = ledger.reserved_bytes;
            }
        }
        (snapshot, sample_time)
    }
}

impl QuotaChecker {
    pub fn new(metadata_sys: Arc<RwLock<BucketMetadataSys>>) -> Self {
        Self { metadata_sys }
    }

    pub async fn check_quota(
        &self,
        bucket: &str,
        operation: QuotaOperation,
        operation_size: u64,
    ) -> Result<QuotaCheckResult, QuotaError> {
        self.check_quota_with_usage_reporting(bucket, operation, operation_size, false)
            .await
    }

    /// Resolve a legacy quota before acquiring any object or metadata read lock.
    /// No replacement decision is required when activation is unavailable.
    async fn prepare_quota_for_write(&self, bucket: &str) -> Result<Option<BucketQuota>, QuotaError> {
        if crate::services::notification_sys::acquire_or_probe_sharded_quota_fleet_proof()
            .await
            .is_none()
        {
            return Ok(None);
        }
        let outcome = self.migrate_reservation_protocol(bucket).await;
        record_reservation_protocol_migration(bucket, "write_ingress", &outcome);
        let current = match self.reload_after_migration_outcome(bucket, &outcome).await {
            Ok(refreshed)
                if refreshed
                    || matches!(
                        outcome,
                        Ok(QuotaProtocolMigration::Migrated { .. } | QuotaProtocolMigration::AlreadyDurable { .. })
                    ) =>
            {
                self.read_quota_config(bucket).await.map(Some)
            }
            Ok(_) => outcome.map(|_| None),
            Err(error) => Err(error),
        };
        match current {
            // Preparation is opportunistic. Keep the caller's admission
            // decision and validate the persisted policy at storage commit.
            Err(QuotaError::StorageError(_)) => Ok(None),
            result => result,
        }
    }

    async fn reload_after_migration_outcome(
        &self,
        bucket: &str,
        outcome: &Result<QuotaProtocolMigration, QuotaError>,
    ) -> Result<bool, QuotaError> {
        if !matches!(
            outcome,
            Ok(QuotaProtocolMigration::Skipped { .. } | QuotaProtocolMigration::NoQuota)
                | Err(QuotaError::StorageError(StorageError::BucketNotFound(_)))
        ) {
            return Ok(false);
        }
        let sys = self.metadata_sys.read().await.clone();
        sys.reload_after_quota_migration(bucket).await?;
        Ok(true)
    }

    /// Preserve an already established quota refusal during protocol activation.
    /// On a successful migration the storage commit uses the current ledger.
    pub async fn check_quota_at_write_ingress(
        &self,
        bucket: &str,
        operation: QuotaOperation,
        operation_size: u64,
    ) -> Result<QuotaCheckResult, QuotaError> {
        let quota = self.read_quota_config(bucket).await?;
        let legacy = quota.needs_reservation_protocol_migration();
        let observed = self
            .check_quota_with_config(bucket, &operation, operation_size, false, quota)
            .await;
        if !legacy {
            return observed;
        }
        let should_activate = match &observed {
            Ok(result) => {
                result.allowed
                    && result
                        .current_usage
                        .zip(result.quota_limit)
                        .is_some_and(|(usage, limit)| usage <= limit)
            }
            Err(QuotaError::UsageUnavailable { .. }) => true,
            Err(_) => false,
        };
        if should_activate {
            if let Some(current) = self.prepare_quota_for_write(bucket).boxed().await? {
                return self
                    .check_quota_with_config(bucket, &operation, operation_size, false, current)
                    .await;
            }
        } else {
            // Preserve this refusal while allowing the next request to use
            // the ledger if the snapshot was stale.
            self.schedule_reservation_protocol_migration(bucket).await;
        }
        observed
    }

    /// Copy acquires destination and Object Lock guards before it can compute
    /// the incoming size. Recover an unavailable legacy baseline before those
    /// guards without pre-empting the later quota check for a readable baseline.
    pub async fn recover_quota_before_copy(&self, bucket: &str) -> Result<(), QuotaError> {
        if self
            .read_quota_config(bucket)
            .await
            .is_ok_and(|quota| quota.needs_reservation_protocol_migration())
            && matches!(self.get_real_time_usage(bucket).await, Err(QuotaError::UsageUnavailable { .. }))
        {
            self.prepare_quota_for_write(bucket).boxed().await?;
        }
        Ok(())
    }

    /// Check quota with option to force usage calculation even when no quota is configured
    pub async fn check_quota_with_usage_reporting(
        &self,
        bucket: &str,
        operation: QuotaOperation,
        operation_size: u64,
        force_usage_calculation: bool,
    ) -> Result<QuotaCheckResult, QuotaError> {
        let quota_config = self.get_quota_config(bucket).await?;
        self.check_quota_with_config(bucket, &operation, operation_size, force_usage_calculation, quota_config)
            .await
    }

    async fn check_quota_with_config(
        &self,
        bucket: &str,
        operation: &QuotaOperation,
        operation_size: u64,
        force_usage_calculation: bool,
        quota_config: BucketQuota,
    ) -> Result<QuotaCheckResult, QuotaError> {
        let start_time = Instant::now();
        let uses_durable_reservations = quota_config.uses_durable_reservations();

        // If no quota limit is set, allow operation
        let quota_limit = match quota_config.quota {
            None => {
                let current_usage = if force_usage_calculation {
                    match self.get_real_time_usage(bucket).await {
                        Ok(usage) => Some(usage),
                        Err(QuotaError::UsageUnavailable { .. }) => Self::report_usage(bucket, None),
                        Err(err) => return Err(err),
                    }
                } else {
                    None // Skip expensive usage calculation when no quota and not forced for performance
                };
                return Ok(QuotaCheckResult {
                    allowed: true,
                    current_usage,
                    quota_limit: None,
                    operation_size,
                    remaining: None,
                    uses_durable_reservations,
                });
            }
            Some(q) => q,
        };

        // A durable quota is admitted by the reservation ledger at commit, so
        // scanner usage is reporting input here: an unavailable lookup is
        // reported as absent instead of failing the write (rustfs/backlog#2904).
        // When usage calculation is explicitly requested (e.g. admin quota
        // checks), prefer the durable reservation ledger's accounted usage over
        // scanner state before falling back.
        // The snapshot protocol still admits from this value and fails closed.
        let current_usage = if uses_durable_reservations {
            let usage = if force_usage_calculation {
                match self.get_durable_accounted_usage(bucket).await {
                    Some(accounted) => Some(accounted),
                    None => get_bucket_usage_memory(bucket).await,
                }
            } else {
                get_bucket_usage_memory(bucket).await
            };
            Self::report_usage(bucket, usage)
        } else {
            Some(self.get_real_time_usage(bucket).await?)
        };

        // The reporting path projects this operation; storage mutations reserve it at commit.
        let admission_size = if uses_durable_reservations && !force_usage_calculation {
            0
        } else {
            operation_size
        };
        let expected_usage = current_usage.map(|current_usage| match operation {
            QuotaOperation::PutObject | QuotaOperation::PostObject | QuotaOperation::CopyObject => {
                current_usage.saturating_add(admission_size)
            }
            QuotaOperation::DeleteObject => current_usage.saturating_sub(operation_size),
        });

        let allowed = match operation {
            QuotaOperation::PutObject | QuotaOperation::PostObject | QuotaOperation::CopyObject => {
                current_usage.is_none_or(|current_usage| quota_config.check_operation_allowed(current_usage, admission_size))
            }
            QuotaOperation::DeleteObject => true,
        };

        let remaining = expected_usage.map(|expected_usage| quota_limit.saturating_sub(expected_usage));

        if let (false, Some(current_usage)) = (allowed, current_usage) {
            warn!(
                "Quota exceeded for bucket: {}, current: {}, limit: {}, attempted: {}",
                bucket, current_usage, quota_limit, operation_size
            );
        }

        let result = QuotaCheckResult {
            allowed,
            current_usage,
            quota_limit: Some(quota_limit),
            operation_size,
            remaining,
            uses_durable_reservations,
        };

        let duration = start_time.elapsed();
        // inc_time is now a plain fn (not async) — no .await needed.
        rustfs_scanner_metrics::metrics::Metrics::inc_time(Metric::QuotaCheck, duration);
        if !allowed {
            rustfs_scanner_metrics::metrics::Metrics::inc_time(Metric::QuotaViolation, duration);
        }

        Ok(result)
    }

    pub async fn get_quota_config(&self, bucket: &str) -> Result<BucketQuota, QuotaError> {
        let quota = self.read_quota_config(bucket).await?;
        if quota.needs_reservation_protocol_migration() {
            self.schedule_reservation_protocol_migration(bucket).await;
        }
        Ok(quota)
    }

    async fn read_quota_config(&self, bucket: &str) -> Result<BucketQuota, QuotaError> {
        async move {
            // `get_config`, not the map-only `get()`: a bucket with no persisted
            // metadata must resolve to the fabricated default (no quota
            // configured) so the admission check passes and the request reaches
            // the NoSuchBucket answer — a map-only miss would fail every such
            // PUT closed with 503 before the 404 could be produced. Real read
            // faults still surface as errors and keep the fail-closed behavior.
            let (meta, _) = self
                .metadata_sys
                .read()
                .await
                .get_config(bucket)
                .await
                .map_err(QuotaError::StorageError)?;

            if meta.quota_config_json.is_empty() {
                debug!("No quota config found for bucket: {}, using default", bucket);
                return Ok(BucketQuota::new(None));
            }

            BucketQuota::unmarshal(&meta.quota_config_json).map_err(|e| QuotaError::InvalidConfig {
                reason: format!("Failed to parse quota config: {e}"),
            })
        }
        .boxed()
        .await
    }

    pub async fn set_quota_config(&mut self, bucket: &str, quota: BucketQuota) -> Result<OffsetDateTime, QuotaError> {
        self.set_quota_config_for_incarnation(bucket, quota, None).await
    }

    pub async fn set_quota_config_if_incarnation(
        &mut self,
        bucket: &str,
        quota: BucketQuota,
        expected_incarnation_id: uuid::Uuid,
    ) -> Result<OffsetDateTime, QuotaError> {
        self.set_quota_config_for_incarnation(bucket, quota, Some(expected_incarnation_id))
            .await
    }

    pub async fn set_durable_quota_config_if_incarnation(
        &mut self,
        bucket: &str,
        quota: BucketQuota,
        expected_incarnation_id: uuid::Uuid,
        proof: &crate::services::notification_sys::CrossPoolFenceFleetProofToken,
    ) -> Result<OffsetDateTime, QuotaError> {
        async move {
            let json_data = serde_json::to_vec(&quota).map_err(|e| QuotaError::InvalidConfig {
                reason: format!("Failed to serialize quota config: {}", e),
            })?;
            let start_time = Instant::now();
            let updated_at =
                crate::bucket::metadata_sys::update_quota_if_incarnation(bucket, json_data, expected_incarnation_id, proof)
                    .await
                    .map_err(QuotaError::StorageError)?;

            rustfs_scanner_metrics::metrics::Metrics::inc_time(Metric::QuotaSync, start_time.elapsed());
            Ok(updated_at)
        }
        .boxed()
        .await
    }

    /// Set a durable hard limit for the expected bucket incarnation. An
    /// omitted protocol preserves the current protocol or uses the default.
    /// The selection and save share the metadata transaction guard.
    ///
    /// # Errors
    /// Returns an error if the bucket changed, the fleet proof is invalid,
    /// the protocol transition is unsupported, or the metadata save fails.
    pub async fn set_quota_limit_if_incarnation(
        &self,
        bucket: &str,
        limit: u64,
        requested_protocol: Option<u32>,
        default_protocol: u32,
        expected_incarnation_id: uuid::Uuid,
        proof: &crate::services::notification_sys::CrossPoolFenceFleetProofToken,
    ) -> Result<(OffsetDateTime, BucketQuota), QuotaError> {
        async move {
            let start_time = Instant::now();
            let updated = crate::bucket::metadata_sys::set_quota_limit_with_sys_if_incarnation(
                Arc::clone(&self.metadata_sys),
                bucket,
                limit,
                requested_protocol,
                default_protocol,
                expected_incarnation_id,
                proof,
            )
            .await?;

            rustfs_scanner_metrics::metrics::Metrics::inc_time(Metric::QuotaSync, start_time.elapsed());
            Ok(updated)
        }
        .boxed()
        .await
    }

    async fn set_quota_config_for_incarnation(
        &mut self,
        bucket: &str,
        quota: BucketQuota,
        expected_incarnation_id: Option<uuid::Uuid>,
    ) -> Result<OffsetDateTime, QuotaError> {
        async move {
            let json_data = serde_json::to_vec(&quota).map_err(|e| QuotaError::InvalidConfig {
                reason: format!("Failed to serialize quota config: {}", e),
            })?;
            let start_time = Instant::now();

            let updated_at = match expected_incarnation_id {
                Some(incarnation_id) => update_if_incarnation(bucket, QUOTA_CONFIG_FILE, json_data, incarnation_id).await,
                None => update(bucket, QUOTA_CONFIG_FILE, json_data).await,
            }
            .map_err(QuotaError::StorageError)?;

            rustfs_scanner_metrics::metrics::Metrics::inc_time(Metric::QuotaSync, start_time.elapsed());
            Ok(updated_at)
        }
        .boxed()
        .await
    }

    /// Return the configured limit and best-effort usage for read-only statistics.
    /// Single-process reports reflect known deletes before quota reconciliation;
    /// distributed reports read the persisted scanner baseline.
    ///
    /// # Errors
    /// Returns an error for a missing bucket or unreadable quota configuration.
    pub async fn get_quota_stats(&self, bucket: &str) -> Result<(BucketQuota, Option<u64>), QuotaError> {
        async move {
            // If bucket doesn't exist, return ConfigNotFound error
            if !self.bucket_exists(bucket).await {
                return Err(QuotaError::ConfigNotFound {
                    bucket: bucket.to_string(),
                });
            }

            let quota = self.get_quota_config(bucket).await?;
            let current_usage = Self::report_usage(bucket, get_bucket_usage_for_statistics(bucket).await);

            Ok((quota, current_usage))
        }
        .boxed()
        .await
    }

    /// Best-effort fallback for admin quota handlers when no complete scanner
    /// snapshot has flushed yet: reads the durable accounted usage directly
    /// from the bucket's active reservation ledger (v1 or v2 sharded).
    pub async fn get_durable_accounted_usage(&self, bucket: &str) -> Option<u64> {
        async move {
            let (store, meta) = {
                let sys = self.metadata_sys.read().await;
                let store = sys.object_store_if_live()?;
                let (meta, _) = sys.get_config(bucket).await.ok()?;
                (store, meta)
            };
            if meta.quota_config_json.is_empty() {
                return None;
            }
            let quota: BucketQuota = serde_json::from_slice(&meta.quota_config_json).ok()?;
            crate::bucket::quota::reservation::read_durable_accounted_usage(
                store,
                bucket,
                meta.bucket_incarnation_id,
                meta.quota_config_updated_at,
                &quota,
            )
            .await
        }
        .boxed()
        .await
    }

    fn report_usage(bucket: &str, usage: Option<u64>) -> Option<u64> {
        if usage.is_none() {
            metrics::counter!(METRIC_QUOTA_USAGE_REPORT_UNAVAILABLE_TOTAL).increment(1);
            debug!(
                event = EVENT_QUOTA_USAGE_REPORT,
                component = LOG_COMPONENT_ECSTORE,
                subsystem = LOG_SUBSYSTEM_QUOTA,
                state = "usage_unknown",
                bucket = %bucket,
                "quota usage report degraded"
            );
        }
        usage
    }

    /// Re-save `bucket`'s quota under the sharded durable reservation
    /// protocol (rustfs/backlog#2904). The limit and type are unchanged. The
    /// write takes the incarnation- and revision-checked quota save path with
    /// the fleet capability proof, so a mixed-version fleet fails the attempt
    /// and a concurrent quota edit or bucket replacement leaves the newer
    /// configuration untouched.
    pub async fn migrate_reservation_protocol(&self, bucket: &str) -> Result<QuotaProtocolMigration, QuotaError> {
        let (meta, _) = self
            .metadata_sys
            .read()
            .await
            .get_config(bucket)
            .await
            .map_err(QuotaError::StorageError)?;
        if meta.quota_config_json.is_empty() {
            return Ok(QuotaProtocolMigration::NoQuota);
        }
        let quota = BucketQuota::unmarshal(&meta.quota_config_json).map_err(|error| QuotaError::InvalidConfig {
            reason: format!("Failed to parse quota config: {error}"),
        })?;
        if !quota.needs_reservation_protocol_migration() {
            return Ok(reservation_protocol_migration_noop(&quota));
        }
        let capability_unavailable = || {
            QuotaError::StorageError(StorageError::NamespaceLockQuorumUnavailable {
                mode: "quota_sharded_capability",
                bucket: bucket.to_string(),
                object: QUOTA_CONFIG_FILE.to_string(),
                required: 1,
                achieved: 0,
            })
        };
        crate::services::notification_sys::acquire_or_probe_sharded_quota_fleet_proof()
            .await
            .ok_or_else(capability_unavailable)?;
        let proof = crate::services::notification_sys::acquire_or_probe_cross_pool_fence_fleet_proof()
            .await
            .ok_or_else(capability_unavailable)?;
        let expected_incarnation = meta.bucket_incarnation_id;
        let expected_revision = meta.quota_config_updated_at;
        let old_quota = &meta.quota_config_json;
        // Take the identity through the same lifecycle and metadata guards as
        // config saves. For a legacy bucket, the initialization preserves its
        // quota payload and revision.
        let meta = crate::bucket::metadata_sys::prepare_quota_migration_metadata(Arc::clone(&self.metadata_sys), bucket)
            .await
            .map_err(QuotaError::StorageError)?;
        if !expected_incarnation.is_nil() && expected_incarnation != meta.bucket_incarnation_id {
            return Ok(QuotaProtocolMigration::Skipped {
                reason: QuotaMigrationSkipReason::BucketIncarnationChanged,
            });
        }
        if meta.quota_config_updated_at != expected_revision || &meta.quota_config_json != old_quota {
            return Ok(QuotaProtocolMigration::Skipped {
                reason: QuotaMigrationSkipReason::QuotaRevisionChanged,
            });
        }
        let Some(migrated) = quota.migrated_to_sharded_reservations() else {
            return Ok(QuotaProtocolMigration::NoQuota);
        };
        let json_data = serde_json::to_vec(&migrated).map_err(|e| QuotaError::InvalidConfig {
            reason: format!("Failed to serialize quota config: {}", e),
        })?;
        let start_time = Instant::now();
        let saved = update_quota_with_sys_if_incarnation_and_revision(
            Arc::clone(&self.metadata_sys),
            bucket,
            json_data,
            meta.bucket_incarnation_id,
            meta.quota_config_updated_at,
            &proof,
        )
        .await;
        match saved {
            Ok(updated_at) => {
                rustfs_scanner_metrics::metrics::Metrics::inc_time(Metric::QuotaSync, start_time.elapsed());
                Ok(QuotaProtocolMigration::Migrated {
                    reservation_protocol: QUOTA_RESERVATION_PROTOCOL_V2,
                    updated_at,
                })
            }
            Err(StorageError::PreconditionFailed) => Ok(QuotaProtocolMigration::Skipped {
                reason: QuotaMigrationSkipReason::QuotaRevisionChanged,
            }),
            Err(StorageError::BucketNotFound(_)) => Ok(QuotaProtocolMigration::Skipped {
                reason: QuotaMigrationSkipReason::BucketIncarnationChanged,
            }),
            Err(err) => Err(QuotaError::StorageError(err)),
        }
    }

    /// Lazy half of the migration: the first quota read of a bucket still on
    /// the snapshot protocol re-saves it under the sharded durable protocol
    /// in the background; the read itself is neither blocked nor failed by
    /// it. Only the metadata system registered on the store's instance
    /// context migrates, so the rewrite publishes into the cache every
    /// reader of this store consults; a checker over an ad-hoc system
    /// (tooling, tests) only reads. An attempt that does not settle the
    /// bucket is retried no sooner than `LAZY_MIGRATION_RETRY_INTERVAL`.
    async fn schedule_reservation_protocol_migration(&self, bucket: &str) {
        let registered = self.metadata_sys.read().await.object_store().ctx.bucket_metadata_sys();
        if !registered.is_some_and(|registered| Arc::ptr_eq(&registered, &self.metadata_sys)) {
            return;
        }
        if !lazy_migration_attempt_due(bucket) {
            return;
        }
        let checker = Self::new(Arc::clone(&self.metadata_sys));
        let bucket = bucket.to_string();
        tokio::spawn(async move {
            let outcome = checker.migrate_reservation_protocol(&bucket).await;
            let outcome = match checker.reload_after_migration_outcome(&bucket, &outcome).await {
                Ok(refreshed) => {
                    if refreshed
                        || matches!(
                            outcome,
                            Ok(QuotaProtocolMigration::Migrated { .. } | QuotaProtocolMigration::AlreadyDurable { .. })
                        )
                    {
                        lazy_migration_attempt_settled(&bucket);
                    }
                    outcome
                }
                Err(err) => Err(err),
            };
            record_reservation_protocol_migration(&bucket, "lazy", &outcome);
        });
    }

    pub async fn bucket_exists(&self, bucket: &str) -> bool {
        async move {
            let sys = self.metadata_sys.read().await.clone();
            if sys.get_config(bucket).await.is_err() {
                return false;
            }
            !sys.is_missing_bucket(bucket).await
        }
        .boxed()
        .await
    }

    /// Usage for a caller that fails closed without it. In a distributed
    /// deployment a bucket the cached usage snapshot does not cover yet may
    /// reload that snapshot before the degraded fallback is consulted.
    pub async fn get_real_time_usage(&self, bucket: &str) -> Result<u64, QuotaError> {
        let usage = match get_bucket_usage_memory(bucket).await {
            Some(usage) => Some(usage),
            // Boxed like the degraded fallback below: the snapshot reload
            // would otherwise grow every write's state machine, and it only
            // runs for a bucket the cached snapshot does not cover.
            None => reload_unknown_bucket_usage(bucket).boxed().await,
        };
        self.usage_or_degraded_baseline(bucket, usage).await
    }

    async fn usage_or_degraded_baseline(&self, bucket: &str, usage: Option<u64>) -> Result<u64, QuotaError> {
        if let Some(usage) = usage {
            return Ok(usage);
        }

        // Degraded window (issue #5716): with no authoritative usage — most
        // prominently after upgrading from a pre-v2 release, whose legacy
        // `.usage.json` is demoted to non-authoritative until the scanner's
        // first complete cycle persists `.usage.v2.json` — failing closed
        // turned every write to a quota-enabled bucket into a retryable 503
        // for the whole window. Quota admission instead degrades to the last
        // persisted per-bucket size. That baseline is static between snapshot
        // loads (live writes do not advance it), so hard-quota enforcement is
        // advisory for the duration of the window: the overrun is bounded by
        // the writes issued before the next complete scanner cycle. Buckets
        // with no persisted baseline anywhere keep failing closed.
        let store = self.metadata_sys.read().await.object_store();
        // Box the fallback: it embeds the whole snapshot-load future, and every
        // object write nests a quota check several futures deep, so keeping it
        // inline would grow each write's state machine by the loader's full
        // size — the debug-build 2MiB worker-stack overflow class fixed for
        // bucket-config writes in #5648. The allocation only happens on the
        // degraded path; the authoritative fast path returns above.
        if let Some(baseline) = crate::data_usage::lookup_degraded_bucket_usage_baseline(store, bucket)
            .boxed()
            .await
        {
            debug!(bucket, baseline, "Bucket quota admission using degraded persisted usage baseline");
            return Ok(baseline);
        }

        Err(QuotaError::UsageUnavailable {
            bucket: bucket.to_string(),
        })
    }
}

fn reservation_protocol_migration_noop(quota: &BucketQuota) -> QuotaProtocolMigration {
    match quota.reservation_protocol {
        Some(reservation_protocol) if quota.uses_durable_reservations() => {
            QuotaProtocolMigration::AlreadyDurable { reservation_protocol }
        }
        Some(_) if quota.has_unsupported_reservation_protocol() => QuotaProtocolMigration::Skipped {
            reason: QuotaMigrationSkipReason::UnsupportedReservationProtocol,
        },
        _ => QuotaProtocolMigration::NoQuota,
    }
}

/// One entry per bucket whose lazy migration is in flight or did not settle;
/// the entry is dropped once the bucket settles, so the map is bounded by the
/// number of buckets still on the snapshot protocol.
fn lazy_migration_attempts() -> &'static Mutex<HashMap<String, Instant>> {
    static ATTEMPTS: OnceLock<Mutex<HashMap<String, Instant>>> = OnceLock::new();
    ATTEMPTS.get_or_init(Mutex::default)
}

fn lazy_migration_attempt_due(bucket: &str) -> bool {
    let mut attempts = lazy_migration_attempts().lock().unwrap_or_else(PoisonError::into_inner);
    let now = Instant::now();
    if attempts
        .get(bucket)
        .is_some_and(|last| now.duration_since(*last) < LAZY_MIGRATION_RETRY_INTERVAL)
    {
        return false;
    }
    attempts.insert(bucket.to_string(), now);
    true
}

fn lazy_migration_attempt_settled(bucket: &str) {
    lazy_migration_attempts()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .remove(bucket);
}

#[cfg(test)]
fn lazy_migration_attempt_pending(bucket: &str) -> bool {
    lazy_migration_attempts()
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .contains_key(bucket)
}

/// One log line and one counter per migration attempt; `trigger` names the
/// caller (`lazy` from quota reads or refusals, `write_ingress` from write
/// admission, `admin` from the admin command).
pub fn record_reservation_protocol_migration(
    bucket: &str,
    trigger: &'static str,
    outcome: &Result<QuotaProtocolMigration, QuotaError>,
) {
    let result = match outcome {
        Ok(QuotaProtocolMigration::Migrated { .. }) => "migrated",
        Ok(QuotaProtocolMigration::AlreadyDurable { .. }) | Ok(QuotaProtocolMigration::NoQuota) => "noop",
        Ok(QuotaProtocolMigration::Skipped { .. }) => "skipped",
        Err(_) => "failed",
    };
    metrics::counter!(METRIC_QUOTA_PROTOCOL_MIGRATIONS_TOTAL, "trigger" => trigger, "result" => result).increment(1);
    match outcome {
        Ok(QuotaProtocolMigration::Migrated {
            reservation_protocol, ..
        }) => info!(
            event = EVENT_QUOTA_PROTOCOL_MIGRATION,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            result,
            trigger,
            bucket = %bucket,
            reservation_protocol,
            "quota reservation protocol migrated"
        ),
        Ok(QuotaProtocolMigration::Skipped { reason }) => debug!(
            event = EVENT_QUOTA_PROTOCOL_MIGRATION,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            result,
            trigger,
            bucket = %bucket,
            reason = reason.as_str(),
            "quota reservation protocol migration skipped"
        ),
        Ok(_) => debug!(
            event = EVENT_QUOTA_PROTOCOL_MIGRATION,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            result,
            trigger,
            bucket = %bucket,
            "quota reservation protocol migration not needed"
        ),
        Err(err) => warn!(
            event = EVENT_QUOTA_PROTOCOL_MIGRATION,
            component = LOG_COMPONENT_ECSTORE,
            subsystem = LOG_SUBSYSTEM_QUOTA,
            result,
            trigger,
            bucket = %bucket,
            error = %err,
            "quota reservation protocol migration failed"
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks;
    use crate::bucket::quota::QuotaType;
    use crate::error::StorageError;
    use serial_test::serial;
    use uuid::Uuid;

    mod reporting_retirement;

    /// Regression (PR #5307 / s3-tests `test_100_continue_error_retry`): a
    /// bucket with no persisted metadata has no quota, so the admission check
    /// must pass and let the request reach its NoSuchBucket answer. With the
    /// map-only `get()` this failed closed as a retryable 503 on every PUT to
    /// a nonexistent bucket.
    #[tokio::test]
    async fn quota_check_allows_bucket_without_persisted_metadata() {
        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore)));
        let checker = QuotaChecker::new(sys);

        let result = checker
            .check_quota("no-such-bucket", QuotaOperation::PutObject, 1024)
            .await
            .expect("a bucket with no persisted metadata has no quota and must not fail the check");
        assert!(result.allowed);
        assert_eq!(result.quota_limit, None);
    }

    /// Regression (issue #5716): an upgrade from a pre-v2 release leaves only
    /// the legacy `.usage.json` snapshot, which has no completeness marker and
    /// is demoted to non-authoritative, and the scanner's first complete cycle
    /// can be a long way off. Quota admission must degrade to that persisted
    /// baseline instead of failing every write to a quota-enabled bucket with
    /// a retryable 503 for the whole window.
    #[tokio::test]
    #[serial]
    async fn quota_admission_falls_back_to_legacy_snapshot_baseline() {
        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore.clone())));
        let checker = QuotaChecker::new(sys);
        let bucket = format!("quota-legacy-{}", Uuid::new_v4().simple());

        save_legacy_usage(&ecstore, &bucket, 1_234).await;

        let usage = checker
            .get_real_time_usage(&bucket)
            .await
            .expect("quota admission must degrade to the persisted legacy baseline");
        assert_eq!(usage, 1_234);

        // A bucket absent from every persisted snapshot still has no grounded
        // baseline and must keep failing closed.
        let unknown = format!("quota-unknown-{}", Uuid::new_v4().simple());
        assert!(matches!(
            checker.get_real_time_usage(&unknown).await,
            Err(QuotaError::UsageUnavailable { .. })
        ));

        // Deleting the bucket's usage from the backend must purge the
        // baseline: a recreated bucket may not inherit the dead incarnation's
        // size, so with no persisted trace left it fails closed again.
        crate::data_usage::remove_bucket_usage_from_backend(ecstore.clone(), &bucket)
            .await
            .expect("bucket usage removal should succeed");
        assert!(matches!(
            checker.get_real_time_usage(&bucket).await,
            Err(QuotaError::UsageUnavailable { .. })
        ));

        crate::data_usage::prepare_bucket_usage_for_namespace_change(&bucket, None)
            .await
            .expect("test usage cache cleanup should succeed");
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    }

    async fn save_legacy_usage(store: &Arc<crate::store::ECStore>, bucket: &str, size: u64) {
        let mut legacy = rustfs_data_usage::DataUsageInfo {
            last_update: Some(std::time::SystemTime::now()),
            buckets_count: 1,
            ..Default::default()
        };
        legacy.buckets_usage.insert(
            bucket.to_owned(),
            rustfs_data_usage::BucketUsageInfo {
                size,
                ..Default::default()
            },
        );
        legacy.bucket_sizes.insert(bucket.to_owned(), size);
        // usage_snapshot_complete stays false: pre-v2 snapshots do not carry
        // the field at all, so they always deserialize as incomplete.
        let legacy_path = format!("{}/{}", crate::disk::BUCKET_META_PREFIX, rustfs_data_usage::LEGACY_DATA_USAGE_OBJECT_NAME);
        crate::config::com::save_config(
            Arc::clone(store),
            &legacy_path,
            serde_json::to_vec(&legacy).expect("legacy snapshot should encode"),
        )
        .await
        .expect("legacy snapshot fixture should be stored");
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn quota_usage_rejects_an_unknown_mutation_baseline() {
        let (_dirs, ecstore) = isolated_store_over_temp_disks().await;
        let sys = Arc::new(RwLock::new(BucketMetadataSys::new(ecstore)));
        let checker = QuotaChecker::new(sys);
        let bucket = format!("quota-unknown-{}", Uuid::new_v4().simple());

        crate::data_usage::record_bucket_object_write_memory(&bucket, None, 42).await;
        let result = checker.get_real_time_usage(&bucket).await;
        crate::data_usage::prepare_bucket_usage_for_namespace_change(&bucket, None)
            .await
            .expect("test usage cache cleanup should succeed");

        assert!(
            matches!(result, Err(QuotaError::UsageUnavailable { bucket: failed_bucket }) if failed_bucket == bucket),
            "quota decisions must fail closed without an authoritative usage baseline"
        );
    }

    async fn isolated_durable_quota_store() -> (Vec<tempfile::TempDir>, Arc<crate::store::ECStore>, Arc<RwLock<BucketMetadataSys>>)
    {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&store), Vec::new()).await;
        let sys = crate::bucket::metadata_sys::bucket_metadata_sys_of(&store.ctx).expect("scoped metadata system");
        (dirs, store, sys)
    }

    async fn create_bucket_with_quota_json(store: &Arc<crate::store::ECStore>, bucket: &str, quota_json: Vec<u8>) {
        use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create quota test bucket");
        store
            .update_bucket_metadata_config(bucket, rustfs_config::QUOTA_CONFIG_FILE, quota_json)
            .await
            .expect("persist quota config");
    }

    #[tokio::test]
    #[serial]
    async fn quota_snapshot_rejects_ambient_or_rebound_metadata() {
        use crate::runtime::global::GLOBAL_OBJECT_API;
        use crate::store::ECStore;

        struct RestoreStore(Option<Arc<ECStore>>);
        impl Drop for RestoreStore {
            fn drop(&mut self) {
                GLOBAL_OBJECT_API.store(self.0.take());
            }
        }

        let (_ambient_dirs, ambient, _) = isolated_durable_quota_store().await;
        let (_dirs, scoped) = isolated_store_over_temp_disks().await;
        let bucket = format!("quota-scoped-{}", Uuid::new_v4().simple());
        let quota_json = |limit| serde_json::to_vec(&BucketQuota::new(Some(limit))).expect("encode quota");
        create_bucket_with_quota_json(&ambient, &bucket, quota_json(4096)).await;
        {
            let _restore = RestoreStore(GLOBAL_OBJECT_API.swap(Some(Arc::clone(&ambient))));
            assert!(Arc::ptr_eq(&crate::runtime::global::current_ctx(), &ambient.ctx));
            let published = BucketQuotaSnapshot::read(Arc::clone(&ambient), &bucket, false)
                .await
                .expect("the ambient bucket has a readable quota");
            assert_eq!(published.config.quota, Some(4096));
            assert!(scoped.ctx.bucket_metadata_sys().is_none());
            for include_usage in [false, true] {
                BucketQuotaSnapshot::read(Arc::clone(&scoped), &bucket, include_usage)
                    .await
                    .expect_err("admin reads must not inherit the ambient quota");
            }
        }

        crate::bucket::metadata_sys::init_bucket_metadata_sys(Arc::clone(&scoped), Vec::new()).await;
        create_bucket_with_quota_json(&scoped, &bucket, quota_json(8192)).await;
        let own = BucketQuotaSnapshot::read(Arc::clone(&scoped), &bucket, false)
            .await
            .expect("the initialized instance must read its own quota");
        assert_eq!(own.config.quota, Some(8192));

        scoped.ctx.rebind_bucket_metadata_store_sync(&ambient);
        assert!(matches!(
            BucketQuotaSnapshot::read(scoped, &bucket, false).await,
            Err(StorageError::PreconditionFailed)
        ));
    }

    /// Regression (rustfs/backlog#2904, decision D3 in rustfs/backlog#2872): a
    /// bucket whose quota is admitted by the durable reservation ledger must
    /// not fail its write because scanner usage is unavailable. The checker
    /// reports `current_usage = None` instead of `UsageUnavailable`, while the
    /// ledger still rejects an over-limit write and a bucket without a
    /// reservation protocol keeps failing closed.
    #[tokio::test]
    #[serial]
    async fn durable_quota_check_reports_unknown_usage_without_failing_the_write() {
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::object::ObjectIO as _;

        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));
        let bucket = format!("quota-durable-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(
            &store,
            &bucket,
            serde_json::to_vec(&BucketQuota::new_sharded(4096)).expect("sharded quota should encode"),
        )
        .await;
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;

        let result = checker
            .check_quota(&bucket, QuotaOperation::PutObject, 512)
            .await
            .expect("a ledger-admitted bucket must not fail the check without scanner usage");
        assert!(result.allowed);
        assert!(result.uses_durable_reservations);
        assert_eq!(result.quota_limit, Some(4096));
        assert_eq!(result.current_usage, None, "unknown usage is reported as absent, never as zero");
        assert_eq!(result.remaining, None);

        let (_, usage) = checker
            .get_quota_stats(&bucket)
            .await
            .expect("stats for a ledger-admitted bucket degrade to an absent usage");
        assert_eq!(usage, None);
        assert_eq!(
            crate::data_usage::reload_unknown_bucket_usage_calls_for_test(&bucket),
            0,
            "reporting a ledger-admitted bucket's usage must not wait for an early snapshot reload"
        );

        // Negative control: the ledger, not the scanner, still refuses an
        // over-limit write with the same error.
        let mut too_large = PutObjReader::from_vec(vec![0x5a; 8192]);
        let err = store
            .put_object(&bucket, "too-large", &mut too_large, &ObjectOptions::default())
            .await
            .expect_err("the ledger must reject a write above the quota limit");
        assert!(matches!(err, StorageError::QuotaExceeded { .. }), "{err:?}");

        let accounted = checker.get_durable_accounted_usage(&bucket).await;
        assert_eq!(accounted, Some(0), "a denied first write must leave the counted baseline initialized");
        let full = BucketQuotaSnapshot::read(Arc::clone(&store), &bucket, true)
            .await
            .expect("read durable quota before the first scanner snapshot");
        assert_eq!(full.used_bytes, Some(0));
        let check = BucketQuotaSnapshot::read_for_check(store.clone(), &bucket)
            .await
            .expect("accounted usage");
        assert_eq!(check.used_bytes, accounted);
        assert_eq!(check.bucket_incarnation, full.bucket_incarnation);
        let config = BucketQuotaSnapshot::read(Arc::clone(&store), &bucket, false)
            .await
            .expect("read configuration without sampling usage");
        assert_eq!(config.used_bytes, None);
        assert_eq!(config.config, full.config);
        assert_eq!(config.quota_revision, full.quota_revision);
        assert_eq!(config.bucket_incarnation, full.bucket_incarnation);

        let mut fits = PutObjReader::from_vec(vec![0x5a; 512]);
        store
            .put_object(&bucket, "fits", &mut fits, &ObjectOptions::default())
            .await
            .expect("a write within the quota limit commits through the ledger");

        // A bucket without a reservation protocol keeps the fail-closed path.
        let legacy = format!("quota-legacy-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &legacy, br#"{"quota":4096,"quota_type":"Hard"}"#.to_vec()).await;
        assert!(matches!(
            checker.check_quota(&legacy, QuotaOperation::PutObject, 512).await,
            Err(QuotaError::UsageUnavailable { .. })
        ));
        assert_eq!(
            crate::data_usage::reload_unknown_bucket_usage_calls_for_test(&legacy),
            1,
            "fail-closed admission takes the early-reload lookup"
        );
        let (_, usage) = checker
            .get_quota_stats(&legacy)
            .await
            .expect("legacy quota statistics are reporting only");
        assert_eq!(usage, None);
        assert_eq!(crate::data_usage::reload_unknown_bucket_usage_calls_for_test(&legacy), 1);
        assert_eq!(
            crate::data_usage::reload_unknown_bucket_usage_calls_for_test(&bucket),
            0,
            "ledger-admitted writes never take the early-reload lookup"
        );

        crate::data_usage::prepare_bucket_usage_for_namespace_change(&bucket, None)
            .await
            .expect("test usage cache cleanup should succeed");
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    }

    fn legacy_quota_json(limit: u64) -> Vec<u8> {
        format!(r#"{{"quota":{limit},"quota_type":"Hard","created_at":"2024-01-01T00:00:00Z"}}"#).into_bytes()
    }

    async fn persisted_quota(store: &Arc<crate::store::ECStore>, bucket: &str) -> BucketQuota {
        let (quota, _, _) = crate::bucket::metadata_sys::get_quota_config_and_incarnation_from_disk_in(&store.ctx, bucket)
            .await
            .expect("quota metadata should load from disk");
        quota.expect("a quota should be persisted")
    }

    /// rustfs/backlog#2904: a quota saved before the reservation protocols is
    /// re-saved under the sharded durable protocol with the same limit, type
    /// and audit timestamp; durable and unknown protocols are left alone.
    #[tokio::test]
    #[serial]
    async fn legacy_quota_migrates_to_sharded_reservation_protocol_once() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));
        let bucket = format!("quota-migrate-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;

        let snapshot = BucketQuotaSnapshot::read_for_check(store.clone(), &bucket)
            .await
            .expect("legacy preflight");
        assert!(snapshot.config.needs_reservation_protocol_migration());
        let outcome = checker
            .migrate_reservation_protocol(&bucket)
            .await
            .expect("migration should succeed");
        assert!(
            matches!(
                outcome,
                QuotaProtocolMigration::Migrated {
                    reservation_protocol: QUOTA_RESERVATION_PROTOCOL_V2,
                    ..
                }
            ),
            "{outcome:?}"
        );
        let migrated = persisted_quota(&store, &bucket).await;
        assert!(migrated.uses_sharded_reservations());
        assert_eq!(migrated.quota, Some(4096));
        assert_eq!(migrated.quota_type, QuotaType::Hard);
        assert_eq!(migrated.created_at.map(|at| at.unix_timestamp()), Some(1_704_067_200));
        assert_eq!(
            checker.get_quota_config(&bucket).await.expect("cached quota should load"),
            migrated,
            "the rewrite publishes into the registered cache"
        );

        assert_eq!(
            checker
                .migrate_reservation_protocol(&bucket)
                .await
                .expect("second attempt should succeed"),
            QuotaProtocolMigration::AlreadyDurable {
                reservation_protocol: QUOTA_RESERVATION_PROTOCOL_V2
            }
        );

        let no_quota = format!("quota-none-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(
            &store,
            &no_quota,
            serde_json::to_vec(&BucketQuota::new(None)).expect("empty quota should encode"),
        )
        .await;
        assert_eq!(
            checker
                .migrate_reservation_protocol(&no_quota)
                .await
                .expect("no quota is a no-op"),
            QuotaProtocolMigration::NoQuota
        );

        let unsupported = format!("quota-unsupported-{}", Uuid::new_v4().simple());
        let unsupported_json = br#"{"quota":0,"quota_type":"Hard","reservation_protocol":3,"reservation_quota":2048}"#.to_vec();
        create_bucket_with_quota_json(&store, &unsupported, unsupported_json.clone()).await;
        assert_eq!(
            checker
                .migrate_reservation_protocol(&unsupported)
                .await
                .expect("an unknown protocol is skipped, never rewritten"),
            QuotaProtocolMigration::Skipped {
                reason: QuotaMigrationSkipReason::UnsupportedReservationProtocol
            }
        );
        let (raw, _) = sys.read().await.get_config(&unsupported).await.expect("cached metadata");
        assert_eq!(raw.quota_config_json, unsupported_json);
    }

    /// The guarded save refuses a replaced bucket and a quota edited since the
    /// cached read; the migration reports the latter as a skip and leaves the
    /// newer configuration for the next attempt.
    #[tokio::test]
    #[serial]
    async fn quota_protocol_migration_requires_matching_incarnation_and_revision() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));
        let bucket = format!("quota-cas-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        let (meta, _) = sys.read().await.get_config(&bucket).await.expect("cached metadata");
        let proof = crate::services::notification_sys::acquire_cross_pool_fence_fleet_proof().expect("fleet proof is installed");
        let data = serde_json::to_vec(&BucketQuota::new_sharded(4096)).expect("sharded quota should encode");

        let err = update_quota_with_sys_if_incarnation_and_revision(
            Arc::clone(&sys),
            &bucket,
            data.clone(),
            Uuid::new_v4(),
            meta.quota_config_updated_at,
            &proof,
        )
        .await
        .expect_err("a different incarnation must not be rewritten");
        assert!(matches!(err, StorageError::BucketNotFound(_)), "{err:?}");

        let err = update_quota_with_sys_if_incarnation_and_revision(
            Arc::clone(&sys),
            &bucket,
            data,
            meta.bucket_incarnation_id,
            meta.quota_config_updated_at + time::Duration::seconds(1),
            &proof,
        )
        .await
        .expect_err("a different quota revision must not be rewritten");
        assert!(matches!(err, StorageError::PreconditionFailed), "{err:?}");
        assert_eq!(persisted_quota(&store, &bucket).await.quota, Some(4096));
        assert!(persisted_quota(&store, &bucket).await.needs_reservation_protocol_migration());

        // Model a peer whose cache missed a newer save: the migration reads
        // the stale entry, the guarded write sees the newer revision, and the
        // newer configuration stays in place.
        let (stale, _) = sys.read().await.get_config(&bucket).await.expect("cached metadata");
        store
            .update_bucket_metadata_config(&bucket, QUOTA_CONFIG_FILE, legacy_quota_json(8192))
            .await
            .expect("newer quota save");
        sys.read().await.set(bucket.clone(), stale).await;
        assert_eq!(
            checker
                .migrate_reservation_protocol(&bucket)
                .await
                .expect("a stale read is a skip, not a failure"),
            QuotaProtocolMigration::Skipped {
                reason: QuotaMigrationSkipReason::QuotaRevisionChanged
            }
        );
        let on_disk = persisted_quota(&store, &bucket).await;
        assert_eq!(on_disk.quota, Some(8192));
        assert!(
            on_disk.needs_reservation_protocol_migration(),
            "the newer save is left for the next attempt"
        );
    }

    #[tokio::test]
    #[serial]
    async fn quota_ingress_and_copy_reload_after_a_peer_replaces_the_quota() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));
        let bucket = format!("quota-ingress-peer-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        let (stale, _) = sys.read().await.get_config(&bucket).await.expect("cached legacy metadata");

        for quota in [BucketQuota::new_sharded(8192), BucketQuota::new(None)] {
            store
                .update_bucket_metadata_config(&bucket, QUOTA_CONFIG_FILE, quota.marshal_msg().expect("encode quota"))
                .await
                .expect("persist peer quota edit");
            sys.read().await.set(bucket.clone(), Arc::clone(&stale)).await;
            let result = checker
                .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
                .await
                .expect("admit from the latest quota even without scanner usage");
            assert!(result.allowed);
            assert_eq!(result.quota_limit, quota.quota);
            assert_eq!(result.uses_durable_reservations, quota.uses_durable_reservations());

            sys.read().await.set(bucket.clone(), Arc::clone(&stale)).await;
            checker
                .recover_quota_before_copy(&bucket)
                .await
                .expect("refresh the destination cache before CopyObject takes its read locks");
            let result = checker
                .check_quota(&bucket, QuotaOperation::CopyObject, 512)
                .await
                .expect("copy must see the refreshed quota");
            assert!(result.allowed);
            assert_eq!(result.quota_limit, quota.quota);
        }

        store
            .update_bucket_metadata_config(&bucket, QUOTA_CONFIG_FILE, legacy_quota_json(8192))
            .await
            .expect("persist a peer edit that keeps the legacy protocol");
        save_legacy_usage(&store, &bucket, 1024).await;
        sys.read().await.set(bucket.clone(), stale).await;
        let result = checker
            .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
            .await
            .expect("snapshot admission must use the current limit");
        assert!(result.allowed);
        assert!(!result.uses_durable_reservations);
        assert_eq!(result.quota_limit, Some(8192));
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn quota_ingress_keeps_legacy_admission_when_activation_io_fails() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(sys);
        let bucket = format!("quota-ingress-io-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        save_legacy_usage(&store, &bucket, 1024).await;
        crate::bucket::metadata_sys::inject_object_lock_disk_read_error_in(&store.ctx, &bucket)
            .await
            .expect("inject a transient migration read error");

        let result = checker
            .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
            .await
            .expect("preserve the prior admission");
        assert!(result.allowed);
        assert_eq!(result.current_usage, Some(1024));
        assert_eq!(result.quota_limit, Some(4096));
        assert!(!result.uses_durable_reservations);
        assert!(persisted_quota(&store, &bucket).await.needs_reservation_protocol_migration());

        let unknown = format!("quota-ingress-unknown-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &unknown, legacy_quota_json(4096)).await;
        crate::bucket::metadata_sys::inject_object_lock_disk_read_error_in(&store.ctx, &unknown)
            .await
            .expect("inject the same fault without a usage baseline");
        assert!(matches!(
            checker
                .check_quota_at_write_ingress(&unknown, QuotaOperation::PutObject, 512)
                .await,
            Err(QuotaError::UsageUnavailable { .. })
        ));
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn quota_ingress_keeps_legacy_admission_when_peer_reload_times_out() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));
        let bucket = format!("quota-reload-timeout-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        let (stale, _) = sys.read().await.get_config(&bucket).await.expect("cached legacy quota");
        let peer_quota = BucketQuota::new_sharded(8192).marshal_msg().expect("encode peer quota");
        store
            .update_bucket_metadata_config(&bucket, QUOTA_CONFIG_FILE, peer_quota)
            .await
            .expect("commit the peer migration");
        sys.read().await.set(bucket.clone(), stale).await;

        sys.read().await.inject_quota_migration_reload_timeout(&bucket).await;
        assert!(matches!(
            checker
                .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
                .await,
            Err(QuotaError::UsageUnavailable { .. })
        ));

        save_legacy_usage(&store, &bucket, 1024).await;
        sys.read().await.inject_quota_migration_reload_timeout(&bucket).await;
        let admitted = checker
            .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
            .await
            .expect("the timed-out refresh must preserve the legacy admission");
        assert!(admitted.allowed);
        assert!(!admitted.uses_durable_reservations);
        assert_eq!(admitted.current_usage, Some(1024));
        assert_eq!(admitted.quota_limit, Some(4096));

        let next = checker
            .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
            .await
            .expect("a successful refresh sees the peer migration");
        assert!(next.allowed);
        assert!(next.uses_durable_reservations);
        assert_eq!(next.quota_limit, Some(8192));
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn quota_ingress_denial_schedules_lazy_migration_for_the_next_write() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(sys);
        let bucket = format!("quota-ingress-denial-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        save_legacy_usage(&store, &bucket, 8192).await;

        let denied = checker
            .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
            .await
            .expect("a readable over-limit snapshot yields a denial");
        assert!(!denied.allowed);
        assert!(!denied.uses_durable_reservations);
        wait_for_lazy_migration(&bucket).await;
        assert!(persisted_quota(&store, &bucket).await.uses_sharded_reservations());
        let next = checker
            .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
            .await
            .expect("the ledger should evaluate the next write");
        assert!(next.allowed);
        assert!(next.uses_durable_reservations);
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    }

    #[tokio::test]
    #[serial]
    async fn quota_ingress_denial_refreshes_peer_edits_without_waiting_for_retry() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));
        let raised_limit = 16_384;
        for peer_config in [
            legacy_quota_json(raised_limit),
            BucketQuota::new_sharded(raised_limit)
                .marshal_msg()
                .expect("encode peer quota"),
        ] {
            let bucket = format!("quota-denial-peer-{}", Uuid::new_v4().simple());
            create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
            let (stale, _) = sys.read().await.get_config(&bucket).await.expect("cached quota");
            store
                .update_bucket_metadata_config(&bucket, QUOTA_CONFIG_FILE, peer_config)
                .await
                .expect("commit the peer quota edit");
            sys.read().await.set(bucket.clone(), stale).await;
            save_legacy_usage(&store, &bucket, 8192).await;

            let first = checker
                .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
                .await
                .expect("the first request sees the old quota");
            assert!(!first.allowed);
            wait_for_lazy_migration(&bucket).await;
            assert_eq!(
                checker.read_quota_config(&bucket).await.expect("refreshed quota").quota,
                Some(raised_limit)
            );
            let next = checker
                .check_quota_at_write_ingress(&bucket, QuotaOperation::PutObject, 512)
                .await
                .expect("the next request sees the peer's edit");
            assert!(next.allowed);
            assert_eq!(next.quota_limit, Some(raised_limit));
        }
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;
    }

    async fn wait_for_lazy_migration(bucket: &str) {
        tokio::time::timeout(Duration::from_secs(10), async {
            while lazy_migration_attempt_pending(bucket) {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .expect("the lazy attempt should settle without waiting for its retry interval");
    }

    #[tokio::test]
    #[serial]
    async fn quota_limit_update_preserves_v2_committed_after_a_stale_legacy_read() {
        use super::super::QUOTA_RESERVATION_PROTOCOL_V1;

        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));
        let bucket = format!("quota-admin-edit-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        let (legacy, _) = sys.read().await.get_config(&bucket).await.expect("legacy metadata");
        let incarnation = legacy.bucket_incarnation_id;
        let proof = crate::services::notification_sys::acquire_cross_pool_fence_fleet_proof().expect("fleet proof is installed");
        checker
            .migrate_reservation_protocol(&bucket)
            .await
            .expect("migrate the persisted quota");
        assert!(persisted_quota(&store, &bucket).await.uses_sharded_reservations());
        sys.read().await.set(bucket.clone(), legacy).await;

        let (_, quota) = checker
            .set_quota_limit_if_incarnation(&bucket, 8192, None, QUOTA_RESERVATION_PROTOCOL_V1, incarnation, &proof)
            .await
            .expect("an implicit protocol keeps the newer on-disk protocol");
        assert_eq!(quota.quota, Some(8192));
        assert!(quota.uses_sharded_reservations());
        assert_eq!(persisted_quota(&store, &bucket).await.quota, Some(8192));
        assert!(!lazy_migration_attempt_pending(&bucket), "an admin edit never queues a migration");

        let downgrade = checker
            .set_quota_limit_if_incarnation(
                &bucket,
                4096,
                Some(QUOTA_RESERVATION_PROTOCOL_V1),
                QUOTA_RESERVATION_PROTOCOL_V1,
                incarnation,
                &proof,
            )
            .await;
        assert!(matches!(downgrade, Err(QuotaError::StorageError(StorageError::PreconditionFailed))));
        assert!(persisted_quota(&store, &bucket).await.uses_sharded_reservations());
    }

    #[tokio::test]
    #[serial]
    async fn quota_clear_retains_v2_and_prevents_downgrade_when_setting_a_new_limit() {
        use super::super::QUOTA_RESERVATION_PROTOCOL_V1;

        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let bucket = format!("quota-retain-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        let checker = QuotaChecker::new(Arc::clone(&sys));
        checker
            .migrate_reservation_protocol(&bucket)
            .await
            .expect("start with an active v2 quota");
        let snapshot = BucketQuotaSnapshot::read(Arc::clone(&store), &bucket, false)
            .await
            .expect("read the revision from disk");
        assert!(snapshot.config.uses_sharded_reservations());
        let proof = crate::services::notification_sys::acquire_cross_pool_fence_fleet_proof().expect("fleet proof");
        let mut unlimited = snapshot.config;
        unlimited.quota = None;
        let data = unlimited.marshal_msg().expect("encode the unlimited quota");
        update_quota_with_sys_if_incarnation_and_revision(
            sys,
            &bucket,
            data,
            snapshot.bucket_incarnation,
            snapshot.quota_revision,
            &proof,
        )
        .await
        .expect("commit the conditional clear");
        let current = persisted_quota(&store, &bucket).await;
        assert_eq!(current.quota, None);
        assert_eq!(current.reservation_protocol, Some(QUOTA_RESERVATION_PROTOCOL_V2));
        assert_eq!(
            checker
                .migrate_reservation_protocol(&bucket)
                .await
                .expect("read unlimited state"),
            QuotaProtocolMigration::NoQuota
        );

        let attempt = checker
            .set_quota_limit_if_incarnation(
                &bucket,
                8192,
                Some(QUOTA_RESERVATION_PROTOCOL_V1),
                QUOTA_RESERVATION_PROTOCOL_V1,
                snapshot.bucket_incarnation,
                &proof,
            )
            .await;
        assert!(matches!(attempt, Err(QuotaError::StorageError(StorageError::PreconditionFailed))));
        assert_eq!(persisted_quota(&store, &bucket).await, current);

        let (_, quota) = checker
            .set_quota_limit_if_incarnation(
                &bucket,
                8192,
                None,
                QUOTA_RESERVATION_PROTOCOL_V1,
                snapshot.bucket_incarnation,
                &proof,
            )
            .await
            .expect("restore the quota with its retained v2 protocol");
        assert_eq!(quota.quota, Some(8192));
        assert!(quota.uses_sharded_reservations());
        assert_eq!(persisted_quota(&store, &bucket).await, quota);
    }

    #[tokio::test]
    #[serial]
    async fn competing_quota_updates_commit_only_one_write_per_revision() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let bucket = format!("quota-competing-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;
        let snapshot = BucketQuotaSnapshot::read(Arc::clone(&store), &bucket, false)
            .await
            .expect("observe the shared revision");
        let proof = crate::services::notification_sys::acquire_cross_pool_fence_fleet_proof().expect("fleet proof");
        let update = |limit| {
            update_quota_with_sys_if_incarnation_and_revision(
                Arc::clone(&sys),
                &bucket,
                BucketQuota::new(Some(limit)).marshal_msg().expect("encode candidate quota"),
                snapshot.bucket_incarnation,
                snapshot.quota_revision,
                &proof,
            )
        };
        let replacement = BucketQuota::new(Some(8192));
        let (left, right) = tokio::join!(snapshot.replace_if_current(&store, &bucket, &replacement), update(16384));
        let (expected_limit, expected_revision) = match (left, right) {
            (Ok(revision), Err(StorageError::PreconditionFailed)) => (8192, revision),
            (Err(StorageError::PreconditionFailed), Ok(revision)) => (16384, revision),
            verdicts => panic!("expected one success and one conflict: {verdicts:?}"),
        };
        let persisted = BucketQuotaSnapshot::read(store, &bucket, false)
            .await
            .expect("read winning quota");
        assert_eq!(persisted.config.quota, Some(expected_limit));
        assert_eq!(persisted.quota_revision, expected_revision);
        assert_ne!(persisted.quota_revision, snapshot.quota_revision);
    }

    /// The first quota read through the instance's registered metadata
    /// system migrates the bucket in the background and still answers with
    /// the configuration it found; a checker over an ad-hoc system only reads.
    #[tokio::test]
    #[serial]
    async fn lazy_quota_protocol_migration_runs_from_the_quota_read_path() {
        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));
        let bucket = format!("quota-lazy-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(4096)).await;

        let snapshot = BucketQuotaSnapshot::read(Arc::clone(&store), &bucket, true)
            .await
            .expect("read quota without migration");
        assert_eq!(snapshot.config.quota, Some(4096));
        assert!(snapshot.config.needs_reservation_protocol_migration());
        assert!(!lazy_migration_attempt_pending(&bucket), "polling must never schedule a migration");
        assert!(persisted_quota(&store, &bucket).await.needs_reservation_protocol_migration());

        let first = checker.get_quota_config(&bucket).await.expect("legacy quota should load");
        assert!(
            first.needs_reservation_protocol_migration(),
            "the triggering read answers with what it found"
        );
        let deadline = Instant::now() + Duration::from_secs(30);
        loop {
            let on_disk = persisted_quota(&store, &bucket).await;
            if on_disk.uses_sharded_reservations() {
                assert_eq!(on_disk.quota, Some(4096));
                break;
            }
            assert!(Instant::now() < deadline, "lazy migration did not land");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let settled = Instant::now() + Duration::from_secs(10);
        while lazy_migration_attempt_pending(&bucket) {
            assert!(Instant::now() < settled, "a migrated bucket must leave the retry map");
            tokio::time::sleep(Duration::from_millis(20)).await;
        }

        let ad_hoc = QuotaChecker::new(Arc::new(RwLock::new(BucketMetadataSys::new(Arc::clone(&store)))));
        let other = format!("quota-adhoc-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &other, legacy_quota_json(4096)).await;
        assert!(
            ad_hoc
                .get_quota_config(&other)
                .await
                .expect("legacy quota should load")
                .needs_reservation_protocol_migration()
        );
        assert!(
            !lazy_migration_attempt_pending(&other),
            "an ad-hoc metadata system never schedules a migration"
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(persisted_quota(&store, &other).await.needs_reservation_protocol_migration());
    }

    /// Migration while writes are in flight: objects committed under the
    /// snapshot protocol before and around the rewrite are accounted exactly
    /// once by the sharded ledger's exact bootstrap, so the limit holds to
    /// the byte afterwards. (Under `cfg(test)` a handler-supplied snapshot
    /// admission short-circuits `begin`, so every concurrent write here takes
    /// the snapshot path; the bootstrap accounting is what is verified.)
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    #[serial]
    async fn concurrent_puts_across_protocol_migration_are_accounted_exactly_once() {
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::object::ObjectIO as _;

        const OBJECTS: u64 = 8;
        const SIZE: u64 = 256;
        const SLACK: u64 = 64;
        const LIMIT: u64 = OBJECTS * SIZE + SLACK;

        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let bucket = format!("quota-race-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(&store, &bucket, legacy_quota_json(LIMIT)).await;

        let mut writers = Vec::with_capacity(OBJECTS as usize);
        for index in 0..OBJECTS {
            let store = Arc::clone(&store);
            let bucket = bucket.clone();
            writers.push(tokio::spawn(async move {
                // The admission a request handler supplies on the snapshot
                // protocol; ignored once the ledger owns admission.
                let mut opts = ObjectOptions::default();
                assert!(opts.set_quota_admission(0, LIMIT));
                let mut body = PutObjReader::from_vec(vec![0x5a; SIZE as usize]);
                store.put_object(&bucket, &format!("object-{index}"), &mut body, &opts).await
            }));
        }
        let migration = {
            let checker = QuotaChecker::new(Arc::clone(&sys));
            let bucket = bucket.clone();
            tokio::spawn(async move { checker.migrate_reservation_protocol(&bucket).await })
        };
        for writer in writers {
            writer
                .await
                .expect("writer task should not panic")
                .expect("every write fits the limit");
        }
        let outcome = migration
            .await
            .expect("migration task should not panic")
            .expect("migration should succeed");
        assert!(matches!(outcome, QuotaProtocolMigration::Migrated { .. }), "{outcome:?}");

        let mut over = PutObjReader::from_vec(vec![0x5a; (SLACK + 1) as usize]);
        let err = store
            .put_object(&bucket, "over", &mut over, &ObjectOptions::default())
            .await
            .expect_err("one byte above the remaining quota must be rejected");
        assert!(matches!(err, StorageError::QuotaExceeded { .. }), "{err:?}");
        let mut exact = PutObjReader::from_vec(vec![0x5a; SLACK as usize]);
        store
            .put_object(&bucket, "exact", &mut exact, &ObjectOptions::default())
            .await
            .expect("exactly the remaining bytes fit");
    }

    #[tokio::test]
    async fn test_quota_check_no_limit() {
        let result = QuotaCheckResult {
            allowed: true,
            current_usage: None,
            quota_limit: None,
            operation_size: 1024,
            remaining: None,
            uses_durable_reservations: false,
        };

        assert!(result.allowed);
        assert_eq!(result.quota_limit, None);
    }

    #[tokio::test]
    async fn test_quota_check_within_limit() {
        let quota = BucketQuota::new(Some(2048)); // 2KB

        // Current usage 512, trying to add 1024
        let allowed = quota.check_operation_allowed(512, 1024);
        assert!(allowed);
    }

    #[tokio::test]
    async fn test_quota_check_exceeds_limit() {
        let quota = BucketQuota::new(Some(1024)); // 1KB

        // Current usage 512, trying to add 1024
        let allowed = quota.check_operation_allowed(512, 1024);
        assert!(!allowed);
    }

    #[test]
    fn legacy_quota_rejects_full_operation_while_v1_defers_net_growth() {
        let legacy: BucketQuota = serde_json::from_str(r#"{"quota":5}"#).expect("legacy quota should parse");
        let durable = BucketQuota::new(Some(5));

        assert!(!legacy.check_operation_allowed(4, 2));
        assert!(durable.uses_durable_reservations());
    }

    #[tokio::test]
    #[serial]
    async fn bucket_exists_lazily_loads_uncached_bucket_and_rejects_missing_bucket() {
        let (_dirs, store, _sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let bucket = format!("quota-lazy-exists-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(
            &store,
            &bucket,
            serde_json::to_vec(&BucketQuota::new_sharded(4096)).expect("encode quota"),
        )
        .await;

        // Model an uncached >=16-node peer whose metadata_map has never cached `bucket`.
        let peer_sys = Arc::new(RwLock::new(BucketMetadataSys::new(Arc::clone(&store))));
        let checker = QuotaChecker::new(Arc::clone(&peer_sys));

        assert!(
            checker.bucket_exists(&bucket).await,
            "bucket_exists must lazily load uncached buckets instead of returning false 404"
        );
        let (quota, _) = checker
            .get_quota_stats(&bucket)
            .await
            .expect("GetBucketQuota on an uncached peer must succeed after lazy load");
        assert_eq!(quota.quota, Some(4096));

        let missing = format!("quota-lazy-missing-{}", Uuid::new_v4().simple());
        assert!(!checker.bucket_exists(&missing).await);
        assert!(matches!(checker.get_quota_stats(&missing).await, Err(QuotaError::ConfigNotFound { .. })));
    }

    #[tokio::test]
    #[serial]
    async fn check_quota_with_usage_reporting_degrades_unlimited_unavailable_and_prefers_durable_accounted_usage() {
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};
        use crate::storage_api_contracts::object::ObjectIO as _;

        let (_dirs, store, sys) = isolated_durable_quota_store().await;
        crate::services::notification_sys::install_cross_pool_fence_fleet_proof_for_test();
        let checker = QuotaChecker::new(Arc::clone(&sys));

        // 1. Unlimited bucket with unavailable scanner usage must degrade cleanly when force_usage_calculation is true.
        let unlimited = format!("quota-unlimited-{}", Uuid::new_v4().simple());
        store
            .make_bucket(&unlimited, &MakeBucketOptions::default())
            .await
            .expect("create unlimited bucket");
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;

        let unlimited_check = checker
            .check_quota_with_usage_reporting(&unlimited, QuotaOperation::PutObject, 256, true)
            .await
            .expect("unlimited bucket reporting must degrade UsageUnavailable cleanly to None");
        assert!(unlimited_check.allowed);
        assert_eq!(unlimited_check.current_usage, None);
        assert_eq!(unlimited_check.quota_limit, None);

        // 2. Durable quota bucket with forced usage calculation must prefer durable accounted usage over absent scanner usage.
        let durable = format!("quota-durable-report-{}", Uuid::new_v4().simple());
        create_bucket_with_quota_json(
            &store,
            &durable,
            serde_json::to_vec(&BucketQuota::new_sharded(4096)).expect("encode sharded quota"),
        )
        .await;
        let mut payload = PutObjReader::from_vec(vec![0x5a; 1024]);
        store
            .put_object(&durable, "written", &mut payload, &ObjectOptions::default())
            .await
            .expect("write 1024 bytes through durable reservation ledger");
        crate::data_usage::prepare_bucket_usage_for_namespace_change(&durable, None)
            .await
            .expect("clear memory usage cache");
        crate::data_usage::invalidate_data_usage_snapshot_cache().await;

        let over_limit = checker
            .check_quota_with_usage_reporting(&durable, QuotaOperation::PutObject, 3500, true)
            .await
            .expect("forced usage report should succeed from durable ledger");
        assert_eq!(over_limit.current_usage, Some(1024));
        assert!(!over_limit.allowed, "1024 + 3500 exceeds 4096 limit");
        assert_eq!(over_limit.remaining, Some(0));

        let within_limit = checker
            .check_quota_with_usage_reporting(&durable, QuotaOperation::PutObject, 500, true)
            .await
            .expect("forced usage report within limit should succeed");
        assert_eq!(within_limit.current_usage, Some(1024));
        assert!(within_limit.allowed);
        assert_eq!(within_limit.remaining, Some(4096 - 1024 - 500));
    }
}
