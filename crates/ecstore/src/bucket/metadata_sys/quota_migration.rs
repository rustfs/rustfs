// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Inspect old quota documents without implicitly installing a bucket identity.

use super::{
    BucketMetadataAuthority, BucketMetadataSys, acquire_metadata_transaction_guard, quota_config_and_incarnation_from_authority,
    read_scoped_authority, require_bucket_metadata_sys_in,
};
use crate::bucket::quota::checker::BucketQuotaSnapshot;
use crate::error::{Error, Result};
use crate::object_api::WriteCommitGuard;
use crate::services::notification_sys as fleet;
use crate::store::{ECStore, await_bucket_namespace_operation};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

impl BucketQuotaSnapshot {
    /// Probe the same two fleet prerequisites as the legacy quota sweep.
    /// A real commit must still revalidate both proofs under the bucket lock.
    pub async fn migration_supported() -> bool {
        if fleet::acquire_or_probe_sharded_quota_fleet_proof().await.is_none() {
            return false;
        }
        let Some(proof) = fleet::acquire_or_probe_cross_pool_fence_fleet_proof().await else {
            return false;
        };
        fleet::cross_pool_fence_fleet_proof_matches(&proof) && fleet::acquire_sharded_quota_activation().is_some()
    }

    /// Read a migration candidate without initializing legacy metadata.
    /// A nil incarnation is only usable with [Self::bind_legacy_quota] and
    /// the returned bucket creation time; normal quota reads remain strict.
    ///
    /// # Errors
    /// Rejects missing buckets, corrupt identities, or undecodable quotas.
    pub async fn read_for_migration(store: &Arc<ECStore>, bucket: &str) -> Result<(Self, Option<OffsetDateTime>)> {
        let authority = read_scoped_authority(store, bucket, "quota_migration_inspect").await?;
        let (config, bucket_incarnation, quota_revision, legacy_created) = match authority {
            BucketMetadataAuthority::Authoritative(metadata)
                if !metadata.bucket_incarnation_sidecar && metadata.bucket_incarnation_id.is_nil() =>
            {
                if !metadata.quota_config_json.is_empty() && metadata.quota_config.is_none() {
                    return Err(Error::other("invalid stored bucket quota"));
                }
                (
                    metadata.quota_config.clone(),
                    Uuid::nil(),
                    metadata.quota_config_updated_at,
                    Some(metadata.created),
                )
            }
            authority => {
                let (quota, incarnation, revision) = quota_config_and_incarnation_from_authority(bucket, authority)?;
                (quota, incarnation, revision, None)
            }
        };
        Ok((
            Self {
                config: config.unwrap_or_default(),
                bucket_incarnation,
                quota_revision,
                used_bytes: None,
                reserved_bytes: None,
            },
            legacy_created,
        ))
    }

    /// Bind a legacy quota only after a durable operation has been admitted.
    /// Re-read its original creation time and quota revision before installing
    /// an identity. Never adopt an already initialized or replacement bucket.
    ///
    /// # Errors
    /// Returns a failed precondition on a changed bucket, quota, or lost
    /// operation lock. Propagates storage and lock acquisition errors.
    pub async fn bind_legacy_quota(
        &mut self,
        store: &Arc<ECStore>,
        bucket: &str,
        created: OffsetDateTime,
        attempt: &WriteCommitGuard,
    ) -> Result<()> {
        if !self.bucket_incarnation.is_nil() || !self.config.needs_reservation_protocol_migration() || attempt.is_lock_lost() {
            return Err(Error::PreconditionFailed);
        }
        let _topology = store.ctx.bucket_topology_gate().read_owned().await;
        let sys = require_bucket_metadata_sys_in(&store.ctx)?.read().await.clone();
        if !sys.object_store_if_live().is_some_and(|owner| Arc::ptr_eq(store, &owner)) {
            return Err(Error::PreconditionFailed);
        }
        let lifecycle = store.acquire_bucket_lifecycle_read_lock(bucket).await?;
        let transaction = await_bucket_namespace_operation(
            Some(&lifecycle),
            bucket,
            "quota identity transaction",
            acquire_metadata_transaction_guard(store.clone(), bucket, "quota_legacy_identity", rustfs_lock::LockType::Exclusive),
        )
        .await?;
        let BucketMetadataAuthority::Authoritative(current) = sys
            .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
            .await?
        else {
            return Err(Error::PreconditionFailed);
        };
        if current.bucket_incarnation_sidecar
            || !current.bucket_incarnation_id.is_nil()
            || current.created != created
            || current.quota_config_updated_at != self.quota_revision
            || current.quota_config.as_ref() != Some(&self.config)
            || attempt.is_lock_lost()
        {
            return Err(Error::PreconditionFailed);
        }
        let migrated = await_bucket_namespace_operation(
            Some(&lifecycle),
            bucket,
            "quota legacy bucket identity",
            await_bucket_namespace_operation(
                Some(&transaction),
                bucket,
                "quota legacy metadata commit",
                sys.load_authoritative_metadata_from_disk_under_transaction_lock(bucket),
            ),
        )
        .await?;
        BucketMetadataSys::ensure_transaction_lock_held(bucket, &transaction)?;
        let BucketMetadataAuthority::Authoritative(metadata) = migrated else {
            return Err(Error::PreconditionFailed);
        };
        if !metadata.bucket_incarnation_sidecar
            || metadata.bucket_incarnation_id.is_nil()
            || metadata.created != created
            || metadata.quota_config_updated_at != self.quota_revision
            || metadata.quota_config_json != current.quota_config_json
            || attempt.is_lock_lost()
        {
            return Err(Error::PreconditionFailed);
        }
        self.bucket_incarnation = metadata.bucket_incarnation_id;
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::metadata::{BucketMetadata, load_bucket_incarnation};
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::with_config_object_write_lock;

    #[tokio::test]
    #[serial_test::serial]
    async fn quota_migration_requires_both_fleet_capabilities() {
        fleet::install_cross_pool_fence_fleet_proof_for_test();
        assert!(BucketQuotaSnapshot::migration_supported().await);
        let _conflict = fleet::without_cross_pool_fence_fleet_proof_for_test();
        assert!(!BucketQuotaSnapshot::migration_supported().await);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn preview_never_binds_a_legacy_quota_and_commit_checks_the_original_identity() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let sys = store.instance_bucket_metadata_sys().await.expect("metadata");
        let bucket = "legacy-quota-protocol";
        for dir in &dirs {
            std::fs::create_dir_all(dir.path().join(bucket)).expect("create legacy bucket");
        }
        let mut metadata = BucketMetadata::new(bucket);
        metadata.bucket_incarnation_id = Uuid::nil();
        metadata
            .update_config(rustfs_config::QUOTA_CONFIG_FILE, br#"{"quota":42,"quota_type":"Hard"}"#.to_vec())
            .expect("legacy quota");
        sys.persist_and_set(metadata).await.expect("legacy metadata");
        let (mut candidate, legacy) = BucketQuotaSnapshot::read_for_migration(&store, bucket)
            .await
            .expect("preview");
        let created = legacy.expect("unbound identity");
        assert!(candidate.bucket_incarnation.is_nil());
        assert!(
            load_bucket_incarnation(store.clone(), bucket)
                .await
                .expect("read sidecar")
                .is_none()
        );
        let owner = store.clone();
        let bound =
            with_config_object_write_lock(store.clone(), "test/quota-legacy-attempt".to_owned(), move |lock| async move {
                assert!(matches!(
                    candidate
                        .bind_legacy_quota(&owner, bucket, created + time::Duration::SECOND, &lock)
                        .await,
                    Err(Error::PreconditionFailed)
                ));
                assert!(
                    load_bucket_incarnation(owner.clone(), bucket)
                        .await
                        .expect("still no sidecar")
                        .is_none()
                );
                candidate
                    .bind_legacy_quota(&owner, bucket, created, &lock)
                    .await
                    .expect("initialize once");
                assert!(!candidate.bucket_incarnation.is_nil());
                assert!(matches!(
                    candidate.bind_legacy_quota(&owner, bucket, created, &lock).await,
                    Err(Error::PreconditionFailed)
                ));
                candidate
            })
            .await
            .expect("receipt lock");
        let (current, legacy) = BucketQuotaSnapshot::read_for_migration(&store, bucket).await.expect("bound");
        assert_eq!(legacy, None);
        assert_eq!(current.bucket_incarnation, bound.bucket_incarnation);
        assert_eq!(current.config, bound.config);
        assert_eq!(current.quota_revision, bound.quota_revision);
    }
}
