// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

//! A restore replaces only the selected configuration files in one metadata
//! write. The plan must still describe the complete, live disk generation.
use super::{BucketMetadataSys, BucketSettingsSnapshot, validate_quota_fleet_proof};
use crate::bucket::metadata::{
    BUCKET_LIFECYCLE_CONFIG, BUCKET_NOTIFICATION_CONFIG, BUCKET_POLICY_CONFIG, BUCKET_QUOTA_CONFIG_FILE,
    BUCKET_REPLICATION_CONFIG, BUCKET_SSECONFIG, BUCKET_TAGGING_CONFIG, BUCKET_TARGETS_FILE, BUCKET_VERSIONING_CONFIG,
    BucketMetadata, OBJECT_LOCK_CONFIG,
};
use crate::bucket::quota::BucketQuota;
use crate::bucket::utils::deserialize;
use crate::error::{Error, Result};
use crate::object_api::{ObjectOptions, WriteCommitGuard, WriteCompletion};
use crate::services::notification_sys as fleet;
use crate::store::await_bucket_namespace_operation;
use futures::FutureExt as _;
use rustfs_gateway_types::persistence::PersistedLifecycleConfiguration;
use sha2::{Digest as _, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;

fn revision(row: &BucketMetadata) -> Result<[u8; 32]> {
    // This is the stable, ordered on-disk encoding, not a parsed config map.
    Ok(Sha256::digest(row.marshal_msg()?).into())
}

fn import_quota(configs: &[(&str, Vec<u8>)]) -> Result<Option<BucketQuota>> {
    let mut seen = std::collections::HashSet::new();
    let mut quota = None;
    if configs.is_empty() {
        return Err(Error::PreconditionFailed);
    }
    for &(file, ref data) in configs {
        if data.is_empty() || !seen.insert(file) {
            return Err(Error::PreconditionFailed);
        }
        match file {
            BUCKET_QUOTA_CONFIG_FILE => {
                let parsed = BucketQuota::unmarshal(data).map_err(Error::other)?;
                if parsed.has_unsupported_reservation_protocol() {
                    return Err(Error::PreconditionFailed);
                }
                quota = Some(parsed);
            }
            BUCKET_POLICY_CONFIG
            | BUCKET_LIFECYCLE_CONFIG
            | BUCKET_NOTIFICATION_CONFIG
            | BUCKET_SSECONFIG
            | BUCKET_TAGGING_CONFIG
            | BUCKET_VERSIONING_CONFIG
            | OBJECT_LOCK_CONFIG
            | BUCKET_REPLICATION_CONFIG
            | BUCKET_TARGETS_FILE => {}
            _ => return Err(Error::PreconditionFailed),
        }
    }
    Ok(quota)
}

/// What [`BucketSettingsSnapshot::import_metadata`] has stored, as the other sites have to see it.
#[derive(Debug)]
pub struct ImportedMetadata {
    /// The time that each file is stored with.
    pub written: Vec<(&'static str, OffsetDateTime)>,
    /// The lifecycle configuration, if it was imported. Its expiry rules have a time of their own.
    pub lifecycle: Option<PersistedLifecycleConfiguration>,
}

impl BucketSettingsSnapshot {
    /// Fingerprint every persisted field, including the bucket incarnation and configuration revisions.
    ///
    /// # Errors
    /// Returns an error if the disk metadata cannot be encoded.
    pub fn metadata_import_revision(&self) -> Result<Option<[u8; 32]>> {
        self.metadata().map(revision).transpose()
    }

    /// Commit a validated, nonempty selection of backup files as one revision.
    ///
    /// # Errors
    /// Rejects an invalid selection, changed snapshot, lost lease, unavailable quota protocol or storage error.
    pub async fn import_metadata(
        &self,
        configs: Vec<(&'static str, Vec<u8>)>,
        attempt: &WriteCommitGuard,
    ) -> Result<ImportedMetadata> {
        let expected = self.metadata().ok_or(Error::PreconditionFailed)?;
        let digest = revision(expected)?;
        let bucket = &self.bucket;
        let quota = import_quota(&configs)?;
        let proof = if let Some(quota) = quota.as_ref().filter(|q| q.uses_durable_reservations()) {
            if quota.uses_sharded_reservations() {
                let _ = fleet::acquire_or_probe_sharded_quota_fleet_proof().await;
            }
            Some(
                fleet::acquire_or_probe_cross_pool_fence_fleet_proof()
                    .await
                    .ok_or_else(|| Error::namespace_lock_unavailable("quota_capability", bucket, BUCKET_QUOTA_CONFIG_FILE))?,
            )
        } else {
            None
        };
        let (_topology, sys, guard) = self.lock_for_replace(expected).await?;
        let system = sys.read().await.clone();
        let written = await_bucket_namespace_operation(
            Some(&guard.lifecycle_guard),
            bucket,
            "bucket metadata import",
            await_bucket_namespace_operation(
                Some(&guard.transaction_guard),
                bucket,
                "bucket metadata import transaction",
                async {
                    let mut current = BucketMetadataSys::load_bucket_metadata_for_update(system.object_store(), bucket, true)
                        .boxed()
                        .await?;
                    if attempt.is_lock_lost()
                        || !current.bucket_incarnation_sidecar
                        || current.bucket_incarnation_id != guard.incarnation_id
                        || revision(&current)? != digest
                    {
                        return Err(Error::PreconditionFailed);
                    }
                    if let Some(proof) = &proof {
                        validate_quota_fleet_proof(bucket, proof)?;
                    }
                    let mut _activation = None;
                    let mut written = Vec::with_capacity(configs.len());
                    let mut lifecycle = None;
                    for (file, data) in configs {
                        if file == BUCKET_QUOTA_CONFIG_FILE {
                            _activation = BucketMetadataSys::validate_quota_protocol_update(&current, bucket, file, &data)?;
                        }
                        let updated = if file == BUCKET_LIFECYCLE_CONFIG {
                            // The expiry rules are edited now, whatever time they have in the archive.
                            let config = deserialize(&data).map_err(Error::other)?;
                            let (config, updated) = current.update_lifecycle_config(config, true, OffsetDateTime::now_utc())?;
                            lifecycle = Some(config);
                            updated
                        } else {
                            current.update_config(file, data)?
                        };
                        written.push((file, updated));
                    }
                    let mut options = ObjectOptions {
                        max_parity: true,
                        write_completion: WriteCompletion::TailDrained,
                        ..Default::default()
                    };
                    options.add_namespace_lock_guard(&guard.lifecycle_guard);
                    options.add_namespace_lock_guard(&guard.transaction_guard);
                    if let Some(signal) = attempt.lock_lost_signal() {
                        options.add_namespace_lock_lost_signal(signal);
                    }
                    system.revoke_pending_bucket_creation(bucket).await;
                    current
                        .save_with_store_options(system.object_store(), &options)
                        .boxed()
                        .await?;
                    guard.ensure_valid(bucket)?;
                    system.set(bucket.to_owned(), Arc::new(current)).await;
                    Ok(ImportedMetadata { written, lifecycle })
                }
                .boxed(),
            ),
        )
        .await?;
        guard.ensure_valid(bucket)?;
        Ok(written)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::with_config_object_write_lock;
    use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};
    use serial_test::serial;

    #[test]
    fn import_disallows_unknown_blank_and_duplicate_configurations() {
        for configs in [
            vec![],
            vec![("engine.json", vec![1])],
            vec![(BUCKET_TAGGING_CONFIG, vec![])],
            vec![(BUCKET_TAGGING_CONFIG, vec![1]), (BUCKET_TAGGING_CONFIG, vec![1])],
        ] {
            assert!(import_quota(&configs).is_err());
        }
    }

    #[tokio::test]
    #[serial]
    async fn import_checks_the_full_revision_and_never_commits_a_partial_selection() {
        let (_disks, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "atomic-import";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        let initial = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
        let versioning = b"<VersioningConfiguration><Status>Enabled</Status></VersioningConfiguration>".to_vec();
        let tags = b"<Tagging><TagSet><Tag><Key>a</Key><Value>one</Value></Tag></TagSet></Tagging>".to_vec();
        let changes = vec![
            (BUCKET_VERSIONING_CONFIG, versioning.clone()),
            (BUCKET_TAGGING_CONFIG, tags.clone()),
            (
                BUCKET_LIFECYCLE_CONFIG,
                b"<LifecycleConfiguration><ExpiryUpdatedAt>2026-01-02T03:04:05.000Z</ExpiryUpdatedAt><Rule><ID>e</ID><Status>Enabled</Status><Filter><Prefix>logs/</Prefix></Filter><Expiration><Days>3</Days></Expiration></Rule></LifecycleConfiguration>".to_vec(),
            ),
        ];
        with_config_object_write_lock(store.clone(), "import-fixture".into(), move |attempt| async move {
            let invalid = vec![
                (BUCKET_VERSIONING_CONFIG, versioning.clone()),
                (BUCKET_TAGGING_CONFIG, b"broken".to_vec()),
            ];
            assert!(initial.import_metadata(invalid, &attempt).await.is_err());
            let untouched = BucketSettingsSnapshot::read(store.clone(), bucket).await.unwrap();
            assert_eq!(initial.metadata_import_revision().unwrap(), untouched.metadata_import_revision().unwrap());
            let written = initial.import_metadata(changes.clone(), &attempt).await.unwrap();
            assert!(matches!(initial.import_metadata(changes, &attempt).await, Err(Error::PreconditionFailed)));
            let updated = BucketSettingsSnapshot::read(store, bucket).await.unwrap();
            let row = updated.metadata().unwrap();
            assert_eq!(row.versioning_config_xml, versioning);
            assert_eq!(row.tagging_config_xml, tags);
            // The expiry rules are edited now, and the other sites have to get them as they are stored.
            let stored: PersistedLifecycleConfiguration = deserialize(&row.lifecycle_config_xml).unwrap();
            let edited_at = rustfs_lifecycle::parse_lifecycle_date(stored.expiry_updated_at.as_deref().unwrap()).unwrap();
            assert_eq!(edited_at, row.lifecycle_config_updated_at);
            let returned = written.lifecycle.as_ref().unwrap();
            assert_eq!(returned.rules, stored.rules);
            let returned_at = rustfs_lifecycle::parse_lifecycle_date(returned.expiry_updated_at.as_deref().unwrap()).unwrap();
            assert_eq!(returned_at, edited_at);
            assert_eq!(
                written.written,
                [
                    (BUCKET_VERSIONING_CONFIG, row.versioning_config_updated_at),
                    (BUCKET_TAGGING_CONFIG, row.tagging_config_updated_at),
                    (BUCKET_LIFECYCLE_CONFIG, row.lifecycle_config_updated_at),
                ]
            );
            assert_ne!(updated.metadata_import_revision().unwrap(), initial.metadata_import_revision().unwrap());
        })
        .await
        .unwrap();
    }
}
