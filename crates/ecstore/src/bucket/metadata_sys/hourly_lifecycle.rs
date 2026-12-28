// Copyright 2024 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::{
    BucketMetadata, BucketMetadataAuthority, BucketMetadataSys, BucketSettingsSnapshot,
    acquire_config_write_guard_for_incarnation, acquire_metadata_transaction_guard, bucket_metadata_sys_of,
    get_bucket_metadata_sys, require_bucket_metadata_sys_in, validate_bucket_metadata_guard_incarnation,
};
use crate::config::com::{read_config_limited_preserve_empty, save_config_with_opts};
use crate::disk::BUCKET_META_PREFIX;
use crate::error::{Error, Result};
use crate::object_api::{ObjectOptions, WriteCommitGuard, WriteCompletion};
use crate::runtime::instance::InstanceContext;
use crate::store::{ECStore, await_bucket_namespace_operation};
use futures::future::BoxFuture;
use rustfs_lifecycle::{HourlyLifecycleConfiguration, HourlyLifecycleUpdate};
use std::sync::Arc;
use tokio::sync::OnceCell;
use uuid::Uuid;

// The HTTP request, stored configuration, and response all fit in the control-plane limit.
pub const MAX_HOURLY_LIFECYCLE_CONFIG_BYTES: usize = 256 * 1024;
pub(crate) const HOURLY_LIFECYCLE_CONFIG_PREFIX: &str = "hourly-lifecycle";

pub(super) type HourlyLifecycleCache = moka::future::Cache<(String, Uuid), Arc<OnceCell<Arc<HourlyLifecycleConfiguration>>>>;

struct HourlyLifecycleLookupKey<'a>(&'a str, Uuid);

impl std::hash::Hash for HourlyLifecycleLookupKey<'_> {
    fn hash<H: std::hash::Hasher>(&self, state: &mut H) {
        self.0.hash(state);
        self.1.hash(state);
    }
}

impl moka::Equivalent<(String, Uuid)> for HourlyLifecycleLookupKey<'_> {
    fn equivalent(&self, key: &(String, Uuid)) -> bool {
        self.1 == key.1 && self.0 == key.0
    }
}

static EMPTY_NIL_HOURLY_CONFIG: std::sync::LazyLock<Arc<HourlyLifecycleConfiguration>> =
    std::sync::LazyLock::new(|| Arc::new(empty_config(Uuid::nil())));

fn config_path(bucket: &str, incarnation: Uuid) -> String {
    format!("{BUCKET_META_PREFIX}/{bucket}/{HOURLY_LIFECYCLE_CONFIG_PREFIX}/{incarnation}.json")
}

fn empty_config(revision: Uuid) -> HourlyLifecycleConfiguration {
    HourlyLifecycleConfiguration {
        version: 1,
        revision,
        rules: Vec::new(),
    }
}

pub(super) fn read_config(
    store: Arc<ECStore>,
    bucket: &str,
    incarnation: Uuid,
) -> BoxFuture<'_, Result<HourlyLifecycleConfiguration>> {
    // Keep system-object I/O out of the scanner and object request futures on a cache hit.
    Box::pin(async move {
        match read_config_limited_preserve_empty(store, &config_path(bucket, incarnation), MAX_HOURLY_LIFECYCLE_CONFIG_BYTES)
            .await
        {
            Ok(data) => decode_config(&data),
            Err(Error::ConfigNotFound) => Ok(empty_config(incarnation)),
            Err(err) => Err(err),
        }
    })
}

fn decode_config(data: &[u8]) -> Result<HourlyLifecycleConfiguration> {
    let config: HourlyLifecycleConfiguration =
        serde_json::from_slice(data).map_err(|_| Error::other("invalid stored hourly lifecycle configuration"))?;
    config.validate().map_err(Error::other)?;
    if config.revision.is_nil() {
        return Err(Error::other("invalid stored hourly lifecycle revision"));
    }
    Ok(config)
}

/// Returns the cached hourly policy for background and object callers.
/// Missing sidecars return the empty policy. Unreadable policies return an error.
pub async fn get_hourly_lifecycle_config(bucket: &str) -> Result<Arc<HourlyLifecycleConfiguration>> {
    let metadata = get_bucket_metadata_sys()?.read().await.clone();
    metadata.get_hourly_lifecycle_config(bucket).await
}

/// Reads the authoritative hourly sidecar when starting a bucket scan.
pub fn read_hourly_lifecycle_config(bucket: &str) -> BoxFuture<'_, Result<Arc<HourlyLifecycleConfiguration>>> {
    Box::pin(async move {
        let sys = get_bucket_metadata_sys()?.read().await.clone();
        let (metadata, _) = sys.get_config(bucket).await?;
        let incarnation = metadata.bucket_incarnation_id;
        if !metadata.bucket_incarnation_sidecar || incarnation.is_nil() {
            return Ok(Arc::new(empty_config(incarnation)));
        }
        read_config(sys.object_store(), bucket, incarnation).await.map(Arc::new)
    })
}

pub(crate) async fn get_hourly_lifecycle_config_in(
    ctx: &InstanceContext,
    bucket: &str,
) -> Result<Arc<HourlyLifecycleConfiguration>> {
    let metadata = bucket_metadata_sys_of(ctx)?.read().await.clone();
    metadata.get_hourly_lifecycle_config(bucket).await
}

impl BucketMetadataSys {
    /// Returns the instance's cached hourly rules without a sidecar read on a cache hit.
    /// The cache coalesces cold reads and bounds staleness after a lost peer notification.
    ///
    /// # Errors
    /// Returns an error when bucket metadata or the hourly rule configuration is unreadable.
    pub async fn get_hourly_lifecycle_config(&self, bucket: &str) -> Result<Arc<HourlyLifecycleConfiguration>> {
        let (metadata, _) = self.get_config(bucket).await?;
        self.get_hourly_lifecycle_config_for_metadata(bucket, &metadata).await
    }

    pub(super) async fn get_hourly_lifecycle_config_for_metadata(
        &self,
        bucket: &str,
        metadata: &crate::bucket::metadata::BucketMetadata,
    ) -> Result<Arc<HourlyLifecycleConfiguration>> {
        let incarnation = metadata.bucket_incarnation_id;
        if !metadata.bucket_incarnation_sidecar || incarnation.is_nil() {
            if incarnation.is_nil() {
                return Ok(Arc::clone(&EMPTY_NIL_HOURLY_CONFIG));
            }
            return Ok(Arc::new(empty_config(incarnation)));
        }
        let lookup = HourlyLifecycleLookupKey(bucket, incarnation);
        if let Some(cell) = self.hourly_lifecycle_cache.get(&lookup).await
            && let Some(config) = cell.get()
        {
            return Ok(Arc::clone(config));
        }
        let cache_key = (bucket.to_owned(), incarnation);
        // Invalidation detaches the OnceCell even when a reader is still
        // initializing it, so a read started before commit cannot republish it.
        let entry = self
            .hourly_lifecycle_cache
            .get_with(cache_key, async { Arc::new(OnceCell::new()) })
            .await;
        entry
            .get_or_try_init(|| async { read_config(self.object_store(), bucket, incarnation).await.map(Arc::new) })
            .await
            .cloned()
    }

    /// Reads an authorized bucket's hourly configuration without the foreground cache.
    ///
    /// # Errors
    /// Returns a bucket or storage error if the instance/configuration cannot be resolved.
    pub fn read_hourly_lifecycle_config<'a>(
        &'a self,
        bucket: &'a str,
        expected_incarnation: Uuid,
    ) -> BoxFuture<'a, Result<HourlyLifecycleConfiguration>> {
        Box::pin(async move {
            let store = self.object_store();
            // Follow the same lock order as configuration writes.
            let lifecycle_guard = store.acquire_bucket_lifecycle_read_lock(bucket).await?;
            let transaction_guard = await_bucket_namespace_operation(
                Some(&lifecycle_guard),
                bucket,
                "hourly lifecycle read transaction",
                acquire_metadata_transaction_guard(store.clone(), bucket, "hourly_lifecycle_read", rustfs_lock::LockType::Shared),
            )
            .await?;
            let incarnation = validate_bucket_metadata_guard_incarnation(
                self,
                bucket,
                Some(expected_incarnation),
                &lifecycle_guard,
                &transaction_guard,
            )
            .await?;
            await_bucket_namespace_operation(
                Some(&lifecycle_guard),
                bucket,
                "hourly lifecycle configuration read",
                await_bucket_namespace_operation(
                    Some(&transaction_guard),
                    bucket,
                    "hourly lifecycle configuration read",
                    read_config(store, bucket, incarnation),
                ),
            )
            .await
        })
    }
}

/// Replaces hourly rules for the bucket instance authorized by the request.
///
/// Takes the bucket lifecycle read fence, then the metadata transaction write
/// fence. Retains both across revision verification and the sidecar commit.
///
/// # Errors
/// Returns a precondition failure for an outdated bucket or revision, or an
/// error when validation, locking or durable persistence fails.
pub fn replace_hourly_lifecycle_config<'a>(
    store: &'a ECStore,
    bucket: &'a str,
    incarnation: Uuid,
    previous_revision: Uuid,
    expected_topology_generation: u64,
    update: HourlyLifecycleUpdate,
) -> BoxFuture<'a, Result<HourlyLifecycleConfiguration>> {
    replace_hourly_lifecycle_config_checked(
        store,
        bucket,
        incarnation,
        previous_revision,
        expected_topology_generation,
        update,
        None,
    )
}

struct AuthorizedUpdate<'a> {
    metadata: &'a BucketMetadata,
    attempt: Option<(Uuid, &'a WriteCommitGuard)>,
}

impl BucketSettingsSnapshot {
    /// Replace the hourly sidecar from the authorized bucket and revision.
    ///
    /// # Errors
    /// Returns `PreconditionFailed` if the bucket, policy, engine, topology, or
    /// sidecar revision has changed. Returns validation or storage errors otherwise.
    pub fn replace_hourly_lifecycle(
        &self,
        previous_revision: Uuid,
        expected_topology_generation: u64,
        update: HourlyLifecycleUpdate,
    ) -> BoxFuture<'_, Result<HourlyLifecycleConfiguration>> {
        self.replace_hourly_lifecycle_with_receipt(previous_revision, expected_topology_generation, update, None)
    }

    /// Use the server-generated revision from a durable admission receipt.
    /// Never take the new revision from the client or its request ID.
    ///
    /// # Errors
    /// In addition to the normal revision and authorization checks, rejects a
    /// lost admission lock, a nil revision, or reuse of the current revision.
    pub fn replace_hourly_lifecycle_with_receipt<'a>(
        &'a self,
        previous_revision: Uuid,
        expected_topology_generation: u64,
        update: HourlyLifecycleUpdate,
        attempt: Option<(Uuid, &'a WriteCommitGuard)>,
    ) -> BoxFuture<'a, Result<HourlyLifecycleConfiguration>> {
        Box::pin(async move {
            let expected = self.metadata().ok_or(Error::PreconditionFailed)?;
            replace_hourly_lifecycle_config_checked(
                &self.store,
                &self.bucket,
                expected.bucket_incarnation_id,
                previous_revision,
                expected_topology_generation,
                update,
                Some(AuthorizedUpdate {
                    metadata: expected,
                    attempt,
                }),
            )
            .await
        })
    }
}

fn replace_hourly_lifecycle_config_checked<'a>(
    store: &'a ECStore,
    bucket: &'a str,
    incarnation: Uuid,
    previous_revision: Uuid,
    expected_topology_generation: u64,
    update: HourlyLifecycleUpdate,
    expected: Option<AuthorizedUpdate<'a>>,
) -> BoxFuture<'a, Result<HourlyLifecycleConfiguration>> {
    Box::pin(async move {
        if crate::bucket::metadata::is_canonical_vector_storage_bucket_id(bucket) {
            return Err(crate::bucket::metadata::identity_config_error(
                "managed bucket configuration is immutable or unsupported",
            ));
        }
        // Match CreateBucket: keep the topology cutover gate outside the per-bucket locks.
        let topology_gate = store.ctx.bucket_topology_gate();
        let _topology = topology_gate.read().await;
        if store.topology_generation() != expected_topology_generation {
            return Err(Error::PreconditionFailed);
        }
        let metadata = require_bucket_metadata_sys_in(&store.ctx)?;
        let metadata_view = metadata.read().await.clone();
        if expected.is_some()
            && !metadata_view
                .object_store_if_live()
                .is_some_and(|owner| std::ptr::eq(store, owner.as_ref()))
        {
            return Err(Error::PreconditionFailed);
        }
        let (bm, _) = metadata_view.get_config(bucket).await?;
        if bm.bucket_kind()? == crate::storage_api_contracts::bucket::BucketKind::Vector {
            return Err(crate::bucket::metadata::identity_config_error(
                "managed bucket configuration is immutable or unsupported",
            ));
        }
        let guard = acquire_config_write_guard_for_incarnation(metadata, bucket, Some(incarnation)).await?;
        let attempt = expected.as_ref().and_then(|update| update.attempt);
        if let Some(expected) = expected {
            let BucketMetadataAuthority::Authoritative(current) = metadata_view
                .read_authoritative_metadata_from_disk_under_transaction_lock(bucket)
                .await?
            else {
                return Err(Error::PreconditionFailed);
            };
            if !BucketSettingsSnapshot::same_authorization_inputs(&current, expected.metadata) {
                return Err(Error::PreconditionFailed);
            }
            guard.ensure_valid(bucket)?;
        }
        let old = read_config(metadata_view.object_store(), bucket, incarnation).await?;
        if old.revision != previous_revision {
            return Err(Error::PreconditionFailed);
        }
        let revision = match attempt {
            Some((revision, lock)) => {
                if lock.is_lock_lost() || revision.is_nil() || revision == previous_revision || revision == incarnation {
                    return Err(Error::PreconditionFailed);
                }
                revision
            }
            None => Uuid::new_v4(),
        };
        let config = HourlyLifecycleConfiguration {
            version: update.version,
            revision,
            rules: update.rules,
        };
        config.validate().map_err(Error::other)?;
        let data = serde_json::to_vec(&config).map_err(Error::other)?;
        if data.len() > MAX_HOURLY_LIFECYCLE_CONFIG_BYTES {
            return Err(Error::InvalidArgument(
                bucket.to_owned(),
                HOURLY_LIFECYCLE_CONFIG_PREFIX.to_owned(),
                "hourly lifecycle configuration exceeds the storage limit".to_owned(),
            ));
        }
        guard.ensure_valid(bucket)?;
        let path = config_path(bucket, incarnation);
        let mut options = ObjectOptions {
            max_parity: true,
            ..Default::default()
        };
        options.add_namespace_lock_guard(&guard.lifecycle_guard);
        options.add_namespace_lock_guard(&guard.transaction_guard);
        if let Some((_, lock)) = attempt {
            options.write_completion = WriteCompletion::TailDrained;
            if let Some(signal) = lock.lock_lost_signal() {
                options.add_namespace_lock_lost_signal(signal);
            }
        }
        await_bucket_namespace_operation(
            Some(&guard.lifecycle_guard),
            bucket,
            "hourly lifecycle configuration write",
            await_bucket_namespace_operation(
                Some(&guard.transaction_guard),
                bucket,
                "hourly lifecycle configuration write",
                save_config_with_opts(metadata_view.object_store(), &path, data, &options),
            ),
        )
        .await?;
        metadata_view
            .hourly_lifecycle_cache
            .invalidate(&(bucket.to_owned(), incarnation))
            .await;
        Ok(config)
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    #[test]
    fn hourly_lifecycle_sidecars_are_isolated_by_bucket_instance() {
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        assert_ne!(config_path("cache", first), config_path("cache", second));
        assert_eq!(empty_config(first).revision, first);
        assert_eq!(empty_config(second).revision, second);
    }

    #[tokio::test]
    async fn hourly_lifecycle_lookup_key_matches_owned_tuple_hash_and_cache_entry() {
        use std::hash::BuildHasher as _;
        let hasher = std::collections::hash_map::RandomState::new();
        let id = Uuid::new_v4();
        let owned = ("bench-bucket".to_owned(), id);
        let borrowed = HourlyLifecycleLookupKey("bench-bucket", id);
        assert_eq!(hasher.hash_one(&owned), hasher.hash_one(&borrowed));

        let cache: HourlyLifecycleCache = moka::future::Cache::new(16);
        let cell = Arc::new(OnceCell::new());
        let expected = Arc::new(empty_config(id));
        cell.set(Arc::clone(&expected)).expect("set cell");
        cache.insert(owned, cell).await;

        let hit = cache.get(&borrowed).await.and_then(|c| c.get().cloned());
        assert!(hit.is_some_and(|cfg| Arc::ptr_eq(&cfg, &expected)));
        assert!(cache.get(&HourlyLifecycleLookupKey("other-bucket", id)).await.is_none());
        assert!(
            cache
                .get(&HourlyLifecycleLookupKey("bench-bucket", Uuid::new_v4()))
                .await
                .is_none()
        );
    }

    #[tokio::test]
    #[serial_test::serial(storage_class_env)]
    async fn hourly_lifecycle_sidecar_preserves_independent_standard_updates() {
        use super::super::init_bucket_metadata_sys;
        use super::super::test_support::isolated_store_over_temp_disks;
        use crate::bucket::metadata::BUCKET_LIFECYCLE_CONFIG;
        use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};

        let (_drives, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = format!("cache-{}", Uuid::new_v4());
        store
            .make_bucket(&bucket, &MakeBucketOptions::default())
            .await
            .expect("create bucket");
        let incarnation = store.bucket_incarnation_id(&bucket).await.expect("incarnation");
        let metadata = store.instance_bucket_metadata_sys().await.expect("bucket metadata system");
        let initial = metadata
            .get_hourly_lifecycle_config(&bucket)
            .await
            .expect("cached initial configuration");
        assert_eq!(initial.revision, incarnation);
        let update: HourlyLifecycleUpdate = serde_json::from_str(
            r#"{"version":1,"rules":[{"id":"cache","status":"Enabled","hours":6,"filter":{"prefix":"cache/"}}]}"#,
        )
        .expect("hourly rule");
        let active = replace_hourly_lifecycle_config(
            &store,
            &bucket,
            incarnation,
            initial.revision,
            store.topology_generation(),
            update.clone(),
        )
        .await
        .expect("persist hourly rule");
        let cached = metadata.get_hourly_lifecycle_config(&bucket).await.expect("refreshed cache");
        assert_eq!(*cached, active);
        let losing =
            replace_hourly_lifecycle_config(&store, &bucket, incarnation, initial.revision, store.topology_generation(), update)
                .await;
        assert!(matches!(losing, Err(Error::PreconditionFailed)));

        let standard = br#"<LifecycleConfiguration><Rule><ID>daily</ID><Status>Enabled</Status><Filter><Prefix>daily/</Prefix></Filter><Expiration><Days>1</Days></Expiration></Rule></LifecycleConfiguration>"#;
        let before = BucketSettingsSnapshot::read(store.clone(), &bucket)
            .await
            .expect("read empty standard configuration");
        store
            .update_bucket_metadata_config(&bucket, BUCKET_LIFECYCLE_CONFIG, standard.to_vec())
            .await
            .expect("persist ordinary S3 metadata write");
        assert!(matches!(
            before.replace_standard_lifecycle(Vec::new()).await,
            Err(Error::PreconditionFailed)
        ));
        assert_eq!(
            metadata
                .read_hourly_lifecycle_config(&bucket, incarnation)
                .await
                .expect("hourly configuration"),
            active
        );
        assert_eq!(
            metadata
                .get_lifecycle_config(&bucket)
                .await
                .expect("standard configuration")
                .0
                .rules
                .len(),
            1
        );
        let current = BucketSettingsSnapshot::read(store, &bucket)
            .await
            .expect("read current standard configuration");
        current
            .replace_standard_lifecycle(Vec::new())
            .await
            .expect("conditionally clear standard configuration");
        assert!(matches!(metadata.get_lifecycle_config(&bucket).await, Err(Error::ConfigNotFound)));
        assert_eq!(
            metadata
                .read_hourly_lifecycle_config(&bucket, incarnation)
                .await
                .expect("read untouched hourly configuration"),
            active
        );
        assert!(matches!(
            current
                .replace_hourly_lifecycle(
                    initial.revision,
                    current.store.topology_generation(),
                    HourlyLifecycleUpdate {
                        version: 1,
                        rules: Vec::new()
                    },
                )
                .await,
            Err(Error::PreconditionFailed)
        ));
        let cleared = current
            .replace_hourly_lifecycle(
                active.revision,
                current.store.topology_generation(),
                HourlyLifecycleUpdate {
                    version: 1,
                    rules: Vec::new(),
                },
            )
            .await
            .expect("remove the last hourly rule");
        assert!(cleared.rules.is_empty());
        assert_ne!(cleared.revision, active.revision);

        let revision = Uuid::new_v4();
        let expected = cleared.revision;
        let committed = crate::config::com::with_config_object_write_lock(
            current.store.clone(),
            format!("test-hourly/{revision}"),
            move |lock| async move {
                let generation = current.store.topology_generation();
                let update = HourlyLifecycleUpdate {
                    version: 1,
                    rules: active.rules,
                };
                for invalid in [Uuid::nil(), incarnation, expected] {
                    assert!(matches!(
                        current
                            .replace_hourly_lifecycle_with_receipt(expected, generation, update.clone(), Some((invalid, &lock)))
                            .await,
                        Err(Error::PreconditionFailed)
                    ));
                }
                current
                    .replace_hourly_lifecycle_with_receipt(expected, generation, update, Some((revision, &lock)))
                    .await
            },
        )
        .await
        .expect("receipt lock")
        .expect("persist admitted revision");
        assert_eq!(committed.revision, revision);
        assert_eq!(
            metadata
                .read_hourly_lifecycle_config(&bucket, incarnation)
                .await
                .expect("read persisted admission"),
            committed,
        );
    }

    #[tokio::test]
    async fn hourly_lifecycle_rejects_canonical_vector_storage_buckets() {
        use super::super::test_support::isolated_store_over_temp_disks;

        let (_drives, store) = isolated_store_over_temp_disks().await;
        let update: HourlyLifecycleUpdate = serde_json::from_str(
            r#"{"version":1,"rules":[{"id":"cache","status":"Enabled","hours":6,"filter":{"prefix":"cache/"}}]}"#,
        )
        .expect("hourly rule");
        let err = replace_hourly_lifecycle_config(
            &store,
            "rustfs-v-0123456789abcdef0123456789abcdef",
            Uuid::new_v4(),
            Uuid::new_v4(),
            store.topology_generation(),
            update,
        )
        .await
        .expect_err("canonical vector storage bucket must reject hourly lifecycle");
        assert!(err.to_string().contains("immutable or unsupported"), "got {err:?}");
    }

    proptest! {
        #[test]
        fn hourly_lifecycle_corrupt_sidecars_are_never_empty_rules(version in 2_u32..u32::MAX) {
            let bad = serde_json::json!({"version": version, "revision": Uuid::new_v4(), "rules": []});
            prop_assert!(decode_config(bad.to_string().as_bytes()).is_err());
        }
    }
}
