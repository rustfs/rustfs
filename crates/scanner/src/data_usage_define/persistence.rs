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

mod codec;
mod pages;
mod scan_load;

#[cfg(feature = "fuzzing")]
pub(crate) use pages::fuzz_usage_cache_pages;

use super::*;
use bytes::Bytes;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt};
use tokio_util::sync::CancellationToken;

// Keep the cache persistence state machine off caller polling frames in debug builds.
#[inline(never)]
fn box_save_future<'a, F>(
    make_future: impl FnOnce() -> F,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = F::Output> + Send + 'a>>
where
    F: std::future::Future + Send + 'a,
{
    Box::pin(make_future())
}

/// The bucket whose metadata prefix a cache and its pages are stored below.
#[derive(Clone, Debug)]
pub(super) struct CacheBucket {
    name: String,
    incarnation: Option<uuid::Uuid>,
}

impl CacheBucket {
    /// `None` for the set and cluster roots, which no bucket deletion removes.
    fn of(cache: &DataUsageCache, cache_name: &str) -> Option<Self> {
        let (bucket, _) = cache_name.split_once('/')?;
        Some(Self {
            name: bucket.to_string(),
            incarnation: cache.info.scan_identity.map(|identity| identity.bucket_incarnation),
        })
    }

    pub(super) async fn write_fence<S: ScannerConfigObjectDelete>(
        bucket: Option<&Self>,
        store: &S,
    ) -> StorageResult<Option<Arc<crate::BucketIncarnationFenceGuard>>> {
        let Some(bucket) = bucket else {
            return Ok(None);
        };
        #[cfg(test)]
        crate::scanner_io::tests::bucket_deletion_fence::before_fence(&bucket.name).await;
        store.bucket_metadata_write_fence(&bucket.name, bucket.incarnation).await
    }
}

/// Compare the stored body exactly without allocating a second copy of the cache.
pub(super) async fn cache_body_matches(reader: &mut (impl AsyncRead + Unpin), mut expected: &[u8]) -> std::io::Result<bool> {
    let mut buffer = vec![0; expected.len().clamp(1, 16 * 1024)];
    loop {
        // When the expected body ends, read at most one extra byte to verify EOF.
        let limit = buffer.len().min(expected.len().saturating_add(1));
        let read = reader.read(&mut buffer[..limit]).await?;
        if read == 0 {
            return Ok(expected.is_empty());
        }
        let Some(remaining) = expected.strip_prefix(&buffer[..read]) else {
            return Ok(false);
        };
        expected = remaining;
    }
}

#[derive(Debug)]
struct CachePublicationAdmissionUnavailable;

impl std::fmt::Display for CachePublicationAdmissionUnavailable {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str("scanner cache publication admission is unavailable")
    }
}

impl std::error::Error for CachePublicationAdmissionUnavailable {}

fn cache_publication_admission_unavailable() -> Error {
    Error::Io(std::io::Error::other(CachePublicationAdmissionUnavailable))
}

fn cache_publication_epoch_changed() -> Error {
    Error::other(SCANNER_PUBLICATION_EPOCH_CHANGED)
}

fn is_cache_publication_admission_unavailable(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::Io(io_error)
            if io_error
                .get_ref()
                .is_some_and(|source| source.downcast_ref::<CachePublicationAdmissionUnavailable>().is_some())
    )
}

fn is_cache_publication_epoch_changed(error: &StorageError) -> bool {
    matches!(
        error,
        StorageError::Io(io_error) if io_error.to_string() == SCANNER_PUBLICATION_EPOCH_CHANGED
    )
}

pub(super) enum DataUsageCacheLoadAttempt {
    Loaded {
        cache: Box<DataUsageCache>,
        revision: Option<DataUsageCacheRevision>,
    },
    Missing {
        revision: Option<DataUsageCacheRevision>,
    },
    Corrupt {
        revision: Option<DataUsageCacheRevision>,
    },
    Retryable(Error),
}

struct DataUsageCacheLoadResult {
    cache: DataUsageCache,
    main_revision: DataUsageCacheRevision,
    backup_revision: Option<DataUsageCacheRevision>,
    damaged_pages: DamagedPages,
    loaded_from_main: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DataUsageCacheLoadState {
    Loaded,
    Missing,
    Corrupt,
    Retryable,
}

impl DataUsageCacheLoadAttempt {
    fn revision(&self) -> Option<DataUsageCacheRevision> {
        match self {
            Self::Loaded { revision, .. } | Self::Missing { revision } | Self::Corrupt { revision } => revision.clone(),
            Self::Retryable(_) => None,
        }
    }
}

impl DataUsageCacheRevisions {
    #[cfg(test)]
    pub(crate) fn has_backup(&self) -> bool {
        self.backup.is_some()
    }

    pub(crate) async fn refresh_unknown_backup<S: ScannerObjectIO>(&mut self, store: Arc<S>, name: &str) {
        if self.backup.is_none() {
            if self
                .backup_retry_not_before
                .is_some_and(|not_before| Instant::now() < not_before)
            {
                return;
            }
            self.backup_retry_not_before = None;
            self.backup = DataUsageCache::backup_revision(store, name).await;
        }
    }

    pub(crate) async fn matches_current_for_resume<S: ScannerObjectIO>(&self, store: Arc<S>, name: &str) -> StorageResult<bool> {
        let main = DataUsageCache::main_revision(store.clone(), name).await?;
        // A baseline decoded from backup always has its revision. An unknown
        // backup cannot invalidate the walk or supply a new CAS token here.
        Ok(self.main == main && (self.backup.is_none() || self.backup == DataUsageCache::backup_revision(store, name).await))
    }
}

// Data usage paths (computed at runtime)

impl DataUsageCache {
    /// Only backend errors are returned as errors.
    /// The loader is optimistic and has no locking, but tries 5 times before giving up.
    /// If the object is not found, a nil error with empty data usage cache is returned.
    pub async fn load<S: ScannerObjectIO>(&mut self, store: Arc<S>, name: &str) -> StorageResult<()> {
        let loaded = Self::load_cache(store, name).await?;
        *self = loaded.cache;
        Ok(())
    }

    pub(crate) async fn load_with_revisions<S: ScannerObjectIO>(
        &mut self,
        store: Arc<S>,
        name: &str,
    ) -> StorageResult<DataUsageCacheRevisions> {
        self.load_with_baseline_revisions(store, name)
            .await
            .map(|baseline| baseline.revisions)
    }

    /// Loads cache revisions with provenance for unchanged-primary backup reconciliation.
    /// Missing or rebuilt caches and a decoded backup do not establish a decoded primary.
    pub(crate) async fn load_with_baseline_revisions<S: ScannerObjectIO>(
        &mut self,
        store: Arc<S>,
        name: &str,
    ) -> StorageResult<DataUsageCacheBaselineRevisions> {
        let loaded = Self::load_cache(store.clone(), name).await?;
        let backup = match loaded.backup_revision {
            Some(revision) => Some(revision),
            None => Self::backup_revision(store, name).await,
        };
        let main = loaded.main_revision;
        *self = loaded.cache;

        Ok(DataUsageCacheBaselineRevisions {
            revisions: DataUsageCacheRevisions {
                main,
                backup,
                damaged_pages: loaded.damaged_pages,
                verified_backup_pages: VerifiedBackupPages::default(),
                backup_retry_not_before: None,
            },
            loaded_from_main: loaded.loaded_from_main,
        })
    }

    async fn backup_revision<S: ScannerObjectIO>(store: Arc<S>, name: &str) -> Option<DataUsageCacheRevision> {
        let backup_name = format!("{name}.bkp");
        let backup_path = path_join_buf(&[BUCKET_META_PREFIX, &backup_name]);
        match read_config_revision(store, &backup_path).await {
            Ok(revision) => Some(revision),
            Err(err) => {
                counter!(METRIC_CACHE_BACKUP_REVISION_FAILURE_TOTAL).increment(1);
                debug!(
                    target: "rustfs::scanner::data_usage",
                    event = EVENT_SCANNER_CACHE_LOAD_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_CACHE,
                    cache_name = %name,
                    backup_path = %backup_path,
                    state = "backup_revision_unavailable",
                    error = %err,
                    "Scanner cache backup revision lookup failed"
                );
                None
            }
        }
    }

    async fn main_revision<S: ScannerObjectIO>(store: Arc<S>, name: &str) -> StorageResult<DataUsageCacheRevision> {
        let main_path = path_join_buf(&[BUCKET_META_PREFIX, name]);
        read_config_revision(store, &main_path).await
    }

    #[cfg(test)]
    pub(crate) async fn read_revisions<S: ScannerObjectIO>(store: Arc<S>, name: &str) -> StorageResult<DataUsageCacheRevisions> {
        let main = Self::main_revision(store.clone(), name).await?;
        let backup = Self::backup_revision(store, name).await;
        Ok(DataUsageCacheRevisions {
            main,
            backup,
            damaged_pages: DamagedPages::default(),
            verified_backup_pages: VerifiedBackupPages::default(),
            backup_retry_not_before: None,
        })
    }

    async fn load_cache<S: ScannerObjectIO>(store: Arc<S>, name: &str) -> StorageResult<DataUsageCacheLoadResult> {
        let mut last_retryable = None;

        for attempt in 0..5 {
            let main_attempt = Self::try_load_inner(store.clone(), name, Duration::from_secs(60)).await?;
            let main_revision = main_attempt.revision();
            let main_state = match main_attempt {
                DataUsageCacheLoadAttempt::Loaded {
                    cache,
                    revision: Some(main_revision),
                } => {
                    // Legacy-location fallback carries Missing for the primary path.
                    let loaded_from_main = matches!(&main_revision, DataUsageCacheRevision::Etag(_));
                    return Ok(DataUsageCacheLoadResult {
                        cache: *cache,
                        main_revision,
                        backup_revision: None,
                        damaged_pages: DamagedPages::default(),
                        loaded_from_main,
                    });
                }
                DataUsageCacheLoadAttempt::Loaded { revision: None, .. } => {
                    last_retryable = Some(Error::other(format!("scanner cache object has no revision: {name}")));
                    DataUsageCacheLoadState::Retryable
                }
                DataUsageCacheLoadAttempt::Missing { .. } => DataUsageCacheLoadState::Missing,
                DataUsageCacheLoadAttempt::Corrupt { .. } => DataUsageCacheLoadState::Corrupt,
                DataUsageCacheLoadAttempt::Retryable(err) => {
                    last_retryable = Some(err);
                    DataUsageCacheLoadState::Retryable
                }
            };
            if main_state == DataUsageCacheLoadState::Retryable {
                if attempt < 4 {
                    let sleep_ms: u64 = rand::random::<u64>() % 1000;
                    sleep(Duration::from_millis(sleep_ms)).await;
                }
                continue;
            }

            let backup_name = format!("{name}.bkp");
            let backup_attempt = Self::try_load_inner(store.clone(), &backup_name, Duration::from_secs(30)).await?;
            let backup_revision = backup_attempt.revision();
            if backup_revision.is_some()
                && let Some(DataUsageCacheRevision::Etag(etag)) = &main_revision
            {
                scan_load::PendingBackup::finish(&store, name, etag);
            }
            let backup_state = match backup_attempt {
                DataUsageCacheLoadAttempt::Loaded {
                    cache,
                    revision: Some(backup_revision),
                } => {
                    if matches!(main_state, DataUsageCacheLoadState::Missing | DataUsageCacheLoadState::Corrupt) {
                        let main_revision = main_revision.ok_or_else(|| {
                            Error::other(format!("scanner cache main revision is unavailable while loading backup: {name}"))
                        })?;
                        return Ok(DataUsageCacheLoadResult {
                            cache: *cache,
                            main_revision,
                            backup_revision: Some(backup_revision),
                            damaged_pages: DamagedPages {
                                main: main_state == DataUsageCacheLoadState::Corrupt,
                                backup: false,
                            },
                            loaded_from_main: false,
                        });
                    }
                    DataUsageCacheLoadState::Loaded
                }
                DataUsageCacheLoadAttempt::Loaded { revision: None, .. } => {
                    last_retryable = Some(Error::other(format!("scanner cache backup object has no revision: {backup_name}")));
                    DataUsageCacheLoadState::Retryable
                }
                DataUsageCacheLoadAttempt::Missing { .. } => DataUsageCacheLoadState::Missing,
                DataUsageCacheLoadAttempt::Corrupt { .. } => DataUsageCacheLoadState::Corrupt,
                DataUsageCacheLoadAttempt::Retryable(err) => {
                    last_retryable = Some(err);
                    DataUsageCacheLoadState::Retryable
                }
            };

            match (main_state, backup_state) {
                (DataUsageCacheLoadState::Missing, DataUsageCacheLoadState::Missing) => {
                    return Ok(DataUsageCacheLoadResult {
                        cache: DataUsageCache::default(),
                        main_revision: main_revision
                            .ok_or_else(|| Error::other(format!("scanner cache missing state has no revision: {name}")))?,
                        backup_revision,
                        damaged_pages: DamagedPages {
                            main: main_state == DataUsageCacheLoadState::Corrupt,
                            backup: backup_state == DataUsageCacheLoadState::Corrupt,
                        },
                        loaded_from_main: false,
                    });
                }
                (DataUsageCacheLoadState::Corrupt, DataUsageCacheLoadState::Missing)
                | (DataUsageCacheLoadState::Missing, DataUsageCacheLoadState::Corrupt)
                | (DataUsageCacheLoadState::Corrupt, DataUsageCacheLoadState::Corrupt) => {
                    warn!(
                        target: "rustfs::scanner::data_usage",
                        event = EVENT_SCANNER_CACHE_LOAD_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_CACHE,
                        cache_name = %name,
                        state = "corrupt_cache_rebuild",
                        "Scanner cache is corrupt and will be rebuilt"
                    );
                    return Ok(DataUsageCacheLoadResult {
                        cache: DataUsageCache::default(),
                        main_revision: main_revision
                            .ok_or_else(|| Error::other(format!("scanner cache corrupt state has no revision: {name}")))?,
                        backup_revision,
                        damaged_pages: DamagedPages {
                            main: main_state == DataUsageCacheLoadState::Corrupt,
                            backup: backup_state == DataUsageCacheLoadState::Corrupt,
                        },
                        loaded_from_main: false,
                    });
                }
                _ => {}
            }

            if attempt < 4 {
                let sleep_ms: u64 = rand::random::<u64>() % 1000;
                sleep(Duration::from_millis(sleep_ms)).await;
            }
        }

        warn!(
            target: "rustfs::scanner::data_usage",
            event = EVENT_SCANNER_CACHE_LOAD_STATE,
            component = LOG_COMPONENT_SCANNER,
            subsystem = LOG_SUBSYSTEM_CACHE,
            cache_name = %name,
            retries = 5,
            state = "max_retries_reached",
            "Scanner cache load reached retry limit"
        );
        Err(last_retryable.unwrap_or_else(|| Error::other(format!("scanner cache could not be loaded: {name}"))))
    }

    pub(super) async fn try_load_inner<S: ScannerObjectIO>(
        store: Arc<S>,
        load_name: &str,
        timeout_duration: Duration,
    ) -> StorageResult<DataUsageCacheLoadAttempt> {
        // Abandon if more than time.Minute, so we don't hold up scanner.
        // drive timeout by default is 2 minutes, we do not need to wait longer.
        let load_fut = async {
            // First try: RUSTFS_META_BUCKET + BUCKET_META_PREFIX/name
            let path = path_join_buf(&[BUCKET_META_PREFIX, load_name]);
            match store
                .get_object_reader(
                    RUSTFS_META_BUCKET,
                    &path,
                    None,
                    HeaderMap::new(),
                    &ObjectOptions {
                        no_lock: true,
                        ..Default::default()
                    },
                )
                .await
            {
                Ok(mut reader) => {
                    let revision = reader
                        .object_info
                        .etag
                        .as_ref()
                        .filter(|etag| !etag.is_empty())
                        .cloned()
                        .map(DataUsageCacheRevision::Etag);
                    if let Some(DataUsageCacheRevision::Etag(etag)) = &revision
                        && scan_load::PendingBackup::needs_backup(&store, load_name, etag)
                    {
                        return Ok((None, revision, true));
                    }
                    match reader.read_all().await {
                        Ok(data) => {
                            let manifest = pages::is_manifest(&data);
                            match Box::pin(pages::decode(store.clone(), load_name, data)).await {
                                Ok(cache) => Ok((Some(cache), revision, false)),
                                Err(err)
                                    if matches!(err, StorageError::Io(ref io) if io.kind() == std::io::ErrorKind::InvalidData)
                                        || matches!(err, StorageError::FileNotFound | StorageError::ObjectNotFound(..))
                                        || (manifest && pages::unreadable_page(&err)) =>
                                {
                                    // A concurrent manifest commit can retire the generation
                                    // we were reading. Retry the current root before treating
                                    // missing pages as corruption or falling back to a backup.
                                    if manifest {
                                        if Some(read_config_revision(store.clone(), &path).await?) != revision {
                                            return Err(StorageError::PreconditionFailed);
                                        }
                                        if !load_name.ends_with(".bkp")
                                            && let Some(DataUsageCacheRevision::Etag(etag)) = &revision
                                        {
                                            scan_load::PendingBackup::begin(&store, load_name, etag);
                                        }
                                    }
                                    Ok((None, revision, true))
                                }
                                Err(err) => Err(err),
                            }
                        }
                        Err(e) => {
                            // Read error
                            Err(e)
                        }
                    }
                }
                Err(err) => {
                    match err {
                        Error::FileNotFound | Error::VolumeNotFound | Error::ObjectNotFound(_, _) | Error::BucketNotFound(_) => {
                            // Try second location: DATA_USAGE_BUCKET/name
                            match store
                                .get_object_reader(
                                    &DATA_USAGE_BUCKET,
                                    load_name,
                                    None,
                                    HeaderMap::new(),
                                    &ObjectOptions {
                                        no_lock: true,
                                        ..Default::default()
                                    },
                                )
                                .await
                            {
                                Ok(mut reader) => match reader.read_all().await {
                                    Ok(data) => match pages::decode_inline(data).await {
                                        Ok(cache) => Ok((Some(cache), Some(DataUsageCacheRevision::Missing), false)),
                                        Err(StorageError::Io(ref io)) if io.kind() == std::io::ErrorKind::InvalidData => {
                                            Ok((None, Some(DataUsageCacheRevision::Missing), true))
                                        }
                                        Err(err) => Err(err),
                                    },
                                    Err(e) => Err(e),
                                },
                                Err(inner_err) => match inner_err {
                                    Error::FileNotFound
                                    | Error::VolumeNotFound
                                    | Error::ObjectNotFound(_, _)
                                    | Error::BucketNotFound(_) => {
                                        // Object not found in both locations
                                        Ok((None, Some(DataUsageCacheRevision::Missing), false))
                                    }
                                    Error::ErasureReadQuorum => {
                                        // InsufficientReadQuorum - retry
                                        Err(Error::ErasureReadQuorum)
                                    }
                                    _ => {
                                        // Other storage errors - retry
                                        if matches!(
                                            inner_err,
                                            Error::FaultyDisk | Error::DiskFull | Error::StorageFull | Error::SlowDown
                                        ) {
                                            return Err(inner_err);
                                        }
                                        Err(inner_err)
                                    }
                                },
                            }
                        }
                        Error::ErasureReadQuorum => {
                            // InsufficientReadQuorum - retry
                            Err(Error::ErasureReadQuorum)
                        }
                        _ => {
                            // Other storage errors - retry
                            if matches!(err, Error::FaultyDisk | Error::DiskFull | Error::StorageFull | Error::SlowDown) {
                                return Err(err);
                            }
                            Err(err)
                        }
                    }
                }
            }
        };

        #[cfg(feature = "diagnostic-read-version-caller")]
        let load_fut = crate::storage_api::ecstore_diagnostic::with_read_version_entry(
            crate::storage_api::ecstore_diagnostic::ReadVersionEntrySource::DataUsageCacheRead,
            async {
                crate::storage_api::ecstore_diagnostic::observe_read_version_context_boundary(
                    crate::storage_api::ecstore_diagnostic::ReadVersionContextBoundary::ScannerCacheLoad,
                );
                load_fut.await
            },
        );

        match timeout(timeout_duration, load_fut).await {
            Ok(Ok((Some(cache), revision, _))) => Ok(DataUsageCacheLoadAttempt::Loaded {
                cache: Box::new(cache),
                revision,
            }),
            Ok(Ok((None, revision, true))) => Ok(DataUsageCacheLoadAttempt::Corrupt { revision }),
            Ok(Ok((None, revision, false))) => Ok(DataUsageCacheLoadAttempt::Missing { revision }),
            Ok(Err(err)) => Ok(DataUsageCacheLoadAttempt::Retryable(err)),
            Err(_) => Ok(DataUsageCacheLoadAttempt::Retryable(Error::other("scanner cache load timed out"))),
        }
    }

    pub(super) fn cache_save_timeout() -> Duration {
        crate::runtime_config::scanner_cache_save_timeout()
    }

    pub(crate) fn publication_timeout() -> Duration {
        // Aggregate statistics publication must fit its lease window rather
        // than inherit the longer checkpoint save/reconciliation allowance.
        let timeout_duration = Self::cache_save_timeout();
        timeout_duration
            .saturating_mul(DATA_USAGE_CACHE_SAVE_RETRIES + 1)
            .saturating_add(DATA_USAGE_CACHE_SAVE_RETRY_BACKOFF_MAX)
            .saturating_add(Self::backup_cache_save_timeout(timeout_duration, Duration::ZERO))
            .saturating_add(DATA_USAGE_CACHE_PERSISTENCE_MARGIN)
    }

    pub(crate) fn persistence_timeout() -> Duration {
        // Each save attempt can be followed by a full read-after-error
        // reconciliation attempt, including the best-effort backup.
        Self::cache_save_timeout()
            .saturating_mul(DATA_USAGE_CACHE_SAVE_RETRIES + DATA_USAGE_CACHE_BACKUP_SAVE_RETRIES + 2)
            .saturating_mul(2)
            .saturating_add(DATA_USAGE_CACHE_SAVE_RETRY_BACKOFF_MAX)
            .saturating_add(DATA_USAGE_CACHE_RECONCILE_BACKOFF_MAX)
            .saturating_add(DATA_USAGE_CACHE_PERSISTENCE_MARGIN)
    }

    fn backup_cache_save_timeout(timeout_duration: Duration, primary_elapsed: Duration) -> Duration {
        // Both copies write and verify the same body. Allow headroom over the
        // observed primary cost without exceeding the configured attempt cap;
        // fast checkpoints keep the short best-effort budget and zero retries.
        primary_elapsed
            .saturating_mul(2)
            .max(Duration::from_secs(DATA_USAGE_CACHE_BACKUP_SAVE_TIMEOUT_SECS_BASE))
            .min(timeout_duration)
    }

    fn record_save_attempt(path_type: &'static str, result: &'static str, duration: Duration) {
        histogram!(METRIC_CACHE_SAVE_DURATION_SECONDS, "cache" => path_type).record(duration.as_secs_f64());
        counter!(
            METRIC_CACHE_SAVE_ATTEMPT_TOTAL,
            "cache" => path_type,
            "result" => result
        )
        .increment(1);
        if result == "timeout" {
            counter!(METRIC_CACHE_SAVE_TIMEOUT_TOTAL, "cache" => path_type).increment(1);
        }
    }

    fn should_retry_save_error(err: &StorageError) -> bool {
        // Usage-cache files are best-effort scanner checkpoints. Retrying namespace
        // lock failures immediately only adds more lock traffic to the same hot object.
        if is_cache_publication_admission_unavailable(err) {
            return false;
        }
        if is_cache_publication_epoch_changed(err) {
            return false;
        }
        if matches!(err, StorageError::Io(error) if error.kind() == std::io::ErrorKind::Interrupted) {
            return false;
        }
        !matches!(
            err,
            StorageError::Lock(_)
                | StorageError::NamespaceLockQuorumUnavailable { .. }
                | StorageError::PreconditionFailed
                | StorageError::ObjectNotFound(_, _)
                | StorageError::BucketNotFound(_)
        )
    }

    pub(super) async fn retry_save_op<F, Fut, T>(
        path_type: &'static str,
        timeout_duration: Duration,
        max_retries: u32,
        mut save_op: F,
    ) -> StorageResult<T>
    where
        F: FnMut() -> Fut,
        Fut: Future<Output = StorageResult<T>>,
    {
        let mut last_err: Option<StorageError> = None;

        for attempt in 0..=max_retries {
            let attempt_start = Instant::now();
            let timeout_res = timeout(timeout_duration, save_op()).await;
            let duration = attempt_start.elapsed();

            match timeout_res {
                Ok(Ok(value)) => {
                    Self::record_save_attempt(path_type, "success", duration);
                    return Ok(value);
                }
                Err(e) => {
                    Self::record_save_attempt(path_type, "timeout", duration);
                    last_err = Some(StorageError::other(format!("{e} after {timeout_duration:?}")));
                }
                Ok(Err(e)) => {
                    let should_retry = Self::should_retry_save_error(&e);
                    Self::record_save_attempt(path_type, if should_retry { "error" } else { "lock_error" }, duration);
                    last_err = Some(e);
                    if !should_retry {
                        break;
                    }
                }
            }

            if last_err.is_some() && attempt < max_retries {
                counter!(METRIC_CACHE_SAVE_RETRY_TOTAL, "cache" => path_type).increment(1);
                let backoff_ms = 50_u64 * (1_u64 << attempt) + (rand::random::<u64>() % 100);
                sleep(Duration::from_millis(backoff_ms)).await;
            }
        }

        Err(last_err.unwrap_or_else(|| StorageError::other("Failed to save data usage cache".to_string())))
    }

    #[allow(clippy::too_many_arguments)]
    async fn save_path_with_retry<S: ScannerObjectIO + ScannerConfigObjectDelete>(
        store: Arc<S>,
        path: &str,
        buf: &Bytes,
        timeout_duration: Duration,
        max_retries: u32,
        revision: Option<DataUsageCacheRevision>,
        expected_epoch: Option<u64>,
        bucket: Option<&CacheBucket>,
    ) -> StorageResult<Option<DataUsageCacheRevision>> {
        Self::ensure_cache_save_metrics_registered();
        let path_type = Self::cache_path_type(path);
        let path = path.to_string();
        let sha256hex = (revision.is_some() && !buf.is_empty())
            .then(|| hex_simd::encode_to_string(Sha256::digest(buf), hex_simd::AsciiCase::Lower));

        let persist_started = Instant::now();
        let save_result = Self::retry_save_op(path_type, timeout_duration, max_retries, || {
            let store_clone = store.clone();
            let path_clone = path.clone();
            let buf_clone = buf.clone();
            let sha256hex = sha256hex.clone();
            let revision = revision.clone();
            async move {
                // Fence each attempt rather than the whole save: a bucket
                // deletion then waits for one commit, not for paging or backoff.
                let bucket_fence = CacheBucket::write_fence(bucket, store_clone.as_ref()).await?;
                let publication_admission = match expected_epoch {
                    Some(expected_epoch) => scanner_publication_admission_for_epoch(store_clone.clone(), expected_epoch).await,
                    None => store_clone.scanner_data_usage_publication_admission().await,
                };
                let Some(_publication_admission) = publication_admission else {
                    return Err(if expected_epoch.is_some() {
                        cache_publication_epoch_changed()
                    } else {
                        cache_publication_admission_unavailable()
                    });
                };
                // Count each admitted submission, not encoding, reconciliation,
                // or physical I/O performed below the save interface.
                counter!(METRIC_CACHE_SAVE_PAYLOAD_BYTES_TOTAL, "cache" => path_type)
                    .increment(u64::try_from(buf_clone.len()).unwrap_or(u64::MAX));
                if let Some(revision) = revision {
                    let committed = crate::save_bucket_metadata_with_preconditions(
                        store_clone,
                        &path_clone,
                        buf_clone,
                        sha256hex,
                        revision.preconditions(),
                        bucket_fence,
                    )
                    .await?;
                    Ok(DataUsageCacheRevision::from_etag(committed.etag))
                } else {
                    save_config(store_clone, &path_clone, buf_clone.to_vec()).await?;
                    Ok(None)
                }
            }
        })
        .await;
        histogram!("rustfs_scanner_cache_persist_attempt_seconds", "path_type" => path_type, "retry_result" => if save_result.is_ok() { "success" } else { "error" })
            .record(persist_started.elapsed().as_secs_f64());
        let save_err = match save_result {
            Ok(revision) => return Ok(revision),
            Err(error) => error,
        };

        // An epoch-specific admission failure is authoritative: reconciling
        // identical bytes cannot prove that this snapshot belongs to the
        // captured movement epoch. Do not turn that fence failure into a
        // successful stale publication.
        if is_cache_publication_epoch_changed(&save_err) || matches!(save_err, StorageError::BucketNotFound(_)) {
            return Err(save_err);
        }

        for attempt in 0..=max_retries {
            let reconcile = timeout(timeout_duration, async {
                let mut reader = store
                    .get_object_reader(
                        RUSTFS_META_BUCKET,
                        &path,
                        None,
                        HeaderMap::new(),
                        &ObjectOptions {
                            no_lock: true,
                            ..Default::default()
                        },
                    )
                    .await?;
                let matches = cache_body_matches(&mut reader, buf).await?;
                Ok::<_, StorageError>((matches, DataUsageCacheRevision::from_etag(reader.object_info.etag)))
            })
            .await;
            match reconcile {
                Ok(Ok((true, revision))) => {
                    Self::record_save_attempt(path_type, "reconciled", Duration::ZERO);
                    return Ok(revision);
                }
                Ok(Ok((false, _))) => break,
                _ => {}
            }
            if attempt < max_retries {
                sleep(Duration::from_millis(50_u64 * (u64::from(attempt) + 1))).await;
            }
        }

        Err(save_err)
    }

    pub async fn save<S: ScannerObjectIO + ScannerConfigObjectDelete>(&self, store: Arc<S>, name: &str) -> StorageResult<()> {
        self.save_encoded(store, name, None, None, self.encode_checkpoint(false)?, false)
            .await
            .map(drop)
    }

    #[cfg(test)]
    pub(crate) async fn save_with_revisions<S: ScannerObjectIO + ScannerConfigObjectDelete>(
        &self,
        store: Arc<S>,
        name: &str,
        revisions: &DataUsageCacheRevisions,
    ) -> StorageResult<()> {
        self.save_encoded(store, name, Some(revisions), None, self.encode_checkpoint(false)?, false)
            .await
            .map(drop)
    }

    fn cache_save_rpc_background_request() -> bool {
        crate::workload_admission::scanner_node_admission().is_some()
    }

    #[cfg(test)]
    pub(crate) async fn save_with_revisions_for_epoch<S: ScannerObjectIO + ScannerConfigObjectDelete>(
        &self,
        store: Arc<S>,
        name: &str,
        revisions: &DataUsageCacheRevisions,
        expected_epoch: u64,
        cancellation: CancellationToken,
    ) -> StorageResult<Option<DataUsageCacheRevisions>> {
        Arc::new(self.clone())
            .save_checkpoint_for_epoch(store, name, revisions, expected_epoch, cancellation)
            .await
    }

    #[cfg(test)]
    pub(crate) async fn save_final_with_revisions_for_epoch<S: ScannerObjectIO + ScannerConfigObjectDelete>(
        &self,
        store: Arc<S>,
        name: &str,
        revisions: &DataUsageCacheRevisions,
        expected_epoch: u64,
        cancellation: CancellationToken,
    ) -> StorageResult<Option<DataUsageCacheRevisions>> {
        Arc::new(self.clone())
            .save_final_checkpoint_for_epoch(store, name, revisions, expected_epoch, cancellation)
            .await
    }

    /// All epoch-fenced cache writes use background disk admission. Incremental
    /// checkpoints pass their scan token; finalization uses a fresh token so a
    /// spent scan budget can still persist progress within the save timeout.
    /// A successful save without a confirmed primary ETag cannot supply a new
    /// baseline for another write from the same walk.
    pub(crate) async fn save_checkpoint_for_epoch<S: ScannerObjectIO + ScannerConfigObjectDelete>(
        self: &Arc<Self>,
        store: Arc<S>,
        name: &str,
        revisions: &DataUsageCacheRevisions,
        expected_epoch: u64,
        cancellation: CancellationToken,
    ) -> StorageResult<Option<DataUsageCacheRevisions>> {
        self.save_checkpoint_for_epoch_inner(store, name, revisions, expected_epoch, cancellation, false)
            .await
    }

    /// Final (certified, partial, shutdown, or remote) checkpoint persistence.
    /// Commits primary durability first, then performs a cooldown-bypassed `.bkp`
    /// revision probe inside `save_encoded` (bounded by the backup budget) so a
    /// stalled `.bkp` stat can never delay or abort primary `.usage-cache.bin`
    /// persistence.
    pub(crate) async fn save_final_checkpoint_for_epoch<S: ScannerObjectIO + ScannerConfigObjectDelete>(
        self: &Arc<Self>,
        store: Arc<S>,
        name: &str,
        revisions: &DataUsageCacheRevisions,
        expected_epoch: u64,
        cancellation: CancellationToken,
    ) -> StorageResult<Option<DataUsageCacheRevisions>> {
        self.save_checkpoint_for_epoch_inner(store, name, revisions, expected_epoch, cancellation, true)
            .await
    }

    async fn save_checkpoint_for_epoch_inner<S: ScannerObjectIO + ScannerConfigObjectDelete>(
        self: &Arc<Self>,
        store: Arc<S>,
        name: &str,
        revisions: &DataUsageCacheRevisions,
        expected_epoch: u64,
        cancellation: CancellationToken,
        probe_unknown_backup: bool,
    ) -> StorageResult<Option<DataUsageCacheRevisions>> {
        let paged = pages::eligible(self, name);
        let input = self.clone();
        let encoded = tokio::select! {
            biased;
            _ = cancellation.cancelled() => return Err(StorageError::Io(std::io::Error::from(std::io::ErrorKind::Interrupted))),
            result = codec::run(move || input.encode_checkpoint(paged)) => result?,
        };
        crate::storage_api::ecstore_with_background_disk_io(
            cancellation,
            crate::storage_api::ecstore_with_rpc_background_request(
                Self::cache_save_rpc_background_request(),
                box_save_future(move || {
                    self.save_encoded(store, name, Some(revisions), Some(expected_epoch), encoded, probe_unknown_backup)
                }),
            ),
        )
        .await
    }

    fn encode_checkpoint(&self, paged: bool) -> StorageResult<(Option<pages::EncodedPages>, Bytes)> {
        let serialize_started = Instant::now();
        let encoded = if paged { Some(pages::encode(self)?) } else { None };
        let inline = if paged {
            Bytes::new()
        } else {
            let mut buf = Vec::new();
            self.serialize(&mut rmp_serde::Serializer::new(&mut buf))?;
            Bytes::from(buf)
        };
        counter!("rustfs_scanner_cache_serialized_bytes_total").increment(
            encoded
                .as_ref()
                .map_or_else(|| u64::try_from(inline.len()).unwrap_or(u64::MAX), pages::EncodedPages::length),
        );
        histogram!("rustfs_scanner_cache_serialize_seconds").record(serialize_started.elapsed().as_secs_f64());
        Ok((encoded, inline))
    }

    async fn save_encoded<S: ScannerObjectIO + ScannerConfigObjectDelete>(
        &self,
        store: Arc<S>,
        name: &str,
        revisions: Option<&DataUsageCacheRevisions>,
        expected_epoch: Option<u64>,
        (encoded, inline): (Option<pages::EncodedPages>, Bytes),
        probe_unknown_backup: bool,
    ) -> StorageResult<Option<DataUsageCacheRevisions>> {
        let timeout_duration = Self::cache_save_timeout();
        // Only an epoch-fenced save comes from a walk whose bucket can be gone by now.
        let bucket = expected_epoch.and_then(|_| CacheBucket::of(self, name));
        let bucket = bucket.as_ref();

        let primary_save_started = Instant::now();
        let (primary_buf, primary_retired) = match (&encoded, revisions, expected_epoch) {
            (Some(encoded), Some(revisions), Some(epoch)) => {
                Box::pin(pages::prepare(
                    self,
                    store.clone(),
                    name,
                    &revisions.main,
                    encoded,
                    epoch,
                    revisions.damaged_pages.main,
                    None,
                    bucket,
                ))
                .await?
            }
            _ => (inline.clone(), [None, None]),
        };
        let path = path_join_buf(&[BUCKET_META_PREFIX, name]);
        let display_progress = match timeout(Duration::from_secs(2), async {
            let input = if expected_epoch.is_some() && self.info.scan_identity.is_some() && self.info.name != DATA_USAGE_ROOT {
                match &encoded {
                    Some(encoded) => encoded.progress_input().await,
                    None => Some(vec![inline.clone()]),
                }
            } else {
                None
            };
            self.prepare_display_progress(store.clone(), expected_epoch, input).await
        })
        .await
        {
            Ok(prepared) => prepared,
            Err(_) => {
                rustfs_scanner_metrics::metrics::global_metrics().record_scanner_progress_prepare_timeout();
                None
            }
        };
        let main = Self::save_path_with_retry(
            store.clone(),
            &path,
            &primary_buf,
            timeout_duration,
            DATA_USAGE_CACHE_SAVE_RETRIES,
            revisions.map(|revisions| revisions.main.clone()),
            expected_epoch,
            bucket,
        )
        .await?;

        Self::persist_display_progress(store.clone(), display_progress, expected_epoch, bucket).await;
        pages::reclaim_retired(store.clone(), name, primary_retired, expected_epoch).await;
        let backup_name = format!("{name}.bkp");
        let backup_path = path_join_buf(&[BUCKET_META_PREFIX, &backup_name]);
        let backup_timeout_duration = Self::backup_cache_save_timeout(timeout_duration, primary_save_started.elapsed());
        let backup_revision = revisions.and_then(|revisions| revisions.backup.clone());
        let verified_backup_pages = revisions
            .map(|revisions| revisions.verified_backup_pages.clone())
            .unwrap_or_default();
        let mut committed = main.map(|main| DataUsageCacheRevisions {
            main,
            backup: None,
            damaged_pages: DamagedPages::default(),
            verified_backup_pages: verified_backup_pages.clone(),
            backup_retry_not_before: revisions.and_then(|revisions| revisions.backup_retry_not_before),
        });
        if revisions.is_some() && backup_revision.is_none() && !probe_unknown_backup {
            return Ok(committed);
        }
        let save_backup = async {
            let backup_revision = match backup_revision {
                Some(revision) => Some(revision),
                None if revisions.is_some() && probe_unknown_backup => match Self::backup_revision(store.clone(), name).await {
                    Some(revision) => Some(revision),
                    None => return Ok(None),
                },
                None => None,
            };
            let (backup_buf, retired) = match (&encoded, &backup_revision, expected_epoch) {
                (Some(encoded), Some(revision), Some(epoch)) => {
                    Box::pin(pages::prepare(
                        self,
                        store.clone(),
                        &backup_name,
                        revision,
                        encoded,
                        epoch,
                        revisions.is_some_and(|revisions| revisions.damaged_pages.backup),
                        Some(&verified_backup_pages),
                        bucket,
                    ))
                    .await?
                }
                _ => (inline, [None, None]),
            };
            let backup = Self::save_path_with_retry(
                store.clone(),
                &backup_path,
                &backup_buf,
                backup_timeout_duration,
                DATA_USAGE_CACHE_BACKUP_SAVE_RETRIES,
                backup_revision,
                expected_epoch,
                bucket,
            )
            .await?;
            pages::reclaim_retired(store, &backup_name, retired, expected_epoch).await;
            Ok::<_, StorageError>(backup)
        };
        let mut backup_timed_out = false;
        let backup_result = match timeout(backup_timeout_duration, save_backup).await {
            Ok(result) => result,
            Err(_) => {
                backup_timed_out = true;
                Err(StorageError::other("scanner cache backup save timed out"))
            }
        };
        match backup_result {
            Ok(backup) => {
                if let Some(committed) = &mut committed {
                    committed.backup = backup;
                    committed.backup_retry_not_before = None;
                }
            }
            // The bucket was deleted after the primary commit, and the primary with it.
            Err(e @ StorageError::BucketNotFound(_)) => return Err(e),
            Err(e) => {
                if backup_timed_out && let Some(committed) = &mut committed {
                    committed.backup_retry_not_before = Some(Instant::now() + Duration::from_secs(60));
                }
                warn!(
                    target: "rustfs::scanner::data_usage",
                    event = EVENT_SCANNER_CACHE_SAVE_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_CACHE,
                    cache_name = %name,
                    backup_path = %backup_path,
                    state = "backup_save_failed",
                    error = %e,
                    "Scanner cache backup save failed"
                );
                if is_cache_publication_admission_unavailable(&e) || is_cache_publication_epoch_changed(&e) {
                    return Err(e);
                }
            }
        }
        Ok(committed)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn backup_budget_tracks_cost_within_configured_cap() {
        for (cap, cost, expected) in [
            (Duration::ZERO, Duration::ZERO, Duration::ZERO),
            (Duration::from_secs(14), Duration::ZERO, Duration::from_secs(5)),
            (Duration::from_secs(14), Duration::from_millis(2499), Duration::from_secs(5)),
            (Duration::from_secs(14), Duration::from_millis(2500), Duration::from_secs(5)),
            (Duration::from_secs(14), Duration::from_millis(2501), Duration::from_millis(5002)),
            (Duration::from_secs(14), Duration::from_secs(6), Duration::from_secs(12)),
            (Duration::from_secs(14), Duration::from_secs(7), Duration::from_secs(14)),
            (Duration::from_secs(14), Duration::from_secs(60), Duration::from_secs(14)),
            (Duration::from_secs(2), Duration::from_secs(6), Duration::from_secs(2)),
            (Duration::MAX, Duration::MAX, Duration::MAX),
        ] {
            assert_eq!(
                DataUsageCache::backup_cache_save_timeout(cap, cost),
                expected,
                "cap={cap:?}, cost={cost:?}"
            );
        }
    }

    #[test]
    fn interrupted_checkpoint_admission_is_not_retried() {
        let error = StorageError::Io(std::io::Error::new(std::io::ErrorKind::Interrupted, "cancelled while queued"));
        assert!(
            !DataUsageCache::should_retry_save_error(&error),
            "a cancelled background admission must stop before retry backoff"
        );
    }

    #[tokio::test]
    async fn cache_save_rpc_background_flag_tracks_node_admission() {
        let _ = rustfs_credentials::set_global_rpc_secret("scanner-cache-save-rpc-bg-test-secret".to_string());

        assert!(!DataUsageCache::cache_save_rpc_background_request());
        let disabled_headers = crate::storage_api::ecstore_with_background_disk_io(
            CancellationToken::new(),
            crate::storage_api::ecstore_with_rpc_background_request(DataUsageCache::cache_save_rpc_background_request(), async {
                crate::storage_api::ecstore_gen_signature_headers("/rustfs/rpc/write?disk=a", &http::Method::PUT)
                    .expect("HTTP signature")
            }),
        )
        .await;
        assert!(
            !crate::storage_api::ecstore_rpc_background_admission(&disabled_headers).expect("parse disabled admission"),
            "cache saves must not emit x-rustfs-rpc-background when scanner_node_admission() is None"
        );

        let owner = rustfs_concurrency::adaptive::NodeAdmission::new(std::num::NonZeroU16::MIN);
        let enabled_headers = crate::workload_admission::TEST_SCANNER_NODE_ADMISSION
            .scope(owner, async {
                assert!(DataUsageCache::cache_save_rpc_background_request());
                crate::storage_api::ecstore_with_background_disk_io(
                    CancellationToken::new(),
                    crate::storage_api::ecstore_with_rpc_background_request(
                        DataUsageCache::cache_save_rpc_background_request(),
                        async {
                            crate::storage_api::ecstore_gen_signature_headers("/rustfs/rpc/write?disk=a", &http::Method::PUT)
                                .expect("HTTP signature")
                        },
                    ),
                )
                .await
            })
            .await;
        assert!(
            crate::storage_api::ecstore_rpc_background_admission(&enabled_headers).expect("parse enabled admission"),
            "cache saves should emit x-rustfs-rpc-background when scanner_node_admission() is Some"
        );
    }
}
