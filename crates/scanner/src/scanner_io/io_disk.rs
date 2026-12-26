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
use super::*;
/// ScannerIODisk implementation for Disk: get_size and the per-disk bucket scan.
use crate::data_usage_define::{MaintenanceUnavailable, clone_cache_value};
use crate::{DiskError, UNKNOWN_TIER};
use rustfs_scanner_metrics::scan_observation::ScannerMetadataReadOutcome;

///
/// Seed [`SizeSummary::tier_stats`] from the cached tier-name list.
///
/// Preserves the original no-tier shape: with no tiers configured the map
/// stays completely empty (STANDARD/RRS/UNKNOWN are not seeded either).
/// Otherwise the standard storage classes and one fixed unknown bucket are
/// seeded alongside every configured tier so per-object accounting never
/// inserts an untrusted metadata key.
pub(super) fn tier_stats_template(tier_names: &[String]) -> HashMap<String, TierStats> {
    let mut tier_stats = HashMap::with_capacity(tier_names.len() + 3);
    for tier_name in tier_names {
        if tier_name != UNKNOWN_TIER {
            tier_stats.insert(tier_name.clone(), TierStats::default());
        }
    }
    if !tier_stats.is_empty() {
        tier_stats.insert(storageclass::STANDARD.to_string(), TierStats::default());
        tier_stats.insert(storageclass::RRS.to_string(), TierStats::default());
        tier_stats.insert(UNKNOWN_TIER.to_string(), TierStats::default());
    }
    tier_stats
}

fn ensure_scanner_node_operation_active(cancellation: Option<&CancellationToken>) -> Result<()> {
    if cancellation.is_some_and(CancellationToken::is_cancelled) {
        return Err(std::io::Error::new(std::io::ErrorKind::Interrupted, "Scanner operation cancelled").into());
    }
    Ok(())
}

fn maintenance_config<T>(result: Result<T>, unavailable: &mut bool) -> Option<T> {
    *unavailable = !matches!(&result, Ok(_) | Err(Error::ConfigNotFound));
    result.ok()
}

#[cfg(test)]
#[test]
fn maintenance_config_distinguishes_missing_rules_from_read_failure() {
    let mut unavailable = true;
    assert_eq!(maintenance_config(Ok(7), &mut unavailable), Some(7));
    assert!(!unavailable, "a successful read clears the error state");
    assert_eq!(maintenance_config::<u8>(Err(Error::other("config read failed")), &mut unavailable), None);
    assert!(unavailable, "a read failure leaves policy coverage unverified");
    assert_eq!(maintenance_config::<u8>(Err(Error::ConfigNotFound), &mut unavailable), None);
    assert!(!unavailable, "absent configuration is known to have no rules");
}

#[async_trait::async_trait]
impl ScannerIODisk for Disk {
    async fn get_size(&self, item: ScannerItem) -> Result<SizeSummary> {
        self.get_size_with_tier_names(item, &runtime_tier_names().await).await
    }

    async fn get_size_with_tier_names(&self, mut item: ScannerItem, tier_names: &[String]) -> Result<SizeSummary> {
        let cancellation = crate::workload_admission::scanner_node_operation_cancellation();
        let done_object = Metrics::time(Metric::ScanObject);

        if !is_xl_meta_path(&item.path) {
            return Err(StorageError::IsNotRegular);
        }

        ensure_scanner_node_operation_active(cancellation.as_ref())?;
        let metadata_object_path = item.object_path();
        // Background metadata reads share per-drive admission behind foreground S3
        // bursts and scheduled capacity sampling; on 1,000,000+ object sweeps a
        // healthy drive can occasionally return a single 5s `DiskError::Timeout`.
        // Retry `Timeout` cooperatively a bounded number of times while the drive
        // remains healthy and uncancelled so one transient stall does not poison
        // `failed_objects` and prevent full-source bucket observation convergence.
        const MAX_TRANSIENT_METADATA_TIMEOUT_ATTEMPTS: usize = 4;
        let mut metadata_attempt = 0usize;
        let metadata_result = loop {
            metadata_attempt += 1;
            let attempt_result = crate::workload_admission::with_scanner_metadata_io(async {
                #[cfg(test)]
                super::tests::record_test_metadata_read_attempt(&item.bucket);
                #[cfg(test)]
                if super::tests::take_test_metadata_timeout_fault(&item.bucket) {
                    let read = global_metrics().start_scanner_metadata_read();
                    read.finish(ScannerMetadataReadOutcome::Error, 0);
                    return Err(DiskError::Timeout);
                }
                let read = global_metrics().start_scanner_metadata_read();
                let result = self.read_metadata(&item.bucket, &metadata_object_path).await;
                let (outcome, bytes) = match &result {
                    Ok(data) => (ScannerMetadataReadOutcome::Success, u64::try_from(data.len()).unwrap_or(u64::MAX)),
                    Err(e) if DiskError::is_err_object_not_found(e) || DiskError::is_err_version_not_found(e) => {
                        (ScannerMetadataReadOutcome::NotFound, 0)
                    }
                    Err(DiskError::Io(err)) if err.kind() == std::io::ErrorKind::Interrupted => {
                        (ScannerMetadataReadOutcome::Cancelled, 0)
                    }
                    Err(_) => (ScannerMetadataReadOutcome::Error, 0),
                };
                read.finish(outcome, bytes);
                result
            })
            .await;
            #[cfg(test)]
            let attempt_result = if super::tests::local_drive_recovery::after_metadata_read(&item.bucket).await {
                Err(DiskError::FaultyDisk)
            } else {
                attempt_result
            };
            if matches!(attempt_result, Err(DiskError::Timeout))
                && metadata_attempt < MAX_TRANSIENT_METADATA_TIMEOUT_ATTEMPTS
                && cancellation.as_ref().is_none_or(|token| !token.is_cancelled())
                && check_local_scanner_handle(self).is_ok()
                && !self.is_faulty()
            {
                let backoff = std::time::Duration::from_millis(25 * metadata_attempt as u64);
                #[cfg(test)]
                super::tests::on_test_metadata_timeout_backoff(&item.bucket).await;
                match cancellation.as_ref() {
                    Some(token) => {
                        tokio::select! {
                            biased;
                            _ = token.cancelled() => break attempt_result,
                            () = tokio::time::sleep(backoff) => {}
                        }
                    }
                    None => tokio::time::sleep(backoff).await,
                }
                if cancellation.as_ref().is_none_or(|token| !token.is_cancelled())
                    && check_local_scanner_handle(self).is_ok()
                    && !self.is_faulty()
                {
                    continue;
                }
            }
            break attempt_result;
        };
        ensure_scanner_node_operation_active(cancellation.as_ref())?;
        check_local_scanner_handle(self)?;
        let data = match metadata_result {
            Ok(data) => data,
            Err(e) if DiskError::is_err_object_not_found(&e) || DiskError::is_err_version_not_found(&e) => {
                return Err(StorageError::FileNotFound);
            }
            Err(e) => {
                let e = StorageError::from(e);
                if is_scanner_source_unavailable(&e)
                    || matches!(e, StorageError::FileCorrupt)
                    || matches!(&e, StorageError::Io(err) if err.kind() == std::io::ErrorKind::Interrupted)
                {
                    return Err(e);
                }
                return Err(scanner_metadata_transient_error(
                    format!("failed to read metadata: {e}"),
                    &item.bucket,
                    &metadata_object_path,
                ));
            }
        };

        item.transform_meta_dir();
        let object_path = item.object_path();

        // An unsupported format is a failed observation. Only corruption
        // identified by the metadata reader should enter the repair queue.
        let (meta, _) = FileMeta::load_with_borrowed_inline_data(&data)?;
        let fivs = meta.get_file_info_versions(item.bucket.as_str(), object_path.as_str(), false)?;

        // Single versioning lookup per object, shared with `apply_actions`
        // (which used to query it a second time). On failure keep the
        // historical fallback: default configuration (versioned = false) plus
        // the warn that `apply_actions` used to emit.
        ensure_scanner_node_operation_active(cancellation.as_ref())?;
        let versioning_result = BucketVersioningSys::get(&item.bucket).await;
        ensure_scanner_node_operation_active(cancellation.as_ref())?;
        let versioning_config = match versioning_result {
            Ok(versioning_config) => versioning_config,
            Err(_) => {
                warn!(
                    target: "rustfs::scanner::folder",
                    event = EVENT_SCANNER_LIFECYCLE_ACTION,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_LIFECYCLE,
                    bucket = %item.bucket,
                    state = "versioning_lookup_failed_defaulting",
                    "Scanner lifecycle action falling back to default bucket versioning"
                );
                VersioningConfiguration::default()
            }
        };
        let versioned = versioning_config.versioned(&object_path);

        let object_infos = fivs
            .versions
            .iter()
            .map(|v| ObjectInfo::from_file_info(v, item.bucket.as_str(), object_path.as_str(), versioned))
            .collect::<Vec<ObjectInfo>>();
        let free_version_infos = fivs
            .free_versions
            .iter()
            .map(|v| ObjectInfo::from_file_info(v, item.bucket.as_str(), object_path.as_str(), versioned))
            .collect::<Vec<ObjectInfo>>();

        // The caller supplies one registry snapshot for the whole folder scan;
        // seeding from it prevents a TTL refresh from mixing generations in a
        // single result.
        let mut size_summary = SizeSummary {
            tier_stats: tier_stats_template(tier_names),
            ..Default::default()
        };

        ensure_scanner_node_operation_active(cancellation.as_ref())?;
        let lock_config = object_lock_config_for_scanner_item(&item).await;
        ensure_scanner_node_operation_active(cancellation.as_ref())?;

        // Count every version this object contributes to the scan, independent
        // of any lifecycle configuration, so scan-coverage metrics stay honest
        // on clusters without ILM rules. Recorded before `apply_actions` moves
        // `object_infos`.
        global_metrics().record_scanner_versions_scanned(object_infos.len() as u64);

        // A caller-provided item or persisted usage cache cannot choose another set.
        item.heal_scope = crate::scanner_folder::scanner_disk_heal_scope(self);
        #[cfg(test)]
        let _ = crate::scanner_folder::observe_test_size_dispatch_boundary("apply_actions");
        item.apply_actions_cancellable(
            object_infos,
            lock_config,
            versioning_config,
            tier_names,
            &mut size_summary,
            cancellation.as_ref(),
        )
        .await;
        ensure_scanner_node_operation_active(cancellation.as_ref())?;

        if !free_version_infos.is_empty() {
            for oi in free_version_infos {
                ensure_scanner_node_operation_active(cancellation.as_ref())?;
                if ScannerItem::tier_is_known(&oi, tier_names) {
                    #[cfg(test)]
                    if crate::scanner_folder::observe_test_size_dispatch_boundary("free_version_dispatch") {
                        continue;
                    }
                    enqueue_runtime_free_version(oi, cancellation.as_ref()).await;
                }
            }
        }

        ensure_scanner_node_operation_active(cancellation.as_ref())?;
        done_object();

        Ok(size_summary)
    }

    #[tracing::instrument(level = "trace", skip(self, budget, updates, cache, set_disks, options), fields(scan_mode = ?options.scan_mode))]
    async fn nsscanner_disk(
        self: Arc<Self>,
        ctx: CancellationToken,
        budget: Arc<ScannerCycleBudget>,
        set_disks: Vec<Arc<Disk>>,
        cache: DataUsageCache,
        updates: Option<mpsc::Sender<DataUsageEntry>>,
        options: ScannerDiskScanOptions,
    ) -> Result<ScannerDiskScanOutcome> {
        let ScannerDiskScanOptions {
            scan_mode,
            prefix_scan_scope,
            checkpoint_tx,
            local_stop,
            set_drive_count,
        } = options;
        let local_stop = local_stop.unwrap_or_default();
        let retirement = self.local_retirement_token();
        // Only this attempt stops; cycle budgets and the leader fence remain owned by the caller.
        let ctx = ctx.child_token();
        if retirement.as_ref().is_some_and(CancellationToken::is_cancelled) {
            local_stop.stop(ScannerLocalStopReason::Retired, &ctx);
        }
        let done_drive = Metrics::time(Metric::ScanBucketDrive);
        let drive_start = std::time::Instant::now();
        let bucket = clone_cache_value(&cache.info.name);
        let disk_path = self.path().to_string_lossy().to_string();
        let source = match scan_mode {
            HealScanMode::Deep => rustfs_scanner_metrics::metrics::ScannerWorkSource::Bitrot,
            HealScanMode::Normal | HealScanMode::Unknown => rustfs_scanner_metrics::metrics::ScannerWorkSource::Usage,
        };
        global_metrics().record_scan_bucket_drive_start(source, &bucket, &disk_path);
        let mut failure_guard = BucketDriveFailureGuard::new(source, &bucket, &disk_path);
        let _guard = self.start_scan();

        let mut cache = cache;

        // The saved usage cache is not an authority for lifecycle, replication,
        // or Object Lock. Read the current policies before using cached coverage.
        let info = &mut cache.info;
        let mut unavailable = MaintenanceUnavailable::default();
        info.lifecycle = maintenance_config(
            crate::storage_api::ecstore_with_background_disk_io(ctx.clone(), get_lifecycle_config(&info.name)).await,
            &mut unavailable.lifecycle,
        )
        .and_then(|(config, _)| config.has_active_rules("").then(|| Arc::new(config)));

        info.hourly_lifecycle = maintenance_config(
            crate::storage_api::ecstore_with_background_disk_io(
                ctx.clone(),
                crate::storage_api::read_hourly_lifecycle_config(&info.name),
            )
            .await,
            &mut unavailable.hourly,
        )
        .filter(|config| config.has_active_rules(""));

        let replication_config = maintenance_config(
            crate::storage_api::ecstore_with_background_disk_io(ctx.clone(), get_replication_config(&info.name)).await,
            &mut unavailable.replication,
        )
        .map(|(config, _)| config)
        .filter(|config| config.has_active_rules("", true));
        info.replication = if let Some(config) = replication_config {
            match BucketTargetSys::get().list_bucket_targets(&info.name).await {
                Ok(targets) => Some(Arc::new(ReplicationConfig::new(Some(config), Some(targets)))),
                Err(_) => {
                    unavailable.replication = true;
                    None
                }
            }
        } else {
            None
        };

        cache.info.object_lock = match crate::storage_api::ecstore_with_background_disk_io(
            ctx.clone(),
            get_object_lock_config(&cache.info.name),
        )
        .await
        {
            Ok((object_lock_config, _)) if object_lock_config_enabled(&object_lock_config) => Some(Arc::new(object_lock_config)),
            _ => None,
        };

        // Prefix reuse never crosses semantic maintenance boundaries. A
        // lifecycle, replication, Object Lock, or erasure health walk can
        // make a clean data subtree require scanner-side work even without a
        // direct object mutation in the local journal. The folder scanner
        // separately rejects scopes in erasure mode.
        let prefix_scan_scope = (scan_mode == HealScanMode::Normal
            && cache.info.lifecycle.is_none()
            && cache.info.hourly_lifecycle.is_none()
            && cache.info.replication.is_none()
            && cache.info.object_lock.is_none())
        .then_some(prefix_scan_scope)
        .flatten();

        let result = crate::storage_api::ecstore_with_background_disk_io(ctx.clone(), async {
            let scan = scan_data_folder_scoped_with_set_width(
                ctx.clone(),
                budget,
                set_disks,
                set_drive_count,
                self.clone(),
                cache,
                updates,
                scan_mode,
                // Every walker of this local disk shares its background I/O budget.
                SCANNER_SLEEPER.for_disk(&self.path()),
                prefix_scan_scope,
                checkpoint_tx,
                Some(local_stop.clone()),
                unavailable,
            );
            tokio::pin!(scan);
            loop {
                tokio::select! {
                    result = &mut scan => break result,
                    _ = async {
                        match &retirement {
                            Some(token) => token.cancelled().await,
                            None => std::future::pending().await,
                        }
                    }, if local_stop.reason().is_none() => {
                        local_stop.stop(ScannerLocalStopReason::Retired, &ctx);
                    }
                }
            }
        })
        .await;

        #[cfg(test)]
        super::tests::local_drive_recovery::after_walk(&bucket, &self).await;
        if retirement.as_ref().is_some_and(CancellationToken::is_cancelled) {
            local_stop.stop(ScannerLocalStopReason::Retired, &ctx);
        }
        if let Some(reason) = local_stop.reason() {
            warn!(
                target: "rustfs::scanner::io",
                event = EVENT_SCANNER_DISK_BUCKET_STATE,
                component = LOG_COMPONENT_SCANNER,
                subsystem = LOG_SUBSYSTEM_IO,
                state = "local_drive_interrupted",
                bucket = %bucket,
                endpoint = %crate::storage_api::owner::EcstoreDiskAPI::endpoint(self.as_ref()),
                reason = reason.as_str(),
                "Scanner retained unfinished work after a local drive interruption"
            );
        }

        match result {
            Ok(mut data_usage_info) => {
                if local_stop.reason().is_some() {
                    retain_interrupted_local_cache(&mut data_usage_info);
                    done_drive();
                    emit_scan_bucket_drive_partial(source, &bucket, &disk_path, drive_start.elapsed());
                    failure_guard.mark_not_failed();
                    return Ok(ScannerDiskScanOutcome::Partial(data_usage_info));
                }
                done_drive();
                emit_scan_bucket_drive_complete(source, true, &bucket, &disk_path, drive_start.elapsed());
                data_usage_info.info.last_update = Some(SystemTime::now());
                failure_guard.mark_not_failed();
                Ok(ScannerDiskScanOutcome::Complete(data_usage_info))
            }
            Err(ScannerError::PartialCache(mut partial_cache)) => {
                if local_stop.reason().is_some() {
                    retain_interrupted_local_cache(&mut partial_cache);
                }
                done_drive();
                emit_scan_bucket_drive_partial(source, &bucket, &disk_path, drive_start.elapsed());
                partial_cache.info.last_update.get_or_insert_with(SystemTime::now);
                failure_guard.mark_not_failed();
                Ok(ScannerDiskScanOutcome::Partial(*partial_cache))
            }
            Err(ScannerError::NamespaceNotFoundCache(mut partial_cache)) => {
                done_drive();
                emit_scan_bucket_drive_partial(source, &bucket, &disk_path, drive_start.elapsed());
                partial_cache.info.last_update.get_or_insert_with(SystemTime::now);
                failure_guard.mark_not_failed();
                Ok(ScannerDiskScanOutcome::NamespaceNotFound(*partial_cache))
            }
            Err(e) => {
                if ctx.is_cancelled() {
                    emit_scan_bucket_drive_partial(source, &bucket, &disk_path, drive_start.elapsed());
                    failure_guard.mark_not_failed();
                } else {
                    done_drive();
                    emit_scan_bucket_drive_complete(source, false, &bucket, &disk_path, drive_start.elapsed());
                }
                match e {
                    ScannerError::SourceUnavailable(source) => Err(*source),
                    other => Err(StorageError::other(format!("Failed to scan data folder: {other}"))),
                }
            }
        }
    }
}
