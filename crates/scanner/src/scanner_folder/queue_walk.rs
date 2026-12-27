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

use super::folder_walk::{ChildAccounting, ChildOrigin, ChildRequest};
use super::*;

impl FolderScanner {
    #[inline(never)]
    pub(super) async fn next_queued_child(
        &mut self,
        ctx: &CancellationToken,
        frame: &mut FolderFrame,
        listing: &mut FolderListing,
    ) -> Result<Option<ChildRequest>, ScannerError> {
        let folder = &frame.folder;
        let this_hash = &frame.hash;
        let into = &mut frame.entry;
        let mut work = listing.dir_reader.as_mut().and_then(ScannerDirectory::work);
        loop {
            if let Some(work) = &mut work
                && let Some((name, linked)) = listing.acknowledge_previous.take()
            {
                work.gap |= self.coverage_gap;
                work.acknowledge(&name, linked, into.compacted);
            }
            if ctx.is_cancelled() {
                return Err(ScannerError::Other("Operation cancelled".to_string()));
            }
            let queued_folder = if let Some(work) = &mut work {
                let Some(name) = work.next_name() else {
                    return Ok(None);
                };
                let name = path_join_buf(&[&folder.name, &name]);
                let source = if !listing.force_compact && self.old_cache.find(&name).is_some() {
                    FolderScanSource::Existing
                } else {
                    FolderScanSource::New
                };
                let h = hash_path(&name);
                if source == FolderScanSource::Existing
                    && let Some(updates) = &mut self.usage_updates
                {
                    updates
                        .cache
                        .copy_with_children(&self.old_cache, &h, &Some(this_hash.clone()));
                }
                QueuedFolder {
                    folder: CachedFolder {
                        name,
                        parent: Some(this_hash.clone()),
                        object_heal_prob_div: folder.object_heal_prob_div,
                    },
                    source,
                }
            } else {
                let Some(queued) = listing.queued_folders.next() else { return Ok(None) };
                queued
            };
            let mut folder_item = queued_folder.folder;
            let h = hash_path(&folder_item.name);
            if work.is_some() {
                listing.acknowledge_previous = Some((folder_item.name.clone(), false));
            }
            if work.is_some()
                && queued_folder.source == FolderScanSource::Existing
                && self.can_reuse_scoped_child(folder, into, &folder_item.name, &h)
            {
                self.reuse_clean_root_child(&folder_item, &h, into);
                if let Some((_, linked)) = &mut listing.acknowledge_previous {
                    *linked = true;
                }
                continue;
            }
            let reuse_covered = !self.must_revisit_maintenance(&folder_item.name)
                && self.can_reuse_covered_namespace(&folder_item.name, into.compacted);
            // Single-drive objects also store external parts below a UUID directory.
            let mut child_mode = if is_erasure_candidate(&folder_item.name) {
                FolderScanMode::ErasureCandidate {
                    reuse_namespace: reuse_covered,
                    parent_has_metadata: listing.found_object_metadata,
                }
            } else {
                FolderScanMode::Namespace
            };
            if child_mode == FolderScanMode::Namespace && reuse_covered {
                let started = Instant::now();
                self.new_cache.copy_with_children(&self.old_cache, &h, &folder_item.parent);
                into.add_child(&h);
                if let Some((_, linked)) = &mut listing.acknowledge_previous {
                    *linked = true;
                }
                if self.revisit_maintenance {
                    self.record_completed_child(&folder_item.name);
                }
                global_metrics()
                    .scan_observation()
                    .record_cache_reuse(ScannerCacheReuseKind::CoveredNamespace, started.elapsed());
                continue;
            }

            match queued_folder.source {
                FolderScanSource::New => {
                    // Add new folders to the update tree so totals update for these.
                    if !into.compacted
                        && let Some(updates) = &mut self.usage_updates
                    {
                        let mut found_any = false;
                        let mut parent = clone_cache_value(this_hash);
                        let update_root_hash = hash_path(&updates.cache.info.name);

                        while parent != update_root_hash {
                            let parent_key = clone_cache_value(&parent.0);
                            let e = updates.cache.find(&parent_key);
                            if e.is_none_or(|v| v.compacted) {
                                found_any = true;
                                break;
                            }
                            if let Some(next) = updates.cache.search_parent(&parent) {
                                parent = next;
                            } else {
                                found_any = true;
                                break;
                            }
                        }
                        if !found_any {
                            // Add non-compacted empty entry.
                            updates
                                .cache
                                .replace_hashed(&h, &Some(clone_cache_value(this_hash)), &DataUsageEntry::default());
                        }
                    }
                }
                FolderScanSource::Existing => {
                    // Lifecycle evaluation must still visit matching prefixes between usage samples.
                    let standard = listing.active_life_cycle.as_ref();
                    let hourly = self.old_cache.info.hourly_lifecycle.as_ref();
                    let has_lifecycle_work = (standard.is_some() || hourly.is_some()) && {
                        let (_, prefix) = path2_bucket_object_with_base_path(&self.root, &folder_item.name);
                        standard.is_some_and(|config| config.has_active_rules(&prefix))
                            || hourly.is_some_and(|config| config.has_active_rules(&prefix))
                    };
                    if !has_lifecycle_work
                        && self.new_cache.info.size_reconciliation.is_empty()
                        && let Some(reuse) = self.sampled_namespace_reuse(&h, into.compacted, listing.forward_sweep)
                    {
                        if reuse {
                            if child_mode == FolderScanMode::Namespace {
                                let started = Instant::now();
                                self.new_cache.copy_with_children(&self.old_cache, &h, &folder_item.parent);
                                into.add_child(&h);
                                global_metrics()
                                    .scan_observation()
                                    .record_cache_reuse(ScannerCacheReuseKind::SampledNamespace, started.elapsed());
                                self.record_scan_resume_hint(&folder_item.name);
                                continue;
                            }
                            // Sampling may skip namespace work, never the
                            // classification that protects its parent object.
                            child_mode = FolderScanMode::ErasureCandidate {
                                reuse_namespace: true,
                                parent_has_metadata: listing.found_object_metadata,
                            };
                        } else {
                            folder_item.object_heal_prob_div = data_usage_update_dir_cycles();
                        }
                    }
                }
            }

            (self.update_current_path)(&folder_item.name).await;

            // Keep a compacted namespace child's accounting local until it
            // succeeds. Ordinary child errors can then discard it without
            // rolling back totals already committed by healthy siblings.
            let isolate_compacted_child =
                into.compacted && listing.isolate_compacted_children && child_mode == FolderScanMode::Namespace;
            // A parked queue owns only committed subtree totals. Run the
            // active child in its own accumulator so cancellation cannot
            // count a partial child twice at the next admission.
            let child_summary = isolate_compacted_child || (into.compacted && work.is_some());

            let accounting = if child_summary {
                ChildAccounting::Summary {
                    isolated: isolate_compacted_child,
                }
            } else if into.compacted {
                ChildAccounting::Shared
            } else {
                ChildAccounting::Linked
            };
            return Ok(Some(ChildRequest {
                folder: folder_item,
                mode: child_mode,
                accounting,
                origin: ChildOrigin::Queued,
            }));
        }
    }

    #[inline(never)]
    pub(super) async fn accept_queued_child(
        &mut self,
        ctx: &CancellationToken,
        frame: &mut FolderFrame,
        listing: &mut FolderListing,
        child: &FolderFrame,
        accounting: ChildAccounting,
        result: Result<FolderScanOutcome, ScannerError>,
    ) -> Result<bool, ScannerError> {
        let into = &mut frame.entry;
        let folder = &frame.folder;
        let this_hash = &frame.hash;
        let folder_item = &child.folder;
        let h = &child.hash;
        let child_mode = child.mode;
        let mut work = listing.dir_reader.as_mut().and_then(ScannerDirectory::work);
        let outcome = match (accounting, result) {
            (ChildAccounting::Shared, result) => result?,
            (ChildAccounting::Summary { .. }, Ok(outcome)) => {
                into.merge(&child.entry);
                if let Some(work) = &mut work {
                    if outcome == FolderScanOutcome::Namespace && !self.coverage_gap && child.entry.failed_objects == 0 {
                        work.compacted_total.merge(&child.entry);
                        work.acknowledge(&folder_item.name, false, true);
                    } else if child.entry.failed_objects != 0 {
                        // Object failure debt is scoped to this compacted
                        // directory: suppress its aggregate without pinning
                        // the bucket-wide frontier for healthy siblings.
                        work.gap = true;
                    }
                }
                outcome
            }
            (ChildAccounting::Linked, Ok(outcome)) => outcome,
            (accounting, Err(error)) => {
                if matches!(error, ScannerError::SourceUnavailable(_)) {
                    return Err(error);
                }
                if ctx.is_cancelled() || matches!(&error, ScannerError::ResourceDeferred) {
                    if matches!(accounting, ChildAccounting::Summary { .. }) {
                        // Cancellation and resource deferral keep completed
                        // work even though the child has not finished.
                        into.merge(&child.entry);
                    } else {
                        self.preserve_partial_child_progress(&folder_item.parent, h, into, &child.entry)
                            .await;
                    }
                    return Err(error);
                }
                if child_mode != FolderScanMode::Namespace
                    || (into.compacted && !matches!(accounting, ChildAccounting::Summary { isolated: true }))
                {
                    return Err(error);
                }
                warn!(
                    target: "rustfs::scanner::folder",
                    event = EVENT_SCANNER_FOLDER_STATE,
                    component = LOG_COMPONENT_SCANNER,
                    subsystem = LOG_SUBSYSTEM_FOLDER,
                    state = "child_scan_failed",
                    folder = %folder.name,
                    child_folder = %folder_item.name,
                    error = %error,
                    "Scanner child folder scan failed"
                );
                if matches!(accounting, ChildAccounting::Linked) {
                    // Clean up partially inserted entries under `h` so they cannot linger
                    // as unreachable orphans that break `checked_flatten_complete_scope`
                    // and trigger an `incomplete_cache_scope` checkpoint reset next cycle.
                    self.discard_linked_child_subtree(this_hash, into, h, &child.entry);
                }
                // A skipped namespace is a coverage gap even when no
                // checkpointed forward sweep is active.
                self.coverage_gap = true;
                self.finish_raw_enumeration_parent(&folder_item.name);
                return Ok(true);
            }
        };

        self.finish_raw_enumeration_parent(&folder_item.name);
        if outcome == FolderScanOutcome::Vanished {
            self.new_cache.delete_recursive(h);
            if let Some(updates) = &mut self.usage_updates {
                updates.cache.delete_recursive(h);
            }
            into.children.remove(&clone_cache_value(&h.0));
            return Ok(true);
        }
        if outcome == FolderScanOutcome::ErasureData {
            self.new_cache.delete_recursive(h);
            if let Some(updates) = &mut self.usage_updates {
                updates.cache.delete_recursive(h);
            }
            into.children.remove(&clone_cache_value(&h.0));
            // Object keys can also be prefixes. A classified payload
            // directory must not hide their other namespace children.
            if listing.found_object_metadata {
                return Ok(true);
            }
            if self.classify_missing_erasure_metadata(ctx, folder).await?
                == super::MissingErasureMetadataDisposition::ProvenUnhealableOrphan
            {
                self.record_unhealable_orphan_erasure_data(folder);
                return Ok(true);
            }
            // Earlier namespace siblings may have completed, but none
            // can certify coverage of this unresolved parent object.
            self.coverage_gap |= listing.forward_sweep;
            if self.coverage_frontier.as_deref().is_some_and(|frontier| {
                frontier
                    .strip_prefix(&folder.name)
                    .is_some_and(|suffix| suffix.starts_with('/'))
            }) {
                self.coverage_frontier = None;
            }
            self.record_missing_erasure_metadata(folder, into).await?;
            return Ok(false);
        }
        if into.compacted {
            self.record_completed_child(&folder_item.name);
            if !frame.was_compacted && work.is_some() {
                self.maybe_send_owned_checkpoint(folder, this_hash, into, work.as_deref());
            }
            self.send_update_for_entry(this_hash, &folder.parent, into).await;
            tokio::task::yield_now().await;
        } else {
            into.add_child(h);
            if let Some(work) = &mut work {
                work.acknowledge(&folder_item.name, true, false);
            }
            self.record_completed_child(&folder_item.name);
            tokio::task::yield_now().await;
            self.maybe_send_checkpoint(folder, this_hash, into);
            self.refresh_usage_subtree(h, &folder_item.parent);
            self.send_update().await;
        }
        Ok(true)
    }

    fn discard_linked_child_subtree(
        &mut self,
        parent_hash: &DataUsageHash,
        parent_entry: &mut DataUsageEntry,
        child_hash: &DataUsageHash,
        child_entry: &DataUsageEntry,
    ) {
        self.new_cache.delete_recursive(child_hash);
        for grandchild in &child_entry.children {
            self.new_cache.delete_recursive(&DataUsageHash(clone_cache_value(grandchild)));
        }
        if let Some(cached_parent) = self.new_cache.cache.get_mut(&parent_hash.0) {
            cached_parent.children.remove(&child_hash.0);
        }
        if let Some(updates) = &mut self.usage_updates {
            updates.cache.delete_recursive(child_hash);
            for grandchild in &child_entry.children {
                updates.cache.delete_recursive(&DataUsageHash(clone_cache_value(grandchild)));
            }
            if let Some(cached_parent) = updates.cache.cache.get_mut(&parent_hash.0) {
                cached_parent.children.remove(&child_hash.0);
            }
        }
        parent_entry.children.remove(&child_hash.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_usage_define::{DataUsageCachePrepareOutcome, DataUsageScanIdentity, DataUsageScanPlanDigest};
    use crate::{DiskOption, Endpoint, SCANNER_SLEEPER, new_disk};
    use std::sync::atomic::AtomicBool;

    #[tokio::test]
    async fn linked_child_scan_failure_cleans_partial_subtree_preventing_incomplete_cache_scope() {
        let temp_dir = tempfile::tempdir().expect("create temp scanner dir");
        std::fs::create_dir_all(temp_dir.path().join("bucket")).expect("create bucket dir");
        let mut endpoint = Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("parse local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("create local disk");

        let source = DataUsageCacheSource::new(0, 0);
        let plan_digest = DataUsageScanPlanDigest([7; 32]);
        let identity = DataUsageScanIdentity {
            version: 1,
            bucket_incarnation: uuid::Uuid::from_u128(1),
            set_layout: DataUsageScanPlanDigest([9; 32]),
            publication_epoch: 1,
            tier_registry_generation: 0,
            scan_mode: HealScanMode::Normal,
        };
        let mut new_cache = DataUsageCache::default();
        new_cache.prepare_bucket_checkpoint("bucket", 1, 1, source, plan_digest, identity);
        let old_cache = new_cache.clone();

        let (update_tx, _update_rx) = mpsc::channel(4);
        let update_current_path: UpdateCurrentPathFn = Arc::new(|_: &str| Box::pin(async {}));
        let mut scanner = FolderScanner {
            root: temp_dir.path().to_string_lossy().to_string(),
            old_cache,
            new_cache,
            data_usage_scanner_debug: false,
            heal_object_select: 0,
            scan_mode: HealScanMode::Normal,
            is_erasure_mode: false,
            prefix_scan_scope: None,
            failed_object_ttl_secs: u64::MAX,
            failed_objects_max: usize::MAX,
            failed_object_paths_seen: HashSet::new(),
            failed_by_age: None,
            resolved_failed_object_paths: HashSet::new(),
            orphan_erasure_paths_seen: HashSet::new(),
            sleeper: SCANNER_SLEEPER.clone(),
            pacing_debt: PacingDebt::default(),
            node_admission: None,
            disks: Vec::new(),
            disks_quorum: 0,
            set_drive_count: None,
            usage_updates: Some(ScannerUsageUpdates::new(update_tx, "bucket".to_string())),
            checkpoint_tx: None,
            checkpoint_ancestors: Vec::new(),
            checkpoint_depth: 0,
            checkpoint_objects: 0,
            object_metadata_visits: metrics::Counter::noop(),
            #[cfg(feature = "diagnostic-prefix-attribution")]
            prefix_attribution: None,
            last_checkpoint_objects: 0,
            last_checkpoint_at: crate::sys::ScannerRuntime::prod().now_instant(),
            last_checkpoint_build_time: Duration::ZERO,
            last_revisit_checkpoint: None,
            update_current_path,
            budget: ScannerCycleBudget::new(&CancellationToken::new(), Default::default()),
            skip_heal: Arc::new(AtomicBool::new(false)),
            local_disk: disk,
            notification_bucket_incarnation: None,
            local_stop: None,
            tier_registry: TierRegistrySnapshot {
                generation: 0,
                names: Arc::new([]),
                refresh_failed: false,
            },
            pending_heals_changed: false,
            coverage_frontier: None,
            resume_frontier: None,
            revisit_maintenance: false,
            maintenance_policies: Default::default(),
            circular_root: false,
            resume_failed_paths: Vec::new(),
            coverage_gap: false,
            raw_enumeration_progress: Vec::new(),
            directory_checkpoints: HashMap::new(),
            pending_size_reconciliation_keys: HashSet::new(),
            pending_size_reconciliation_scopes: HashSet::new(),
            pending_size_reconciliation_truncated: false,
            list_path_raw_options_observer: None,
            defer_abandoned_entries_until_finished: false,
            partial_heal_candidate_limit: None,
            partial_heal_discovery_observer: None,
        };

        let bucket_hash = hash_path("bucket");
        let healthy_hash = hash_path("bucket/healthy");
        let failed_hash = hash_path("bucket/failed");
        let partial_sub_hash = hash_path("bucket/failed/sub");

        // Record a completed healthy sibling under `bucket`.
        let healthy_entry = DataUsageEntry {
            objects: 2,
            size: 200,
            ..Default::default()
        };
        scanner
            .new_cache
            .replace_hashed(&healthy_hash, &Some(bucket_hash.clone()), &healthy_entry);
        if let Some(updates) = &mut scanner.usage_updates {
            updates
                .cache
                .replace_hashed(&healthy_hash, &Some(bucket_hash.clone()), &healthy_entry);
        }

        // Simulate partial subtree insertions under `bucket/failed` before it fails mid-traversal.
        let partial_sub_entry = DataUsageEntry {
            objects: 1,
            size: 50,
            ..Default::default()
        };
        scanner
            .new_cache
            .replace_hashed(&partial_sub_hash, &Some(failed_hash.clone()), &partial_sub_entry);
        if let Some(updates) = &mut scanner.usage_updates {
            updates
                .cache
                .replace_hashed(&failed_hash, &Some(bucket_hash.clone()), &DataUsageEntry::default());
            updates
                .cache
                .replace_hashed(&partial_sub_hash, &Some(failed_hash.clone()), &partial_sub_entry);
        }

        let mut parent_entry = DataUsageEntry::default();
        parent_entry.add_child(&healthy_hash);
        parent_entry.add_child(&failed_hash);
        let mut parent_frame = FolderFrame {
            folder: CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            mode: FolderScanMode::Namespace,
            hash: bucket_hash.clone(),
            entry: parent_entry,
            was_compacted: false,
            started: Instant::now(),
            trace_started_at: None,
        };
        let mut child_entry = DataUsageEntry::default();
        child_entry.add_child(&partial_sub_hash);
        let child_frame = FolderFrame {
            folder: CachedFolder {
                name: "bucket/failed".to_string(),
                parent: Some(bucket_hash),
                object_heal_prob_div: 1,
            },
            mode: FolderScanMode::Namespace,
            hash: failed_hash.clone(),
            entry: child_entry,
            was_compacted: false,
            started: Instant::now(),
            trace_started_at: None,
        };
        let mut listing = FolderListing {
            dir_reader: None,
            queued_folders: Vec::new().into_iter(),
            acknowledge_previous: None,
            force_compact: false,
            isolate_compacted_children: false,
            found_object_metadata: false,
            forward_sweep: true,
            active_life_cycle: None,
            abandoned_children: DataUsageHashMap::new(),
            healing: None,
        };

        let accepted = scanner
            .accept_queued_child(
                &CancellationToken::new(),
                &mut parent_frame,
                &mut listing,
                &child_frame,
                ChildAccounting::Linked,
                Err(ScannerError::Other("scanner directory changed during traversal".to_string())),
            )
            .await
            .expect("non-cancelled linked child error should be isolated");
        assert!(accepted);
        assert!(scanner.coverage_gap, "failed child must still mark coverage_gap");
        assert!(
            !parent_frame.entry.children.contains(&failed_hash.0),
            "failed child link must be removed from parent entry"
        );
        assert!(
            scanner.new_cache.find("bucket/failed").is_none(),
            "partially inserted failed child root must be removed from new_cache"
        );
        assert!(
            scanner.new_cache.find("bucket/failed/sub").is_none(),
            "partially inserted failed child descendant must be removed from new_cache"
        );
        assert!(scanner.new_cache.find("bucket/healthy").is_some());

        // Publish parent entry and verify complete scope & next-cycle checkpoint adoption.
        scanner
            .new_cache
            .replace_hashed(&parent_frame.hash, &parent_frame.folder.parent, &parent_frame.entry);
        let flat = scanner
            .new_cache
            .checked_flatten_complete_scope("bucket")
            .expect("cleaned partial subtree must not leave orphans breaking checked_flatten_complete_scope");
        assert_eq!((flat.objects, flat.size), (2, 200));

        let updates = scanner.usage_updates.as_ref().expect("usage_updates configured");
        assert!(updates.cache.find("bucket/failed").is_none());
        assert!(updates.cache.find("bucket/failed/sub").is_none());
        let progress_flat = updates
            .cache
            .checked_flatten_complete_scope("bucket")
            .expect("usage_updates cache must remain a complete scope after failed child cleanup");
        assert_eq!((progress_flat.objects, progress_flat.size), (2, 200));

        scanner
            .new_cache
            .seal_scan_frontier(Some("bucket/healthy"))
            .expect("seal valid checkpoint frontier");
        let outcome =
            scanner
                .new_cache
                .prepare_bucket_checkpoint_with_coverage("bucket", 2, 1, source, plan_digest, plan_digest, identity);
        assert_eq!(
            outcome,
            DataUsageCachePrepareOutcome::Reused,
            "next cycle must adopt checkpoint cleanly instead of resetting with incomplete_cache_scope"
        );
        assert!(scanner.new_cache.find("bucket/healthy").is_some());
    }

    #[tokio::test]
    async fn compacted_directory_work_scopes_object_failure_debt_without_bucket_coverage_gap() {
        use super::super::directory_cursor::{DirectoryScope, ScannerDirectory};

        let temp_dir = tempfile::tempdir().expect("create temp scanner dir");
        std::fs::create_dir_all(temp_dir.path().join("bucket/b")).expect("create failed child dir");
        std::fs::create_dir_all(temp_dir.path().join("bucket/z")).expect("create healthy child dir");
        let mut endpoint = Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("parse local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("create local disk");

        let source = DataUsageCacheSource::new(0, 0);
        let plan_digest = DataUsageScanPlanDigest([7; 32]);
        let identity = DataUsageScanIdentity {
            version: 1,
            bucket_incarnation: uuid::Uuid::from_u128(1),
            set_layout: DataUsageScanPlanDigest([9; 32]),
            publication_epoch: 1,
            tier_registry_generation: 0,
            scan_mode: HealScanMode::Normal,
        };
        let mut cache = DataUsageCache::default();
        cache.prepare_bucket_checkpoint("bucket", 1, 1, source, plan_digest, identity);
        cache.info.scan_progress = Some(crate::DataUsageScanProgress {
            started_plan: plan_digest,
            requested_plan: plan_digest,
        });

        let (update_tx, _update_rx) = mpsc::channel(4);
        let update_current_path: UpdateCurrentPathFn = Arc::new(|_: &str| Box::pin(async {}));
        let mut scanner = FolderScanner {
            root: temp_dir.path().to_string_lossy().to_string(),
            old_cache: cache.clone(),
            new_cache: cache.clone(),
            data_usage_scanner_debug: false,
            heal_object_select: 0,
            scan_mode: HealScanMode::Normal,
            is_erasure_mode: false,
            prefix_scan_scope: None,
            failed_object_ttl_secs: u64::MAX,
            failed_objects_max: usize::MAX,
            failed_object_paths_seen: HashSet::new(),
            failed_by_age: None,
            resolved_failed_object_paths: HashSet::new(),
            orphan_erasure_paths_seen: HashSet::new(),
            sleeper: SCANNER_SLEEPER.clone(),
            pacing_debt: PacingDebt::default(),
            node_admission: None,
            disks: Vec::new(),
            disks_quorum: 0,
            set_drive_count: None,
            usage_updates: Some(ScannerUsageUpdates::new(update_tx, "bucket".to_string())),
            checkpoint_tx: None,
            checkpoint_ancestors: Vec::new(),
            checkpoint_depth: 0,
            checkpoint_objects: 0,
            object_metadata_visits: metrics::Counter::noop(),
            #[cfg(feature = "diagnostic-prefix-attribution")]
            prefix_attribution: None,
            last_checkpoint_objects: 0,
            last_checkpoint_at: crate::sys::ScannerRuntime::prod().now_instant(),
            last_checkpoint_build_time: Duration::ZERO,
            last_revisit_checkpoint: None,
            update_current_path,
            budget: ScannerCycleBudget::new(&CancellationToken::new(), Default::default()),
            skip_heal: Arc::new(AtomicBool::new(false)),
            local_disk: disk.clone(),
            notification_bucket_incarnation: None,
            local_stop: None,
            tier_registry: TierRegistrySnapshot {
                generation: 0,
                names: Arc::new([]),
                refresh_failed: false,
            },
            pending_heals_changed: false,
            coverage_frontier: None,
            resume_frontier: None,
            revisit_maintenance: false,
            maintenance_policies: Default::default(),
            circular_root: false,
            resume_failed_paths: Vec::new(),
            coverage_gap: false,
            raw_enumeration_progress: Vec::new(),
            directory_checkpoints: HashMap::new(),
            pending_size_reconciliation_keys: HashSet::new(),
            pending_size_reconciliation_scopes: HashSet::new(),
            pending_size_reconciliation_truncated: false,
            list_path_raw_options_observer: None,
            defer_abandoned_entries_until_finished: false,
            partial_heal_candidate_limit: None,
            partial_heal_discovery_observer: None,
        };

        let scope = DirectoryScope::new(&disk, &cache, FolderScanMode::Namespace, None).expect("directory scope from cache");
        let bucket_path = temp_dir.path().join("bucket");
        let budget = ScannerCycleBudget::new(&CancellationToken::new(), Default::default());
        let saved = Arc::new(std::sync::Mutex::new(None));
        let mut directory = ScannerDirectory::open(
            bucket_path.to_str().expect("fixture path"),
            "bucket",
            Some(scope),
            budget,
            Some(saved.clone()),
        )
        .await
        .expect("open indexed bucket directory");
        while directory.peek_entry().await.expect("read bucket entry").is_some() {
            directory.accept_entry();
        }

        let mut listing = FolderListing {
            dir_reader: Some(directory),
            queued_folders: Vec::new().into_iter(),
            acknowledge_previous: None,
            force_compact: false,
            isolate_compacted_children: false,
            found_object_metadata: false,
            forward_sweep: true,
            active_life_cycle: None,
            abandoned_children: DataUsageHashMap::new(),
            healing: None,
        };
        let bucket_hash = hash_path("bucket");
        let mut parent_frame = FolderFrame {
            folder: CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            mode: FolderScanMode::Namespace,
            hash: bucket_hash.clone(),
            entry: DataUsageEntry {
                compacted: true,
                ..Default::default()
            },
            was_compacted: false,
            started: Instant::now(),
            trace_started_at: None,
        };

        let ctx = CancellationToken::new();
        let failed = scanner
            .next_queued_child(&ctx, &mut parent_frame, &mut listing)
            .await
            .expect("queue failed child")
            .expect("queued failed child");
        assert_eq!(failed.folder.name, "bucket/b");
        assert!(matches!(failed.accounting, ChildAccounting::Summary { isolated: false }));

        let failed_frame = FolderFrame {
            folder: failed.folder.clone(),
            mode: failed.mode,
            hash: hash_path(&failed.folder.name),
            entry: DataUsageEntry {
                failed_objects: 1,
                ..Default::default()
            },
            was_compacted: false,
            started: Instant::now(),
            trace_started_at: None,
        };
        assert!(
            scanner
                .accept_queued_child(
                    &ctx,
                    &mut parent_frame,
                    &mut listing,
                    &failed_frame,
                    failed.accounting,
                    Ok(FolderScanOutcome::Namespace),
                )
                .await
                .expect("accept failed child")
        );
        assert_eq!(parent_frame.entry.failed_objects, 1, "object debt must stay in the parent entry");
        assert!(
            !scanner.coverage_gap,
            "object debt inside indexed work must stay directory-scoped, not become a bucket coverage gap"
        );
        assert!(
            listing
                .dir_reader
                .as_mut()
                .and_then(ScannerDirectory::work)
                .expect("indexed work")
                .gap,
            "failed child must suppress the compacted aggregate through work.gap"
        );

        let healthy = scanner
            .next_queued_child(&ctx, &mut parent_frame, &mut listing)
            .await
            .expect("queue healthy sibling")
            .expect("queued healthy sibling");
        assert_eq!(healthy.folder.name, "bucket/z");
        let healthy_frame = FolderFrame {
            folder: healthy.folder.clone(),
            mode: healthy.mode,
            hash: hash_path(&healthy.folder.name),
            entry: DataUsageEntry {
                objects: 1,
                size: 1,
                ..Default::default()
            },
            was_compacted: false,
            started: Instant::now(),
            trace_started_at: None,
        };
        assert!(
            scanner
                .accept_queued_child(
                    &ctx,
                    &mut parent_frame,
                    &mut listing,
                    &healthy_frame,
                    healthy.accounting,
                    Ok(FolderScanOutcome::Namespace),
                )
                .await
                .expect("accept healthy sibling")
        );
        assert_eq!(
            scanner.coverage_frontier.as_deref(),
            Some("bucket/z"),
            "healthy siblings after scoped debt must still advance the checkpoint frontier"
        );
        assert_eq!(
            scanner.new_cache.info.scan_resume_after.as_deref(),
            Some("bucket/z"),
            "the live resume hint must follow the healthy sibling"
        );

        listing
            .dir_reader
            .as_mut()
            .and_then(ScannerDirectory::work)
            .expect("indexed work")
            .checkpoint();
        let guard = saved.lock().expect("directory checkpoint slot");
        let checkpoint = guard.as_ref().expect("saved directory checkpoint");
        assert!(
            checkpoint.scheduling_progress(&cache.info).1.is_none(),
            "failed object debt must keep the compacted directory aggregate uncertified"
        );
    }

    #[tokio::test]
    async fn mixed_coverage_disables_covered_namespace_reuse_for_maintenance_prefix() {
        let temp_dir = tempfile::tempdir().expect("create temp scanner dir");
        std::fs::create_dir_all(temp_dir.path().join("bucket/a")).expect("create covered matching dir");
        std::fs::create_dir_all(temp_dir.path().join("bucket/b")).expect("create covered non-matching dir");
        let mut endpoint = Endpoint::try_from(temp_dir.path().to_string_lossy().as_ref()).expect("parse local endpoint");
        endpoint.set_pool_index(0);
        endpoint.set_set_index(0);
        endpoint.set_disk_index(0);
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("create local disk");

        let source = DataUsageCacheSource::new(0, 0);
        let started_plan = DataUsageScanPlanDigest([1; 32]);
        let requested_plan = DataUsageScanPlanDigest([2; 32]);
        let identity = DataUsageScanIdentity {
            version: 1,
            bucket_incarnation: uuid::Uuid::from_u128(1),
            set_layout: DataUsageScanPlanDigest([9; 32]),
            publication_epoch: 1,
            tier_registry_generation: 0,
            scan_mode: HealScanMode::Normal,
        };
        let mut cache = DataUsageCache::default();
        cache.prepare_bucket_checkpoint_with_coverage("bucket", 1, 1, source, started_plan, started_plan, identity);
        cache.info.scan_progress = Some(crate::DataUsageScanProgress {
            started_plan,
            requested_plan,
        });
        cache.replace(
            "bucket/a",
            "bucket",
            DataUsageEntry {
                objects: 1,
                size: 10,
                ..Default::default()
            },
        );
        cache.replace(
            "bucket/b",
            "bucket",
            DataUsageEntry {
                objects: 1,
                size: 20,
                ..Default::default()
            },
        );
        let active_lifecycle = Arc::new(rustfs_gateway_types::persistence::PersistedLifecycleConfiguration {
            rules: vec![rustfs_gateway_types::persistence::PersistedLifecycleRule {
                id: Some("expire-a".to_string()),
                status: "Enabled".to_string(),
                filter: Some(rustfs_gateway_types::persistence::PersistedLifecycleFilter {
                    prefix: Some("a/".to_string()),
                    ..Default::default()
                }),
                expiration: Some(rustfs_gateway_types::persistence::PersistedLifecycleExpiration {
                    days: Some(1),
                    ..Default::default()
                }),
                abort_incomplete_multipart_upload: None,
                del_marker_expiration: None,
                noncurrent_version_expiration: None,
                noncurrent_version_transitions: None,
                prefix: None,
                transitions: None,
            }],
            ..Default::default()
        });
        cache.info.lifecycle = Some(active_lifecycle.clone());

        let update_current_path: UpdateCurrentPathFn = Arc::new(|_: &str| Box::pin(async {}));
        let mut scanner = FolderScanner {
            root: temp_dir.path().to_string_lossy().to_string(),
            old_cache: cache.clone(),
            new_cache: cache,
            data_usage_scanner_debug: false,
            heal_object_select: 0,
            scan_mode: HealScanMode::Normal,
            is_erasure_mode: false,
            prefix_scan_scope: None,
            failed_object_ttl_secs: u64::MAX,
            failed_objects_max: usize::MAX,
            failed_object_paths_seen: HashSet::new(),
            failed_by_age: None,
            resolved_failed_object_paths: HashSet::new(),
            orphan_erasure_paths_seen: HashSet::new(),
            sleeper: SCANNER_SLEEPER.clone(),
            pacing_debt: PacingDebt::default(),
            node_admission: None,
            disks: Vec::new(),
            disks_quorum: 0,
            set_drive_count: None,
            usage_updates: None,
            checkpoint_tx: None,
            checkpoint_ancestors: Vec::new(),
            checkpoint_depth: 0,
            checkpoint_objects: 0,
            object_metadata_visits: metrics::Counter::noop(),
            #[cfg(feature = "diagnostic-prefix-attribution")]
            prefix_attribution: None,
            last_checkpoint_objects: 0,
            last_checkpoint_at: crate::sys::ScannerRuntime::prod().now_instant(),
            last_checkpoint_build_time: Duration::ZERO,
            last_revisit_checkpoint: None,
            update_current_path,
            budget: ScannerCycleBudget::new(&CancellationToken::new(), Default::default()),
            skip_heal: Arc::new(AtomicBool::new(false)),
            local_disk: disk,
            notification_bucket_incarnation: None,
            local_stop: None,
            tier_registry: TierRegistrySnapshot {
                generation: 0,
                names: Arc::new([]),
                refresh_failed: false,
            },
            pending_heals_changed: false,
            coverage_frontier: Some("bucket/b".to_string()),
            resume_frontier: Some("bucket/b".to_string()),
            revisit_maintenance: true,
            maintenance_policies: Default::default(),
            circular_root: false,
            resume_failed_paths: Vec::new(),
            coverage_gap: false,
            raw_enumeration_progress: Vec::new(),
            directory_checkpoints: HashMap::new(),
            pending_size_reconciliation_keys: HashSet::new(),
            pending_size_reconciliation_scopes: HashSet::new(),
            pending_size_reconciliation_truncated: false,
            list_path_raw_options_observer: None,
            defer_abandoned_entries_until_finished: false,
            partial_heal_candidate_limit: None,
            partial_heal_discovery_observer: None,
        };

        let bucket_hash = hash_path("bucket");
        let mut parent_frame = FolderFrame {
            folder: CachedFolder {
                name: "bucket".to_string(),
                parent: None,
                object_heal_prob_div: 1,
            },
            mode: FolderScanMode::Namespace,
            hash: bucket_hash.clone(),
            entry: DataUsageEntry::default(),
            was_compacted: false,
            started: Instant::now(),
            trace_started_at: None,
        };
        let mut listing = FolderListing {
            dir_reader: None,
            queued_folders: vec![
                QueuedFolder {
                    folder: CachedFolder {
                        name: "bucket/a".to_string(),
                        parent: Some(bucket_hash.clone()),
                        object_heal_prob_div: 1,
                    },
                    source: FolderScanSource::Existing,
                },
                QueuedFolder {
                    folder: CachedFolder {
                        name: "bucket/b".to_string(),
                        parent: Some(bucket_hash),
                        object_heal_prob_div: 1,
                    },
                    source: FolderScanSource::Existing,
                },
            ]
            .into_iter(),
            acknowledge_previous: None,
            force_compact: false,
            isolate_compacted_children: false,
            found_object_metadata: false,
            forward_sweep: true,
            active_life_cycle: Some(active_lifecycle),
            abandoned_children: DataUsageHashMap::new(),
            healing: None,
        };

        let ctx = CancellationToken::new();
        let next = scanner
            .next_queued_child(&ctx, &mut parent_frame, &mut listing)
            .await
            .expect("next_queued_child must succeed");
        let child = next.expect("mixed_coverage must walk covered prefix matching active maintenance rules");
        assert_eq!(child.folder.name, "bucket/a");

        // Non-matching covered sibling `bucket/b` must still be reused without walking.
        let after = scanner
            .next_queued_child(&ctx, &mut parent_frame, &mut listing)
            .await
            .expect("next_queued_child must succeed for non-matching sibling");
        assert!(
            after.is_none(),
            "non-matching covered sibling bucket/b must still reuse covered cache entry"
        );
        assert!(parent_frame.entry.children.contains(&hash_path("bucket/b").0));
    }
}
