// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use crate::set_disk::SetDisks;
use futures::{StreamExt, stream::BoxStream};
use rustfs_data_usage::{
    BUCKET_SCAN_PROGRESS_MAX_BYTES, BucketScanProgress, BucketScanProgressSource, BucketScanWindow,
    aggregate_bucket_scan_progress, bucket_scan_progress_path,
};
use sha2::{Digest, Sha256};

type ProgressEvent = (String, BucketScanProgressSource);

async fn collect_progress_until<S: futures::Stream + Unpin>(
    deadline: tokio::time::Instant,
    mut stream: S,
) -> (Vec<S::Item>, bool) {
    let mut collected = Vec::new();
    loop {
        tokio::select! {
            biased;
            _ = tokio::time::sleep_until(deadline) => return (collected, false),
            item = stream.next() => match item {
                Some(item) => collected.push(item),
                None => return (collected, true),
            },
        }
    }
}

/// Read compact checkpoint companions only for the caller's authorized buckets.
///
/// These diagnostics cannot seed usage caches or authorize quotas. The request
/// has a two-second deadline, reserving its last quarter for final movement-scope
/// validation. Completed source reads survive stalled peers or buckets. Dropping
/// the request cancels reads; it never lists objects or loads full scanner caches.
pub async fn load_bucket_scan_progress_for_admin(
    store: Arc<ECStore>,
    buckets: &[String],
    baseline: &DataUsageInfo,
) -> HashMap<String, BucketScanProgress> {
    load_admin_progress(store, buckets, baseline, false, None)
        .await
        .unwrap_or_default()
}

/// Same bounded admin read, but distinguishes a complete snapshot from a
/// timeout, missing publication scope, or generation change.
pub async fn load_bucket_scan_progress_for_admin_checked(
    store: Arc<ECStore>,
    buckets: &[String],
    baseline: &DataUsageInfo,
    window: Option<BucketScanWindow>,
) -> Option<HashMap<String, BucketScanProgress>> {
    load_admin_progress(store, buckets, baseline, true, window).await
}

async fn load_admin_progress(
    store: Arc<ECStore>,
    buckets: &[String],
    baseline: &DataUsageInfo,
    require_complete: bool,
    window: Option<BucketScanWindow>,
) -> Option<HashMap<String, BucketScanProgress>> {
    let deadline = tokio::time::Instant::now() + ADMIN_USAGE_INCARNATION_TIMEOUT;
    let read_deadline = deadline - ADMIN_USAGE_INCARNATION_TIMEOUT / 4;
    tokio::time::timeout_at(
        deadline,
        load_progress(store, buckets, baseline, read_deadline, None, require_complete, window),
    )
    .await
    .ok()
    .flatten()
}

pub(super) async fn load_initial_bucket_scan_progress(
    store: Arc<ECStore>,
    buckets: &[String],
    baseline: &DataUsageInfo,
    known_incarnations: &HashMap<String, String>,
) -> HashMap<String, BucketScanProgress> {
    let deadline = tokio::time::Instant::now() + ADMIN_USAGE_INCARNATION_TIMEOUT;
    let read_deadline = deadline - ADMIN_USAGE_INCARNATION_TIMEOUT / 4;
    tokio::time::timeout_at(
        deadline,
        load_progress(store, buckets, baseline, read_deadline, Some(known_incarnations), false, None),
    )
    .await
    .ok()
    .flatten()
    .unwrap_or_default()
}

async fn bucket_progress_sources(
    store: Arc<ECStore>,
    bucket: String,
    sets: Arc<Vec<Arc<SetDisks>>>,
    movement_generation: u64,
    initial_baseline: Option<&DataUsageInfo>,
    known_incarnation: Option<uuid::Uuid>,
) -> BoxStream<'static, ProgressEvent> {
    let incarnation = match known_incarnation.filter(|id| !id.is_nil()) {
        Some(id) => Some(id),
        None => store
            .bucket_incarnation_id_from_disk(&bucket)
            .await
            .ok()
            .filter(|id| !id.is_nil()),
    };
    let Some(incarnation) = incarnation else {
        return futures::stream::empty().boxed();
    };
    if initial_baseline.as_ref().is_some_and(|baseline| {
        baseline
            .usage_snapshot_noninitial_buckets
            .get(&bucket)
            .is_some_and(|previous| {
                uuid::Uuid::parse_str(previous)
                    .ok()
                    .is_none_or(|previous| previous.is_nil() || previous == incarnation)
            })
            || !super::snapshot_view::initial_progress_allowed(baseline.buckets_usage.get(&bucket), incarnation)
    }) {
        return futures::stream::empty().boxed();
    }
    let incarnation = incarnation.to_string();
    let path = bucket_scan_progress_path(&bucket);
    futures::stream::iter(0..sets.len())
        .map(move |index| {
            let set = sets[index].clone();
            let bucket = bucket.clone();
            let incarnation = incarnation.clone();
            let path = path.clone();
            async move {
                let bytes = crate::config::com::read_config_limited(set.clone(), &path, BUCKET_SCAN_PROGRESS_MAX_BYTES)
                    .await
                    .ok()?;
                let sample: BucketScanProgressSource = serde_json::from_slice(&bytes).ok()?;
                let source = (u64::try_from(set.pool_index).ok()?, u64::try_from(set.set_index).ok()?);
                let disks = set.format.erasure.sets.get(set.set_index).filter(|disks| !disks.is_empty())?;
                if set.format.id.is_nil() || disks.iter().any(uuid::Uuid::is_nil) {
                    return None;
                }
                let mut digest = Sha256::new();
                digest.update(set.format.id.as_bytes());
                for disk in disks {
                    digest.update(disk.as_bytes());
                }
                let layout: [u8; 32] = digest.finalize().into();
                (sample.matches(&bucket, &incarnation, source, movement_generation) && sample.set_layout == layout)
                    .then_some((bucket, sample))
            }
        })
        .buffer_unordered(4)
        .filter_map(futures::future::ready)
        .boxed()
}

fn project_progress_samples(
    samples: Vec<ProgressEvent>,
    expected: &[(u64, u64)],
    baseline: &DataUsageInfo,
) -> HashMap<String, BucketScanProgress> {
    let mut buckets = HashMap::<String, Vec<BucketScanProgressSource>>::new();
    for (bucket, sample) in samples {
        buckets.entry(bucket).or_default().push(sample);
    }
    buckets
        .into_iter()
        .filter_map(|(bucket, samples)| {
            if let Some(certification) = baseline
                .buckets_usage
                .get(&bucket)
                .and_then(|usage| usage.usage_certification)
                && samples
                    .iter()
                    .all(|sample| (sample.scanner_epoch, sample.scanner_cycle) <= (certification.epoch, certification.cycle))
            {
                return None;
            }
            Some((bucket, aggregate_bucket_scan_progress(samples, expected)?))
        })
        .collect()
}

fn project_progress_if_complete(
    samples: Vec<ProgressEvent>,
    complete: bool,
    require_complete: bool,
    expected: &[(u64, u64)],
    baseline: &DataUsageInfo,
) -> Option<HashMap<String, BucketScanProgress>> {
    if require_complete && !complete {
        return None;
    }
    Some(project_progress_samples(samples, expected, baseline))
}

async fn load_progress(
    store: Arc<ECStore>,
    buckets: &[String],
    baseline: &DataUsageInfo,
    read_deadline: tokio::time::Instant,
    known_incarnations: Option<&HashMap<String, String>>,
    require_complete: bool,
    window: Option<BucketScanWindow>,
) -> Option<HashMap<String, BucketScanProgress>> {
    let epoch = store.scanner_data_usage_publication_epoch().await?;
    let movement_generation = store.scanner_durable_data_movement_generation().await?;
    let sets = Arc::new(store.all_set_disks());
    let mut expected = Vec::with_capacity(sets.len());
    for set in sets.iter() {
        let (Ok(pool), Ok(index)) = (u64::try_from(set.pool_index), u64::try_from(set.set_index)) else {
            return None;
        };
        expected.push((pool, index));
    }
    expected.sort_unstable();
    if expected.windows(2).any(|pair| pair[0] >= pair[1]) {
        return None;
    }
    // Emit each validated source immediately. A bucket waiting for another
    // source must not hide its healthy sample behind a whole-bucket future.
    let initial_baseline = known_incarnations.map(|_| baseline);
    let work = futures::stream::iter(buckets.iter().cloned())
        .map(|bucket| {
            let known_incarnation = known_incarnations
                .and_then(|map| map.get(&bucket))
                .and_then(|raw| uuid::Uuid::parse_str(raw).ok());
            bucket_progress_sources(
                store.clone(),
                bucket,
                sets.clone(),
                movement_generation,
                initial_baseline,
                known_incarnation,
            )
        })
        .buffer_unordered(4)
        .flatten_unordered(4);
    let (mut samples, complete) = collect_progress_until(read_deadline, work).await;
    // Filter each set before aggregating. An unvisited set from a previous
    // sweep must neither hide the active set nor contribute old object counts.
    if let Some(window) = window {
        samples.retain(|(_, sample)| window.contains(sample.scanner_epoch, sample.scanner_cycle, sample.updated_at));
    }
    let progress = project_progress_if_complete(samples, complete, require_complete, &expected, baseline)?;
    if store.scanner_data_usage_publication_epoch().await != Some(epoch)
        || store.scanner_durable_data_movement_generation().await != Some(movement_generation)
    {
        return None;
    }
    Some(progress)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::bucket::metadata_sys::{init_bucket_metadata_sys, test_support::isolated_store_over_temp_disks};
    use crate::config::com::save_config;
    use crate::storage_api_contracts::bucket::MakeBucketOptions;
    use rustfs_data_usage::{BUCKET_SCAN_PROGRESS_VERSION, BucketScanStage};

    #[tokio::test(start_paused = true)]
    async fn display_progress_deadline_preserves_successes_beside_a_stalled_source() {
        use futures::FutureExt;
        let stream = futures::stream::iter([
            futures::future::ready(("partial", 7)).boxed(),
            futures::future::pending().boxed(),
            futures::future::ready(("healthy", 9)).boxed(),
        ])
        .buffer_unordered(3);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let (collected, complete) = collect_progress_until(deadline, stream).await;
        assert_eq!(collected.len(), 2, "a slow source must not erase completed samples or buckets");
        assert!(collected.contains(&("partial", 7)));
        assert!(collected.contains(&("healthy", 9)));
        assert!(!complete, "a deadline break leaves the snapshot truncated");
        assert_eq!(tokio::time::Instant::now(), deadline);
    }

    #[tokio::test(start_paused = true)]
    async fn checked_progress_rejects_a_snapshot_truncated_at_the_read_deadline() {
        let sample = |bucket: &str, objects| BucketScanProgressSource {
            version: BUCKET_SCAN_PROGRESS_VERSION,
            bucket: bucket.into(),
            bucket_incarnation: uuid::Uuid::from_u128(1).to_string(),
            pool_index: 0,
            set_index: 0,
            set_layout: [1; 32],
            publication_epoch: 0,
            movement_generation: Some(0),
            scanner_epoch: 9,
            scanner_cycle: 11,
            updated_at: 1000,
            stage: BucketScanStage::Scanning,
            objects: Some(objects),
            size: Some(objects * 11),
            blocker: None,
        };
        let truncated = vec![("done".into(), sample("done", 7))];
        let expected = [(0, 0)];
        let baseline = DataUsageInfo::default();
        assert!(
            project_progress_if_complete(truncated.clone(), false, true, &expected, &baseline).is_none(),
            "the checked admin reader must not publish a truncated snapshot as complete"
        );
        let partial = project_progress_if_complete(truncated, false, false, &expected, &baseline)
            .expect("legacy display callers retain completed samples beside a stalled source");
        assert_eq!(partial["done"].objects, Some(7));

        let finished = futures::stream::iter(vec![("done".to_string(), sample("done", 7))]);
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let (samples, complete) = collect_progress_until(deadline, finished).await;
        assert!(complete);
        let complete = project_progress_if_complete(samples, complete, true, &expected, &baseline)
            .expect("a finished stream may publish its snapshot");
        assert_eq!(complete["done"].objects, Some(7));
    }

    #[tokio::test(start_paused = true)]
    async fn display_progress_deadline_keeps_partial_sources_and_complete_buckets() {
        use futures::FutureExt;
        let sample = |bucket: &str, set_index, objects, complete| BucketScanProgressSource {
            version: BUCKET_SCAN_PROGRESS_VERSION,
            bucket: bucket.into(),
            bucket_incarnation: uuid::Uuid::from_u128(1).to_string(),
            pool_index: 0,
            set_index,
            set_layout: [1; 32],
            publication_epoch: 0,
            movement_generation: Some(0),
            scanner_epoch: 9,
            scanner_cycle: 11,
            updated_at: 1000,
            stage: if complete {
                BucketScanStage::Completed
            } else {
                BucketScanStage::Scanning
            },
            objects: Some(objects),
            size: Some(objects * 11),
            blocker: None,
        };
        let partial: BoxStream<'static, ProgressEvent> = futures::stream::iter([
            futures::future::ready(("partial".into(), sample("partial", 0, 7, false))).boxed(),
            futures::future::pending().boxed(),
        ])
        .buffer_unordered(2)
        .boxed();
        let healthy: BoxStream<'static, ProgressEvent> = futures::stream::iter([
            ("healthy".into(), sample("healthy", 0, 2, true)),
            ("healthy".into(), sample("healthy", 1, 3, true)),
        ])
        .boxed();
        // The third bucket never resolves its identity; one source of the
        // first bucket stalls. Neither may hide the other ready events.
        let events = futures::stream::iter([
            futures::future::ready(partial).boxed(),
            futures::future::ready(healthy).boxed(),
            futures::future::pending().boxed(),
        ])
        .buffer_unordered(3)
        .flatten_unordered(3);
        let baseline = DataUsageInfo::default();
        let deadline = tokio::time::Instant::now() + Duration::from_secs(1);
        let (samples, complete) = collect_progress_until(deadline, events).await;
        assert!(!complete);
        let progress = project_progress_samples(samples, &[(0, 0), (0, 1)], &baseline);
        assert_eq!(progress.len(), 2);
        assert_eq!(progress["partial"].stage, BucketScanStage::AwaitingSources);
        assert_eq!((progress["partial"].objects, progress["partial"].size), (Some(7), Some(77)));
        assert_eq!((progress["partial"].sources_observed, progress["partial"].sources_total), (1, 2));
        assert_eq!(progress["healthy"].stage, BucketScanStage::Completed);
        assert_eq!((progress["healthy"].objects, progress["healthy"].size), (Some(5), Some(55)));
        assert!(baseline.buckets_usage.is_empty(), "partial diagnostics never seed certified totals");
    }

    async fn fixture() -> (Vec<tempfile::TempDir>, Arc<ECStore>, BucketScanProgressSource) {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        store
            .make_bucket("progress", &MakeBucketOptions::default())
            .await
            .expect("create progress bucket");
        let incarnation = store
            .bucket_incarnation_id_from_disk("progress")
            .await
            .expect("current incarnation");
        let set = &store.pools[0].disk_set[0];
        let mut digest = Sha256::new();
        digest.update(set.format.id.as_bytes());
        for disk in &set.format.erasure.sets[set.set_index] {
            digest.update(disk.as_bytes());
        }
        let sample = BucketScanProgressSource {
            version: BUCKET_SCAN_PROGRESS_VERSION,
            bucket: "progress".into(),
            bucket_incarnation: incarnation.to_string(),
            pool_index: 0,
            set_index: 0,
            set_layout: digest.finalize().into(),
            publication_epoch: store.scanner_data_usage_publication_epoch().await.expect("publication epoch"),
            movement_generation: store.scanner_durable_data_movement_generation().await,
            scanner_epoch: 9,
            scanner_cycle: 11,
            updated_at: 1000,
            stage: BucketScanStage::Scanning,
            objects: Some(7),
            size: Some(71),
            blocker: None,
        };
        (dirs, store, sample)
    }

    async fn save(store: &ECStore, sample: &BucketScanProgressSource) {
        save_config(
            store.pools[0].disk_set[0].clone(),
            &bucket_scan_progress_path("progress"),
            serde_json::to_vec(sample).expect("encode display sample"),
        )
        .await
        .expect("persist display sample on its source set");
    }

    #[tokio::test]
    async fn strict_snapshot_allows_initial_progress_but_preserves_complete_values() {
        let (_dirs, store, sample) = fixture().await;
        save(&store, &sample).await;
        let mut baseline = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH + Duration::from_secs(10)),
            scanner_epoch: Some(9),
            usage_snapshot_bootstrap_pending: true,
            usage_snapshot_converged: Some(false),
            usage_snapshot_initial_bootstrap: true,
            usage_snapshot_initial_view_version: Some(1),
            ..Default::default()
        };
        let primary = "buckets/.usage.v2.json";
        save_config(store.clone(), primary, serde_json::to_vec(&baseline).expect("initial marker"))
            .await
            .expect("persist initial marker");
        let initial = super::super::load_admin_usage_snapshot(store.clone(), &["progress".into()])
            .await
            .expect("initial view");
        assert!(initial.usage.buckets_usage.is_empty());
        assert_eq!(initial.initial_scan_progress["progress"].objects, Some(7));
        baseline.usage_snapshot_bootstrap_pending = false;
        baseline.usage_snapshot_complete = true;
        baseline.scanner_cycle = Some(10);
        let mut complete = BucketUsageInfo {
            size: 900,
            objects_count: 90,
            bucket_incarnation: Some(sample.bucket_incarnation.clone()),
            ..Default::default()
        };
        complete.certify(rustfs_data_usage::BucketUsageCertification {
            epoch: 9,
            cycle: 10,
            certified_at: baseline.last_update.expect("measurement time"),
        });
        baseline.buckets_usage.insert("progress".into(), complete);
        baseline.buckets_count = 1;
        baseline.calculate_totals();
        save_config(store.clone(), primary, serde_json::to_vec(&baseline).expect("complete snapshot"))
            .await
            .expect("persist complete snapshot");
        let view = super::super::load_admin_usage_snapshot(store.clone(), &["progress".into()])
            .await
            .expect("complete view");
        assert_eq!(view.usage.buckets_usage["progress"].objects_count, 90);
        assert!(view.initial_scan_progress.is_empty());
        baseline.usage_snapshot_bootstrap_pending = true;
        baseline.usage_snapshot_initial_bootstrap = false;
        baseline.usage_snapshot_complete = false;
        baseline.buckets_usage.clear();
        baseline.buckets_count = 0;
        baseline.calculate_totals();
        save_config(store.clone(), primary, serde_json::to_vec(&baseline).expect("recovery marker"))
            .await
            .expect("persist recovery marker");
        let recovered = super::super::load_admin_usage_snapshot(store, &["progress".into()])
            .await
            .expect("recovery view");
        assert!(
            recovered.initial_scan_progress.is_empty(),
            "same incarnation does not become a first scan after recovery"
        );
    }

    #[tokio::test]
    async fn noninitial_barrier_survives_a_missing_completed_bucket_sidecar() {
        let (_dirs, store, mut sample) = fixture().await;
        save(&store, &sample).await;
        let baseline = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH),
            scanner_epoch: Some(9),
            usage_snapshot_bootstrap_pending: true,
            usage_snapshot_converged: Some(false),
            usage_snapshot_initial_bootstrap: true,
            usage_snapshot_initial_view_version: Some(1),
            usage_snapshot_noninitial_buckets: HashMap::from([("progress".into(), sample.bucket_incarnation.clone())]),
            ..Default::default()
        };
        save_config(
            store.clone(),
            "buckets/.usage.v2.json",
            serde_json::to_vec(&baseline).expect("history marker"),
        )
        .await
        .expect("persist history marker");
        let view = super::super::load_admin_usage_snapshot(store.clone(), &["progress".into()])
            .await
            .expect("bounded missing view");
        assert!(
            view.initial_scan_progress.is_empty(),
            "a lost sidecar cannot reopen initial-statistics fallback"
        );
        assert_eq!(view.unmeasured_buckets, ["progress"]);

        // A freshly created incarnation with the same name has its own first scan.
        store
            .delete_bucket("progress", &Default::default())
            .await
            .expect("delete old bucket");
        store
            .make_bucket("progress", &Default::default())
            .await
            .expect("recreate bucket");
        let current = store
            .bucket_incarnation_id_from_disk("progress")
            .await
            .expect("new incarnation");
        assert_ne!(sample.bucket_incarnation, current.to_string());
        // Restore the historical marker to model a stale read after recreate.
        save_config(store.clone(), "buckets/.usage.v2.json", serde_json::to_vec(&baseline).unwrap())
            .await
            .expect("history of the previous incarnation");
        sample.bucket_incarnation = current.to_string();
        save(&store, &sample).await;
        let recreated = super::super::load_admin_usage_snapshot(store, &["progress".into()])
            .await
            .expect("recreated view");
        assert!(recreated.usage.buckets_usage.is_empty());
        assert_eq!(recreated.initial_scan_progress["progress"].objects, Some(7));
    }

    #[tokio::test]
    async fn strict_snapshot_never_returns_a_persisted_observed_row_as_completed_usage() {
        let (_dirs, store, sample) = fixture().await;
        save(&store, &sample).await;
        let mut observed = BucketUsageInfo {
            objects_count: 90,
            size: 900,
            bucket_incarnation: Some(sample.bucket_incarnation),
            ..Default::default()
        };
        observed.mark_observed();
        let mut baseline = DataUsageInfo {
            last_update: Some(SystemTime::UNIX_EPOCH),
            scanner_epoch: Some(9),
            scanner_cycle: Some(10),
            usage_snapshot_complete: true,
            usage_snapshot_initial_view_version: Some(1),
            usage_snapshot_converged: Some(false),
            usage_snapshot_pending_bucket_count: 1,
            usage_snapshot_pending_buckets: vec!["progress".into()],
            buckets_count: 1,
            buckets_usage: HashMap::from([("progress".into(), observed)]),
            ..Default::default()
        };
        assert!(baseline.checked_calculate_totals());
        save_config(
            store.clone(),
            "buckets/.usage.v2.json",
            serde_json::to_vec(&baseline).expect("observed root"),
        )
        .await
        .expect("persist old pending root");
        let view = super::super::load_admin_usage_snapshot(store, &["progress".into()])
            .await
            .expect("strict view");
        assert!(view.usage.buckets_usage.is_empty());
        assert_eq!(view.unmeasured_buckets, ["progress"]);
        assert!(
            view.initial_scan_progress.is_empty(),
            "filtering an old row must not reopen initial fallback"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn display_progress_reloads_from_shared_storage_without_promoting_usage() {
        fn assert_send<T: Send>(value: T) -> T {
            value
        }
        let (_dirs, store, mut sample) = fixture().await;
        save(&store, &sample).await;
        let baseline = DataUsageInfo::default();
        for _ in 0..3 {
            let progress = assert_send(load_bucket_scan_progress_for_admin(store.clone(), &["progress".into()], &baseline)).await;
            assert_eq!((progress["progress"].objects, progress["progress"].size), (Some(7), Some(71)));
            assert_eq!(progress["progress"].sources_observed, 1);
            assert!(baseline.buckets_usage.is_empty(), "display samples never seed exact usage");
            assert!(!baseline.is_complete_bucket_usage_snapshot());
        }
        // Another node/restarted reader may have a different admission epoch
        // and wakeup count without any persisted movement-state change.
        let gate = store.ctx.data_movement_operation_gate();
        let permit = gate.write().await;
        store.ctx.advance_data_movement_operation_epoch();
        drop(permit);
        assert_ne!(store.scanner_data_usage_publication_epoch().await, Some(sample.publication_epoch));
        assert_ne!(Some(store.scanner_data_movement_generation()), sample.movement_generation);
        let other_reader = load_bucket_scan_progress_for_admin(store.clone(), &["progress".into()], &baseline).await;
        assert_eq!(
            other_reader["progress"].objects,
            Some(7),
            "local reader counters cannot hide shared progress"
        );
        sample.scanner_epoch += 1;
        sample.scanner_cycle += 1;
        sample.objects = Some(9);
        sample.size = Some(91);
        save(&store, &sample).await;
        let after_handoff = load_bucket_scan_progress_for_admin(store.clone(), &["progress".into()], &baseline).await;
        assert_eq!((after_handoff["progress"].objects, after_handoff["progress"].size), (Some(9), Some(91)));
        assert!(
            load_bucket_scan_progress_for_admin(store, &[], &baseline).await.is_empty(),
            "no unauthorized bucket probes"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn display_progress_rejects_retired_identity_layout_epoch_and_corrupt_samples() {
        let (_dirs, store, sample) = fixture().await;
        for invalid in 0..6 {
            let mut stale = sample.clone();
            match invalid {
                0 => stale.bucket_incarnation = uuid::Uuid::new_v4().to_string(),
                1 => stale.set_layout = [0; 32],
                2 => stale.movement_generation = Some(stale.movement_generation.expect("shared generation") + 1),
                3 => stale.version += 1,
                4 => stale.movement_generation = None,
                _ => stale.size = None,
            }
            save(&store, &stale).await;
            assert!(
                load_bucket_scan_progress_for_admin(store.clone(), &["progress".into()], &DataUsageInfo::default())
                    .await
                    .is_empty()
            );
        }
        let path = bucket_scan_progress_path("progress");
        for bytes in [b"invalid json".to_vec(), vec![b' '; BUCKET_SCAN_PROGRESS_MAX_BYTES + 1]] {
            save_config(store.pools[0].disk_set[0].clone(), &path, bytes)
                .await
                .expect("persist malformed diagnostic fixture");
            assert!(
                load_bucket_scan_progress_for_admin(store.clone(), &["progress".into()], &DataUsageInfo::default())
                    .await
                    .is_empty()
            );
        }
    }
}
