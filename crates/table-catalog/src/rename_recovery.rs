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

use super::{
    CatalogBackgroundTask, CatalogServerContext, EcStoreTableCatalogObjectBackend, ObjectTableCatalogStore,
    TableCatalogObjectBackend, TableCatalogStoreError,
};
use futures::{StreamExt, future::BoxFuture, stream};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};

const SCAN_BATCH_SIZE: usize = 32;
const RECOVERY_CONCURRENCY: usize = 4;
const RETRY_CACHE_SIZE: usize = 1024;
const SCAN_INTERVAL: Duration = Duration::from_secs(5);
const LARGE_CLUSTER_DRIVE_THRESHOLD: usize = 256;
const LARGE_CLUSTER_LEADER_INITIAL_DELAY: Duration = Duration::from_secs(60);
const LARGE_CLUSTER_LEADER_SCAN_INTERVAL: Duration = Duration::from_secs(30);
const LARGE_CLUSTER_FOLLOWER_INITIAL_DELAY_MIN_SECS: u64 = 120;
const LARGE_CLUSTER_FOLLOWER_INITIAL_JITTER_SECS: u64 = 180;
const LARGE_CLUSTER_FOLLOWER_SCAN_INTERVAL_SECS: u64 = 300;
const LARGE_CLUSTER_FOLLOWER_SCAN_JITTER_SECS: u64 = 60;
const INITIAL_RETRY_DELAY: Duration = Duration::from_secs(10);
const MAX_RETRY_DELAY: Duration = Duration::from_secs(300);
const LOG_COMPONENT: &str = "table_catalog";
const LOG_SUBSYSTEM: &str = "rename";
const EVENT_RENAME_RECOVERY: &str = "table_catalog_rename_recovery";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RenameRecoverySchedule {
    initial_delay: Duration,
    idle_interval: Duration,
    idle_jitter_ms: u64,
}

fn rename_recovery_schedule_for_topology(total_drives: usize, is_pool0_leader: bool) -> RenameRecoverySchedule {
    if total_drives < LARGE_CLUSTER_DRIVE_THRESHOLD {
        return RenameRecoverySchedule {
            initial_delay: Duration::ZERO,
            idle_interval: SCAN_INTERVAL,
            idle_jitter_ms: 1_000,
        };
    }
    if is_pool0_leader {
        RenameRecoverySchedule {
            initial_delay: LARGE_CLUSTER_LEADER_INITIAL_DELAY,
            idle_interval: LARGE_CLUSTER_LEADER_SCAN_INTERVAL,
            idle_jitter_ms: 5_000,
        }
    } else {
        let initial_jitter = rand::random_range(0..=LARGE_CLUSTER_FOLLOWER_INITIAL_JITTER_SECS);
        RenameRecoverySchedule {
            initial_delay: Duration::from_secs(LARGE_CLUSTER_FOLLOWER_INITIAL_DELAY_MIN_SECS + initial_jitter),
            idle_interval: Duration::from_secs(LARGE_CLUSTER_FOLLOWER_SCAN_INTERVAL_SECS),
            idle_jitter_ms: LARGE_CLUSTER_FOLLOWER_SCAN_JITTER_SECS * 1_000,
        }
    }
}

/// Recovery is always enabled, independently of the optional maintenance scheduler.
pub fn spawn_table_rename_recovery<S>(server: Arc<S>, shutdown: &CancellationToken) -> CatalogBackgroundTask
where
    S: CatalogServerContext + ?Sized,
{
    CatalogBackgroundTask::start(shutdown, move |cancellation| async move {
        loop {
            if cancellation.is_cancelled() {
                return;
            }
            if let Some(object_store) = server.installed_object_store() {
                let endpoints = object_store.instance_endpoints().unwrap_or_else(|| object_store.endpoints());
                let total_drives: usize = endpoints.as_ref().iter().map(|pool| pool.endpoints.as_ref().len()).sum();
                let is_pool0_leader = endpoints
                    .as_ref()
                    .first()
                    .and_then(|pool| pool.endpoints.as_ref().first())
                    .is_some_and(|ep| ep.is_local);
                let schedule = rename_recovery_schedule_for_topology(total_drives, is_pool0_leader);
                let store = ObjectTableCatalogStore::new(EcStoreTableCatalogObjectBackend::new(object_store));
                run_with_schedule(store, cancellation, schedule).await;
                return;
            }
            if !wait(&cancellation, Duration::from_secs(1)).await {
                return;
            }
        }
    })
}

fn wait(cancellation: &CancellationToken, delay: Duration) -> BoxFuture<'_, bool> {
    Box::pin(async move {
        tokio::select! {
            biased;
            _ = cancellation.cancelled() => false,
            _ = tokio::time::sleep(delay) => true,
        }
    })
}

// Decode failures can contain persisted values; log only their error category.
fn recovery_error_kind(error: &TableCatalogStoreError) -> &'static str {
    match error {
        TableCatalogStoreError::NotFound(_)
        | TableCatalogStoreError::NamespaceNotFound(_)
        | TableCatalogStoreError::TableNotFound(_) => "not_found",
        TableCatalogStoreError::AlreadyExists(_) => "already_exists",
        TableCatalogStoreError::Conflict(_) => "conflict",
        TableCatalogStoreError::Invalid(_) => "invalid",
        TableCatalogStoreError::Unsupported(_) => "unsupported",
        TableCatalogStoreError::Unavailable(_) => "unavailable",
        TableCatalogStoreError::LockUnavailable { .. } => "lock_unavailable",
        TableCatalogStoreError::Internal(_) => "internal",
        TableCatalogStoreError::Io { .. } => "io",
    }
}

struct Retry {
    after: Instant,
    delay: Duration,
}

#[derive(Default)]
struct RecoveryScan {
    cursor: Option<String>,
    retries: BTreeMap<String, Retry>,
    discovery_degraded: bool,
}

impl RecoveryScan {
    fn pass<'a, B: TableCatalogObjectBackend>(
        &'a mut self,
        store: &'a ObjectTableCatalogStore<B>,
        cancellation: &'a CancellationToken,
    ) -> BoxFuture<'a, ()> {
        Box::pin(async move {
            let mut buckets = BTreeSet::new();
            let mut discovery_failed = false;
            for _ in 0..SCAN_BATCH_SIZE {
                let previous = self.cursor.clone();
                // Discovery only lists and reads. Its cursor is local to this worker,
                // so a restart can rediscover every pending intent from the beginning.
                let entry = tokio::select! {
                    biased;
                    _ = cancellation.cancelled() => return,
                    entry = store.next_table_bucket_for_rename_recovery(&mut self.cursor) => entry,
                };
                match entry {
                    Ok(Some(entry)) => {
                        if entry.active_rename_id.is_none() {
                            self.retries.remove(&entry.table_bucket);
                        } else if self
                            .retries
                            .get(&entry.table_bucket)
                            .is_none_or(|retry| Instant::now() >= retry.after)
                        {
                            buckets.insert(entry.table_bucket);
                        }
                    }
                    Ok(None) => break,
                    Err(error) => {
                        discovery_failed = true;
                        if !self.discovery_degraded {
                            warn!(
                                event = EVENT_RENAME_RECOVERY,
                                component = LOG_COMPONENT,
                                subsystem = LOG_SUBSYSTEM,
                                state = "deferred",
                                reason = "discovery_failed",
                                error_type = recovery_error_kind(&error),
                                "Table rename recovery discovery failed"
                            );
                            self.discovery_degraded = true;
                        }
                        // A listing failure cannot advance; retry on the next tick.
                        // Invalid entries already advanced past their bucket directory.
                        if previous == self.cursor {
                            break;
                        }
                    }
                }
            }
            if !discovery_failed {
                self.discovery_degraded = false;
            }
            let recoveries = stream::iter(buckets)
                .map(|bucket| async move {
                    if cancellation.is_cancelled() {
                        return (bucket, None);
                    }
                    let result = store.recover_pending_table_rename(&bucket).await;
                    (bucket, Some(result))
                })
                .buffer_unordered(RECOVERY_CONCURRENCY);
            tokio::pin!(recoveries);
            // Never cancel a started recovery: its publication lease must cover every
            // in-flight storage write, including shutdown and ambiguous write results.
            while let Some((bucket, result)) = recoveries.next().await {
                match result {
                    Some(Ok(())) => {
                        self.retries.remove(&bucket);
                        info!(event = EVENT_RENAME_RECOVERY, component = LOG_COMPONENT, subsystem = LOG_SUBSYSTEM,
                            bucket = %bucket, state = "completed", "Table rename recovery completed");
                    }
                    Some(Err(error)) => {
                        let delay = self
                            .retries
                            .get(&bucket)
                            .map_or(INITIAL_RETRY_DELAY, |retry| (retry.delay * 2).min(MAX_RETRY_DELAY));
                        if !self.retries.contains_key(&bucket)
                            && self.retries.len() >= RETRY_CACHE_SIZE
                            && let Some(oldest) = self
                                .retries
                                .iter()
                                .min_by_key(|(_, retry)| retry.after)
                                .map(|(key, _)| key.clone())
                        {
                            self.retries.remove(&oldest);
                        }
                        self.retries.insert(
                            bucket.clone(),
                            Retry {
                                after: Instant::now() + delay,
                                delay,
                            },
                        );
                        warn!(event = EVENT_RENAME_RECOVERY, component = LOG_COMPONENT, subsystem = LOG_SUBSYSTEM,
                            bucket = %bucket, state = "deferred", reason = "recovery_failed", retry_delay_secs = delay.as_secs(), error_type = recovery_error_kind(&error),
                            "Table rename recovery will retry");
                    }
                    None => {}
                }
            }
        })
    }
}

pub fn run<B: TableCatalogObjectBackend>(
    store: ObjectTableCatalogStore<B>,
    cancellation: CancellationToken,
) -> BoxFuture<'static, ()> {
    run_with_schedule(
        store,
        cancellation,
        RenameRecoverySchedule {
            initial_delay: Duration::ZERO,
            idle_interval: SCAN_INTERVAL,
            idle_jitter_ms: 1_000,
        },
    )
}

fn run_with_schedule<B: TableCatalogObjectBackend>(
    store: ObjectTableCatalogStore<B>,
    cancellation: CancellationToken,
    schedule: RenameRecoverySchedule,
) -> BoxFuture<'static, ()> {
    Box::pin(async move {
        if !schedule.initial_delay.is_zero() && !wait(&cancellation, schedule.initial_delay).await {
            return;
        }
        let mut scan = RecoveryScan::default();
        loop {
            scan.pass(&store, &cancellation).await;
            let jitter_ms = if schedule.idle_jitter_ms > 0 {
                rand::random_range(0..=schedule.idle_jitter_ms)
            } else {
                0
            };
            let delay = schedule.idle_interval + Duration::from_millis(jitter_ms);
            if !wait(&cancellation, delay).await {
                return;
            }
        }
    })
}

#[cfg(test)]
mod schedule_tests {
    use super::*;

    #[test]
    fn rename_recovery_schedule_scales_for_large_clusters() {
        let small = rename_recovery_schedule_for_topology(64, false);
        assert_eq!(small.initial_delay, Duration::ZERO);
        assert_eq!(small.idle_interval, SCAN_INTERVAL);

        let leader = rename_recovery_schedule_for_topology(4096, true);
        assert_eq!(leader.initial_delay, LARGE_CLUSTER_LEADER_INITIAL_DELAY);
        assert_eq!(leader.idle_interval, LARGE_CLUSTER_LEADER_SCAN_INTERVAL);

        let follower = rename_recovery_schedule_for_topology(4096, false);
        assert!(follower.initial_delay >= Duration::from_secs(LARGE_CLUSTER_FOLLOWER_INITIAL_DELAY_MIN_SECS));
        assert!(
            follower.initial_delay
                <= Duration::from_secs(
                    LARGE_CLUSTER_FOLLOWER_INITIAL_DELAY_MIN_SECS + LARGE_CLUSTER_FOLLOWER_INITIAL_JITTER_SECS
                )
        );
        assert_eq!(follower.idle_interval, Duration::from_secs(LARGE_CLUSTER_FOLLOWER_SCAN_INTERVAL_SECS));
    }
}
