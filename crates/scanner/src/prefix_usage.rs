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

//! Prefix-level bucket usage for admin/console consumers (rustfs/backlog#1872,
//! MinIO `loadPrefixUsageFromBackend` parity).
//!
//! The per-bucket, per-set `.usage-cache.bin` objects already hold a
//! path-keyed prefix tree; this module reads every set's copy through that
//! set's own object layer (the hash-routed store path would always land on
//! one set), aggregates the overlapping trees, and serves the result from a
//! bounded 30-second cache. Bucket writes poke the cache through the
//! dirty-usage hook so a fresh scan is visible immediately.

use crate::data_usage_define::{DATA_USAGE_CACHE_NAME, DataUsageCache, DataUsageScanIdentity};
use crate::error::ScannerError;
use crate::storage_api::owner::{
    EcstoreSetDisks, EcstoreStore, ecstore_is_reserved_or_invalid_bucket, ecstore_resolve_object_store_handle,
    register_prefix_usage_invalidation_hook,
};
use futures::future::join_all;
use rustfs_data_usage::{PrefixUsageEntry, PrefixUsageQuery, PrefixUsageSummary};
use std::collections::HashMap;
use std::sync::{Arc, Mutex, Once};
use std::time::{Duration, SystemTime};
use tracing::{debug, warn};
use uuid::Uuid;

const LOG_COMPONENT_SCANNER: &str = "scanner";
const LOG_SUBSYSTEM_PREFIX_USAGE: &str = "prefix_usage";
const EVENT_PREFIX_USAGE_CACHE_STATE: &str = "prefix_usage_cache_state";

/// How long a computed breakdown stays fresh. MinIO uses the same 30s for
/// its prefix-usage cache; bucket writes additionally invalidate on the spot.
const CACHE_TTL: Duration = Duration::from_secs(30);
/// Hard entry cap for the result cache; exceeded, expired entries go first
/// and the map clears rather than growing past the bound.
const CACHE_MAX_ENTRIES: usize = 128;
/// Per-set cache read budget. The underlying loader retries for up to a
/// minute per attempt on backend errors — far too long for an admin GET, so
/// a slow set degrades to "not reporting" instead of stalling the caller.
const PER_SET_LOAD_TIMEOUT: Duration = Duration::from_secs(5);

/// Aggregated prefix-usage answer across every erasure set.
#[derive(Clone, Debug, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub struct BucketPrefixUsageResponse {
    pub bucket: String,
    pub prefix: String,
    pub usage: PrefixUsageSummary,
    /// Every reporting set's prefix entry was compacted: the aggregate is
    /// valid, the sub-prefix breakdown is empty on disk.
    pub compacted: bool,
    /// The sub-prefix breakdown is incomplete: at least one reporting set
    /// had the prefix compacted (or absent while others found it), so its
    /// objects cannot be attributed to a sub-prefix.
    pub sub_prefixes_partial: bool,
    /// The breakdown exceeded the caller's entry limit; largest remain.
    pub truncated: bool,
    pub sub_prefixes: Vec<PrefixUsageEntry>,
    /// Sets whose cache held this bucket and prefix.
    pub sets_reporting: usize,
    pub sets_total: usize,
    /// Newest `last_update` across reporting sets, unix seconds.
    pub last_update_unix_secs: Option<u64>,
}

#[derive(Clone)]
struct CachedResponse {
    computed_at: std::time::Instant,
    response: Arc<BucketPrefixUsageResponse>,
}

/// Cache key: (lowercased bucket, live bucket incarnation, normalized prefix, max entries).
type PrefixUsageCacheKey = (String, Option<Uuid>, String, usize);
enum PrefixUsageCacheEntry {
    Computing(Arc<()>),
    Ready(CachedResponse),
}

enum PrefixUsageLookup {
    Hit(Arc<BucketPrefixUsageResponse>),
    Compute(Arc<()>),
}

type PrefixUsageCacheMap = Option<HashMap<PrefixUsageCacheKey, PrefixUsageCacheEntry>>;

static PREFIX_USAGE_CACHE: Mutex<PrefixUsageCacheMap> = Mutex::new(None);
static PREFIX_USAGE_INVALIDATION_HOOK_ONCE: Once = Once::new();

pub(crate) fn ensure_prefix_usage_invalidation_hook_registered() {
    PREFIX_USAGE_INVALIDATION_HOOK_ONCE.call_once(|| {
        register_prefix_usage_invalidation_hook(Arc::new(invalidate_prefix_usage_cache));
    });
}

fn set_cache_matches_live_incarnation(scan_identity: Option<DataUsageScanIdentity>, live_incarnation: Option<Uuid>) -> bool {
    matches!(
        (scan_identity, live_incarnation),
        (Some(identity), Some(live)) if !identity.bucket_incarnation.is_nil() && identity.bucket_incarnation == live
    )
}

/// Drop cached results for `bucket` (empty string clears everything). Wired
/// into the dirty-usage recording path so a write makes the next prefix
/// query recompute instead of serving up to `CACHE_TTL` seconds of stale
/// numbers.
pub fn invalidate_prefix_usage_cache(bucket: &str) {
    let mut guard = PREFIX_USAGE_CACHE.lock().unwrap_or_else(|poison| poison.into_inner());
    let Some(map) = guard.as_mut() else {
        return;
    };
    if bucket.is_empty() {
        map.clear();
        return;
    }
    map.retain(|(cached_bucket, ..), _| !cached_bucket.eq_ignore_ascii_case(bucket));
}

/// Query prefix usage for `bucket` (arbitrary `prefix`, empty = whole
/// bucket), merging every erasure set's own cache copy. `max_entries` bounds
/// the sub-prefix rows (largest first).
pub async fn bucket_prefix_usage(
    bucket: &str,
    prefix: &str,
    max_entries: usize,
) -> Result<BucketPrefixUsageResponse, ScannerError> {
    if ecstore_is_reserved_or_invalid_bucket(bucket, true) {
        return Err(ScannerError::Other(format!("invalid bucket name: {bucket}")));
    }
    ensure_prefix_usage_invalidation_hook_registered();
    let store = ecstore_resolve_object_store_handle()
        .ok_or_else(|| ScannerError::Other("object store is not initialized".to_string()))?;
    let live_incarnation = store.bucket_incarnation_id(bucket).await.ok().filter(|id| !id.is_nil());
    let normalized_prefix = prefix.trim_matches('/').to_string();
    let cache_key = (bucket.to_ascii_lowercase(), live_incarnation, normalized_prefix.clone(), max_entries);
    let reservation = match lookup_or_reserve(&cache_key) {
        PrefixUsageLookup::Hit(response) => return Ok((*response).clone()),
        PrefixUsageLookup::Compute(reservation) => reservation,
    };

    let response = Arc::new(compute_prefix_usage(store, bucket, live_incarnation, &normalized_prefix, max_entries).await);
    store_cached(&cache_key, &reservation, response.clone());
    Ok((*response).clone())
}

async fn compute_prefix_usage(
    store: Arc<EcstoreStore>,
    bucket: &str,
    live_incarnation: Option<Uuid>,
    prefix: &str,
    max_entries: usize,
) -> BucketPrefixUsageResponse {
    let sets: Vec<Arc<EcstoreSetDisks>> = store.all_set_disks();
    let sets_total = sets.len();
    let per_set_max_entries = if sets_total <= 1 { max_entries } else { usize::MAX };
    let cache_name = format!("{bucket}/{DATA_USAGE_CACHE_NAME}");

    let per_set = join_all(sets.into_iter().map(|set| {
        let cache_name = cache_name.clone();
        async move {
            let mut cache = DataUsageCache::default();
            // A set that has never scanned this bucket (or cannot be read
            // within the budget) reports nothing — the remaining sets still
            // produce a usable, flagged answer.
            let loaded = match tokio::time::timeout(PER_SET_LOAD_TIMEOUT, cache.load(set, &cache_name)).await {
                Ok(Ok(())) => cache,
                Ok(Err(err)) => {
                    debug!(
                        target: "rustfs::scanner::prefix_usage",
                        event = EVENT_PREFIX_USAGE_CACHE_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_PREFIX_USAGE,
                        bucket = %bucket,
                        state = "set_load_failed",
                        error = %err,
                        "Prefix usage set cache load failed"
                    );
                    return None;
                }
                Err(_) => {
                    warn!(
                        target: "rustfs::scanner::prefix_usage",
                        event = EVENT_PREFIX_USAGE_CACHE_STATE,
                        component = LOG_COMPONENT_SCANNER,
                        subsystem = LOG_SUBSYSTEM_PREFIX_USAGE,
                        bucket = %bucket,
                        state = "set_load_timeout",
                        "Prefix usage set cache load timed out"
                    );
                    return None;
                }
            };
            if loaded.info.name != bucket || !set_cache_matches_live_incarnation(loaded.info.scan_identity, live_incarnation) {
                // Empty, deleted, or prior-incarnation cache: this set has no live data for the bucket.
                return None;
            }
            let last_update = loaded.info.last_update;
            // Fetch all sub-prefixes per set when sets_total > 1 so cross-set
            // aggregation merges every set's contribution before truncating
            // to the caller's max_entries bound.
            let query = loaded.prefix_usage(bucket, prefix, per_set_max_entries);
            Some((query, last_update))
        }
    }))
    .await;

    aggregate_set_prefix_usage(bucket, prefix, max_entries, sets_total, per_set.into_iter().flatten())
}

fn aggregate_set_prefix_usage(
    bucket: &str,
    prefix: &str,
    max_entries: usize,
    sets_total: usize,
    per_set: impl IntoIterator<Item = (Option<PrefixUsageQuery>, Option<SystemTime>)>,
) -> BucketPrefixUsageResponse {
    let mut usage = PrefixUsageSummary::default();
    let mut sub_prefix_map: HashMap<String, PrefixUsageSummary> = HashMap::new();
    let mut sets_reporting = 0usize;
    let mut reporting_but_absent = 0usize;
    let mut any_compacted = false;
    let mut all_compacted = true;
    let mut truncated = false;
    let mut last_update: Option<SystemTime> = None;

    for (query, set_last_update) in per_set {
        // last_update counts every set that has scanned the bucket, even
        // when the prefix itself is absent on that set.
        if let Some(set_last_update) = set_last_update
            && last_update.map(|current| set_last_update > current).unwrap_or(true)
        {
            last_update = Some(set_last_update);
        }
        let Some(query) = query else {
            // The set knows the bucket but not this prefix: legitimate when
            // the prefix's objects all hash to other sets, but it means the
            // breakdown below cannot attribute that set's (zero) objects.
            reporting_but_absent += 1;
            continue;
        };
        sets_reporting += 1;
        usage.merge(&query.usage);
        if query.compacted {
            any_compacted = true;
        } else {
            all_compacted = false;
        }
        truncated |= query.truncated;
        for entry in query.sub_prefixes {
            sub_prefix_map.entry(entry.prefix).or_default().merge(&entry.usage);
        }
    }

    let mut sub_prefixes: Vec<PrefixUsageEntry> = sub_prefix_map
        .into_iter()
        .map(|(prefix, usage)| PrefixUsageEntry { prefix, usage })
        .collect();
    sub_prefixes.sort_by(|left, right| {
        right
            .usage
            .size
            .cmp(&left.usage.size)
            .then_with(|| left.prefix.cmp(&right.prefix))
    });
    // Enforce the caller bound on the merged cross-set breakdown.
    if sub_prefixes.len() > max_entries {
        truncated = true;
        sub_prefixes.truncate(max_entries);
    }

    let found = sets_reporting > 0;
    BucketPrefixUsageResponse {
        bucket: bucket.to_string(),
        prefix: prefix.to_string(),
        usage,
        compacted: found && all_compacted,
        sub_prefixes_partial: any_compacted || reporting_but_absent > 0,
        truncated,
        sub_prefixes,
        sets_reporting,
        sets_total,
        last_update_unix_secs: last_update
            .and_then(|time| time.duration_since(SystemTime::UNIX_EPOCH).ok())
            .map(|dur| dur.as_secs()),
    }
}

fn lookup_or_reserve(key: &PrefixUsageCacheKey) -> PrefixUsageLookup {
    let mut guard = PREFIX_USAGE_CACHE.lock().unwrap_or_else(|poison| poison.into_inner());
    let map = guard.get_or_insert_with(HashMap::new);
    match map.get(key) {
        Some(PrefixUsageCacheEntry::Ready(cached)) if cached.computed_at.elapsed() <= CACHE_TTL => {
            return PrefixUsageLookup::Hit(cached.response.clone());
        }
        Some(PrefixUsageCacheEntry::Computing(reservation)) => return PrefixUsageLookup::Compute(reservation.clone()),
        _ => {}
    }

    if map.len() >= CACHE_MAX_ENTRIES {
        map.retain(|_, entry| !matches!(entry, PrefixUsageCacheEntry::Ready(cached) if cached.computed_at.elapsed() > CACHE_TTL));
        if map.len() >= CACHE_MAX_ENTRIES {
            map.clear();
        }
    }
    let reservation = Arc::new(());
    map.insert(key.clone(), PrefixUsageCacheEntry::Computing(reservation.clone()));
    PrefixUsageLookup::Compute(reservation)
}

fn store_cached(key: &PrefixUsageCacheKey, reservation: &Arc<()>, response: Arc<BucketPrefixUsageResponse>) {
    let mut guard = PREFIX_USAGE_CACHE.lock().unwrap_or_else(|poison| poison.into_inner());
    if let Some(entry) = guard.as_mut().and_then(|map| map.get_mut(key))
        && matches!(entry, PrefixUsageCacheEntry::Computing(owner) if Arc::ptr_eq(owner, reservation))
    {
        // Invalidation or eviction retires the reservation with its entry.
        *entry = PrefixUsageCacheEntry::Ready(CachedResponse {
            computed_at: std::time::Instant::now(),
            response,
        });
    }
}

#[cfg(test)]
mod tests {
    use super::{
        CACHE_MAX_ENTRIES, PREFIX_USAGE_CACHE, PrefixUsageLookup, invalidate_prefix_usage_cache, lookup_or_reserve, store_cached,
    };
    use rustfs_data_usage::PrefixUsageSummary;

    fn response(bucket: &str) -> super::BucketPrefixUsageResponse {
        super::BucketPrefixUsageResponse {
            bucket: bucket.to_string(),
            prefix: String::new(),
            usage: PrefixUsageSummary::default(),
            compacted: false,
            sub_prefixes_partial: false,
            truncated: false,
            sub_prefixes: Vec::new(),
            sets_reporting: 1,
            sets_total: 1,
            last_update_unix_secs: None,
        }
    }

    fn seed(bucket: &str, prefix: &str) {
        let key = (bucket.to_ascii_lowercase(), None, prefix.to_string(), 10);
        if let PrefixUsageLookup::Compute(reservation) = lookup_or_reserve(&key) {
            store_cached(&key, &reservation, std::sync::Arc::new(response(bucket)));
        }
    }

    fn contains(bucket: &str, prefix: &str) -> bool {
        PREFIX_USAGE_CACHE
            .lock()
            .unwrap_or_else(|poison| poison.into_inner())
            .as_ref()
            .is_some_and(|map| map.contains_key(&(bucket.to_ascii_lowercase(), None, prefix.to_string(), 10)))
    }

    /// All cache tests run inside one test to keep the process-global map
    /// free of cross-test ordering (the flake class this module avoids).
    #[test]
    fn invalidation_scopes_to_bucket_and_cache_stays_bounded() {
        invalidate_prefix_usage_cache("");
        seed("alpha", "x");
        seed("beta", "y");

        // Case-insensitive bucket scoping.
        invalidate_prefix_usage_cache("ALPHA");
        assert!(!contains("alpha", "x"));
        assert!(contains("beta", "y"));

        // Wholesale clear.
        invalidate_prefix_usage_cache("");
        assert!(!contains("beta", "y"));

        // A query on the previous generation may finish after its replacement.
        let key = ("alpha".to_owned(), None, "x".to_owned(), 10);
        for invalidate in ["alpha", ""] {
            let PrefixUsageLookup::Compute(old) = lookup_or_reserve(&key) else {
                panic!("expected cold lookup")
            };
            invalidate_prefix_usage_cache(invalidate);
            let PrefixUsageLookup::Compute(new) = lookup_or_reserve(&key) else {
                panic!("expected replacement")
            };
            // A late old result must not claim the replacement's still-computing slot.
            store_cached(&key, &old, std::sync::Arc::new(response("alpha")));
            let expected = std::sync::Arc::new(response("alpha"));
            store_cached(&key, &new, expected.clone());
            store_cached(&key, &old, std::sync::Arc::new(response("alpha")));
            let PrefixUsageLookup::Hit(actual) = lookup_or_reserve(&key) else {
                panic!("expected cached result")
            };
            assert!(std::sync::Arc::ptr_eq(&actual, &expected));
            invalidate_prefix_usage_cache("alpha");
        }

        // Hard cap: overflow clears rather than grows.
        for index in 0..=(CACHE_MAX_ENTRIES / 2) {
            let bucket = format!("cap-bucket-{index}");
            seed(&bucket, "a");
            seed(&bucket, "b");
        }
        let guard = PREFIX_USAGE_CACHE.lock().unwrap_or_else(|poison| poison.into_inner());
        let map = guard.as_ref().expect("seeded");
        assert!(map.len() <= CACHE_MAX_ENTRIES, "cache must stay bounded, got {}", map.len());
    }

    #[test]
    fn multi_set_aggregation_merges_untruncated_set_breakdowns_before_applying_max_entries() {
        use crate::data_usage_define::{DataUsageCache, DataUsageEntry};

        let mut set0 = DataUsageCache::default();
        set0.info.name = "bucket".to_string();
        set0.replace(
            "bucket",
            "",
            DataUsageEntry {
                size: 190,
                objects: 2,
                versions: 2,
                ..Default::default()
            },
        );
        set0.replace(
            "bucket/a",
            "bucket",
            DataUsageEntry {
                size: 100,
                objects: 1,
                versions: 1,
                ..Default::default()
            },
        );
        set0.replace(
            "bucket/b",
            "bucket",
            DataUsageEntry {
                size: 90,
                objects: 1,
                versions: 1,
                ..Default::default()
            },
        );

        let mut set1 = DataUsageCache::default();
        set1.info.name = "bucket".to_string();
        set1.replace(
            "bucket",
            "",
            DataUsageEntry {
                size: 190,
                objects: 2,
                versions: 2,
                ..Default::default()
            },
        );
        set1.replace(
            "bucket/c",
            "bucket",
            DataUsageEntry {
                size: 100,
                objects: 1,
                versions: 1,
                ..Default::default()
            },
        );
        set1.replace(
            "bucket/b",
            "bucket",
            DataUsageEntry {
                size: 90,
                objects: 1,
                versions: 1,
                ..Default::default()
            },
        );

        let q0 = set0.prefix_usage("bucket", "", usize::MAX);
        let q1 = set1.prefix_usage("bucket", "", usize::MAX);
        let merged = super::aggregate_set_prefix_usage("bucket", "", 1, 2, vec![(q0, None), (q1, None)]);
        assert!(merged.truncated);
        assert_eq!(merged.sub_prefixes.len(), 1);
        assert_eq!(merged.sub_prefixes[0].prefix, "b");
        assert_eq!(merged.sub_prefixes[0].usage.size, 180);
        assert_eq!(merged.sub_prefixes[0].usage.objects, 2);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn prefix_usage_rejects_cross_incarnation_and_deleted_bucket_caches() {
        use crate::data_usage_define::{
            DATA_USAGE_CACHE_NAME, DataUsageCache, DataUsageCacheSource, DataUsageEntry, DataUsageScanIdentity,
            DataUsageScanPlanDigest,
        };
        use crate::storage_api::scan::{BucketOperations as _, DeleteBucketOptions, MakeBucketOptions};
        use rustfs_heal_contracts::heal_channel::HealScanMode;

        invalidate_prefix_usage_cache("");
        let (_temp_dir, store) = crate::scanner_io::tests::setup_local_scanner_store(1, 1).await;
        crate::scanner_io::tests::select_test_rpc_store(&store);
        let bucket = "prefix-incarnation-leak";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("create incarnation 1");
        let inc1 = store.bucket_incarnation_id(bucket).await.expect("incarnation 1 id");
        let set = store.pools[0].disk_set[0].clone();
        let cache_name = format!("{bucket}/{DATA_USAGE_CACHE_NAME}");

        let mut old_cache = DataUsageCache::default();
        old_cache.info.name = bucket.to_string();
        old_cache.info.source = Some(DataUsageCacheSource::new(0, 0));
        old_cache.info.scan_identity = Some(DataUsageScanIdentity {
            version: 1,
            bucket_incarnation: inc1,
            set_layout: DataUsageScanPlanDigest([1; 32]),
            publication_epoch: 1,
            tier_registry_generation: 0,
            scan_mode: HealScanMode::Normal,
        });
        old_cache.replace(
            bucket,
            "",
            DataUsageEntry {
                size: 500,
                objects: 5,
                versions: 5,
                ..Default::default()
            },
        );
        old_cache.replace(
            &format!("{bucket}/logs"),
            bucket,
            DataUsageEntry {
                size: 500,
                objects: 5,
                versions: 5,
                ..Default::default()
            },
        );
        old_cache
            .save(set.clone(), &cache_name)
            .await
            .expect("save incarnation 1 usage cache");

        // Warm PREFIX_USAGE_CACHE for incarnation 1.
        let before = super::bucket_prefix_usage(bucket, "logs", 10)
            .await
            .expect("query incarnation 1 prefix usage");
        assert_eq!(before.sets_reporting, 1);
        assert_eq!(before.usage.objects, 5);
        assert_eq!(before.usage.size, 500);

        // Delete & recreate bucket with a fresh incarnation (inc2 != inc1).
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete incarnation 1");
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("recreate incarnation 2");
        let inc2 = store.bucket_incarnation_id(bucket).await.expect("incarnation 2 id");
        assert_ne!(inc1, inc2);

        // Re-save the stale inc1 cache file to simulate a set that did not clean it up yet.
        old_cache
            .save(set.clone(), &cache_name)
            .await
            .expect("seed stale inc1 cache on disk");

        // Must neither hit the cached inc1 response nor adopt the stale inc1 disk cache.
        let after_recreate = super::bucket_prefix_usage(bucket, "logs", 10)
            .await
            .expect("query incarnation 2 prefix usage");
        assert_eq!(
            after_recreate.sets_reporting, 0,
            "recreated bucket must not report stale prior-incarnation prefix usage"
        );
        assert_eq!(after_recreate.usage.objects, 0);

        // Repeat with an identity-less legacy disk cache (`scan_identity = None`) while inc2 is live:
        // rows whose incarnation cannot be established must be excluded and never cached under inc2.
        invalidate_prefix_usage_cache(bucket);
        let mut identityless_cache = old_cache.clone();
        identityless_cache.info.scan_identity = None;
        identityless_cache
            .save(set.clone(), &cache_name)
            .await
            .expect("seed identity-less cache for live recreated bucket");
        let after_identityless_live = super::bucket_prefix_usage(bucket, "logs", 10)
            .await
            .expect("query live recreated bucket with identity-less disk cache");
        assert_eq!(
            after_identityless_live.sets_reporting, 0,
            "identity-less same-name cache must not be counted for recreated bucket"
        );
        assert_eq!(after_identityless_live.usage.objects, 0);
        assert_eq!(after_identityless_live.usage.size, 0);

        // Delete bucket completely so live_incarnation is None, with stale scan_identity.is_some() on disk.
        store
            .delete_bucket(bucket, &DeleteBucketOptions::default())
            .await
            .expect("delete incarnation 2");
        old_cache
            .save(set.clone(), &cache_name)
            .await
            .expect("seed stale cache for deleted bucket");
        let after_delete = super::bucket_prefix_usage(bucket, "logs", 10)
            .await
            .expect("query deleted bucket prefix usage");
        assert_eq!(
            after_delete.sets_reporting, 0,
            "deleted bucket (live_incarnation=None) must reject stale cache with scan_identity.is_some()"
        );
        assert_eq!(after_delete.usage.objects, 0);

        // Deleted bucket must also reject an identity-less same-name disk cache.
        invalidate_prefix_usage_cache(bucket);
        identityless_cache
            .save(set, &cache_name)
            .await
            .expect("seed identity-less cache for deleted bucket");
        let after_delete_identityless = super::bucket_prefix_usage(bucket, "logs", 10)
            .await
            .expect("query deleted bucket with identity-less disk cache");
        assert_eq!(
            after_delete_identityless.sets_reporting, 0,
            "deleted bucket (live_incarnation=None) must reject identity-less cache"
        );
        assert_eq!(after_delete_identityless.usage.objects, 0);
        invalidate_prefix_usage_cache("");
    }

    #[test]
    fn set_cache_matches_live_incarnation_requires_matching_non_nil_identity() {
        use crate::data_usage_define::{DataUsageScanIdentity, DataUsageScanPlanDigest};
        use rustfs_heal_contracts::heal_channel::HealScanMode;
        use uuid::Uuid;

        let live = Uuid::new_v4();
        let other = Uuid::new_v4();
        let make_id = |bucket_incarnation| DataUsageScanIdentity {
            version: 1,
            bucket_incarnation,
            set_layout: DataUsageScanPlanDigest([2; 32]),
            publication_epoch: 1,
            tier_registry_generation: 0,
            scan_mode: HealScanMode::Normal,
        };

        assert!(super::set_cache_matches_live_incarnation(Some(make_id(live)), Some(live)));
        assert!(!super::set_cache_matches_live_incarnation(Some(make_id(other)), Some(live)));
        assert!(!super::set_cache_matches_live_incarnation(Some(make_id(Uuid::nil())), Some(live)));
        assert!(!super::set_cache_matches_live_incarnation(Some(make_id(live)), None));
        assert!(!super::set_cache_matches_live_incarnation(None, Some(live)));
        assert!(!super::set_cache_matches_live_incarnation(None, None));
    }
}
