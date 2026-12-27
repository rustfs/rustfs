// Copyright 2026 RustFS Team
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

//! Fuzzing for `rustfs-kvcache` binary segment format / differential KV store
//! and `rustfs-object-data-cache` write-anchor isolation & generational index invariants.

use std::collections::BTreeMap;
use std::fs;
use std::time::Duration;

use arbitrary::Unstructured;
use bytes::Bytes;
use rustfs_kvcache::{
    AlignedBuf, BLOCK_SIZE, KvStore, ListItem, MAX_KEY_LEN, PutOutcome, SegmentFile, SegmentWriter, StoreOptions, Watermarks,
    WriterOptions, entry_footprint, scan_segment, segment_file_name,
};
use rustfs_object_data_cache::entry::ObjectDataCacheEntry;
use rustfs_object_data_cache::key::{ObjectDataCacheBodyVariant, ObjectDataCacheIdentity, ObjectDataCacheKey};
use rustfs_object_data_cache::starshard_index::StarshardIdentityIndex;
use rustfs_object_data_cache::{
    ObjectDataCache, ObjectDataCacheConfig, ObjectDataCacheFillResult, ObjectDataCacheGetRequest,
    ObjectDataCacheInvalidationReason, ObjectDataCacheLookup, ObjectDataCacheMode, select_effective_memory,
};
use tempfile::TempDir;

const MAX_RAW_SEGMENT_BYTES: usize = 8 * BLOCK_SIZE;

pub fn fuzz_kv_and_object_cache(data: &[u8]) {
    let mut u = Unstructured::new(data);

    // 1. AlignedBuf page-alignment & zero-initialization invariants.
    let alloc_len: usize = u.int_in_range(0..=16 * 1024).unwrap_or(4096);
    let aligned = AlignedBuf::zeroed(alloc_len);
    assert_eq!((aligned.as_ptr() as usize) % BLOCK_SIZE, 0);
    assert_eq!(aligned.len() % BLOCK_SIZE, 0);
    assert!(aligned.len() >= alloc_len.max(1));
    assert!(aligned.iter().all(|&b| b == 0));

    let _ = entry_footprint(u.arbitrary().unwrap_or(0));
    let _ = segment_file_name(u.arbitrary().unwrap_or(1));

    let wm = Watermarks {
        high: f64::from(u.arbitrary::<u8>().unwrap_or(85)) / 100.0,
        low: f64::from(u.arbitrary::<u8>().unwrap_or(70)) / 100.0,
        emergency: f64::from(u.arbitrary::<u8>().unwrap_or(95)) / 100.0,
    };
    let _ = wm.validate();

    // 2. Raw untrusted binary segment scan (exercises decode_trailer, decode_footer OOM guard, decode_entry_header).
    if let Ok(dir) = TempDir::new() {
        let seg_path = dir.path().join("raw.seg");
        let blocks = u.int_in_range(4..=8).unwrap_or(4);
        let seg_size = blocks * BLOCK_SIZE;
        let mut raw_buf = vec![0u8; seg_size];
        let copy_len = data.len().min(MAX_RAW_SEGMENT_BYTES).min(seg_size);
        // Place fuzz bytes at both the header and trailer/footer regions of the segment!
        let half = copy_len / 2;
        raw_buf[..half].copy_from_slice(&data[..half]);
        let tail_len = copy_len - half;
        if tail_len > 0 {
            let tail_start = seg_size - tail_len;
            raw_buf[tail_start..].copy_from_slice(&data[half..copy_len]);
        }
        if fs::write(&seg_path, &raw_buf).is_ok() {
            let _ = scan_segment(&seg_path, 1, false);
        }

        // 3. Sealed SegmentWriter -> scan_segment -> SegmentFile::read_value + bitrot detection + KvStore differential model.
        exercise_kvcache_differential(&mut u, dir.path());
    }

    // 4. `rustfs-object-data-cache` effective memory math, generational StarshardIdentityIndex, and write-anchor isolation.
    exercise_object_data_cache(&mut u);
}

fn exercise_kvcache_differential(u: &mut Unstructured<'_>, root: &std::path::Path) {
    let seg_dir = root.join("seg");
    if fs::create_dir_all(&seg_dir).is_err() {
        return;
    }
    let wopts = WriterOptions {
        segment_bytes: (8 * BLOCK_SIZE) as u64,
        direct_io: false,
        sync_on_seal: false,
    };
    if let Ok(mut writer) = SegmentWriter::create(&seg_dir, 7, wopts) {
        let payload = u.bytes(u.len().min(1024)).unwrap_or(b"kv-payload").to_vec();
        if let Ok(Some(off)) = writer.append("alpha/key1", &payload, 1000) {
            let _ = writer.append_tombstone("alpha/deleted", 1001);
            writer.seal(1002).expect("seal segment");
            let seg_file_path = seg_dir.join(segment_file_name(7));
            let scanned = scan_segment(&seg_file_path, 7, false).expect("scan sealed segment");
            assert!(scanned.sealed);
            assert_eq!(scanned.entries.len(), 2);
            let (_, ref meta0) = scanned.entries[0];
            let reader = SegmentFile::open(&seg_file_path, 7, false).expect("open segment file");
            let read_back = reader
                .read_value(off, meta0.value_len, meta0.value_crc)
                .expect("read intact value");
            assert_eq!(&read_back[..payload.len()], payload.as_slice());
            if !payload.is_empty() {
                assert!(reader.read_value(off, meta0.value_len, meta0.value_crc ^ 1).is_err());
            }
        }
    }

    let store_dir = root.join("store");
    if fs::create_dir_all(&store_dir).is_err() {
        return;
    }
    let sopts = StoreOptions {
        segment_bytes: (16 * BLOCK_SIZE) as u64,
        direct_io: false,
        sync_on_seal: false,
    };
    let Ok((store, _)) = KvStore::open(sopts, vec![store_dir], 1_000) else {
        return;
    };

    let mut oracle: BTreeMap<String, Vec<u8>> = BTreeMap::new();
    let op_count: usize = u.int_in_range(1..=10).unwrap_or(4);
    for step in 0..op_count {
        let op: u8 = u.int_in_range(0..=2).unwrap_or(0);
        let key = sanitize_kv_key(u);
        match op {
            0 => {
                let val_len: usize = u.int_in_range(0..=256).unwrap_or(16);
                let val = u.bytes(u.len().min(val_len)).unwrap_or(b"v").to_vec();
                if let Ok(outcome) = store.put(0, &key, &val, 1_000 + step as u64) {
                    match outcome {
                        PutOutcome::Written => {
                            assert!(!oracle.contains_key(&key));
                            oracle.insert(key, val);
                        }
                        PutOutcome::Exists => {
                            assert!(oracle.contains_key(&key));
                        }
                    }
                }
            }
            1 => {
                let got = store.get(&key).expect("KvStore::get");
                match (got, oracle.get(&key)) {
                    (Some(v), Some(expected)) => assert_eq!(v.as_slice(), expected.as_slice()),
                    (None, None) => {}
                    (lhs, rhs) => panic!(
                        "KvStore::get diverged from oracle for {key:?}: got_some={} expected_some={}",
                        lhs.is_some(),
                        rhs.is_some()
                    ),
                }
            }
            _ => {
                let deleted = store.delete(&key, 1_000 + step as u64).expect("KvStore::delete");
                let expected_del = oracle.remove(&key).is_some();
                assert_eq!(deleted, expected_del);
            }
        }
    }

    let max_list: usize = u.int_in_range(1..=16).unwrap_or(8);
    let listed = store.list("", Some("/"), None, max_list);
    assert!(listed.len() <= max_list);
    for win in listed.windows(2) {
        fn item_name(item: &ListItem) -> &str {
            match item {
                ListItem::Entry(k, _) | ListItem::Prefix(k) => k.as_str(),
            }
        }
        assert!(item_name(&win[0]) < item_name(&win[1]), "KvStore::list output must be strictly sorted");
    }
}

fn exercise_object_data_cache(u: &mut Unstructured<'_>) {
    let host_total: u64 = u.arbitrary().unwrap_or(16 * 1024 * 1024 * 1024);
    let host_avail: u64 = u.arbitrary().unwrap_or(8 * 1024 * 1024 * 1024);
    let cgroup: Option<(u64, u64)> = u.arbitrary().ok();
    let eff = select_effective_memory(host_total, host_avail, cgroup);
    assert!(
        eff.available_bytes <= eff.total_bytes,
        "effective available memory ({}) exceeded total memory ({})",
        eff.available_bytes,
        eff.total_bytes
    );

    let body_bytes = Bytes::copy_from_slice(u.bytes(u.len().min(512)).unwrap_or(b"cached-object-body"));
    let key1 = ObjectDataCacheKey::with_write_anchors(
        "bkt",
        "dir/obj.bin",
        Some("v1"),
        "\"etag1\"",
        body_bytes.len() as u64,
        Some(101),
        1_700_000_000_000_000_000,
        ObjectDataCacheBodyVariant::FullObjectPlainV1,
    );
    let entry = ObjectDataCacheEntry::new(body_bytes.clone());
    let _ = entry.estimated_weight(&key1);

    crate::shared_runtime().block_on(async {
        // Generational anti-stale-eviction invariant on StarshardIdentityIndex.
        let idx = StarshardIdentityIndex::new(3);
        let id = ObjectDataCacheIdentity::new("bkt", "dir/obj.bin");
        let _ = idx.insert(id.clone(), key1.clone(), 1).await;
        let _ = idx.insert(id.clone(), key1.clone(), 2).await;
        assert!(
            !idx.remove_evicted_key(&id, &key1, 1).await,
            "stale eviction token=1 must not remove newer generation token=2"
        );
        assert!(idx.contains_key(&id, &key1).await);
        assert!(idx.remove_evicted_key(&id, &key1, 2).await);
        assert!(!idx.contains_key(&id, &key1).await);

        // Full ObjectDataCache write-anchor isolation, size-mismatch guard, and invalidation completeness.
        let cfg = ObjectDataCacheConfig {
            mode: ObjectDataCacheMode::FillMaterializeEnabled,
            max_bytes: 2 * 1024 * 1024,
            max_memory_percent: 5,
            max_entry_bytes: 64 * 1024,
            ttl: Duration::from_secs(60),
            time_to_idle: Duration::from_secs(30),
            min_free_memory_percent: 0, // deterministic: disable background host memory polling
            fill_concurrency_per_cpu: 2,
            fill_concurrency_max: 8,
            identity_keys_max: 4,
        };
        let cache = ObjectDataCache::new(cfg).expect("valid ObjectDataCacheConfig");

        let req_v1 = ObjectDataCacheGetRequest {
            bucket: "bkt",
            object: "dir/obj.bin",
            version_id: None,
            etag: "\"same-etag\"",
            size: body_bytes.len() as u64,
            data_dir_u128: Some(0xAAAA),
            mod_time_unix_nanos: 100,
            body_variant: ObjectDataCacheBodyVariant::FullObjectPlainV1,
        };
        let plan_v1 = cache.plan_get(req_v1.clone());

        // Size mismatch must be rejected cleanly.
        let wrong_size = Bytes::from(vec![0xAB; body_bytes.len() + 1]);
        assert_eq!(
            cache.fill_body(&plan_v1, wrong_size).await,
            ObjectDataCacheFillResult::SkippedSizeMismatch
        );

        assert_eq!(cache.fill_body(&plan_v1, body_bytes.clone()).await, ObjectDataCacheFillResult::Inserted);
        assert_eq!(cache.lookup_body(&plan_v1).await, ObjectDataCacheLookup::Hit(body_bytes));

        // Same bucket/object/etag/size with a newer `data_dir_u128` write anchor MUST NOT hit stale v1!
        let mut req_v2 = req_v1;
        req_v2.data_dir_u128 = Some(0xBBBB);
        let plan_v2 = cache.plan_get(req_v2);
        assert_eq!(cache.lookup_body(&plan_v2).await, ObjectDataCacheLookup::Miss);

        // Prefix invalidation must purge cached entries under `"dir/"`.
        let _ = cache
            .invalidate_prefix("bkt", "dir/", ObjectDataCacheInvalidationReason::AfterDeleteSuccess)
            .await;
        assert_eq!(cache.lookup_body(&plan_v1).await, ObjectDataCacheLookup::Miss);
    });
}

fn sanitize_kv_key(u: &mut Unstructured<'_>) -> String {
    let raw = u.arbitrary::<String>().unwrap_or_default();
    let filtered: String = raw
        .chars()
        .filter(|c| c.is_ascii_alphanumeric() || matches!(c, '/' | '-' | '_' | '.'))
        .take(MAX_KEY_LEN.min(48))
        .collect();
    if filtered.is_empty() {
        "default/key".to_string()
    } else {
        filtered
    }
}
