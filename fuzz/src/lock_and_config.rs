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

//! Fuzzing for `rustfs-lock` (`CacheFenceStamp`, `ObjectKey`/`OptimizedObjectKey`, `FastObjectLockManager`
//! & `LocalLock` mutual exclusion), `rustfs-config` (`server_config::Config`/`KVS`), and `rustfs-madmin`.

use std::collections::hash_map::DefaultHasher;
use std::hash::Hash;
use std::str::FromStr;
use std::time::Duration;

use arbitrary::Unstructured;
use rustfs_config::server_config::{Config as ServerConfig, KV, KVS};
use rustfs_config::{EnableState, ScannerSpeed};
use rustfs_lock::fast_lock::{
    BatchLockRequest, FastObjectLockManager, LockConfig, ObjectKey, ObjectLockRequest, OptimizedObjectKey,
};
use rustfs_lock::types::{CacheFenceStamp, LockId, LockRequest};
use rustfs_madmin::heal_commands::HealResultItem;
use rustfs_madmin::info_commands::DiskMetrics;
use rustfs_madmin::on_demand_migration::{OnDemandMigrationAzure, OnDemandMigrationCredentials, OnDemandMigrationGcs};
use rustfs_madmin::service_commands::ServiceTraceOpts;
use rustfs_madmin::site_replication::{PeerSite, SRInfo};
use rustfs_madmin::user::{AddServiceAccountReq, SRSessionPolicy, SRSvcAccCreate, UpdateServiceAccountReq};
use rustfs_madmin::utils::parse_duration;
use uuid::Uuid;

const MAX_BYTES: usize = 32 * 1024;

pub fn fuzz_distributed_lock_and_config(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 2048);

    // 1. `CacheFenceStamp` 27-byte binary codec & domain validation invariants.
    if let Ok(stamp) = CacheFenceStamp::decode(capped) {
        assert_eq!(capped.len(), 27);
        assert!(!stamp.voter_boot_id().is_nil());
        assert!(stamp.shard_index() < 4096);
        assert!(stamp.generation() < u64::MAX);
        let reencoded = stamp.encode();
        assert_eq!(&reencoded[..], capped);
    }

    // 2. Raw JSON decoders across `rustfs-lock`, `rustfs-config`, and `rustfs-madmin`.
    let _ = serde_json::from_slice::<LockRequest>(capped);
    if let Ok(okey) = serde_json::from_slice::<ObjectKey>(capped) {
        verify_object_key_equivalence(&okey);
    }
    if let Ok(cfg) = ServerConfig::unmarshal(capped)
        && let Ok(marshaled) = cfg.marshal()
    {
        let reloaded = ServerConfig::unmarshal(&marshaled).expect("re-unmarshal ServerConfig");
        assert_eq!(reloaded, cfg);
        let _ = cfg.merge();
    }

    // Trust-boundary invariant on `HealResultItem`: internal `#[serde(skip)]` verification flags
    // MUST NEVER be set to true/Some via external JSON deserialization!
    if let Ok(heal_item) = serde_json::from_slice::<HealResultItem>(capped) {
        assert!(!heal_item.integrity_verified);
        assert!(!heal_item.repair_verified);
        assert!(!heal_item.metadata_verified);
        assert!(!heal_item.metadata_repair_verified);
        assert!(!heal_item.legacy_identity_unverified);
        assert!(heal_item.verified_delete_marker_incarnation.is_none());
        assert!(heal_item.resolved_version_id.is_none());
        assert!(heal_item.quorum_selected_data_dir.is_none());
        let _ = heal_item.drives_healed();
        let _ = heal_item.drives_reported();
    }
    let _ = serde_json::from_slice::<DiskMetrics>(capped);
    let _ = serde_json::from_slice::<SRInfo>(capped);
    let _ = serde_json::from_slice::<SRSvcAccCreate>(capped);
    if let Ok(add_sa) = serde_json::from_slice::<AddServiceAccountReq>(capped) {
        let _ = add_sa.validate();
    }
    if let Ok(upd_sa) = serde_json::from_slice::<UpdateServiceAccountReq>(capped) {
        let _ = upd_sa.validate();
    }
    let _ = SRSessionPolicy::from_json(text);

    // 3. String parsers (`parse_duration`, `EnableState`, `ScannerSpeed`, `ServiceTraceOpts`).
    let _ = parse_duration(text);
    let _ = EnableState::from_str(text);
    let _ = ScannerSpeed::parse_str(text);
    let _ = ScannerSpeed::from_env_str(text);
    if let Ok(uri) = text.parse::<hyper::Uri>() {
        let mut trace_opts = ServiceTraceOpts::default();
        let _ = trace_opts.parse_params(&uri);
    }

    // 4. Structured lock state machine, KVS deduplication, and madmin secret-redaction invariants.
    let mut u = Unstructured::new(capped);
    exercise_lock_config_and_madmin(&mut u);
}

fn verify_object_key_equivalence(okey: &ObjectKey) {
    let opt = OptimizedObjectKey::from_object_key(okey);
    assert_eq!(&opt.to_object_key(), okey);
    assert_eq!(opt.shard_index(1024), okey.shard_index(1024));

    let mut h1 = DefaultHasher::new();
    let mut h2 = DefaultHasher::new();
    okey.hash(&mut h1);
    opt.hash(&mut h2);

    let lid = LockId::new(okey.clone());
    assert!(!lid.as_str().is_empty());
    if let Ok(json_bytes) = serde_json::to_vec(okey) {
        let round: ObjectKey = serde_json::from_slice(&json_bytes).expect("ObjectKey serde round-trip");
        assert_eq!(&round, okey);
    }
}

fn exercise_lock_config_and_madmin(u: &mut Unstructured<'_>) {
    // Valid CacheFenceStamp round-trip.
    let mut uuid_bytes: [u8; 16] = u.arbitrary().unwrap_or([1u8; 16]);
    if uuid_bytes == [0u8; 16] {
        uuid_bytes[0] = 1;
    }
    let boot_id = Uuid::from_bytes(uuid_bytes);
    let shard: u16 = u.int_in_range(0..=4095).unwrap_or(0);
    let gen_num: u64 = u.int_in_range(0..=u64::MAX - 1).unwrap_or(1);
    let mut raw_stamp = [0u8; 27];
    raw_stamp[0] = 1;
    raw_stamp[1..17].copy_from_slice(boot_id.as_bytes());
    raw_stamp[17..19].copy_from_slice(&shard.to_le_bytes());
    raw_stamp[19..27].copy_from_slice(&gen_num.to_le_bytes());
    let decoded = CacheFenceStamp::decode(&raw_stamp).expect("valid 27-byte CacheFenceStamp");
    assert_eq!(decoded.encode(), raw_stamp);

    // KVS in-place update without duplicate keys.
    let mut kvs = KVS::new();
    let entry_count: usize = u.int_in_range(1..=8).unwrap_or(3);
    for _ in 0..entry_count {
        let k = format!("key_{}", u.int_in_range(0..=3).unwrap_or(0));
        let v = u
            .arbitrary::<String>()
            .map(|s| crate::clamp_utf8(&s, 48).to_string())
            .unwrap_or_else(|_| "val".to_string());
        kvs.insert(k.clone(), v.clone());
        assert_eq!(kvs.lookup(&k).as_deref(), Some(v.as_str()));
    }
    let keys = kvs.keys();
    let mut dedup = keys.clone();
    dedup.sort();
    dedup.dedup();
    assert_eq!(keys.len(), dedup.len(), "KVS::insert produced duplicate keys");
    let _ = serde_json::to_vec(&KV {
        key: "endpoint".to_string(),
        value: "https://example.com".to_string(),
        hidden_if_empty: false,
    });

    // Secret-redacting Debug checks across `rustfs-madmin` models.
    let canary = "CANARY_MADMIN_SECRET_TOKEN_7719";
    let peer_site = PeerSite {
        name: "site-a".to_string(),
        endpoint: "https://s1:9000".to_string(),
        access_key: "AKIAEXAMPLE".to_string(),
        secret_key: canary.to_string(),
        skip_tls_verify: false,
        ca_cert_pem: canary.to_string(),
    };
    assert!(!format!("{peer_site:?}").contains(canary));

    let odm_creds = OnDemandMigrationCredentials {
        access_key: "AKIAEXAMPLE".to_string(),
        secret_key: canary.to_string(),
        session_token: Some(canary.to_string()),
    };
    let odm_az = OnDemandMigrationAzure {
        account: "acct".to_string(),
        account_key: Some(canary.to_string()),
        sas_token: Some(canary.to_string()),
    };
    let odm_gcs = OnDemandMigrationGcs {
        service_account_json: canary.to_string(),
    };
    assert!(!format!("{odm_creds:?}").contains(canary));
    assert!(!format!("{odm_az:?}").contains(canary));
    assert!(!format!("{odm_gcs:?}").contains(canary));

    // Deterministic `FastObjectLockManager` mutual-exclusion and zero-leak cleanup invariants.
    crate::shared_runtime().block_on(async {
        let lcfg = LockConfig {
            default_acquire_timeout: Duration::from_millis(0),
            default_lock_timeout: Duration::from_secs(30),
            ..LockConfig::default()
        };
        let mgr = FastObjectLockManager::with_config(lcfg);

        let k_idx: u8 = u.int_in_range(0..=2).unwrap_or(0);
        let key_a = ObjectKey::with_version("bkt", format!("obj-{k_idx}"), "v1");
        verify_object_key_equivalence(&key_a);

        let write_nowait = |key: ObjectKey, owner: &'static str| {
            let mut req = ObjectLockRequest::new_write(key, owner);
            req.acquire_timeout = Duration::ZERO;
            req
        };
        let read_nowait = |key: ObjectKey, owner: &'static str| {
            let mut req = ObjectLockRequest::new_read(key, owner);
            req.acquire_timeout = Duration::ZERO;
            req
        };

        // Exclusive write lock must block concurrent read & write locks by a different owner without waiting.
        let write_guard = mgr
            .acquire_lock(write_nowait(key_a.clone(), "owner-1"))
            .await
            .expect("acquire uncontended write lock");
        assert!(mgr.acquire_lock(read_nowait(key_a.clone(), "owner-2")).await.is_err());
        assert!(mgr.acquire_lock(write_nowait(key_a.clone(), "owner-2")).await.is_err());
        drop(write_guard);

        // Shared read locks must coexist for distinct owners while blocking exclusive write locks.
        let r1 = mgr.acquire_lock(read_nowait(key_a.clone(), "reader-1")).await.expect("r1");
        let r2 = mgr.acquire_lock(read_nowait(key_a.clone(), "reader-2")).await.expect("r2");
        assert!(mgr.acquire_lock(write_nowait(key_a.clone(), "writer-3")).await.is_err());

        // `all_or_nothing` batch lock containing an already-locked key must roll back cleanly without leaking partial locks!
        let key_free = ObjectKey::new("bkt", "uncontended-batch-obj");
        let mut batch = BatchLockRequest::new("writer-batch")
            .add_write_lock(key_free.clone())
            .add_write_lock(key_a.clone())
            .with_all_or_nothing(true);
        for item in &mut batch.requests {
            item.acquire_timeout = Duration::ZERO;
        }
        let batch_res = mgr.acquire_locks_batch(batch).await;
        assert!(!batch_res.all_acquired);
        assert!(batch_res.guards.is_empty());
        // `key_free` must remain unlocked because `all_or_nothing` rolled back!
        let free_probe = mgr
            .acquire_lock(write_nowait(key_free, "probe-owner"))
            .await
            .expect("all_or_nothing rollback must release partial locks");
        drop(free_probe);
        drop(r1);
        drop(r2);

        let _ = mgr.cleanup_expired().await;
        assert_eq!(
            mgr.current_lock_counts(),
            (0, 0),
            "FastObjectLockManager leaked active holders or waiters after guard drop"
        );
    });
}
