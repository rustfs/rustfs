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

#![recursion_limit = "256"]
mod storage_api;

use rustfs_heal::heal::storage::{ECStoreHealStorage, HealStorageAPI};
use rustfs_heal_contracts::heal_channel::{HealOpts, HealScanMode};
use rustfs_heal_contracts::outcome::HealObjectDisposition;
use storage_api::endpoint_index::{ECStore, Endpoint, EndpointServerPools, Endpoints, PoolEndpoints, init_local_disks};
use storage_api::integration::{
    BucketOperations as _, MakeBucketOptions, ObjectIO as _, ObjectOperations as _, ObjectOptions, PutObjReader,
    ShardIntegrityWriteMode, WriteCompletion,
};
use storage_api::pool_metadata::init_bucket_metadata_sys;
use tokio::io::AsyncReadExt;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_mrf_targets_historical_null_not_latest() {
    let temp = tempfile::tempdir().unwrap();
    let mut pools = Vec::new();
    for pool in 0..2 {
        let mut endpoints = Vec::new();
        for disk in 0..4 {
            let path = temp.path().join(format!("pool{pool}-disk{disk}"));
            std::fs::create_dir_all(&path).unwrap();
            let mut endpoint = Endpoint::try_from(path.to_str().unwrap()).unwrap();
            endpoint.set_pool_index(pool);
            endpoint.set_set_index(0);
            endpoint.set_disk_index(disk);
            endpoints.push(endpoint);
        }
        pools.push(PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 4,
            endpoints: Endpoints::from(endpoints),
            cmd_line: format!("mrf-null-pool-{pool}"),
            platform: "test".to_string(),
        });
    }
    let endpoint_pools = EndpointServerPools::from(pools);
    init_local_disks(endpoint_pools.clone()).await.unwrap();
    let shutdown = CancellationToken::new();
    let store = ECStore::new("127.0.0.1:0".parse().unwrap(), endpoint_pools, shutdown.clone())
        .await
        .unwrap();
    init_bucket_metadata_sys(store.clone(), vec![]).await;
    let bucket = "mrf-historical-null";
    let key = "object";
    store.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
    let incarnation = store.bucket_incarnation_id_from_disk(bucket).await.unwrap();
    let set = store.pools[1].get_disks_by_key(key);
    let opts = HealOpts {
        pool: Some(1),
        set: Some(set.set_index),
        scan_mode: HealScanMode::Deep,
        recreate: true,
        update_parity: true,
        ..Default::default()
    };
    let mut write = ObjectOptions {
        write_completion: WriteCompletion::TailDrained,
        shard_integrity_write_mode: Some(ShardIntegrityWriteMode::Legacy),
        ..Default::default()
    };
    let old = vec![0x11; 1024 * 1024 + 37];
    let new = vec![0x22; 65539];
    set.put_object(bucket, key, &mut PutObjReader::from_vec(old.clone()), &write)
        .await
        .unwrap();
    let object_dir = temp.path().join("pool1-disk0").join(bucket).join(key);
    let shard = std::fs::read_dir(object_dir)
        .unwrap()
        .map(|entry| entry.unwrap().path().join("part.1"))
        .find(|path| path.is_file())
        .expect("external null-version shard");
    write.versioned = true;
    let latest = set
        .put_object(bucket, key, &mut PutObjReader::from_vec(new.clone()), &write)
        .await
        .unwrap()
        .version_id
        .unwrap();
    assert!(!latest.is_nil());
    assert!(
        store
            .heal_mrf_object_at_incarnation(bucket, key, "", Uuid::new_v4(), &opts)
            .await
            .is_err()
    );
    for (dry_run, no_lock) in [(true, false), (false, true)] {
        let diagnostic = HealOpts {
            dry_run,
            no_lock,
            ..opts
        };
        let observed = store
            .heal_mrf_object_at_incarnation(bucket, key, "", incarnation, &diagnostic)
            .await
            .unwrap();
        assert!(observed.error.is_none(), "{:?}", observed.error);
        assert_eq!(observed.item.resolved_version_id, Some([0; 16]));
        assert!(observed.item.version_id.is_empty());
        assert!(observed.absence.is_none());
        let absent = store
            .heal_mrf_object_at_incarnation(bucket, "absent", "", incarnation, &diagnostic)
            .await
            .unwrap();
        assert!(absent.absence.is_none());
    }
    let storage = ECStoreHealStorage::new(store.clone());
    for (selector, expected) in [(None, Uuid::nil()), (Some(latest.to_string().as_str()), latest)] {
        let result = storage
            .heal_mrf_object_at_incarnation(bucket, key, selector, incarnation, &opts)
            .await
            .unwrap();
        assert!(result.error.is_none(), "{:?}", result.error);
        assert_eq!(result.item.resolved_version_id, Some(*expected.as_bytes()));
        assert_eq!(result.item.version_id, selector.unwrap_or_default());
        assert!(result.item.legacy_identity_unverified);
        assert!(result.receipt.is_none(), "legacy bytes must not earn a verified receipt");
    }
    // Drop one historical shard only after the newer version is durable.
    tokio::fs::remove_file(&shard).await.unwrap();
    let repair = storage
        .heal_mrf_object_at_incarnation(bucket, key, None, incarnation, &opts)
        .await
        .unwrap();
    assert!(repair.error.is_none(), "{:?}", repair.error);
    assert_eq!(repair.item.resolved_version_id, Some([0; 16]));
    assert_eq!(repair.item.drives_healed(), Some(1));
    assert!(repair.receipt.is_none());
    assert!(shard.is_file());
    for (version_id, expected) in [(Some(Uuid::nil().to_string()), old), (None, new)] {
        let read = ObjectOptions {
            version_id,
            versioned: true,
            ..Default::default()
        };
        let mut reader = set
            .get_object_reader(bucket, key, None, Default::default(), &read)
            .await
            .unwrap();
        let mut data = Vec::new();
        reader.stream.read_to_end(&mut data).await.unwrap();
        assert!(data == expected);
    }
    let absent = store
        .heal_mrf_object_at_incarnation(bucket, "absent", "", incarnation, &opts)
        .await
        .unwrap();
    assert!(absent.error.is_none());
    assert_eq!(absent.absence.unwrap().version_id, "");

    let marker = set.delete_object(bucket, key, write).await.unwrap();
    assert!(marker.delete_marker);
    let result = store
        .heal_mrf_object_at_incarnation(bucket, key, "", incarnation, &opts)
        .await
        .unwrap();
    assert!(result.error.is_none());
    assert_eq!(result.item.resolved_version_id, Some([0; 16]));
    assert!(
        set.get_object_reader(bucket, key, None, Default::default(), &ObjectOptions::default())
            .await
            .is_err()
    );
    // Purging only the historical slot must let the original intent retire.
    set.delete_object(
        bucket,
        key,
        ObjectOptions {
            versioned: true,
            version_id: Some(Uuid::nil().to_string()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let purged = storage
        .heal_mrf_object_at_incarnation(bucket, key, None, incarnation, &opts)
        .await
        .unwrap();
    assert!(purged.error.is_none(), "{:?}", purged.error);
    let receipt = purged.receipt.expect("all drives confirmed the null slot is absent");
    assert_eq!(receipt.disposition, HealObjectDisposition::AuthoritativelyAbsent);
    assert_eq!(receipt.identity.version_id, None);
    assert_eq!(receipt.identity.bucket_incarnation_id, Some(incarnation));
    assert_eq!(receipt.identity.pool_index, opts.pool);
    assert_eq!(receipt.identity.set_index, opts.set);
    let read = ObjectOptions {
        versioned: true,
        version_id: Some(latest.to_string()),
        ..Default::default()
    };
    let mut reader = set
        .get_object_reader(bucket, key, None, Default::default(), &read)
        .await
        .unwrap();
    let mut data = Vec::new();
    reader.stream.read_to_end(&mut data).await.unwrap();
    assert!(data == vec![0x22; 65539]);
    shutdown.cancel();
}
