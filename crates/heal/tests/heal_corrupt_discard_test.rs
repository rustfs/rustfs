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

use http::HeaderMap;
use rustfs_heal::heal::{
    outcome::HealObjectDisposition,
    storage::{ECStoreHealStorage, HealObjectOptions as ObjectOptions, HealPutObjReader as PutObjReader, HealStorageAPI as _},
    task::{HealOptions, HealPriority, HealRequest, HealTask, HealType},
};
use rustfs_heal_contracts::heal_channel::{HealOpts, HealRequestSource, HealScanMode};
use serial_test::serial;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::AsyncReadExt as _;
use uuid::Uuid;

mod storage_api;
use storage_api::integration::{EcstoreStorageError, NamespaceLocking as _, ObjectIO as _};

const EXTERNAL_OBJECT_SIZE: usize = 128 * 1024 + 1;

fn discard_opts() -> HealOpts {
    HealOpts {
        scan_mode: HealScanMode::Deep,
        remove: true,
        pool: Some(0),
        set: Some(0),
        ..Default::default()
    }
}

fn run_with_large_stack<F: std::future::Future<Output = ()> + 'static>(name: &'static str, build: fn() -> F) {
    std::thread::Builder::new()
        .name(name.to_string())
        .stack_size(32 * 1024 * 1024)
        .spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("heal test runtime should build");
            runtime.block_on(build());
        })
        .expect("deep heal test thread should spawn")
        .join()
        .expect("deep heal test thread should finish");
}

struct Fixture {
    _temp: tempfile::TempDir,
    env: rustfs_test_utils::TestECStoreEnv,
    storage: Arc<ECStoreHealStorage>,
}

async fn fixture_with_versioning(bucket: &str, versioned: bool) -> Fixture {
    let temp = tempfile::tempdir().expect("create single-drive disk directory");
    let env = rustfs_test_utils::TestECStoreEnv::builder()
        .disk_count(1)
        .base_dir(temp.path())
        .build()
        .await;
    env.make_bucket(bucket, versioned).await;
    let storage = Arc::new(ECStoreHealStorage::new(env.ecstore.clone()));
    Fixture {
        _temp: temp,
        env,
        storage,
    }
}

async fn single_disk_fixture(bucket: &str) -> Fixture {
    fixture_with_versioning(bucket, true).await
}

async fn put_versioned(env: &rustfs_test_utils::TestECStoreEnv, bucket: &str, key: &str, body: &[u8]) {
    let mut reader = PutObjReader::from_vec(body.to_vec());
    env.ecstore
        .put_object(
            bucket,
            key,
            &mut reader,
            &ObjectOptions {
                versioned: true,
                ..Default::default()
            },
        )
        .await
        .expect("write versioned object");
    let lock = env.ecstore.new_ns_lock(bucket, key).await.expect("fixture namespace lock");
    let settled = lock
        .get_write_lock(Duration::from_secs(30))
        .await
        .expect("PUT publication must finish");
    drop(settled);
}

async fn put_unversioned(env: &rustfs_test_utils::TestECStoreEnv, bucket: &str, key: &str, body: &[u8]) {
    let mut reader = PutObjReader::from_vec(body.to_vec());
    env.ecstore
        .put_object(bucket, key, &mut reader, &ObjectOptions::default())
        .await
        .expect("write unversioned object");
    let lock = env.ecstore.new_ns_lock(bucket, key).await.expect("fixture namespace lock");
    let settled = lock
        .get_write_lock(Duration::from_secs(30))
        .await
        .expect("PUT publication must finish");
    drop(settled);
}

async fn corrupt_object_index(env: &rustfs_test_utils::TestECStoreEnv, bucket: &str, key: &str) -> (PathBuf, PathBuf) {
    let object_dir = env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let original = tokio::fs::read(&meta_path).await.expect("read original xl.meta");
    assert!(!original.is_empty(), "fixture xl.meta must be nonempty");
    let damaged = b"damaged but nonempty index";
    tokio::fs::write(&meta_path, damaged)
        .await
        .expect("inject nonempty corrupt xl.meta");
    assert_eq!(tokio::fs::read(&meta_path).await.expect("read damaged xl.meta"), damaged);
    (object_dir, meta_path)
}

async fn read_object(env: &rustfs_test_utils::TestECStoreEnv, bucket: &str, key: &str) -> Vec<u8> {
    read_version(env, bucket, key, None).await
}

async fn read_version(env: &rustfs_test_utils::TestECStoreEnv, bucket: &str, key: &str, version_id: Option<String>) -> Vec<u8> {
    let opts = ObjectOptions {
        version_id,
        ..Default::default()
    };
    let mut reader = env
        .ecstore
        .get_object_reader(bucket, key, None, HeaderMap::new(), &opts)
        .await
        .expect("read recovered versioned object");
    let mut body = Vec::new();
    reader.read_to_end(&mut body).await.expect("read recovered object body");
    body
}

fn admin_task(storage: &Arc<ECStoreHealStorage>, heal_type: HealType, remove_corrupted: bool, recursive: bool) -> HealTask {
    let mut request = HealRequest::new(
        heal_type,
        HealOptions {
            scan_mode: HealScanMode::Deep,
            remove_corrupted,
            recursive,
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Admin;
    HealTask::from_request(request, storage.clone())
}

async fn assert_admin_object_remove_discards_corrupt_index() {
    let bucket = "admin-discard-object";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'a'; EXTERNAL_OBJECT_SIZE]).await;
    let (object_dir, meta_path) = corrupt_object_index(&fixture.env, bucket, key).await;

    let without_remove = admin_task(
        &fixture.storage,
        HealType::Object {
            bucket: bucket.to_string(),
            object: key.to_string(),
            version_id: None,
        },
        false,
        false,
    );
    assert!(
        without_remove.execute().await.is_err(),
        "ordinary admin heal without remove must still refuse corrupt metadata"
    );
    assert_eq!(
        tokio::fs::read(&meta_path).await.expect("read preserved xl.meta"),
        b"damaged but nonempty index"
    );

    let task = admin_task(
        &fixture.storage,
        HealType::Object {
            bucket: bucket.to_string(),
            object: key.to_string(),
            version_id: None,
        },
        true,
        false,
    );
    task.execute()
        .await
        .expect("explicit admin object heal remove should complete");
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.failed, 0, "{outcome:?}");
    let results = task.get_result_items().await;
    assert!(
        results
            .iter()
            .any(|result| result.detail.contains("discarded nonempty corrupt single-drive xl.meta")),
        "explicit admin discard detail missing: {results:?}"
    );
    assert!(!meta_path.exists(), "corrupt xl.meta must be removed");
    assert!(!object_dir.exists(), "empty object directory should be pruned");

    let replacement = vec![b'b'; 64];
    put_versioned(&fixture.env, bucket, key, &replacement).await;
    assert_eq!(read_object(&fixture.env, bucket, key).await, replacement);
}

async fn assert_admin_prefix_remove_discards_corrupt_index() {
    let bucket = "admin-discard-prefix";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'c'; EXTERNAL_OBJECT_SIZE]).await;
    let (object_dir, meta_path) = corrupt_object_index(&fixture.env, bucket, key).await;

    let task = admin_task(
        &fixture.storage,
        HealType::Prefix {
            bucket: bucket.to_string(),
            prefix: "target/".to_string(),
        },
        true,
        true,
    );
    task.execute()
        .await
        .expect("explicit admin prefix heal remove should complete");
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.failed, 0, "{outcome:?}");
    assert!(!meta_path.exists(), "recursive heal must remove corrupt xl.meta");
    assert!(!object_dir.exists(), "recursive heal must prune the empty object directory");

    let replacement = vec![b'd'; 64];
    put_versioned(&fixture.env, bucket, key, &replacement).await;
    assert_eq!(read_object(&fixture.env, bucket, key).await, replacement);
}

async fn assert_corrupt_trailing_inline_preserves_healthy_index() {
    let bucket = "admin-discard-inline";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'e'; EXTERNAL_OBJECT_SIZE]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let mut damaged = tokio::fs::read(&meta_path).await.expect("read external xl.meta");
    damaged.extend_from_slice(&[1, 0xff]);
    tokio::fs::write(&meta_path, &damaged)
        .await
        .expect("append damaged inline data to xl.meta");

    let task = admin_task(
        &fixture.storage,
        HealType::Object {
            bucket: bucket.to_string(),
            object: key.to_string(),
            version_id: None,
        },
        true,
        false,
    );
    let result = task.execute().await;
    if result.is_ok() {
        assert!(
            task.get_outcome().await.counters.failed > 0,
            "a healthy version in the CRC-checked meta block must block whole-index discard"
        );
    }
    assert_eq!(
        tokio::fs::read(&meta_path).await.expect("read preserved xl.meta"),
        damaged,
        "the healthy external version must keep its xl.meta"
    );
    assert!(object_dir.exists(), "the healthy version's object directory must remain");
}

async fn assert_admin_remove_discards_corrupt_inline_index(prefix: bool) {
    let bucket = if prefix {
        "admin-discard-inline-prefix"
    } else {
        "admin-discard-inline-object"
    };
    let key = "target/small-inline.txt";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &[b'z'; 64]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let raw = tokio::fs::read(&meta_path).await.expect("read inline xl.meta");
    assert!(raw.len() > 2, "inline xl.meta must carry a trailing payload");
    tokio::fs::write(&meta_path, &raw[..raw.len() - 2])
        .await
        .expect("truncate trailing inline payload");

    let heal_type = if prefix {
        HealType::Prefix {
            bucket: bucket.to_string(),
            prefix: "target/".to_string(),
        }
    } else {
        HealType::Object {
            bucket: bucket.to_string(),
            object: key.to_string(),
            version_id: None,
        }
    };
    let task = admin_task(&fixture.storage, heal_type, true, prefix);
    task.execute()
        .await
        .expect("explicit admin remove should discard an inline object with a damaged payload");
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.failed, 0);
    assert!(
        outcome
            .objects
            .iter()
            .any(|object| { object.identity.version_id.is_none() && object.disposition == HealObjectDisposition::Repaired }),
        "whole-index discard must record an unversioned repaired receipt: {outcome:?}"
    );
    assert!(!meta_path.exists(), "corrupt inline xl.meta must be removed");
    assert!(!object_dir.exists(), "empty object directory should be pruned");
}

async fn assert_readable_version_survives_partial_damage(body: &[u8]) {
    let bucket = "admin-discard-readable-version";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, body).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'b'; 200 * 1024]).await;

    let path = fixture.env.disk_paths[0].join(bucket).join(key).join("xl.meta");
    let raw = tokio::fs::read(&path).await.expect("read two-version index");
    let mut meta = rustfs_filemeta::FileMeta::load(&raw).expect("decode two-version index");
    assert_eq!(meta.versions.len(), 2);
    let older = meta.versions[1].header.version_id.expect("older version ID").to_string();
    for (index, entry) in meta.versions.iter_mut().enumerate() {
        let mut version = entry.parse_version_meta().expect("object version");
        let object = version.object.as_mut().expect("object payload");
        if index == 0 {
            object.part_actual_sizes.push(1);
        } else if body.is_empty() {
            assert!(entry.file_info_for_read(bucket, key).unwrap().inline_data());
            meta.data.remove_key(&older).unwrap();
            assert!(meta.data.find(&older).unwrap().is_none());
        } else {
            rustfs_utils::http::insert_bytes(
                &mut object.meta_sys,
                rustfs_utils::http::SUFFIX_PART_CHECKSUMS,
                b"not-json".to_vec(),
            );
        }
        *entry = version.try_into().expect("encode damaged version");
    }
    let damaged = meta.marshal_msg().expect("encode index with valid CRC");
    tokio::fs::write(&path, &damaged).await.expect("inject metadata faults");
    assert_eq!(read_version(&fixture.env, bucket, key, Some(older.clone())).await, body);

    let task = admin_task(
        &fixture.storage,
        HealType::Object {
            bucket: bucket.to_string(),
            object: key.to_string(),
            version_id: None,
        },
        true,
        false,
    );
    let result = task.execute().await;
    assert_eq!(tokio::fs::read(&path).await.expect("index must survive"), damaged);
    assert_eq!(read_version(&fixture.env, bucket, key, Some(older)).await, body);
    assert!(result.is_err(), "partial damage must not be reported as repaired");
}

#[test]
#[serial]
fn admin_remove_preserves_readable_version_with_bad_part_checksums() {
    run_with_large_stack("admin-preserve-readable-version", || async {
        assert_readable_version_survives_partial_damage(&vec![b'a'; 200 * 1024]).await;
    });
}

#[test]
#[serial]
fn admin_remove_preserves_empty_version_without_inline_entry() {
    run_with_large_stack("admin-preserve-empty-version", || assert_readable_version_survives_partial_damage(&[]));
}

async fn assert_older_version_bitrot_is_not_swallowed() {
    let bucket = "admin-bitrot-older-version";
    let key = "target/multiversion.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'1'; EXTERNAL_OBJECT_SIZE]).await;
    let latest = vec![b'2'; EXTERNAL_OBJECT_SIZE];
    put_versioned(&fixture.env, bucket, key, &latest).await;

    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let raw = tokio::fs::read(&meta_path).await.expect("read versioned xl.meta");
    let meta = rustfs_filemeta::FileMeta::load(&raw).expect("decode versioned xl.meta");
    let versions = meta
        .get_file_info_versions(bucket, key, false)
        .expect("read version infos")
        .versions;
    let older = versions.iter().find(|info| !info.is_latest).expect("older version");
    let data_dir = older.data_dir.expect("non-inline older version data directory");
    let part_path = object_dir.join(data_dir.to_string()).join("part.1");
    let mut bytes = tokio::fs::read(&part_path).await.expect("read older version part");
    assert!(!bytes.is_empty(), "older version part must be nonempty");
    bytes[0] ^= 0xff;
    tokio::fs::write(&part_path, bytes).await.expect("corrupt older version part");

    let task = admin_task(
        &fixture.storage,
        HealType::Prefix {
            bucket: bucket.to_string(),
            prefix: "target/".to_string(),
        },
        true,
        true,
    );
    let result = task.execute().await;
    let outcome = task.get_outcome().await;
    assert!(
        outcome.counters.failed > 0,
        "older version bitrot must not be masked by the healthy latest version: {outcome:?}"
    );
    assert!(result.is_err(), "prefix remove must report the unrecoverable older version: {outcome:?}");
    assert!(meta_path.exists(), "index carrying the damaged version must not be discarded");
    assert_eq!(
        read_object(&fixture.env, bucket, key).await,
        latest,
        "healthy latest version must remain readable"
    );
}

#[test]
#[serial]
fn admin_object_heal_remove_discards_corrupt_single_drive_index() {
    run_with_large_stack(
        "admin-object-heal-discard-corrupt-index",
        assert_admin_object_remove_discards_corrupt_index,
    );
}

#[test]
#[serial]
fn admin_prefix_heal_remove_discards_corrupt_single_drive_index() {
    run_with_large_stack(
        "admin-prefix-heal-discard-corrupt-index",
        assert_admin_prefix_remove_discards_corrupt_index,
    );
}

#[test]
#[serial]
fn admin_heal_remove_preserves_healthy_index_with_corrupt_trailing_inline_data() {
    run_with_large_stack(
        "admin-heal-preserves-corrupt-trailing-inline",
        assert_corrupt_trailing_inline_preserves_healthy_index,
    );
}

async fn assert_admin_erasure_set_remove_discards_corrupt_inline_payload() {
    let bucket = "admin-discard-inline-erasure-set";
    let key = "target/small-inline.txt";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &[b'z'; 64]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let raw = tokio::fs::read(&meta_path).await.expect("read inline xl.meta");
    tokio::fs::write(&meta_path, &raw[..raw.len() - 2])
        .await
        .expect("truncate trailing inline payload");

    let mut request = HealRequest::new(
        HealType::ErasureSet {
            buckets: vec![bucket.to_string()],
            set_disk_id: "pool_0_set_0".to_string(),
        },
        HealOptions {
            scan_mode: HealScanMode::Deep,
            remove_corrupted: true,
            recursive: true,
            pool_index: Some(0),
            set_index: Some(0),
            ..Default::default()
        },
        HealPriority::Normal,
    );
    request.source = HealRequestSource::Admin;
    let task = HealTask::from_request(request, fixture.storage.clone());
    task.execute()
        .await
        .expect("explicit erasure-set admin remove should discard a corrupt inline payload");
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.failed, 0, "{outcome:?}");
    assert!(!meta_path.exists(), "corrupt inline xl.meta must be removed");
    assert!(!object_dir.exists(), "empty object directory should be pruned");
}

async fn assert_admin_remove_discards_corrupt_index_with_integrity_sidecar() {
    let bucket = "admin-discard-integrity-sidecar";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b's'; EXTERNAL_OBJECT_SIZE]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let raw = tokio::fs::read(&meta_path).await.expect("read object xl.meta");
    let meta = rustfs_filemeta::FileMeta::load(&raw).expect("decode object xl.meta");
    let versions = meta
        .get_file_info_versions(bucket, key, false)
        .expect("read object versions")
        .versions;
    let data_dir = versions[0].data_dir.expect("non-inline object data directory");
    let sidecar = object_dir
        .join(data_dir.to_string())
        .join(format!("part.1.integrity.{}", Uuid::new_v4()));
    tokio::fs::write(&sidecar, b"proof")
        .await
        .expect("write shard integrity sidecar");
    let (object_dir, meta_path) = corrupt_object_index(&fixture.env, bucket, key).await;

    let task = admin_task(
        &fixture.storage,
        HealType::Object {
            bucket: bucket.to_string(),
            object: key.to_string(),
            version_id: None,
        },
        true,
        false,
    );
    task.execute()
        .await
        .expect("integrity sidecars must not block explicit corrupt-index discard");
    assert_eq!(task.get_outcome().await.counters.failed, 0);
    assert!(!meta_path.exists(), "corrupt xl.meta must be removed");
    assert!(!object_dir.exists(), "empty object directory should be pruned");
}

#[test]
#[serial]
fn admin_object_heal_remove_discards_corrupt_inline_payload() {
    run_with_large_stack("admin-object-heal-discard-corrupt-inline", || {
        assert_admin_remove_discards_corrupt_inline_index(false)
    });
}

#[test]
#[serial]
fn admin_prefix_heal_remove_discards_corrupt_inline_payload() {
    run_with_large_stack("admin-prefix-heal-discard-corrupt-inline", || {
        assert_admin_remove_discards_corrupt_inline_index(true)
    });
}

#[test]
#[serial]
fn admin_prefix_heal_remove_reports_older_version_bitrot() {
    run_with_large_stack("admin-prefix-heal-older-bitrot", assert_older_version_bitrot_is_not_swallowed);
}

#[test]
#[serial]
fn admin_erasure_set_heal_remove_discards_corrupt_inline_payload() {
    run_with_large_stack("admin-erasure-set-heal-discard-corrupt-inline", || {
        assert_admin_erasure_set_remove_discards_corrupt_inline_payload()
    });
}

#[test]
#[serial]
fn admin_object_heal_remove_discards_corrupt_index_with_integrity_sidecar() {
    run_with_large_stack("admin-object-heal-discard-integrity-sidecar", || {
        assert_admin_remove_discards_corrupt_index_with_integrity_sidecar()
    });
}

async fn assert_volume_not_found_is_not_authoritative_absence() {
    let bucket = "discard-volume-not-found";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'v'; EXTERNAL_OBJECT_SIZE]).await;
    let (object_dir, meta_path) = corrupt_object_index(&fixture.env, bucket, key).await;
    let incarnation = fixture
        .env
        .ecstore
        .bucket_incarnation_id_from_disk(bucket)
        .await
        .expect("read bucket incarnation");
    let volume_dir = fixture.env.disk_paths[0].join(bucket);
    let aside = fixture.env.disk_paths[0].join(format!("{bucket}-aside"));
    tokio::fs::rename(&volume_dir, &aside)
        .await
        .expect("simulate temporarily unavailable bucket volume");
    let result = fixture
        .storage
        .discard_corrupt_single_drive_index_at_incarnation(bucket, key, incarnation, &discard_opts())
        .await;
    tokio::fs::rename(&aside, &volume_dir)
        .await
        .expect("restore bucket volume after probe");
    match result {
        Err(rustfs_heal::Error::Storage(EcstoreStorageError::VolumeNotFound)) => {}
        other => panic!("temporarily missing volume must not be certified as absent: {other:?}"),
    }
    assert!(
        meta_path.exists(),
        "corrupt xl.meta must remain untouched while the volume is unavailable"
    );
    assert!(
        object_dir.exists(),
        "object directory must remain untouched while the volume is unavailable"
    );
}

async fn assert_already_absent_discard_reclaims_orphan_data_dirs() {
    let bucket = "discard-orphan-data-dir";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'o'; 200 * 1024]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let incarnation = fixture
        .env
        .ecstore
        .bucket_incarnation_id_from_disk(bucket)
        .await
        .expect("read bucket incarnation");
    tokio::fs::remove_file(&meta_path)
        .await
        .expect("simulate partial discard that unlinked xl.meta before data directories");
    assert!(object_dir.exists(), "orphaned data directory must exist before retry");

    let result = fixture
        .storage
        .discard_corrupt_single_drive_index_at_incarnation(bucket, key, incarnation, &discard_opts())
        .await
        .expect("retry must finish orphan reclaim")
        .expect("already-absent corrupt index must still be reported as discarded");
    assert!(result.error.is_none(), "{:?}", result.error);
    assert!(result.corrupt_index_discarded, "absence proof must record corrupt-index discard");
    assert!(result.item.detail.contains("already absent"), "detail: {}", result.item.detail);
    assert!(
        !object_dir.exists(),
        "orphaned metadata-less data directories must be reclaimed before certifying absence"
    );
}

async fn assert_versioned_heal_retry_reclaims_orphan_data_dir_after_partial_discard() {
    let bucket = "discard-retry-orphan-versioned";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'r'; 200 * 1024]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let raw = tokio::fs::read(&meta_path).await.expect("read object xl.meta");
    let meta = rustfs_filemeta::FileMeta::load(&raw).expect("decode object xl.meta");
    let versions = meta
        .get_file_info_versions(bucket, key, false)
        .expect("read object versions")
        .versions;
    let version_id = versions
        .iter()
        .find(|info| info.is_latest)
        .and_then(|info| info.version_id)
        .expect("versioned object version id")
        .to_string();
    let incarnation = fixture
        .env
        .ecstore
        .bucket_incarnation_id_from_disk(bucket)
        .await
        .expect("read bucket incarnation");
    tokio::fs::remove_file(&meta_path)
        .await
        .expect("simulate partial discard that unlinked xl.meta before data directories");
    assert!(object_dir.exists(), "orphaned data directory must exist before retry");

    let result = fixture
        .storage
        .heal_object_at_incarnation(bucket, key, Some(&version_id), incarnation, &discard_opts())
        .await
        .expect("versioned heal retry must reclaim the orphan directory");
    assert!(result.error.is_none(), "{:?}", result.error);
    assert!(result.corrupt_index_discarded, "retry must certify the whole-index discard");
    let receipt = result.receipt.expect("authoritative absence receipt");
    assert_eq!(
        receipt.identity.version_id, None,
        "whole-index discard must record an unversioned receipt"
    );
    assert!(
        !object_dir.exists(),
        "orphaned metadata-less data directories must be reclaimed before certifying absence"
    );
}

async fn assert_unversioned_heal_retry_reclaims_orphan_data_dir_after_partial_discard() {
    let bucket = "discard-retry-orphan-unversioned";
    let key = "target/object.bin";
    let fixture = fixture_with_versioning(bucket, false).await;
    put_unversioned(&fixture.env, bucket, key, &vec![b'u'; 200 * 1024]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let incarnation = fixture
        .env
        .ecstore
        .bucket_incarnation_id_from_disk(bucket)
        .await
        .expect("read bucket incarnation");
    tokio::fs::remove_file(&meta_path)
        .await
        .expect("simulate partial discard that unlinked xl.meta before data directories");
    assert!(object_dir.exists(), "orphaned data directory must exist before retry");

    let result = fixture
        .storage
        .heal_object_at_incarnation(bucket, key, None, incarnation, &discard_opts())
        .await
        .expect("unversioned heal retry must reclaim the orphan directory");
    assert!(result.error.is_none(), "{:?}", result.error);
    assert!(result.corrupt_index_discarded, "retry must certify the whole-index discard");
    let receipt = result.receipt.expect("authoritative absence receipt");
    assert_eq!(receipt.identity.version_id, None);
    assert!(
        !object_dir.exists(),
        "orphaned metadata-less data directories must be reclaimed before certifying absence"
    );
}

async fn assert_absent_version_heal_preserves_corrupt_trailing_inline_index() {
    let bucket = "discard-absent-version-live-inline";
    let key = "target/small-inline.txt";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &[b'z'; 64]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let raw = tokio::fs::read(&meta_path).await.expect("read inline xl.meta");
    assert!(raw.len() > 2, "inline xl.meta must carry a trailing payload");
    let damaged = raw[..raw.len() - 2].to_vec();
    tokio::fs::write(&meta_path, &damaged)
        .await
        .expect("truncate trailing inline payload");
    let absent_version = Uuid::new_v4().to_string();
    let incarnation = fixture
        .env
        .ecstore
        .bucket_incarnation_id_from_disk(bucket)
        .await
        .expect("read bucket incarnation");

    let result = fixture
        .storage
        .heal_object_at_incarnation(bucket, key, Some(&absent_version), incarnation, &discard_opts())
        .await
        .expect("absent version heal must not discard the live corrupt index");
    assert!(
        !result.corrupt_index_discarded,
        "an unrelated absent version must not authorize whole-index discard: {:?}",
        result.error
    );
    let receipt = result.receipt.expect("absent-version receipt");
    assert_eq!(receipt.identity.version_id.as_deref(), Some(absent_version.as_str()));
    assert_eq!(
        tokio::fs::read(&meta_path).await.expect("read preserved xl.meta"),
        damaged,
        "the live version's xl.meta must remain untouched"
    );
    assert!(object_dir.exists(), "the live object directory must remain");
}

async fn assert_versioned_admin_retry_accepts_whole_index_receipt_after_partial_discard() {
    let bucket = "admin-discard-retry-versioned";
    let key = "target/object.bin";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &vec![b'r'; 200 * 1024]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let raw = tokio::fs::read(&meta_path).await.expect("read object xl.meta");
    let meta = rustfs_filemeta::FileMeta::load(&raw).expect("decode object xl.meta");
    let versions = meta
        .get_file_info_versions(bucket, key, false)
        .expect("read object versions")
        .versions;
    let version_id = versions
        .iter()
        .find(|info| info.is_latest)
        .and_then(|info| info.version_id)
        .expect("versioned object version id")
        .to_string();
    tokio::fs::remove_file(&meta_path)
        .await
        .expect("simulate partial discard that unlinked xl.meta before data directories");
    assert!(object_dir.exists(), "orphaned data directory must exist before retry");

    let task = admin_task(
        &fixture.storage,
        HealType::Object {
            bucket: bucket.to_string(),
            object: key.to_string(),
            version_id: Some(version_id),
        },
        true,
        false,
    );
    task.execute()
        .await
        .expect("versioned admin retry must finish orphan reclaim");
    let outcome = task.get_outcome().await;
    assert_eq!(outcome.counters.failed, 0, "{outcome:?}");
    assert_eq!(outcome.counters.unknown, 0, "{outcome:?}");
    assert!(
        outcome
            .objects
            .iter()
            .all(|object| object.disposition != HealObjectDisposition::Unknown),
        "a whole-index discard receipt must verify on versioned admin retry: {outcome:?}"
    );
    assert!(
        outcome
            .objects
            .iter()
            .any(|object| { object.identity.version_id.is_none() && object.disposition == HealObjectDisposition::Repaired }),
        "orphan reclaim must record an unversioned repaired receipt: {outcome:?}"
    );
    assert!(!object_dir.exists(), "orphaned data directory must be reclaimed");
}

async fn assert_legacy_inline_sibling_preserved_when_later_entry_truncated() {
    let bucket = "admin-discard-legacy-inline";
    let key = "target/legacy-inline.txt";
    let fixture = single_disk_fixture(bucket).await;
    put_versioned(&fixture.env, bucket, key, &[b'z'; 64]).await;
    let object_dir = fixture.env.disk_paths[0].join(bucket).join(key);
    let meta_path = object_dir.join("xl.meta");
    let original = tokio::fs::read(&meta_path).await.expect("read original xl.meta");
    let original = rustfs_filemeta::FileMeta::load(&original).expect("decode original xl.meta");
    let source = original.versions[0]
        .into_fileinfo(bucket, key, true)
        .expect("decode original version");

    let mut legacy = source.clone();
    legacy.version_id = None;
    legacy.volume = bucket.to_string();
    legacy.name = key.to_string();
    legacy.data = Some(bytes::Bytes::from(vec![b'L'; 64]));
    legacy.size = 64;
    legacy.set_inline_data();
    let mut meta = rustfs_filemeta::FileMeta::new();
    meta.add_version(legacy).expect("add legacy nil-UUID inline version");
    let legacy_key = "00000000-0000-0000-0000-000000000000";
    let payload = meta
        .data
        .find("null")
        .expect("read null-keyed payload")
        .expect("inline payload");
    meta.data.remove_key("null").expect("remove null-keyed payload");
    meta.data.replace(legacy_key, payload).expect("write legacy-keyed payload");

    let mut later = source;
    later.version_id = Some(Uuid::new_v4());
    later.volume = bucket.to_string();
    later.name = key.to_string();
    later.data = Some(bytes::Bytes::from(vec![b'R'; 64]));
    later.size = 64;
    later.set_inline_data();
    meta.add_version(later).expect("append UUID inline version");

    let mut damaged = meta.marshal_msg().expect("serialize legacy and later inline versions");
    assert!(damaged.len() > 2, "inline metadata must carry trailing payloads");
    damaged.truncate(damaged.len() - 2);
    tokio::fs::write(&meta_path, &damaged)
        .await
        .expect("write truncated inline metadata");

    let task = admin_task(
        &fixture.storage,
        HealType::Object {
            bucket: bucket.to_string(),
            object: key.to_string(),
            version_id: None,
        },
        true,
        false,
    );
    if task.execute().await.is_ok() {
        assert!(
            task.get_outcome().await.counters.failed > 0,
            "an intact legacy inline sibling must block whole-index discard"
        );
    }
    assert_eq!(
        tokio::fs::read(&meta_path).await.expect("read preserved xl.meta"),
        damaged,
        "the live index with an intact legacy sibling must be preserved"
    );
    assert!(object_dir.exists(), "the preserved object directory must remain");
}

#[test]
#[serial]
fn discard_legacy_inline_sibling_preserved_when_later_entry_truncated() {
    run_with_large_stack(
        "discard-legacy-inline-truncated",
        assert_legacy_inline_sibling_preserved_when_later_entry_truncated,
    );
}

#[test]
#[serial]
fn discard_absent_version_preserves_live_corrupt_inline_index() {
    run_with_large_stack(
        "discard-absent-version-live-inline",
        assert_absent_version_heal_preserves_corrupt_trailing_inline_index,
    );
}

#[test]
#[serial]
fn discard_versioned_admin_retry_accepts_whole_index_receipt() {
    run_with_large_stack(
        "admin-discard-retry-versioned",
        assert_versioned_admin_retry_accepts_whole_index_receipt_after_partial_discard,
    );
}

#[test]
#[serial]
fn discard_unversioned_heal_retry_reclaims_orphan_data_dirs() {
    run_with_large_stack(
        "discard-retry-orphan-unversioned",
        assert_unversioned_heal_retry_reclaims_orphan_data_dir_after_partial_discard,
    );
}

#[test]
#[serial]
fn discard_volume_not_found_is_not_authoritative_absence() {
    run_with_large_stack("discard-volume-not-found", assert_volume_not_found_is_not_authoritative_absence);
}

#[test]
#[serial]
fn discard_versioned_heal_retry_reclaims_orphan_data_dirs() {
    run_with_large_stack(
        "discard-retry-orphan-versioned",
        assert_versioned_heal_retry_reclaims_orphan_data_dir_after_partial_discard,
    );
}

#[test]
#[serial]
fn discard_already_absent_reclaims_orphan_data_dirs() {
    run_with_large_stack("discard-orphan-data-dir", assert_already_absent_discard_reclaims_orphan_data_dirs);
}
