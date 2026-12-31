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

include!("multipart_abort_tests.rs");
use super::*;
use crate::config::storageclass::lookup_config_for_pools_without_env;
use crate::disk::ReadOptions;
use crate::disk::{endpoint::Endpoint, format::FormatV3};
use crate::layout::endpoints::SetupType;
use crate::services::notification_sys::install_remote_version_state_fleet_proof_for_test;
use crate::set_disk::core::io_primitives::{ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, rename_fanout_barrier};
use crate::set_disk::get_lock_acquire_timeout;
// No-locker helpers resolve to the isolated-context variants (see
// `hermetic_set_disks_isolated`); the guard-based tests build through
// `hermetic_set_disks_with_lockers`, which stays on the bootstrap context
// so their own ambient SetupTypeGuard flip remains visible to them.
use crate::set_disk::ops::object::hermetic_set_disks_support::{
    hermetic_set_disks_for_pool_with_default_parity_isolated as hermetic_set_disks_for_pool_with_default_parity,
    hermetic_set_disks_isolated as hermetic_set_disks, hermetic_set_disks_with_lockers, hermetic_set_disks_with_lockers_and_ctx,
};
use crate::set_disk::ops::object::{PutObjectCommitBarrier, PutObjectCommitPause};
use crate::storage_api_contracts::namespace::NamespaceLocking as _;
use crate::storage_api_contracts::object::ObjectIO as _;
use rustfs_config::server_config::KVS;
use rustfs_lock::{LockClient, client::local::LocalClient};
use serial_test::serial;
use std::{
    collections::HashSet,
    sync::atomic::{AtomicUsize, Ordering},
    time::Duration,
};
use tempfile::TempDir;
use tokio::sync::{Notify, RwLock};

#[tokio::test]
async fn multipart_upload_persists_block_size_for_later_parts_and_completion() {
    use crate::storage_api_contracts::multipart::MultipartOperations as _;

    let (_temp_dirs, disks, set_disks) = hermetic_set_disks(4).await;
    let bucket = "ec-block-size-multipart";
    for disk in &disks {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    let mut create_opts = ObjectOptions::default();
    create_opts
        .user_defined
        .insert(crate::object_api::EC_BLOCK_SIZE_HINT_INTERNAL_KEY.to_string(), "65536".to_string());
    let upload = set_disks
        .new_multipart_upload(bucket, "object", &create_opts)
        .await
        .expect("multipart upload should be created");
    assert_eq!(upload.effective_ec_block_size, Some(65_536));

    let mut part_reader = PutObjReader::from_vec(vec![0x61; 5 * 1024 * 1024]);
    let part = set_disks
        .put_object_part(bucket, "object", &upload.upload_id, 1, &mut part_reader, &ObjectOptions::default())
        .await
        .expect("part must use the block size persisted at upload creation");
    let completed = set_disks
        .complete_multipart_upload(
            bucket,
            "object",
            &upload.upload_id,
            vec![CompletePart {
                part_num: 1,
                etag: part.etag.clone(),
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("upload should complete using its stored layout");
    assert_eq!(completed.effective_ec_block_size(), Some(65_536));
}

/// Live S3 accepts a 64 KiB non-final part and exempts the final part, whatever its size.
#[tokio::test]
async fn complete_multipart_upload_accepts_a_64_kib_non_final_part() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "ec-min-part-64k";
    make_bucket_on_all(&disk_stores, bucket).await;

    let upload = set_disks
        .new_multipart_upload(bucket, "object", &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let mut parts = Vec::new();
    for (part_num, size) in [(1, 64 * 1024), (2, 1)] {
        let mut reader = PutObjReader::from_vec(vec![0x61; size]);
        let part = set_disks
            .put_object_part(bucket, "object", &upload.upload_id, part_num, &mut reader, &ObjectOptions::default())
            .await
            .expect("part upload should succeed");
        parts.push(CompletePart {
            part_num: part.part_num,
            etag: part.etag,
            ..Default::default()
        });
    }

    let completed = set_disks
        .complete_multipart_upload(bucket, "object", &upload.upload_id, parts, &ObjectOptions::default())
        .await
        .expect("a 64 KiB non-final part and a 1-byte final part must complete");
    assert_eq!(completed.size, 64 * 1024 + 1);
}

#[tokio::test]
async fn complete_multipart_upload_rejects_a_non_final_part_below_64_kib() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "ec-min-part-below-64k";
    make_bucket_on_all(&disk_stores, bucket).await;

    let upload = set_disks
        .new_multipart_upload(bucket, "object", &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let mut parts = Vec::new();
    for (part_num, size) in [(1, 64 * 1024 - 1), (2, 1)] {
        let mut reader = PutObjReader::from_vec(vec![0x61; size]);
        let part = set_disks
            .put_object_part(bucket, "object", &upload.upload_id, part_num, &mut reader, &ObjectOptions::default())
            .await
            .expect("part upload should succeed");
        parts.push(CompletePart {
            part_num: part.part_num,
            etag: part.etag,
            ..Default::default()
        });
    }

    let error = set_disks
        .complete_multipart_upload(bucket, "object", &upload.upload_id, parts, &ObjectOptions::default())
        .await
        .expect_err("a non-final part one byte below the 64 KiB minimum must be refused");
    assert!(
        matches!(error, StorageError::EntityTooSmall(1, size, minimum) if size == 64 * 1024 - 1 && minimum == 64 * 1024),
        "unexpected error: {error:?}"
    );
}

#[tokio::test]
async fn multipart_writer_setup_opens_disks_concurrently_and_preserves_error_slots() {
    use crate::cluster::rpc::internode_data_transport::{
        InternodeDataTransport, InternodeDataTransportCapabilities, ReadStreamRequest, WalkDirStreamRequest, WriteStreamRequest,
    };
    use crate::cluster::rpc::remote_disk::RemoteDisk;
    use crate::disk::{Disk, FileReader, FileWriter};

    #[derive(Debug)]
    struct BarrierTransport {
        barrier: Arc<tokio::sync::Barrier>,
        fail: bool,
    }
    #[async_trait::async_trait]
    impl InternodeDataTransport for BarrierTransport {
        async fn open_read(&self, _: ReadStreamRequest) -> disk::error::Result<FileReader> {
            unreachable!("writer setup must not read")
        }
        async fn open_walk_dir(&self, _: WalkDirStreamRequest) -> disk::error::Result<FileReader> {
            unreachable!("writer setup must not list")
        }
        async fn open_write(&self, request: WriteStreamRequest) -> disk::error::Result<FileWriter> {
            assert_eq!(request.volume, RUSTFS_META_TMP_BUCKET);
            assert_eq!(request.path, "upload/part.1");
            self.barrier.wait().await;
            if self.fail {
                Err(DiskError::FileAccessDenied)
            } else {
                Ok(Box::new(tokio::io::sink()))
            }
        }
        fn name(&self) -> &'static str {
            "multipart-writer-test"
        }
        fn capabilities(&self) -> InternodeDataTransportCapabilities {
            InternodeDataTransportCapabilities::tcp_http()
        }
    }

    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let mut disks = Vec::new();
    for i in 0..3 {
        let endpoint = Endpoint {
            url: url::Url::parse(&format!("http://multipart-test.invalid:9000/disk{i}")).expect("endpoint"),
            is_local: false,
            pool_idx: 0,
            set_idx: 0,
            disk_idx: i,
        };
        let disk = RemoteDisk::new(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
            Arc::new(BarrierTransport {
                barrier: Arc::clone(&barrier),
                fail: i == 1,
            }),
        )
        .await
        .expect("remote disk");
        disks.push(Some(Arc::new(Disk::Remote(Box::new(disk)))));
    }
    disks.insert(1, None);
    // A serial opener cannot cross the barrier. The timeout only bounds failures;
    // the assertion depends on all three independent openers making progress.
    let (writers, errors) =
        tokio::time::timeout(Duration::from_secs(10), create_part_writers(&disks, "upload/part.1", 1024, 256))
            .await
            .expect("all disk openers must be polled concurrently");
    assert_eq!(writers.iter().map(Option::is_some).collect::<Vec<_>>(), [true, false, false, true]);
    assert_eq!(errors, [None, Some(DiskError::DiskNotFound), Some(DiskError::FileAccessDenied), None]);
}

#[test]
fn multipart_bucket_incarnation_metadata_is_consistent_and_non_nil() {
    let incarnation = Uuid::new_v4();
    let mut metadata = HashMap::new();
    insert_str(&mut metadata, SUFFIX_BUCKET_INCARNATION_ID, incarnation.to_string());
    assert_eq!(multipart_bucket_incarnation_id(&metadata).unwrap(), Some(incarnation));

    metadata.insert("x-minio-internal-bucket-incarnation-id".to_string(), Uuid::new_v4().to_string());
    assert!(multipart_bucket_incarnation_id(&metadata).is_err());

    let mut nil_metadata = HashMap::new();
    insert_str(&mut nil_metadata, SUFFIX_BUCKET_INCARNATION_ID, Uuid::nil().to_string());
    assert!(multipart_bucket_incarnation_id(&nil_metadata).is_err());
}

#[test]
fn multipart_size_limit_metadata_is_dual_key_and_fail_closed() {
    let mut metadata = HashMap::new();
    insert_str(&mut metadata, SUFFIX_MAX_TOTAL_OBJECT_SIZE, "100".to_string());
    assert_eq!(multipart_size_limit_from_metadata(&metadata).unwrap(), Some(100));

    metadata.insert("x-minio-internal-max-total-object-size".to_string(), "101".to_string());
    assert!(multipart_size_limit_from_metadata(&metadata).is_err());

    let mut invalid = HashMap::new();
    insert_str(&mut invalid, SUFFIX_MAX_TOTAL_OBJECT_SIZE, "-1".to_string());
    assert!(multipart_size_limit_from_metadata(&invalid).is_err());
}

#[test]
fn multipart_size_admission_handles_boundaries_and_overflow() {
    assert_eq!(admitted_multipart_size(90, 10, 100).unwrap(), 100);
    assert!(matches!(
        admitted_multipart_size(90, 11, 100),
        Err(StorageError::EntityTooLarge(101, 100))
    ));
    assert!(admitted_multipart_size(u64::MAX - 1, 1, u64::MAX).is_ok());
    assert!(matches!(
        admitted_multipart_size(u64::MAX, 1, u64::MAX),
        Err(StorageError::InvalidArgument(_, _, _))
    ));
}

#[test]
fn multipart_bucket_incarnation_gate_accepts_only_current_or_same_lifetime_legacy_uploads() {
    let expected = Uuid::new_v4();
    let stale = Uuid::new_v4();
    let bucket_created = OffsetDateTime::now_utc();
    let upload_initiated = bucket_created + time::Duration::seconds(1);
    let mut current_metadata = HashMap::new();
    insert_str(&mut current_metadata, SUFFIX_BUCKET_INCARNATION_ID, expected.to_string());
    assert!(multipart_bucket_incarnation_matches(&current_metadata, expected));
    validate_multipart_bucket_incarnation(&current_metadata, "bucket", "object", "upload", Some(expected), None, None)
        .expect("a matching stamped upload should pass");

    let missing_metadata = HashMap::new();
    assert!(!multipart_bucket_incarnation_matches(&missing_metadata, expected));
    validate_multipart_bucket_incarnation(
        &missing_metadata,
        "bucket",
        "object",
        "upload",
        Some(expected),
        Some(upload_initiated),
        Some(bucket_created),
    )
    .expect("a legacy upload initiated during the current bucket lifetime should pass");
    assert!(matches!(
        validate_multipart_bucket_incarnation(
            &missing_metadata,
            "bucket",
            "object",
            "upload",
            Some(expected),
            Some(bucket_created - time::Duration::seconds(1)),
            Some(bucket_created),
        ),
        Err(StorageError::InvalidUploadID(..))
    ));
    assert!(matches!(
        validate_multipart_bucket_incarnation(
            &missing_metadata,
            "bucket",
            "object",
            "upload",
            Some(expected),
            None,
            Some(bucket_created),
        ),
        Err(StorageError::InvalidUploadID(..))
    ));

    let mut stale_metadata = HashMap::new();
    insert_str(&mut stale_metadata, SUFFIX_BUCKET_INCARNATION_ID, stale.to_string());
    assert!(!multipart_bucket_incarnation_matches(&stale_metadata, expected));
    assert!(matches!(
        validate_multipart_bucket_incarnation(
            &stale_metadata,
            "bucket",
            "object",
            "upload",
            Some(expected),
            Some(upload_initiated),
            Some(bucket_created),
        ),
        Err(StorageError::InvalidUploadID(..))
    ));
}

#[test]
fn multipart_commit_rejects_missing_or_lost_bucket_lifecycle_fence() {
    let expected = Uuid::new_v4();
    let missing = ObjectOptions {
        expected_bucket_incarnation_id: Some(expected),
        ..Default::default()
    };
    assert!(ensure_multipart_bucket_lifecycle_lock_held("bucket", "object", &missing).is_err());

    let lost = ObjectOptions {
        expected_bucket_incarnation_id: Some(expected),
        bucket_lifecycle_lock_fence: Some(NamespaceLockFence::lost_for_test()),
        ..Default::default()
    };
    assert!(matches!(
        ensure_multipart_bucket_lifecycle_lock_held("bucket", "object", &lost),
        Err(StorageError::NamespaceLockQuorumUnavailable { .. })
    ));
}

struct SetupTypeGuard {
    previous: SetupType,
}

impl SetupTypeGuard {
    async fn switch_to(next: SetupType) -> Self {
        let previous = crate::runtime::sources::current_setup_type().await;
        crate::runtime::sources::set_setup_type(next).await;
        Self { previous }
    }
}

impl Drop for SetupTypeGuard {
    fn drop(&mut self) {
        let previous = self.previous.clone();
        let handle = tokio::runtime::Handle::current();
        std::thread::spawn(move || {
            handle.block_on(async {
                crate::runtime::sources::set_setup_type(previous).await;
            });
        })
        .join()
        .expect("setup type restore thread should not panic");
    }
}

#[derive(Debug)]
struct SignalingLockClient {
    inner: Arc<dyn LockClient>,
    target: std::sync::RwLock<Option<rustfs_lock::ObjectKey>>,
    observed: std::sync::Mutex<Vec<rustfs_lock::ObjectKey>>,
    attempts: AtomicUsize,
    changed: Notify,
}

impl SignalingLockClient {
    fn new(inner: Arc<dyn LockClient>) -> Self {
        Self {
            inner,
            target: std::sync::RwLock::new(None),
            observed: std::sync::Mutex::new(Vec::new()),
            attempts: AtomicUsize::new(0),
            changed: Notify::new(),
        }
    }

    fn set_target(&self, target: rustfs_lock::ObjectKey) {
        *self.target.write().expect("signaling lock target should be writable") = Some(target);
    }

    fn clear_observed(&self) {
        self.observed
            .lock()
            .expect("observed lock resources should be writable")
            .clear();
    }

    fn observed(&self) -> Vec<rustfs_lock::ObjectKey> {
        self.observed
            .lock()
            .expect("observed lock resources should be readable")
            .clone()
    }

    async fn wait_for_attempts(&self, expected: usize) {
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let changed = self.changed.notified();
                if self.attempts.load(Ordering::Acquire) >= expected {
                    return;
                }
                changed.await;
            }
        })
        .await
        .expect("target lock attempt should arrive");
    }
}

#[async_trait::async_trait]
impl LockClient for SignalingLockClient {
    async fn acquire_lock(&self, request: &rustfs_lock::LockRequest) -> rustfs_lock::Result<rustfs_lock::LockResponse> {
        self.observed
            .lock()
            .expect("observed lock resources should be writable")
            .push(request.resource.clone());
        if self.target.read().expect("signaling lock target should be readable").as_ref() == Some(&request.resource) {
            self.attempts.fetch_add(1, Ordering::Release);
            self.changed.notify_waiters();
        }
        self.inner.acquire_lock(request).await
    }

    async fn release(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
        self.inner.release(lock_id).await
    }

    async fn refresh(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
        self.inner.refresh(lock_id).await
    }

    async fn force_release(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
        self.inner.force_release(lock_id).await
    }

    async fn check_status(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<Option<rustfs_lock::LockInfo>> {
        self.inner.check_status(lock_id).await
    }

    async fn get_stats(&self) -> rustfs_lock::Result<rustfs_lock::LockStats> {
        self.inner.get_stats().await
    }

    async fn close(&self) -> rustfs_lock::Result<()> {
        self.inner.close().await
    }

    async fn is_online(&self) -> bool {
        self.inner.is_online().await
    }

    async fn is_local(&self) -> bool {
        self.inner.is_local().await
    }
}

#[derive(Debug)]
struct SelectiveLockLossClient {
    target: Arc<std::sync::RwLock<Option<rustfs_lock::ObjectKey>>>,
    refresh_calls: Arc<AtomicUsize>,
    active: tokio::sync::Mutex<HashMap<rustfs_lock::LockId, rustfs_lock::ObjectKey>>,
}

impl SelectiveLockLossClient {
    fn new(target: Arc<std::sync::RwLock<Option<rustfs_lock::ObjectKey>>>, refresh_calls: Arc<AtomicUsize>) -> Self {
        Self {
            target,
            refresh_calls,
            active: tokio::sync::Mutex::new(HashMap::new()),
        }
    }
}

#[async_trait::async_trait]
impl LockClient for SelectiveLockLossClient {
    async fn acquire_lock(&self, request: &rustfs_lock::LockRequest) -> rustfs_lock::Result<rustfs_lock::LockResponse> {
        self.active
            .lock()
            .await
            .insert(request.lock_id.clone(), request.resource.clone());
        Ok(rustfs_lock::LockResponse::success(
            rustfs_lock::LockInfo {
                id: request.lock_id.clone(),
                resource: request.resource.clone(),
                lock_type: request.lock_type,
                status: rustfs_lock::LockStatus::Acquired,
                owner: request.owner.clone(),
                acquired_at: std::time::SystemTime::now(),
                expires_at: std::time::SystemTime::now() + request.ttl,
                last_refreshed: std::time::SystemTime::now(),
                metadata: request.metadata.clone(),
                priority: request.priority,
                wait_start_time: None,
            },
            Duration::ZERO,
        ))
    }

    async fn release(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
        Ok(self.active.lock().await.remove(lock_id).is_some())
    }

    async fn refresh(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
        let resource = self.active.lock().await.get(lock_id).cloned();
        let target = self.target.read().expect("lock-loss target should be readable").clone();
        if resource == target {
            self.refresh_calls.fetch_add(1, Ordering::Release);
            return Ok(false);
        }
        Ok(resource.is_some())
    }

    async fn force_release(&self, lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<bool> {
        self.release(lock_id).await
    }

    async fn check_status(&self, _lock_id: &rustfs_lock::LockId) -> rustfs_lock::Result<Option<rustfs_lock::LockInfo>> {
        Ok(None)
    }

    async fn get_stats(&self) -> rustfs_lock::Result<rustfs_lock::LockStats> {
        Ok(rustfs_lock::LockStats::default())
    }

    async fn close(&self) -> rustfs_lock::Result<()> {
        Ok(())
    }

    async fn is_online(&self) -> bool {
        true
    }

    async fn is_local(&self) -> bool {
        false
    }
}

async fn non_trash_tmp_entries(temp_dirs: &[TempDir]) -> Vec<String> {
    let mut leftovers = Vec::new();
    for temp_dir in temp_dirs {
        let tmp_path = temp_dir.path().join(RUSTFS_META_TMP_BUCKET);
        let mut read_dir = match tokio::fs::read_dir(&tmp_path).await {
            Ok(read_dir) => read_dir,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => panic!("tmp dir {tmp_path:?} should be listable: {err}"),
        };
        while let Some(entry) = read_dir.next_entry().await.expect("tmp dir entry should be readable") {
            let name = entry.file_name().to_string_lossy().to_string();
            if name != ".trash" {
                leftovers.push(format!("{}/{name}", tmp_path.display()));
            }
        }
    }
    leftovers
}

async fn make_bucket_on_all(disks: &[DiskStore], bucket: &str) {
    for disk in disks {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }
}

#[test]
fn multipart_upload_paths_reject_aliases_before_disk_or_lock_use() {
    let bucket = "multipart-path-owner";
    let key = "allowed-key";
    let leaf = format!("{}x1000000000", Uuid::new_v4());
    let encode = |deployment: &str, suffix: &str| {
        base64_simd::URL_SAFE_NO_PAD.encode_to_string(format!("{deployment}.{suffix}").as_bytes())
    };
    for data_movement in [false, true] {
        let canonical = SetDisks::validated_multipart_upload_path(bucket, key, &encode("deployment", &leaf), data_movement)
            .expect("issued upload leaf is accepted");
        assert_eq!(
            canonical,
            SetDisks::validated_multipart_upload_path(bucket, key, &encode("another-deployment", &leaf), data_movement)
                .expect("deployment aliases resolve to the identical disk and lock path")
        );
        for suffix in [
            format!("{leaf}/"),
            format!("{leaf}//"),
            format!("./{leaf}"),
            format!("../{}/{leaf}", SetDisks::get_multipart_sha_dir(bucket, "denied-key")),
            format!("{leaf}\\"),
            format!("{leaf}\0"),
        ] {
            assert!(
                matches!(
                    SetDisks::validated_multipart_upload_path(bucket, key, &encode("deployment", &suffix), data_movement),
                    Err(Error::InvalidUploadID(..))
                ),
                "unsafe upload suffix must not reach path normalization: {suffix:?}"
            );
        }
        assert!(matches!(
            SetDisks::validated_multipart_upload_path(bucket, key, "not-base64!", data_movement),
            Err(Error::InvalidUploadID(..))
        ));
    }
}

#[test]
fn orphan_multipart_identity_requires_canonical_upload_id() {
    let created = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(10);
    let id = Uuid::new_v4();
    let timestamp = (created + time::Duration::seconds(1)).unix_timestamp_nanos();
    let encode = |raw: &str| runtime_sources::deployment_upload_id(raw);
    let upload_id = encode(&format!("{id}x{timestamp}"));
    assert!(orphan_multipart_upload_id_is_canonical(&upload_id));
    for raw in [
        format!("{}x{timestamp}", Uuid::nil()),
        format!("{}x{timestamp}", id.simple()),
        format!("{id}x0{timestamp}"),
        format!("{id}x+{timestamp}"),
        format!("{id}x{timestamp}/../another-upload"),
        format!("../{id}x{timestamp}"),
        format!("{id}x{}", i128::MAX),
    ] {
        assert!(
            !orphan_multipart_upload_id_is_canonical(&encode(&raw)),
            "noncanonical upload identity must be rejected: {raw}"
        );
    }
    assert!(!orphan_multipart_upload_id_is_canonical("not-base64"));
}

#[tokio::test]
async fn orphan_multipart_cleanup_requires_every_disk_to_prove_metadata_absence() {
    let (_temp_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "orphan-multipart-proof";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let upload = set
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("create upload");
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
    let metadata_path = format!("{upload_path}/{STORAGE_FORMAT_FILE}");
    let leftover_path = format!("{upload_path}/part.late");
    for disk in &disks {
        disk.write_all(RUSTFS_META_MULTIPART_BUCKET, &leftover_path, Bytes::from_static(b"late part"))
            .await
            .expect("write late part fixture");
    }
    for disk in &disks[..3] {
        disk.delete(RUSTFS_META_MULTIPART_BUCKET, &metadata_path, Default::default())
            .await
            .expect("remove majority metadata");
    }
    let opts = ObjectOptions::default();
    assert!(
        set.lock_orphan_multipart_cleanup(bucket, object, &upload.upload_id, &opts, &[])
            .await
            .is_err(),
        "one surviving metadata copy must block orphan recovery"
    );
    disks[3]
        .write_all(RUSTFS_META_MULTIPART_BUCKET, &metadata_path, Bytes::from_static(b"corrupt metadata"))
        .await
        .expect("corrupt final metadata copy");
    assert!(
        set.lock_orphan_multipart_cleanup(bucket, object, &upload.upload_id, &opts, &[])
            .await
            .is_err(),
        "corrupt metadata must not be treated as absence"
    );
    disks[3]
        .delete(RUSTFS_META_MULTIPART_BUCKET, &metadata_path, Default::default())
        .await
        .expect("remove final metadata copy");
    set.disks.write().await[3] = None;
    assert!(
        set.lock_orphan_multipart_cleanup(bucket, object, &upload.upload_id, &opts, &[])
            .await
            .is_err(),
        "an unreachable disk must not be hidden by absence quorum"
    );
    set.disks.write().await[3] = Some(disks[3].clone());
    for disk in &disks {
        assert_eq!(
            disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &leftover_path)
                .await
                .expect("failed preflight must preserve every part"),
            Bytes::from_static(b"late part")
        );
    }

    let guard = set
        .lock_orphan_multipart_cleanup(bucket, object, &upload.upload_id, &opts, &[])
        .await
        .expect("all disks now prove metadata absence");
    assert!(guard.delete(bucket, object, &opts).await.expect("recover exact staging"));
    drop(guard);
    for disk in &disks {
        assert!(matches!(
            disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &upload_path, -1).await,
            Err(DiskError::FileNotFound | DiskError::VolumeNotFound)
        ));
    }
    let guard = set
        .lock_orphan_multipart_cleanup(bucket, object, &upload.upload_id, &opts, &[])
        .await
        .expect("already absent staging remains provably absent");
    assert!(
        !guard
            .delete(bucket, object, &opts)
            .await
            .expect("absence does not report recovery")
    );
}

#[tokio::test]
async fn orphan_multipart_cleanup_rejects_metadata_directory_on_one_disk() {
    let (temp_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "orphan-multipart-directory";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let upload = set
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("create upload");
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
    let metadata_path = format!("{upload_path}/{STORAGE_FORMAT_FILE}");
    let leftover_path = format!("{upload_path}/part.late");
    for disk in &disks {
        disk.write_all(RUSTFS_META_MULTIPART_BUCKET, &leftover_path, Bytes::from_static(b"late part"))
            .await
            .expect("stage a real leftover while the upload is active");
        disk.delete(RUSTFS_META_MULTIPART_BUCKET, &metadata_path, Default::default())
            .await
            .expect("model a crash that removed the upload head but retained its payload");
    }
    let metadata_directory = temp_dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&metadata_path);
    tokio::fs::create_dir_all(&metadata_directory)
        .await
        .expect("replace one missing metadata file with a directory");
    let (_, errors) =
        SetDisks::read_all_raw_file_info(&set.disks.read().await, RUSTFS_META_MULTIPART_BUCKET, &upload_path, false).await;
    assert!(
        errors.iter().all(|error| matches!(error, Some(DiskError::FileNotFound))),
        "raw metadata reads alone must reproduce the directory-as-absence case: {errors:?}"
    );
    assert!(
        set.lock_orphan_multipart_cleanup(bucket, object, &upload.upload_id, &ObjectOptions::default(), &[])
            .await
            .is_err(),
        "one physical metadata directory must block cleanup on every disk"
    );
    assert!(metadata_directory.is_dir(), "failed preflight must preserve the metadata directory");
    for disk in &disks {
        assert_eq!(
            disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &leftover_path)
                .await
                .expect("failed preflight must preserve every leftover part"),
            Bytes::from_static(b"late part")
        );
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum OrphanMultipartLockDomainCase {
    Shared,
    Independent,
    PartiallyOverlapping,
}

async fn check_orphan_multipart_distributed_lock_owners(case: OrphanMultipartLockDomainCase) {
    let ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
    ctx.update_erasure_type(SetupType::DistErasure).await;
    let first_client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::new())));
    let second_client: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(Arc::new(rustfs_lock::GlobalLockManager::new())));
    let second_clients = match case {
        OrphanMultipartLockDomainCase::Shared => vec![first_client.clone()],
        OrphanMultipartLockDomainCase::Independent => vec![second_client],
        OrphanMultipartLockDomainCase::PartiallyOverlapping => {
            vec![first_client.clone(), second_client]
        }
    };
    let (first_dirs, first_disks, first_set) =
        hermetic_set_disks_with_lockers_and_ctx(4, 0, 2, vec![first_client], ctx.clone()).await;
    let (second_dirs, second_disks, second_set) = hermetic_set_disks_with_lockers_and_ctx(4, 1, 2, second_clients, ctx).await;
    let bucket = "orphan-multipart-dist-locks";
    let object = "object";
    make_bucket_on_all(&first_disks, bucket).await;
    make_bucket_on_all(&second_disks, bucket).await;
    let upload_id = runtime_sources::deployment_upload_id(&format!(
        "{}x{}",
        Uuid::new_v4(),
        OffsetDateTime::now_utc().unix_timestamp_nanos()
    ));
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    for directory in first_dirs.iter().chain(second_dirs.iter()) {
        let staging = directory.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_path);
        tokio::fs::create_dir_all(&staging)
            .await
            .expect("create exact orphan staging");
        tokio::fs::write(staging.join("part.late"), b"late part")
            .await
            .expect("write orphan part");
    }
    let opts = ObjectOptions::default();
    let first_guard = first_set
        .lock_orphan_multipart_cleanup(bucket, object, &upload_id, &opts, &[])
        .await
        .expect("first domain has an orphan");
    let second_result = tokio::time::timeout(
        Duration::from_secs(10),
        second_set.lock_orphan_multipart_cleanup(bucket, object, &upload_id, &opts, std::slice::from_ref(&first_guard)),
    )
    .await
    .expect("lock-domain admission must not wait on a guard it already owns");
    if case == OrphanMultipartLockDomainCase::PartiallyOverlapping {
        let error = match second_result {
            Ok(_) => {
                panic!("one existing quorum cannot authorize a partially overlapping domain")
            }
            Err(error) => error,
        };
        assert!(error.to_string().contains("partially overlapping lock domains"));
        for directory in first_dirs.iter().chain(second_dirs.iter()) {
            assert!(
                directory
                    .path()
                    .join(RUSTFS_META_MULTIPART_BUCKET)
                    .join(&upload_path)
                    .join("part.late")
                    .exists(),
                "uncertain lock coverage must preserve every physical part"
            );
        }
        return;
    }
    let second_guard = second_result.expect("the second pool has a proven lock domain");
    assert_eq!(
        Arc::ptr_eq(&first_guard.lock_guard, &second_guard.lock_guard),
        case == OrphanMultipartLockDomainCase::Shared,
        "only the same exact backend may share a real upload guard across pool labels"
    );
    let second_namespace = second_set
        .new_ns_lock(RUSTFS_META_MULTIPART_BUCKET, &upload_path)
        .await
        .unwrap();
    let mut second_writer = Box::pin(second_namespace.get_write_lock(Duration::from_secs(10)));
    assert!(futures::poll!(&mut second_writer).is_pending());
    if case == OrphanMultipartLockDomainCase::Shared {
        drop(first_guard);
        assert!(
            futures::poll!(&mut second_writer).is_pending(),
            "the second pool must retain the shared real owner after the first guard drops"
        );
        drop(second_guard);
        drop(
            tokio::time::timeout(Duration::from_secs(10), second_writer)
                .await
                .expect("the shared backend should release after the last owner")
                .expect("shared-domain writer resumes"),
        );
        return;
    }
    let first_namespace = first_set
        .new_ns_lock(RUSTFS_META_MULTIPART_BUCKET, &upload_path)
        .await
        .unwrap();
    let mut first_writer = Box::pin(first_namespace.get_write_lock(Duration::from_secs(10)));
    assert!(futures::poll!(&mut first_writer).is_pending());
    drop(first_guard);
    drop(
        tokio::time::timeout(Duration::from_secs(10), first_writer)
            .await
            .expect("first domain should release independently")
            .expect("first writer resumes"),
    );
    assert!(futures::poll!(&mut second_writer).is_pending(), "the second real owner must remain held");
    drop(second_guard);
    drop(
        tokio::time::timeout(Duration::from_secs(10), second_writer)
            .await
            .expect("second domain should release with its owner")
            .expect("second writer resumes"),
    );
}

#[tokio::test]
async fn orphan_multipart_cleanup_keeps_separate_distributed_lock_owners() {
    check_orphan_multipart_distributed_lock_owners(OrphanMultipartLockDomainCase::Independent).await;
}

#[tokio::test]
async fn orphan_multipart_cleanup_reuses_shared_distributed_owner_across_pools() {
    check_orphan_multipart_distributed_lock_owners(OrphanMultipartLockDomainCase::Shared).await;
}

#[tokio::test]
async fn orphan_multipart_cleanup_rejects_partially_overlapping_distributed_domains() {
    check_orphan_multipart_distributed_lock_owners(OrphanMultipartLockDomainCase::PartiallyOverlapping).await;
}

async fn stage_upload_with_create_opts(
    set_disks: &Arc<SetDisks>,
    bucket: &str,
    object: &str,
    content: &[u8],
    create_opts: &ObjectOptions,
) -> (String, Vec<CompletePart>) {
    let upload = set_disks
        .new_multipart_upload(bucket, object, create_opts)
        .await
        .expect("multipart upload should be created");
    let mut reader = PutObjReader::new(
        HashReader::from_stream(
            Cursor::new(content.to_vec()),
            content.len() as i64,
            content.len() as i64,
            None,
            None,
            false,
        )
        .expect("hash reader should be constructed"),
    );
    let part = set_disks
        .put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, create_opts)
        .await
        .expect("uploading the part should succeed");
    (
        upload.upload_id,
        vec![CompletePart {
            part_num: part.part_num,
            etag: part.etag,
            ..Default::default()
        }],
    )
}

#[tokio::test]
#[serial(capacity_dirty_scope)]
async fn recovered_disk_multipart_cleanup_marks_each_snapshot_it_mutates() {
    use rustfs_object_capacity::capacity_scope::drain_global_dirty_scopes;

    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "recovered-multipart-cleanup";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("initialize a real upload on every snapshot member");
    let (source, _) = set_disks
        .check_upload_id_exists(bucket, object, &upload.upload_id, true)
        .await
        .expect("active upload metadata");
    let upload_root = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
    let data_path = format!("{upload_root}/{}", source.data_dir.expect("source data directory"));
    let recovered = disk_stores[0].clone();
    let part_path = format!("{data_path}/part.1.meta");
    recovered
        .write_all(RUSTFS_META_MULTIPART_BUCKET, &part_path, Bytes::from_static(b"stale part metadata"))
        .await
        .expect("recovered disk should contain staged part metadata");

    set_disks.disks.write().await[0] = None;
    let stale_snapshot = set_disks.get_disks_internal().await;
    assert!(stale_snapshot[0].is_none(), "the pre-cleanup snapshot must exclude the disk");
    set_disks.disks.write().await[0] = Some(recovered.clone());
    let expected = capacity_scope_from_disks(&[Some(recovered.clone())])
        .disks
        .into_iter()
        .collect::<HashSet<_>>();
    let _ = drain_global_dirty_scopes();

    set_disks.cleanup_multipart_path(std::slice::from_ref(&part_path)).await;
    assert!(matches!(
        recovered.read_all(RUSTFS_META_MULTIPART_BUCKET, &part_path).await,
        Err(DiskError::FileNotFound)
    ));
    let part_marked = drain_global_dirty_scopes().into_iter().collect::<HashSet<_>>();
    assert!(expected.is_subset(&part_marked), "part cleanup must mark the recovered disk it mutated");

    let upload_path = format!("{data_path}/part.1");
    recovered
        .write_all(RUSTFS_META_MULTIPART_BUCKET, &upload_path, Bytes::from_static(b"stale upload shard"))
        .await
        .expect("recovered disk should contain staged upload data");
    set_disks
        .delete_all_with_quorum(RUSTFS_META_MULTIPART_BUCKET, &upload_root, 3)
        .await
        .expect("upload cleanup should use the recovered disk");
    assert!(matches!(
        recovered.read_all(RUSTFS_META_MULTIPART_BUCKET, &upload_path).await,
        Err(DiskError::FileNotFound)
    ));
    let upload_marked = drain_global_dirty_scopes().into_iter().collect::<HashSet<_>>();
    assert!(
        expected.is_subset(&upload_marked),
        "upload cleanup must mark the recovered disk it actually mutated"
    );
}

#[tokio::test]
#[serial(capacity_dirty_scope)]
async fn complete_multipart_waits_for_tail_before_releasing_guards_and_marking_capacity() {
    use rustfs_object_capacity::capacity_scope::drain_global_dirty_scopes;

    temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true"))], async {
        let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
        let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
        let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
        let instance_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
        instance_ctx.update_erasure_type(SetupType::DistErasure).await;
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers_and_ctx(4, 0, 2, lockers, instance_ctx).await;
        let bucket = "multipart-early-ack-capacity-scope";
        let object = "multipart-early-ack-capacity-scope-object";
        make_bucket_on_all(&disk_stores, bucket).await;
        let mut initial = PutObjReader::from_vec(vec![b'0'; 1 << 20]);
        set_disks
            .put_object(bucket, object, &mut initial, &ObjectOptions::default())
            .await
            .expect("initial object should commit before the multipart overwrite");
        drop(
            set_disks
                .acquire_write_lock_diag("multipart_capacity_fixture_ready", bucket, object)
                .await
                .expect("initial object tail should drain before the multipart overwrite"),
        );
        let multipart_body = vec![b'1'; 1 << 20];
        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, object, &multipart_body, &ObjectOptions::default()).await;
        let (staged, _) = set_disks
            .check_upload_id_exists(bucket, object, &upload_id, true)
            .await
            .expect("staged upload metadata should be readable");
        let competing_upload_id = upload_id.clone();
        let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
        let source_data_dir = staged.data_dir.expect("staged multipart data dir should exist");
        let paused_physical_slot = staged
            .erasure
            .distribution
            .iter()
            .position(|index| *index == 1)
            .expect("logical rename slot zero must have one physical participant");
        let staged_part = format!("{upload_id_path}/{source_data_dir}/part.1");
        let source_paths = [
            format!("{upload_id_path}/xl.meta"),
            format!("{staged_part}.meta"),
            staged_part,
        ];
        let mut source_files = Vec::new();
        for disk in &disk_stores {
            let mut files = Vec::new();
            for path in &source_paths {
                files.push(
                    disk.read_all(RUSTFS_META_MULTIPART_BUCKET, path)
                        .await
                        .expect("snapshot acknowledged source"),
                );
            }
            source_files.push(files);
        }
        let observed_upload_id = upload_id.clone();
        let observed_parts = parts.clone();
        signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path.clone()));
        let candidate_disks = disk_stores.iter().cloned().map(Some).collect::<Vec<_>>();
        let expected = capacity_scope_from_disks(&candidate_disks)
            .disks
            .into_iter()
            .collect::<HashSet<_>>();
        let _ = drain_global_dirty_scopes();

        let rename_barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);
        let rename_tasks = rename_fanout_barrier::observe_tasks(object);
        let complete_store = Arc::clone(&set_disks);
        let mut complete = tokio::spawn(async move {
            let mut opts = ObjectOptions::default();
            assert!(opts.set_quota_admission(0, u64::MAX));
            complete_store
                .complete_multipart_upload(bucket, object, &upload_id, parts, &opts)
                .await
        });
        tokio::time::timeout(Duration::from_secs(30), rename_barrier.wait_until_paused())
            .await
            .expect("multipart completion should pause one tail disk during rename");

        let abort_store = Arc::clone(&set_disks);
        let abort = tokio::spawn(async move {
            abort_store
                .abort_multipart_upload(bucket, object, &competing_upload_id, &ObjectOptions::default())
                .await
        });
        signaling.wait_for_attempts(2).await;

        // Observe actual publication on three physical slots; a paused
        // task or disappearing source shard alone is not a quorum proof.
        let published_data_dir = tokio::time::timeout(Duration::from_secs(30), async {
            loop {
                let mut published = Vec::new();
                for (disk_index, disk) in disk_stores.iter().enumerate() {
                    let fi = disk
                        .read_version("", bucket, object, "", &ReadOptions::default())
                        .await
                        .expect("target metadata remains readable during publication");
                    if completed_multipart_upload_matches(
                        &fi.metadata,
                        &fi.parts,
                        fi.deleted,
                        &observed_upload_id,
                        &observed_parts,
                        bucket,
                        object,
                    )
                    .expect("physical completion identity")
                    {
                        let directory = fi.data_dir.expect("published target directory");
                        assert_ne!(directory, source_data_dir, "each attempt uses a fresh final directory");
                        assert_eq!(fi.erasure.distribution.get(disk_index), Some(&fi.erasure.index));
                        let shard = disk
                            .read_all(bucket, &format!("{object}/{directory}/part.1"))
                            .await
                            .expect("published physical shard");
                        assert_eq!(&shard, &source_files[disk_index][2], "acknowledged shard bytes on disk {disk_index}");
                        published.push(fi);
                    }
                }
                if published.len() == 3 && rename_tasks.running() == 1 {
                    let identities = published.iter().map(SetDisks::file_info_quorum_hash).collect::<HashSet<_>>();
                    let directories = published.iter().map(|fi| fi.data_dir).collect::<HashSet<_>>();
                    assert_eq!(identities.len(), 1, "three physical slots share the same publication identity");
                    assert_eq!(directories.len(), 1, "three physical slots share the same fresh attempt");
                    break published[0].data_dir.expect("published directory");
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("unpaused multipart publications must drain before the tail is released");
        for (disk_index, disk) in disk_stores.iter().enumerate() {
            for (path, expected) in source_paths[1..].iter().zip(&source_files[disk_index][1..]) {
                assert_eq!(
                    &disk
                        .read_all(RUSTFS_META_MULTIPART_BUCKET, path)
                        .await
                        .expect("source shard and part metadata survive"),
                    expected
                );
            }
            let head = disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &source_paths[0]).await;
            if disk_index == paused_physical_slot {
                assert_eq!(head.expect("paused participant retains its active head"), source_files[disk_index][0]);
            } else {
                assert!(
                    matches!(head, Err(DiskError::FileNotFound)),
                    "published participant {disk_index} atomically consumes its source head"
                );
            }
        }
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut complete).await.is_err(),
            "multipart completion must not publish success while a tail rename is still paused"
        );
        let initial = drain_global_dirty_scopes().into_iter().collect::<HashSet<_>>();
        assert!(
            initial.is_empty(),
            "capacity must not be marked as committed before the full multipart rename finishes"
        );
        assert!(!abort.is_finished(), "the in-flight completion must retain the multipart upload guard");

        signaling.set_target(rustfs_lock::ObjectKey::new(bucket, object));
        let object_attempt = signaling.attempts.load(Ordering::Acquire) + 1;
        let probe_store = Arc::clone(&set_disks);
        let object_probe = tokio::spawn(async move {
            probe_store
                .acquire_write_lock_diag("multipart_tail_object_guard_probe", bucket, object)
                .await
        });
        signaling.wait_for_attempts(object_attempt).await;
        assert!(!object_probe.is_finished(), "the in-flight completion must retain the object guard");

        rename_barrier.release();
        let completed = complete
            .await
            .expect("multipart task should join after tail release")
            .expect("multipart completion should return after every tail rename finishes");
        object_probe
            .await
            .expect("object guard probe should join after completion releases")
            .expect("object guard probe should acquire after completion releases");
        let abort_err = abort
            .await
            .expect("abort task should join after completion releases")
            .expect_err("the committed upload should no longer exist");
        assert!(
            matches!(abort_err, StorageError::InvalidUploadID(..)),
            "the completed upload must be absent after the tail drains, got: {abort_err:?}"
        );

        for (disk_index, disk) in disk_stores.iter().enumerate() {
            let fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .unwrap_or_else(|err| panic!("disk {disk_index} must claim its quota fence and finish the rename: {err}"));
            assert_eq!(fi.data_dir, Some(published_data_dir));
            assert_eq!(fi.erasure.distribution.get(disk_index), Some(&fi.erasure.index));
            assert_eq!(fi.metadata.get("etag"), completed.etag.as_ref());
            assert_eq!(
                disk.read_all(bucket, &format!("{object}/{published_data_dir}/part.1"))
                    .await
                    .expect("final physical shard"),
                source_files[disk_index][2]
            );
        }
        let mut reader = set_disks
            .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("completed object reader");
        let mut actual = Vec::new();
        reader.stream.read_to_end(&mut actual).await.expect("completed payload");
        assert_eq!(actual, multipart_body);

        let after_cleanup = drain_global_dirty_scopes().into_iter().collect::<HashSet<_>>();
        assert!(
            expected.is_subset(&after_cleanup),
            "the completed multipart commit must mark every candidate disk dirty"
        );
    })
    .await;
}

async fn put_test_part(
    set_disks: &Arc<SetDisks>,
    bucket: &str,
    object: &str,
    upload_id: &str,
    part_number: usize,
    content: &[u8],
    actual_size: i64,
) -> CompletePart {
    put_test_part_with_opts(
        set_disks,
        bucket,
        object,
        upload_id,
        part_number,
        (content, actual_size),
        &ObjectOptions::default(),
    )
    .await
}

async fn put_test_part_with_opts(
    set_disks: &Arc<SetDisks>,
    bucket: &str,
    object: &str,
    upload_id: &str,
    part_number: usize,
    part: (&[u8], i64),
    opts: &ObjectOptions,
) -> CompletePart {
    let (content, actual_size) = part;
    let mut reader = PutObjReader::new(
        HashReader::from_stream(Cursor::new(content.to_vec()), content.len() as i64, actual_size, None, None, false)
            .expect("hash reader should be constructed"),
    );
    let part = set_disks
        .put_object_part(bucket, object, upload_id, part_number, &mut reader, opts)
        .await
        .expect("uploading the part should succeed");
    CompletePart {
        part_num: part.part_num,
        etag: part.etag,
        ..Default::default()
    }
}

#[tokio::test]
#[serial(body_cache_hook)]
async fn codec_streaming_checks_degraded_later_part_before_success() {
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "codec-later-part";
    let object = "two-parts";
    make_bucket_on_all(&disks, bucket).await;
    let opts = ObjectOptions {
        shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Legacy),
        write_completion: crate::object_api::WriteCompletion::TailDrained,
        ..Default::default()
    };
    let upload = set.new_multipart_upload(bucket, object, &opts).await.expect("create upload");
    let mut payload = vec![0x5a; 64 * 1024 * 1024];
    payload[62 * 1024 * 1024..].fill(0x6b);
    let (first, last) = payload.split_at(60 * 1024 * 1024);
    let mut parts = Vec::new();
    for (number, bytes) in [(1, first), (2, last)] {
        parts.push(
            put_test_part_with_opts(
                &set,
                bucket,
                object,
                &upload.upload_id,
                number,
                (bytes, i64::try_from(bytes.len()).expect("part size")),
                &opts,
            )
            .await,
        );
    }
    set.clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, parts, &opts)
        .await
        .expect("complete upload");

    // Only part 2 loses parity during setup, after the first part has streamed.
    let mut data_path = None;
    let last_md5 = rustfs_utils::hash::FastMd5::digest(last);
    for (dir, disk) in dirs.iter().zip(&disks) {
        let fi = disk
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("read part metadata");
        assert!(fi.parts[1].integrity.is_none());
        assert_eq!(crate::set_disk::parse_plain_part_digest(&fi.parts[1].etag), Some(last_md5));
        let path = dir
            .path()
            .join(bucket)
            .join(object)
            .join(fi.data_dir.expect("data directory").to_string())
            .join("part.2");
        if fi.erasure.index > fi.erasure.data_blocks {
            std::fs::remove_file(path).expect("remove second part parity");
        } else if fi.erasure.index == 1 {
            data_path = Some(path);
        }
    }
    let opts = ObjectOptions {
        no_lock: true,
        suppress_read_repair: true,
        ..Default::default()
    };
    temp_env::async_with_vars(
        [
            ("RUSTFS_GET_CODEC_STREAMING_ROLLOUT", None::<&str>),
            ("RUSTFS_GET_CODEC_STREAMING_MULTIPART_ENABLE", Some("true")),
        ],
        async {
            let read = async |body: &mut Vec<u8>| {
                let mut reader = set
                    .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                    .await
                    .expect("open multipart GET");
                assert_eq!(crate::set_disk::test_get_object_reader_path_id(), 5, "must exercise codec streaming");
                reader.stream.read_to_end(body).await
            };
            let mut body = Vec::new();
            read(&mut body).await.expect("valid data at exact quorum");
            assert!(body == payload);

            // Replace whole frames including their bitrot checksums, leaving the part ETag intact.
            let path = data_path.expect("first data shard");
            let mut bytes = std::fs::read(&path).expect("read second part data");
            let half = bytes.len() / 2;
            bytes.copy_within(..half, half);
            std::fs::write(path, bytes).expect("install stale frames");
            body.clear();
            let error = read(&mut body)
                .await
                .expect_err("stale second part cannot reach successful EOF");
            assert!(error.to_string().contains("inconsistent read source shards"), "{error}");
            assert!(body.starts_with(first) && body.len() < payload.len(), "must withhold final stripe");
        },
    )
    .await;
}

/// A preserved opaque 32-hex part ETag must stay the client-visible ETag
/// (`CompleteMultipartUpload` validates it) while exact-quorum reads and heal
/// verify the bytes against the locally computed content digest recorded in
/// the part record's separate `content_digest` field.
#[tokio::test]
#[serial(body_cache_hook)]
async fn multipart_preserved_opaque_etag_verifies_with_local_content_digest() {
    use rustfs_heal_contracts::heal_channel::{HealOpts, HealScanMode};

    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-preserved-opaque";
    let object = "two-parts";
    make_bucket_on_all(&disks, bucket).await;
    let opaque = "0123456789abcdef0123456789abcdef";
    let opts = ObjectOptions {
        shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Legacy),
        write_completion: crate::object_api::WriteCompletion::TailDrained,
        preserve_etag: Some(opaque.to_owned()),
        ..Default::default()
    };
    let upload = set.new_multipart_upload(bucket, object, &opts).await.expect("create upload");
    let first = vec![0x5a; 2 * 1024 * 1024];
    let second = vec![0x6b; 1024 * 1024];
    let mut parts = Vec::new();
    for (number, bytes) in [(1usize, &first), (2usize, &second)] {
        let part = put_test_part_with_opts(
            &set,
            bucket,
            object,
            &upload.upload_id,
            number,
            (bytes.as_slice(), i64::try_from(bytes.len()).expect("part size")),
            &opts,
        )
        .await;
        assert_eq!(
            part.etag.as_deref(),
            Some(opaque),
            "the client-visible part ETag must stay the preserved opaque token"
        );
        parts.push(part);
    }
    set.clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, parts, &opts)
        .await
        .expect("complete upload with preserved part ETags");

    let mut payload = first.clone();
    payload.extend_from_slice(&second);

    // Drop both parity part files so each part can only be decoded from the
    // exact data-shard quorum, where the whole-part digest is the only proof.
    let mut data_parts = 0usize;
    let mut parity_parts = 0usize;
    for (dir, disk) in dirs.iter().zip(&disks) {
        let fi = disk
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("read completed part metadata");
        assert_eq!(fi.parts.len(), 2);
        for (part, bytes) in fi.parts.iter().zip([&first, &second]) {
            assert_eq!(part.etag, opaque, "stored part ETag stays the preserved token");
            assert_eq!(
                crate::set_disk::parse_plain_part_digest(part.content_digest.as_deref().unwrap_or_default()),
                Some(rustfs_utils::hash::FastMd5::digest(bytes)),
                "the local content digest is recorded separately from the ETag"
            );
        }
        let data_dir = dir
            .path()
            .join(bucket)
            .join(object)
            .join(fi.data_dir.expect("data directory").to_string());
        let is_parity = fi.erasure.index > fi.erasure.data_blocks;
        for number in [1usize, 2] {
            let path = data_dir.join(format!("part.{number}"));
            if is_parity {
                std::fs::remove_file(path).expect("remove parity part file");
                parity_parts += 1;
            } else {
                assert!(path.exists(), "data part file must exist");
                data_parts += 1;
            }
        }
    }
    assert!(parity_parts > 0 && data_parts > 0);

    let read_opts = ObjectOptions {
        no_lock: true,
        suppress_read_repair: true,
        ..Default::default()
    };
    let mut reader = set
        .get_object_reader(bucket, object, None, HeaderMap::new(), &read_opts)
        .await
        .expect("open degraded multipart GET");
    let mut body = Vec::new();
    reader
        .stream
        .read_to_end(&mut body)
        .await
        .expect("an opaque preserved ETag must not reject intact bytes at exact quorum");
    assert_eq!(body, payload);

    let (healed, err) = set
        .heal_object(
            bucket,
            object,
            "",
            &HealOpts {
                no_lock: true,
                scan_mode: HealScanMode::Normal,
                ..Default::default()
            },
        )
        .await
        .expect("heal intact multipart object with preserved ETag at exact quorum");
    assert!(err.is_none(), "{err:?}");
    assert!(healed.drives_healed().is_some(), "heal should report its drive outcome");

    // Round-trip again once heal has rebuilt the parity part files.
    let mut reader = set
        .get_object_reader(
            bucket,
            object,
            None,
            HeaderMap::new(),
            &ObjectOptions {
                no_lock: true,
                ..Default::default()
            },
        )
        .await
        .expect("open repaired multipart GET");
    let mut restored = Vec::new();
    reader
        .stream
        .read_to_end(&mut restored)
        .await
        .expect("read repaired multipart object");
    assert_eq!(restored, payload);
}

#[tokio::test]
#[serial(body_cache_hook)]
async fn multipart_preserved_matching_etag_persists_content_digest_and_verifies() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-preserved-matching-etag";
    let object = "part";
    make_bucket_on_all(&disks, bucket).await;
    let body = vec![0x4c; 2 * 1024 * 1024];
    let digest = rustfs_utils::hash::FastMd5::digest(&body);
    let digest_hex = rustfs_utils::crypto::hex(digest);
    let opts = ObjectOptions {
        shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Legacy),
        write_completion: crate::object_api::WriteCompletion::TailDrained,
        preserve_etag: Some(digest_hex.clone()),
        ..Default::default()
    };
    let upload = set.new_multipart_upload(bucket, object, &opts).await.expect("create upload");
    let part = put_test_part_with_opts(
        &set,
        bucket,
        object,
        &upload.upload_id,
        1,
        (body.as_slice(), i64::try_from(body.len()).expect("part size")),
        &opts,
    )
    .await;
    assert_eq!(part.etag.as_deref(), Some(digest_hex.as_str()));
    set.clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &opts)
        .await
        .expect("complete upload with matching preserved ETag");

    let expected_descriptor = format!("1={digest_hex}");
    for disk in &disks {
        let fi = disk
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("read completed multipart metadata");
        assert_eq!(fi.parts[0].etag, digest_hex);
        assert_eq!(
            fi.parts[0].content_digest.as_deref(),
            Some(digest_hex.as_str()),
            "a preserved part ETag equal to the local digest must still persist an explicit sidecar"
        );
        assert_eq!(
            get_consistent_str(&fi.metadata, rustfs_filemeta::SUFFIX_PART_CONTENT_DIGEST),
            Some(expected_descriptor.as_str())
        );
        assert_eq!(crate::set_disk::read::full_part_digest(&fi, &fi.parts[0], 0, body.len()), Some(digest));
    }
}

#[tokio::test]
#[serial(body_cache_hook)]
async fn rolling_version_multipart_2plus2_completion_reads_and_conflict_fails_closed() {
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-rolling-digest";
    make_bucket_on_all(&disks, bucket).await;
    let opaque = "0123456789abcdef0123456789abcdef";
    let opts = ObjectOptions {
        no_lock: true,
        shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Legacy),
        write_completion: crate::object_api::WriteCompletion::TailDrained,
        preserve_etag: Some(opaque.to_owned()),
        ..Default::default()
    };
    let first: Vec<u8> = (0..2 * 1024 * 1024).map(|index| ((index * 13 + 7) % 251) as u8).collect();
    let second: Vec<u8> = (0..2 * 1024 * 1024).map(|index| ((index * 29 + 11) % 251) as u8).collect();
    let first_digest = rustfs_utils::crypto::hex(rustfs_utils::hash::FastMd5::digest(&first));
    let second_digest = rustfs_utils::crypto::hex(rustfs_utils::hash::FastMd5::digest(&second));
    let stale_digest = "f".repeat(32);
    let mut payload = first.clone();
    payload.extend_from_slice(&second);

    async fn rewrite_peer_digests(disk: &DiskStore, upload_path: &str, data_dir: &str, replacements: [Option<String>; 2]) {
        for (index, replacement) in replacements.into_iter().enumerate() {
            let path = format!("{upload_path}/{data_dir}/part.{}.meta", index + 1);
            let mut parts = disk
                .read_parts(RUSTFS_META_MULTIPART_BUCKET, std::slice::from_ref(&path))
                .await
                .expect("read uploaded part metadata");
            assert_eq!(parts.len(), 1);
            parts[0].content_digest = replacement;
            let bytes = parts[0].marshal_msg().expect("marshal uploaded part metadata");
            disk.write_all(RUSTFS_META_MULTIPART_BUCKET, &path, bytes.into())
                .await
                .expect("rewrite uploaded part metadata");
        }
    }

    let scenarios = [
        ("mixed-2-new-2-old", [Some(1), Some(1), None, None], true),
        ("mixed-stale-minority", [Some(1), Some(1), Some(2), None], true),
        ("mixed-2-vs-2-split", [Some(1), Some(1), Some(2), Some(2)], false),
    ];
    for (object, peer_modes, should_complete) in scenarios {
        let upload = set
            .new_multipart_upload(bucket, object, &opts)
            .await
            .expect("create rolling-version upload");
        let mut parts = Vec::new();
        for (number, bytes) in [(1usize, &first), (2usize, &second)] {
            parts.push(
                put_test_part_with_opts(
                    &set,
                    bucket,
                    object,
                    &upload.upload_id,
                    number,
                    (bytes.as_slice(), i64::try_from(bytes.len()).expect("part size")),
                    &opts,
                )
                .await,
            );
        }
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
        let upload_fi = disks[0]
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &upload_path, "", &ReadOptions::default())
            .await
            .expect("read upload metadata");
        let data_dir = upload_fi.data_dir.expect("upload data directory").to_string();
        for (disk, mode) in disks.iter().zip(peer_modes) {
            let replacements = match mode {
                Some(1) => [Some(first_digest.clone()), Some(second_digest.clone())],
                Some(2) => [Some(stale_digest.clone()), Some(stale_digest.clone())],
                None => [None, None],
                _ => unreachable!(),
            };
            rewrite_peer_digests(disk, &upload_path, &data_dir, replacements).await;
        }
        if should_complete {
            set.clone()
                .complete_multipart_upload(bucket, object, &upload.upload_id, parts, &opts)
                .await
                .unwrap_or_else(|error| panic!("{object}: completion must elect the strict-majority digest: {error}"));
        } else {
            let error = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload.upload_id, parts, &opts)
                .await
                .expect_err("a 2-vs-2 digest split must fail closed");
            assert!(
                matches!(error, Error::ErasureReadQuorum | Error::InsufficientReadQuorum(..)),
                "{object}: unexpected conflict error {error:?}"
            );
            continue;
        }

        let mut data_shard_path = None;
        let mut removed_parity_parts = 0usize;
        for (dir, disk) in dirs.iter().zip(&disks) {
            let fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("read completed mixed-version metadata");
            for (part, expected) in fi.parts.iter().zip([first_digest.as_str(), second_digest.as_str()]) {
                assert_eq!(part.etag, opaque);
                assert_eq!(part.content_digest.as_deref(), Some(expected), "{object}: completed digest");
            }
            let data_dir = dir
                .path()
                .join(bucket)
                .join(object)
                .join(fi.data_dir.expect("completed data directory").to_string());
            if fi.erasure.index > fi.erasure.data_blocks {
                for number in [1usize, 2] {
                    std::fs::remove_file(data_dir.join(format!("part.{number}"))).expect("remove parity part");
                    removed_parity_parts += 1;
                }
            } else if fi.erasure.index == 1 {
                data_shard_path = Some(data_dir.join("part.2"));
            }
        }

        assert!(
            removed_parity_parts > 0,
            "{object}: parity part files must be removed to force exact quorum"
        );
        let read_opts = ObjectOptions {
            no_lock: true,
            suppress_read_repair: true,
            ..Default::default()
        };
        let mut reader = set
            .get_object_reader(bucket, object, None, HeaderMap::new(), &read_opts)
            .await
            .expect("open exact-quorum mixed-version GET");
        let mut body = Vec::new();
        reader
            .stream
            .read_to_end(&mut body)
            .await
            .expect("mixed-version completion must retain the majority digest for exact-quorum verification");
        assert_eq!(body, payload, "{object}: object payload");
        drop(reader);

        // Make the second part's second stripe a valid-bitrot stale copy of
        // its first stripe. With parity removed, the exact-quorum read must
        // reject the corrupted tail instead of returning the stale bytes.
        let data_shard_path = data_shard_path.expect("one data shard path");
        let mut shard = std::fs::read(&data_shard_path).expect("read data shard for stale copy");
        let half = shard.len() / 2;
        shard.copy_within(..half, half);
        std::fs::write(&data_shard_path, shard).expect("write stale data shard");
        let mut reader = set
            .get_object_reader(bucket, object, None, HeaderMap::new(), &read_opts)
            .await
            .expect("open stale exact-quorum mixed-version GET");
        let mut stale_body = Vec::new();
        let error = reader
            .stream
            .read_to_end(&mut stale_body)
            .await
            .expect_err("stale exact-quorum bytes must fail closed");
        assert!(
            error.to_string().contains("inconsistent read source shards"),
            "{object}: unexpected fail-closed error {error}"
        );
        assert!(stale_body.len() < payload.len(), "{object}: the failed tail must be withheld");
    }
}

#[tokio::test]
async fn list_object_parts_pagination_preserves_sparse_markers_and_terminates() {
    let (_temp_dirs, disks, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-pagination";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let opts = ObjectOptions::default();
    let upload = set_disks
        .new_multipart_upload(bucket, object, &opts)
        .await
        .expect("multipart upload should be created");

    let empty = set_disks
        .list_object_parts(bucket, object, &upload.upload_id, None, 2, &opts)
        .await
        .expect("empty upload should be listable");
    assert!(empty.parts.is_empty());
    assert!(!empty.is_truncated);
    assert_eq!(empty.next_part_number_marker, Some(0));
    let owner = empty.recorded_owner.expect("the empty page has the recorded owner");
    assert_eq!((owner.bucket.as_str(), owner.object.as_str()), (bucket, object));

    for part_number in [10, 1, 3] {
        put_test_part(&set_disks, bucket, object, &upload.upload_id, part_number, b"part", 4).await;
    }

    for (marker, max_parts, expected_parts, expected_truncated) in [
        (None, 0, vec![], false),
        (None, 1, vec![1], true),
        (None, 2, vec![1, 3], true),
        (None, 3, vec![1, 3, 10], false),
        (None, MAX_PARTS_COUNT + 1, vec![1, 3, 10], false),
        (Some(1), 2, vec![3, 10], false),
        (Some(2), 1, vec![3], true),
        (Some(3), 2, vec![10], false),
        (Some(10), 2, vec![], false),
        (Some(11), 2, vec![], false),
    ] {
        let page = set_disks
            .list_object_parts(bucket, object, &upload.upload_id, marker, max_parts, &opts)
            .await
            .expect("uploaded parts should be listable");
        assert_eq!(page.part_number_marker, marker.unwrap_or_default());
        assert_eq!(page.max_parts, max_parts.min(MAX_PARTS_COUNT));
        assert_eq!(page.parts.iter().map(|part| part.part_num).collect::<Vec<_>>(), expected_parts);
        assert_eq!(page.is_truncated, expected_truncated);
        assert_eq!(page.next_part_number_marker, Some(expected_parts.last().copied().unwrap_or(0)));
        assert_eq!(page.recorded_owner.as_ref(), Some(&owner));
    }
}

#[tokio::test]
async fn list_object_parts_echoes_upload_and_part_checksums() {
    let (_temp_dirs, disks, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-checksum-listing";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let payloads: [&[u8]; 2] = [b"first checksummed part", b"second checksummed part"];
    let (upload_id, _, checksums) =
        stage_checksummed_multipart_upload(&set_disks, bucket, object, Some(rustfs_rio::ChecksumType::SHA256), &payloads).await;

    let page = set_disks
        .list_object_parts(bucket, object, &upload_id, None, 10, &ObjectOptions::default())
        .await
        .expect("checksummed parts should be listable");

    assert_eq!(page.checksum_algorithm, "SHA256");
    assert_eq!(page.checksum_type, "COMPOSITE");
    assert_eq!(page.parts.len(), payloads.len());
    for (part, checksum) in page.parts.iter().zip(&checksums) {
        assert_eq!(
            part.checksums.as_ref().and_then(|checksums| checksums.get("SHA256")),
            Some(&checksum.encoded),
            "part {} must echo its recorded checksum",
            part.part_num
        );
    }
}

#[tokio::test]
async fn list_parts_baseline_legacy_owner_metadata() {
    let (_roots, disks, set) = hermetic_set_disks(4).await;
    let bucket = "list-parts-owner-observation";
    let object = "object";
    let opts = ObjectOptions::default();
    make_bucket_on_all(&disks, bucket).await;
    let upload = set.new_multipart_upload(bucket, object, &opts).await.expect("real upload");
    let path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
    let owner_keys = [
        RUSTFS_MULTIPART_BUCKET_KEY,
        "x-minio-internal-multipart-bucket",
        RUSTFS_MULTIPART_OBJECT_KEY,
        "x-minio-internal-multipart-object",
    ];
    for (label, values) in [
        ("rustfs", [Some(bucket), None, Some(object), None]),
        ("minio", [None, Some(bucket), None, Some(object)]),
        ("both", [Some(bucket), Some(bucket), Some(object), Some(object)]),
        ("no bucket", [None, None, Some(object), None]),
        ("no object", [Some(bucket), None, None, None]),
        ("other bucket", [Some("other-bucket"), None, Some(object), None]),
        ("other object", [Some(bucket), None, Some("other-object"), None]),
        ("bucket aliases differ", [Some(bucket), Some("other-bucket"), Some(object), None]),
        ("object aliases differ", [Some(bucket), None, Some(object), Some("other-object")]),
    ] {
        for disk in &disks {
            let mut fi = disk
                .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
                .await
                .expect("read actual upload metadata");
            for (key, value) in owner_keys.into_iter().zip(values) {
                if let Some(value) = value {
                    fi.metadata.insert(key.to_owned(), value.to_owned());
                } else {
                    fi.metadata.remove(key);
                }
            }
            disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, fi)
                .await
                .expect("write the synthetic owner metadata");
        }
        let page = set
            .list_object_parts(bucket, object, &upload.upload_id, None, 1, &opts)
            .await
            .unwrap_or_else(|error| panic!("{label}: {error:?}"));
        assert_eq!((page.bucket.as_str(), page.object.as_str()), (bucket, object), "{label}");
        assert!(page.parts.is_empty(), "{label}");
        let expected = matches!(label, "rustfs" | "minio" | "both").then_some((bucket, object));
        assert_eq!(
            page.recorded_owner
                .as_ref()
                .map(|owner| (owner.bucket.as_str(), owner.object.as_str())),
            expected,
            "{label}"
        );
        let info = set
            .get_multipart_info(bucket, object, &upload.upload_id, &opts)
            .await
            .unwrap_or_else(|error| panic!("{label}: {error:?}"));
        assert_eq!((info.bucket.as_str(), info.object.as_str()), (bucket, object), "{label}");
        assert_eq!(info.upload_id, upload.upload_id, "{label}");
        assert_eq!(info.user_defined, page.user_defined, "{label}");
        let (bound_info, owner) = set
            .lookup_multipart_part_binding(bucket, object, &upload.upload_id, &opts)
            .await
            .unwrap_or_else(|error| panic!("{label}: {error:?}"));
        assert_eq!((bound_info.bucket.as_str(), bound_info.object.as_str()), (bucket, object), "{label}");
        assert_eq!(bound_info.upload_id, upload.upload_id, "{label}");
        assert_eq!(
            owner.as_ref().map(|owner| (owner.bucket.as_str(), owner.object.as_str())),
            page.recorded_owner
                .as_ref()
                .map(|owner| (owner.bucket.as_str(), owner.object.as_str())),
            "{label}"
        );
        assert_eq!(bound_info.user_defined, page.user_defined, "{label}");
    }
}

#[test]
fn multipart_owner_matches_encoded_namespace_before_decoding() {
    let bucket = "owner-bucket";
    let object = encode_dir_object("directory/");
    let mut metadata = HashMap::new();
    insert_str(&mut metadata, "multipart-bucket", bucket.to_owned());
    insert_str(&mut metadata, "multipart-object", object.clone());
    let owner = recorded_multipart_owner(&metadata, bucket, &object).expect("matching metadata");
    assert_eq!((owner.bucket.as_str(), owner.object.as_str()), (bucket, "directory/"));
    assert!(recorded_multipart_owner(&metadata, bucket, "directory/").is_none());
    assert!(recorded_multipart_owner(&metadata, "other-bucket", &object).is_none());
    metadata.insert("X-Minio-Internal-Multipart-Object".to_owned(), "foreign".to_owned());
    assert!(recorded_multipart_owner(&metadata, bucket, &object).is_none());
    metadata.remove("X-Minio-Internal-Multipart-Object");
    insert_str(&mut metadata, "multipart-object", String::new());
    assert!(recorded_multipart_owner(&metadata, bucket, &object).is_none());
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn multipart_part_binding_uses_one_snapshot_under_upload_read_lock() {
    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let lockers: Vec<Arc<dyn LockClient>> = vec![Arc::new(LocalClient::with_manager(manager))];
    let (_dirs, disks, set) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
    let bucket = "part-binding-snapshot";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let upload = set
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("create upload");
    let path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
    for disk in &disks {
        let mut fi = disk
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
            .await
            .expect("read upload metadata");
        fi.metadata.insert("x-amz-meta-observation".to_owned(), "before".to_owned());
        disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, fi)
            .await
            .expect("write initial observation");
    }

    let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::PartBindingAfterMetadata);
    let lookup_set = Arc::clone(&set);
    let upload_id = upload.upload_id.clone();
    let lookup = tokio::spawn(async move {
        lookup_set
            .lookup_multipart_part_binding(bucket, object, &upload_id, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;
    let upload_lock = set
        .new_ns_lock(RUSTFS_META_MULTIPART_BUCKET, &path)
        .await
        .expect("create upload lock");
    let lock_error = upload_lock
        .get_write_lock(Duration::from_millis(50))
        .await
        .expect_err("the binding must retain its upload read lock while observing metadata");
    assert!(matches!(lock_error, rustfs_lock::LockError::Timeout { .. }));

    // Bypass the upload lock to detect an accidental second metadata read.
    for disk in &disks {
        let mut fi = disk
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
            .await
            .expect("read upload metadata");
        insert_str(&mut fi.metadata, "multipart-object", "foreign".to_owned());
        fi.metadata.insert("x-amz-meta-observation".to_owned(), "after".to_owned());
        disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, fi)
            .await
            .expect("write changed observation");
    }
    barrier.release();
    let (info, owner) = lookup.await.expect("lookup task").expect("initial binding");
    assert_eq!(info.user_defined.get("x-amz-meta-observation").map(String::as_str), Some("before"));
    let owner = owner.expect("initial owner");
    assert_eq!((owner.bucket.as_str(), owner.object.as_str()), (bucket, object));
    drop(barrier);

    let (updated, owner) = set
        .lookup_multipart_part_binding(bucket, object, &upload.upload_id, &ObjectOptions::default())
        .await
        .expect("updated binding");
    assert_eq!(updated.user_defined.get("x-amz-meta-observation").map(String::as_str), Some("after"));
    assert!(owner.is_none(), "a changed recorded namespace must not produce owner evidence");
    upload_lock
        .get_write_lock(Duration::from_secs(5))
        .await
        .expect("the upload read lock is released after the observation");
}

async fn object_transaction_epochs(disks: &[DiskStore], bucket: &str, object: &str) -> Vec<Option<Uuid>> {
    let mut epochs = Vec::with_capacity(disks.len());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    for (disk_index, disk) in disks.iter().enumerate() {
        let file_info = loop {
            match disk.read_version("", bucket, object, "", &ReadOptions::default()).await {
                Ok(file_info) => break file_info,
                Err(DiskError::FileNotFound) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Err(err) => panic!("disk {disk_index} should persist object metadata: {err}"),
            }
        };
        epochs.push(
            file_info
                .object_transaction_epoch()
                .unwrap_or_else(|err| panic!("disk {disk_index} transaction epoch should decode: {err}")),
        );
    }
    epochs
}

#[tokio::test]
#[serial(storage_class_env)]
async fn object_transaction_fencing_requires_live_fleet_proof_before_multipart_commit() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-transaction-fencing-no-proof";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let (upload_id, parts) =
        stage_upload_with_create_opts(&set_disks, bucket, object, b"must-not-complete-without-proof", &ObjectOptions::default())
            .await;

    let err = temp_env::async_with_vars(
        [
            (rustfs_config::ENV_OBJECT_TRANSACTION_FENCING_WRITE, Some("true")),
            (rustfs_config::ENV_OBJECT_TRANSACTION_FENCING_FLEET_CONFIRMED, Some("true")),
        ],
        async {
            set_disks
                .clone()
                .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), &ObjectOptions::default())
                .await
        },
    )
    .await
    .expect_err("multipart completion must fail closed without a live fleet proof");

    assert!(
        err.to_string()
            .contains("object transaction fencing requires a live fleet capability proof"),
        "unexpected error: {err:?}"
    );
    set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect_err("failed fenced completion must not publish object metadata");
}

#[tokio::test]
#[serial(storage_class_env)]
async fn object_transaction_fencing_persists_epoch_on_multipart_commit() {
    let _proof = install_remote_version_state_fleet_proof_for_test("object-transaction-fencing-test");
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-object-transaction-epoch";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let (upload_id, parts) =
        stage_upload_with_create_opts(&set_disks, bucket, object, b"multipart fenced epoch", &ObjectOptions::default()).await;

    let epochs = temp_env::async_with_vars(
        [
            (rustfs_config::ENV_OBJECT_TRANSACTION_FENCING_WRITE, Some("true")),
            (rustfs_config::ENV_OBJECT_TRANSACTION_FENCING_FLEET_CONFIRMED, Some("true")),
            (ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("true")),
        ],
        async {
            let rename_barrier = rename_fanout_barrier::arm(object, 0, rename_fanout_barrier::PHASE_RENAME);
            let complete_store = Arc::clone(&set_disks);
            let mut complete = tokio::spawn(async move {
                complete_store
                    .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), &ObjectOptions::default())
                    .await
            });

            tokio::time::timeout(Duration::from_secs(30), rename_barrier.wait_until_paused())
                .await
                .expect("multipart completion should pause one tail disk during rename");
            assert!(
                tokio::time::timeout(Duration::from_millis(100), &mut complete).await.is_err(),
                "fenced multipart completion must wait for every rename tail before returning"
            );
            rename_barrier.release();
            complete
                .await
                .expect("fenced multipart task should join after tail release")
                .expect("fenced multipart completion should commit with a live proof");
            object_transaction_epochs(&disk_stores, bucket, object).await
        },
    )
    .await;
    let first = epochs[0].expect("fenced multipart completion should persist an epoch");
    assert!(!first.is_nil());
    assert!(epochs.into_iter().all(|epoch| epoch == Some(first)));
}

#[tokio::test]
#[serial(storage_class_env)]
async fn object_transaction_fencing_rejects_stale_multipart_epoch() {
    let _proof = install_remote_version_state_fleet_proof_for_test("object-transaction-fencing-test");
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-object-transaction-stale-epoch";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    temp_env::async_with_vars(
        [
            (rustfs_config::ENV_OBJECT_TRANSACTION_FENCING_WRITE, Some("true")),
            (rustfs_config::ENV_OBJECT_TRANSACTION_FENCING_FLEET_CONFIRMED, Some("true")),
        ],
        async {
            let mut initial_reader = PutObjReader::from_vec(b"initial fenced object".to_vec());
            set_disks
                .put_object(
                    bucket,
                    object,
                    &mut initial_reader,
                    &ObjectOptions {
                        no_lock: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("initial fenced PUT should commit");
            let initial_epoch = object_transaction_epochs(&disk_stores, bucket, object)
                .await
                .into_iter()
                .next()
                .flatten()
                .expect("initial fenced PUT should persist an epoch");

            let (upload_id, parts) =
                stage_upload_with_create_opts(&set_disks, bucket, object, b"stale multipart body", &ObjectOptions::default())
                    .await;
            let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::BeforeTransactionEpochVerify);
            let stale_set = Arc::clone(&set_disks);
            let stale = tokio::spawn(async move {
                stale_set
                    .clone()
                    .complete_multipart_upload(
                        bucket,
                        object,
                        &upload_id,
                        parts,
                        &ObjectOptions {
                            no_lock: true,
                            ..Default::default()
                        },
                    )
                    .await
            });
            barrier.wait_until_paused().await;

            let mut winner_reader = PutObjReader::from_vec(b"winning put body".to_vec());
            set_disks
                .put_object(
                    bucket,
                    object,
                    &mut winner_reader,
                    &ObjectOptions {
                        no_lock: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("concurrent fenced PUT should advance the epoch");
            let winning_epoch = object_transaction_epochs(&disk_stores, bucket, object)
                .await
                .into_iter()
                .next()
                .flatten()
                .expect("winning fenced PUT should persist an epoch");
            assert_ne!(winning_epoch, initial_epoch);

            barrier.release();
            let err = stale
                .await
                .expect("stale multipart task should not panic")
                .expect_err("stale epoch multipart completion must be rejected");
            assert_eq!(err, StorageError::PreconditionFailed);

            let final_epochs = object_transaction_epochs(&disk_stores, bucket, object).await;
            assert!(final_epochs.into_iter().all(|epoch| epoch == Some(winning_epoch)));
            let mut reader = set_disks
                .get_object_reader(
                    bucket,
                    object,
                    None,
                    HeaderMap::new(),
                    &ObjectOptions {
                        no_lock: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("winning object should remain readable");
            let mut restored = Vec::new();
            reader
                .stream
                .read_to_end(&mut restored)
                .await
                .expect("winning body should stream");
            assert_eq!(restored, b"winning put body");
        },
    )
    .await;
}

#[tokio::test]
async fn complete_multipart_quota_rejection_preserves_destination_and_upload() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-quota-admission-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let existing_payload = b"existing object";
    let mut existing_reader = PutObjReader::from_vec(existing_payload.to_vec());
    let existing = set_disks
        .put_object(bucket, object, &mut existing_reader, &ObjectOptions::default())
        .await
        .expect("existing object should be stored");

    let payload = vec![0x51; 4096];
    let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &payload, &ObjectOptions::default()).await;
    let mut denied_opts = ObjectOptions::default();
    assert!(denied_opts.set_quota_admission(100, 4180));

    let err = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), &denied_opts)
        .await
        .expect_err("completion larger than the remaining quota must be rejected");
    assert!(matches!(
        err,
        StorageError::QuotaExceeded {
            current: 100,
            limit: 4180
        }
    ));

    let current = set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("quota rejection must preserve the existing destination");
    assert_eq!(current.etag, existing.etag);
    assert!(
        set_disks
            .check_upload_id_exists(bucket, object, &upload_id, false)
            .await
            .is_ok(),
        "quota rejection must leave the multipart upload retryable"
    );

    let mut allowed_opts = ObjectOptions::default();
    assert!(allowed_opts.set_quota_admission(100, 4181));
    let completed = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts, &allowed_opts)
        .await
        .expect("completion at the exact remaining-quota boundary should succeed");
    assert_eq!(completed.get_actual_size().expect("completed logical size should resolve"), 4096);
}

#[tokio::test]
async fn complete_multipart_quota_uses_compressed_logical_size() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-compressed-quota-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let mut create_opts = ObjectOptions::default();
    insert_str(&mut create_opts.user_defined, SUFFIX_COMPRESSION, "S2".to_string());
    let upload = set_disks
        .new_multipart_upload(bucket, object, &create_opts)
        .await
        .expect("multipart upload should be created");
    let part = put_test_part(&set_disks, bucket, object, &upload.upload_id, 1, &[0x52; 128], 8192).await;
    let mut complete_opts = ObjectOptions::default();
    assert!(complete_opts.set_quota_admission(0, 4096));

    let err = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
        .await
        .expect_err("logical size above the remaining quota must be rejected");
    assert!(matches!(err, StorageError::QuotaExceeded { current: 0, limit: 4096 }));
    assert!(
        set_disks
            .check_upload_id_exists(bucket, object, &upload.upload_id, false)
            .await
            .is_ok(),
        "quota rejection must leave compressed parts retryable"
    );
}

#[tokio::test]
async fn replication_quota_uses_server_observed_part_size_as_lower_bound() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-replication-quota-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let mut create_opts = ObjectOptions::default();
    insert_str(&mut create_opts.user_defined, SUFFIX_COMPRESSION, "S2".to_string());
    let upload = set_disks
        .new_multipart_upload(bucket, object, &create_opts)
        .await
        .expect("replication multipart upload should be created");
    let part = put_test_part(&set_disks, bucket, object, &upload.upload_id, 1, &[0x72; 4096], 1).await;
    let mut complete_opts = ObjectOptions {
        replication_request: true,
        ..Default::default()
    };
    assert!(complete_opts.set_quota_admission(0, 4095));

    let err = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part.clone()], &complete_opts)
        .await
        .expect_err("a forged tiny replication logical size must not reduce quota admission");
    assert!(matches!(err, StorageError::QuotaExceeded { current: 0, limit: 4095 }));
    assert!(
        set_disks
            .check_upload_id_exists(bucket, object, &upload.upload_id, false)
            .await
            .is_ok(),
        "quota rejection must leave replicated multipart parts retryable"
    );

    assert!(complete_opts.set_quota_admission(0, 4096));
    let completed = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
        .await
        .expect("the physical safety boundary should admit the transformed replica");
    assert_eq!(completed.get_actual_size().expect("replica logical size should parse"), 1);
}

#[tokio::test]
async fn direct_multipart_quota_uses_server_observed_part_size_as_lower_bound() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-direct-quota-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let part = put_test_part(&set_disks, bucket, object, &upload.upload_id, 1, &[0x73; 4096], 1).await;
    let mut complete_opts = ObjectOptions::default();
    assert!(complete_opts.set_quota_admission(0, 4095));

    let err = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
        .await
        .expect_err("a forged tiny direct logical size must not reduce quota admission");
    assert!(matches!(err, StorageError::QuotaExceeded { current: 0, limit: 4095 }));
    assert!(
        set_disks
            .check_upload_id_exists(bucket, object, &upload.upload_id, false)
            .await
            .is_ok(),
        "quota rejection must leave direct multipart parts retryable"
    );
}

#[tokio::test]
async fn quota_rejects_ciphertext_replication_without_a_server_observed_logical_size() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-compressed-ciphertext-quota-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let mut create_opts = ObjectOptions::default();
    insert_str(&mut create_opts.user_defined, SUFFIX_COMPRESSION, "S2".to_string());
    insert_str(
        &mut create_opts.user_defined,
        rustfs_utils::http::SUFFIX_REPLICATION_PRESERVE_CIPHERTEXT,
        "true".to_string(),
    );
    let upload = set_disks
        .new_multipart_upload(bucket, object, &create_opts)
        .await
        .expect("ciphertext multipart upload should be created");
    let payload = vec![0x74; 4096];
    let part = put_test_part(&set_disks, bucket, object, &upload.upload_id, 1, &payload, 1).await;
    let mut complete_opts = ObjectOptions {
        replication_request: true,
        ..Default::default()
    };
    assert!(complete_opts.set_quota_admission(0, u64::MAX));

    let err = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
        .await
        .expect_err("ciphertext replication has no server-observed logical quota size");
    assert!(matches!(err, StorageError::PartMissingOrCorrupt));
    assert!(
        set_disks
            .check_upload_id_exists(bucket, object, &upload.upload_id, false)
            .await
            .is_ok(),
        "rejection must leave ciphertext multipart parts retryable"
    );
}

#[tokio::test]
async fn complete_multipart_quota_rejects_invalid_logical_sizes() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-invalid-logical-size-bucket";
    make_bucket_on_all(&disk_stores, bucket).await;

    let mut create_opts = ObjectOptions::default();
    insert_str(&mut create_opts.user_defined, SUFFIX_COMPRESSION, "S2".to_string());
    let mut complete_opts = ObjectOptions::default();
    assert!(complete_opts.set_quota_admission(0, u64::MAX));

    let negative_upload = set_disks
        .new_multipart_upload(bucket, "negative", &create_opts)
        .await
        .expect("negative-size upload should be created");
    let negative_part = put_test_part(&set_disks, bucket, "negative", &negative_upload.upload_id, 1, &[0x53], -1).await;
    let negative_err = set_disks
        .clone()
        .complete_multipart_upload(bucket, "negative", &negative_upload.upload_id, vec![negative_part], &complete_opts)
        .await
        .expect_err("negative logical size must fail closed");
    assert!(matches!(negative_err, StorageError::PartMissingOrCorrupt));

    let overflow_upload = set_disks
        .new_multipart_upload(bucket, "overflow", &create_opts)
        .await
        .expect("overflow upload should be created");
    let first = put_test_part(&set_disks, bucket, "overflow", &overflow_upload.upload_id, 1, &[0x54], i64::MAX).await;
    let second = put_test_part(&set_disks, bucket, "overflow", &overflow_upload.upload_id, 2, &[0x55], 1).await;
    let overflow_err = set_disks
        .clone()
        .complete_multipart_upload(bucket, "overflow", &overflow_upload.upload_id, vec![first, second], &complete_opts)
        .await
        .expect_err("overflowing logical size must fail closed");
    assert!(matches!(overflow_err, StorageError::PartMissingOrCorrupt));
}

#[tokio::test]
async fn complete_multipart_validates_declared_replication_size_without_quota() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-replication-declared-size-bucket";
    make_bucket_on_all(&disk_stores, bucket).await;

    for (object, declared) in [
        ("text", "abc"),
        ("negative", "-1"),
        ("empty", ""),
        ("overflow", "18446744073709551615"),
    ] {
        let upload = set_disks
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("replication multipart upload should be created");
        let part = put_test_part(&set_disks, bucket, object, &upload.upload_id, 1, &[0x76; 5], 5).await;
        let mut complete_opts = ObjectOptions {
            replication_request: true,
            ..Default::default()
        };
        insert_str(&mut complete_opts.user_defined, SUFFIX_ACTUAL_OBJECT_SIZE_CAP, declared.to_string());

        let err = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
            .await
            .expect_err("invalid declared replica size must not be persisted");
        assert!(matches!(err, StorageError::PartMissingOrCorrupt), "{object}: {err:?}");
    }

    // u64 values above i64::MAX must also fail on quota-enforced buckets.
    let quota_upload = set_disks
        .new_multipart_upload(bucket, "quota-overflow", &ObjectOptions::default())
        .await
        .expect("quota replication upload should be created");
    let quota_part = put_test_part(&set_disks, bucket, "quota-overflow", &quota_upload.upload_id, 1, &[0x78; 5], 5).await;
    let mut quota_complete_opts = ObjectOptions {
        replication_request: true,
        ..Default::default()
    };
    assert!(quota_complete_opts.set_quota_admission(0, u64::MAX));
    insert_str(&mut quota_complete_opts.user_defined, SUFFIX_ACTUAL_OBJECT_SIZE_CAP, u64::MAX.to_string());
    let quota_err = set_disks
        .clone()
        .complete_multipart_upload(bucket, "quota-overflow", &quota_upload.upload_id, vec![quota_part], &quota_complete_opts)
        .await
        .expect_err("i64-overflowing declared replica size must fail under quota too");
    assert!(matches!(quota_err, StorageError::PartMissingOrCorrupt));

    let upload = set_disks
        .new_multipart_upload(bucket, "valid", &ObjectOptions::default())
        .await
        .expect("replication multipart upload should be created");
    let part = put_test_part(&set_disks, bucket, "valid", &upload.upload_id, 1, &[0x77; 5], 5).await;
    let mut complete_opts = ObjectOptions {
        replication_request: true,
        ..Default::default()
    };
    insert_str(&mut complete_opts.user_defined, SUFFIX_ACTUAL_OBJECT_SIZE_CAP, "5".to_string());
    let completed = set_disks
        .clone()
        .complete_multipart_upload(bucket, "valid", &upload.upload_id, vec![part], &complete_opts)
        .await
        .expect("well-formed declared replica size should be accepted");
    assert_eq!(completed.get_actual_size().expect("replica logical size should parse"), 5);
}

#[tokio::test]
async fn multipart_only_honors_replication_ssec_crc_for_replication_or_data_movement() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-ssec-crc-guard-bucket";
    make_bucket_on_all(&disk_stores, bucket).await;

    let forged_checksum = vec![0xBB; 8];
    let encoded_forged = base64_simd::STANDARD.encode_to_string(&forged_checksum);

    // Ordinary multipart create + complete must ignore SUFFIX_REPLICATION_SSEC_CRC.
    let mut ordinary_create_opts = ObjectOptions::default();
    rustfs_utils::http::insert_header_map(
        &mut ordinary_create_opts.user_defined,
        SUFFIX_REPLICATION_SSEC_CRC,
        encoded_forged.clone(),
    );
    let ordinary_upload = set_disks
        .new_multipart_upload(bucket, "ordinary", &ordinary_create_opts)
        .await
        .expect("ordinary upload should be created");
    let ordinary_part = put_test_part(&set_disks, bucket, "ordinary", &ordinary_upload.upload_id, 1, &[0x55; 5], 5).await;
    let mut ordinary_complete_opts = ObjectOptions::default();
    rustfs_utils::http::insert_header_map(
        &mut ordinary_complete_opts.user_defined,
        SUFFIX_REPLICATION_SSEC_CRC,
        encoded_forged.clone(),
    );
    let ordinary_completed = set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            "ordinary",
            &ordinary_upload.upload_id,
            vec![ordinary_part],
            &ordinary_complete_opts,
        )
        .await
        .expect("ordinary multipart completion should succeed");
    assert_ne!(
        ordinary_completed.checksum.as_deref(),
        Some(forged_checksum.as_slice()),
        "ordinary multipart upload must not promote replication-ssec-crc into object checksum"
    );

    // Authorized replication multipart completion must still honor SUFFIX_REPLICATION_SSEC_CRC.
    let mut repl_create_opts = ObjectOptions {
        replication_request: true,
        ..Default::default()
    };
    rustfs_utils::http::insert_header_map(
        &mut repl_create_opts.user_defined,
        SUFFIX_REPLICATION_SSEC_CRC,
        encoded_forged.clone(),
    );
    let repl_upload = set_disks
        .new_multipart_upload(bucket, "replicated", &repl_create_opts)
        .await
        .expect("replication upload should be created");
    let repl_part = put_test_part(&set_disks, bucket, "replicated", &repl_upload.upload_id, 1, &[0x66; 5], 5).await;
    let mut repl_complete_opts = ObjectOptions {
        replication_request: true,
        ..Default::default()
    };
    rustfs_utils::http::insert_header_map(&mut repl_complete_opts.user_defined, SUFFIX_REPLICATION_SSEC_CRC, encoded_forged);
    let repl_completed = set_disks
        .clone()
        .complete_multipart_upload(bucket, "replicated", &repl_upload.upload_id, vec![repl_part], &repl_complete_opts)
        .await
        .expect("replication multipart completion should succeed");
    assert_eq!(
        repl_completed.checksum.as_deref(),
        Some(forged_checksum.as_slice()),
        "replication multipart completion must preserve sealed SSE-C checksum"
    );
}

#[tokio::test]
#[serial]
async fn data_movement_upload_is_hidden_from_external_multipart_operations() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "data-movement-upload-complete-bucket";
    make_bucket_on_all(&disk_stores, bucket).await;
    let mut durable_metadata = HashMap::new();
    rustfs_utils::http::insert_str(&mut durable_metadata, rustfs_utils::http::SUFFIX_DATA_MOVED, "true".to_string());
    rustfs_utils::http::insert_str(
        &mut durable_metadata,
        rustfs_utils::http::SUFFIX_PART_CHECKSUMS,
        r#"[[1,[["CRC32C","AAAAAA=="]]]]"#.to_string(),
    );
    rustfs_utils::http::insert_str(
        &mut durable_metadata,
        rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD,
        "residual-final-marker".to_string(),
    );
    let ordinary_opts = ObjectOptions {
        user_defined: durable_metadata,
        ..Default::default()
    };
    let (upload_id, parts) =
        stage_upload_with_create_opts(&set_disks, bucket, "ordinary-object", b"ordinary multipart body", &ordinary_opts).await;
    set_disks
        .clone()
        .complete_multipart_upload(bucket, "ordinary-object", &upload_id, parts, &ordinary_opts)
        .await
        .expect("durable object metadata must not claim upload ownership");
    let completed = set_disks
        .get_object_info(
            bucket,
            "ordinary-object",
            &ObjectOptions {
                include_part_checksums: true,
                ..Default::default()
            },
        )
        .await
        .expect("completed staging checksum metadata should remain readable");
    assert_eq!(
        completed.parts[0]
            .checksums
            .as_ref()
            .and_then(|checksums| checksums.get("CRC32C"))
            .map(String::as_str),
        Some("AAAAAA==")
    );

    let object = "owned-object";
    let mut metadata = HashMap::new();
    rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD, "true".to_string());
    rustfs_utils::http::insert_str(
        &mut metadata,
        rustfs_utils::http::SUFFIX_PART_CHECKSUMS,
        r#"[[1,[["CRC32C","AAAAAA=="]]]]"#.to_string(),
    );
    let create_opts = ObjectOptions {
        data_movement: true,
        user_defined: metadata,
        ..Default::default()
    };
    let upload = set_disks
        .new_multipart_upload(bucket, object, &create_opts)
        .await
        .expect("data movement upload should be created");
    let upload_id = upload.upload_id;
    let ordinary_upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    let data_movement_upload_path = SetDisks::get_multipart_upload_dir(bucket, object, &upload_id, true);
    assert_eq!(data_movement_upload_path, format!("data-movement/{ordinary_upload_path}"));
    assert!(matches!(
        set_disks.check_upload_id_exists(bucket, object, &upload_id, false).await,
        Err(StorageError::InvalidUploadID(..))
    ));
    set_disks
        .check_upload_id_exists_with_opts(bucket, object, &upload_id, false, &create_opts)
        .await
        .expect("data movement lookup should find the isolated upload");
    let mut part_reader = PutObjReader::from_vec(b"data movement multipart body".to_vec());
    let uploaded_part = set_disks
        .put_object_part(bucket, object, &upload_id, 1, &mut part_reader, &create_opts)
        .await
        .expect("data movement part upload should retain ownership of its upload");
    let parts = vec![CompletePart {
        part_num: uploaded_part.part_num,
        etag: uploaded_part.etag,
        ..Default::default()
    }];

    let listed = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("external multipart listing should succeed");
    assert!(!listed.uploads.iter().any(|upload| upload.upload_id == upload_id));

    let get_err = set_disks
        .get_multipart_info(bucket, object, &upload_id, &ObjectOptions::default())
        .await
        .expect_err("external multipart metadata reads must not expose a data movement upload");
    assert!(matches!(get_err, StorageError::InvalidUploadID(..)));

    let list_parts_err = set_disks
        .list_object_parts(bucket, object, &upload_id, None, MAX_PARTS_COUNT, &ObjectOptions::default())
        .await
        .expect_err("external part listings must not expose a data movement upload");
    assert!(matches!(list_parts_err, StorageError::InvalidUploadID(..)));

    let mut external_part = PutObjReader::from_vec(b"external overwrite".to_vec());
    let put_err = set_disks
        .put_object_part(bucket, object, &upload_id, 1, &mut external_part, &ObjectOptions::default())
        .await
        .expect_err("external part uploads must not modify a data movement upload");
    assert!(matches!(put_err, StorageError::InvalidUploadID(..)));

    let abort_err = set_disks
        .abort_multipart_upload(bucket, object, &upload_id, &ObjectOptions::default())
        .await
        .expect_err("external aborts must not remove a data movement upload");
    assert!(matches!(abort_err, StorageError::InvalidUploadID(..)));

    let external_err = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), &ObjectOptions::default())
        .await
        .expect_err("external completion must not finalize a data movement upload");
    assert!(matches!(external_err, StorageError::InvalidUploadID(..)));

    let internal_parts = set_disks
        .list_object_parts(bucket, object, &upload_id, None, MAX_PARTS_COUNT, &create_opts)
        .await
        .expect("data movement part listing should retain ownership of its upload");
    assert_eq!(internal_parts.parts.len(), 1);

    set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts, &create_opts)
        .await
        .expect("data movement completion should retain ownership of its upload");
    let completed = set_disks
        .get_object_info(
            bucket,
            object,
            &ObjectOptions {
                include_part_checksums: true,
                ..Default::default()
            },
        )
        .await
        .expect("completed data movement object should be readable");
    assert!(
        !rustfs_utils::http::contains_key_str(&completed.user_defined, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID),
        "migration of a source without a completion identity must not invent one"
    );
    assert!(!rustfs_utils::http::contains_key_str(
        &completed.user_defined,
        rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD
    ));
    for suffix in [
        rustfs_utils::http::SUFFIX_DATA_MOVED,
        rustfs_utils::http::SUFFIX_PART_CHECKSUMS,
    ] {
        assert!(
            completed
                .user_defined
                .contains_key(&rustfs_utils::http::internal_key_rustfs(suffix))
        );
        assert!(
            completed
                .user_defined
                .contains_key(&format!("{}{suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX))
        );
    }
    assert_eq!(
        completed.parts[0]
            .checksums
            .as_ref()
            .and_then(|checksums| checksums.get("CRC32C"))
            .map(String::as_str),
        Some("AAAAAA==")
    );

    let abort_object = "owned-abort-object";
    let abort_upload = set_disks
        .new_multipart_upload(bucket, abort_object, &create_opts)
        .await
        .expect("data movement abort upload should be created");
    let abort_err = set_disks
        .abort_multipart_upload(bucket, abort_object, &abort_upload.upload_id, &ObjectOptions::default())
        .await
        .expect_err("external abort must not remove the second data movement upload");
    assert!(matches!(abort_err, StorageError::InvalidUploadID(..)));
    set_disks
        .abort_multipart_upload(bucket, abort_object, &abort_upload.upload_id, &create_opts)
        .await
        .expect("data movement abort should retain ownership of its upload");
}

#[tokio::test]
async fn stale_data_movement_replacement_fails_before_commit_on_outer_fence_loss() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "data-movement-stale-fence-bucket";
    make_bucket_on_all(&disk_stores, bucket).await;
    let old_time = OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND;
    let new_time = old_time + time::Duration::SECOND;

    for (object, namespace_lock_fence, bucket_lifecycle_lock_fence) in [
        ("metadata-fence", Some(NamespaceLockFence::lost_for_test()), None),
        ("bucket-fence", None, Some(NamespaceLockFence::lost_for_test())),
    ] {
        let version_id = Uuid::new_v4();
        let old_body = format!("old-{object}").into_bytes();
        let mut old_reader = PutObjReader::from_vec(old_body.clone());
        set_disks
            .put_object(
                bucket,
                object,
                &mut old_reader,
                &ObjectOptions {
                    data_movement: true,
                    versioned: true,
                    version_id: Some(version_id.to_string()),
                    mod_time: Some(old_time),
                    ..Default::default()
                },
            )
            .await
            .expect("seed old data movement target");

        let replacement_body = format!("new-{object}").into_bytes();
        let create_opts = ObjectOptions {
            data_movement: true,
            ..Default::default()
        };
        let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &replacement_body, &create_opts).await;
        let complete_opts = ObjectOptions {
            data_movement: true,
            versioned: true,
            version_id: Some(version_id.to_string()),
            mod_time: Some(new_time),
            http_preconditions: Some(crate::data_movement::data_movement_target_precondition()),
            namespace_lock_fence,
            bucket_lifecycle_lock_fence,
            object_lock_config_snapshot: Some(Arc::new(ObjectLockConfigSnapshot::new(ObjectLockConfigState::ConfirmedAbsent))),
            ..Default::default()
        };
        let err = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &complete_opts)
            .await
            .expect_err("a lost outer fence must abort stale target replacement");
        assert!(matches!(err, StorageError::NamespaceLockQuorumUnavailable { .. }));

        let mut preserved = set_disks
            .get_object_reader(
                bucket,
                object,
                None,
                HeaderMap::new(),
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(version_id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("read target after rejected replacement");
        let mut preserved_body = Vec::new();
        preserved
            .stream
            .read_to_end(&mut preserved_body)
            .await
            .expect("drain target after rejected replacement");
        assert_eq!(preserved_body, old_body);
        set_disks
            .check_upload_id_exists_with_opts(bucket, object, &upload_id, true, &complete_opts)
            .await
            .expect("fence loss must leave replacement staging retryable");
    }
}

#[tokio::test]
#[serial]
async fn data_movement_multipart_from_real_inline_object_normalizes_new_and_legacy_source_markers() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    set.set_test_storage_class_config(
        crate::config::storageclass::lookup_config_for_pools_without_env(&rustfs_config::server_config::KVS::new(), &[4])
            .expect("fixed per-set inline budget"),
    );
    let bucket = "mpu-inline-migration";
    let source_object = "inline-source";
    let object = "migrated-parts-backed-target";
    make_bucket_on_all(&disks, bucket).await;
    let body = vec![0x43];
    let mut source = PutObjReader::from_vec(body.clone());
    let original = set
        .put_object(
            bucket,
            source_object,
            &mut source,
            &ObjectOptions {
                // The fixture reads disk 0 directly after the PUT.
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                shard_integrity_write_mode: Some(crate::object_api::ShardIntegrityWriteMode::Legacy),
                ..Default::default()
            },
        )
        .await
        .expect("real inline source PUT");
    let source_fi = disks[0]
        .read_version(
            "",
            bucket,
            source_object,
            "",
            &ReadOptions {
                read_data: true,
                ..Default::default()
            },
        )
        .await
        .expect("physical inline source metadata and data");
    assert!(
        source_fi.inline_data() && source_fi.data.is_some(),
        "fixture must exercise a real inline source object"
    );
    let opts = ObjectOptions {
        data_movement: true,
        preserve_etag: original.etag.clone(),
        user_defined: source_fi.metadata.clone(),
        ..Default::default()
    };
    let upload = set
        .new_multipart_upload(bucket, object, &opts)
        .await
        .expect("migration creates a new upload");
    let upload_path = SetDisks::get_multipart_upload_dir(bucket, object, &upload.upload_id, true);
    for disk in &disks {
        let fi = disk
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &upload_path, "", &ReadOptions::default())
            .await
            .expect("new migration source metadata");
        assert!(
            !contains_key_str(&fi.metadata, SUFFIX_INLINE_DATA),
            "new Create removes both inherited inline aliases"
        );
    }
    let part = put_test_part_with_opts(&set, bucket, object, &upload.upload_id, 1, (&body, 1), &opts).await;
    for disk in &disks {
        let mut legacy = disk
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &upload_path, "", &ReadOptions::default())
            .await
            .expect("legacy source fixture");
        assert!(legacy.data.is_none(), "MPI payload is already stored in real part files");
        legacy.set_inline_data();
        disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &upload_path, legacy)
            .await
            .expect("model pre-upgrade inherited inline marker without changing parts");
    }
    let mut source_shards = Vec::new();
    for disk in &disks {
        let source = disk
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &upload_path, "", &ReadOptions::default())
            .await
            .expect("physical source part directory");
        source_shards.push(
            disk.read_all(
                RUSTFS_META_MULTIPART_BUCKET,
                &format!("{upload_path}/{}/part.1", source.data_dir.expect("source data directory")),
            )
            .await
            .expect("snapshot real migration shard"),
        );
    }
    let completed = set
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &opts)
        .await
        .expect("legacy migration source completes into a physical data directory");
    assert_eq!(completed.etag, original.etag);
    for (disk, expected_shard) in disks.iter().zip(source_shards) {
        let fi = disk
            .read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("parts-backed target FI");
        assert!(!fi.inline_data() && fi.data.is_none());
        assert!(!contains_key_str(&fi.metadata, SUFFIX_INLINE_DATA));
        assert!(fi.data_dir.is_some_and(|directory| !directory.is_nil()));
        assert_eq!(
            disk.read_all(bucket, &format!("{object}/{}/part.1", fi.data_dir.expect("parts-backed data directory")))
                .await
                .expect("external target shard exists"),
            expected_shard,
            "inline normalization must preserve the real physical part bytes"
        );
        assert!(
            !contains_key_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID),
            "migration preserves the source's absent application completion identity"
        );
    }
    for key in [source_object, object] {
        let mut reader = set
            .get_object_reader(bucket, key, None, HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("source and target remain readable");
        let mut actual = Vec::new();
        reader.stream.read_to_end(&mut actual).await.expect("whole migrated body");
        assert_eq!(actual, body);
    }
}

#[tokio::test]
#[serial]
async fn data_movement_multipart_preserves_source_part_content_digest_descriptor() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "data-movement-content-digest";
    make_bucket_on_all(&disks, bucket).await;
    let body = b"data movement must not rewrite the source digest descriptor";
    let preserve_etag = "0123456789abcdef0123456789abcdef".to_owned();
    let computed_digest = rustfs_utils::crypto::hex(rustfs_utils::hash::FastMd5::digest(body));

    for (object, source_descriptor, expected_descriptor) in [("absent", None, None), ("opaque-marker", Some("1="), Some("1="))] {
        let mut user_defined = HashMap::new();
        if let Some(descriptor) = source_descriptor {
            insert_str(&mut user_defined, rustfs_filemeta::SUFFIX_PART_CONTENT_DIGEST, descriptor.to_owned());
        }
        let opts = ObjectOptions {
            data_movement: true,
            preserve_etag: Some(preserve_etag.clone()),
            user_defined,
            write_completion: crate::object_api::WriteCompletion::TailDrained,
            ..Default::default()
        };
        let (upload_id, parts) = stage_upload_with_create_opts(&set, bucket, object, body, &opts).await;
        let completed = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &opts)
            .await
            .expect("data movement multipart completion");
        assert_eq!(completed.etag.as_deref(), Some(preserve_etag.as_str()), "{object}");
        assert_eq!(
            get_consistent_str(completed.user_defined.as_ref(), rustfs_filemeta::SUFFIX_PART_CONTENT_DIGEST),
            expected_descriptor,
            "{object}: completion metadata must preserve the source descriptor"
        );
        for disk in &disks {
            let fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("committed data movement metadata");
            assert_eq!(
                get_consistent_str(&fi.metadata, rustfs_filemeta::SUFFIX_PART_CONTENT_DIGEST),
                expected_descriptor,
                "{object}: persisted metadata must preserve the source descriptor"
            );
            assert_eq!(
                fi.parts[0].content_digest.as_deref(),
                match expected_descriptor {
                    Some("1=") => Some(""),
                    None => None,
                    Some(_) => unreachable!(),
                },
                "{object}: the source descriptor must hydrate onto the restored part record"
            );
            assert_ne!(
                fi.parts[0].content_digest.as_deref(),
                Some(computed_digest.as_str()),
                "{object}: data movement must not inject a locally computed digest"
            );
        }
    }
}

#[tokio::test]
#[serial]
async fn data_movement_complete_accepts_unknown_compressed_part_actual_size() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "data-movement-unknown-actual-size-bucket";
    make_bucket_on_all(&disk_stores, bucket).await;

    let mut metadata = HashMap::new();
    rustfs_utils::http::insert_str(
        &mut metadata,
        rustfs_utils::http::SUFFIX_COMPRESSION,
        crate::io_support::rio::compression_metadata_value(rustfs_utils::CompressionAlgorithm::default()),
    );
    rustfs_utils::http::insert_str(
        &mut metadata,
        rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD,
        "source-generation".to_string(),
    );

    for (object, quota_limit) in [("without-quota", None), ("with-quota", Some(u64::MAX))] {
        let create_opts = ObjectOptions {
            data_movement: true,
            user_defined: metadata.clone(),
            ..Default::default()
        };
        let upload = set_disks
            .new_multipart_upload(bucket, object, &create_opts)
            .await
            .expect("data movement upload should be created");

        let mut completed_parts = Vec::new();
        for (number, actual_size) in [(1, -1), (2, 1)] {
            let mut reader = PutObjReader::new(
                HashReader::from_stream(Cursor::new(vec![number as u8]), 1, actual_size, None, None, false)
                    .expect("part reader should be constructed"),
            );
            let part = set_disks
                .put_object_part(bucket, object, &upload.upload_id, number, &mut reader, &create_opts)
                .await
                .expect("data movement part should be written");
            completed_parts.push(CompletePart {
                part_num: number,
                etag: part.etag,
                ..Default::default()
            });
        }

        let missing_size_err = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload.upload_id, completed_parts.clone(), &create_opts)
            .await
            .expect_err("data movement completion must require an authoritative total size");
        assert!(matches!(missing_size_err, StorageError::PartMissingOrCorrupt));

        let mut complete_opts = create_opts.clone();
        rustfs_utils::http::insert_str(&mut complete_opts.user_defined, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "2".to_string());
        if let Some(quota_limit) = quota_limit {
            assert!(complete_opts.set_quota_admission(0, quota_limit));
        }
        let completion = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload.upload_id, completed_parts, &complete_opts)
            .await;

        let completed = completion.expect("data movement completion should accept the persisted unknown-size sentinel");

        assert_eq!(completed.parts[0].actual_size, -1);
        assert_eq!(completed.get_actual_size().expect("completed object actual size"), 2);
    }

    let object = "all-unknown-with-quota";
    let create_opts = ObjectOptions {
        data_movement: true,
        user_defined: metadata.clone(),
        ..Default::default()
    };
    let upload = set_disks
        .new_multipart_upload(bucket, object, &create_opts)
        .await
        .expect("data movement upload should be created");
    let part = put_test_part_with_opts(&set_disks, bucket, object, &upload.upload_id, 1, (&[0x40], -1), &create_opts).await;
    let mut complete_opts = create_opts;
    rustfs_utils::http::insert_str(&mut complete_opts.user_defined, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "2".to_string());
    assert!(complete_opts.set_quota_admission(0, u64::MAX));
    let completed = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
        .await
        .expect("quota must accept an all-unknown data movement upload with an authoritative total");
    assert_eq!(completed.parts[0].actual_size, -1);
    assert_eq!(completed.get_actual_size().expect("completed object actual size"), 2);

    let object = "legacy-zero-fallback";
    let create_opts = ObjectOptions {
        data_movement: true,
        user_defined: metadata.clone(),
        ..Default::default()
    };
    let upload = set_disks
        .new_multipart_upload(bucket, object, &create_opts)
        .await
        .expect("data movement upload should be created");
    let part = put_test_part_with_opts(&set_disks, bucket, object, &upload.upload_id, 1, (&[0x41; 128], 128), &create_opts).await;
    let mut complete_opts = create_opts;
    rustfs_utils::http::insert_str(&mut complete_opts.user_defined, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "100".to_string());
    assert!(complete_opts.set_quota_admission(0, u64::MAX));
    let completed = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
        .await
        .expect("legacy zero-to-physical part fallback must remain migratable");
    assert_eq!(completed.parts[0].actual_size, 128);
    assert_eq!(completed.get_actual_size().expect("completed object actual size"), 100);

    let object = "inconsistent-untransformed-total";
    let mut untransformed_metadata = metadata.clone();
    rustfs_utils::http::remove_str(&mut untransformed_metadata, rustfs_utils::http::SUFFIX_COMPRESSION);
    let create_opts = ObjectOptions {
        data_movement: true,
        user_defined: untransformed_metadata,
        ..Default::default()
    };
    let upload = set_disks
        .new_multipart_upload(bucket, object, &create_opts)
        .await
        .expect("data movement upload should be created");
    let part = put_test_part_with_opts(&set_disks, bucket, object, &upload.upload_id, 1, (&[0x42; 2], 2), &create_opts).await;
    let mut complete_opts = create_opts;
    rustfs_utils::http::insert_str(&mut complete_opts.user_defined, rustfs_utils::http::SUFFIX_ACTUAL_SIZE, "1".to_string());
    let err = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
        .await
        .expect_err("authoritative total below known logical part sizes must fail closed");
    assert!(matches!(err, StorageError::PartMissingOrCorrupt));

    for (object, declared_size) in [("invalid-total", "invalid"), ("negative-total", "-1")] {
        let create_opts = ObjectOptions {
            data_movement: true,
            user_defined: metadata.clone(),
            ..Default::default()
        };
        let upload = set_disks
            .new_multipart_upload(bucket, object, &create_opts)
            .await
            .expect("data movement upload should be created");
        let part = put_test_part_with_opts(&set_disks, bucket, object, &upload.upload_id, 1, (&[0x41], 1), &create_opts).await;
        let mut complete_opts = create_opts.clone();
        rustfs_utils::http::insert_str(
            &mut complete_opts.user_defined,
            rustfs_utils::http::SUFFIX_ACTUAL_SIZE,
            declared_size.to_string(),
        );

        let err = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload.upload_id, vec![part], &complete_opts)
            .await
            .expect_err("invalid authoritative total size must fail closed");
        assert!(matches!(err, StorageError::PartMissingOrCorrupt));
    }
}

async fn assert_complete_first_linearizes(bucket: &'static str, object: &'static str, create_opts: ObjectOptions) {
    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
    let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
    let instance_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
    instance_ctx.update_erasure_type(SetupType::DistErasure).await;
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers_and_ctx(4, 0, 2, lockers, instance_ctx).await;
    make_bucket_on_all(&disk_stores, bucket).await;
    let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &[0x47; 4096], &create_opts).await;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path));
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterRename);

    let complete_store = set_disks.clone();
    let complete_upload_id = upload_id.clone();
    let complete = tokio::spawn(async move {
        complete_store
            .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;

    let abort_store = set_disks.clone();
    let abort_upload_id = upload_id.clone();
    let abort = tokio::spawn(async move {
        abort_store
            .abort_multipart_upload(bucket, object, &abort_upload_id, &ObjectOptions::default())
            .await
    });
    signaling.wait_for_attempts(2).await;
    assert!(!abort.is_finished(), "abort must wait for the completion upload lock");

    barrier.release();
    complete
        .await
        .expect("completion task should not panic")
        .expect("completion should win the upload finalization");
    let abort_err = abort
        .await
        .expect("abort task should not panic")
        .expect_err("abort must observe the upload as finalized");
    assert!(matches!(abort_err, StorageError::InvalidUploadID(..)));
    set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("complete-first must leave the committed object readable");
    assert!(matches!(
        set_disks.check_upload_id_exists(bucket, object, &upload_id, false).await,
        Err(StorageError::InvalidUploadID(..))
    ));
}

async fn assert_abort_first_linearizes(bucket: &'static str, object: &'static str, create_opts: ObjectOptions) {
    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
    let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
    let instance_ctx = Arc::new(crate::runtime::instance::InstanceContext::new());
    instance_ctx.update_erasure_type(SetupType::DistErasure).await;
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers_and_ctx(4, 0, 2, lockers, instance_ctx).await;
    make_bucket_on_all(&disk_stores, bucket).await;
    let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &[0x48; 4096], &create_opts).await;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path.clone()));
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AbortAfterDelete);

    let abort_store = set_disks.clone();
    let abort_upload_id = upload_id.clone();
    let abort = tokio::spawn(async move {
        abort_store
            .abort_multipart_upload(bucket, object, &abort_upload_id, &ObjectOptions::default())
            .await
    });
    // Abort finishes disk cleanup before completion starts its lock deadline,
    // and retains upload ownership until the competing request is waiting.
    barrier.wait_until_paused().await;

    let complete_store = set_disks.clone();
    let complete_upload_id = upload_id.clone();
    let complete = tokio::spawn(async move {
        complete_store
            .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
            .await
    });
    signaling.wait_for_attempts(2).await;
    assert!(!complete.is_finished(), "completion must wait for the abort upload lock");
    barrier.release();

    abort
        .await
        .expect("abort task should not panic")
        .expect("abort should win the upload finalization");
    let complete_err = complete
        .await
        .expect("completion task should not panic")
        .expect_err("completion must observe the aborted upload");
    assert!(
        matches!(complete_err, StorageError::InvalidUploadID(..)),
        "abort-first refusal case={bucket}: {complete_err:?}"
    );
    let object_err = set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect_err("abort-first must not publish an object");
    assert!(matches!(object_err, StorageError::ObjectNotFound(..)));
    assert!(matches!(
        set_disks.check_upload_id_exists(bucket, object, &upload_id, false).await,
        Err(StorageError::InvalidUploadID(..))
    ));
}

async fn assert_quorum_minus_one_retry_preserves_completable_part(disk_count: usize, parity: usize, success_indices: &[usize]) {
    use tokio::io::AsyncReadExt as _;

    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_for_pool_with_default_parity(disk_count, 0, parity).await;
    let bucket = format!("multipart-retry-{disk_count}-{}", success_indices[0]);
    let object = "object";
    make_bucket_on_all(&disk_stores, &bucket).await;

    let payload = vec![0x41; 1 << 20];
    let (upload_id, parts) =
        stage_upload_with_create_opts(&set_disks, &bucket, object, &payload, &ObjectOptions::default()).await;
    let (upload_meta, _) = set_disks
        .check_upload_id_exists(&bucket, object, &upload_id, false)
        .await
        .expect("staged upload metadata should be readable");
    let upload_path = SetDisks::get_upload_id_dir(&bucket, object, &upload_id);
    let write_quorum = upload_meta.write_quorum(set_disks.default_write_quorum());
    assert_eq!(success_indices.len() + 1, write_quorum);
    let part_path = format!(
        "{}/{}/part.1",
        upload_path,
        upload_meta.data_dir.expect("multipart upload should have a data directory")
    );
    let acknowledged_meta = disk_stores[0]
        .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{part_path}.meta"))
        .await
        .expect("acknowledged part metadata should be readable");
    let retry_path = format!("{}/part.1", Uuid::new_v4());

    let mut retry_disks = vec![None; disk_stores.len()];
    for &index in success_indices {
        disk_stores[index]
            .write_all(RUSTFS_META_TMP_BUCKET, &retry_path, Bytes::from_static(b"retry shard"))
            .await
            .expect("retry shard should be staged");
        retry_disks[index] = Some(disk_stores[index].clone());
    }

    let err = set_disks
        .rename_part(
            &retry_disks,
            RUSTFS_META_TMP_BUCKET,
            &retry_path,
            RUSTFS_META_MULTIPART_BUCKET,
            &part_path,
            acknowledged_meta,
            write_quorum,
            None,
        )
        .await
        .expect_err("quorum-minus-one renamed shards must remain below write quorum");
    assert_eq!(err, DiskError::ErasureWriteQuorum);

    for (index, disk) in disk_stores.iter().enumerate() {
        assert!(
            disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &part_path).await.is_ok(),
            "old acknowledged shard on disk {index} must survive"
        );
    }

    set_disks
        .clone()
        .complete_multipart_upload(&bucket, object, &upload_id, parts, &ObjectOptions::default())
        .await
        .expect("the old acknowledged part should remain completable");
    let mut reader = set_disks
        .get_object_reader(&bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("completed object should be readable");
    let mut restored = Vec::new();
    reader
        .stream
        .read_to_end(&mut restored)
        .await
        .expect("completed object should stream fully");
    assert_eq!(restored, payload);
}

#[tokio::test]
async fn upload_part_retry_quorum_failure_preserves_old_part_across_ec_geometries() {
    assert_quorum_minus_one_retry_preserves_completable_part(4, 2, &[0, 1]).await;
    assert_quorum_minus_one_retry_preserves_completable_part(4, 2, &[2, 3]).await;
    assert_quorum_minus_one_retry_preserves_completable_part(6, 2, &[0, 1, 2]).await;
    assert_quorum_minus_one_retry_preserves_completable_part(6, 2, &[3, 4, 5]).await;
}

#[tokio::test]
async fn multipart_transaction_recovery_accepts_missing_directories_but_requires_read_quorum() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "empty-upload-transactions";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("initialize the upload before testing its empty part directory");
    let (source, _) = set_disks
        .check_upload_id_exists(bucket, object, &upload.upload_id, true)
        .await
        .expect("active upload metadata");
    let data_path = format!(
        "{}/{}",
        SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id),
        source.data_dir.expect("source data directory")
    );
    let part_path = format!("{data_path}/");
    set_disks
        .recover_part_transactions(&part_path, 2, 3)
        .await
        .expect("an upload without parts has no transactions to recover");

    {
        let mut disks = set_disks.disks.write().await;
        disks[2] = None;
        disks[3] = None;
    }
    set_disks
        .recover_part_transactions(&part_path, 2, 3)
        .await
        .expect("missing directories at the exact read quorum prove there are no transactions");

    set_disks.disks.write().await[1] = None;
    assert_eq!(
        set_disks.recover_part_transactions(&part_path, 2, 3).await,
        Err(DiskError::ErasureReadQuorum),
        "one missing directory must not hide three offline disks"
    );

    disk_stores[1]
        .write_all(RUSTFS_META_MULTIPART_BUCKET, &data_path, Bytes::from_static(b"not a directory"))
        .await
        .expect("place a file where the part directory should be");
    set_disks.disks.write().await[1] = Some(disk_stores[1].clone());
    assert_eq!(
        set_disks.recover_part_transactions(&part_path, 2, 3).await,
        Err(DiskError::ErasureReadQuorum),
        "a corrupt directory path must not count as an empty-directory observation"
    );
}

#[tokio::test]
async fn complete_multipart_owned_parts_preserve_legacy_cleanup_and_normalize_size() {
    use tokio::io::AsyncReadExt as _;

    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-owned-parts";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("create upload");
    let payload = b"current sparse part";
    let selected = put_test_part(&set_disks, bucket, object, &upload.upload_id, 7, payload, 0).await;
    put_test_part(&set_disks, bucket, object, &upload.upload_id, 2, b"unselected", 10).await;
    let (fi, mut metadata) = set_disks
        .check_upload_id_exists(bucket, object, &upload.upload_id, true)
        .await
        .expect("read upload metadata");
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
    let part_path = format!("{upload_path}/{}/part.7.meta", fi.data_dir.expect("upload data directory"));
    let mut expected = disk_stores[0]
        .read_parts(RUSTFS_META_MULTIPART_BUCKET, &[part_path])
        .await
        .expect("read selected part metadata")
        .remove(0);
    expected.actual_size = i64::try_from(payload.len()).expect("payload size");
    for meta in &mut metadata {
        meta.parts = vec![
            ObjectPartInfo {
                number: 2,
                ..Default::default()
            },
            ObjectPartInfo {
                number: 7,
                etag: "stale".to_owned(),
                ..Default::default()
            },
        ];
    }
    let disks = set_disks.get_disks_internal().await;
    let (disks, metadata) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&disks, &metadata, &fi);
    SetDisks::write_unique_file_info(&disks, "", RUSTFS_META_MULTIPART_BUCKET, &upload_path, &metadata, 3)
        .await
        .expect("persist legacy manifest");
    let completed = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload.upload_id, vec![selected], &ObjectOptions::default())
        .await
        .expect("complete with current part metadata instead of stale manifest entries");
    assert_eq!(completed.parts.as_slice(), &[expected]);
    let mut reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("read completed object");
    let mut body = Vec::new();
    reader.stream.read_to_end(&mut body).await.expect("read all bytes");
    assert_eq!(body, payload);
}

#[tokio::test]
async fn complete_multipart_upload_recovers_interrupted_part_retry() {
    use tokio::io::AsyncReadExt as _;

    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_for_pool_with_default_parity(6, 0, 2).await;
    let bucket = "multipart-retry-recovery";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let payload = vec![0x42; 1 << 20];
    let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &payload, &ObjectOptions::default()).await;
    let (upload_meta, _) = set_disks
        .check_upload_id_exists(bucket, object, &upload_id, false)
        .await
        .expect("staged upload metadata should be readable");
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    let part_path = format!(
        "{}/{}/part.1",
        upload_path,
        upload_meta.data_dir.expect("multipart upload should have a data directory")
    );
    let retry_meta = Bytes::from(
        ObjectPartInfo {
            number: 1,
            size: 23,
            etag: "interrupted-retry".to_owned(),
            ..Default::default()
        }
        .marshal_msg()
        .expect("valid legacy retry metadata"),
    );

    for (index, disk) in disk_stores.iter().enumerate().take(3) {
        let retry_path = format!("{}/part.1", Uuid::new_v4());
        disk.write_all(RUSTFS_META_TMP_BUCKET, &retry_path, Bytes::from_static(b"interrupted retry shard"))
            .await
            .expect("retry shard should be staged");
        disk.prepare_part_transaction(
            RUSTFS_META_TMP_BUCKET,
            &retry_path,
            RUSTFS_META_MULTIPART_BUCKET,
            &part_path,
            retry_meta.clone(),
        )
        .await
        .expect("part transaction should be prepared");
        disk.rename_part(
            RUSTFS_META_TMP_BUCKET,
            &retry_path,
            RUSTFS_META_MULTIPART_BUCKET,
            &part_path,
            retry_meta.clone(),
        )
        .await
        .unwrap_or_else(|err| panic!("retry shard {index} should be published: {err}"));
    }

    set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts, &ObjectOptions::default())
        .await
        .expect("completion should roll back the interrupted quorum-minus-one retry");

    let mut reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("completed object should be readable");
    let mut restored = Vec::new();
    reader
        .stream
        .read_to_end(&mut restored)
        .await
        .expect("completed object should stream fully");
    assert_eq!(restored, payload);
}

#[tokio::test]
async fn rename_part_quorum_failure_without_old_part_removes_new_shards() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_for_pool_with_default_parity(4, 0, 2).await;
    let src_path = format!("{}/part.1", Uuid::new_v4());
    let dst_path = format!("{}/part.1", Uuid::new_v4());

    let mut retry_disks = vec![None; disk_stores.len()];
    for index in [0, 1] {
        disk_stores[index]
            .write_all(RUSTFS_META_TMP_BUCKET, &src_path, Bytes::from_static(b"new shard"))
            .await
            .expect("new shard should be staged");
        retry_disks[index] = Some(disk_stores[index].clone());
    }

    let err = set_disks
        .rename_part(
            &retry_disks,
            RUSTFS_META_TMP_BUCKET,
            &src_path,
            RUSTFS_META_MULTIPART_BUCKET,
            &dst_path,
            Bytes::from(
                ObjectPartInfo {
                    number: 1,
                    size: 9,
                    etag: "retry".to_owned(),
                    ..Default::default()
                }
                .marshal_msg()
                .expect("valid legacy part metadata"),
            ),
            3,
            None,
        )
        .await
        .expect_err("two renamed shards must remain below write quorum");
    assert_eq!(err, DiskError::ErasureWriteQuorum);
    for (index, disk) in disk_stores.iter().enumerate() {
        assert!(
            matches!(disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &dst_path).await, Err(DiskError::FileNotFound)),
            "failed first upload must not leave a destination on disk {index}"
        );
    }
}

async fn make_multipart_lock_test_set_disks() -> Arc<SetDisks> {
    let endpoints = vec![
        Endpoint::try_from("http://127.0.0.1:9000/data").expect("first endpoint should parse"),
        Endpoint::try_from("http://127.0.0.1:9001/data").expect("second endpoint should parse"),
    ];
    let lockers: Vec<Arc<dyn LockClient>> = vec![Arc::new(LocalClient::with_manager(Arc::new(
        rustfs_lock::GlobalLockManager::new(),
    )))];

    SetDisks::new(
        "test-owner".to_string(),
        Arc::new(RwLock::new(vec![None, None])),
        2,
        1,
        0,
        0,
        endpoints,
        FormatV3::new(1, 2),
        lockers,
    )
    .await
}

#[tokio::test]
#[serial(metadata_cache_invalidation_probe)]
async fn complete_multipart_generation_retires_cached_snapshot() {
    use crate::storage_api_contracts::multipart::MultipartOperations as _;
    use crate::storage_api_contracts::object::ObjectIO as _;

    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-metadata-generation-bucket";
    let object = "object";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }
    let mut initial_reader = PutObjReader::from_vec(b"old multipart body".to_vec());
    // A lock-owning PUT may quorum-ack before its rename tail drains, and
    // cache priming refuses to publish while a straggler disk still reads
    // as an error; keep the setup on the full-fanout commit path.
    set_disks
        .put_object(
            bucket,
            object,
            &mut initial_reader,
            &ObjectOptions {
                no_lock: true,
                ..Default::default()
            },
        )
        .await
        .expect("initial object should be written");
    // The publish is also bounded by the cache TTL, so re-prime until the
    // current generation is observably cached instead of asserting on a
    // single read that a loaded host can stall past expiry.
    let retired_key = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        loop {
            set_disks
                .get_object_fileinfo(bucket, object, &ObjectOptions::default(), true, false)
                .await
                .expect("initial metadata should resolve");
            let generation = set_disks
                .get_object_metadata_cache_generation(bucket, object)
                .expect("metadata cache generation should be active");
            let key = GetObjectMetadataCacheKey::new(bucket, object, generation);
            if set_disks.get_object_metadata_cache.get(&key).await.is_some() {
                return key;
            }
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("metadata priming should publish the current generation");

    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let payload = vec![9u8; 4096];
    let payload_len = i64::try_from(payload.len()).expect("test payload length should fit i64");
    let mut part_reader = PutObjReader::new(
        HashReader::from_stream(Cursor::new(payload), payload_len, payload_len, None, None, false)
            .expect("part hash reader should be created"),
    );
    let part = set_disks
        .put_object_part(bucket, object, &upload.upload_id, 1, &mut part_reader, &ObjectOptions::default())
        .await
        .expect("multipart part should be written");

    let invalidations = MetadataCacheInvalidationProbe::install(bucket, object);
    set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload.upload_id,
            vec![CompletePart {
                part_num: part.part_num,
                etag: part.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("multipart completion should succeed");

    assert_eq!(
        invalidations.count(),
        2,
        "multipart completion must invalidate before mutation and after commit"
    );
    set_disks.get_object_metadata_cache.run_pending_tasks().await;
    assert!(set_disks.get_object_metadata_cache.get(&retired_key).await.is_none());
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn multipart_upload_read_lock_waits_for_upload_writer() {
    let set_disks = make_multipart_lock_test_set_disks().await;
    let upload_id_path = SetDisks::get_upload_id_dir("bucket", "object", "dXBsb2FkLWlk");
    let _writer = set_disks
        .new_ns_lock(RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
        .await
        .expect("namespace lock should be created")
        .get_write_lock(Duration::from_secs(1))
        .await
        .expect("outer upload write lock should be acquired");

    let result = temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))], async {
        set_disks
            .acquire_multipart_upload_read_lock(
                "test_multipart_upload_read_lock",
                "bucket",
                "object",
                "dXBsb2FkLWlk",
                &ObjectOptions::default(),
            )
            .await
    })
    .await;
    let err = match result {
        Ok(_) => panic!("read lock must wait behind an upload write lock"),
        Err(err) => err,
    };

    assert!(matches!(err, StorageError::Lock(rustfs_lock::LockError::Timeout { .. })));

    let no_lock_guard = set_disks
        .acquire_multipart_upload_read_lock(
            "test_multipart_upload_read_lock_no_lock",
            "bucket",
            "object",
            "dXBsb2FkLWlk",
            &ObjectOptions {
                no_lock: true,
                ..Default::default()
            },
        )
        .await
        .expect("no_lock read path should not acquire an upload lock");
    assert!(no_lock_guard.is_none());
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn multipart_upload_write_lock_waits_for_upload_reader() {
    let set_disks = make_multipart_lock_test_set_disks().await;
    let upload_id_path = SetDisks::get_upload_id_dir("bucket", "object", "dXBsb2FkLWlk");
    let _reader = set_disks
        .new_ns_lock(RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
        .await
        .expect("namespace lock should be created")
        .get_read_lock(Duration::from_secs(1))
        .await
        .expect("outer upload read lock should be acquired");

    let result = temp_env::async_with_vars([(rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1"))], async {
        set_disks
            .acquire_multipart_upload_write_lock(
                "test_multipart_upload_write_lock",
                "bucket",
                "object",
                "dXBsb2FkLWlk",
                &ObjectOptions::default(),
            )
            .await
    })
    .await;
    let err = match result {
        Ok(_) => panic!("write lock must wait behind an upload read lock"),
        Err(err) => err,
    };

    assert!(matches!(err, StorageError::Lock(rustfs_lock::LockError::Timeout { .. })));

    let no_lock_guard = set_disks
        .acquire_multipart_upload_write_lock(
            "test_multipart_upload_write_lock_no_lock",
            "bucket",
            "object",
            "dXBsb2FkLWlk",
            &ObjectOptions {
                no_lock: true,
                ..Default::default()
            },
        )
        .await
        .expect("no_lock write path should not acquire an upload lock");
    assert!(no_lock_guard.is_none());
}

#[tokio::test]
async fn collect_list_parts_results_fails_early_when_quorum_is_impossible() {
    let started = Instant::now();
    let tasks: Vec<_> = vec![
        (10_u64, Err(DiskError::DiskNotFound)),
        (15, Err(DiskError::DiskNotFound)),
        (250, Ok::<Vec<String>, DiskError>(vec!["part.1".to_string(), "part.1.meta".to_string()])),
    ]
    .into_iter()
    .map(|(delay_ms, outcome)| async move {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        outcome
    })
    .collect();

    let err = collect_list_parts_results(tasks, 2, MissingPartDirectoryPolicy::RequireAllDisks)
        .await
        .expect_err("quorum should become impossible before slow tail completes");

    assert_eq!(err, DiskError::ErasureReadQuorum);
    assert!(started.elapsed() < Duration::from_millis(120));
}

#[tokio::test]
async fn collect_list_parts_results_tolerates_single_panicked_task_when_quorum_is_met() {
    let tasks: Vec<_> = vec![(5_u64, true), (10, false), (12, false)]
        .into_iter()
        .map(|(delay_ms, should_panic)| async move {
            tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            if should_panic {
                panic!("simulated task panic");
            }
            Ok::<Vec<String>, DiskError>(vec!["part.1".to_string(), "part.1.meta".to_string()])
        })
        .collect();

    let (errs, object_parts) = collect_list_parts_results(tasks, 2, MissingPartDirectoryPolicy::RequireAllDisks)
        .await
        .expect("quorum should still succeed");
    assert_eq!(errs.iter().filter(|err| err.is_none()).count(), 2);
    assert_eq!(object_parts.iter().filter(|parts| !parts.is_empty()).count(), 2);
}

#[tokio::test]
async fn collect_list_parts_results_rejects_unavailable_empty_upload_dirs() {
    let tasks: Vec<_> = vec![
        (5_u64, Err(DiskError::FileNotFound)),
        (10, Err(DiskError::DiskNotFound)),
        (12, Err(DiskError::DiskNotFound)),
    ]
    .into_iter()
    .map(|(delay_ms, outcome)| async move {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        outcome
    })
    .collect();

    let err = collect_list_parts_results(tasks, 2, MissingPartDirectoryPolicy::RequireAllDisks)
        .await
        .expect_err("an unavailable disk cannot prove an empty upload");

    assert_eq!(err, DiskError::ErasureReadQuorum);
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn list_parts_rejects_disk_loss_after_upload_metadata_was_read() {
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-list-loss-after-metadata";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let opts = ObjectOptions {
        max_parity: true,
        ..Default::default()
    };
    let (upload_id, _) = stage_upload_with_create_opts(&set, bucket, object, &[1; 32], &opts).await;
    let (fi, _) = set
        .check_upload_id_exists(bucket, object, &upload_id, false)
        .await
        .expect("read initial metadata");
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    let data_dir = fi.data_dir.expect("upload data directory").to_string();

    for (live_disks, empty_directories) in [(1, false), (2, false), (2, true), (3, false), (3, true)] {
        let part_dirs: Vec<_> = dirs
            .iter()
            .take(live_disks)
            .map(|dir| {
                dir.path()
                    .join(RUSTFS_META_MULTIPART_BUCKET)
                    .join(&upload_path)
                    .join(&data_dir)
            })
            .collect();
        for strict_sizes in [false, true] {
            let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::ListPartsAfterMetadata);
            let query_set = Arc::clone(&set);
            let query_id = upload_id.clone();
            let query = tokio::spawn(async move {
                query_set
                    .list_object_parts(
                        bucket,
                        object,
                        &query_id,
                        None,
                        100,
                        &ObjectOptions {
                            strict_multipart_part_sizes: strict_sizes,
                            ..Default::default()
                        },
                    )
                    .await
            });
            barrier.wait_until_paused().await;
            for part_dir in &part_dirs {
                tokio::fs::rename(part_dir, part_dir.with_extension("held-for-test"))
                    .await
                    .expect("hide the part directory on each surviving disk");
                if empty_directories {
                    tokio::fs::create_dir(part_dir)
                        .await
                        .expect("replace the hidden directory with an empty one");
                }
            }
            {
                let mut live = set.disks.write().await;
                for disk in &mut live[live_disks..] {
                    *disk = None;
                }
            }
            barrier.release();
            let result = query.await.expect("list task must finish");
            drop(barrier);
            for part_dir in &part_dirs {
                if empty_directories {
                    tokio::fs::remove_dir(part_dir)
                        .await
                        .expect("remove the empty replacement directory");
                }
                tokio::fs::rename(part_dir.with_extension("held-for-test"), part_dir)
                    .await
                    .expect("restore the original directory");
            }
            {
                let mut live = set.disks.write().await;
                for (slot, disk) in live.iter_mut().zip(&disks).skip(live_disks) {
                    *slot = Some(disk.clone());
                }
            }
            if strict_sizes || live_disks <= 2 {
                assert!(
                    matches!(result, Err(StorageError::InsufficientReadQuorum(..))),
                    "with {live_disks} live disks, empty_directories={empty_directories}, strict_sizes={strict_sizes}, listing must report quorum loss: {result:?}"
                );
            } else {
                let listed = result.unwrap_or_else(|err| {
                    panic!(
                        "with {live_disks} live empty/missing disks and 1 offline disk, client ListParts must prove empty (#10678): {err:?}"
                    )
                });
                assert!(listed.parts.is_empty());
            }
        }
    }
    let recovered = set
        .list_object_parts(bucket, object, &upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect("listing resumes after the original disks return");
    assert_eq!(recovered.parts.len(), 1);
}

#[tokio::test]
async fn collect_list_parts_results_proves_all_directories_missing() {
    let tasks = (0..4)
        .map(|_| async { Err::<Vec<String>, _>(DiskError::FileNotFound) })
        .collect();
    let err = collect_list_parts_results(tasks, 2, MissingPartDirectoryPolicy::RequireAllDisks)
        .await
        .expect_err("all missing directories are empty");
    assert_eq!(err, DiskError::FileNotFound);
}

#[tokio::test]
async fn collect_list_parts_results_proves_empty_upload_with_sub_quorum_offline_disks() {
    let degraded = vec![
        Err::<Vec<String>, _>(DiskError::DiskNotFound),
        Err(DiskError::FileNotFound),
        Err(DiskError::FileNotFound),
        Err(DiskError::FileNotFound),
    ]
    .into_iter()
    .map(|outcome| async move { outcome })
    .collect();
    assert_eq!(
        collect_list_parts_results(degraded, 2, MissingPartDirectoryPolicy::QuorumAbsence)
            .await
            .expect_err("one offline disk cannot hold a read quorum of parts"),
        DiskError::FileNotFound
    );

    let mixed_empty_and_missing = vec![
        Err::<Vec<String>, _>(DiskError::DiskNotFound),
        Ok(Vec::new()),
        Err(DiskError::FileNotFound),
        Err(DiskError::FileNotFound),
    ]
    .into_iter()
    .map(|outcome| async move { outcome })
    .collect();
    assert_eq!(
        collect_list_parts_results(mixed_empty_and_missing, 2, MissingPartDirectoryPolicy::QuorumAbsence)
            .await
            .expect_err("one empty directory plus two missing directories still rule out a read quorum on one offline disk"),
        DiskError::FileNotFound
    );

    let ambiguous = vec![
        Err::<Vec<String>, _>(DiskError::DiskNotFound),
        Err(DiskError::DiskNotFound),
        Err(DiskError::FileNotFound),
        Err(DiskError::FileNotFound),
    ]
    .into_iter()
    .map(|outcome| async move { outcome })
    .collect();
    assert_eq!(
        collect_list_parts_results(ambiguous, 2, MissingPartDirectoryPolicy::QuorumAbsence)
            .await
            .expect_err("two offline disks could still hold a read quorum of parts"),
        DiskError::ErasureReadQuorum
    );
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn list_parts_allows_empty_upload_under_tolerated_node_loss_issue_10678() {
    // 1. 4-disk EC:2 (D=2, P=2, read_quorum=2, write_quorum=3): Harbor / Docker Distribution flow.
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-empty-degraded-10678";
    make_bucket_on_all(&disks, bucket).await;

    // 1a. Upload created while all 4 disks are online (0 parts), then 1 disk goes offline.
    let pre_fault = set
        .new_multipart_upload(bucket, "pre-fault-empty", &ObjectOptions::default())
        .await
        .expect("create upload on healthy 4x1 set");
    {
        let mut live = set.disks.write().await;
        live[3] = None;
    }
    let pre_listed = set
        .list_object_parts(bucket, "pre-fault-empty", &pre_fault.upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect("0-part ListParts must succeed with 1 of 4 EC:2 disks offline");
    assert!(pre_listed.parts.is_empty());

    // 1b. Upload created while 1 disk is already offline (0 parts) -> ListParts -> UploadPart -> ListParts -> Abort.
    let post_fault = set
        .new_multipart_upload(bucket, "post-fault-empty", &ObjectOptions::default())
        .await
        .expect("create upload with 3 of 4 EC:2 disks online");
    let post_listed = set
        .list_object_parts(bucket, "post-fault-empty", &post_fault.upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect("0-part ListParts must succeed immediately after degraded CreateMultipartUpload");
    assert!(post_listed.parts.is_empty());

    // Size-strict internal callers must still fail closed when any participant disk is offline.
    let strict_err = set
        .list_object_parts(
            bucket,
            "post-fault-empty",
            &post_fault.upload_id,
            None,
            100,
            &ObjectOptions {
                strict_multipart_part_sizes: true,
                ..Default::default()
            },
        )
        .await
        .expect_err("strict size listing must still require all disks");
    assert!(matches!(strict_err, StorageError::InsufficientReadQuorum(..)));

    let mut reader = PutObjReader::from_vec(vec![0x5a; 64]);
    set.put_object_part(
        bucket,
        "post-fault-empty",
        &post_fault.upload_id,
        1,
        &mut reader,
        &ObjectOptions::default(),
    )
    .await
    .expect("upload part 1 on degraded 3-of-4 set");
    let after_part = set
        .list_object_parts(bucket, "post-fault-empty", &post_fault.upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect("1-part ListParts succeeds on degraded set");
    assert_eq!(after_part.parts.len(), 1);
    assert_eq!(after_part.parts[0].part_num, 1);

    // 1c. If only 1 online disk retains part.1 while 2 online disks have empty part directories and 1 disk is offline,
    // ListParts must fail closed rather than hide a degraded part whose second shard may live on the offline disk.
    let (fi, _) = set
        .check_upload_id_exists(bucket, "post-fault-empty", &post_fault.upload_id, false)
        .await
        .expect("read upload metadata");
    let upload_path = SetDisks::get_upload_id_dir(bucket, "post-fault-empty", &post_fault.upload_id);
    let data_dir = fi.data_dir.expect("upload data directory").to_string();
    let mut held_dirs = Vec::new();
    for dir in dirs.iter().take(3).skip(1) {
        let part_dir = dir
            .path()
            .join(RUSTFS_META_MULTIPART_BUCKET)
            .join(&upload_path)
            .join(&data_dir);
        let held = part_dir.with_extension("held-10678");
        tokio::fs::rename(&part_dir, &held).await.expect("hide part dir");
        tokio::fs::create_dir(&part_dir).await.expect("create empty replacement dir");
        held_dirs.push((part_dir, held));
    }
    let single_live_shard_err = set
        .list_object_parts(bucket, "post-fault-empty", &post_fault.upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect_err("1 live shard + 1 offline disk can hold a read quorum and must fail closed");
    assert!(matches!(single_live_shard_err, StorageError::InsufficientReadQuorum(..)));
    for (part_dir, held) in held_dirs {
        tokio::fs::remove_dir(&part_dir).await.expect("remove empty dir");
        tokio::fs::rename(&held, &part_dir).await.expect("restore part dir");
    }

    set.abort_multipart_upload(bucket, "post-fault-empty", &post_fault.upload_id, &ObjectOptions::default())
        .await
        .expect("abort multipart upload on degraded 3-of-4 set");

    // 1d. With 2 of 4 disks offline, 2 missing directories cannot rule out a 2-disk read quorum on the offline pair.
    {
        let mut live = set.disks.write().await;
        live[2] = None;
    }
    let sub_quorum_err = set
        .list_object_parts(bucket, "pre-fault-empty", &pre_fault.upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect_err("2 offline EC:2 disks must fail closed on 0-part upload");
    assert!(matches!(sub_quorum_err, StorageError::InsufficientReadQuorum(..)));

    // 2. 16-disk 4x4 EC:4 (D=12, P=4, read_quorum=12, write_quorum=12): 1 node (4 disks) offline vs 2 nodes (8 disks) offline.
    let (_dirs16, disks16, set16) = hermetic_set_disks_for_pool_with_default_parity(16, 0, 4).await;
    make_bucket_on_all(&disks16, bucket).await;
    {
        let mut live16 = set16.disks.write().await;
        for slot in &mut live16[12..16] {
            *slot = None;
        }
    }
    let up16 = set16
        .new_multipart_upload(bucket, "4x4-one-node-down", &ObjectOptions::default())
        .await
        .expect("create upload on 4x4 with 1 node (4 disks) offline");
    let listed16 = set16
        .list_object_parts(bucket, "4x4-one-node-down", &up16.upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect("0-part ListParts must succeed on 4x4 with 1 node (4 disks) offline");
    assert!(listed16.parts.is_empty());
    {
        let mut live16 = set16.disks.write().await;
        for slot in &mut live16[8..12] {
            *slot = None;
        }
    }
    let sub16_err = set16
        .list_object_parts(bucket, "4x4-one-node-down", &up16.upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect_err("2 offline nodes (8 disks) on 4x4 EC:4 must fail closed");
    assert!(matches!(sub16_err, StorageError::InsufficientReadQuorum(..)));
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn list_parts_rejects_prepared_part_txn_directories_under_offline_disk_issue_10678() {
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-txn-dir-slash-10678";
    make_bucket_on_all(&disks, bucket).await;

    let upload = set
        .new_multipart_upload(bucket, "txn-probe", &ObjectOptions::default())
        .await
        .expect("create 0-part multipart upload");
    let (fi, _) = set
        .check_upload_id_exists(bucket, "txn-probe", &upload.upload_id, false)
        .await
        .expect("read upload metadata");
    let upload_path = SetDisks::get_upload_id_dir(bucket, "txn-probe", &upload.upload_id);
    let data_dir = fi.data_dir.expect("upload data directory").to_string();
    let disk0_part_dir = dirs[0]
        .path()
        .join(RUSTFS_META_MULTIPART_BUCKET)
        .join(&upload_path)
        .join(&data_dir);
    tokio::fs::create_dir_all(&disk0_part_dir)
        .await
        .expect("create data_dir on disk 0");

    // LocalDisk::list_dir appends a trailing '/' to directory names. When disk 0 holds any
    // prepared/staged transaction directory and disk 3 is offline (leaving only 2 confirmed-absent
    // disks on 4-disk EC:2, read_quorum=2), ListParts cannot rule out a committed/completing part
    // across disk 0 + offline disk 3 and must fail closed.
    for txn_dir_name in [
        ".part.1.rustfs-txn",
        ".part-txn-00000000-0000-0000-0000-000000000001",
        ".part-txn-settled-00000000-0000-0000-0000-000000000001",
    ] {
        let txn_dir = disk0_part_dir.join(txn_dir_name);
        tokio::fs::create_dir(&txn_dir)
            .await
            .expect("create prepared transaction directory");

        // Confirm LocalDisk::list_dir actually emits the trailing '/' entry shape.
        let raw_entries = disks[0]
            .list_dir("", RUSTFS_META_MULTIPART_BUCKET, &format!("{upload_path}/{data_dir}"), -1)
            .await
            .expect("list data_dir via LocalDisk");
        assert_eq!(raw_entries, vec![format!("{txn_dir_name}/")]);

        {
            let mut live = set.disks.write().await;
            live[3] = None;
        }
        let degraded_err = set
            .list_object_parts(bucket, "txn-probe", &upload.upload_id, None, 100, &ObjectOptions::default())
            .await
            .expect_err("1 prepared txn dir + 1 offline disk on EC:2 must fail closed");
        assert!(
            matches!(degraded_err, StorageError::InsufficientReadQuorum(..)),
            "unexpected error for {txn_dir_name}: {degraded_err:?}"
        );

        // When all 4 disks are online, 1 orphan staging directory with 0 committed shards still lists empty.
        {
            let mut live = set.disks.write().await;
            live[3] = Some(disks[3].clone());
        }
        let healthy_listed = set
            .list_object_parts(bucket, "txn-probe", &upload.upload_id, None, 100, &ObjectOptions::default())
            .await
            .expect("100% online cluster with 1 uncommitted txn dir and 0 committed shards lists empty");
        assert!(healthy_listed.parts.is_empty());

        tokio::fs::remove_dir(&txn_dir)
            .await
            .expect("remove prepared transaction directory");
    }
}

#[test]
fn strict_multipart_part_sizes_reject_incomplete_observations() {
    let pair = || vec!["part.1".to_string(), "part.1.meta".to_string()];
    let all_online = vec![None; 4];
    assert!(validate_part_size_observations(&all_online, &[vec![], vec![], vec![], vec![]], 2).is_ok());
    assert_eq!(
        validate_part_size_observations(&all_online, &[pair(), pair(), vec![], vec![]], 2),
        Ok(vec![1])
    );
    let unordered = vec!["part.9.meta", "part.1", "part.9", "part.1.meta", "part.1"]
        .into_iter()
        .map(str::to_owned)
        .collect::<Vec<_>>();
    assert_eq!(
        validate_part_size_observations(&all_online, &[unordered.clone(), unordered, vec![], vec![]], 2),
        Ok(vec![1, 9])
    );
    assert_eq!(
        validate_part_size_observations(&all_online, &[pair(), vec![], vec![], vec![]], 2),
        Err(DiskError::ErasureReadQuorum)
    );
    assert_eq!(
        validate_part_size_observations(&all_online, &[vec!["part.1.meta".to_string()], pair(), pair(), vec![]], 2),
        Err(DiskError::FileCorrupt)
    );
    for invalid in ["part.0", "part.10001", "part.01", "part.+1", "part.1x"] {
        let entries = vec![invalid.to_string(), format!("{invalid}.meta")];
        assert_eq!(
            validate_part_size_observations(&all_online, &[entries.clone(), entries.clone(), entries.clone(), entries], 2),
            Err(DiskError::FileCorrupt),
            "noncanonical part names are not valid size evidence even on every disk"
        );
    }
    assert_eq!(
        validate_part_size_observations(&[None, None, None, Some(DiskError::DiskNotFound)], &[pair(), pair(), pair(), vec![]], 2),
        Err(DiskError::ErasureReadQuorum)
    );
}

#[tokio::test]
async fn strict_multipart_capped_upload_rejects_unavailable_participant_and_recovers() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "strict-multipart-size-bucket";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let mut metadata = HashMap::new();
    insert_str(&mut metadata, SUFFIX_MAX_TOTAL_OBJECT_SIZE, "10".to_string());
    let opts = ObjectOptions {
        max_parity: true,
        user_defined: metadata,
        ..Default::default()
    };
    let (upload_id, _) = stage_upload_with_create_opts(&set, bucket, object, &[1; 6], &opts).await;

    set.disks.write().await[3] = None;
    let mut part = PutObjReader::from_vec(vec![2; 4]);
    let err = set
        .put_object_part(bucket, object, &upload_id, 2, &mut part, &ObjectOptions::default())
        .await;
    assert!(err.is_err(), "an unavailable disk must not produce a size admission: {err:?}");
    set.disks.write().await[3] = Some(disks[3].clone());

    // Two distinct part identities at read quorum cannot prove which size
    // belongs to the acknowledged write; require the write quorum instead.
    let (other_id, _) = stage_upload_with_create_opts(&set, bucket, "other", &[9; 2], &ObjectOptions::default()).await;
    let (fi, _) = set
        .check_upload_id_exists(bucket, object, &upload_id, false)
        .await
        .expect("read capped upload metadata");
    let (other_fi, _) = set
        .check_upload_id_exists(bucket, "other", &other_id, false)
        .await
        .expect("read other upload metadata");
    let path = format!(
        "{}/{}/part.1.meta",
        SetDisks::get_upload_id_dir(bucket, object, &upload_id),
        fi.data_dir.expect("data dir")
    );
    let other_path = format!(
        "{}/{}/part.1.meta",
        SetDisks::get_upload_id_dir(bucket, "other", &other_id),
        other_fi.data_dir.expect("data dir")
    );
    let mut originals = Vec::new();
    for disk in disks.iter().take(2) {
        originals.push(
            disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &path)
                .await
                .expect("save original part metadata"),
        );
        let conflicting = disk
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &other_path)
            .await
            .expect("read conflicting part metadata");
        disk.write_all(RUSTFS_META_MULTIPART_BUCKET, &path, conflicting)
            .await
            .expect("install split part metadata");
    }
    let mut split = PutObjReader::from_vec(vec![5; 4]);
    let split_result = set
        .put_object_part(bucket, object, &upload_id, 2, &mut split, &ObjectOptions::default())
        .await;
    for (disk, original) in disks.iter().zip(originals) {
        disk.write_all(RUSTFS_META_MULTIPART_BUCKET, &path, original)
            .await
            .expect("restore original part metadata");
    }
    assert!(
        split_result.is_err(),
        "split part identities must not authorize a size decision: {split_result:?}"
    );

    let mut originals = Vec::new();
    for disk in disks.iter().take(3) {
        let original = disk
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &path)
            .await
            .expect("save original part metadata");
        let mut stale = ObjectPartInfo::unmarshal(&original).expect("decode original part metadata");
        stale.actual_size = 1;
        disk.write_all(
            RUSTFS_META_MULTIPART_BUCKET,
            &path,
            Bytes::from(stale.marshal_msg().expect("encode stale part")),
        )
        .await
        .expect("install stale size on write quorum");
        originals.push(original);
    }
    let mut undercounted = PutObjReader::from_vec(vec![6; 4]);
    let result = set
        .put_object_part(bucket, object, &upload_id, 2, &mut undercounted, &ObjectOptions::default())
        .await;
    for (disk, original) in disks.iter().zip(originals) {
        disk.write_all(RUSTFS_META_MULTIPART_BUCKET, &path, original)
            .await
            .expect("restore original part metadata");
    }
    assert!(
        matches!(result, Err(StorageError::PartMissingOrCorrupt)),
        "smaller logical size must fail closed: {result:?}"
    );

    let mut originals = Vec::new();
    for disk in disks.iter().take(3) {
        let original = disk
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &path)
            .await
            .expect("save original part metadata");
        let mut wrong_identity = ObjectPartInfo::unmarshal(&original).expect("decode original part metadata");
        wrong_identity.number = 2;
        disk.write_all(
            RUSTFS_META_MULTIPART_BUCKET,
            &path,
            Bytes::from(wrong_identity.marshal_msg().expect("encode wrong identity")),
        )
        .await
        .expect("install mismatched part identity on write quorum");
        originals.push(original);
    }
    let list_result = set
        .list_object_parts(
            bucket,
            object,
            &upload_id,
            None,
            100,
            &ObjectOptions {
                strict_multipart_part_sizes: true,
                ..Default::default()
            },
        )
        .await;
    let mut replacement = PutObjReader::from_vec(vec![7; 4]);
    let result = set
        .put_object_part(bucket, object, &upload_id, 2, &mut replacement, &ObjectOptions::default())
        .await;
    for (disk, original) in disks.iter().zip(originals) {
        disk.write_all(RUSTFS_META_MULTIPART_BUCKET, &path, original)
            .await
            .expect("restore original part metadata");
    }
    assert!(
        matches!(list_result, Err(StorageError::PartMissingOrCorrupt)),
        "strict listing must reject mismatched part identity: {list_result:?}"
    );
    assert!(
        matches!(result, Err(StorageError::PartMissingOrCorrupt)),
        "mismatched part identity must not bypass the cap: {result:?}"
    );

    let mut too_large = PutObjReader::from_vec(vec![3; 5]);
    let err = set
        .put_object_part(bucket, object, &upload_id, 2, &mut too_large, &ObjectOptions::default())
        .await;
    assert!(
        matches!(err, Err(StorageError::EntityTooLarge(11, 10))),
        "existing part must count: {err:?}"
    );
    let mut fits = PutObjReader::from_vec(vec![4; 4]);
    set.put_object_part(bucket, object, &upload_id, 2, &mut fits, &ObjectOptions::default())
        .await
        .expect("the upload should resume at the exact limit after all disks recover");
}

#[tokio::test(flavor = "multi_thread")]
async fn capped_multipart_concurrent_parts_cannot_exceed_logical_limit() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "concurrent-capped-multipart";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let mut metadata = HashMap::new();
    insert_str(&mut metadata, SUFFIX_MAX_TOTAL_OBJECT_SIZE, "10".to_owned());
    let opts = ObjectOptions {
        max_parity: true,
        user_defined: metadata,
        ..Default::default()
    };
    let upload = set
        .new_multipart_upload(bucket, object, &opts)
        .await
        .expect("create capped upload");
    let barrier = Arc::new(tokio::sync::Barrier::new(3));
    let mut tasks = Vec::new();
    for (number, byte) in [(1_usize, 0x41_u8), (2, 0x42)] {
        let set = Arc::clone(&set);
        let barrier = Arc::clone(&barrier);
        let upload_id = upload.upload_id.clone();
        tasks.push(tokio::spawn(async move {
            let mut body = PutObjReader::from_vec(vec![byte; 6]);
            barrier.wait().await;
            set.put_object_part(bucket, object, &upload_id, number, &mut body, &ObjectOptions::default())
                .await
        }));
    }
    barrier.wait().await;
    let mut accepted = Vec::new();
    let mut rejected = 0;
    for task in tasks {
        match tokio::time::timeout(Duration::from_secs(30), task)
            .await
            .expect("concurrent part deadline")
            .expect("part task")
        {
            Ok(part) => accepted.push(part),
            Err(StorageError::EntityTooLarge(12, 10)) => rejected += 1,
            Err(other) => panic!("unexpected concurrent admission result: {other:?}"),
        }
    }
    assert_eq!(accepted.len(), 1, "only one six-byte part fits the ten-byte limit");
    assert_eq!(rejected, 1);
    let listed = set
        .list_object_parts(bucket, object, &upload.upload_id, None, 100, &ObjectOptions::default())
        .await
        .expect("read final part listing");
    assert_eq!(listed.parts.len(), 1);
    assert_eq!(listed.parts[0].part_num, accepted[0].part_num);
    let winner = accepted.remove(0);
    let part_number = winner.part_num;
    set.clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload.upload_id,
            vec![CompletePart {
                part_num: part_number,
                etag: winner.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("complete the admitted part");
    let mut reader = set
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("read completed object");
    let mut actual = Vec::new();
    reader.stream.read_to_end(&mut actual).await.expect("read whole object");
    assert_eq!(actual, vec![if part_number == 1 { 0x41 } else { 0x42 }; 6]);
}

#[tokio::test]
async fn collect_list_parts_results_fails_early_when_file_not_found_fallback_is_impossible() {
    let started = Instant::now();
    let tasks: Vec<_> = vec![
        (5_u64, Err(DiskError::FileNotFound)),
        (10, Err(DiskError::FileCorrupt)),
        (250, Err(DiskError::DiskNotFound)),
    ]
    .into_iter()
    .map(|(delay_ms, outcome)| async move {
        tokio::time::sleep(Duration::from_millis(delay_ms)).await;
        outcome
    })
    .collect();

    let err = collect_list_parts_results(tasks, 2, MissingPartDirectoryPolicy::RequireAllDisks)
        .await
        .expect_err("non-ignored errors should preserve early quorum failure");

    assert_eq!(err, DiskError::ErasureReadQuorum);
    assert!(started.elapsed() < Duration::from_millis(120));
}

#[tokio::test]
async fn put_object_part_failure_cleans_tmp_workspace_inline() {
    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-tmp-clean-bucket";
    let object = "object";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let declared_size = 1024 * 1024;
    let short_stream = Cursor::new(vec![7u8; 512]);
    let mut reader = PutObjReader::new(
        HashReader::from_stream(short_stream, declared_size, declared_size, None, None, false)
            .expect("hash reader should be constructed"),
    );

    let err = set_disks
        .put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
        .await
        .expect_err("short multipart stream should fail");

    let leftovers = non_trash_tmp_entries(&temp_dirs).await;
    assert!(
        leftovers.is_empty(),
        "failed multipart upload part must not leave tmp shards behind, leftovers: {leftovers:?}, err: {err}"
    );
}

#[tokio::test]
async fn cancelled_put_object_part_mid_upload_cleans_tmp_staging_via_drop_guard() {
    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-cancel-mid-upload-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");

    // Exceed the 1 MiB erasure block size so the streaming encoder writes
    // the first full block to staged tmp shard files before stalling on the
    // remaining body bytes.
    let declared_size = 2 * 1024 * 1024;
    let stalled_entered = Arc::new(tokio::sync::Notify::new());
    let stalled_entered_clone = Arc::clone(&stalled_entered);
    let stream = futures::stream::unfold(0u8, move |step| {
        let stalled_entered = Arc::clone(&stalled_entered_clone);
        async move {
            match step {
                0 => Some((Ok::<Bytes, std::io::Error>(Bytes::from(vec![0x33; 1024 * 1024])), 1)),
                _ => {
                    stalled_entered.notify_one();
                    std::future::pending::<()>().await;
                    None
                }
            }
        }
    });
    let input = tokio_util::io::StreamReader::new(Box::pin(stream));
    let mut reader = PutObjReader::new(
        HashReader::from_stream(input, declared_size, declared_size, None, None, false)
            .expect("hash reader should be constructed"),
    );

    let put_store = set_disks.clone();
    let put_upload_id = upload.upload_id.clone();
    let put = tokio::spawn(async move {
        put_store
            .put_object_part(bucket, object, &put_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });

    tokio::time::timeout(Duration::from_secs(10), stalled_entered.notified())
        .await
        .expect("upload should open part writers and stall mid-stream");
    tokio::time::timeout(Duration::from_secs(10), async {
        while non_trash_tmp_entries(&temp_dirs).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("in-flight upload must have created staged tmp artifacts before cancellation");

    put.abort();
    assert!(
        put.await
            .expect_err("aborted put_object_part task should be cancelled")
            .is_cancelled()
    );

    tokio::time::timeout(Duration::from_secs(10), async {
        while !non_trash_tmp_entries(&temp_dirs).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("pre-commit Drop guard must promptly reclaim staged tmp artifacts on cancellation");
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn cancelled_put_object_part_before_commit_cleans_tmp_and_committed_part_survives() {
    use tokio::io::AsyncReadExt as _;

    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-cancel-precommit-and-committed-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");

    // 1. Cancel after full encode/writer-close but BEFORE commit_owns_cleanup handoff.
    let precommit_barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::PutPartBeforeLockAcquire);
    let put_store = set_disks.clone();
    let put_upload_id = upload.upload_id.clone();
    let cancelled_put = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x61; 8192]);
        put_store
            .put_object_part(bucket, object, &put_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    precommit_barrier.wait_until_paused().await;
    assert!(
        !non_trash_tmp_entries(&temp_dirs).await.is_empty(),
        "staged tmp part must exist while paused before commit lock"
    );

    cancelled_put.abort();
    assert!(
        cancelled_put
            .await
            .expect_err("cancelled pre-commit put should be aborted")
            .is_cancelled()
    );
    drop(precommit_barrier);

    tokio::time::timeout(Duration::from_secs(10), async {
        while !non_trash_tmp_entries(&temp_dirs).await.is_empty() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("Drop guard must reclaim tmp staging cancelled before commit lock");

    // 2. Upload part 1 to completion and verify Drop guard does NOT delete committed data.
    let payload = vec![0x77; 8192];
    let mut reader = PutObjReader::from_vec(payload.clone());
    let part = set_disks
        .put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
        .await
        .expect("committed part upload should succeed");
    assert!(
        non_trash_tmp_entries(&temp_dirs).await.is_empty(),
        "successful commit must leave no tmp entries"
    );

    set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload.upload_id,
            vec![CompletePart {
                part_num: part.part_num,
                etag: part.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("completing multipart upload with committed part must succeed");

    let mut object_reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("completed object must remain readable");
    let mut restored = Vec::new();
    object_reader
        .stream
        .read_to_end(&mut restored)
        .await
        .expect("completed object must read intact");
    assert_eq!(restored, payload, "Drop guard must never delete committed part data");
}

#[tokio::test]
async fn capped_staging_queue_does_not_poll_the_part_reader() {
    use futures::StreamExt;
    use std::sync::atomic::{AtomicUsize, Ordering};

    let (_temp_dirs, disks, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-staging-body-demand";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let mut options = ObjectOptions::default();
    insert_str(&mut options.user_defined, "max-total-object-size", "1024".to_owned());
    let upload = set_disks
        .new_multipart_upload(bucket, object, &options)
        .await
        .expect("capped upload");
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
    let semaphore = capped_multipart_staging_semaphore(&upload_path);
    let held = Arc::clone(&semaphore).acquire_owned().await.expect("hold staging permit");
    let owners = Arc::strong_count(&semaphore);
    let polls = Arc::new(AtomicUsize::new(0));
    let body_polls = Arc::clone(&polls);
    let stream = futures::stream::iter([Ok::<Bytes, std::io::Error>(Bytes::from(vec![7; 512]))]).inspect(move |_| {
        body_polls.fetch_add(1, Ordering::Relaxed);
    });
    let input = tokio_util::io::StreamReader::new(stream);
    let mut reader = PutObjReader::new(HashReader::from_stream(input, 512, 512, None, None, false).expect("part reader"));
    let copy_options = ObjectOptions {
        multipart_copy_source_locked: true,
        ..Default::default()
    };
    let refused = tokio::time::timeout(
        Duration::from_secs(10),
        set_disks.put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, &copy_options),
    )
    .await
    .expect("source-locked copy must not queue");
    assert!(matches!(refused, Err(Error::SlowDown)));
    assert_eq!(polls.load(Ordering::Relaxed), 0);
    let task = tokio::spawn(async move {
        set_disks
            .put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    tokio::time::timeout(Duration::from_secs(10), async {
        while Arc::strong_count(&semaphore) == owners {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("part must reach the actual staging semaphore");
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(600)).await;
    tokio::time::resume();
    assert_eq!(polls.load(Ordering::Relaxed), 0, "staging admission must not create read demand");
    assert!(!task.is_finished());
    drop(held);
    let part = tokio::time::timeout(Duration::from_secs(10), task)
        .await
        .expect("staging permit released")
        .expect("part task")
        .expect("queued part");
    assert_eq!(part.size, 512);
    assert_eq!(polls.load(Ordering::Relaxed), 1);
    drop(semaphore);
    remove_capped_multipart_staging_semaphore(&upload_path);
}

#[tokio::test]
async fn put_object_part_recovers_transaction_with_one_faulty_disk_at_write_quorum() {
    use tokio::io::AsyncReadExt as _;

    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_for_pool_with_default_parity(4, 0, 2).await;
    assert_eq!(set_disks.default_read_quorum(), 2);
    assert_eq!(set_disks.default_write_quorum(), 3);

    let bucket = "multipart-degraded-upload-part-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created before the disk fault");
    disk_stores[0]
        .set_disk_id_state(Some(Uuid::new_v4()))
        .await
        .expect("test should mark one disk stale");

    let payload = vec![0x5b; 4096];
    let mut reader = PutObjReader::from_vec(payload.clone());
    let part = set_disks
        .put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
        .await
        .expect("upload part should commit with exactly write quorum healthy disks");

    set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload.upload_id,
            vec![CompletePart {
                part_num: part.part_num,
                etag: part.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("completion should settle the write-quorum part");

    let mut object_reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("completed object should be readable through read quorum");
    let mut restored = Vec::new();
    object_reader
        .stream
        .read_to_end(&mut restored)
        .await
        .expect("completed object should stream fully");
    assert_eq!(restored, payload);
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn put_object_part_rechecks_upload_after_commit_lock() {
    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
    let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
    let bucket = "multipart-post-lock-recheck-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let upload_id = upload.upload_id;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path.clone()));
    let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
    let holder = set_disks
        .new_ns_lock(RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
        .await
        .expect("upload namespace lock should be created")
        .get_write_lock(Duration::from_secs(5))
        .await
        .expect("test should hold the upload commit lock");
    signaling.wait_for_attempts(1).await;

    let mut reader = PutObjReader::from_vec(vec![0x5a; 4096]);
    let put_store = set_disks.clone();
    let put_upload_id = upload_id.clone();
    let put = tokio::spawn(async move {
        put_store
            .put_object_part(bucket, object, &put_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });

    signaling.wait_for_attempts(2).await;
    set_disks
        .delete_all(RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
        .await
        .expect("test should remove the upload after the part waits on its commit lock");
    drop(holder);

    let err = tokio::time::timeout(Duration::from_secs(10), put)
        .await
        .expect("part upload should finish")
        .expect("part task should not panic")
        .expect_err("part upload must recheck the upload after acquiring its commit lock");
    assert!(matches!(err, StorageError::InvalidUploadID(..)));
    assert!(matches!(
        set_disks.check_upload_id_exists(bucket, object, &upload_id, false).await,
        Err(StorageError::InvalidUploadID(..))
    ));
    for temp_dir in temp_dirs {
        assert!(
            !temp_dir
                .path()
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(&upload_id_path)
                .exists(),
            "late UploadPart must not recreate multipart staging"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn put_object_part_holds_upload_lock_through_rename() {
    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
    let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
    let bucket = "multipart-put-part-lock-lifetime-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let upload_id = upload.upload_id;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path));
    let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::PutPartAfterRename);

    let put_store = set_disks.clone();
    let put_upload_id = upload_id.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x45; 4096]);
        put_store
            .put_object_part(bucket, object, &put_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;

    let abort_store = set_disks.clone();
    let abort_upload_id = upload_id.clone();
    let abort = tokio::spawn(async move {
        abort_store
            .abort_multipart_upload(bucket, object, &abort_upload_id, &ObjectOptions::default())
            .await
    });
    signaling.wait_for_attempts(2).await;
    tokio::task::yield_now().await;
    assert!(!abort.is_finished(), "abort must wait until UploadPart releases the upload lock");

    barrier.release();
    put.await
        .expect("UploadPart task should not panic")
        .expect("UploadPart should return after releasing the barrier");
    abort
        .await
        .expect("abort task should not panic")
        .expect("abort should delete the upload after UploadPart releases the lock");
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn cancelled_put_object_part_keeps_upload_lock_through_commit() {
    for pause in [
        MultipartCommitPause::PutPartAfterCapacityAdmission,
        MultipartCommitPause::PutPartAfterRename,
    ] {
        let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
        let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
        let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
        let bucket = "multipart-cancelled-part-commit-bucket";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;
        let upload = set_disks
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("multipart upload should be created");
        let upload_id = upload.upload_id;
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
        signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_path.clone()));
        let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
        let barrier = MultipartCommitBarrier::install(bucket, object, pause);

        let put_store = set_disks.clone();
        let put_upload_id = upload_id.clone();
        let put = tokio::spawn(async move {
            let mut reader = PutObjReader::from_vec(vec![0x45; 4096]);
            put_store
                .put_object_part(bucket, object, &put_upload_id, 1, &mut reader, &ObjectOptions::default())
                .await
        });
        barrier.wait_until_paused().await;
        put.abort();
        assert!(
            put.await
                .expect_err("the request waiter should remain cancellable")
                .is_cancelled()
        );

        let abort_store = set_disks.clone();
        let abort_upload_id = upload_id.clone();
        let mut abort = tokio::spawn(async move {
            abort_store
                .abort_multipart_upload(bucket, object, &abort_upload_id, &ObjectOptions::default())
                .await
        });
        signaling.wait_for_attempts(2).await;
        assert!(
            tokio::time::timeout(Duration::from_millis(100), &mut abort).await.is_err(),
            "Abort must not acquire the upload lock while a cancelled request's commit is paused at {pause:?}"
        );
        barrier.release();
        tokio::time::timeout(Duration::from_secs(10), abort)
            .await
            .expect("Abort should finish after the commit drains")
            .expect("Abort task should not panic")
            .expect("Abort should delete the committed part staging");
        for disk in &disk_stores {
            assert!(
                matches!(
                    disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &upload_path, -1).await,
                    Err(DiskError::FileNotFound)
                ),
                "the upload directory must be absent after the commit and Abort finish"
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn put_object_part_different_part_numbers_commit_concurrently() {
    use tokio::io::AsyncReadExt as _;

    const PART1_SIZE: usize = 5 * 1024 * 1024; // non-final parts must be >= 64 KiB to complete
    const PART2_SIZE: usize = 4096;

    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let locker: Arc<dyn LockClient> = Arc::new(LocalClient::with_manager(manager));
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, vec![locker]).await;
    let bucket = "multipart-concurrent-part-numbers-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let upload_id = upload.upload_id;
    let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
    // issue#5961: the barrier releases only once BOTH commits are paused
    // inside their commit sections, so reaching wait_until_paused proves the
    // two part numbers held their commit locks concurrently. Under an
    // uploadId-wide exclusive commit lock the second put errors at the 5s
    // lock-acquire timeout instead of arriving, and wait_until_paused fails
    // deterministically. No wall-clock bound on the success path.
    let barrier = MultipartCommitBarrier::install_for_arrivals(bucket, object, MultipartCommitPause::PutPartAfterRename, 2);

    let put1_store = set_disks.clone();
    let put1_upload_id = upload_id.clone();
    let put1 = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x51; PART1_SIZE]);
        put1_store
            .put_object_part(bucket, object, &put1_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    let put2_store = set_disks.clone();
    let put2_upload_id = upload_id.clone();
    let put2 = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x52; PART2_SIZE]);
        put2_store
            .put_object_part(bucket, object, &put2_upload_id, 2, &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;

    barrier.release();
    let part1 = put1
        .await
        .expect("part 1 task should not panic")
        .expect("part 1 should commit after the barrier is released");
    let part2 = put2
        .await
        .expect("part 2 task should not panic")
        .expect("part 2 should commit after the barrier is released");
    assert_eq!(part1.part_num, 1);
    assert_eq!(part2.part_num, 2);

    set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload_id,
            vec![
                CompletePart {
                    part_num: part1.part_num,
                    etag: part1.etag.clone(),
                    ..Default::default()
                },
                CompletePart {
                    part_num: part2.part_num,
                    etag: part2.etag.clone(),
                    ..Default::default()
                },
            ],
            &ObjectOptions::default(),
        )
        .await
        .expect("completion should succeed with both concurrently committed parts");

    let mut reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("completed object should open");
    let mut body = Vec::new();
    reader
        .stream
        .read_to_end(&mut body)
        .await
        .expect("completed object should stream fully");
    assert_eq!(body.len(), PART1_SIZE + PART2_SIZE);
    assert!(body[..PART1_SIZE].iter().all(|b| *b == 0x51), "part 1 bytes must round-trip");
    assert!(body[PART1_SIZE..].iter().all(|b| *b == 0x52), "part 2 bytes must round-trip");
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn put_object_part_same_part_retries_serialize_on_part_lock() {
    use tokio::io::AsyncReadExt as _;

    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
    let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
    let bucket = "multipart-same-part-retry-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    let upload_id = upload.upload_id;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    let part_lock_path = format!("{upload_id_path}/part.1");
    let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::PutPartAfterRename);

    let first_store = set_disks.clone();
    let first_upload_id = upload_id.clone();
    let first = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x53; 4096]);
        first_store
            .put_object_part(bucket, object, &first_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;

    // The paused commit must hold its part lock EXCLUSIVELY: even a shared
    // probe on the part key has to time out. This pins the write-ness of the
    // part lock — a shared part lock would let two same-part rename_part
    // calls interleave into mixed-generation shards (backlog#853).
    let probe = set_disks
        .new_ns_lock(RUSTFS_META_MULTIPART_BUCKET, &part_lock_path)
        .await
        .expect("part namespace lock should be created")
        .get_read_lock(Duration::from_secs(1))
        .await;
    assert!(
        probe.is_err(),
        "the in-flight part commit must hold an exclusive write lock on its part key"
    );

    signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, part_lock_path));
    let retry_store = set_disks.clone();
    let retry_upload_id = upload_id.clone();
    let retry = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x54; 4096]);
        retry_store
            .put_object_part(bucket, object, &retry_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    signaling.wait_for_attempts(1).await;
    tokio::task::yield_now().await;
    assert!(
        !retry.is_finished(),
        "a retry of the same part number must wait for the in-flight commit (backlog#853)"
    );

    barrier.release();
    first
        .await
        .expect("first attempt task should not panic")
        .expect("first attempt should commit after the barrier is released");
    let retry_part = retry
        .await
        .expect("retry task should not panic")
        .expect("the retry should commit after the first attempt releases the part lock");

    set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload_id,
            vec![CompletePart {
                part_num: retry_part.part_num,
                etag: retry_part.etag.clone(),
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("the last committed retry must win the final part generation");
    let mut reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("completed object should open");
    let mut body = Vec::new();
    reader
        .stream
        .read_to_end(&mut body)
        .await
        .expect("completed object should stream fully");
    assert_eq!(body, vec![0x54; 4096], "the retry's generation must be the one served");
}

#[tokio::test]
#[serial]
async fn put_object_part_fences_part_lock_loss_before_rename() {
    let target = Arc::new(std::sync::RwLock::new(None));
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let lockers: Vec<Arc<dyn LockClient>> = (0..4)
        .map(|_| Arc::new(SelectiveLockLossClient::new(Arc::clone(&target), Arc::clone(&refresh_calls))) as Arc<dyn LockClient>)
        .collect();
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
    let bucket = "multipart-put-part-part-lock-loss-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let upload = temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("false"))], async {
        set_disks
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
    })
    .await
    .expect("multipart upload should be created");
    tokio::time::pause();
    let upload_id = upload.upload_id;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    let part_lock_path = format!("{upload_id_path}/part.1");
    *target.write().expect("lock-loss target should be writable") =
        Some(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, part_lock_path.clone()));
    let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::PutPartBeforeLockLost);

    let put_store = set_disks.clone();
    let put_upload_id = upload_id.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x47; 4096]);
        put_store
            .put_object_part(bucket, object, &put_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::task::yield_now().await;
    assert!(
        refresh_calls.load(Ordering::Acquire) > 0,
        "part lock heartbeat should reach the test client"
    );
    barrier.release();

    let err = put
        .await
        .expect("UploadPart task should not panic")
        .expect_err("UploadPart must fail after losing the part lock");
    match err {
        StorageError::NamespaceLockQuorumUnavailable {
            bucket: lock_bucket,
            object: lock_object,
            ..
        } => {
            assert_eq!(lock_bucket, RUSTFS_META_MULTIPART_BUCKET);
            assert_eq!(lock_object, part_lock_path);
        }
        other => panic!("unexpected lock-loss error: {other:?}"),
    }
    let listed = set_disks
        .list_object_parts(bucket, object, &upload_id, None, MAX_PARTS_COUNT, &ObjectOptions::default())
        .await
        .expect("part lock loss before rename must leave the upload readable");
    assert!(listed.parts.is_empty(), "part lock loss before rename must not publish the part");
}

async fn put_object_part_fences_upload_lock_loss_before_rename_case(capped: bool) {
    let target = Arc::new(std::sync::RwLock::new(None));
    let refresh_calls = Arc::new(AtomicUsize::new(0));
    let lockers: Vec<Arc<dyn LockClient>> = (0..4)
        .map(|_| Arc::new(SelectiveLockLossClient::new(Arc::clone(&target), Arc::clone(&refresh_calls))) as Arc<dyn LockClient>)
        .collect();
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
    let bucket = "multipart-put-part-lock-loss-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let mut create_opts = ObjectOptions::default();
    if capped {
        insert_str(&mut create_opts.user_defined, SUFFIX_MAX_TOTAL_OBJECT_SIZE, "8192".to_owned());
    }
    let upload = temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("false"))], async {
        set_disks.new_multipart_upload(bucket, object, &create_opts).await
    })
    .await
    .expect("multipart upload should be created");
    tokio::time::pause();
    let upload_id = upload.upload_id;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    *target.write().expect("lock-loss target should be writable") =
        Some(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path.clone()));
    let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::PutPartBeforeLockLost);

    let put_store = set_disks.clone();
    let put_upload_id = upload_id.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x46; 4096]);
        put_store
            .put_object_part(bucket, object, &put_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;
    tokio::time::advance(Duration::from_secs(11)).await;
    tokio::task::yield_now().await;
    assert!(
        refresh_calls.load(Ordering::Acquire) > 0,
        "upload lock heartbeat should reach the test client"
    );
    barrier.release();

    let err = put
        .await
        .expect("UploadPart task should not panic")
        .expect_err("UploadPart must fail after losing the upload lock");
    match err {
        StorageError::NamespaceLockQuorumUnavailable {
            bucket: lock_bucket,
            object: lock_object,
            ..
        } => {
            assert_eq!(lock_bucket, RUSTFS_META_MULTIPART_BUCKET);
            assert_eq!(lock_object, upload_id_path);
        }
        other => panic!("unexpected lock-loss error: {other:?}"),
    }
    let listed = set_disks
        .list_object_parts(bucket, object, &upload_id, None, MAX_PARTS_COUNT, &ObjectOptions::default())
        .await
        .expect("lock loss before rename must leave the upload readable");
    assert!(listed.parts.is_empty(), "lock loss before rename must not publish the part");
}

#[tokio::test]
#[serial]
async fn put_object_part_fences_upload_lock_loss_before_rename() {
    put_object_part_fences_upload_lock_loss_before_rename_case(false).await;
}

#[tokio::test]
#[serial]
async fn capped_multipart_part_fences_upload_lock_loss_before_rename() {
    put_object_part_fences_upload_lock_loss_before_rename_case(true).await;
}

#[tokio::test]
async fn encrypted_part_retry_persists_new_etag_and_rejects_the_previous_receipt() {
    use crate::io_support::rio::{WriteEncryption, WritePlan};
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "encrypted-etag-retry";
    make_bucket_on_all(&disks, bucket).await;
    let opts = ObjectOptions {
        user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]),
        ..Default::default()
    };
    let upload = set
        .new_multipart_upload(bucket, "object", &opts)
        .await
        .expect("create encrypted upload");
    let mut receipts = Vec::new();
    for part_number in [1, 2, 1, 3] {
        let bytes = b"same confidential part";
        let size = i64::try_from(bytes.len()).expect("test length");
        let source = HashReader::from_stream(Cursor::new(bytes.to_vec()), size, size, None, None, false).expect("source");
        let encrypted = WritePlan::new()
            .with_encryption(WriteEncryption::multipart([7; 32], [9; 12], part_number))
            .apply(source, size)
            .expect("encrypt part");
        let mut reader = PutObjReader::new(encrypted);
        let mut part_opts = opts.clone();
        if part_number == 3 {
            part_opts.preserve_etag = Some("0123456789abcdef0123456789abcdef".to_string());
        }
        let part = set
            .put_object_part(bucket, "object", &upload.upload_id, part_number, &mut reader, &part_opts)
            .await
            .expect("persist encrypted part");
        if part_number == 3 {
            assert_eq!(part.etag, part_opts.preserve_etag);
        } else {
            receipts.push(part.etag);
        }
    }
    let (staged, _) = set
        .check_upload_id_exists(bucket, "object", &upload.upload_id, false)
        .await
        .expect("read upload generation");
    let upload_path = SetDisks::get_upload_id_dir(bucket, "object", &upload.upload_id);
    let data_dir = staged.data_dir.expect("staging data directory");
    for disk in &disks {
        let metadata = disk
            .read_parts(
                RUSTFS_META_MULTIPART_BUCKET,
                &[
                    format!("{upload_path}/{data_dir}/part.1.meta"),
                    format!("{upload_path}/{data_dir}/part.3.meta"),
                ],
            )
            .await
            .expect("read persisted part proofs");
        assert!(metadata[0].encrypted_etag, "rewritten protected part is attested");
        assert!(!metadata[1].encrypted_etag, "an overridden part ETag has no producer proof");
    }
    assert_ne!(receipts[0], receipts[1], "spare parts must not identify another part's plaintext");
    assert_ne!(receipts[0], receipts[2], "same-number retries get a new receipt");
    for _ in 0..2 {
        let listed = set
            .list_object_parts(bucket, "object", &upload.upload_id, None, 10, &opts)
            .await
            .expect("list parts");
        assert_eq!(listed.parts[0].etag, receipts[2], "stored ETags do not change on reads");
    }
    let stale = CompletePart {
        part_num: 1,
        etag: receipts[0].clone(),
        ..Default::default()
    };
    let error = set
        .clone()
        .complete_multipart_upload(bucket, "object", &upload.upload_id, vec![stale], &opts)
        .await
        .expect_err("the old part receipt must not complete a rewritten part");
    assert!(matches!(error, Error::InvalidPart(..)), "{error:?}");
    let current = CompletePart {
        part_num: 1,
        etag: receipts[2].clone(),
        ..Default::default()
    };
    let committed = set
        .clone()
        .complete_multipart_upload(bucket, "object", &upload.upload_id, vec![current.clone()], &opts)
        .await
        .expect("complete with the stored receipt");
    let replay = set
        .clone()
        .complete_multipart_upload(bucket, "object", &upload.upload_id, vec![current], &opts)
        .await
        .expect("committed completion replay is stable");
    assert_eq!(replay.etag, committed.etag);
    for completed in [committed, replay] {
        assert!(
            rustfs_utils::http::etag_can_be_listed(&completed.user_defined),
            "the selected protected part retains its ETag after completion and replay"
        );
        assert_eq!(
            rustfs_utils::http::get_consistent_str(&completed.user_defined, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG,),
            Some("v1")
        );
    }
}

#[tokio::test]
async fn complete_encrypted_multipart_clears_unproven_upload_etag_marker() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "legacy-encrypted-etag";
    make_bucket_on_all(&disks, bucket).await;
    let mut opts = ObjectOptions {
        user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_owned(), "AES256".to_owned())]),
        ..Default::default()
    };
    insert_str(&mut opts.user_defined, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG, "v1".to_owned());
    // Model an older writer whose part metadata has no protected-format proof.
    let (upload_id, parts) = stage_upload_with_create_opts(&set, bucket, "object", b"legacy part", &opts).await;
    let completed = set
        .clone()
        .complete_multipart_upload(bucket, "object", &upload_id, parts, &ObjectOptions::default())
        .await
        .expect("legacy part can still complete");
    let reread = set
        .get_object_info(bucket, "object", &ObjectOptions::default())
        .await
        .expect("read completed metadata");
    assert_eq!(completed.etag, reread.etag);
    for info in [completed, reread] {
        assert!(!rustfs_utils::http::etag_can_be_listed(&info.user_defined));
        assert!(!contains_key_str(&info.user_defined, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG));
    }
}

#[test]
fn data_movement_etag_proof_requires_verified_source_identity() {
    let version = Uuid::new_v4();
    let mut source = FileInfo {
        version_id: Some(version),
        metadata: HashMap::from([("etag".to_owned(), "protected-source-etag".to_owned())]),
        ..Default::default()
    };
    insert_str(
        &mut source.metadata,
        rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD,
        "source-generation".to_owned(),
    );
    insert_str(&mut source.metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG, "v1".to_owned());
    let opts = ObjectOptions {
        data_movement: true,
        version_id: Some(version.to_string()),
        preserve_etag: source.metadata.get("etag").cloned(),
        ..Default::default()
    };
    assert!(preserves_staged_encrypted_etag_proof(&source, &opts, None));
    for version_id in [None, Some(Uuid::nil())] {
        let null_source = FileInfo {
            version_id,
            ..source.clone()
        };
        let null_opts = ObjectOptions {
            version_id: Some(Uuid::nil().to_string()),
            ..opts.clone()
        };
        assert!(preserves_staged_encrypted_etag_proof(&null_source, &null_opts, None));
    }
    for rejected in [
        ObjectOptions {
            data_movement: false,
            ..opts.clone()
        },
        ObjectOptions {
            replication_request: true,
            ..opts.clone()
        },
        ObjectOptions {
            version_id: None,
            ..opts.clone()
        },
        ObjectOptions {
            version_id: Some("invalid".to_owned()),
            ..opts.clone()
        },
        ObjectOptions {
            version_id: Some(Uuid::new_v4().to_string()),
            ..opts.clone()
        },
        ObjectOptions {
            preserve_etag: None,
            ..opts.clone()
        },
        ObjectOptions {
            preserve_etag: Some(String::new()),
            ..opts.clone()
        },
        ObjectOptions {
            preserve_etag: Some("replacement-etag".to_owned()),
            ..opts.clone()
        },
    ] {
        assert!(!preserves_staged_encrypted_etag_proof(&source, &rejected, None));
    }
    for suffix in [
        rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD,
        rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG,
    ] {
        let mut missing = source.clone();
        rustfs_utils::http::remove_str(&mut missing.metadata, suffix);
        assert!(!preserves_staged_encrypted_etag_proof(&missing, &opts, None));
        insert_str(&mut missing.metadata, suffix, String::new());
        assert!(!preserves_staged_encrypted_etag_proof(&missing, &opts, None));
        let mut conflicting = source.clone();
        conflicting
            .metadata
            .insert(format!("x-minio-internal-{suffix}"), "conflict".to_owned());
        assert!(!preserves_staged_encrypted_etag_proof(&conflicting, &opts, None));
    }
    for value in [None, Some("unknown")] {
        let mut unproven = source.clone();
        rustfs_utils::http::remove_str(&mut unproven.metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG);
        if let Some(value) = value {
            insert_str(&mut unproven.metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG, value.to_owned());
        }
        let request_claim = ObjectOptions {
            user_defined: source.metadata.clone(),
            ..opts.clone()
        };
        assert!(!preserves_staged_encrypted_etag_proof(&unproven, &request_claim, None));
    }
}

#[test]
fn restore_etag_proof_requires_matching_staged_operation() {
    let operation_id = Uuid::new_v4();
    for version_id in [None, Some(Uuid::new_v4())] {
        let mut staged = FileInfo {
            version_id,
            metadata: HashMap::from([("etag".to_owned(), "source-etag".to_owned())]),
            ..Default::default()
        };
        let opts = ObjectOptions {
            version_id: version_id.map(|id| id.to_string()),
            preserve_etag: Some("source-etag".to_owned()),
            ..Default::default()
        };
        insert_str(&mut staged.metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG, "v1".to_owned());
        assert!(!preserves_staged_encrypted_etag_proof(&staged, &opts, Some(operation_id)));
        insert_str(&mut staged.metadata, SUFFIX_RESTORE_OPERATION_ID, operation_id.to_string());
        assert!(preserves_staged_encrypted_etag_proof(&staged, &opts, Some(operation_id)));
        assert!(!preserves_staged_encrypted_etag_proof(&staged, &opts, Some(Uuid::new_v4())));
        rustfs_utils::http::remove_str(&mut staged.metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG);
        assert!(!preserves_staged_encrypted_etag_proof(&staged, &opts, Some(operation_id)));
    }
}

#[tokio::test]
async fn complete_data_movement_etag_proof_rejects_version_rewrites_and_late_claims() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "movement-etag-proof";
    make_bucket_on_all(&disks, bucket).await;
    for (object, staged_proof, publish_versioned, late_claim, expected_proof) in [
        ("same-version", true, true, false, true),
        ("rewritten-version", true, false, false, false),
        ("late-claim", false, true, true, false),
    ] {
        let version = Uuid::new_v4();
        let mut opts = ObjectOptions {
            data_movement: true,
            versioned: true,
            version_id: Some(version.to_string()),
            preserve_etag: Some("protected-source-etag".to_owned()),
            user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_owned(), "AES256".to_owned())]),
            ..Default::default()
        };
        insert_str(
            &mut opts.user_defined,
            rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD,
            "source-generation".to_owned(),
        );
        if staged_proof {
            insert_str(&mut opts.user_defined, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG, "v1".to_owned());
        }
        let (upload_id, parts) = stage_upload_with_create_opts(&set, bucket, object, b"raw source bytes", &opts).await;
        opts.versioned = publish_versioned;
        if late_claim {
            let mut metadata = HashMap::new();
            insert_str(&mut metadata, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG, "v1".to_owned());
            opts.eval_metadata = Some(metadata);
        }
        let completed = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &opts)
            .await
            .expect("complete raw internal movement");
        assert_eq!(completed.version_id, publish_versioned.then_some(version), "{object}");
        assert_eq!(completed.etag, opts.preserve_etag, "{object}");
        let persisted = set
            .get_object_info(
                bucket,
                object,
                &ObjectOptions {
                    version_id: Some(crate::data_movement::data_movement_exact_version_id(completed.version_id)),
                    ..Default::default()
                },
            )
            .await
            .expect("read completed proof from disk");
        assert_eq!(
            rustfs_utils::http::etag_can_be_listed(&persisted.user_defined),
            expected_proof,
            "{object}"
        );
        assert_eq!(
            get_consistent_str(&persisted.user_defined, rustfs_utils::http::SUFFIX_OPAQUE_ENCRYPTED_ETAG),
            expected_proof.then_some("v1"),
            "{object}"
        );
    }
}

#[tokio::test]
async fn complete_encrypted_multipart_marks_quorum_validated_layout() {
    temp_env::async_with_vars([(crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true"))], async {
        assert_eq!(
            crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
            "encrypted-part-layout-quorum-candidate-v1"
        );
        assert_eq!(crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX, "encrypted-part-layout-quorum-v1");
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-layout-quorum-marker-bucket";
        make_bucket_on_all(&disk_stores, bucket).await;
        let encrypted_opts = ObjectOptions {
            user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]),
            ..Default::default()
        };

        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, "encrypted", &[0x31; 4096], &encrypted_opts).await;
        let (staged, _) = set_disks
            .check_upload_id_exists(bucket, "encrypted", &upload_id, false)
            .await
            .expect("encrypted multipart staging metadata should be readable");
        let staged_layout_token = staged.data_dir.expect("staging data dir should exist").to_string();
        assert_eq!(
            rustfs_utils::http::get_consistent_str(&staged.metadata, crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX),
            Some(staged_layout_token.as_str())
        );
        assert_eq!(
            rustfs_utils::http::get_consistent_str(&staged.metadata, crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX),
            None
        );
        let completed = set_disks
            .clone()
            .complete_multipart_upload(bucket, "encrypted", &upload_id, parts, &ObjectOptions::default())
            .await
            .expect("encrypted multipart upload should complete");
        let reread = set_disks
            .get_object_info(bucket, "encrypted", &ObjectOptions::default())
            .await
            .expect("completed object metadata should be readable");
        let completed_layout_token = completed.data_dir.expect("completed data dir should exist").to_string();
        assert_eq!(reread.data_dir, completed.data_dir);
        for metadata in [&completed.user_defined, &reread.user_defined] {
            for prefix in [
                rustfs_utils::http::RUSTFS_INTERNAL_PREFIX,
                rustfs_utils::http::MINIO_INTERNAL_PREFIX,
            ] {
                let key = format!("{prefix}{}", crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX);
                assert_eq!(metadata.get(&key).map(String::as_str), Some(completed_layout_token.as_str()));
            }
            assert_eq!(
                rustfs_utils::http::get_consistent_str(metadata, crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX),
                None
            );
        }

        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, "unencrypted", &[0x32; 4096], &ObjectOptions::default()).await;
        let unencrypted = set_disks
            .clone()
            .complete_multipart_upload(bucket, "unencrypted", &upload_id, parts, &ObjectOptions::default())
            .await
            .expect("unencrypted multipart upload should complete");
        assert_eq!(
            rustfs_utils::http::get_consistent_str(
                &unencrypted.user_defined,
                crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX
            ),
            None
        );

        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, "unlocked", &[0x33; 4096], &encrypted_opts).await;
        let unlocked = set_disks
            .clone()
            .complete_multipart_upload(
                bucket,
                "unlocked",
                &upload_id,
                parts,
                &ObjectOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect("unlocked encrypted multipart upload should complete");
        assert_eq!(
            rustfs_utils::http::get_consistent_str(
                &unlocked.user_defined,
                crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX
            ),
            None
        );

        let unlocked_create_opts = ObjectOptions {
            no_lock: true,
            user_defined: encrypted_opts.user_defined.clone(),
            ..Default::default()
        };
        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, "unlocked-create", &[0x34; 4096], &unlocked_create_opts).await;
        let unlocked_create = set_disks
            .clone()
            .complete_multipart_upload(bucket, "unlocked-create", &upload_id, parts, &ObjectOptions::default())
            .await
            .expect("multipart upload created without locking should complete");
        assert_eq!(
            rustfs_utils::http::get_consistent_str(
                &unlocked_create.user_defined,
                crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX
            ),
            None
        );

        let mut pre_upgrade_opts = encrypted_opts.clone();
        insert_str(
            &mut pre_upgrade_opts.user_defined,
            crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
            "forged".to_string(),
        );
        insert_str(
            &mut pre_upgrade_opts.user_defined,
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
            "forged-final".to_string(),
        );
        let (upload_id, parts) = temp_env::async_with_vars(
            [(crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("false"))],
            stage_upload_with_create_opts(&set_disks, bucket, "pre-upgrade", &[0x35; 4096], &pre_upgrade_opts),
        )
        .await;
        let (staged, _) = set_disks
            .check_upload_id_exists(bucket, "pre-upgrade", &upload_id, false)
            .await
            .expect("pre-upgrade multipart staging metadata should be readable");
        for suffix in [
            crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
        ] {
            assert_eq!(rustfs_utils::http::get_consistent_str(&staged.metadata, suffix), None);
        }
        let pre_upgrade = set_disks
            .clone()
            .complete_multipart_upload(bucket, "pre-upgrade", &upload_id, parts, &ObjectOptions::default())
            .await
            .expect("pre-upgrade multipart upload should complete");
        assert_eq!(
            rustfs_utils::http::get_consistent_str(
                &pre_upgrade.user_defined,
                crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX
            ),
            None
        );

        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, "disabled-complete", &[0x36; 4096], &encrypted_opts).await;
        let disabled_complete = temp_env::async_with_vars(
            [(crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("false"))],
            set_disks.clone().complete_multipart_upload(
                bucket,
                "disabled-complete",
                &upload_id,
                parts,
                &ObjectOptions::default(),
            ),
        )
        .await
        .expect("multipart completion with rollout disabled should succeed");
        for suffix in [
            crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
            crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
        ] {
            assert_eq!(rustfs_utils::http::get_consistent_str(&disabled_complete.user_defined, suffix), None);
        }
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn abort_and_complete_linearize_for_plain_sse_and_legacy_layouts() {
    assert_complete_first_linearizes("multipart-complete-first-plain", "object", ObjectOptions::default()).await;
    assert_abort_first_linearizes("multipart-abort-first-plain", "object", ObjectOptions::default()).await;

    let encrypted_opts = ObjectOptions {
        user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]),
        ..Default::default()
    };
    temp_env::async_with_vars([(crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true"))], async {
        assert_complete_first_linearizes("multipart-complete-first-sse", "object", encrypted_opts.clone()).await;
        assert_abort_first_linearizes("multipart-abort-first-sse", "object", encrypted_opts.clone()).await;
    })
    .await;
    temp_env::async_with_vars([(crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("false"))], async {
        assert_complete_first_linearizes("multipart-complete-first-legacy", "object", encrypted_opts.clone()).await;
        assert_abort_first_linearizes("multipart-abort-first-legacy", "object", encrypted_opts).await;
    })
    .await;
}

#[tokio::test]
async fn multipart_metadata_io_does_not_block_disk_registry_updates() {
    use crate::set_disk::core::io_primitives::rename_fanout_barrier::{self, PHASE_READ_VERSION};

    let (_dirs, disks, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-metadata-registry";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("create upload for metadata lookup");
    let path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
    for write in [false, true] {
        let barrier = rename_fanout_barrier::arm(&path, 0, PHASE_READ_VERSION);
        let lookup_set = set_disks.clone();
        let upload_id = upload.upload_id.clone();
        let lookup = tokio::spawn(async move { lookup_set.check_upload_id_exists(bucket, object, &upload_id, write).await });
        tokio::time::timeout(Duration::from_secs(5), barrier.wait_until_paused())
            .await
            .expect("metadata I/O reaches its deterministic barrier");
        assert!(!lookup.is_finished(), "metadata lookup must still be waiting on disk I/O");
        let registry_writable = tokio::time::timeout(Duration::from_secs(2), set_disks.disks.write())
            .await
            .is_ok();
        barrier.release();
        lookup
            .await
            .expect("metadata lookup task")
            .expect("metadata quorum remains valid");
        assert!(
            registry_writable,
            "disk registry writes must proceed while metadata I/O is paused, write={write}"
        );
    }
}

async fn pin_historical_unmarked_upload(disks: &[DiskStore], bucket: &str, path: &str) {
    for disk in disks {
        let mut original = disk
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, path, "", &ReadOptions::default())
            .await
            .expect("read the initial legacy fixture metadata");
        assert!(native_source_protocol(&original).expect("known current birth marker"));
        rustfs_utils::http::remove_str(&mut original.metadata, crate::disk::multipart_source::NATIVE_SOURCE_PROTOCOL_SUFFIX);
        assert!(!recognized_native_source_controls(&original).expect("genuine legacy fixture has no native controls"));
        disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, path, original)
            .await
            .expect("pin the pre-native unmarked metadata shape before simulating legacy peers");
        let persisted = disk
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, path, "", &ReadOptions::default())
            .await
            .expect("read the pinned legacy source");
        assert!(!recognized_native_source_controls(&persisted).expect("legacy marker aliases are absent"));
    }
}

#[tokio::test]
async fn abort_recovers_read_quorum_staging_metadata() {
    for remaining in [2, 1] {
        let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-abort-partial-commit";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;
        let upload = set_disks
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("create upload before partial commit");
        put_test_part(&set_disks, bucket, object, &upload.upload_id, 1, &[0x42; 4096], 4096).await;
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
        pin_historical_unmarked_upload(&disk_stores, bucket, &upload_path).await;
        // Older peers consume staging metadata on the disks
        // whose rename succeeded while the remaining disks retain it.
        for directory in &temp_dirs[remaining..] {
            tokio::fs::remove_file(
                directory
                    .path()
                    .join(RUSTFS_META_MULTIPART_BUCKET)
                    .join(&upload_path)
                    .join("xl.meta"),
            )
            .await
            .expect("consume staging metadata without deleting residual parts");
        }

        let result = set_disks
            .abort_multipart_upload(bucket, object, &upload.upload_id, &ObjectOptions::default())
            .await;
        if remaining == 2 {
            result.expect("read quorum identifies the upload; delete still requires write quorum");
            for directory in &temp_dirs {
                assert!(
                    !directory
                        .path()
                        .join(RUSTFS_META_MULTIPART_BUCKET)
                        .join(&upload_path)
                        .exists(),
                    "abort must reclaim staging on every available disk"
                );
            }
        } else {
            assert!(matches!(result, Err(StorageError::ErasureWriteQuorum)), "{result:?}");
            for directory in &temp_dirs {
                assert!(
                    directory
                        .path()
                        .join(RUSTFS_META_MULTIPART_BUCKET)
                        .join(&upload_path)
                        .exists(),
                    "metadata below read quorum must not authorize deletion"
                );
            }
        }
    }
}

#[tokio::test]
async fn abort_enforces_delete_write_quorum_boundary() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-abort-delete-quorum";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let quorum_upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");

    pin_historical_unmarked_upload(
        &disk_stores,
        bucket,
        &SetDisks::get_upload_id_dir(bucket, object, &quorum_upload.upload_id),
    )
    .await;
    let saved_disks = {
        let mut disks = set_disks.disks.write().await;
        let saved = disks.clone();
        disks[3] = None;
        saved
    };
    set_disks
        .abort_multipart_upload(bucket, object, &quorum_upload.upload_id, &ObjectOptions::default())
        .await
        .expect("abort should succeed at the exact delete write quorum");
    *set_disks.disks.write().await = saved_disks;
    assert!(matches!(
        set_disks
            .check_upload_id_exists(bucket, object, &quorum_upload.upload_id, false)
            .await,
        Err(StorageError::InvalidUploadID(..))
    ));

    let below_quorum_upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("second multipart upload should be created");
    pin_historical_unmarked_upload(
        &disk_stores,
        bucket,
        &SetDisks::get_upload_id_dir(bucket, object, &below_quorum_upload.upload_id),
    )
    .await;
    let saved_disks = {
        let mut disks = set_disks.disks.write().await;
        let saved = disks.clone();
        disks[2] = None;
        disks[3] = None;
        saved
    };
    let err = set_disks
        .abort_multipart_upload(bucket, object, &below_quorum_upload.upload_id, &ObjectOptions::default())
        .await
        .expect_err("abort must report a delete below write quorum");
    assert!(matches!(err, StorageError::ErasureWriteQuorum));

    *set_disks.disks.write().await = saved_disks;
    set_disks
        .check_upload_id_exists(bucket, object, &below_quorum_upload.upload_id, false)
        .await
        .expect("failed abort must leave quorum-visible staging on the restored disks");
}

#[tokio::test]
async fn late_native_complete_does_not_recreate_retired_staging() {
    use tokio::io::AsyncReadExt as _;

    for size in [0, 8 * 1024 * 1024] {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "multipart-late-native";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, parts) =
            stage_upload_with_create_opts(&set, bucket, object, &vec![0x62; size], &ObjectOptions::default()).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        set.clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &ObjectOptions::default())
            .await
            .expect("publish the old upload and reclaim its staging");
        let current = set.get_disks_internal().await;
        let (mut metadata, errors) = SetDisks::read_all_fileinfo(&current, bucket, bucket, object, "", true, false, false)
            .await
            .expect("capture valid completed metadata for a delayed native request");
        assert!(errors.iter().all(Option::is_none));
        if size > 0 {
            for info in &mut metadata {
                assert!(!info.inline_data(), "the large multipart fixture must use external shards");
                // ReadVersion can materialize an empty read-side buffer;
                // native RenameData carries no data for external shards.
                info.data = None;
            }
        }
        assert_eq!(metadata[0].data.is_none() && metadata[0].size > 0, size > 0);
        assert!(
            dirs.iter()
                .all(|dir| !dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists())
        );
        let fresh = vec![0x41; 4096];
        set.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(fresh.clone()),
            &ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("publish a newer object before stale native work arrives");
        let other = set
            .new_multipart_upload(bucket, "unrelated-upload", &ObjectOptions::default())
            .await
            .expect("keep the multipart volume alive with another upload");
        let other_path = SetDisks::get_upload_id_dir(bucket, "unrelated-upload", &other.upload_id);
        assert!(
            dirs.iter()
                .all(|dir| dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&other_path).exists())
        );
        for (index, disk) in current.iter().enumerate() {
            let refused = disk
                .as_ref()
                .expect("online fixture disk")
                .rename_data(RUSTFS_META_MULTIPART_BUCKET, &path, metadata[index].clone(), bucket, object)
                .await;
            assert!(matches!(refused, Err(DiskError::FileNotFound)), "{refused:?}");
            assert!(
                !dirs[index].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists(),
                "missing multipart authority must not recreate an upload root, bytes={size}, disk={index}"
            );
        }
        assert!(
            dirs.iter()
                .all(|dir| dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&other_path).exists())
        );
        set.abort_multipart_upload(bucket, "unrelated-upload", &other.upload_id, &ObjectOptions::default())
            .await
            .expect("the unrelated upload remains independently abortable");
        let mut reader = set
            .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("the newer object remains readable after stale work");
        let mut actual = Vec::new();
        reader
            .stream
            .read_to_end(&mut actual)
            .await
            .expect("read the complete newer object");
        assert_eq!(actual, fresh);
    }
}

#[tokio::test]
async fn legacy_partial_abort_retry_preserves_surviving_authority_below_metadata_quorum() {
    use tokio::io::AsyncReadExt as _;

    for (disk_count, parity) in [(4, 2), (16, 4)] {
        for with_recovery_authority in [false, true] {
            let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity(disk_count, 0, parity).await;
            let bucket = "multipart-partial-abort-retry";
            let object = "object";
            make_bucket_on_all(&disks, bucket).await;
            let previous_body = vec![0x41; 4096];
            set.put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(previous_body.clone()),
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed an unrelated committed object");
            let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x62; 4096], &ObjectOptions::default()).await;
            let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
            // Model the historical schema before any native reservation.
            // Current Complete would upgrade it and test another protocol.
            pin_historical_unmarked_upload(&disks, bucket, &path).await;
            let mut original_metadata = Vec::new();
            for disk in &disks {
                original_metadata.push(
                    disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/{STORAGE_FORMAT_FILE}"))
                        .await
                        .expect("capture upload identity before any deletion"),
                );
            }
            let available = set.default_write_quorum() - 1;
            if with_recovery_authority {
                // Preserve the real original inode in the old coordinator's
                // recovery location; this does not claim a new Complete ran.
                for dir in &dirs[..available] {
                    let root = dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
                    tokio::fs::create_dir(root.join(MULTIPART_RECOVERY_DIR))
                        .await
                        .expect("historical recovery directory");
                    tokio::fs::rename(
                        root.join(STORAGE_FORMAT_FILE),
                        root.join(MULTIPART_RECOVERY_DIR).join(STORAGE_FORMAT_FILE),
                    )
                    .await
                    .expect("atomically move original historical authority");
                }
            }
            let mut primary_count = 0;
            let mut recovery_count = 0;
            for (index, dir) in dirs.iter().enumerate() {
                let root = dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
                let mut pending = vec![root.clone()];
                while let Some(directory) = pending.pop() {
                    for entry in std::fs::read_dir(directory).expect("enumerate the genuine historical source") {
                        let entry = entry.expect("historical source entry");
                        assert!(
                            !entry.file_name().to_string_lossy().starts_with(".mpu-"),
                            "legacy authority cannot inherit any native private control record"
                        );
                        if entry.file_type().expect("historical entry type").is_dir() {
                            pending.push(entry.path());
                        }
                    }
                }
                let primary = root.join(STORAGE_FORMAT_FILE);
                let recovery = root.join(MULTIPART_RECOVERY_DIR).join(STORAGE_FORMAT_FILE);
                assert_ne!(primary.exists(), recovery.exists(), "each physical disk owns exactly one original");
                let observed_path = if with_recovery_authority && index < available {
                    let missing = disks[index]
                        .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
                        .await;
                    assert!(
                        matches!(missing, Err(DiskError::FileNotFound)),
                        "the actual Abort metadata read must observe the consumed primary: {missing:?}"
                    );
                    format!("{path}/{MULTIPART_RECOVERY_DIR}")
                } else {
                    path.clone()
                };
                let observed = disks[index]
                    .read_version("", RUSTFS_META_MULTIPART_BUCKET, &observed_path, "", &ReadOptions::default())
                    .await
                    .expect("actual Abort metadata path reads the retained historical authority");
                assert!(!recognized_native_source_controls(&observed).expect("strict historical authority schema"));
                primary_count += usize::from(primary.exists());
                recovery_count += usize::from(recovery.exists());
                let raw = tokio::fs::read(if primary.exists() { &primary } else { &recovery })
                    .await
                    .expect("read the actual per-disk historical authority");
                assert_eq!(
                    raw.as_slice(),
                    original_metadata[index].as_ref(),
                    "authority must retain its original bytes"
                );
            }
            assert_eq!(recovery_count, if with_recovery_authority { available } else { 0 });
            assert_eq!(primary_count + recovery_count, disk_count);
            let original_disks = {
                let mut current = set.disks.write().await;
                let original = current.clone();
                for disk in &mut current[available..] {
                    *disk = None;
                }
                original
            };
            let first_abort = set
                .abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
                .await;
            *set.disks.write().await = original_disks;
            assert!(matches!(first_abort, Err(StorageError::ErasureWriteQuorum)), "{first_abort:?}");
            for (index, dir) in dirs.iter().enumerate() {
                assert_eq!(
                    dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists(),
                    index >= available,
                    "the rejected Abort must really have deleted exactly its available disk roots"
                );
            }
            let retried = set
                .abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
                .await;
            if disk_count == 4 {
                retried.expect("two surviving identities still reach EC:2 metadata read quorum");
                assert!(
                    dirs.iter()
                        .all(|dir| !dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists())
                );
            } else {
                assert!(
                    matches!(retried, Err(StorageError::ErasureWriteQuorum)),
                    "five surviving identities are uncertain authority, not a missing upload: {retried:?}"
                );
                for (index, disk) in disks.iter().enumerate().skip(available) {
                    let retained = match disk
                        .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/{STORAGE_FORMAT_FILE}"))
                        .await
                    {
                        Ok(metadata) => metadata,
                        Err(DiskError::FileNotFound) => disk
                            .read_all(
                                RUSTFS_META_MULTIPART_BUCKET,
                                &format!("{path}/{MULTIPART_RECOVERY_DIR}/{STORAGE_FORMAT_FILE}"),
                            )
                            .await
                            .expect("a refused retry must retain recovery authority"),
                        Err(error) => panic!("read surviving authority: {error}"),
                    };
                    assert_eq!(retained, original_metadata[index]);
                    assert!(dirs[index].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).exists());
                }
            }
            let missing = base64_simd::URL_SAFE_NO_PAD.encode_to_string(b"deployment.absent-upload");
            assert!(matches!(
                set.abort_multipart_upload(bucket, object, &missing, &ObjectOptions::default())
                    .await,
                Err(StorageError::InvalidUploadID(..))
            ));
            let mut reader = set
                .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("neither Abort may delete the unrelated committed object");
            let mut actual = Vec::new();
            reader
                .stream
                .read_to_end(&mut actual)
                .await
                .expect("read the complete previous object");
            assert_eq!(actual, previous_body);
        }
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn complete_revalidates_layout_candidate_after_upload_lock() {
    temp_env::async_with_vars([(crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true"))], async {
        let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
        let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
        let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
        let bucket = "multipart-layout-recheck-bucket";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;
        let create_opts = ObjectOptions {
            user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]),
            ..Default::default()
        };
        let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &[0x42; 4096], &create_opts).await;
        let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
        signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path.clone()));
        let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
        let holder = set_disks
            .new_ns_lock(RUSTFS_META_MULTIPART_BUCKET, &upload_id_path)
            .await
            .expect("upload namespace lock should be created")
            .get_write_lock(Duration::from_secs(5))
            .await
            .expect("test should hold the upload commit lock");
        signaling.wait_for_attempts(1).await;

        let complete_store = set_disks.clone();
        let complete_upload_id = upload_id.clone();
        let complete = tokio::spawn(async move {
            complete_store
                .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
                .await
        });
        signaling.wait_for_attempts(2).await;

        let disks = set_disks.disks.read().await.clone();
        let (fi, mut files_metas) = set_disks
            .check_upload_id_exists(bucket, object, &upload_id, true)
            .await
            .expect("staged upload metadata should be readable");
        for meta in &mut files_metas {
            rustfs_utils::http::metadata_compat::remove_str(
                &mut meta.metadata,
                crate::object_api::ENCRYPTED_PART_LAYOUT_CANDIDATE_SUFFIX,
            );
        }
        let (disks, files_metas) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&disks, &files_metas, &fi);
        SetDisks::write_unique_file_info(
            &disks,
            bucket,
            RUSTFS_META_MULTIPART_BUCKET,
            &upload_id_path,
            &files_metas,
            fi.write_quorum(set_disks.default_write_quorum()),
        )
        .await
        .expect("staged candidate should be removed while completion waits");
        drop(holder);

        let completed = tokio::time::timeout(Duration::from_secs(10), complete)
            .await
            .expect("completion should finish")
            .expect("completion task should not panic")
            .expect("completion should safely fall back without a candidate");
        assert_eq!(
            rustfs_utils::http::get_consistent_str(
                &completed.user_defined,
                crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX
            ),
            None
        );
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn complete_holds_object_then_upload_lock_through_commit() {
    temp_env::async_with_vars(
        [
            (crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true")),
            (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("60")),
        ],
        async {
            let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
            let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
            let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
            let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
            let bucket = "multipart-layout-lock-order-bucket";
            let object = "object";
            make_bucket_on_all(&disk_stores, bucket).await;
            let create_opts = ObjectOptions {
                user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]),
                ..Default::default()
            };
            let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &[0x43; 4096], &create_opts).await;
            let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
            let upload_resource = rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path);
            let object_resource = rustfs_lock::ObjectKey::new(bucket, object);
            signaling.set_target(upload_resource.clone());
            signaling.clear_observed();
            let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
            let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterRename);

            let complete_store = set_disks.clone();
            let complete_upload_id = upload_id.clone();
            let complete = tokio::spawn(async move {
                complete_store
                    .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
                    .await
            });
            barrier.wait_until_paused().await;

            let observed = signaling.observed();
            let object_position = observed
                .iter()
                .position(|resource| resource == &object_resource)
                .expect("completion should acquire the object lock");
            let upload_position = observed
                .iter()
                .position(|resource| resource == &upload_resource)
                .expect("completion should acquire the upload lock");
            assert!(object_position < upload_position, "completion must acquire object before upload");

            let abort_store = set_disks.clone();
            let abort_upload_id = upload_id.clone();
            let abort = tokio::spawn(async move {
                abort_store
                    .abort_multipart_upload(bucket, object, &abort_upload_id, &ObjectOptions::default())
                    .await
            });
            signaling.wait_for_attempts(2).await;
            tokio::task::yield_now().await;
            assert!(!abort.is_finished(), "abort must wait until completion releases the upload lock");

            let list_store = set_disks.clone();
            let list_upload_id = upload_id.clone();
            let list = tokio::spawn(async move {
                list_store
                    .list_object_parts(bucket, object, &list_upload_id, None, MAX_PARTS_COUNT, &ObjectOptions::default())
                    .await
            });
            signaling.wait_for_attempts(3).await;
            tokio::task::yield_now().await;
            assert!(!list.is_finished(), "ListParts must wait until completion releases the upload lock");

            barrier.release();
            complete
                .await
                .expect("completion task should not panic")
                .expect("completion should commit after the barrier is released");
            let abort_err = abort
                .await
                .expect("abort task should not panic")
                .expect_err("the committed upload should no longer exist when abort acquires the lock");
            assert!(
                matches!(abort_err, StorageError::InvalidUploadID(..)),
                "abort should return InvalidUploadID after completion, got {abort_err:?}"
            );
            let list_err = list
                .await
                .expect("ListParts task should not panic")
                .expect_err("the committed upload should no longer exist when ListParts acquires the lock");
            assert!(
                matches!(list_err, StorageError::InvalidUploadID(..)),
                "ListParts should return InvalidUploadID after completion, got {list_err:?}"
            );
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn borrowed_complete_keeps_namespace_owner_after_caller_cancel() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-borrowed-cancel";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let (upload_id, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x53; 4096], &ObjectOptions::default()).await;
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterRename);
    let writer = Arc::clone(&set);
    let complete = tokio::spawn(async move {
        let outer_guard = crate::object_api::WriteCommitGuard::acquire(
            &writer.new_ns_lock(bucket, object).await.expect("namespace wrapper"),
            get_lock_acquire_timeout(),
        )
        .await
        .expect("outer MPU namespace guard");
        let mut opts = ObjectOptions::default();
        opts.add_write_commit_guard(&outer_guard);
        writer
            .complete_multipart_upload(bucket, object, &upload_id, parts, &opts)
            .await
    });
    tokio::time::timeout(Duration::from_secs(30), barrier.wait_until_paused())
        .await
        .expect("borrowed completion reaches committed cleanup");
    complete.abort();
    assert!(complete.await.expect_err("completion caller canceled").is_cancelled());
    let mut probe = Box::pin(set.acquire_write_lock_diag("borrowed_complete_probe", bucket, object));
    assert!(
        futures::poll!(probe.as_mut()).is_pending(),
        "borrowed completion retains the real outer namespace owner"
    );
    barrier.release();
    drop(
        tokio::time::timeout(Duration::from_secs(30), probe)
            .await
            .expect("completion owner finishes cleanup")
            .expect("next writer obtains namespace"),
    );
    let info = set
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("borrowed MPU result remains readable");
    assert_eq!(info.size, 4096);
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn cancelled_complete_keeps_upload_lock_through_tail_cleanup() {
    temp_env::async_with_vars(
        [
            (crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true")),
            (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("60")),
        ],
        async {
            let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
            let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
            let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
            let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
            let bucket = "multipart-cancelled-tail-lock-bucket";
            let object = "object";
            make_bucket_on_all(&disk_stores, bucket).await;
            let (upload_id, parts) =
                stage_upload_with_create_opts(&set_disks, bucket, object, &[0x53; 4096], &ObjectOptions::default()).await;
            let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
            signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path));
            signaling.clear_observed();
            let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
            let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterRename);

            let complete_store = set_disks.clone();
            let complete_upload_id = upload_id.clone();
            let complete = tokio::spawn(async move {
                complete_store
                    .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
                    .await
            });
            barrier.wait_until_paused().await;

            let abort_store = set_disks.clone();
            let abort_upload_id = upload_id.clone();
            let abort = tokio::spawn(async move {
                abort_store
                    .abort_multipart_upload(bucket, object, &abort_upload_id, &ObjectOptions::default())
                    .await
            });
            signaling.wait_for_attempts(2).await;
            tokio::task::yield_now().await;
            assert!(!abort.is_finished(), "abort must wait while completion tail owns the upload lock");

            complete.abort();
            assert!(
                complete
                    .await
                    .expect_err("the completion request should be cancellable while the tail is paused")
                    .is_cancelled()
            );
            tokio::task::yield_now().await;
            assert!(!abort.is_finished(), "cancelling the completion waiter must not release the upload lock");

            barrier.release();
            let abort_err = abort
                .await
                .expect("abort task should not panic")
                .expect_err("the committed upload should no longer exist when abort acquires the lock");
            assert!(
                matches!(abort_err, StorageError::InvalidUploadID(..)),
                "abort should return InvalidUploadID after the detached completion tail, got {abort_err:?}"
            );
        },
    )
    .await;
}

#[tokio::test]
#[serial(capacity_dirty_scope)]
async fn complete_multipart_advances_namespace_generation_after_commit() {
    let (dirs, disks, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-namespace-commit";
    let object = "completed-object";
    let body = vec![0x65; 4096];
    make_bucket_on_all(&disks, bucket).await;
    let before = set_disks.ctx.namespace_commit_generation();
    let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &body, &ObjectOptions::default()).await;
    assert_eq!(set_disks.ctx.namespace_commit_generation(), before, "staging is not publication");
    assert!(!set_disks.ctx.namespace_commits_pending());
    tokio::time::timeout(
        Duration::from_secs(10),
        set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &ObjectOptions::default()),
    )
    .await
    .expect("completion must finish")
    .expect("the four real shards must commit");
    let mut reader = tokio::time::timeout(
        Duration::from_secs(5),
        set_disks.get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default()),
    )
    .await
    .expect("GET after completion must finish")
    .expect("a successful completion must be immediately readable");
    let mut actual = Vec::new();
    tokio::time::timeout(Duration::from_secs(5), reader.stream.read_to_end(&mut actual))
        .await
        .expect("the completed body stream must finish")
        .expect("read completed body");
    assert_eq!(actual, body);
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    for dir in &dirs {
        assert!(!dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_path).exists());
    }
    assert!(matches!(
        set_disks.check_upload_id_exists(bucket, object, &upload_id, false).await,
        Err(StorageError::InvalidUploadID(..))
    ));
    assert!(!set_disks.ctx.namespace_commits_pending());
    assert_eq!(
        set_disks.ctx.namespace_commit_generation(),
        before + 2,
        "one completed MPU must invalidate snapshots at namespace admission and physical retirement"
    );
}

#[cfg(not(windows))]
async fn assert_complete_multipart_physical_namespace_owner(undo: bool) {
    use rustfs_lock::LockManager as _;

    use crate::disk::os::{self, prepared_publication_test_hooks as hooks};
    use crate::set_disk::core::io_primitives::rename_fault_injection;
    use futures::FutureExt;

    temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, Some("60"))], async {
        let (dirs, disks, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-physical-namespace";
        let object = if undo { "undo-tail" } else { "publication-tail" };
        let old_body = vec![0x41; 1024];
        let new_body = vec![0x62; 4096];
        make_bucket_on_all(&disks, bucket).await;
        let old = set_disks
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(old_body.clone()),
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..Default::default()
                },
            )
            .await
            .expect("seed a real readable old version");
        let old_etag = old.etag.expect("the committed old object must have an ETag");
        let before = set_disks.ctx.namespace_commit_generation();
        assert!(!set_disks.ctx.namespace_commits_pending());
        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, object, &new_body, &ObjectOptions::default()).await;
        let new_etag = get_complete_multipart_md5(&parts);
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
        for dir in &dirs {
            assert!(dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_path).exists());
        }
        assert_eq!(set_disks.ctx.namespace_commit_generation(), before);
        let _fault = undo.then(|| rename_fault_injection::fail_rename_on(object, &[2, 3]));
        let stage = hooks::Stage::PreparedRename;
        let (entered_tx, mut entered_rx) = tokio::sync::mpsc::unbounded_channel();
        let mut hooks = Vec::new();
        let mut restore_hooks = Vec::new();
        let mut releases = Vec::new();
        let mut mutation_paths = Vec::new();
        for (index, disk) in disks.iter().enumerate() {
            let disk::Disk::Local(local) = disk.as_ref() else {
                panic!("physical MPU fixture requires local disks");
            };
            let destination = local
                .get_disk()
                .get_object_path_for_io(bucket, object)
                .expect("leased IO path");
            let entered_tx = entered_tx.clone();
            let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
            let pause = move || {
                let _ = entered_tx.send(index);
                // Dropping senders releases every syscall on assertion failure, too.
                let _ = release_rx.recv();
            };
            if undo {
                let restore_hook = Arc::new(std::sync::Mutex::new(None));
                let installed_restore = restore_hook.clone();
                let restore_path = destination.join(STORAGE_FORMAT_FILE);
                // The first prepared rename is the real new publication.
                // Install the pause from that callback so only the later
                // exact-target backup restore can signal physical Undo.
                hooks.push(hooks::install_at(stage, &destination.join(STORAGE_FORMAT_FILE), move || {
                    let guard = hooks::install_at(stage, &restore_path, pause);
                    *installed_restore.lock().expect("restore hook ownership") = Some(guard);
                }));
                restore_hooks.push(restore_hook);
            } else {
                hooks.push(hooks::install_at(stage, &destination.join(STORAGE_FORMAT_FILE), pause));
            }
            releases.push(release_tx);
            // Native publication and exact-target Undo both serialize the
            // logical object directory. The hooked syscall publishes xl.meta.
            mutation_paths.push(
                local
                    .get_disk()
                    .get_object_path(bucket, object)
                    .expect("logical mutation key"),
            );
        }
        drop(entered_tx);
        let complete_set = set_disks.clone();
        let complete_upload = upload_id.clone();
        let mut complete = tokio::spawn(async move {
            complete_set
                .complete_multipart_upload(bucket, object, &complete_upload, parts, &ObjectOptions::default())
                .await
        });
        let mut complete_joined = false;
        let mut observed_counts = None;
        let observations = std::panic::AssertUnwindSafe(async {
            let expected_publishers = if undo { 2 } else { 4 };
            let entered = tokio::time::timeout(Duration::from_secs(10), async {
                let mut entered = HashSet::new();
                while entered.len() < expected_publishers {
                    tokio::select! {
                        index = entered_rx.recv() => {
                            assert!(entered.insert(index.expect("physical publisher must signal entry")));
                        }
                        result = &mut complete => {
                            complete_joined = true;
                            panic!("completion returned before physical entry: {result:?}");
                        }
                    }
                }
                entered
            })
            .await
            .expect("all expected physical metadata operations must enter");
            let pending_at_entry = set_disks.ctx.namespace_commits_pending();
            let generation_at_entry = set_disks.ctx.namespace_commit_generation();
            for &index in &entered {
                let metadata = tokio::time::timeout(
                    Duration::from_secs(5),
                    disks[index].read_version("", bucket, object, "", &ReadOptions::default()),
                )
                .await
                .expect("metadata observation must finish while publication is paused")
                .expect("metadata before the paused physical action must be readable");
                assert_eq!(
                    metadata.metadata.get("etag"),
                    Some(if undo { &new_etag } else { &old_etag }),
                    "undo must follow actual publication; prepared rename must precede publication"
                );
            }

            // The entry signals run inside the real blocking closures, after each
            // wrapper installed its normal deadline. No quota/external guard disables it.
            tokio::time::pause();
            tokio::time::advance(Duration::from_secs(61)).await;
            tokio::time::resume();
            let joined = tokio::time::timeout(Duration::from_secs(5), &mut complete).await;
            complete_joined = joined.is_ok();
            let result = joined
                .expect("ordinary MPU disk/undo deadlines must still return before physical drain")
                .expect("completion task must not panic");
            assert!(result.is_err(), "a timed-out or two-shard commit cannot acknowledge success");
            let pending_after_timeout = set_disks.ctx.namespace_commits_pending();
            let generation_after_timeout = set_disks.ctx.namespace_commit_generation();
            observed_counts = Some((pending_at_entry, generation_at_entry, pending_after_timeout, generation_after_timeout));
            let manager = set_disks.local_lock_manager_for_test();
            for key in [
                rustfs_lock::ObjectKey::new(bucket, object),
                rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_path.clone()),
            ] {
                let info = manager
                    .get_lock_info(&key)
                    .expect("physical tail must retain the original logical namespace lease");
                assert!(matches!(info.mode, rustfs_lock::LockMode::Exclusive));
            }
            for &index in &entered {
                assert!(
                    os::acquire_rename_data_mutation_lease(&disks[index].path(), bucket, &mutation_paths[index])
                        .now_or_never()
                        .is_none(),
                    "timed-out physical work must still own its object serialization"
                );
            }
            for dir in &dirs {
                assert!(
                    dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_path).exists(),
                    "failed completion must not clean the upload staging"
                );
            }
        })
        .catch_unwind()
        .await;

        // Release even after a failed observation, then finish dispatch before
        // draining every physical key. No per-disk assertion may skip a later drain.
        drop(releases);
        drop(hooks);
        drop(restore_hooks);
        let coordinator_drained = complete_joined || tokio::time::timeout(Duration::from_secs(10), &mut complete).await.is_ok();
        if !coordinator_drained {
            complete.abort();
            let _ = tokio::time::timeout(Duration::from_secs(5), &mut complete).await;
        }
        let drains = futures::future::join_all(disks.iter().zip(&mutation_paths).map(|(disk, destination)| async move {
            tokio::time::timeout(
                Duration::from_secs(5),
                os::acquire_rename_data_mutation_lease(&disk.path(), bucket, destination),
            )
            .await
            .map(drop)
        }))
        .await;
        let owner_drained = tokio::time::timeout(Duration::from_secs(5), async {
            while set_disks.ctx.namespace_commits_pending() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let physical_drained = drains.iter().all(|drain| drain.is_ok());
        if !coordinator_drained || !physical_drained || owner_drained.is_err() {
            // A bounded cleanup failure cannot justify deleting roots that a
            // detached executor might still use. Keep them for diagnosis.
            let retained = dirs.into_iter().map(TempDir::keep).collect::<Vec<_>>();
            eprintln!(
                "MPU cleanup incomplete: coordinator={coordinator_drained}, physical={physical_drained}, retained={retained:?}"
            );
            if let Err(panic) = observations {
                std::panic::resume_unwind(panic);
            }
            panic!(
                "MPU cleanup did not drain: coordinator={coordinator_drained}, physical={physical_drained}, retained={retained:?}"
            );
        }
        if let Err(panic) = observations {
            std::panic::resume_unwind(panic);
        }
        // Preserve the original drain checks after collecting every result.
        for drained in drains {
            drained.expect("released physical MPU work must drain");
        }
        owner_drained.expect("physical retirement must finish its namespace counter decrement");
        drop(
            tokio::time::timeout(
                Duration::from_secs(5),
                set_disks.acquire_write_lock_diag(
                    "physical_mpu_upload_owner_drained",
                    RUSTFS_META_MULTIPART_BUCKET,
                    &upload_path,
                ),
            )
            .await
            .expect("released physical work must release its upload namespace lease")
            .expect("the upload namespace lease must become acquirable"),
        );
        for disk in &disks {
            let metadata = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("all disks must expose the expected final metadata");
            assert_eq!(metadata.metadata.get("etag"), Some(if undo { &old_etag } else { &new_etag }));
        }
        let (pending_at_entry, generation_at_entry, pending_after_timeout, generation_after_timeout) =
            observed_counts.expect("successful observations must record namespace counters");
        let mut reader = tokio::time::timeout(
            Duration::from_secs(5),
            set_disks.get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default()),
        )
        .await
        .expect("GET after physical drain must finish")
        .expect("the real final object must be readable");
        let mut actual = Vec::new();
        tokio::time::timeout(Duration::from_secs(5), reader.stream.read_to_end(&mut actual))
            .await
            .expect("the final object stream must finish")
            .expect("read final object bytes");
        assert_eq!(actual, if undo { old_body } else { new_body });
        assert!(
            pending_at_entry && pending_after_timeout,
            "physical MPU work outlived namespace accounting: undo={undo}"
        );
        assert_eq!(generation_at_entry, before + 1);
        assert_eq!(
            generation_after_timeout, generation_at_entry,
            "the blocked physical owner cannot retire early"
        );
        assert_eq!(set_disks.ctx.namespace_commit_generation(), before + 2);
        assert!(!set_disks.ctx.namespace_commits_pending());
    })
    .await;
}

#[cfg(not(windows))]
#[tokio::test]
#[serial]
async fn complete_multipart_quorum_success_releases_logical_guards_before_physical_tail() {
    use crate::disk::os::{self, prepared_publication_test_hooks as hooks};
    use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};
    use futures::FutureExt as _;
    use rustfs_concurrency::adaptive::AdaptiveAdmission;
    use rustfs_lock::LockManager as _;
    use std::num::NonZeroU16;

    async fn cleanup_idle(local: &crate::disk::disk_store::LocalDiskWrapper) {
        loop {
            if local.metrics_snapshot().total_waiting == 0 {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn cleanup_active(local: &crate::disk::disk_store::LocalDiskWrapper, operation: &str, prior_calls: u64) {
        loop {
            let metrics = local.metrics_snapshot();
            if metrics.api_calls.get(operation).copied().unwrap_or(0) > prior_calls && metrics.total_waiting > 0 {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    async fn cleanup_finished(
        local: &crate::disk::disk_store::LocalDiskWrapper,
        scope: &crate::disk::disk_store::ScopedMultipartCleanupCompletions,
        operation: &str,
        prior_completions: u64,
    ) {
        loop {
            if scope.completed(operation) > prior_completions && local.metrics_snapshot().total_waiting == 0 {
                return;
            }
            tokio::task::yield_now().await;
        }
    }

    // Real disk callbacks and health probes must share wall-clock deadlines.
    // Advancing Tokio time can expire unrelated healthy-drive probes.
    temp_env::async_with_vars([(rustfs_config::ENV_DRIVE_MAX_TIMEOUT_DURATION, None::<&str>)], async {
        let (dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "mpu-quorum-success-physical";
        let object = "quorum-success-with-one-physical-tail";
        let copy_object = "copy-after-quorum-success";
        store.make_bucket(bucket, &MakeBucketOptions::default()).await.expect("real S3 bucket metadata");
        let set = store.pools[0].disk_set[0].clone();
        let disks = set.disk_inventory().await.into_iter().map(|disk| disk.expect("four real disks")).collect::<Vec<_>>();
        let body = vec![0x71; 1 << 20];
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &body, &ObjectOptions::default()).await;
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let (staged, _) = set.check_upload_id_exists(bucket, object, &upload, true).await.expect("real staged source");
        let source_directory = staged.data_dir.expect("real upload data directory");
        let mut source_shards = Vec::new();
        for disk in &disks {
            source_shards.push(
                disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{upload_path}/{source_directory}/part.1"))
                    .await
                    .expect("snapshot acknowledged physical shard"),
            );
        }
        let healthy_cleanup_scopes = disks[..3].iter().map(|disk| {
            let disk::Disk::Local(local) = disk.as_ref() else { panic!("actual healthy local backend") };
            local.observe_multipart_cleanup_for_test(&upload_path)
        }).collect::<Vec<_>>();
        let disk::Disk::Local(paused_local) = disks[3].as_ref() else { panic!("actual local physical tail") };
        // Fault only the held leg; healthy disks keep their normal I/O budgets.
        let _paused_timeout = paused_local.override_operation_timeout_for_test(Duration::from_secs(2));
        let io_target = paused_local.get_disk().get_object_path_for_io(bucket, object).expect("real IO target");
        let mutation_key = paused_local.get_disk().get_object_path(bucket, object).expect("logical native mutation key");
        let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let hook = hooks::install_at(hooks::Stage::PreparedRename, &io_target.join(STORAGE_FORMAT_FILE), move || {
            let _ = entered_tx.send(());
            let _ = release_rx.recv();
        });
        let mut after_publication = Some(MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterObjectPublication));
        let mut after_cleanup = None;
        let tasks = crate::set_disk::core::io_primitives::rename_fanout_barrier::observe_tasks(object);
        let resources = AdaptiveAdmission::new(NonZeroU16::new(1).expect("one actual resource unit"), 1);
        let unit = resources.acquire().await;
        let complete_set = set.clone();
        let complete_upload = upload.clone();
        let complete_parts = parts.clone();
        // Move the unique admitted permit into the operation. The test
        // retains no clone that could make the post-response oracle pass.
        let mut complete = tokio::spawn(crate::disk::with_background_resource_unit(unit, async move {
            complete_set.complete_multipart_upload(bucket, object, &complete_upload, complete_parts, &ObjectOptions::default()).await
        }));
        let mut joined = false;
        let mut committed = None;
        let observations = std::panic::AssertUnwindSafe(async {
            tokio::time::timeout(Duration::from_secs(10), entered_rx).await.expect("real fourth publication syscall must start").expect("physical hook");
            tokio::time::timeout(Duration::from_secs(30), async {
                loop {
                    let mut published = 0;
                    for disk in &disks[..3] {
                        if let Ok(fi) = disk.read_version("", bucket, object, "", &ReadOptions::default()).await {
                            published += usize::from(completed_multipart_upload_matches(
                                &fi.metadata, &fi.parts, fi.deleted, &upload, &parts, bucket, object,
                            ).expect("actual completion identity"));
                        }
                    }
                    // The fourth native syscall is held by release_rx even if
                    // its deadline has already retired the async wrapper.
                    if published == 3 { break; }
                    tokio::task::yield_now().await;
                }
            }).await.expect("three real native publication legs must succeed while the fourth syscall remains paused");
            after_publication.as_ref().expect("publication barrier").wait_until_paused().await;
            // Quorum has been validated and the parent released its object
            // guard. The successful physical tail cannot retain a clone.
            drop(tokio::time::timeout(Duration::from_secs(5), set.acquire_write_lock_diag("mpu_quorum_success_object_probe", bucket, object))
                .await.expect("native quorum success releases the global object lock before physical retirement")
                .expect("actual object probe"));
            // The barrier closes the prior phase. Waiting is an aggregate
            // gauge, so require its wrappers to retire before using zero as
            // the next phase's baseline. The paused syscall keeps its native
            // leases and resource independently of its expired wrapper.
            tokio::time::timeout(Duration::from_secs(5), cleanup_idle(paused_local))
                .await.unwrap_or_else(|err| {
                    let current = paused_local.metrics_snapshot();
                    panic!("publication wrappers must retire before part cleanup: {err}; phase=publication, calls={:?}, waiting={}", current.api_calls, current.total_waiting);
                });
            let metrics = paused_local.metrics_snapshot();
            let healthy_part_cleanup_baselines = healthy_cleanup_scopes.iter().map(|scope| scope.completed("delete_paths")).collect::<Vec<_>>();
            let old = after_publication.take().expect("publication barrier");
            old.release();
            drop(old);
            after_cleanup = Some(MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterRename));
            // Observe cleanup only after its actual wrapper is
            // active. A drive already rejected as faulty can skip that wait.
            let cleanup_waiting = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    () = after_cleanup.as_ref().expect("cleanup barrier").wait_until_paused() => false,
                    () = cleanup_active(paused_local, "delete_paths", metrics.api_calls.get("delete_paths").copied().unwrap_or(0)) => {
                        // Advance only the paused leg's deadline. Exact
                        // upload-scoped returns exclude old TMP cleanups
                        // and calls that are still waiting for admission.
                        for ((disk, scope), prior_completions) in disks[..3].iter().zip(&healthy_cleanup_scopes).zip(&healthy_part_cleanup_baselines) {
                            let disk::Disk::Local(local) = disk.as_ref() else { panic!("actual healthy local backend") };
                            cleanup_finished(local, scope, "delete_paths", *prior_completions).await;
                        }
                        true
                    },
                }
            }).await.unwrap_or_else(|err| {
                let current = paused_local.metrics_snapshot();
                panic!("actual part cleanup must start or reach its completed boundary: {err}; phase=part_cleanup, prior_calls={:?}, calls={:?}, waiting={}", metrics.api_calls, current.api_calls, current.total_waiting);
            });
            if cleanup_waiting {
                after_cleanup.as_ref().expect("cleanup barrier").wait_until_paused().await;
            }
            tokio::time::timeout(Duration::from_secs(5), cleanup_idle(paused_local))
                .await.unwrap_or_else(|err| {
                    let current = paused_local.metrics_snapshot();
                    panic!("part cleanup wrappers must retire before root cleanup: {err}; phase=part_cleanup_finished, calls={:?}, waiting={}", current.api_calls, current.total_waiting);
                });
            let metrics = paused_local.metrics_snapshot();
            let healthy_root_cleanup_baselines = healthy_cleanup_scopes.iter().map(|scope| scope.completed("delete")).collect::<Vec<_>>();
            after_cleanup.take().expect("cleanup barrier").release();
            let root_waiting = tokio::time::timeout(Duration::from_secs(5), async {
                tokio::select! {
                    result = &mut complete => { joined = true; committed = Some(result.expect("completion task").expect("verified native write quorum must return success")); false },
                    () = cleanup_active(paused_local, "delete", metrics.api_calls.get("delete").copied().unwrap_or(0)) => {
                        for ((disk, scope), prior_completions) in disks[..3].iter().zip(&healthy_cleanup_scopes).zip(&healthy_root_cleanup_baselines) {
                            let disk::Disk::Local(local) = disk.as_ref() else { panic!("actual healthy local backend") };
                            cleanup_finished(local, scope, "delete", *prior_completions).await;
                        }
                        true
                    },
                }
            }).await.unwrap_or_else(|err| {
                let current = paused_local.metrics_snapshot();
                panic!("actual root cleanup must start or completion must return: {err}; phase=root_cleanup, prior_calls={:?}, calls={:?}, waiting={}", metrics.api_calls, current.api_calls, current.total_waiting);
            });
            if root_waiting {
                let result = tokio::time::timeout(Duration::from_secs(5), &mut complete).await.expect("bounded cleanup cannot negate committed write quorum");
                joined = true;
                committed = Some(result.expect("completion task").expect("three verified native ACKs acknowledge the object"));
            }
            assert_eq!(resources.snapshot().active, 1, "only actual physical ownership can retain the moved permit after Complete ends");
            assert!(set.ctx.namespace_commits_pending(), "the non-revocable physical counter cannot retire at HTTP success");
            assert!(os::acquire_rename_data_mutation_lease(&disks[3].path(), bucket, &mutation_key).now_or_never().is_none(), "the actual physical target directory remains serialized");
            for key in [rustfs_lock::ObjectKey::new(bucket, object), rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_path.clone())] {
                assert!(set.local_lock_manager_for_test().get_lock_info(&key).is_none(), "success cannot leave a physical clone of a global logical guard");
            }
            drop(tokio::time::timeout(Duration::from_secs(5), set.acquire_write_lock_diag("mpu_quorum_success_upload_probe", RUSTFS_META_MULTIPART_BUCKET, &upload_path))
                .await.expect("successful completion releases the global upload lock while its physical tail remains")
                .expect("actual upload probe"));
            let committed_get = tokio::time::timeout(Duration::from_secs(5), store.get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default()))
                .await.expect("GET cannot wait on the old successful logical owner");
            let mut reader = match committed_get {
                Ok(reader) => reader,
                Err(error) => {
                    let inventory = set.disk_inventory().await;
                    eprintln!("MPU committed GET failed before physical release: error={error:?}; tasks_running={}; inventory_present={:?}", tasks.running(), inventory.iter().map(Option::is_some).collect::<Vec<_>>());
                    for (slot, disk) in disks.iter().enumerate() {
                        let disk::Disk::Local(local) = disk.as_ref() else { panic!("actual local diagnostic backend") };
                        let metrics = local.metrics_snapshot();
                        let native = local.get_disk();
                        let metadata_path = native.get_object_path_for_io(bucket, object).expect("actual diagnostic target").join(STORAGE_FORMAT_FILE);
                        let physical_metadata = std::fs::symlink_metadata(&metadata_path)
                            .map(|metadata| (metadata.is_file(), metadata.len()))
                            .map_err(|error| error.kind());
                        // Failure-only direct observations diagnose the same
                        // original GET; they never retry or replace it.
                        let disk_id = tokio::time::timeout(Duration::from_secs(1), native.get_disk_id()).await;
                        let direct = tokio::time::timeout(Duration::from_secs(1), native.read_version("", bucket, object, "", &ReadOptions { read_data: true, ..Default::default() })).await;
                        let physical_layout = direct.map(|result| result.map(|fi| (fi.version_id, fi.data_dir, fi.deleted, fi.size, fi.parts.len(), fi.erasure.index, fi.erasure.distribution)));
                        eprintln!("MPU committed GET failure disk: slot={slot}; runtime={:?}; disk_id={disk_id:?}; metadata={physical_metadata:?}; layout={physical_layout:?}; calls={:?}; waiting={}; timeout_errors={}; availability_errors={}", disk.runtime_state(), metrics.api_calls, metrics.total_waiting, metrics.total_errors_timeout, metrics.total_errors_availability);
                    }
                    panic!("committed GET: {error:?}");
                }
            };
            let mut actual = Vec::new();
            reader.stream.read_to_end(&mut actual).await.expect("whole committed body");
            assert_eq!(actual, body);
            drop(reader);
            let reader = store.get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default()).await.expect("actual Copy source reader");
            let mut copy_info = reader.object_info.clone();
            let size = copy_info.get_actual_size().expect("actual source size");
            copy_info.put_object_reader = Some(PutObjReader::new(HashReader::from_stream(reader.stream, size, size, None, None, false).expect("actual Copy body stream")));
            tokio::time::timeout(Duration::from_secs(5), store.copy_object(bucket, object, bucket, copy_object, &mut copy_info, &ObjectOptions::default(), &ObjectOptions::default()))
                .await.expect("cross-key Copy cannot wait on the old successful logical owner")
                .unwrap_or_else(|error| {
                    let health = disks.iter().enumerate().map(|(slot, disk)| {
                        let disk::Disk::Local(local) = disk.as_ref() else { panic!("actual local Copy backend") };
                        let metrics = local.metrics_snapshot();
                        (slot, disk.runtime_state(), metrics.total_errors_timeout, metrics.total_errors_availability, metrics.total_waiting, metrics.api_calls)
                    }).collect::<Vec<_>>();
                    panic!("actual CopyObject: {error:?}; drive health (slot, state, timeouts, unavailable, waiting, calls): {health:?}");
                });
            drop(copy_info);
            let mut copied = store.get_object_reader(bucket, copy_object, None, HeaderMap::new(), &ObjectOptions::default()).await.expect("actual copied body");
            let mut actual = Vec::new();
            copied.stream.read_to_end(&mut actual).await.expect("whole actual copied body");
            assert_eq!(actual, body);
            assert_eq!(resources.snapshot().active, 1, "GET and Copy do not own the old operation's unique resource permit");
        }).catch_unwind().await;
        drop(release_tx);
        drop(hook);
        drop(after_publication.take());
        drop(after_cleanup.take());
        let coordinator_drained = joined || tokio::time::timeout(Duration::from_secs(10), &mut complete).await.is_ok();
        if !coordinator_drained { complete.abort(); let _ = complete.await; }
        let physical_drained = tokio::time::timeout(Duration::from_secs(10), os::acquire_rename_data_mutation_lease(&disks[3].path(), bucket, &mutation_key)).await.map(drop);
        let owners_drained = tokio::time::timeout(Duration::from_secs(10), async {
            while set.ctx.namespace_commits_pending() || resources.snapshot().active != 0 { tokio::task::yield_now().await; }
        }).await;
        if !coordinator_drained || physical_drained.is_err() || owners_drained.is_err() {
            let retained = dirs.into_iter().map(TempDir::keep).collect::<Vec<_>>();
            eprintln!("MPU quorum-success physical cleanup incomplete; retained={retained:?}");
            if let Err(panic) = observations { std::panic::resume_unwind(panic); }
            panic!("MPU quorum-success physical owners did not drain");
        }
        if let Err(panic) = observations { std::panic::resume_unwind(panic); }
        let committed = committed.expect("real quorum-success response");
        assert!(!committed.multipart_completion_replayed);
        for (slot, disk) in disks.iter().enumerate() {
            let disk::Disk::Local(local) = disk.as_ref() else { panic!("actual local publication backend") };
            // Expiring the real operation deadlines can leave the wrapper
            // faulty. Read the same native backend after its lease and
            // owners drain; health recovery is not this test's oracle.
            let native = local.get_disk();
            let fi = native.read_version("", bucket, object, "", &ReadOptions::default()).await.expect("all real physical publications retire");
            assert_eq!(fi.data_dir, committed.data_dir);
            assert_eq!(fi.erasure.distribution.get(slot), Some(&fi.erasure.index));
            assert_eq!(fi.metadata.get("etag"), committed.etag.as_ref());
            assert_eq!(native.read_all(bucket, &format!("{object}/{}/part.1", fi.data_dir.expect("real target DD"))).await.expect("final actual shard"), source_shards[slot]);
            let source_head = native.get_object_path_for_io(RUSTFS_META_MULTIPART_BUCKET, &upload_path)
                .expect("actual canonical source scope").join(STORAGE_FORMAT_FILE);
            assert_eq!(tokio::fs::symlink_metadata(source_head).await.expect_err("retired publication cannot resurrect its source head").kind(), std::io::ErrorKind::NotFound);
        }
    }).await;
}

#[cfg(not(windows))]
#[tokio::test]
#[serial(capacity_dirty_scope)]
async fn complete_multipart_timeout_keeps_namespace_owner_until_physical_publication() {
    assert_complete_multipart_physical_namespace_owner(false).await;
}

#[cfg(not(windows))]
#[tokio::test]
#[serial(capacity_dirty_scope)]
async fn complete_multipart_failed_quorum_keeps_namespace_owner_until_physical_undo() {
    assert_complete_multipart_physical_namespace_owner(true).await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn complete_multipart_releases_disk_snapshot_before_cleanup() {
    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-topology-lock-bucket";
    let object = "object";
    let body = vec![0x65; 4096];
    make_bucket_on_all(&disk_stores, bucket).await;
    let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &body, &ObjectOptions::default()).await;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    for dir in &temp_dirs {
        assert!(
            dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_id_path).exists(),
            "the test must create real upload staging on every disk"
        );
    }
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterObjectPublication);
    let complete_store = set_disks.clone();
    let complete_upload_id = upload_id.clone();
    let complete = tokio::spawn(async move {
        complete_store
            .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;

    // Hold a separate read gate so the real writer queues even when completion
    // correctly releases its snapshot guard. Polling Pending proves admission
    // to Tokio's write-preferring queue before the cleanup attempts another read.
    let read_gate = set_disks.disks.read().await;
    let writer = set_disks.disks.write();
    tokio::pin!(writer);
    assert!(matches!(
        futures::poll!(tokio::task::unconstrained(writer.as_mut())),
        std::task::Poll::Pending
    ));
    assert!(
        set_disks.disks.try_read().is_err(),
        "the pending writer must already block new readers before the cleanup resumes"
    );
    drop(read_gate);
    barrier.release();

    let writer_guard = tokio::time::timeout(Duration::from_secs(5), writer)
        .await
        .expect("a queued topology writer must not deadlock with multipart cleanup's disk snapshot");
    // A reconnect can publish the same handles; this test isolates admission
    // order without changing the disks that contain the committed object.
    drop(writer_guard);
    tokio::time::timeout(Duration::from_secs(10), complete)
        .await
        .expect("multipart cleanup must finish after the topology writer releases")
        .expect("completion task should not panic")
        .expect("completion should preserve the successful object commit");

    let mut reader = tokio::time::timeout(
        Duration::from_secs(10),
        set_disks.get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default()),
    )
    .await
    .expect("GET should finish after completion")
    .expect("the completed object should remain readable");
    let mut observed_body = Vec::new();
    tokio::time::timeout(Duration::from_secs(10), reader.stream.read_to_end(&mut observed_body))
        .await
        .expect("the completed object body should finish streaming")
        .expect("the completed object body should be readable");
    assert_eq!(observed_body, body);
    assert!(matches!(
        set_disks.check_upload_id_exists(bucket, object, &upload_id, false).await,
        Err(StorageError::InvalidUploadID(..))
    ));
    for dir in &temp_dirs {
        assert!(
            !dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_id_path).exists(),
            "successful completion must remove its upload staging from every disk"
        );
    }
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn complete_releases_object_lock_before_cleanup_and_keeps_upload_lock() {
    temp_env::async_with_vars(
        [
            (crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true")),
            (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("60")),
        ],
        async {
            let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
            let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
            let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
            let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
            let bucket = "multipart-object-lock-short-tail-bucket";
            let object = "object";
            make_bucket_on_all(&disk_stores, bucket).await;
            let completed_body = vec![0x63; 4096];
            let replacement_body = vec![0x64; 4096];
            let (upload_id, parts) =
                stage_upload_with_create_opts(&set_disks, bucket, object, &completed_body, &ObjectOptions::default()).await;
            let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
            signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path));
            signaling.clear_observed();
            let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
            let completion_barrier =
                MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterObjectPublication);

            let complete_store = set_disks.clone();
            let complete_upload_id = upload_id.clone();
            let complete = tokio::spawn(async move {
                complete_store
                    .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
                    .await
            });
            completion_barrier.wait_until_paused().await;

            let mut reader = tokio::time::timeout(
                Duration::from_secs(10),
                set_disks.get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default()),
            )
            .await
            .expect("GET should not wait for multipart cleanup after object publication")
            .expect("completed object should be readable while the upload tail is paused");
            let mut observed_body = Vec::new();
            tokio::time::timeout(Duration::from_secs(10), reader.stream.read_to_end(&mut observed_body))
                .await
                .expect("completed object body should stream while the upload tail is paused")
                .expect("completed object body should read successfully");
            assert_eq!(observed_body, completed_body);

            let put_barrier = PutObjectCommitBarrier::install(bucket, object, PutObjectCommitPause::AfterNamespace);
            let put_store = set_disks.clone();
            let put_payload = replacement_body.clone();
            let put = tokio::spawn(async move {
                let mut reader = PutObjReader::from_vec(put_payload);
                put_store
                    .put_object(bucket, object, &mut reader, &ObjectOptions::default())
                    .await
            });
            put_barrier.wait_until_paused().await;

            let abort_store = set_disks.clone();
            let abort_upload_id = upload_id.clone();
            let abort = tokio::spawn(async move {
                abort_store
                    .abort_multipart_upload(bucket, object, &abort_upload_id, &ObjectOptions::default())
                    .await
            });
            signaling.wait_for_attempts(2).await;
            tokio::task::yield_now().await;
            assert!(
                !abort.is_finished(),
                "abort must still wait while the completion tail owns the upload lock"
            );

            complete.abort();
            assert!(
                complete
                    .await
                    .expect_err("the completion waiter should remain cancellable after object publication")
                    .is_cancelled()
            );
            tokio::task::yield_now().await;
            assert!(!abort.is_finished(), "cancelling the waiter must not release the upload lock");

            completion_barrier.release();
            let abort_err = abort
                .await
                .expect("abort task should not panic")
                .expect_err("the committed upload should no longer exist after the detached tail drains");
            assert!(
                matches!(abort_err, StorageError::InvalidUploadID(..)),
                "abort should return InvalidUploadID after the completion tail, got {abort_err:?}"
            );

            put_barrier.release();
            put.await
                .expect("same-key PUT task should not panic")
                .expect("same-key PUT should commit after the object lock is released early");

            let mut reader = set_disks
                .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
                .await
                .expect("final object should be readable");
            let mut final_body = Vec::new();
            reader
                .stream
                .read_to_end(&mut final_body)
                .await
                .expect("final object should stream fully");
            assert_eq!(final_body, replacement_body);
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn complete_keeps_object_lock_until_publication_fence() {
    temp_env::async_with_vars(
        [
            (crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true")),
            (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("60")),
        ],
        async {
            let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
            let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
            let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
            let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
            let bucket = "multipart-publication-fence-lock-bucket";
            let object = "object";
            make_bucket_on_all(&disk_stores, bucket).await;
            let (upload_id, parts) =
                stage_upload_with_create_opts(&set_disks, bucket, object, &[0x65; 4096], &ObjectOptions::default()).await;
            let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
            let completion_barrier =
                MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::BeforeObjectPublication);

            let complete_store = set_disks.clone();
            let complete_upload_id = upload_id.clone();
            let complete = tokio::spawn(async move {
                complete_store
                    .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
                    .await
            });
            completion_barrier.wait_until_paused().await;

            let before_namespace_barrier = PutObjectCommitBarrier::install(bucket, object, PutObjectCommitPause::BeforeNamespace);
            let after_namespace_barrier = PutObjectCommitBarrier::install(bucket, object, PutObjectCommitPause::AfterNamespace);
            let put_store = set_disks.clone();
            let put = tokio::spawn(async move {
                let mut reader = PutObjReader::from_vec(vec![0x66; 4096]);
                put_store
                    .put_object(bucket, object, &mut reader, &ObjectOptions::default())
                    .await
            });
            before_namespace_barrier.wait_until_paused().await;
            before_namespace_barrier.release_and_wait_until_namespace_pending().await;

            completion_barrier.release();
            after_namespace_barrier.wait_until_paused().await;
            after_namespace_barrier.release();
            complete
                .await
                .expect("completion task should not panic")
                .expect("completion should commit after publication fence");
            put.await
                .expect("same-key PUT task should not panic")
                .expect("same-key PUT should commit after completion publishes and releases the object lock");
        },
    )
    .await;
}

#[tokio::test(flavor = "multi_thread")]
#[serial]
async fn complete_validates_parts_after_an_inflight_upload_part_commit() {
    let manager = Arc::new(rustfs_lock::GlobalLockManager::new());
    let signaling = Arc::new(SignalingLockClient::new(Arc::new(LocalClient::with_manager(manager))));
    let lockers: Vec<Arc<dyn LockClient>> = vec![signaling.clone()];
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
    let bucket = "multipart-complete-put-part-race-bucket";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let (upload_id, original_parts) =
        stage_upload_with_create_opts(&set_disks, bucket, object, &[0x49; 4096], &ObjectOptions::default()).await;
    let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    signaling.set_target(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path));
    let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::PutPartBeforeLockLost);

    let put_store = set_disks.clone();
    let put_upload_id = upload_id.clone();
    let put = tokio::spawn(async move {
        let mut reader = PutObjReader::from_vec(vec![0x4a; 4096]);
        put_store
            .put_object_part(bucket, object, &put_upload_id, 1, &mut reader, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;

    let complete_store = set_disks.clone();
    let complete_upload_id = upload_id.clone();
    let complete = tokio::spawn(async move {
        complete_store
            .complete_multipart_upload(bucket, object, &complete_upload_id, original_parts, &ObjectOptions::default())
            .await
    });
    signaling.wait_for_attempts(2).await;
    tokio::task::yield_now().await;
    assert!(!complete.is_finished(), "completion must wait for the UploadPart commit lock");

    barrier.release();
    put.await
        .expect("UploadPart task should not panic")
        .expect("UploadPart replacement should commit");
    let err = complete
        .await
        .expect("completion task should not panic")
        .expect_err("completion must reject the stale ETag after UploadPart wins");
    assert!(matches!(err, StorageError::InvalidPart(..)));
    set_disks
        .list_object_parts(bucket, object, &upload_id, None, MAX_PARTS_COUNT, &ObjectOptions::default())
        .await
        .expect("failed completion must leave the upload retryable");
}

#[tokio::test]
#[serial]
async fn complete_fences_upload_lock_loss_before_commit() {
    temp_env::async_with_vars([(crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true"))], async {
        let target = Arc::new(std::sync::RwLock::new(None));
        let refresh_calls = Arc::new(AtomicUsize::new(0));
        let lockers: Vec<Arc<dyn LockClient>> = (0..4)
            .map(|_| {
                Arc::new(SelectiveLockLossClient::new(Arc::clone(&target), Arc::clone(&refresh_calls))) as Arc<dyn LockClient>
            })
            .collect();
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_with_lockers(4, 0, 2, lockers).await;
        let bucket = "multipart-layout-lock-loss-bucket";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;
        let create_opts = ObjectOptions {
            user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]),
            ..Default::default()
        };
        let (upload_id, parts) = temp_env::async_with_vars([(ENV_RUSTFS_PUT_RENAME_EARLY_ACK_ENABLE, Some("false"))], async {
            stage_upload_with_create_opts(&set_disks, bucket, object, &[0x44; 4096], &create_opts).await
        })
        .await;
        tokio::time::pause();
        let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
        *target.write().expect("lock-loss target should be writable") =
            Some(rustfs_lock::ObjectKey::new(RUSTFS_META_MULTIPART_BUCKET, upload_id_path.clone()));
        let _setup_type_guard = SetupTypeGuard::switch_to(SetupType::DistErasure).await;
        let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::BeforeLockLost);

        let complete_store = set_disks.clone();
        let complete_upload_id = upload_id.clone();
        let complete = tokio::spawn(async move {
            complete_store
                .complete_multipart_upload(bucket, object, &complete_upload_id, parts, &ObjectOptions::default())
                .await
        });
        barrier.wait_until_paused().await;
        // The paused clock must process healthy object-lock renewals before
        // the upload-specific heartbeat fails.
        tokio::time::sleep(Duration::from_secs(11)).await;
        assert!(
            refresh_calls.load(Ordering::Acquire) > 0,
            "upload lock heartbeat should reach the test client"
        );
        barrier.release();

        let err = complete
            .await
            .expect("completion task should not panic")
            .expect_err("completion must fail after losing the upload lock");
        match err {
            StorageError::NamespaceLockQuorumUnavailable {
                bucket: lock_bucket,
                object: lock_object,
                ..
            } => {
                assert_eq!(lock_bucket, RUSTFS_META_MULTIPART_BUCKET);
                assert_eq!(lock_object, upload_id_path);
            }
            other => panic!("unexpected lock-loss error: {other:?}"),
        }
        set_disks
            .check_upload_id_exists(bucket, object, &upload_id, true)
            .await
            .expect("lock loss before commit must leave the staged upload retryable");
    })
    .await;
}

#[tokio::test]
async fn complete_encrypted_multipart_reuses_precondition_object_lock() {
    temp_env::async_with_vars(
        [
            (crate::object_api::ENV_RUSTFS_ENCRYPTED_RANGE_SEEK, Some("true")),
            (rustfs_config::ENV_OBJECT_LOCK_ACQUIRE_TIMEOUT, Some("1")),
        ],
        async {
            let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
            let bucket = "multipart-layout-precondition-bucket";
            let object = "object";
            make_bucket_on_all(&disk_stores, bucket).await;
            let create_opts = ObjectOptions {
                user_defined: HashMap::from([(SSEC_ALGORITHM_HEADER.to_string(), "AES256".to_string())]),
                ..Default::default()
            };
            let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &[0x41; 4096], &create_opts).await;

            let completed = set_disks
                .clone()
                .complete_multipart_upload(
                    bucket,
                    object,
                    &upload_id,
                    parts,
                    &ObjectOptions {
                        http_preconditions: Some(HTTPPreconditions {
                            if_none_match: Some("*".to_string()),
                            ..Default::default()
                        }),
                        ..Default::default()
                    },
                )
                .await
                .expect("successful precondition should reuse the held object lock");
            let layout_token = completed.data_dir.expect("completed data dir should exist").to_string();
            assert!(crate::object_api::has_encrypted_part_layout_marker(
                &completed.user_defined,
                crate::object_api::ENCRYPTED_PART_LAYOUT_QUORUM_SUFFIX,
                &layout_token,
            ));
        },
    )
    .await;
}

#[tokio::test]
async fn second_pool_multipart_uses_its_own_layout_and_round_trips() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks_for_pool_with_default_parity(2, 1, 2).await;
    set_disks.set_test_storage_class_config(
        lookup_config_for_pools_without_env(&KVS::new(), &[4, 2]).expect("heterogeneous pool storage class should resolve"),
    );

    let bucket = "multipart-second-pool-bucket";
    let object = "object";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("second-pool multipart upload should be created");
    let (upload_info, _) = set_disks
        .check_upload_id_exists(bucket, object, &upload.upload_id, false)
        .await
        .expect("stored multipart layout should be readable");
    assert_eq!(upload_info.erasure.data_blocks, 1);
    assert_eq!(upload_info.erasure.parity_blocks, 1);

    let payload = vec![0x5a; 4096];
    let mut reader = PutObjReader::from_vec(payload.clone());
    let part = set_disks
        .put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
        .await
        .expect("second-pool part should encode without zero data shards");
    set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload.upload_id,
            vec![CompletePart {
                part_num: part.part_num,
                etag: part.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("second-pool multipart upload should complete");

    let mut object_reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("completed second-pool object should be readable");
    let mut restored = Vec::new();
    object_reader
        .stream
        .read_to_end(&mut restored)
        .await
        .expect("completed second-pool object should stream");
    assert_eq!(restored, payload);
}

#[tokio::test]
async fn list_multipart_uploads_caps_each_page_at_max_uploads_and_paginates_cleanly() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-list-cap-bucket";
    let object = "object";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    // Start more in-progress uploads on the same object than a single page holds.
    // Track only the decoded `<uuid>x<timestamp>` suffixes: the full upload id
    // embeds the process-global deployment id, which a concurrently running
    // test can swap between create and list time.
    let total = 5usize;
    let mut created = HashSet::new();
    for _ in 0..total {
        let res = set_disks
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("multipart upload should be created");
        assert!(
            created.insert(runtime_sources::upload_uuid_suffix(&res.upload_id)),
            "each upload id must be unique"
        );
    }

    // A single page must never return more than max_uploads entries.
    let max_uploads = 2usize;
    let page = set_disks
        .list_multipart_uploads_for_incarnation(bucket, object, None, None, None, max_uploads, None)
        .await
        .expect("list should succeed");
    assert_eq!(
        page.uploads.len(),
        max_uploads,
        "page must return exactly max_uploads uploads, not max_uploads + 1"
    );
    assert!(page.is_truncated, "uploads remain, so the page must be truncated");
    assert_eq!(
        page.next_upload_id_marker.as_ref(),
        page.uploads.last().map(|u| &u.upload_id),
        "next marker must point at the last returned upload, not one past it"
    );

    // Exact boundary: max_uploads == total must not falsely report truncation.
    let exact = set_disks
        .list_multipart_uploads_for_incarnation(bucket, object, None, None, None, total, None)
        .await
        .expect("list should succeed");
    assert_eq!(exact.uploads.len(), total, "exact boundary must return every upload");
    assert!(!exact.is_truncated, "exact boundary must not be marked truncated");
    assert!(
        exact.next_upload_id_marker.is_none(),
        "a non-truncated listing must not carry a next marker"
    );

    // Paginating one upload at a time must enumerate every upload exactly once,
    // with no gaps and no duplicates, and terminate.
    let mut seen = HashSet::new();
    let mut key_marker: Option<String> = None;
    let mut upload_id_marker: Option<String> = None;
    let mut pages = 0usize;
    loop {
        let page = set_disks
            .list_multipart_uploads_for_incarnation(bucket, object, key_marker.clone(), upload_id_marker.clone(), None, 1, None)
            .await
            .expect("list should succeed");
        assert!(page.uploads.len() <= 1, "max_uploads=1 must never return more than one upload");
        for upload in &page.uploads {
            assert!(
                seen.insert(runtime_sources::upload_uuid_suffix(&upload.upload_id)),
                "upload {} was returned more than once across pages",
                upload.upload_id
            );
        }
        pages += 1;
        assert!(pages <= total + 1, "pagination failed to terminate");
        if !page.is_truncated {
            break;
        }
        key_marker = page.next_key_marker.clone();
        upload_id_marker = page.next_upload_id_marker;
        assert!(key_marker.is_some(), "a truncated page must carry a next key marker");
        assert!(upload_id_marker.is_some(), "a truncated upload page must carry a next upload marker");
    }
    assert_eq!(
        seen, created,
        "single-upload pagination must enumerate every upload with no loss or duplication"
    );
}

#[tokio::test]
async fn list_multipart_uploads_enumerates_bucket_and_prefix() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-prefix-list-bucket";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    // Compare only the decoded `<uuid>x<timestamp>` suffixes: the full
    // upload id embeds the process-global deployment id, which a
    // concurrently running test can swap between create and list time.
    let mut expected = Vec::new();
    for object in ["logs/a.bin", "logs/a.bin", "logs/b.bin", "other/c.bin"] {
        let upload = set_disks
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("multipart upload should be created");
        expected.push((object.to_string(), runtime_sources::upload_uuid_suffix(&upload.upload_id)));
    }
    expected.sort();

    let all = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("bucket-wide multipart listing should succeed");
    let mut listed = all
        .uploads
        .iter()
        .map(|upload| (upload.object.clone(), runtime_sources::upload_uuid_suffix(&upload.upload_id)))
        .collect::<Vec<_>>();
    listed.sort();
    assert_eq!(listed, expected);
    assert!(!all.is_truncated);

    let logs = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "logs/", None, None, None, 1000, None)
        .await
        .expect("prefix multipart listing should succeed");
    assert_eq!(logs.uploads.len(), 3);
    assert!(logs.uploads.iter().all(|upload| upload.object.starts_with("logs/")));

    let exact = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "logs/a.bin", None, None, None, 1000, None)
        .await
        .expect("exact-key multipart listing should remain supported");
    assert_eq!(exact.uploads.len(), 2);
    assert!(exact.uploads.iter().all(|upload| upload.object == "logs/a.bin"));
}

#[tokio::test]
async fn list_multipart_uploads_paginates_across_same_key_boundary() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-prefix-page-bucket";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    let mut expected = Vec::new();
    for object in ["logs/a.bin", "logs/a.bin", "logs/b.bin"] {
        let upload = set_disks
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("multipart upload should be created");
        expected.push((object.to_string(), upload.upload_id));
    }
    expected.sort();

    let mut key_marker = None;
    let mut upload_id_marker = None;
    let mut listed = Vec::new();
    for _ in 0..expected.len() {
        let page = set_disks
            .list_multipart_uploads_for_incarnation(bucket, "logs/", key_marker.clone(), upload_id_marker.clone(), None, 1, None)
            .await
            .expect("multipart page should succeed");
        assert_eq!(page.uploads.len(), 1);
        listed.push((page.uploads[0].object.clone(), page.uploads[0].upload_id.clone()));
        if !page.is_truncated {
            break;
        }
        key_marker = page.next_key_marker;
        upload_id_marker = page.next_upload_id_marker;
        assert!(key_marker.is_some());
        assert!(upload_id_marker.is_some());
    }

    // Compare only the decoded `<uuid>x<timestamp>` suffixes: the full
    // upload id embeds the process-global deployment id, which a
    // concurrently running test can swap between create and list time.
    let normalize = |uploads: &[(String, String)]| {
        let mut normalized = uploads
            .iter()
            .map(|(object, upload_id)| (object.clone(), runtime_sources::upload_uuid_suffix(upload_id)))
            .collect::<Vec<_>>();
        normalized.sort();
        normalized
    };
    assert_eq!(normalize(&listed), normalize(&expected));

    let key_only = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "logs/", Some("logs/a.bin".to_string()), None, None, 1000, None)
        .await
        .expect("key-only marker should succeed");
    assert_eq!(
        key_only
            .uploads
            .iter()
            .map(|upload| upload.object.as_str())
            .collect::<Vec<_>>(),
        vec!["logs/b.bin"]
    );

    let upload_only = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "logs/", None, Some(expected[0].1.clone()), None, 1000, None)
        .await
        .expect("an upload marker without a key marker should be ignored");
    assert_eq!(upload_only.uploads.len(), expected.len());
}

#[tokio::test]
async fn list_multipart_uploads_folds_delimiter_and_paginates_prefixes() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-delimiter-list-bucket";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    for object in [
        "logs/2025",
        "logs/2025/a.bin",
        "logs/2026/b.bin",
        "logs/root.bin",
        "other/c.bin",
        "deep/x/1",
        "deep/x/2",
    ] {
        set_disks
            .new_multipart_upload(bucket, object, &ObjectOptions::default())
            .await
            .expect("multipart upload should be created");
    }

    let first = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "logs/", None, None, Some("/".to_string()), 2, None)
        .await
        .expect("delimiter multipart listing should succeed");
    assert_eq!(first.uploads.len(), 1);
    assert_eq!(first.uploads[0].object, "logs/2025");
    assert_eq!(first.common_prefixes, vec!["logs/2025/".to_string()]);
    assert!(first.is_truncated);
    assert_eq!(first.next_key_marker.as_deref(), Some("logs/2025/"));
    assert!(first.next_upload_id_marker.is_none());

    let second = set_disks
        .list_multipart_uploads_for_incarnation(
            bucket,
            "logs/",
            first.next_key_marker,
            first.next_upload_id_marker,
            Some("/".to_string()),
            2,
            None,
        )
        .await
        .expect("delimiter continuation should succeed");
    assert_eq!(second.uploads.len(), 1);
    assert_eq!(second.uploads[0].object, "logs/root.bin");
    assert_eq!(second.common_prefixes, vec!["logs/2026/".to_string()]);
    assert!(!second.is_truncated);

    let exact_boundary = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "logs/", None, None, Some("/".to_string()), 4, None)
        .await
        .expect("delimiter exact boundary should succeed");
    assert_eq!(exact_boundary.uploads.len(), 2);
    assert_eq!(exact_boundary.common_prefixes.len(), 2);
    assert!(!exact_boundary.is_truncated);

    // Exhaustive fold: every upload under the prefix collapses into one common prefix, so
    // the default cap is reached exactly and the listing is complete, not truncated.
    let fold_only = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "deep/", None, None, Some("/".to_string()), 1, None)
        .await
        .expect("fold-only multipart listing should succeed");
    assert!(fold_only.uploads.is_empty());
    assert_eq!(fold_only.common_prefixes, vec!["deep/x/".to_string()]);
    assert!(!fold_only.is_truncated, "a single folded prefix exhausts the listing");
    assert!(fold_only.next_key_marker.is_none());
    assert!(fold_only.next_upload_id_marker.is_none());

    // A prefix that does not end in the delimiter still folds descendants and keeps the
    // upload whose key *is* the prefix.
    let nonslash_prefix = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "logs/202", None, None, Some("/".to_string()), 1000, None)
        .await
        .expect("non-slash prefix multipart listing should succeed");
    assert_eq!(
        nonslash_prefix
            .uploads
            .iter()
            .map(|upload| upload.object.as_str())
            .collect::<Vec<_>>(),
        vec!["logs/2025"]
    );
    assert_eq!(nonslash_prefix.common_prefixes, vec!["logs/2025/".to_string(), "logs/2026/".to_string()]);
    assert!(!nonslash_prefix.is_truncated);
}

#[tokio::test]
async fn list_multipart_uploads_hides_uploads_from_another_incarnation() {
    use crate::storage_api_contracts::bucket::{BucketOperations as _, MakeBucketOptions};

    let (_temp_dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
    crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
    let bucket = "multipart-incarnation-list-bucket";
    let object = "object";
    store
        .make_bucket(bucket, &MakeBucketOptions::default())
        .await
        .expect("bucket metadata should be created in the isolated instance");
    let set_disks = store.pools[0].disk_set[0].clone();
    let disk_stores = set_disks
        .disk_inventory()
        .await
        .into_iter()
        .map(|disk| disk.expect("the fixture has four real disks"))
        .collect::<Vec<_>>();

    let incarnation = crate::bucket::metadata_sys::get_bucket_incarnation_id_in(&store.ctx, bucket)
        .await
        .expect("current bucket incarnation should be initialized");
    let (fence, _loss_handle) = NamespaceLockFence::loss_handle_for_test();
    let current = set_disks
        .new_multipart_upload(
            bucket,
            object,
            &ObjectOptions {
                expected_bucket_incarnation_id: Some(incarnation),
                bucket_lifecycle_lock_fence: Some(fence),
                ..Default::default()
            },
        )
        .await
        .expect("current multipart upload should be created");
    let legacy = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("legacy multipart upload should be created");
    let bucket_created = crate::bucket::metadata_sys::created_at_in(&store.ctx, bucket)
        .await
        .expect("legacy lifetime checks should use this instance's bucket creation time");
    let legacy_path = SetDisks::get_upload_id_dir(bucket, object, &legacy.upload_id);
    for disk in &disk_stores {
        let mut metadata = disk
            .read_version("", RUSTFS_META_MULTIPART_BUCKET, &legacy_path, "", &ReadOptions::default())
            .await
            .expect("read legacy upload metadata");
        // Model a legacy upload left by the previous bucket lifetime, not a valid current upload.
        metadata.mod_time = Some(bucket_created - time::Duration::seconds(1));
        disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &legacy_path, metadata)
            .await
            .expect("persist the previous lifetime's upload on every disk");
    }

    let unscoped = set_disks
        .list_multipart_uploads_for_incarnation(bucket, object, None, None, None, 1000, None)
        .await
        .expect("unscoped multipart listing should succeed");
    assert_eq!(unscoped.uploads.len(), 2);

    let scoped = set_disks
        .list_multipart_uploads_for_incarnation(bucket, object, None, None, None, 1000, Some(incarnation))
        .await
        .expect("incarnation-scoped multipart listing should succeed");
    assert_eq!(scoped.uploads.len(), 1);
    // Compare only the decoded `<uuid>x<timestamp>` suffixes: the full
    // upload id embeds the process-global deployment id, which a
    // concurrently running test can swap between create and list time.
    assert_eq!(
        runtime_sources::upload_uuid_suffix(&scoped.uploads[0].upload_id),
        runtime_sources::upload_uuid_suffix(&current.upload_id)
    );

    let current_legacy = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("current-lifetime legacy upload should be created");
    let (metadata, _) = set_disks
        .check_upload_id_exists(bucket, object, &current_legacy.upload_id, false)
        .await
        .expect("read the current-lifetime legacy fixture");
    assert!(metadata.mod_time.is_some_and(|initiated| initiated >= bucket_created));
    let compatible = set_disks
        .list_multipart_uploads_for_incarnation(bucket, object, None, None, None, 1000, Some(incarnation))
        .await
        .expect("listing should keep current-lifetime legacy uploads");
    assert_eq!(
        compatible
            .uploads
            .iter()
            .map(|upload| runtime_sources::upload_uuid_suffix(&upload.upload_id))
            .collect::<HashSet<_>>(),
        HashSet::from([
            runtime_sources::upload_uuid_suffix(&current.upload_id),
            runtime_sources::upload_uuid_suffix(&current_legacy.upload_id),
        ])
    );
}

/// The `<deployment-id>.` prefix inside an upload id is read from a
/// process-global that concurrently-running tests reinitialize, so id
/// assertions compare only the stable `<uuid>x<timestamp>` suffix.
fn upload_uuid_suffix(upload_id: &str) -> String {
    let decoded = base64_simd::URL_SAFE_NO_PAD
        .decode_to_vec(upload_id.as_bytes())
        .expect("upload id should be url-safe base64");
    let decoded = String::from_utf8(decoded).expect("upload id should decode to utf8");
    decoded
        .split_once('.')
        .map(|(_, suffix)| suffix.to_owned())
        .unwrap_or(decoded)
}

#[tokio::test]
async fn multipart_index_shortened_inventory_cannot_lower_configured_quorum() {
    let (_roots, disks, set) = hermetic_set_disks(4).await;
    for disk in &disks {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            crate::disk::disk_store::wait_for_multipart_index_bootstrap(disk),
        )
        .await
        .expect("bootstrap completes")
        .expect("local bootstrap worker");
    }
    let bucket = "multipart-index-short-inventory";
    for disk in &disks {
        disk.make_volume(bucket).await.expect("fixture bucket");
    }
    let full = set.disks.read().await.clone();
    assert_eq!(set.set_drive_count, 4);
    for available in 0..4 {
        *set.disks.write().await = full[..available].to_vec();
        assert!(
            set.multipart_index_roots(bucket).await.is_none(),
            "{available} inventory slots cannot redefine configured N"
        );
        assert!(matches!(
            set.list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
                .await,
            Err(Error::ErasureReadQuorum)
        ));
    }
    *set.disks.write().await = full.clone();
    set.disks.write().await[3] = None;
    assert!(
        set.multipart_index_roots(bucket).await.is_some(),
        "three covered slots still satisfy configured 4-slot coverage"
    );
    set.disks.write().await[2] = None;
    assert!(set.multipart_index_roots(bucket).await.is_none());
    let listed = set
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("two explicit available slots still satisfy legacy D=2");
    assert!(listed.uploads.is_empty());
    *set.disks.write().await = full;
    assert!(set.multipart_index_roots(bucket).await.is_some());
}

#[tokio::test]
async fn multipart_index_covering_set_finds_old_write_on_minimum_metadata_quorum() {
    let (_roots, disks, set) = hermetic_set_disks(4).await;
    for disk in &disks {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            crate::disk::disk_store::wait_for_multipart_index_bootstrap(disk),
        )
        .await
        .expect("bootstrap completes")
        .expect("local bootstrap worker");
    }
    let bucket = "multipart-index-minimum-quorum";
    for disk in &disks {
        disk.make_volume(bucket).await.expect("fixture bucket");
    }
    let key = "old-writer";
    let upload = format!("{}x1", Uuid::new_v4());
    let path = format!("{}/{upload}", SetDisks::get_multipart_sha_dir(bucket, key));
    let mut metadata = FileInfo::new(&path, 2, 2);
    metadata.data_dir = Some(Uuid::new_v4());
    metadata.mod_time = Some(OffsetDateTime::now_utc());
    metadata.fresh = true;
    metadata.metadata.insert(RUSTFS_MULTIPART_BUCKET_KEY.into(), bucket.into());
    metadata.metadata.insert(RUSTFS_MULTIPART_OBJECT_KEY.into(), key.into());
    // Exactly one of the two surviving source copies intersects the three
    // covered disks. No coordinator-side index update is involved.
    for (index, disk) in disks.iter().take(2).enumerate() {
        let mut info = metadata.clone();
        info.erasure.index = metadata.erasure.distribution[index];
        disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, info)
            .await
            .expect("legacy metadata publication");
    }
    // Raw head replacement requires an existing source. Initialize a separate
    // upload before damaging it so the two readable target copies stay intact.
    let damaged_key = "damaged-source";
    let damaged_path = format!("{}/{}x1", SetDisks::get_multipart_sha_dir(bucket, damaged_key), Uuid::new_v4());
    let mut damaged = metadata.clone();
    damaged.name.clone_from(&damaged_path);
    damaged.data_dir = Some(Uuid::new_v4());
    damaged.erasure.index = damaged.erasure.distribution[0];
    damaged
        .metadata
        .insert(RUSTFS_MULTIPART_OBJECT_KEY.into(), damaged_key.into());
    disks[0]
        .write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &damaged_path, damaged)
        .await
        .expect("initialize the source that will lose index coverage");
    disks[0]
        .write_all(
            RUSTFS_META_MULTIPART_BUCKET,
            &format!("{damaged_path}/xl.meta"),
            Bytes::from_static(b"old damaged head"),
        )
        .await
        .expect("one uncovered disk");
    assert!(matches!(
        multipart_index_roots_on_disk(disks[0].clone(), bucket).await,
        Err(disk::error::DiskError::MethodNotAllowed)
    ));
    let target_root = SetDisks::get_multipart_sha_dir(bucket, key);
    for (index, disk) in disks.iter().enumerate().skip(1) {
        let (_, roots) = multipart_index_roots_on_disk(disk.clone(), bucket)
            .await
            .expect("the other three physical disks attest coverage");
        assert_eq!(roots.contains(&target_root), index == 1, "only covered disk 1 contains the target source");
    }
    let (_, roots, quorum) = set
        .multipart_index_roots(bucket)
        .await
        .expect("three covered disks intersect D=2");
    assert_eq!(quorum, 2);
    assert_eq!(roots, std::collections::BTreeSet::from([target_root]));
    let (head, _) = set
        .check_upload_id_exists(bucket, key, &runtime_sources::deployment_upload_id(&upload), false)
        .await
        .expect("the two surviving legacy source heads satisfy an ordinary metadata read");
    assert_eq!(head.metadata.get(RUSTFS_MULTIPART_OBJECT_KEY).map(String::as_str), Some(key));
    let listed = set
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("minimum readable source quorum remains discoverable");
    assert_eq!(listed.uploads.len(), 1);
    assert_eq!(listed.uploads[0].object, key);
    assert_eq!(upload_uuid_suffix(&listed.uploads[0].upload_id), upload);
}

#[tokio::test]
async fn multipart_index_covering_set_avoids_foreign_scans_and_falls_back_without_coverage() {
    let (_roots, disks, set) = hermetic_set_disks(4).await;
    for disk in &disks {
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            crate::disk::disk_store::wait_for_multipart_index_bootstrap(disk),
        )
        .await
        .expect("bootstrap completes")
        .expect("local bootstrap worker");
    }
    let bucket = "multipart-index-covered-bucket";
    let foreign = "multipart-index-foreign-bucket";
    for disk in &disks {
        disk.make_volume(bucket).await.expect("target bucket");
        disk.make_volume(foreign).await.expect("foreign bucket");
    }
    let mine = set
        .new_multipart_upload(bucket, "object", &ObjectOptions::default())
        .await
        .expect("target upload");
    let other = set
        .new_multipart_upload(foreign, "other", &ObjectOptions::default())
        .await
        .expect("foreign upload");
    let foreign_path = SetDisks::get_upload_id_dir(foreign, "other", &other.upload_id);
    let target_root = SetDisks::get_multipart_sha_dir(bucket, "object");
    // Model one disk that cannot attest coverage. The real raw legacy write
    // revokes only that physical disk's index, without changing the target.
    disks[0]
        .write_all(
            RUSTFS_META_MULTIPART_BUCKET,
            &format!("{foreign_path}/xl.meta"),
            Bytes::from_static(b"legacy damaged head"),
        )
        .await
        .expect("unindexable legacy publication");
    assert!(
        set.multipart_index_roots(bucket).await.is_some(),
        "3 of 4 intersects every 2-copy metadata quorum"
    );
    MULTIPART_DISCOVERY_DIRECTORIES
        .lock()
        .expect("observer")
        .insert(bucket.into(), Vec::new());
    let listed = set
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("covered listing");
    assert_eq!(listed.uploads.len(), 1);
    assert_eq!(upload_uuid_suffix(&listed.uploads[0].upload_id), upload_uuid_suffix(&mine.upload_id));
    let directories = MULTIPART_DISCOVERY_DIRECTORIES
        .lock()
        .expect("observer")
        .remove(bucket)
        .expect("observed discovery");
    assert!(!directories.is_empty());
    assert!(
        directories.iter().all(|directory| directory == &target_root),
        "covered requests cannot enumerate the staging root or foreign uploads"
    );

    disks[1]
        .write_all(
            RUSTFS_META_MULTIPART_BUCKET,
            &format!("{foreign_path}/xl.meta"),
            Bytes::from_static(b"another legacy damaged head"),
        )
        .await
        .expect("second unavailable index");
    assert!(
        set.multipart_index_roots(bucket).await.is_none(),
        "2 of 4 does not cover the disjoint 2-copy quorum"
    );
    MULTIPART_DISCOVERY_DIRECTORIES
        .lock()
        .expect("observer")
        .insert(bucket.into(), Vec::new());
    let listed = set
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("complete legacy fallback");
    assert_eq!(listed.uploads.len(), 1);
    assert_eq!(upload_uuid_suffix(&listed.uploads[0].upload_id), upload_uuid_suffix(&mine.upload_id));
    let directories = MULTIPART_DISCOVERY_DIRECTORIES
        .lock()
        .expect("observer")
        .remove(bucket)
        .expect("observed fallback");
    assert!(
        directories.iter().any(String::is_empty),
        "fallback uses the complete old discovery algorithm"
    );
}

/// Regression (issue #5716): the multipart staging namespace is flat —
/// `sha256(bucket/object)` directories from every bucket share one volume —
/// so a bucket-scoped listing reads metadata belonging to other buckets'
/// in-flight uploads. Those entries must be filtered out, not treated as
/// corruption: with the `_ => CorruptedFormat` arm, any concurrent upload
/// in another bucket turned every ListMultipartUploads for this bucket
/// into an InternalError.
#[tokio::test]
async fn list_multipart_uploads_ignores_other_buckets_uploads() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-cross-bucket-a";
    let other_bucket = "multipart-cross-bucket-b";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
        disk.make_volume(other_bucket)
            .await
            .expect("other bucket volume should be created");
    }

    let mine = set_disks
        .new_multipart_upload(bucket, "blobs/data/layer.bin", &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");
    set_disks
        .new_multipart_upload(other_bucket, "cache/other-layer.bin", &ObjectOptions::default())
        .await
        .expect("other bucket multipart upload should be created");

    let listed = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "blobs/", None, None, None, 1000, None)
        .await
        .expect("a concurrent upload in another bucket must not poison this bucket's listing");
    assert_eq!(listed.uploads.len(), 1);
    assert_eq!(upload_uuid_suffix(&listed.uploads[0].upload_id), upload_uuid_suffix(&mine.upload_id));

    let bucket_wide = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("bucket-wide listing must also skip other buckets' uploads");
    assert_eq!(bucket_wide.uploads.len(), 1);
    assert_eq!(bucket_wide.uploads[0].object, "blobs/data/layer.bin");
}

#[tokio::test]
async fn data_movement_cleanup_discovery_rejects_quorum_visible_upload_without_metadata() {
    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "data-movement-unverifiable-upload";
    let object = "staged/object.bin";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    let upload_identity = format!("v1:{}:{}", Uuid::new_v4(), OffsetDateTime::now_utc().unix_timestamp_nanos());
    let mut metadata = HashMap::new();
    rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD, upload_identity.clone());
    let opts = ObjectOptions {
        data_movement: true,
        user_defined: metadata,
        ..Default::default()
    };
    let upload = set_disks
        .new_multipart_upload(bucket, object, &opts)
        .await
        .expect("data movement upload should be created");
    let upload_path = SetDisks::get_multipart_upload_dir(bucket, object, &upload.upload_id, true);
    for temp_dir in &temp_dirs {
        tokio::fs::remove_file(
            temp_dir
                .path()
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(&upload_path)
                .join("xl.meta"),
        )
        .await
        .expect("upload metadata should be removable while preserving its quorum-visible directory");
    }

    let err = set_disks
        .data_movement_multipart_upload_ids(bucket, object, None, &upload_identity)
        .await
        .expect_err("cleanup discovery must fail closed on an unverifiable upload path");
    assert!(matches!(err, Error::DecommissionCapacityBlocked { .. }));
}

#[tokio::test]
async fn decommission_multipart_quorum_lost_after_upload_creation() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "decommission-degraded-upload";
    let key = "object.bin";
    make_bucket_on_all(&disks, bucket).await;
    set.disks.write().await[3] = None;
    let upload = set
        .new_multipart_upload(bucket, key, &ObjectOptions::default())
        .await
        .expect("three disks can commit the upload");
    let path = SetDisks::get_upload_id_dir(bucket, key, &upload.upload_id);
    {
        let mut slots = set.disks.write().await;
        slots[3] = Some(disks[3].clone());
        slots[0] = None;
        slots[1] = None;
    }
    assert!(matches!(
        set.first_multipart_upload_path_for_decommission(bucket).await,
        Err(Error::ErasureReadQuorum)
    ));
    set.disks.write().await[0] = Some(disks[0].clone());
    assert_eq!(
        set.first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("two visible copies prove the upload remains even with one disk down"),
        Some((path, Some(bucket.to_owned())))
    );
}

#[tokio::test]
async fn decommission_multipart_quorum_reports_active_upload_before_ambiguous_paths() {
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "decommission-mixed-uploads";
    make_bucket_on_all(&disks, bucket).await;
    let key = "active";
    let upload = set
        .new_multipart_upload(bucket, key, &ObjectOptions::default())
        .await
        .expect("create an active upload");
    let active = SetDisks::get_upload_id_dir(bucket, key, &upload.upload_id);
    // A lexically earlier one-copy orphan might have a second copy on disk 0.
    let orphan = format!("{}/{}", "0".repeat(64), Uuid::new_v4());
    tokio::fs::create_dir_all(dirs[3].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&orphan))
        .await
        .expect("stage an orphan on one reachable disk");
    set.disks.write().await[0] = None;
    // Even when two missing disks could hide an entirely unseen path, the
    // other two can still prove the presence of this active upload.
    for slot in [Some(disks[2].clone()), None] {
        set.disks.write().await[2] = slot;
        assert_eq!(
            set.first_multipart_upload_path_for_decommission(bucket)
                .await
                .expect("uncertainty must not mask a proven blocker"),
            Some((active.clone(), Some(bucket.to_owned())))
        );
    }
    set.disks.write().await[2] = Some(disks[2].clone());
    set.abort_multipart_upload(bucket, key, &upload.upload_id, &ObjectOptions::default())
        .await
        .expect("abort the confirmed upload");
    assert!(matches!(
        set.first_multipart_upload_path_for_decommission(bucket).await,
        Err(Error::ErasureReadQuorum)
    ));
    set.disks.write().await[0] = Some(disks[0].clone());
    assert!(
        set.first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("after recovery both paths are below the discovery threshold")
            .is_none()
    );
}

#[tokio::test]
async fn decommission_multipart_quorum_cannot_exclude_hidden_orphan() {
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    // Intentionally leave the user volume absent. The staging area is set-wide.
    let bucket = "decommission-hidden-orphan";
    let root = |slot: usize| dirs[slot].path().join(RUSTFS_META_MULTIPART_BUCKET);
    let path = format!("{}/{}", SetDisks::get_multipart_sha_dir(bucket, "orphan"), Uuid::new_v4());
    for slot in 0..2 {
        tokio::fs::create_dir_all(root(slot).join(&path))
            .await
            .expect("create orphan");
    }
    // Two successful empty listings cannot rule out an entirely unseen two-disk orphan.
    {
        let mut slots = set.disks.write().await;
        slots[0] = None;
        slots[1] = None;
    }
    assert!(matches!(
        set.first_multipart_upload_path_for_decommission(bucket).await,
        Err(Error::ErasureReadQuorum)
    ));
    {
        let mut slots = set.disks.write().await;
        slots[0] = Some(disks[0].clone());
        slots[1] = Some(disks[1].clone());
    }
    // An unrelated broken directory makes the initial listing incomplete,
    // but probing the exact orphan under lock can still prove both copies.
    let bad_dir = root(0).join(SetDisks::get_multipart_sha_dir(bucket, "other"));
    tokio::fs::write(&bad_dir, b"not a directory")
        .await
        .expect("break enumeration");
    multipart_upload_paths_on_disk(disks[0].clone(), "", "")
        .await
        .expect_err("the initial traversal must actually fail");
    assert_eq!(
        set.first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("recheck the known path despite the failed enumeration"),
        Some((path.clone(), None))
    );
    tokio::fs::remove_file(bad_dir).await.expect("restore enumeration");
    assert_eq!(
        set.first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("rediscover orphan"),
        Some((path.clone(), None))
    );
    tokio::fs::remove_dir(root(0).join(&path)).await.expect("leave only one copy");
    assert!(
        set.first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("proven minority")
            .is_none()
    );
    set.disks.write().await[1] = None;
    assert!(
        set.first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("one unknown disk cannot hide two copies")
            .is_none()
    );
}

#[tokio::test]
async fn decommission_multipart_quorum_uses_verified_upload_layout_for_legacy_markers() {
    let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity(6, 0, 1).await;
    let bucket = "decommission-legacy-quorum";
    let key = "object.bin";
    make_bucket_on_all(&disks, bucket).await;
    assert_eq!(set.default_write_quorum(), 5);
    for max_parity in [true, false] {
        let opts = ObjectOptions {
            max_parity,
            ..Default::default()
        };
        let upload = set.new_multipart_upload(bucket, key, &opts).await.expect("create upload");
        let path = SetDisks::get_upload_id_dir(bucket, key, &upload.upload_id);
        let marker = multipart_aborted_record_path(&path);
        for disk in &disks[..4] {
            disk.write_all(RUSTFS_META_BUCKET, &marker, Bytes::from_static(MULTIPART_ABORTED_LEGACY_PAYLOAD))
                .await
                .expect("write four legacy markers");
        }
        // Keep every directory and marker visible while withholding layout evidence.
        let staging = |dir: &TempDir| dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
        for dir in &dirs[..4] {
            tokio::fs::rename(staging(dir), dir.path().join("saved-upload"))
                .await
                .expect("hide upload metadata");
            tokio::fs::create_dir(staging(dir)).await.expect("retain staging directory");
        }
        assert!(matches!(
            set.first_multipart_upload_path_for_decommission(bucket).await,
            Err(Error::ErasureReadQuorum)
        ));
        for dir in &dirs[..4] {
            tokio::fs::remove_dir(staging(dir)).await.expect("remove empty directory");
            tokio::fs::rename(dir.path().join("saved-upload"), staging(dir))
                .await
                .expect("restore upload metadata");
        }
        let remaining = set
            .first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("read all six disks");
        if max_parity {
            assert!(remaining.is_none(), "four markers meet the higher-parity upload's quorum");
        } else {
            assert_eq!(remaining, Some((path, Some(bucket.to_owned()))));
        }
    }
}

#[tokio::test]
async fn decommission_multipart_quorum_retries_inconclusive_abort_markers() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "decommission-degraded-abort";
    let key = "object.bin";
    make_bucket_on_all(&disks, bucket).await;
    let upload = set
        .new_multipart_upload(bucket, key, &ObjectOptions::default())
        .await
        .expect("create upload");
    let path = SetDisks::get_upload_id_dir(bucket, key, &upload.upload_id);
    let marker = multipart_aborted_record_path(&path);
    for disk in &disks[..3] {
        disk.write_all(RUSTFS_META_BUCKET, &marker, Bytes::from_static(MULTIPART_ABORTED_LEGACY_PAYLOAD))
            .await
            .expect("write legacy abort marker");
    }
    set.disks.write().await[2] = None;
    assert!(matches!(
        set.first_multipart_upload_path_for_decommission(bucket).await,
        Err(Error::ErasureReadQuorum)
    ));
    set.disks.write().await[2] = Some(disks[2].clone());
    assert!(
        set.first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("legacy quorum")
            .is_none()
    );

    let round = Uuid::new_v4();
    for (slot, disk) in disks.iter().take(2).enumerate() {
        disk.write_all(RUSTFS_META_BUCKET, &marker, encode_staged_aborted_record(round, 3, slot, &path))
            .await
            .expect("write prepare record");
    }
    disks[2]
        .write_all(RUSTFS_META_BUCKET, &marker, Bytes::from_static(b"invalid"))
        .await
        .expect("simulate an unreadable commit");
    assert!(matches!(
        set.first_multipart_upload_path_for_decommission(bucket).await,
        Err(Error::ErasureReadQuorum)
    ));
    let committed = encode_committed_aborted_record(round, 3, &[0, 1, 2], &path);
    disks[2]
        .write_all(RUSTFS_META_BUCKET, &marker, committed)
        .await
        .expect("restore commit evidence");
    assert!(
        set.first_multipart_upload_path_for_decommission(bucket)
            .await
            .expect("committed abort")
            .is_none()
    );
}

#[tokio::test]
async fn data_movement_cleanup_discovery_rejects_minority_upload_until_disks_recover() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "data-movement-minority-upload";
    let object = "staged/object.bin";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    {
        let mut disks = set_disks.disks.write().await;
        disks[3] = None;
    }
    let upload_identity = format!("v1:{}:{}", Uuid::new_v4(), OffsetDateTime::now_utc().unix_timestamp_nanos());
    let mut metadata = HashMap::new();
    rustfs_utils::http::insert_str(&mut metadata, rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD, upload_identity.clone());
    let upload = set_disks
        .new_multipart_upload(
            bucket,
            object,
            &ObjectOptions {
                data_movement: true,
                user_defined: metadata,
                ..Default::default()
            },
        )
        .await
        .expect("write quorum should create the upload while one disk is offline");

    {
        let mut disks = set_disks.disks.write().await;
        disks[1] = None;
        disks[2] = None;
        disks[3] = Some(disk_stores[3].clone());
    }
    let err = set_disks
        .data_movement_multipart_upload_ids(bucket, object, None, &upload_identity)
        .await
        .expect_err("a minority-observed upload must block a destructive absence proof");
    assert!(matches!(err, Error::DecommissionCapacityBlocked { .. }));

    {
        let mut disks = set_disks.disks.write().await;
        disks[1] = Some(disk_stores[1].clone());
        disks[2] = Some(disk_stores[2].clone());
    }
    let recovered = set_disks
        .data_movement_multipart_upload_ids(bucket, object, None, &upload_identity)
        .await
        .expect("recovered quorum should make the staged upload verifiable");
    assert_eq!(recovered.len(), 1);
    assert_eq!(upload_uuid_suffix(&recovered[0]), upload_uuid_suffix(&upload.upload_id));
}

#[tokio::test]
async fn multipart_absence_inspection_distinguishes_bucket_ownership() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-cleanup-target";
    let other = "multipart-cleanup-other";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("create target bucket");
        disk.make_volume(other).await.expect("create other bucket");
    }
    set_disks
        .ensure_no_multipart_uploads(bucket)
        .await
        .expect("an empty upload namespace permits cleanup");
    set_disks
        .new_multipart_upload(other, "object.bin", &ObjectOptions::default())
        .await
        .expect("create upload in other bucket");
    set_disks
        .ensure_no_multipart_uploads(bucket)
        .await
        .expect("an upload owned by another bucket permits cleanup");
    set_disks
        .new_multipart_upload(bucket, "object.bin", &ObjectOptions::default())
        .await
        .expect("create upload in target bucket");
    assert!(matches!(set_disks.ensure_no_multipart_uploads(bucket).await, Err(Error::BucketNotEmpty(name)) if name == bucket));
}

#[tokio::test]
async fn exact_multipart_pool_probe_is_scoped_to_bucket_and_encoded_key() {
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-exact-probe";
    let other_bucket = "multipart-other-probe";
    for disk in &disks {
        for bucket in [bucket, other_bucket] {
            disk.make_volume(bucket).await.expect("create bucket");
        }
    }
    for (upload_bucket, key) in [(bucket, "object-long"), (bucket, "object/"), (other_bucket, "object")] {
        set.new_multipart_upload(upload_bucket, &encode_dir_object(key), &ObjectOptions::default())
            .await
            .expect("create unrelated upload");
    }
    // An unrelated broken SHA directory makes a full staging-root walk fail.
    // It must not be touched by an exact-key pool probe.
    let unrelated = SetDisks::get_multipart_sha_dir(other_bucket, "broken");
    for dir in &dirs {
        tokio::fs::write(dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&unrelated), b"not a directory")
            .await
            .expect("seed unrelated discovery failure");
    }
    MULTIPART_DISCOVERY_DIRECTORIES
        .lock()
        .expect("observer lock")
        .insert(bucket.to_owned(), Vec::new());
    assert!(
        !set.has_multipart_upload_for_key(bucket, "object", None)
            .await
            .expect("unrelated keys cannot match")
    );
    set.new_multipart_upload(bucket, "object", &ObjectOptions::default())
        .await
        .expect("create exact legacy-layout upload");
    assert!(
        set.has_multipart_upload_for_key(bucket, "object", None)
            .await
            .expect("exact upload remains discoverable")
    );
    let probes = MULTIPART_DISCOVERY_DIRECTORIES
        .lock()
        .expect("observer lock")
        .remove(bucket)
        .expect("recorded probes");
    assert_eq!(probes.len(), 2 * disks.len(), "one directory per disk and probe");
    let expected = SetDisks::get_multipart_sha_dir(bucket, "object");
    assert!(probes.iter().all(|directory| directory == &expected));
    assert!(
        set.has_multipart_upload_for_key(bucket, &encode_dir_object("object/"), None)
            .await
            .expect("directory key keeps its encoded staging layout")
    );
    set.disks.write().await.fill(None);
    assert!(
        set.has_multipart_upload_for_key(bucket, "object", None).await.is_err(),
        "a failed discovery quorum must not become a negative pool match"
    );
}

#[tokio::test]
async fn multipart_absence_inspection_requires_every_disk_online() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-cleanup-offline";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("create bucket");
    }
    set_disks.disks.write().await[3] = None;
    let listed = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("ordinary listing preserves its discovery quorum");
    assert!(listed.uploads.is_empty());
    let error = set_disks
        .ensure_no_multipart_uploads(bucket)
        .await
        .expect_err("an offline disk must prevent confirmation of an empty multipart namespace");
    assert!(
        matches!(&error, Error::InsufficientReadQuorum(error_bucket, error_path) if error_bucket == bucket && error_path.is_empty()),
        "the offline disk must produce a bucket-scoped read quorum error: {error:?}"
    );

    set_disks.disks.write().await[3] = Some(disk_stores[3].clone());
    set_disks
        .ensure_no_multipart_uploads(bucket)
        .await
        .expect("all disks can confirm the empty namespace after recovery");
}

#[tokio::test]
async fn multipart_absence_inspection_rejects_a_failed_disk_enumeration() {
    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-cleanup-list-error";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("create bucket");
    }
    let sha_dir = SetDisks::get_multipart_sha_dir(bucket, "object.bin");
    let multipart_dir = temp_dirs[0].path().join(RUSTFS_META_MULTIPART_BUCKET);
    tokio::fs::create_dir_all(&multipart_dir)
        .await
        .expect("create multipart staging directory");
    tokio::fs::write(multipart_dir.join(&sha_dir), b"not a directory")
        .await
        .expect("replace one upload parent directory with a file");
    multipart_upload_paths_on_disk(disk_stores[0].clone(), bucket, "")
        .await
        .expect_err("the affected disk must fail directory enumeration");
    let listed = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("ordinary listing still accepts the remaining discovery quorum");
    assert!(listed.uploads.is_empty());
    let error = set_disks
        .ensure_no_multipart_uploads(bucket)
        .await
        .expect_err("a failed disk enumeration must prevent confirmation of an empty multipart namespace");
    assert!(
        matches!(&error, Error::InsufficientReadQuorum(error_bucket, error_path) if error_bucket == bucket && error_path.is_empty()),
        "the failed enumeration must produce a bucket-scoped read quorum error: {error:?}"
    );

    tokio::fs::remove_file(temp_dirs[0].path().join(RUSTFS_META_MULTIPART_BUCKET).join(sha_dir))
        .await
        .expect("remove the invalid directory entry");
    set_disks
        .ensure_no_multipart_uploads(bucket)
        .await
        .expect("all disks can confirm the empty namespace after repair");
}

#[tokio::test]
async fn multipart_absence_inspection_rejects_data_movement_uploads() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-cleanup-data-movement";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("create bucket");
    }
    let mut metadata = HashMap::new();
    rustfs_utils::http::insert_str(
        &mut metadata,
        rustfs_utils::http::SUFFIX_DATA_MOVEMENT_UPLOAD,
        format!("v1:{}:{}", Uuid::new_v4(), OffsetDateTime::now_utc().unix_timestamp_nanos()),
    );
    set_disks
        .new_multipart_upload(
            bucket,
            "object.bin",
            &ObjectOptions {
                data_movement: true,
                user_defined: metadata,
                ..Default::default()
            },
        )
        .await
        .expect("create data movement upload");
    assert!(matches!(set_disks.ensure_no_multipart_uploads(bucket).await, Err(Error::BucketNotEmpty(name)) if name == bucket));
}

#[tokio::test]
async fn multipart_absence_inspection_rejects_unreadable_ownership() {
    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-cleanup-corrupt";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("create bucket");
    }
    set_disks
        .new_multipart_upload(bucket, "object.bin", &ObjectOptions::default())
        .await
        .expect("create multipart upload");
    let mut corrupted = 0;
    for temp_dir in &temp_dirs {
        for path in multipart_meta_files_on_disk(temp_dir, "xl.meta").await {
            tokio::fs::write(path, b"invalid upload metadata")
                .await
                .expect("corrupt upload metadata");
            corrupted += 1;
        }
    }
    assert!(corrupted > 0, "upload metadata must exist before corruption");
    set_disks
        .ensure_no_multipart_uploads(bucket)
        .await
        .expect_err("unreadable upload ownership must block cleanup");
}

/// Regression (issue #5716): a single upload directory whose `xl.meta` was
/// destroyed (crash mid-write, torn disk state) must degrade to that upload
/// alone. Failing the whole ListMultipartUploads turns one piece of stale
/// debris into a permanent outage for every multipart client of the bucket.
#[tokio::test]
async fn list_multipart_uploads_skips_undecodable_upload_dirs() {
    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-corrupt-dir-bucket";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    let healthy = set_disks
        .new_multipart_upload(
            bucket,
            "healthy/object.bin",
            &ObjectOptions {
                // Keep the source time historical but distinct from the absent-time sentinel.
                mod_time: Some(OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(1)),
                ..Default::default()
            },
        )
        .await
        .expect("healthy multipart upload should be created");
    set_disks
        .new_multipart_upload(bucket, "debris/object.bin", &ObjectOptions::default())
        .await
        .expect("debris multipart upload should be created");

    // Destroy the debris upload's metadata on every disk, as an unclean
    // shutdown mid-create can. The directory stays listable while its
    // xl.meta no longer decodes.
    let debris_sha = SetDisks::get_multipart_sha_dir(bucket, "debris/object.bin");
    let mut corrupted = 0usize;
    for temp_dir in &temp_dirs {
        let sha_dir = temp_dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&debris_sha);
        for meta in multipart_meta_files_on_disk(temp_dir, "xl.meta").await {
            if meta.starts_with(sha_dir.to_string_lossy().as_ref()) {
                tokio::fs::write(&meta, b"not an xl.meta")
                    .await
                    .expect("corrupting xl.meta should succeed");
                corrupted += 1;
            }
        }
    }
    assert!(corrupted > 0, "the debris upload must exist on disk before corruption");

    let listed = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "healthy/", None, None, None, 1000, None)
        .await
        .expect("one undecodable upload dir must not fail the whole listing");
    assert_eq!(listed.uploads.len(), 1);
    assert_eq!(upload_uuid_suffix(&listed.uploads[0].upload_id), upload_uuid_suffix(&healthy.upload_id));

    let bucket_wide = set_disks
        .list_multipart_uploads_for_incarnation(bucket, "", None, None, None, 1000, None)
        .await
        .expect("bucket-wide listing must skip the undecodable upload dir");
    assert_eq!(bucket_wide.uploads.len(), 1);
    assert_eq!(
        upload_uuid_suffix(&bucket_wide.uploads[0].upload_id),
        upload_uuid_suffix(&healthy.upload_id)
    );
}

/// Companion boundary to `list_multipart_uploads_skips_undecodable_upload_dirs`:
/// corruption BELOW the discovery quorum must not hide the upload — the
/// surviving disks still identify it, so it stays listed.
#[tokio::test]
async fn list_multipart_uploads_survives_sub_quorum_corruption() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-partial-corrupt-bucket";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    let upload = set_disks
        .new_multipart_upload(bucket, "partial/object.bin", &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");

    // Exercise both a minority of corrupt replies and a tie between corruption
    // and the remaining readable metadata. Each list must resolve the real ID.
    let path = SetDisks::get_upload_id_dir(bucket, "partial/object.bin", &upload.upload_id);
    for disk in disk_stores.iter().take(2) {
        disk.write_all(
            RUSTFS_META_MULTIPART_BUCKET,
            &format!("{path}/xl.meta"),
            Bytes::from_static(b"not an xl.meta"),
        )
        .await
        .expect("replace one existing head and invalidate its cached metadata");
        let error = disk
            .read_version(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
            .await
            .expect_err("the damaged head must no longer return cached metadata");
        assert!(is_corrupt_upload_metadata_error(&error), "unexpected damage classification: {error:?}");
        let listed = set_disks
            .list_multipart_uploads_for_incarnation(bucket, "partial/", None, None, None, 1000, None)
            .await
            .expect("a readable upload survives corrupt replies");
        assert_eq!(listed.uploads.len(), 1);
        assert_eq!(upload_uuid_suffix(&listed.uploads[0].upload_id), upload_uuid_suffix(&upload.upload_id));
    }
}

/// Pins the degrade-vs-propagate classification (issue #5716 review): only
/// affirmative corruption may skip an upload during listing; every
/// transient fault shape must keep failing the listing so clients retry
/// instead of silently losing entries.
#[test]
fn corrupt_upload_metadata_classification_excludes_transient_faults() {
    for corrupt in [
        DiskError::FileCorrupt,
        DiskError::CorruptedFormat,
        DiskError::CorruptedBackend,
        DiskError::OutdatedXLMeta,
    ] {
        assert!(is_corrupt_upload_metadata_error(&corrupt), "{corrupt:?} is deterministic damage");
    }
    for transient in [
        DiskError::DiskNotFound,
        DiskError::Timeout,
        DiskError::FaultyDisk,
        DiskError::FaultyRemoteDisk,
        DiskError::DiskAccessDenied,
        DiskError::VolumeAccessDenied,
        DiskError::ErasureReadQuorum,
        DiskError::FileNotFound,
        DiskError::Io(std::io::Error::other("connection refused")),
    ] {
        assert!(
            !is_corrupt_upload_metadata_error(&transient),
            "{transient:?} must keep failing the listing"
        );
    }
}

/// Recursively collect every file named `file_name` under the multipart
/// staging bucket on a single disk. Used to observe whether a failed commit
/// left the per-part metadata intact for a retry.
async fn multipart_meta_files_on_disk(temp_dir: &TempDir, file_name: &str) -> Vec<String> {
    let mut found = Vec::new();
    let mut stack = vec![temp_dir.path().join(RUSTFS_META_MULTIPART_BUCKET)];
    while let Some(dir) = stack.pop() {
        let mut read_dir = match tokio::fs::read_dir(&dir).await {
            Ok(read_dir) => read_dir,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => continue,
            Err(err) => panic!("multipart dir {dir:?} should be listable: {err}"),
        };
        while let Some(entry) = read_dir.next_entry().await.expect("multipart dir entry should be readable") {
            let file_type = entry.file_type().await.expect("dir entry file type should be readable");
            if file_type.is_dir() {
                stack.push(entry.path());
            } else if entry.file_name().to_string_lossy() == file_name {
                found.push(entry.path().display().to_string());
            }
        }
    }
    found
}

/// Total number of `part.1.meta` files across every disk's multipart staging area.
async fn total_part1_meta(temp_dirs: &[TempDir]) -> usize {
    let mut n = 0;
    for dir in temp_dirs {
        n += multipart_meta_files_on_disk(dir, "part.1.meta").await.len();
    }
    n
}

async fn retained_native_multipart_original(
    disk: &DiskStore,
    slot: usize,
    bucket: &str,
    object: &str,
    upload_path: &str,
) -> Bytes {
    use crate::disk::multipart_source::{
        MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartSourceOperation, MultipartSourceRequest, MultipartSourceResponse,
    };

    let actual_id = disk
        .get_disk_id()
        .await
        .expect("read the actual physical disk ID")
        .expect("formatted disk ID");
    let inspected = disk
        .recover_multipart_source(MultipartSourceRequest {
            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
            path: upload_path.to_owned(),
            operation: MultipartSourceOperation::Inspect { lineage: None },
        })
        .await
        .expect("inspect the native state-owned original upload metadata");
    let MultipartSourceResponse::Inspected(inspection) = inspected else {
        panic!("Inspect must return an inspection");
    };
    assert_eq!(inspection.disk_id, actual_id);
    let snapshot = inspection.snapshot.expect("retained native source snapshot");
    assert_eq!(snapshot.disk_id, actual_id);
    assert_eq!(snapshot.physical_slot, slot);
    let original = inspection
        .original
        .expect("native publication retains an independent original");
    let info = rustfs_filemeta::get_file_info(
        &original,
        RUSTFS_META_MULTIPART_BUCKET,
        upload_path,
        "",
        rustfs_filemeta::FileInfoOpts {
            data: false,
            include_free_versions: false,
            include_part_checksums: true,
        },
    )
    .expect("decode the exact original bytes");
    assert_eq!(info.erasure.distribution.get(slot), Some(&info.erasure.index));
    assert_eq!(
        capture_source_condition(bucket, object, upload_path, &info, Uuid::new_v4())
            .expect("the original remains valid upload metadata")
            .lineage,
        snapshot.lineage,
        "the byte oracle belongs to this exact physical source lineage"
    );
    original
}

async fn assert_failed_complete_preserves_abort_authority(disk_count: usize, parity: usize) {
    use crate::set_disk::core::io_primitives::rename_fault_injection;
    use tokio::io::AsyncReadExt as _;

    for size in [8 * 1024 * 1024, 4096, 0] {
        let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity(disk_count, 0, parity).await;
        let bucket = "multipart-abort-authority";
        let object = format!("object-{disk_count}-{size}");
        make_bucket_on_all(&disks, bucket).await;
        let old_body = vec![0x41; 4096];
        set.put_object(
            bucket,
            &object,
            &mut PutObjReader::from_vec(old_body.clone()),
            &ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..Default::default()
            },
        )
        .await
        .expect("seed an existing inline destination");
        let body = vec![0x62; size];
        let (upload_id, parts) = stage_upload_with_create_opts(&set, bucket, &object, &body, &ObjectOptions::default()).await;
        let upload_path = SetDisks::get_upload_id_dir(bucket, &object, &upload_id);
        let (upload_info, _) = set
            .check_upload_id_exists(bucket, &object, &upload_id, true)
            .await
            .expect("read the staged layout");
        assert_eq!(upload_info.erasure.parity_blocks, parity);
        assert_eq!(upload_info.erasure.data_blocks, disk_count - parity);
        let mut authority = Vec::with_capacity(disk_count);
        for disk in &disks {
            authority.push(
                disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{upload_path}/{STORAGE_FORMAT_FILE}"))
                    .await
                    .expect("read acknowledged upload authority"),
            );
        }
        let successful = set.default_write_quorum() - 1;
        let failed = (successful..disk_count).collect::<Vec<_>>();
        let fault = rename_fault_injection::fail_rename_on(&object, &failed);
        let complete = set
            .clone()
            .complete_multipart_upload(bucket, &object, &upload_id, parts, &ObjectOptions::default())
            .await;
        drop(fault);
        assert!(matches!(complete, Err(StorageError::ErasureWriteQuorum)), "{complete:?}");
        for (index, disk) in disks.iter().enumerate() {
            let retained = retained_native_multipart_original(disk, index, bucket, &object, &upload_path).await;
            assert_eq!(
                retained, authority[index],
                "publication must retain the exact independent original metadata on disk {index}"
            );
        }
        set.abort_multipart_upload(bucket, &object, &upload_id, &ObjectOptions::default())
            .await
            .expect("healthy disks must reclaim the failed upload with full delete quorum");
        for dir in &dirs {
            assert!(
                !dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_path).exists(),
                "Abort must reclaim the upload on every disk"
            );
        }
        let mut reader = set
            .get_object_reader(bucket, &object, None, HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("failed Complete and Abort must preserve the previous object");
        let mut actual = Vec::new();
        reader
            .stream
            .read_to_end(&mut actual)
            .await
            .expect("read the complete previous object");
        assert_eq!(actual, old_body);
    }
}

#[tokio::test]
async fn failed_complete_preserves_abort_authority_ec2() {
    assert_failed_complete_preserves_abort_authority(4, 2).await;
}

#[tokio::test]
async fn failed_complete_preserves_abort_authority_ec12_4() {
    assert_failed_complete_preserves_abort_authority(16, 4).await;
}

#[tokio::test]
#[serial]
async fn successful_empty_complete_cannot_reopen_upload_when_cleanup_fails() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-completed-upload-terminal";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[], &ObjectOptions::default()).await;
    let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
    let (_, original_metadata) = set
        .check_upload_id_exists(bucket, object, &upload, true)
        .await
        .expect("capture original metadata for a late create replay");
    let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::AfterObjectPublication);
    let retry_parts = parts.clone();
    let complete_set = set.clone();
    let complete_upload = upload.clone();
    let complete = tokio::spawn(async move {
        complete_set
            .complete_multipart_upload(bucket, object, &complete_upload, parts, &ObjectOptions::default())
            .await
    });
    barrier.wait_until_paused().await;
    let original = {
        let mut current = set.disks.write().await;
        std::mem::replace(&mut *current, vec![None; disks.len()])
    };
    barrier.release();
    complete
        .await
        .expect("completion task")
        .expect("cleanup failure must not revoke a committed object");
    *set.disks.write().await = original;
    for (disk, metadata) in disks.iter().zip(original_metadata) {
        let late = disk
            .write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, metadata)
            .await;
        assert!(
            matches!(late, Err(DiskError::FileNotFound)),
            "late metadata must not recreate an active upload: {late:?}"
        );
    }
    let mut reader = PutObjReader::from_vec(vec![0x62; 4096]);
    let resent = set
        .put_object_part(bucket, object, &upload, 1, &mut reader, &ObjectOptions::default())
        .await;
    assert!(
        matches!(resent, Err(StorageError::InvalidUploadID(..))),
        "a completed upload must not accept new parts: {resent:?}"
    );
    let decoded = String::from_utf8(
        base64_simd::URL_SAFE_NO_PAD
            .decode_to_vec(upload.as_bytes())
            .expect("server upload ID"),
    )
    .expect("server upload ID text");
    for separator in ['/', '\\'] {
        let alias =
            base64_simd::URL_SAFE_NO_PAD.encode_to_string(format!("{decoded}{separator}{MULTIPART_RECOVERY_DIR}").as_bytes());
        let mut reader = PutObjReader::from_vec(vec![0x63; 4096]);
        assert!(
            matches!(
                set.put_object_part(bucket, object, &alias, 1, &mut reader, &ObjectOptions::default())
                    .await,
                Err(StorageError::InvalidUploadID(..))
            ),
            "an encoded path must not expose recovery metadata as an active upload"
        );
        assert!(
            matches!(
                set.abort_multipart_upload(bucket, object, &alias, &ObjectOptions::default())
                    .await,
                Err(StorageError::InvalidUploadID(..))
            ),
            "an encoded path must not remove another upload's authority"
        );
    }
    let current = set
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("committed empty object");
    assert_eq!(current.size, 0);
    let replay = set
        .clone()
        .complete_multipart_upload(bucket, object, &upload, retry_parts, &ObjectOptions::default())
        .await
        .expect("the completed object must remain replayable while recovery authority survives cleanup");
    assert!(replay.multipart_completion_replayed);
    assert_eq!(replay.data_dir, current.data_dir);
    assert_eq!(replay.mod_time, current.mod_time);
}

#[tokio::test]
async fn abort_authority_combines_primary_and_recovery_without_duplicate_votes() {
    let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity(16, 0, 4).await;
    let bucket = "multipart-authority-union";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x61; 4096], &ObjectOptions::default()).await;
    let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
    pin_historical_unmarked_upload(&disks, bucket, &path).await;
    for dir in &dirs[4..8] {
        let root = dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
        tokio::fs::create_dir(root.join(MULTIPART_RECOVERY_DIR))
            .await
            .expect("create recovery fixture");
        tokio::fs::rename(
            root.join(STORAGE_FORMAT_FILE),
            root.join(MULTIPART_RECOVERY_DIR).join(STORAGE_FORMAT_FILE),
        )
        .await
        .expect("move immutable authority");
    }
    for disk in &mut set.disks.write().await[8..] {
        *disk = None;
    }
    let (info, _) = set
        .check_multipart_upload_path_exists(bucket, object, &upload, &path, MultipartMetadataQuorum::Read, true)
        .await
        .expect("four primary plus four recovery copies reach metadata read quorum");
    assert_eq!(info.name, path);
    assert_eq!(info.erasure.data_blocks, 12);
    for dir in &dirs[..4] {
        let root = dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
        tokio::fs::create_dir(root.join(MULTIPART_RECOVERY_DIR))
            .await
            .expect("create duplicate fixture");
        tokio::fs::copy(
            root.join(STORAGE_FORMAT_FILE),
            root.join(MULTIPART_RECOVERY_DIR).join(STORAGE_FORMAT_FILE),
        )
        .await
        .expect("duplicate metadata on the same voter");
    }
    for disk in &mut set.disks.write().await[4..8] {
        *disk = None;
    }
    assert!(
        set.check_multipart_upload_path_exists(bucket, object, &upload, &path, MultipartMetadataQuorum::Read, true)
            .await
            .is_err(),
        "two files on each of four disks must not count as eight voters"
    );
}

#[tokio::test]
async fn orphan_cleanup_refuses_retained_recovery_authority() {
    let (dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-recovery-not-orphan";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;
    let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x61; 4096], &ObjectOptions::default()).await;
    let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
    for dir in &dirs {
        let root = dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
        tokio::fs::create_dir(root.join(MULTIPART_RECOVERY_DIR))
            .await
            .expect("create recovery fixture");
        tokio::fs::rename(
            root.join(STORAGE_FORMAT_FILE),
            root.join(MULTIPART_RECOVERY_DIR).join(STORAGE_FORMAT_FILE),
        )
        .await
        .expect("retain authority without an active upload");
    }
    assert!(
        set.lock_orphan_multipart_cleanup(bucket, object, &upload, &ObjectOptions::default(), &[])
            .await
            .is_err(),
        "root metadata absence cannot turn recoverable staging into an orphan"
    );
    for dir in &dirs {
        tokio::fs::remove_dir_all(
            dir.path()
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(&path)
                .join(MULTIPART_RECOVERY_DIR),
        )
        .await
        .expect("remove the test-only authority witness");
    }
    for dir in &dirs {
        tokio::fs::write(
            dir.path()
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(&path)
                .join(MULTIPART_COMMIT_METADATA_FILE),
            b"unknown preparation",
        )
        .await
        .expect("create unknown prepared metadata");
    }
    assert!(
        set.lock_orphan_multipart_cleanup(bucket, object, &upload, &ObjectOptions::default(), &[])
            .await
            .is_err(),
        "unknown prepared metadata is not proof of an orphan"
    );
    for dir in &dirs {
        tokio::fs::remove_file(
            dir.path()
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(&path)
                .join(MULTIPART_COMMIT_METADATA_FILE),
        )
        .await
        .expect("remove test-only prepared metadata");
    }
    let cleanup = set
        .lock_orphan_multipart_cleanup(bucket, object, &upload, &ObjectOptions::default(), &[])
        .await
        .expect("the same fixture is eligible once all authority is truly absent");
    assert!(
        cleanup
            .delete(bucket, object, &ObjectOptions::default())
            .await
            .expect("clean proven orphan")
    );
}

struct TestCompletionAuthorization {
    allowed: std::sync::atomic::AtomicBool,
    calls: std::sync::atomic::AtomicUsize,
    expected_marker: Option<&'static str>,
}

#[async_trait::async_trait]
impl crate::storage_api_contracts::multipart::MultipartCompletionAuthorization for TestCompletionAuthorization {
    type Error = Error;

    async fn authorize(&self, metadata: &HashMap<String, String>) -> Result<()> {
        if let Some(expected) = self.expected_marker {
            assert_eq!(metadata.get("authorization-source").map(String::as_str), Some(expected));
        }
        self.calls.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.allowed.load(std::sync::atomic::Ordering::SeqCst) {
            Ok(())
        } else {
            Err(Error::PrefixAccessDenied("bucket".to_string(), "object".to_string()))
        }
    }
}

#[tokio::test]
async fn completion_authorizes_selected_source_and_historical_replay_before_part_comparison() {
    use std::sync::atomic::Ordering;
    for versioned in [false, true] {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "completion-authorization";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let create_opts = ObjectOptions {
            versioned,
            user_defined: HashMap::from([("authorization-source".to_string(), "original".to_string())]),
            ..Default::default()
        };
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[0x61; 4096], &create_opts).await;
        let gate = Arc::new(TestCompletionAuthorization {
            allowed: std::sync::atomic::AtomicBool::new(false),
            calls: std::sync::atomic::AtomicUsize::new(0),
            expected_marker: Some("original"),
        });
        let opts = ObjectOptions {
            multipart_completion_authorization: Some(gate.clone()),
            ..create_opts.clone()
        };
        let denied = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
            .await;
        assert!(matches!(denied, Err(Error::PrefixAccessDenied(..))));
        assert!(set.get_multipart_info(bucket, object, &upload, &create_opts).await.is_ok());
        gate.allowed.store(true, Ordering::SeqCst);
        let committed = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
            .await
            .expect("authorized commit");
        if versioned {
            let other_opts = ObjectOptions {
                user_defined: HashMap::from([("authorization-source".to_string(), "other".to_string())]),
                ..create_opts.clone()
            };
            let (other_upload, other_parts) =
                stage_upload_with_create_opts(&set, bucket, object, &[0x62; 4096], &other_opts).await;
            set.clone()
                .complete_multipart_upload(bucket, object, &other_upload, other_parts, &other_opts)
                .await
                .expect("new current version");
        }
        gate.allowed.store(false, Ordering::SeqCst);
        let mut guessed_parts = parts.clone();
        guessed_parts[0].etag = Some("guessed-part-etag".to_string());
        let denied = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, guessed_parts, &opts)
            .await;
        assert!(
            matches!(denied, Err(Error::PrefixAccessDenied(..))),
            "authorization must precede InvalidPart disclosure"
        );
        gate.allowed.store(true, Ordering::SeqCst);
        let replay_opts = ObjectOptions {
            want_checksum: Some(rustfs_rio::Checksum {
                checksum_type: rustfs_rio::ChecksumType::SHA256,
                encoded: "a-guess-is-not-compared-on-replay".to_string(),
                ..Default::default()
            }),
            ..opts
        };
        let replay = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &replay_opts)
            .await
            .expect("authorized replay");
        assert!(replay.multipart_completion_replayed);
        assert_eq!(replay.version_id, committed.version_id);
        assert_eq!(replay.etag, committed.etag);
        assert!(gate.calls.load(Ordering::SeqCst) >= 4);
    }
}

#[tokio::test]
async fn completion_replay_requires_write_quorum_after_uncertain_publication() {
    use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};

    for (disk_count, parity) in [(4, 2), (16, 4)] {
        let (_dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity(disk_count, 0, parity).await;
        let bucket = "multipart-uncertain-replay";
        let object = "multipart-uncertain-replay-object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &[], &ObjectOptions::default()).await;
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let mut originals = Vec::with_capacity(disk_count);
        for disk in &disks {
            originals.push(
                disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{upload_path}/{STORAGE_FORMAT_FILE}"))
                    .await
                    .expect("read acknowledged upload bytes before the interrupted completion"),
            );
        }
        let successful = set.default_write_quorum() - 1;
        let failed = (successful..disk_count).collect::<Vec<_>>();
        let rename_fault = rename_fault_injection::fail_rename_on(object, &failed);
        let coordinator_fault = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
        set.clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &ObjectOptions::default())
            .await
            .expect_err("an interrupted coordinator must not acknowledge a below-quorum publication");
        drop(coordinator_fault);
        drop(rename_fault);
        let readable = set
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect("the uncertain minority deliberately reaches the empty-object read quorum");
        assert_eq!(readable.data_blocks, disk_count - parity);
        let replay = set
            .replay_completed_multipart_upload(bucket, object, &upload, &parts, None, &ObjectOptions::default())
            .await;
        assert!(matches!(replay, Err(StorageError::InsufficientWriteQuorum(..))), "{replay:?}");
        for (slot, disk) in disks.iter().enumerate() {
            assert_eq!(
                retained_native_multipart_original(disk, slot, bucket, object, &upload_path).await,
                originals[slot],
                "uncertain replay must retain every actual source's original bytes"
            );
        }
    }
}

#[tokio::test]
async fn abort_legacy_partial_publication_requires_read_quorum() {
    for remaining in [8, 7, 5] {
        let (dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity(16, 0, 4).await;
        let bucket = "multipart-legacy-abort-authority";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, _) = stage_upload_with_create_opts(&set, bucket, object, &[0x61; 4096], &ObjectOptions::default()).await;
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let (upload_info, _) = set
            .check_upload_id_exists(bucket, object, &upload, true)
            .await
            .expect("read the legacy fixture layout");
        assert_eq!(upload_info.erasure.data_blocks, 12);
        assert_eq!(upload_info.erasure.parity_blocks, 4);
        assert_eq!(upload_info.size, 0);
        pin_historical_unmarked_upload(&disks, bucket, &upload_path).await;
        // Older peers consume xl.meta during publication. Model their
        // result without granting authority to a minority. Empty upload
        // metadata uses half-set read quorum; deletion still needs twelve.
        for disk in &disks[remaining..] {
            disk.delete(
                RUSTFS_META_MULTIPART_BUCKET,
                &format!("{upload_path}/{STORAGE_FORMAT_FILE}"),
                crate::disk::DeleteOptions::default(),
            )
            .await
            .expect("consume legacy metadata through disk cache invalidation");
        }
        let present = dirs
            .iter()
            .filter(|dir| {
                dir.path()
                    .join(RUSTFS_META_MULTIPART_BUCKET)
                    .join(&upload_path)
                    .join(STORAGE_FORMAT_FILE)
                    .exists()
            })
            .count();
        assert_eq!(present, remaining, "legacy fixture must remove the intended metadata files");
        let current_disks = set.disks.read().await.clone();
        let (metadata, errors) = SetDisks::read_all_fileinfo(
            &current_disks,
            bucket,
            RUSTFS_META_MULTIPART_BUCKET,
            &upload_path,
            "",
            false,
            false,
            false,
        )
        .await
        .expect("read legacy metadata observations");
        assert_eq!(errors.iter().filter(|error| error.is_none()).count(), remaining, "{errors:?}");
        if remaining == 8 {
            assert_eq!(SetDisks::object_quorum_from_meta(&metadata, &errors, 4), Ok((8, 9)));
        } else {
            assert!(SetDisks::object_quorum_from_meta(&metadata, &errors, 4).is_err());
        }
        let aborted = set
            .abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
            .await;
        if remaining == 8 {
            aborted.expect("read-quorum legacy authority can authorize full-quorum deletion");
        } else {
            assert!(matches!(aborted, Err(StorageError::ErasureWriteQuorum)), "{aborted:?}");
        }
        for dir in &dirs {
            assert_eq!(
                dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&upload_path).exists(),
                remaining < 8,
                "below-read-quorum authority must not delete any staging"
            );
        }
    }
}

#[tokio::test]
async fn multipart_retention_bounds_destination_metadata_probes() {
    use crate::set_disk::core::io_primitives::disk_call_counters;

    for (disk_count, parity) in [(4, 2), (16, 4)] {
        for size in [4096, 0] {
            let (_dirs, disks, set) = hermetic_set_disks_for_pool_with_default_parity(disk_count, 0, parity).await;
            let bucket = "multipart-retention-cost";
            let object = format!("cost-{disk_count}-{size}");
            make_bucket_on_all(&disks, bucket).await;
            let (upload, parts) =
                stage_upload_with_create_opts(&set, bucket, &object, &vec![0x61; size], &ObjectOptions::default()).await;
            let calls = disk_call_counters::observe(&object);
            set.clone()
                .complete_multipart_upload(bucket, &object, &upload, parts.clone(), &ObjectOptions::default())
                .await
                .expect("first completion should succeed");
            let first = calls.total(disk_call_counters::KIND_READ_VERSION);
            let limit = u64::try_from(disk_count).expect("fixture disk count fits the call counter");
            assert_eq!(first, 0, "healthy first Complete must not add a destination metadata probe");
            let replay = set
                .clone()
                .complete_multipart_upload(bucket, &object, &upload, parts, &ObjectOptions::default())
                .await
                .expect("completion replay should succeed with write-quorum proof");
            assert!(replay.multipart_completion_replayed);
            let replay_reads = calls.total(disk_call_counters::KIND_READ_VERSION) - first;
            assert!(
                (limit..=2 * limit).contains(&replay_reads),
                "replay must corroborate all disks with at most two destination fan-outs: {replay_reads}"
            );
            eprintln!("MPU metadata cost: disks={disk_count}, bytes={size}, first={first}, replay={replay_reads}");
        }
    }
}

/// backlog#946: `complete_multipart_upload` must clean up the stale
/// `part.N.meta` files only *after* the authoritative `rename_data` commit
/// succeeds. If the commit fails write quorum, the upload directory has to
/// keep its `part.N.meta` so a retried CompleteMultipartUpload can still read
/// the parts; deleting them beforehand permanently strands the upload.
///
/// Reject every rename-data slot after part validation so no disk moves
/// staging. Unlike chmod, the existing fault seam also works as root and
/// on Windows. Deleting part metadata before this boundary breaks retry.
#[tokio::test]
async fn complete_multipart_keeps_part_meta_when_commit_fails_for_retry() {
    use crate::set_disk::core::io_primitives::rename_fault_injection;
    use tokio::io::AsyncReadExt as _;

    let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-commit-retry-bucket";
    let object = "multipart-commit-retry-object";
    for disk in &disk_stores {
        disk.make_volume(bucket).await.expect("bucket volume should be created");
    }

    let upload = set_disks
        .new_multipart_upload(bucket, object, &ObjectOptions::default())
        .await
        .expect("multipart upload should be created");

    // Upload one full, valid part while every disk is online. A single part
    // is the last part, so the minimum-part-size gate does not apply and a
    // small payload keeps the test fast.
    let part_size = 4096usize;
    let mut reader = PutObjReader::new(
        HashReader::from_stream(Cursor::new(vec![9u8; part_size]), part_size as i64, part_size as i64, None, None, false)
            .expect("hash reader should be constructed"),
    );
    let part_info = set_disks
        .put_object_part(bucket, object, &upload.upload_id, 1, &mut reader, &ObjectOptions::default())
        .await
        .expect("uploading the part should succeed");

    // Every disk must hold part.1.meta in the staging area now.
    let before = total_part1_meta(&temp_dirs).await;
    assert_eq!(before, temp_dirs.len(), "the uploaded part must write part.1.meta to every disk");

    let fault = rename_fault_injection::fail_rename_on(object, &[0, 1, 2, 3]);

    let completed = set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload.upload_id,
            vec![CompletePart {
                part_num: part_info.part_num,
                etag: part_info.etag.clone(),
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await;

    drop(fault);

    assert!(
        completed.is_err(),
        "commit must fail when every rename-data slot is rejected, got {completed:?}"
    );

    // Regression assertion: the failed commit must NOT have deleted the
    // staging part.1.meta. Old code cleaned up before rename_data and would
    // leave zero here, permanently breaking a retried CompleteMultipartUpload.
    let after = total_part1_meta(&temp_dirs).await;
    assert_eq!(
        after,
        temp_dirs.len(),
        "part.1.meta must survive a failed commit so CompleteMultipartUpload stays retryable"
    );
    set_disks
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload.upload_id,
            vec![CompletePart {
                part_num: part_info.part_num,
                etag: part_info.etag,
                ..Default::default()
            }],
            &ObjectOptions::default(),
        )
        .await
        .expect("Complete must actually succeed after the rejected mutations are removed");
    let mut reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("read the retried completion");
    let mut actual = Vec::new();
    reader
        .stream
        .read_to_end(&mut actual)
        .await
        .expect("read the complete retried body");
    assert_eq!(actual, vec![9u8; part_size]);
}

#[test]
fn reduce_quorum_part_numbers_only_keeps_parts_present_on_quorum_of_drives() {
    let object_parts = vec![
        vec![
            "part.1".to_string(),
            "part.1.meta".to_string(),
            "part.2".to_string(),
            "part.2.meta".to_string(),
        ],
        vec![
            "part.1".to_string(),
            "part.1.meta".to_string(),
            "part.3".to_string(),
            "part.3.meta".to_string(),
        ],
        vec![
            "part.1".to_string(),
            "part.1.meta".to_string(),
            "part.2".to_string(),
            "part.2.meta".to_string(),
        ],
    ];

    let parts = reduce_quorum_part_numbers(object_parts, 2);
    assert_eq!(parts, vec![1, 2]);
}

fn test_multipart_fileinfo(object: &str, data_blocks: usize, parity_blocks: usize, index: usize) -> FileInfo {
    let mut file_info = FileInfo::new(object, data_blocks, parity_blocks);
    file_info.erasure.index = index;
    file_info.data_dir = Some(Uuid::new_v4());
    file_info
}

#[test]
fn upload_id_write_quorum_fails_when_only_read_quorum_metadata_is_visible() {
    let parts_metadata = vec![
        test_multipart_fileinfo("bucket/object", 2, 2, 1),
        test_multipart_fileinfo("bucket/object", 2, 2, 2),
        FileInfo::default(),
        FileInfo::default(),
    ];
    let errs = vec![None, None, Some(DiskError::DiskNotFound), Some(DiskError::DiskNotFound)];

    let (read_quorum, write_quorum) =
        SetDisks::object_quorum_from_meta(&parts_metadata, &errs, 2).expect("read quorum should resolve metadata geometry");

    assert_eq!(read_quorum, 2);
    assert_eq!(write_quorum, 3);
    assert!(reduce_read_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, read_quorum as usize).is_none());

    let err = reduce_write_quorum_errs(&errs, OBJECT_OP_IGNORED_ERRS, write_quorum as usize)
        .expect("write quorum should fail with only two writable metadata copies");

    assert_eq!(err, DiskError::ErasureWriteQuorum);
}

#[test]
fn upload_id_all_not_found_maps_to_invalid_upload_id() {
    let parts_metadata = vec![
        FileInfo::default(),
        FileInfo::default(),
        FileInfo::default(),
        FileInfo::default(),
    ];
    let errs = vec![
        Some(DiskError::FileNotFound),
        Some(DiskError::FileNotFound),
        Some(DiskError::FileNotFound),
        Some(DiskError::FileNotFound),
    ];

    let err = SetDisks::object_quorum_from_meta(&parts_metadata, &errs, 2)
        .map(|_| ())
        .map_err(|err| map_upload_id_metadata_error("bucket", "object", "upload-id", err))
        .expect_err("all missing upload metadata should remain an invalid upload id");

    assert!(matches!(err, StorageError::InvalidUploadID(bucket, object, upload_id)
        if bucket == "bucket" && object == "object" && upload_id == "upload-id"));
}

fn test_multipart_upload(object: &str, upload_id: &str) -> MultipartInfo {
    MultipartInfo {
        bucket: "bucket".to_string(),
        object: object.to_string(),
        upload_id: upload_id.to_string(),
        initiated: None,
        ..Default::default()
    }
}

#[test]
fn paginate_upload_page_caps_at_max_uploads_and_probes_truncation() {
    // max_uploads = N (3) with N + 1 (4) uploads must return exactly N,
    // report truncation, and expose the last returned id as the next marker.
    let uploads: Vec<MultipartInfo> = (0..4).map(|i| test_multipart_upload("obj", &format!("u{i}"))).collect();

    let (page, is_truncated, next_upload_id_marker) = paginate_upload_page(&uploads, 3);

    assert_eq!(page.len(), 3);
    assert!(is_truncated);
    assert_eq!(next_upload_id_marker.as_deref(), Some("u2"));
    // The overflow element `u3` is only a truncation probe and must not leak
    // into the returned page.
    assert!(page.iter().all(|upload| upload.upload_id != "u3"));
}

#[test]
fn paginate_upload_page_reports_complete_when_within_cap() {
    let uploads: Vec<MultipartInfo> = (0..3).map(|i| test_multipart_upload("obj", &format!("u{i}"))).collect();

    let (page, is_truncated, next_upload_id_marker) = paginate_upload_page(&uploads, 3);

    assert_eq!(page.len(), 3);
    assert!(!is_truncated);
    assert!(next_upload_id_marker.is_none());
}

#[test]
fn paginate_upload_page_marker_resumes_without_loss() {
    let uploads: Vec<MultipartInfo> = (0..4).map(|i| test_multipart_upload("obj", &format!("u{i}"))).collect();

    // First page stops at the cap and hands back `u2` as the resume marker.
    let (first, first_truncated, first_marker) = paginate_upload_page(&uploads, 3);
    assert!(first_truncated);
    assert_eq!(first_marker.as_deref(), Some("u2"));

    // The caller applies the marker offset (drops through `u2`) and pages the
    // remainder; the final upload must appear exactly once.
    let resume_offset = uploads
        .iter()
        .position(|u| u.upload_id == "u2")
        .expect("marker must be present")
        + 1;
    let (second, second_truncated, _) = paginate_upload_page(&uploads[resume_offset..], 3);
    assert!(!second_truncated);
    assert_eq!(second.len(), 1);
    assert_eq!(second[0].upload_id, "u3");

    let paged: Vec<&str> = first.iter().chain(second.iter()).map(|u| u.upload_id.as_str()).collect();
    assert_eq!(paged, vec!["u0", "u1", "u2", "u3"]);
}

#[test]
fn completed_multipart_upload_match_requires_same_upload_and_parts() {
    let upload_id = "upload-1";
    let mut metadata = HashMap::new();
    insert_str(&mut metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID, upload_id.to_string());
    let parts = vec![ObjectPartInfo {
        number: 1,
        etag: "abc".to_string(),
        ..Default::default()
    }];
    let requested = vec![CompletePart {
        part_num: 1,
        etag: Some("\"abc\"".to_string()),
        ..Default::default()
    }];

    assert!(
        completed_multipart_upload_matches(&metadata, &parts, false, upload_id, &requested, "bucket", "object")
            .expect("quoted ETag must match the stored part")
    );
    let wrong_etag = vec![CompletePart {
        part_num: 1,
        etag: Some("def".to_string()),
        ..Default::default()
    }];
    assert!(matches!(
        completed_multipart_upload_matches(&metadata, &parts, false, upload_id, &wrong_etag, "bucket", "object"),
        Err(StorageError::InvalidPart(1, _, _))
    ));
    assert!(
        !completed_multipart_upload_matches(&metadata, &parts, false, "other-upload", &requested, "bucket", "object")
            .expect("a different upload id is not this completion")
    );
    assert!(
        !completed_multipart_upload_matches(&metadata, &parts, true, upload_id, &requested, "bucket", "object")
            .expect("a delete marker is not the completed object")
    );

    metadata.insert(
        format!(
            "{}{}",
            rustfs_utils::http::MINIO_INTERNAL_PREFIX,
            rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID
        ),
        "disagrees".to_string(),
    );
    assert!(
        matches!(
            completed_multipart_upload_matches(&metadata, &parts, false, upload_id, &requested, "bucket", "object"),
            Err(StorageError::FileCorrupt)
        ),
        "conflicting internal upload ids must fail closed"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retried_complete_multipart_upload_returns_the_committed_object() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-complete-retry";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let payload = vec![0x11; 4096];
    let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &payload, &ObjectOptions::default()).await;
    let first = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), &ObjectOptions::default())
        .await
        .expect("the first completion should publish the object");
    assert!(!first.multipart_completion_replayed, "the first completion publishes a new object");
    assert_eq!(
        rustfs_utils::http::get_consistent_str(&first.user_defined, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID),
        Some(upload_id.as_str()),
        "the completed object must record the upload id"
    );

    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    for disk in &disk_stores {
        assert!(
            matches!(
                disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &upload_path, -1).await,
                Err(DiskError::FileNotFound)
            ),
            "the tag replay must use the native anchor after source cleanup"
        );
    }
    let tags = "stage=fresh&writer=put-object-tags";
    let tagged = set_disks
        .put_object_tags(bucket, object, tags, &ObjectOptions::default())
        .await
        .expect("real tag writer updates the completed object");
    assert_eq!(tagged.version_id, first.version_id);
    assert_eq!(tagged.etag, first.etag);
    assert_eq!(tagged.data_dir, first.data_dir);
    assert_eq!(tagged.mod_time, first.mod_time);
    let mut tagged_metadata = Vec::new();
    for disk in &disk_stores {
        tagged_metadata.push(
            disk.read_all(bucket, &format!("{object}/xl.meta"))
                .await
                .expect("snapshot actual tag update"),
        );
    }

    let mut quoted_parts = parts.clone();
    quoted_parts[0].etag = quoted_parts[0].etag.as_ref().map(|etag| format!("\"{etag}\""));
    let retried = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, quoted_parts, &ObjectOptions::default())
        .await
        .expect("a retry with the same upload id and parts must succeed");
    assert!(retried.multipart_completion_replayed);
    assert_eq!(retried.etag, first.etag);
    assert_eq!(retried.size, first.size);
    assert_eq!(retried.version_id, first.version_id);
    assert_eq!(retried.user_tags.as_str(), tags);
    assert_eq!(
        set_disks
            .get_object_tags(bucket, object, &ObjectOptions::default())
            .await
            .expect("fresh tags after replay"),
        tags
    );
    for (slot, disk) in disk_stores.iter().enumerate() {
        assert_eq!(
            disk.read_all(bucket, &format!("{object}/xl.meta"))
                .await
                .expect("post-replay physical metadata"),
            tagged_metadata[slot],
            "replay must not undo tags or rewrite metadata"
        );
        let versions = FileMeta::load(&tagged_metadata[slot])
            .expect("tagged metadata envelope")
            .get_all_file_info_versions(bucket, object, true)
            .expect("tagged physical versions");
        assert_eq!(versions.versions.len(), 1, "tagged completion replay never adds a version");
    }
    let mut body_reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
        .await
        .expect("tagged completed body");
    let mut body = Vec::new();
    body_reader
        .stream
        .read_to_end(&mut body)
        .await
        .expect("whole body after tagged replay");
    assert_eq!(body, payload);

    let mismatched = parts.clone();
    let mut mismatched = mismatched;
    mismatched[0].etag = Some("not-the-part".to_string());
    let mismatch_err = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, mismatched, &ObjectOptions::default())
        .await
        .expect_err("a retry with a different part ETag must not pretend the upload is missing");
    assert!(matches!(mismatch_err, StorageError::InvalidPart(..)));

    let unknown = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, "not-a-real-upload", parts.clone(), &ObjectOptions::default())
        .await
        .expect_err("an unknown upload id must stay InvalidUploadID");
    assert!(matches!(unknown, StorageError::InvalidUploadID(..)));

    let mut reader = PutObjReader::from_vec(b"replaced".to_vec());
    set_disks
        .put_object(bucket, object, &mut reader, &ObjectOptions::default())
        .await
        .expect("an overwrite should replace the completed object");
    let overwritten = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts, &ObjectOptions::default())
        .await
        .expect_err("a retry after the object is no longer that upload must stay InvalidUploadID");
    assert!(matches!(overwritten, StorageError::InvalidUploadID(..)));
    let current = set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("the overwrite must remain readable");
    assert_eq!(current.size, b"replaced".len() as i64);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn concurrent_complete_multipart_upload_returns_one_object() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-complete-concurrent";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;

    let (upload_id, parts) =
        stage_upload_with_create_opts(&set_disks, bucket, object, &[0x22; 4096], &ObjectOptions::default()).await;
    let first_set = set_disks.clone();
    let second_set = set_disks.clone();
    let first_parts = parts.clone();
    let second_parts = parts.clone();
    let first_upload = upload_id.clone();
    let second_upload = upload_id.clone();
    let (first, second) = tokio::join!(
        async move {
            first_set
                .complete_multipart_upload(bucket, object, &first_upload, first_parts, &ObjectOptions::default())
                .await
        },
        async move {
            second_set
                .complete_multipart_upload(bucket, object, &second_upload, second_parts, &ObjectOptions::default())
                .await
        },
    );
    let first = first.expect("one completion must succeed");
    let second = second.expect("the duplicate completion must succeed");
    assert_eq!(first.etag, second.etag, "both completions must report the same ETag");
    assert_eq!(first.version_id, second.version_id);
    assert_eq!(
        usize::from(first.multipart_completion_replayed) + usize::from(second.multipart_completion_replayed),
        1
    );
    let info = set_disks
        .get_object_info(bucket, object, &ObjectOptions::default())
        .await
        .expect("the object must be readable after duplicate completion");
    assert_eq!(info.etag, first.etag);
    assert_eq!(info.size, 4096);
}

#[tokio::test]
async fn single_pool_multipart_completion_follows_future_marker_and_live_version() {
    use crate::storage_api_contracts::object::HTTPPreconditions;

    let (_dirs, disks, set) = hermetic_set_disks(8).await;
    let bucket = "multipart-version-order";
    let key = "doc.bin";
    make_bucket_on_all(&disks, bucket).await;
    let versioned = ObjectOptions {
        versioned: true,
        write_completion: crate::object_api::WriteCompletion::TailDrained,
        ..Default::default()
    };
    let future = OffsetDateTime::now_utc() + time::Duration::days(1);
    let marker = set
        .delete_object(
            bucket,
            key,
            ObjectOptions {
                mod_time: Some(future),
                ..versioned.clone()
            },
        )
        .await
        .expect("create a future delete marker");
    assert!(marker.delete_marker);
    assert_eq!(marker.mod_time, Some(future));

    let mut previous = future;
    for (byte, opts) in [
        (
            1,
            ObjectOptions {
                http_preconditions: Some(HTTPPreconditions {
                    if_none_match: Some("*".into()),
                    ..Default::default()
                }),
                ..versioned.clone()
            },
        ),
        (2, versioned.clone()),
        (
            3,
            ObjectOptions {
                versioned: false,
                version_suspended: true,
                ..versioned.clone()
            },
        ),
    ] {
        let create = if opts.version_suspended { &opts } else { &versioned };
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, key, &[byte; 4096], create).await;
        let completed = set
            .clone()
            .complete_multipart_upload(bucket, key, &upload, parts, &opts)
            .await
            .expect("publish a multipart version");
        let head = set
            .get_object_info(bucket, key, &versioned)
            .await
            .expect("read the current version");
        assert!(!head.delete_marker, "the earlier marker must not hide a completed upload");
        assert_eq!(head.version_id, completed.version_id);
        assert_eq!(head.etag, completed.etag);
        assert_eq!(head.version_id.expect("published version").is_nil(), opts.version_suspended);
        assert!(completed.mod_time.expect("generated timestamp") > previous);
        previous = head.mod_time.expect("current timestamp");
    }
}

#[tokio::test]
async fn single_pool_multipart_preserves_the_order_of_an_explicit_historical_target() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "multipart-historical-order";
    let key = "doc.bin";
    make_bucket_on_all(&disks, bucket).await;
    let versioned = ObjectOptions {
        versioned: true,
        write_completion: crate::object_api::WriteCompletion::TailDrained,
        ..Default::default()
    };
    let first = set
        .put_object(bucket, key, &mut PutObjReader::from_vec(vec![1]), &versioned)
        .await
        .expect("create the historical version");
    let current = set
        .put_object(
            bucket,
            key,
            &mut PutObjReader::from_vec(vec![2]),
            &ObjectOptions {
                mod_time: Some(OffsetDateTime::now_utc() + time::Duration::days(1)),
                ..versioned.clone()
            },
        )
        .await
        .expect("publish a newer version from a fast clock");
    let target = ObjectOptions {
        version_id: Some(first.version_id.expect("first version").to_string()),
        ..versioned.clone()
    };
    let (upload, parts) = stage_upload_with_create_opts(&set, bucket, key, &[3; 4096], &target).await;
    let completed = set
        .clone()
        .complete_multipart_upload(bucket, key, &upload, parts, &versioned)
        .await
        .expect("only Create specifies the historical target");
    assert_eq!(completed.version_id, first.version_id);
    let history = set
        .get_object_info(bucket, key, &target)
        .await
        .expect("read the replaced version");
    assert_eq!(history.etag, completed.etag);
    let head = set.get_object_info(bucket, key, &versioned).await.expect("current version");
    assert_eq!(head.version_id, current.version_id);
    assert_eq!(head.etag, current.etag);
}

#[tokio::test]
async fn versioned_complete_retry_returns_the_completed_version() {
    let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
    let bucket = "multipart-complete-versioned";
    let object = "object";
    make_bucket_on_all(&disk_stores, bucket).await;
    let versioned = ObjectOptions {
        versioned: true,
        ..Default::default()
    };

    let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &[0x33; 4096], &versioned).await;
    let completed = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), &versioned)
        .await
        .expect("versioned completion should publish a version");
    let completed_version = completed.version_id.expect("versioned completion assigns a version id");

    let mut reader = PutObjReader::from_vec(b"newer-version".to_vec());
    let successor = set_disks
        .put_object(bucket, object, &mut reader, &versioned)
        .await
        .expect("a later versioned put should add a version");
    assert_ne!(successor.version_id, Some(completed_version));
    let upload_path = SetDisks::get_upload_id_dir(bucket, object, &upload_id);
    for disk in &disk_stores {
        assert!(
            matches!(
                disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &upload_path, -1).await,
                Err(DiskError::FileNotFound)
            ),
            "historical tag replay must use the durable native anchor"
        );
    }
    let completed_opts = ObjectOptions {
        version_id: Some(completed_version.to_string()),
        ..versioned.clone()
    };
    let tags = "version=completed&stage=fresh";
    let tagged = set_disks
        .put_object_tags(bucket, object, tags, &completed_opts)
        .await
        .expect("tag the actual historical completed version");
    assert_eq!(tagged.version_id, Some(completed_version));
    assert_eq!(tagged.etag, completed.etag);
    assert_eq!(tagged.data_dir, completed.data_dir);
    assert_eq!(tagged.mod_time, completed.mod_time);
    let mut tagged_metadata = Vec::new();
    for disk in &disk_stores {
        tagged_metadata.push(
            disk.read_all(bucket, &format!("{object}/xl.meta"))
                .await
                .expect("tagged historical version stack"),
        );
    }

    let retried = set_disks
        .clone()
        .complete_multipart_upload(bucket, object, &upload_id, parts, &versioned)
        .await
        .expect("the retry must still find the version this upload published");
    assert!(retried.multipart_completion_replayed);
    assert_eq!(retried.etag, completed.etag);
    assert_eq!(retried.version_id, Some(completed_version));
    assert_eq!(retried.user_tags.as_str(), tags);
    assert_eq!(
        set_disks
            .get_object_tags(bucket, object, &completed_opts)
            .await
            .expect("historical tags after replay"),
        tags
    );
    for (slot, disk) in disk_stores.iter().enumerate() {
        assert_eq!(
            disk.read_all(bucket, &format!("{object}/xl.meta"))
                .await
                .expect("unchanged tagged version stack"),
            tagged_metadata[slot],
            "replay must preserve fresh historical tags and the successor"
        );
        let versions = FileMeta::load(&tagged_metadata[slot])
            .expect("tagged version envelope")
            .get_all_file_info_versions(bucket, object, true)
            .expect("physical tagged versions");
        assert_eq!(versions.versions.len(), 2, "only the original completion and successor remain");
        assert_eq!(
            versions
                .versions
                .iter()
                .filter(|fi| fi.version_id == Some(completed_version))
                .count(),
            1
        );
        assert_eq!(
            versions
                .versions
                .iter()
                .filter(|fi| fi.version_id == successor.version_id)
                .count(),
            1
        );
    }
    let mut body_reader = set_disks
        .get_object_reader(bucket, object, None, HeaderMap::new(), &completed_opts)
        .await
        .expect("historical completed body after tags");
    let mut body = Vec::new();
    body_reader
        .stream
        .read_to_end(&mut body)
        .await
        .expect("whole historical body after tagged replay");
    assert_eq!(body, vec![0x33; 4096]);

    let latest = set_disks
        .get_object_info(bucket, object, &versioned)
        .await
        .expect("the latest version must stay the successor put");
    assert_eq!(latest.version_id, successor.version_id);
    assert_ne!(latest.etag, completed.etag);
}

/// Crash-consistency for the two `complete_multipart_upload` commit windows.
///
/// rustfs/backlog#864: a fault that interrupts a completion must never mutate
/// an already-committed object; the object must read back as the whole old
/// version or the whole new version, never a torn mix, and the upload must
/// stay recoverable.
///
/// [`CrashPoint::MultipartBeforeCommitRename`] fires after the upload is fully
/// staged and locked but before the authoritative `rename_data` commit: a
/// prior committed version survives byte-for-byte and the upload is retryable.
/// [`CrashPoint::MultipartAfterCommitBeforePartsCleanup`] fires after the
/// commit lands but before the stale `part.N.meta` cleanup: the new version is
/// readable and the un-reclaimed staging is harmless and reclaimable.
mod crash_consistency {
    use super::*;
    use crate::crash_inject::{self, CrashPoint};
    use http::HeaderMap;

    /// 1 MiB keeps every object off the 128 KiB inline fast path, so the
    /// commit moves real erasure shards through `rename_data`.
    const PART_SIZE: usize = 1 << 20;

    fn payload(fill: u8) -> Vec<u8> {
        vec![fill; PART_SIZE]
    }

    async fn stage_upload(set_disks: &Arc<SetDisks>, bucket: &str, object: &str, content: &[u8]) -> (String, Vec<CompletePart>) {
        stage_upload_with_create_opts(set_disks, bucket, object, content, &ObjectOptions::default()).await
    }

    async fn rewrite_staged_upload_version_id(
        set_disks: &Arc<SetDisks>,
        bucket: &str,
        object: &str,
        upload_id: &str,
        version_id: Option<Uuid>,
    ) {
        let upload_id_path = SetDisks::get_upload_id_dir(bucket, object, upload_id);
        let disks = set_disks.disks.read().await.clone();
        let (fi, mut files_metas) = set_disks
            .check_upload_id_exists(bucket, object, upload_id, true)
            .await
            .expect("staged upload metadata should be readable");
        for meta in files_metas.iter_mut() {
            meta.version_id = version_id;
        }
        let (disks, files_metas) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&disks, &files_metas, &fi);
        SetDisks::write_unique_file_info(
            &disks,
            bucket,
            RUSTFS_META_MULTIPART_BUCKET,
            &upload_id_path,
            &files_metas,
            fi.write_quorum(set_disks.default_write_quorum()),
        )
        .await
        .expect("staged upload metadata should be rewritten");
    }

    async fn complete(
        set_disks: &Arc<SetDisks>,
        bucket: &str,
        object: &str,
        upload_id: &str,
        parts: Vec<CompletePart>,
    ) -> Result<ObjectInfo> {
        set_disks
            .clone()
            .complete_multipart_upload(bucket, object, upload_id, parts, &ObjectOptions::default())
            .await
    }

    /// Receiver-side LWW on the multipart replication transport
    /// (rustfs/backlog#1953): a metadata-only replication of a multipart
    /// source object rides CreateMultipartUpload (category values in the
    /// upload metadata) + CompleteMultipartUpload (category timestamps in
    /// the complete options). A stale inbound tagging timestamp must not
    /// overwrite a newer locally-tagged destination version.
    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_stale_replication_tags_keep_local() {
        use rustfs_utils::http::headers::AMZ_OBJECT_TAGGING;
        use rustfs_utils::http::{SUFFIX_TAGGING_TIMESTAMP, get_str};
        use time::format_description::well_known::Rfc3339;

        const T_OLD: &str = "2026-01-01T00:00:00Z";
        const T_LOCAL: &str = "2026-02-01T00:00:00Z";

        let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-replication-lww-bucket";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;

        // Local destination version with newer tags.
        let version_id = Uuid::new_v4();
        let mut local_metadata = HashMap::new();
        local_metadata.insert(AMZ_OBJECT_TAGGING.to_string(), "site=local".to_string());
        rustfs_utils::http::insert_str(&mut local_metadata, SUFFIX_TAGGING_TIMESTAMP, T_LOCAL.to_string());
        let mut local_reader = PutObjReader::from_vec(b"local body".to_vec());
        set_disks
            .put_object(
                bucket,
                object,
                &mut local_reader,
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(version_id.to_string()),
                    user_defined: local_metadata,
                    // Explicit-version PUTs require the bucket Object Lock snapshot.
                    object_lock_config_snapshot: Some(Arc::new(crate::set_disk::ObjectLockConfigSnapshot::new(
                        crate::bucket::metadata_sys::ObjectLockConfigState::ConfirmedAbsent,
                    ))),
                    ..Default::default()
                },
            )
            .await
            .expect("local versioned put should commit");

        // Inbound replication upload carrying older tags for the same version.
        let mut inbound_metadata = HashMap::new();
        inbound_metadata.insert(AMZ_OBJECT_TAGGING.to_string(), "site=remote".to_string());
        rustfs_utils::http::insert_str(&mut inbound_metadata, SUFFIX_TAGGING_TIMESTAMP, T_OLD.to_string());
        let create_opts = ObjectOptions {
            versioned: true,
            user_defined: inbound_metadata,
            ..Default::default()
        };
        let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, &payload(0x5a), &create_opts).await;
        rewrite_staged_upload_version_id(&set_disks, bucket, object, &upload_id, Some(version_id)).await;

        let complete_opts = ObjectOptions {
            versioned: true,
            replication_request: true,
            replication_tagging_timestamp: Some(OffsetDateTime::parse(T_OLD, &Rfc3339).expect("test timestamp should parse")),
            ..Default::default()
        };

        // Make the destination version unreadable on quorum while the
        // staged upload remains intact. The commit barrier lets the old
        // fail-open path move past the LWW read; restoring the metadata
        // there proves it would otherwise commit the stale tags.
        let mut damaged_metadata = Vec::new();
        for temp_dir in temp_dirs.iter().take(3) {
            let path = temp_dir.path().join(bucket).join(object).join(STORAGE_FORMAT_FILE);
            let original = tokio::fs::read(&path).await.expect("destination xl.meta should be readable");
            tokio::fs::write(&path, b"not an xl.meta")
                .await
                .expect("destination xl.meta should be corruptible");
            damaged_metadata.push((path, original));
        }

        let barrier = MultipartCommitBarrier::install(bucket, object, MultipartCommitPause::BeforeLockLost);
        let first_set = set_disks.clone();
        let first_upload_id = upload_id.clone();
        let first_parts = parts.clone();
        let first_opts = complete_opts.clone();
        let mut first_completion = tokio::spawn(async move {
            first_set
                .complete_multipart_upload(bucket, object, &first_upload_id, first_parts, &first_opts)
                .await
        });

        let first_result = tokio::select! {
            result = &mut first_completion => result.expect("first completion task should finish"),
            () = barrier.wait_until_paused() => {
                for (path, original) in &damaged_metadata {
                    tokio::fs::write(path, original).await.expect("destination xl.meta should be restorable");
                }
                barrier.release();
                first_completion.await.expect("released completion task should finish")
            }
        };
        for (path, original) in &damaged_metadata {
            tokio::fs::write(path, original)
                .await
                .expect("destination xl.meta should be restored");
        }
        drop(barrier);

        let first_error = first_result.expect_err("unreadable destination metadata must fail before multipart commit");
        assert!(
            !(is_err_object_not_found(&first_error) || is_err_version_not_found(&first_error)),
            "corrupt destination metadata must not be treated as an absent version: {first_error}"
        );

        set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &complete_opts)
            .await
            .expect("replication multipart completion should succeed even when a category keeps local values");

        let info = set_disks
            .get_object_info(
                bucket,
                object,
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(version_id.to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("completed version should be readable");
        assert_eq!(
            info.user_tags.as_str(),
            "site=local",
            "older inbound multipart tags must not overwrite newer local tags"
        );
        assert_eq!(get_str(&info.user_defined, SUFFIX_TAGGING_TIMESTAMP).as_deref(), Some(T_LOCAL));
    }

    /// The staged version id is chosen at CreateMultipartUpload, so the
    /// version it names may be locked before or after the session opens.
    /// CompleteMultipartUpload must enforce the commit-time WORM gate on
    /// the staged version under the held object write lock.
    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_rejects_locked_staged_version() {
        let enabled_snapshot = Arc::new(crate::set_disk::ObjectLockConfigSnapshot::new(ObjectLockConfigState::Configured {
            config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
                object_lock_enabled: Some("Enabled".to_owned()),
                rule: None,
            },
            updated_at: OffsetDateTime::now_utc(),
        }));
        let default_compliance_snapshot =
            Arc::new(crate::set_disk::ObjectLockConfigSnapshot::new(ObjectLockConfigState::Configured {
                config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
                    object_lock_enabled: Some("Enabled".to_owned()),
                    rule: Some(rustfs_gateway_types::persistence::PersistedObjectLockRule {
                        default_retention: Some(rustfs_gateway_types::persistence::PersistedDefaultRetention {
                            mode: Some("COMPLIANCE".to_owned()),
                            days: Some(30),
                            years: None,
                        }),
                    }),
                },
                updated_at: OffsetDateTime::now_utc(),
            }));
        let retention = |mode: &str| {
            HashMap::from([
                (metadata_keys::OBJECT_LOCK_MODE.to_string(), mode.to_string()),
                (
                    metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(),
                    "2099-01-01T00:00:00Z".to_string(),
                ),
            ])
        };
        let cases: [(&str, Arc<crate::set_disk::ObjectLockConfigSnapshot>, HashMap<String, String>); 4] = [
            ("explicit GOVERNANCE", enabled_snapshot.clone(), retention("GOVERNANCE")),
            ("explicit COMPLIANCE", enabled_snapshot.clone(), retention("COMPLIANCE")),
            (
                "explicit LegalHold ON",
                enabled_snapshot,
                HashMap::from([(metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "ON".to_string())]),
            ),
            ("bucket default COMPLIANCE", default_compliance_snapshot, HashMap::new()),
        ];

        for (case, snapshot, lock) in cases {
            let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
            let bucket = "multipart-locked-staged-version-bucket";
            let object = "object";
            make_bucket_on_all(&disk_stores, bucket).await;

            let version_id = Uuid::new_v4();
            let version_opts = ObjectOptions {
                versioned: true,
                version_id: Some(version_id.to_string()),
                object_lock_config_snapshot: Some(snapshot.clone()),
                ..Default::default()
            };
            let mut locked_reader = PutObjReader::from_vec(b"locked body".to_vec());
            let locked = set_disks
                .put_object(
                    bucket,
                    object,
                    &mut locked_reader,
                    &ObjectOptions {
                        user_defined: lock.clone(),
                        ..version_opts.clone()
                    },
                )
                .await
                .expect("locked version should commit");

            let staged_onto_locked_version = ObjectOptions {
                versioned: true,
                version_id: Some(version_id.to_string()),
                ..Default::default()
            };
            let (upload_id, parts) =
                stage_upload_with_create_opts(&set_disks, bucket, object, &payload(0x5a), &staged_onto_locked_version).await;

            let local = ObjectOptions {
                versioned: true,
                object_lock_config_snapshot: Some(snapshot.clone()),
                ..Default::default()
            };
            let replication_without_lock_decision = ObjectOptions {
                replication_request: true,
                replication_tagging_timestamp: Some(OffsetDateTime::now_utc()),
                ..local.clone()
            };
            for complete_opts in [&local, &replication_without_lock_decision] {
                let err = set_disks
                    .clone()
                    .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), complete_opts)
                    .await
                    .expect_err("completion must not replace a locked staged version");
                assert!(matches!(err, StorageError::PrefixAccessDenied(_, _)), "{case}: unexpected error: {err}");
            }

            let info = set_disks
                .get_object_info(bucket, object, &version_opts)
                .await
                .expect("locked version should stay readable");
            assert_eq!(info.etag, locked.etag, "{case}: the locked version ETag must be untouched");
            for (key, value) in &lock {
                assert_eq!(info.user_defined.get(key), Some(value), "{case}: the lock must be untouched");
            }
            let (body, _) = read_object(&set_disks, bucket, object).await;
            assert_eq!(body, b"locked body", "{case}: the locked version bytes must be untouched");
        }
    }

    /// Forged replication multipart completions cannot unlock a COMPLIANCE
    /// or LegalHold-ON version with future timestamps, and even when an
    /// authorized replication completion passes the WORM gate (stale
    /// timestamps or valid lock extension/release), the existing locked
    /// version's payload bytes, ETag, `data_dir`, and `mod_time` stay
    /// completely immutable.
    #[tokio::test]
    #[serial]
    async fn forged_replication_multipart_cannot_unlock_or_overwrite_locked_version() {
        use time::format_description::well_known::Rfc3339;

        let parse_ts = |value: &str| OffsetDateTime::parse(value, &Rfc3339).expect("valid timestamp");
        let snapshot = Arc::new(crate::set_disk::ObjectLockConfigSnapshot::new(ObjectLockConfigState::Configured {
            config: rustfs_gateway_types::persistence::PersistedObjectLockConfiguration {
                object_lock_enabled: Some("Enabled".to_owned()),
                rule: None,
            },
            updated_at: OffsetDateTime::now_utc(),
        }));

        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-worm-immutable-bucket";
        let object = "evidence.bin";
        make_bucket_on_all(&disk_stores, bucket).await;

        let version_id = Uuid::new_v4();
        let mut lock = HashMap::from([
            (metadata_keys::OBJECT_LOCK_MODE.to_string(), "COMPLIANCE".to_string()),
            (
                metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(),
                "2099-01-01T00:00:00Z".to_string(),
            ),
            (metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "ON".to_string()),
        ]);
        insert_str(
            &mut lock,
            rustfs_utils::http::SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP,
            "2026-02-01T00:00:00Z".to_string(),
        );
        insert_str(
            &mut lock,
            rustfs_utils::http::SUFFIX_OBJECTLOCK_LEGALHOLD_TIMESTAMP,
            "2026-02-01T00:00:00Z".to_string(),
        );
        let version_opts = ObjectOptions {
            versioned: true,
            version_id: Some(version_id.to_string()),
            object_lock_config_snapshot: Some(snapshot.clone()),
            ..Default::default()
        };
        let mut original_reader = PutObjReader::from_vec(b"original evidence".to_vec());
        let original = set_disks
            .put_object(
                bucket,
                object,
                &mut original_reader,
                &ObjectOptions {
                    user_defined: lock,
                    ..version_opts.clone()
                },
            )
            .await
            .expect("seed locked version");

        // 1. Future timestamps trying to clear COMPLIANCE + LegalHold must be rejected.
        let (forged_upload, forged_parts) = stage_upload_with_create_opts(
            &set_disks,
            bucket,
            object,
            &payload(0x5a),
            &ObjectOptions {
                versioned: true,
                version_id: Some(version_id.to_string()),
                ..Default::default()
            },
        )
        .await;
        let forged_future_opts = ObjectOptions {
            versioned: true,
            replication_request: true,
            replication_retention_timestamp: Some(parse_ts("2098-01-01T00:00:00Z")),
            replication_legalhold_timestamp: Some(parse_ts("2098-01-01T00:00:00Z")),
            object_lock_config_snapshot: Some(snapshot.clone()),
            ..Default::default()
        };
        let err = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &forged_upload, forged_parts.clone(), &forged_future_opts)
            .await
            .expect_err("forged future-timestamp multipart completion must not clear COMPLIANCE/LegalHold");
        assert!(matches!(err, StorageError::PrefixAccessDenied(_, _)), "unexpected error: {err}");

        // 2. Stale timestamps trying to replace bytes in place must keep payload, ETag,
        //    data_dir, mod_time, and locks immutable.
        let stale_opts = ObjectOptions {
            versioned: true,
            replication_request: true,
            replication_retention_timestamp: Some(parse_ts("2026-01-01T00:00:00Z")),
            replication_legalhold_timestamp: Some(parse_ts("2026-01-01T00:00:00Z")),
            object_lock_config_snapshot: Some(snapshot.clone()),
            ..Default::default()
        };
        set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &forged_upload, forged_parts, &stale_opts)
            .await
            .expect("stale replication completion succeeds as metadata no-op without touching payload");

        // 3. Authorized extension + legal-hold release via multipart with different part bytes
        //    updates ONLY metadata while keeping original payload bytes and ETag immutable.
        let extending_create_opts = ObjectOptions {
            versioned: true,
            version_id: Some(version_id.to_string()),
            user_defined: HashMap::from([
                (metadata_keys::OBJECT_LOCK_MODE.to_string(), "COMPLIANCE".to_string()),
                (
                    metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE.to_string(),
                    "2100-01-01T00:00:00Z".to_string(),
                ),
                (metadata_keys::OBJECT_LOCK_LEGAL_HOLD.to_string(), "OFF".to_string()),
            ]),
            ..Default::default()
        };
        let (ext_upload, ext_parts) =
            stage_upload_with_create_opts(&set_disks, bucket, object, &payload(0x7b), &extending_create_opts).await;
        let ext_complete_opts = ObjectOptions {
            versioned: true,
            replication_request: true,
            replication_retention_timestamp: Some(parse_ts("2026-03-01T00:00:00Z")),
            replication_legalhold_timestamp: Some(parse_ts("2026-03-01T00:00:00Z")),
            object_lock_config_snapshot: Some(snapshot),
            ..Default::default()
        };
        let updated = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &ext_upload, ext_parts, &ext_complete_opts)
            .await
            .expect("authorized COMPLIANCE extension + legal-hold release should update metadata only");

        let info = set_disks
            .get_object_info(bucket, object, &version_opts)
            .await
            .expect("locked version should stay readable");
        assert_eq!(updated.etag, original.etag, "returned ETag must remain original");
        assert_eq!(info.etag, original.etag, "persisted ETag must remain immutable");
        assert_eq!(info.data_dir, original.data_dir, "data_dir must remain immutable");
        assert_eq!(info.mod_time, original.mod_time, "mod_time must remain immutable");
        assert_eq!(info.size, original.size, "size must remain immutable");
        assert_eq!(
            info.user_defined
                .get(metadata_keys::OBJECT_LOCK_RETAIN_UNTIL_DATE)
                .map(String::as_str),
            Some("2100-01-01T00:00:00Z")
        );
        assert_eq!(
            info.user_defined
                .get(metadata_keys::OBJECT_LOCK_LEGAL_HOLD)
                .map(String::as_str),
            Some("OFF")
        );
        let (body, _) = read_object(&set_disks, bucket, object).await;
        assert_eq!(body, b"original evidence", "payload bytes must remain byte-for-byte immutable");
    }

    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_assigns_completion_version_id() {
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-versioned-complete-bucket";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;

        let (upload_id, parts) = stage_upload(&set_disks, bucket, object, b"versioned multipart body").await;
        let complete_opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };

        let completed = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &complete_opts)
            .await
            .expect("versioned multipart completion should succeed");
        let version_id = completed.version_id.expect("versioned completion must return a version id");

        assert!(!version_id.is_nil(), "versioned completion must not use a null version id");

        let lookup_opts = ObjectOptions {
            versioned: true,
            version_id: Some(version_id.to_string()),
            ..Default::default()
        };
        let current = set_disks
            .get_object_info(bucket, object, &lookup_opts)
            .await
            .expect("completed version should be addressable by exact version id");

        assert_eq!(current.version_id, Some(version_id));
    }

    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_recovers_empty_single_drive_history() {
        let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(1).await;
        let bucket = "multipart-empty-single-drive-history";
        let object = "nested/key";
        make_bucket_on_all(&disk_stores, bucket).await;

        let old_version = {
            let mut reader = PutObjReader::from_vec(b"old".to_vec());
            set_disks
                .put_object(
                    bucket,
                    object,
                    &mut reader,
                    &ObjectOptions {
                        versioned: true,
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed versioned object")
                .version_id
                .expect("versioned seed assigns a version id")
        };
        let (upload_id, parts) = stage_upload(&set_disks, bucket, object, b"new multipart body").await;
        let path = temp_dirs[0].path().join(bucket).join(object).join(STORAGE_FORMAT_FILE);
        let mut opts = ObjectOptions {
            versioned: true,
            object_lock_config_snapshot: Some(std::sync::Arc::new(ObjectLockConfigSnapshot::new(
                ObjectLockConfigState::ConfirmedAbsent,
            ))),
            ..Default::default()
        };
        let complete = |opts: ObjectOptions| {
            let set_disks = set_disks.clone();
            let upload_id = upload_id.clone();
            let parts = parts.clone();
            async move {
                set_disks
                    .complete_multipart_upload(bucket, object, &upload_id, parts, &opts)
                    .await
            }
        };

        tokio::fs::write(&path, b"damaged").await.expect("seed damaged index");
        assert!(complete(opts.clone()).await.is_err());
        assert_eq!(tokio::fs::read(&path).await.expect("read damaged index"), b"damaged");
        tokio::fs::write(&path, []).await.expect("truncate index");
        let if_none_match = ObjectOptions {
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: Some("*".to_string()),
                ..Default::default()
            }),
            ..opts.clone()
        };
        let err = complete(if_none_match)
            .await
            .expect_err("If-None-Match must not recover a truncated index");
        assert!(matches!(err, StorageError::FileCorrupt), "unexpected error: {err:?}");
        assert_eq!(
            tokio::fs::metadata(&path).await.expect("truncated index").len(),
            0,
            "a failed precondition must leave xl.meta truncated"
        );
        opts.expected_current_version_id = Some(old_version.to_string());
        assert!(complete(opts.clone()).await.is_err());
        opts.expected_current_version_id = None;
        let snapshot = opts.object_lock_config_snapshot.take();
        assert!(complete(opts.clone()).await.is_err());
        opts.object_lock_config_snapshot = snapshot;
        let suspended = ObjectOptions {
            version_suspended: true,
            object_lock_config_snapshot: opts.object_lock_config_snapshot.clone(),
            ..Default::default()
        };
        assert!(complete(suspended).await.is_err());
        let new = complete(opts).await.expect("truncated single-drive index should recover");
        let new_version = new.version_id.expect("versioned completion assigns a version id");
        assert_ne!(new_version, old_version);
        assert!(tokio::fs::metadata(&path).await.expect("rebuilt index").len() > 0);
        let lookup_opts = ObjectOptions {
            versioned: true,
            version_id: Some(new_version.to_string()),
            ..Default::default()
        };
        let mut reader = set_disks
            .get_object_reader(bucket, object, None, HeaderMap::new(), &lookup_opts)
            .await
            .expect("recovered version should open");
        let mut body = Vec::new();
        tokio::io::AsyncReadExt::read_to_end(&mut reader.stream, &mut body)
            .await
            .expect("recovered version should stream");
        assert_eq!(body, b"new multipart body");
    }

    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_recovers_empty_single_drive_legacy_upload_history() {
        let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(1).await;
        let bucket = "multipart-empty-single-drive-legacy-upload";
        let object = "nested/key";
        make_bucket_on_all(&disk_stores, bucket).await;

        let old_version = {
            let mut reader = PutObjReader::from_vec(b"old".to_vec());
            set_disks
                .put_object(
                    bucket,
                    object,
                    &mut reader,
                    &ObjectOptions {
                        versioned: true,
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("seed versioned object")
                .version_id
                .expect("versioned seed assigns a version id")
        };
        // Legacy uploads staged a concrete version id without the generated-version marker.
        let legacy_version = Uuid::new_v4();
        let create_opts = ObjectOptions {
            versioned: true,
            version_id: Some(legacy_version.to_string()),
            ..Default::default()
        };
        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, object, b"new multipart body", &create_opts).await;
        let path = temp_dirs[0].path().join(bucket).join(object).join(STORAGE_FORMAT_FILE);
        tokio::fs::write(&path, []).await.expect("truncate index");
        let complete_opts = ObjectOptions {
            versioned: true,
            object_lock_config_snapshot: Some(std::sync::Arc::new(ObjectLockConfigSnapshot::new(
                ObjectLockConfigState::ConfirmedAbsent,
            ))),
            ..Default::default()
        };

        let completed = set_disks
            .complete_multipart_upload(bucket, object, &upload_id, parts, &complete_opts)
            .await
            .expect("a legacy pre-marker upload should recover the truncated single-drive index");
        assert_eq!(completed.version_id, Some(legacy_version));
        assert_ne!(completed.version_id, Some(old_version));
        assert!(tokio::fs::metadata(&path).await.expect("rebuilt index").len() > 0);
    }

    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_commits_replication_admission_metadata_atomically() {
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-replication-admission-bucket";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;

        let mut create_replication_metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut create_replication_metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
            Uuid::from_u128(1).to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut create_replication_metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
            "create-time".to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut create_replication_metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            "arn:create-target=PENDING;".to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut create_replication_metadata,
            rustfs_utils::http::SUFFIX_REPLICA_STATUS,
            "REPLICA".to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut create_replication_metadata,
            rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP,
            "foreign-replica-time".to_string(),
        );
        create_replication_metadata.insert(metadata_keys::REPLICATION_STATUS.to_string(), "REPLICA".to_string());
        let (upload_id, parts) = stage_upload_with_create_opts(
            &set_disks,
            bucket,
            object,
            b"multipart replication body",
            &ObjectOptions {
                user_defined: create_replication_metadata.clone(),
                ..Default::default()
            },
        )
        .await;
        let generation = Uuid::from_u128(42).to_string();
        let timestamp = "opaque-completion-time";
        let status = "arn:complete-target=PENDING;";
        let mut replication_metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut replication_metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
            generation.clone(),
        );
        rustfs_utils::http::insert_str(
            &mut replication_metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
            timestamp.to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut replication_metadata,
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            status.to_string(),
        );

        let completed = set_disks
            .clone()
            .complete_multipart_upload(
                bucket,
                object,
                &upload_id,
                parts,
                &ObjectOptions {
                    eval_metadata: Some(replication_metadata),
                    ..Default::default()
                },
            )
            .await
            .expect("multipart completion with replication admission should succeed");

        assert_eq!(
            rustfs_utils::http::get_str(completed.user_defined.as_ref(), rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,)
                .as_deref(),
            Some(generation.as_str())
        );
        assert_eq!(
            rustfs_utils::http::get_str(completed.user_defined.as_ref(), rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,)
                .as_deref(),
            Some(timestamp)
        );
        assert_eq!(completed.replication_status_internal.as_deref(), Some(status));
        for suffix in [
            rustfs_utils::http::SUFFIX_REPLICA_STATUS,
            rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP,
        ] {
            assert!(
                !rustfs_utils::http::contains_key_str(completed.user_defined.as_ref(), suffix),
                "source completion must clear staged foreign {suffix}"
            );
        }
        assert!(
            completed
                .user_defined
                .iter()
                .filter(|(key, _)| key.eq_ignore_ascii_case(metadata_keys::REPLICATION_STATUS))
                .all(|(_, value)| value != "REPLICA")
        );

        let disabled_object = "disabled";
        let (upload_id, parts) = stage_upload_with_create_opts(
            &set_disks,
            bucket,
            disabled_object,
            b"multipart replication disabled body",
            &ObjectOptions {
                user_defined: create_replication_metadata,
                ..Default::default()
            },
        )
        .await;
        let completed = set_disks
            .clone()
            .complete_multipart_upload(
                bucket,
                disabled_object,
                &upload_id,
                parts,
                &ObjectOptions {
                    eval_metadata: Some(HashMap::new()),
                    ..Default::default()
                },
            )
            .await
            .expect("completion should clear stale create-time replication admission");
        assert!(completed.replication_status_internal.is_none());
        for suffix in [
            rustfs_utils::http::SUFFIX_REPLICATION_GENERATION,
            rustfs_utils::http::SUFFIX_REPLICATION_TIMESTAMP,
            rustfs_utils::http::SUFFIX_REPLICATION_STATUS,
            rustfs_utils::http::SUFFIX_REPLICA_STATUS,
            rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP,
        ] {
            assert!(
                !rustfs_utils::http::contains_key_str(completed.user_defined.as_ref(), suffix),
                "disabled completion must clear stale {suffix}"
            );
        }

        let inbound_object = "inbound";
        let mut inbound_replica_metadata = HashMap::new();
        rustfs_utils::http::insert_str(
            &mut inbound_replica_metadata,
            rustfs_utils::http::SUFFIX_REPLICA_STATUS,
            "REPLICA".to_string(),
        );
        rustfs_utils::http::insert_str(
            &mut inbound_replica_metadata,
            rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP,
            "authorized-inbound-time".to_string(),
        );
        inbound_replica_metadata.insert(metadata_keys::REPLICATION_STATUS.to_string(), "REPLICA".to_string());
        let (upload_id, parts) = stage_upload_with_create_opts(
            &set_disks,
            bucket,
            inbound_object,
            b"authorized inbound multipart body",
            &ObjectOptions {
                user_defined: inbound_replica_metadata,
                ..Default::default()
            },
        )
        .await;
        let mut inbound_complete_opts = ObjectOptions {
            eval_metadata: Some(HashMap::new()),
            ..Default::default()
        };
        inbound_complete_opts.set_replica_status(ReplicationStatusType::Replica);
        assert!(
            !inbound_complete_opts.replication_request,
            "the compatibility path must not depend on a source-request marker"
        );
        let inbound = set_disks
            .clone()
            .complete_multipart_upload(bucket, inbound_object, &upload_id, parts, &inbound_complete_opts)
            .await
            .expect("authorized REPLICA-only completion must preserve replica bookkeeping");
        assert_eq!(
            rustfs_utils::http::get_consistent_str(inbound.user_defined.as_ref(), rustfs_utils::http::SUFFIX_REPLICA_STATUS),
            Some("REPLICA")
        );
        assert_eq!(
            rustfs_utils::http::get_consistent_str(inbound.user_defined.as_ref(), rustfs_utils::http::SUFFIX_REPLICA_TIMESTAMP),
            Some("authorized-inbound-time")
        );
        assert_eq!(
            inbound
                .user_defined
                .iter()
                .find(|(key, _)| key.eq_ignore_ascii_case(metadata_keys::REPLICATION_STATUS))
                .map(|(_, value)| value.as_str()),
            Some("REPLICA")
        );
    }

    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_replaces_staged_nil_version_id() {
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-nil-versioned-complete-bucket";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;

        let (upload_id, parts) = stage_upload(&set_disks, bucket, object, b"versioned multipart body").await;
        rewrite_staged_upload_version_id(&set_disks, bucket, object, &upload_id, Some(Uuid::nil())).await;
        let complete_opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };

        let completed = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &complete_opts)
            .await
            .expect("versioned multipart completion should succeed");
        let version_id = completed.version_id.expect("versioned completion must return a version id");

        assert!(!version_id.is_nil(), "versioned completion must replace a staged null version id");

        let lookup_opts = ObjectOptions {
            versioned: true,
            version_id: Some(version_id.to_string()),
            ..Default::default()
        };
        let current = set_disks
            .get_object_info(bucket, object, &lookup_opts)
            .await
            .expect("completed version should be addressable by exact version id");

        assert_eq!(current.version_id, Some(version_id));
    }

    /// Inbound replication of a source null version stages the nil version
    /// id requested by `versionId=null`; completing it in a versioned bucket
    /// must keep the null version instead of minting a new one, exactly
    /// like the single-PUT path (rustfs/rustfs#8747).
    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_keeps_replicated_null_version() {
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-replicated-null-bucket";
        let object = "object";
        let body = b"replicated null multipart body";
        make_bucket_on_all(&disk_stores, bucket).await;
        let create_opts = ObjectOptions {
            versioned: true,
            version_id: Some(Uuid::nil().to_string()),
            replication_request: true,
            ..Default::default()
        };

        let (upload_id, parts) = stage_upload_with_create_opts(&set_disks, bucket, object, body, &create_opts).await;
        let complete_opts = ObjectOptions {
            versioned: true,
            replication_request: true,
            ..Default::default()
        };

        let completed = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), &complete_opts)
            .await
            .expect("replicated null multipart completion should succeed");
        assert_eq!(
            completed.version_id,
            Some(Uuid::nil()),
            "replicated completion must publish the source's null version"
        );

        let current = set_disks
            .get_object_info(
                bucket,
                object,
                &ObjectOptions {
                    versioned: true,
                    version_id: Some(Uuid::nil().to_string()),
                    ..Default::default()
                },
            )
            .await
            .expect("the replica should be addressable as the null version");
        assert_eq!(current.version_id, Some(Uuid::nil()));
        assert_eq!(current.size, i64::try_from(body.len()).expect("body length fits i64"));
        for disk in &disk_stores {
            let fi = disk
                .read_version("", bucket, object, &Uuid::nil().to_string(), &ReadOptions::default())
                .await
                .expect("canonical persisted null FI");
            assert_eq!(fi.version_id, None, "FileMeta normalizes the incoming Some(nil) version identity");
            assert_eq!(
                publication_identity(&fi)
                    .expect("native marker decodes")
                    .expect("native publication marker")
                    .version_id,
                None
            );
        }
        let first_retry = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts.clone(), &complete_opts)
            .await
            .expect("null publication replays after normal cleanup");
        assert!(first_retry.multipart_completion_replayed);
        assert_eq!(first_retry.version_id, Some(Uuid::nil()));
        assert_eq!(first_retry.etag, completed.etag);
        let mut successor_body = PutObjReader::from_vec(b"newer concrete version".to_vec());
        let successor = set_disks
            .put_object(
                bucket,
                object,
                &mut successor_body,
                &ObjectOptions {
                    versioned: true,
                    ..Default::default()
                },
            )
            .await
            .expect("newer concrete version commits");
        let historical_retry = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &complete_opts)
            .await
            .expect("native confirmation selects the historical null slot rather than latest");
        assert!(historical_retry.multipart_completion_replayed);
        assert_eq!(historical_retry.version_id, Some(Uuid::nil()));
        assert_eq!(historical_retry.etag, completed.etag);
        assert_eq!(
            set_disks
                .get_object_info(
                    bucket,
                    object,
                    &ObjectOptions {
                        versioned: true,
                        ..Default::default()
                    }
                )
                .await
                .expect("latest version stays the successor")
                .version_id,
            successor.version_id
        );
        for disk in &disk_stores {
            let raw = disk
                .read_xl(bucket, object, false)
                .await
                .expect("physical null/successor inventory");
            let versions = FileMeta::load(&raw.buf)
                .expect("version envelope")
                .get_all_file_info_versions(bucket, object, true)
                .expect("physical versions")
                .versions;
            assert_eq!(versions.len(), 2, "replay must not add another null or concrete version");
            assert_eq!(
                versions
                    .iter()
                    .filter(|fi| fi.version_id.is_none_or(|version| version.is_nil()))
                    .count(),
                1
            );
            assert_eq!(versions.iter().filter(|fi| fi.version_id == successor.version_id).count(), 1);
        }
    }

    #[tokio::test]
    #[serial]
    async fn complete_multipart_upload_suspended_clears_staged_version_id() {
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-suspended-complete-bucket";
        let object = "object";
        make_bucket_on_all(&disk_stores, bucket).await;
        let create_opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };

        let (upload_id, parts) =
            stage_upload_with_create_opts(&set_disks, bucket, object, b"suspended multipart body", &create_opts).await;
        let (staged_fi, _) = set_disks
            .check_upload_id_exists(bucket, object, &upload_id, true)
            .await
            .expect("staged upload metadata should be readable");
        assert!(
            staged_fi.version_id.is_some_and(|version_id| !version_id.is_nil()),
            "enabled multipart create should stage a concrete version id"
        );
        let complete_opts = ObjectOptions {
            version_suspended: true,
            ..Default::default()
        };

        let completed = set_disks
            .clone()
            .complete_multipart_upload(bucket, object, &upload_id, parts, &complete_opts)
            .await
            .expect("suspended multipart completion should succeed");

        assert!(
            completed.version_id.is_some_and(|version_id| version_id.is_nil()),
            "suspended completion must publish a null-version object internally"
        );
    }

    #[tokio::test]
    #[serial]
    async fn multipart_restore_preserves_explicit_target_across_versioning_modes() {
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "restore-target-bucket";
        make_bucket_on_all(&disk_stores, bucket).await;
        for (index, (versioned, selected)) in [
            (true, Uuid::nil()),
            (true, Uuid::new_v4()),
            (false, Uuid::nil()),
            (false, Uuid::new_v4()),
        ]
        .into_iter()
        .enumerate()
        {
            let object = format!("object-{index}");
            let create_opts = ObjectOptions {
                versioned,
                version_suspended: !versioned,
                version_id: Some(selected.to_string()),
                ..Default::default()
            };
            let (upload, parts) = stage_upload_with_create_opts(&set_disks, bucket, &object, b"copy-back", &create_opts).await;
            let mut complete_opts = ObjectOptions {
                restore_copyback: true,
                ..create_opts
            };
            assert!(
                set_disks
                    .clone()
                    .complete_multipart_upload(bucket, &object, &upload, parts.clone(), &complete_opts)
                    .await
                    .is_err()
            );
            complete_opts.object_lock_config_snapshot =
                Some(Arc::new(ObjectLockConfigSnapshot::new(ObjectLockConfigState::ConfirmedAbsent)));
            complete_opts.version_id = Some(Uuid::new_v4().to_string());
            assert!(matches!(
                set_disks
                    .clone()
                    .complete_multipart_upload(bucket, &object, &upload, parts.clone(), &complete_opts)
                    .await,
                Err(StorageError::PreconditionFailed)
            ));
            complete_opts.version_id = Some(selected.to_string());
            let result = set_disks
                .clone()
                .complete_multipart_upload(bucket, &object, &upload, parts, &complete_opts)
                .await
                .expect("publish to staged version");
            assert_eq!(result.version_id, Some(selected));
            let stored = set_disks
                .get_object_info(bucket, &object, &complete_opts)
                .await
                .expect("read exact version");
            assert_eq!(stored.version_id, Some(selected));
        }
    }

    /// Read the whole committed object back; returns `(body, etag)`. The full
    /// body read also proves the served length matches (never a torn/short body).
    async fn read_object(set_disks: &Arc<SetDisks>, bucket: &str, object: &str) -> (Vec<u8>, Option<String>) {
        let mut reader = set_disks
            .get_object_reader(bucket, object, None, HeaderMap::new(), &ObjectOptions::default())
            .await
            .expect("object reader should open");
        let etag = reader.object_info.etag.clone();
        let mut body = Vec::new();
        reader
            .stream
            .read_to_end(&mut body)
            .await
            .expect("object should stream fully");
        (body, etag)
    }

    async fn current_data_dir(disk: &DiskStore, bucket: &str, object: &str) -> Uuid {
        disk.read_version("", bucket, object, "", &ReadOptions::default())
            .await
            .expect("current object metadata should read")
            .data_dir
            .expect("test object should be stored out-of-line")
    }

    async fn data_dir_exists(disk: &DiskStore, bucket: &str, object: &str, data_dir: Uuid) -> bool {
        disk.read_all(bucket, &format!("{object}/{data_dir}/part.1")).await.is_ok()
    }

    async fn cleanup_receipt_exists(disk: &DiskStore, bucket: &str, object: &str, data_dir: Uuid) -> bool {
        disk.read_all(bucket, &old_data_cleanup_receipt_path(object, data_dir))
            .await
            .is_ok()
    }

    async fn upload_is_listed(set_disks: &Arc<SetDisks>, bucket: &str, object: &str, upload_id: &str) -> bool {
        let page = set_disks
            .list_multipart_uploads_for_incarnation(bucket, object, None, None, None, 1000, None)
            .await
            .expect("listing multipart uploads should succeed");
        // Compare only the decoded `<uuid>x<timestamp>` suffixes: the full
        // upload id embeds the process-global deployment id, which a
        // concurrently running test can swap between create and list time.
        let expected_suffix = runtime_sources::upload_uuid_suffix(upload_id);
        page.uploads
            .iter()
            .any(|u| runtime_sources::upload_uuid_suffix(&u.upload_id) == expected_suffix)
    }

    #[tokio::test]
    #[serial]
    async fn pre_commit_crash_keeps_committed_old_version() {
        let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-crash-pre";
        let object = "crash-pre-object";
        make_bucket_on_all(&disk_stores, bucket).await;

        // Commit an OLD version through the multipart path.
        let old = payload(0xA1);
        let (u_old, parts_old) = stage_upload(&set_disks, bucket, object, &old).await;
        complete(&set_disks, bucket, object, &u_old, parts_old)
            .await
            .expect("the old version should commit");
        let (old_body, old_etag) = read_object(&set_disks, bucket, object).await;
        assert_eq!(old_body, old, "the old version must round-trip before the crash");

        // Stage a replacement upload with NEW content, then crash before commit.
        let new = payload(0xB2);
        let (u_new, parts_new) = stage_upload(&set_disks, bucket, object, &new).await;
        crash_inject::arm(CrashPoint::MultipartBeforeCommitRename, object);
        let crashed = complete(&set_disks, bucket, object, &u_new, parts_new.clone()).await;
        assert!(
            matches!(crashed, Err(StorageError::Unexpected)),
            "the armed pre-commit crash point must be the failure that surfaced, got {crashed:?}"
        );

        // rustfs/backlog#864: the committed old version is untouched, byte-for-byte.
        let (after_body, after_etag) = read_object(&set_disks, bucket, object).await;
        assert_eq!(after_body, old, "the interrupted completion must not mutate the committed old version");
        assert_eq!(after_etag, old_etag, "the old version's ETag must be unchanged");

        // The staged upload survived intact (part.N.meta present on quorum), so
        // a retried completion commits the new version cleanly (retryable).
        assert!(
            total_part1_meta(&temp_dirs).await > 0,
            "the un-committed upload must keep its staging parts for retry"
        );
        crash_inject::disarm(CrashPoint::MultipartBeforeCommitRename, object);
        complete(&set_disks, bucket, object, &u_new, parts_new)
            .await
            .expect("a retried completion must succeed");
        let (retry_body, retry_etag) = read_object(&set_disks, bucket, object).await;
        assert_eq!(retry_body, new, "the retried completion must publish the whole new version");
        assert_ne!(retry_etag, old_etag, "the new version must carry a distinct ETag");
    }

    async fn assert_only_null_upload_versions(disks: &[DiskStore], bucket: &str, object: &str, upload_id: &str) {
        let upload_path = SetDisks::get_upload_id_dir(bucket, object, upload_id);
        for disk in disks {
            let raw = disk
                .read_xl(RUSTFS_META_MULTIPART_BUCKET, &upload_path, false)
                .await
                .expect("legacy raw source");
            let versions = FileMeta::load(&raw.buf)
                .expect("legacy source decodes")
                .get_all_file_info_versions(RUSTFS_META_MULTIPART_BUCKET, &upload_path, true)
                .expect("legacy source versions");
            assert_eq!(versions.versions.len(), 1, "legacy fixture must not retain a concrete source version");
            assert!(versions.versions[0].version_id.is_none_or(|version| version.is_nil()));
        }
    }

    async fn snapshot_completion_files(
        disks: &[DiskStore],
        volume: &str,
        object: &str,
        include_part_metadata: bool,
    ) -> Vec<Vec<(String, Bytes)>> {
        let mut snapshots = Vec::new();
        for disk in disks {
            let fi = disk
                .read_version("", volume, object, "", &ReadOptions::default())
                .await
                .expect("snapshot metadata");
            let data_dir = fi.data_dir.expect("fixture must use physical shard files");
            let mut paths = vec![format!("{object}/xl.meta"), format!("{object}/{data_dir}/part.1")];
            if include_part_metadata {
                paths.push(format!("{object}/{data_dir}/part.1.meta"));
            }
            let mut files = Vec::new();
            for path in paths {
                files.push((path.clone(), disk.read_all(volume, &path).await.expect("snapshot actual physical file")));
            }
            snapshots.push(files);
        }
        snapshots
    }

    async fn assert_completion_files_preserved(disks: &[DiskStore], volume: &str, snapshots: &[Vec<(String, Bytes)>]) {
        for (disk_index, (disk, files)) in disks.iter().zip(snapshots).enumerate() {
            for (path, expected) in files {
                let actual = disk.read_all(volume, path).await;
                if volume == RUSTFS_META_MULTIPART_BUCKET && path.ends_with("/xl.meta") && actual.as_ref().ok() != Some(expected)
                {
                    // Publication consumes the canonical head; recovery
                    // advances its generation. Preserve the independent
                    // original metadata, not an ordinary reusable head.
                    use crate::disk::multipart_source::{
                        MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartSourceOperation, MultipartSourceRequest,
                        MultipartSourceResponse,
                    };
                    let upload_path = path.strip_suffix("/xl.meta").expect("source head suffix");
                    let response = disk
                        .recover_multipart_source(MultipartSourceRequest {
                            protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                            path: upload_path.to_owned(),
                            operation: MultipartSourceOperation::Inspect { lineage: None },
                        })
                        .await
                        .expect("inspect immutable original source");
                    let MultipartSourceResponse::Inspected(inspection) = response else {
                        panic!("source inspection response")
                    };
                    let snapshot = inspection.snapshot.expect("native source state");
                    let original = inspection.original.expect("independent immutable original FI backup");
                    let decode = |raw: &Bytes| {
                        let mut versions = FileMeta::load(raw)
                            .expect("original metadata envelope")
                            .get_all_file_info_versions(volume, upload_path, true)
                            .expect("original source versions")
                            .versions;
                        assert_eq!(versions.len(), 1, "one original source version");
                        versions.remove(0)
                    };
                    let expected = capture_source_condition(
                        &snapshot.lineage.bucket,
                        &snapshot.lineage.object,
                        upload_path,
                        &decode(expected),
                        Uuid::new_v4(),
                    )
                    .expect("captured original source identity");
                    let retained = capture_source_condition(
                        &snapshot.lineage.bucket,
                        &snapshot.lineage.object,
                        upload_path,
                        &decode(&original),
                        Uuid::new_v4(),
                    )
                    .expect("retained original source identity");
                    assert_eq!(retained.lineage, expected.lineage, "disk {disk_index} changed immutable source FI");
                    assert_eq!(snapshot.lineage, expected.lineage, "disk {disk_index} changed source lineage");
                } else {
                    assert_eq!(
                        &actual.unwrap_or_else(|error| panic!("disk {disk_index} lost {path}: {error:?}")),
                        expected,
                        "disk {disk_index} changed {path}"
                    );
                }
            }
        }
    }

    async fn assert_completed_shards_match_source(
        disks: &[DiskStore],
        bucket: &str,
        object: &str,
        source: &[Vec<(String, Bytes)>],
    ) {
        for (disk_index, (disk, files)) in disks.iter().zip(source).enumerate() {
            let fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("completed physical metadata");
            let directory = fi.data_dir.expect("completed non-inline data directory");
            let expected = &files
                .iter()
                .find(|(path, _)| path.ends_with("/part.1"))
                .expect("source shard snapshot")
                .1;
            let actual = disk
                .read_all(bucket, &format!("{object}/{directory}/part.1"))
                .await
                .expect("completed physical shard");
            assert_eq!(&actual, expected, "disk {disk_index} published a different physical shard");
        }
    }

    // Completion detaches staging files into trash. Drain it before taking the
    // first snapshot so the lookup must still preserve every file and directory.
    async fn wait_for_completion_trash_cleanup(dirs: &[TempDir]) {
        tokio::time::timeout(Duration::from_secs(10), async {
            for dir in dirs {
                let trash = dir.path().join(crate::disk::RUSTFS_META_TMP_DELETED_BUCKET);
                loop {
                    let mut entries = std::fs::read_dir(&trash).expect("fixture trash directory");
                    if entries.next().transpose().expect("fixture trash entry").is_none() {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        })
        .await
        .expect("multipart fixture trash cleanup");
    }

    fn binding_inventory(dirs: &[TempDir]) -> std::collections::BTreeMap<std::path::PathBuf, Option<Vec<u8>>> {
        let mut result = std::collections::BTreeMap::new();
        for dir in dirs {
            let mut pending = vec![dir.path().to_owned()];
            while let Some(path) = pending.pop() {
                if path.is_dir() {
                    result.insert(path.clone(), None);
                    for entry in std::fs::read_dir(path).expect("fixture directory") {
                        pending.push(entry.expect("fixture entry").path());
                    }
                } else {
                    result.insert(path.clone(), Some(std::fs::read(path).expect("fixture file")));
                }
            }
        }
        result
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_retains_original_after_successor_without_publishing() {
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        for deleted in [false, true] {
            let (_dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
            crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
            let set = store.pools[0].disk_set[0].clone();
            let bucket = "completion-binding-retained";
            let object = "retained-original";
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("real bucket lifetime");
            let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x65)).await;
            crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
            assert!(complete(&set, bucket, object, &upload, parts.clone()).await.is_err());
            crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
            if deleted {
                set.delete_object(bucket, object, ObjectOptions::default())
                    .await
                    .expect("delete target");
            } else {
                set.put_object(
                    bucket,
                    object,
                    &mut PutObjReader::from_vec(payload(0x79)),
                    &ObjectOptions {
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..Default::default()
                    },
                )
                .await
                .expect("successor target");
            }
            let ordinary = set
                .get_multipart_info(bucket, object, &upload, &ObjectOptions::default())
                .await;
            assert!(
                matches!(ordinary, Err(StorageError::InvalidUploadID(..))),
                "ordinary preflight may continue"
            );
            let before = binding_inventory(&_dirs);
            let bound = set
                .lookup_recorded_multipart_completion(bucket, object, &upload, &ObjectOptions::default())
                .await
                .expect("read-only observation")
                .expect("real original remains an ownership record");
            assert_eq!(bound.bucket(), bucket);
            assert_eq!(bound.object(), object);
            assert!(bound.active_info().is_none());
            assert!(binding_inventory(&_dirs) == before, "retained binding preserves every file and directory");
            let result = complete(&set, bucket, object, &upload, parts).await;
            assert!(
                matches!(result, Err(StorageError::InvalidUploadID(..))),
                "locked completion remains authoritative"
            );
            if !deleted {
                assert_eq!(read_object(&set, bucket, object).await.0, payload(0x79));
            }
        }
    }

    async fn retained_binding_after_target_delete() -> (Vec<TempDir>, Arc<SetDisks>, String) {
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        let (dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let set = store.pools[0].disk_set[0].clone();
        let bucket = "binding-inspection-error";
        let object = "retained-original";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("real bucket lifetime");
        let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x65)).await;
        crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        assert!(complete(&set, bucket, object, &upload, parts).await.is_err());
        crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        set.delete_object(bucket, object, ObjectOptions::default())
            .await
            .expect("delete target");
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        for dir in &dirs {
            let source = dir.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
            assert!(source.join(".mpu-source-state").is_file());
            assert!(!source.join("xl.meta").exists());
            assert!(
                std::fs::read_dir(source.join(".mpu-completions"))
                    .expect("backup owners")
                    .any(|entry| entry.expect("backup owner").path().join("original.xl.meta").is_file())
            );
            assert!(!dir.path().join(bucket).join(object).join("xl.meta").exists());
        }
        (dirs, set, upload)
    }

    #[cfg(unix)]
    async fn assert_completion_binding_preserves_inspection_error(errno: i32) {
        use crate::disk::os::multipart_source_syscall_failures::{Stage, fail_once_with_error};
        let (dirs, set, upload) = retained_binding_after_target_delete().await;
        let bucket = "binding-inspection-error";
        let object = "retained-original";
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let before = binding_inventory(&dirs);
        let control = set
            .lookup_recorded_multipart_completion(bucket, object, &upload, &ObjectOptions::default())
            .await
            .expect("no-fault observation")
            .expect("retained original");
        assert!(control.active_info().is_none());
        assert!(binding_inventory(&dirs) == before);
        let disks = set.get_disks_internal().await;
        let faults: Vec<_> = disks
            .iter()
            .map(|disk| {
                let crate::disk::Disk::Local(wrapper) = disk.as_ref().expect("local participant").as_ref() else {
                    panic!("local fixture")
                };
                let source = wrapper
                    .get_disk()
                    .get_object_path_for_io(RUSTFS_META_MULTIPART_BUCKET, &path)
                    .expect("native source I/O path");
                fail_once_with_error(Stage::Read, &source.join(".mpu-source-state"), std::io::Error::from_raw_os_error(errno))
            })
            .collect();
        let result = set
            .lookup_recorded_multipart_completion(bucket, object, &upload, &ObjectOptions::default())
            .await;
        assert!(
            faults.iter().all(|fault| fault.was_triggered()),
            "each actual Inspect state read reached its fault"
        );
        drop(faults);
        assert!(
            binding_inventory(&dirs) == before,
            "failed inspection preserves all bytes and directory entries"
        );
        let StorageError::Io(error) = result.expect_err("native inspection error must not become definite absence") else {
            panic!("inspection must preserve its I/O error");
        };
        assert_eq!(error.kind(), std::io::Error::from_raw_os_error(errno).kind());
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn completion_binding_preserves_inspection_eacces() {
        assert_completion_binding_preserves_inspection_error(libc::EACCES).await;
    }

    #[cfg(unix)]
    #[tokio::test]
    #[serial]
    async fn completion_binding_preserves_inspection_eio() {
        assert_completion_binding_preserves_inspection_error(libc::EIO).await;
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_retained_original_needs_only_read_quorum() {
        let (dirs, set, upload) = retained_binding_after_target_delete().await;
        let bucket = "binding-inspection-error";
        let object = "retained-original";
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        set.disks.write().await[2] = None;
        set.disks.write().await[3] = None;
        let before = binding_inventory(&dirs);
        assert!(
            set.check_multipart_upload_path_exists(bucket, object, &upload, &path, MultipartMetadataQuorum::Read, true)
                .await
                .is_ok(),
            "two genuine originals satisfy read quorum"
        );
        assert!(
            set.check_multipart_upload_path_exists(bucket, object, &upload, &path, MultipartMetadataQuorum::Write, true)
                .await
                .is_err(),
            "two originals do not satisfy write quorum"
        );
        let binding = set
            .lookup_recorded_multipart_completion(bucket, object, &upload, &ObjectOptions::default())
            .await
            .expect("read quorum remains sufficient")
            .expect("retained originals");
        assert!(binding.active_info().is_none());
        assert!(binding_inventory(&dirs) == before);
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_unsupported_inspection_keeps_legacy_absence() {
        use crate::disk::os::multipart_source_syscall_failures::{Stage, fail_once_with_error};
        let (dirs, set, upload) = retained_binding_after_target_delete().await;
        let bucket = "binding-inspection-error";
        let object = "retained-original";
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let before = binding_inventory(&dirs);
        let disks = set.get_disks_internal().await;
        let faults: Vec<_> = disks
            .iter()
            .map(|disk| {
                let crate::disk::Disk::Local(wrapper) = disk.as_ref().expect("local participant").as_ref() else {
                    panic!("local fixture")
                };
                let source = wrapper
                    .get_disk()
                    .get_object_path_for_io(RUSTFS_META_MULTIPART_BUCKET, &path)
                    .expect("native source I/O path");
                fail_once_with_error(Stage::Read, &source.join(".mpu-source-state"), DiskError::UnsupportedDisk.into())
            })
            .collect();
        assert!(
            set.lookup_recorded_multipart_completion(bucket, object, &upload, &ObjectOptions::default())
                .await
                .expect("unsupported native inspection keeps legacy compatibility")
                .is_none()
        );
        assert!(faults.iter().all(|fault| fault.was_triggered()));
        assert!(binding_inventory(&dirs) == before);
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_store_observes_active_latest_and_historical() {
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        let (dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "binding-store-observations";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("real bucket lifetime");
        let set = store.pools[0].disk_set[0].clone();
        let object = "directory/";
        let encoded = rustfs_utils::path::encode_dir_object(object);
        let opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, &encoded, &payload(0x63), &opts).await;
        let before = binding_inventory(&dirs);
        let active = store
            .lookup_multipart_completion_binding(bucket, object, &upload, &opts)
            .await
            .expect("active observation")
            .expect("active record");
        assert_eq!(active.bucket(), bucket);
        assert_eq!(active.object(), object);
        assert!(active.active_info().is_some());
        assert!(binding_inventory(&dirs) == before, "active observation preserves files");
        for (probe_bucket, probe_object, probe_id) in [
            (bucket, "wrong-key", upload.as_str()),
            (bucket, object, "unknown-upload"),
            ("wrong-bucket", object, upload.as_str()),
        ] {
            let before = binding_inventory(&dirs);
            let result = store
                .lookup_multipart_completion_binding(probe_bucket, probe_object, probe_id, &opts)
                .await;
            assert!(!matches!(result, Ok(Some(_))), "unrelated namespace or ID cannot acquire a record");
            assert!(binding_inventory(&dirs) == before, "absence/refusal preserves files");
        }
        let first = store
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
            .await
            .expect("complete through store");
        for historical in [false, true] {
            if historical {
                set.put_object(
                    bucket,
                    &encoded,
                    &mut PutObjReader::from_vec(payload(0x75)),
                    &ObjectOptions {
                        write_completion: crate::object_api::WriteCompletion::TailDrained,
                        ..opts.clone()
                    },
                )
                .await
                .expect("versioned successor");
            }
            wait_for_completion_trash_cleanup(&dirs).await;
            let before = binding_inventory(&dirs);
            let binding = store
                .lookup_multipart_completion_binding(bucket, object, &upload, &opts)
                .await
                .expect("completed observation")
                .expect("completed ownership");
            assert_eq!(binding.object(), object);
            assert!(binding.active_info().is_none());
            assert!(
                binding_inventory(&dirs) == before,
                "completed discovery cannot acknowledge, seal, or reclaim"
            );
            let retried = store
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
                .await
                .expect("completion rechecks exact version");
            assert_eq!(retried.version_id, first.version_id);
            assert!(retried.multipart_completion_replayed);
        }
    }

    async fn assert_completion_binding_rejects_invalid_metadata(mode: usize) {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "binding-invalid-completion";
        let object = "completed-object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x67)).await;
        complete(&set, bucket, object, &upload, parts).await.expect("real completion");
        wait_for_completion_trash_cleanup(&dirs).await;
        let raw = disks[0]
            .read_all(bucket, &format!("{object}/xl.meta"))
            .await
            .expect("physical completed metadata");
        if mode == 0 {
            // A donor copied into every slot remains only one physical vote.
            for disk in &disks {
                disk.write_all(bucket, &format!("{object}/xl.meta"), raw.clone())
                    .await
                    .expect("copy wrong-slot metadata");
            }
        } else if mode == 1 {
            for disk in &disks[2..] {
                disk.delete(bucket, &format!("{object}/xl.meta"), Default::default())
                    .await
                    .expect("leave target minority");
            }
        } else if mode == 2 {
            for disk in &disks {
                disk.write_all(bucket, &format!("{object}/xl.meta"), Bytes::from_static(b"corrupt metadata"))
                    .await
                    .expect("corrupt actual metadata");
            }
        } else if mode == 3 {
            set.disks.write().await[3] = None;
            set.disks.write().await[2] = None;
        } else {
            for disk in &disks {
                let mut fi = disk
                    .read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .expect("physical target");
                let mut publication = publication_identity(&fi)
                    .expect("native marker decodes")
                    .expect("native completion");
                publication.lineage.object = "another-key".to_owned();
                insert_str(
                    &mut fi.metadata,
                    "multipart-source-publication",
                    hex_simd::encode_to_string(
                        rmp_serde::to_vec_named(&publication).expect("fixture marker"),
                        hex_simd::AsciiCase::Lower,
                    ),
                );
                disk.write_metadata(bucket, bucket, object, fi)
                    .await
                    .expect("mismatched native identity");
            }
        }
        let before = binding_inventory(&dirs);
        let result = set
            .lookup_recorded_multipart_completion(bucket, object, &upload, &ObjectOptions::default())
            .await;
        assert!(result.is_err(), "uncertain or corrupt physical state must remain an error in mode {mode}");
        assert!(
            binding_inventory(&dirs) == before,
            "failure preserves all bytes and directory entries in mode {mode}"
        );
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_refuses_copied_wrong_slot() {
        assert_completion_binding_rejects_invalid_metadata(0).await;
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_refuses_minority() {
        assert_completion_binding_rejects_invalid_metadata(1).await;
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_refuses_corrupt_metadata() {
        assert_completion_binding_rejects_invalid_metadata(2).await;
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_refuses_offline_participants() {
        assert_completion_binding_rejects_invalid_metadata(3).await;
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_refuses_wrong_publication_identity() {
        assert_completion_binding_rejects_invalid_metadata(4).await;
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_preserves_ordinary_quorum_error_with_completed_target() {
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        let (dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
        crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "binding-preflight-error";
        let object = "object";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("bucket lifetime");
        let set = store.pools[0].disk_set[0].clone();
        let disks = set
            .get_disks_internal()
            .await
            .into_iter()
            .map(|disk| disk.expect("online fixture disk"))
            .collect::<Vec<_>>();
        let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x68)).await;
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let source = disks[0]
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{path}/xl.meta"))
            .await
            .expect("original active FI");
        complete(&set, bucket, object, &upload, parts)
            .await
            .expect("replayable target");
        let residual = disks[0].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).join("xl.meta");
        std::fs::create_dir_all(residual.parent().expect("source parent")).expect("stale source directory");
        std::fs::write(residual, source).expect("restore actual old FI bytes as a stale residue");
        let corrupt = disks[1].path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path).join("xl.meta");
        std::fs::create_dir_all(corrupt.parent().expect("source parent")).expect("corrupt source directory");
        std::fs::write(corrupt, b"corrupt source metadata").expect("one corrupt source participant");
        set.disks.write().await[3] = None;
        assert!(
            set.discover_completed_multipart_binding(bucket, object, &upload, &ObjectOptions::default())
                .await
                .expect("three physical completed copies")
        );
        let before = binding_inventory(&dirs);
        let ordinary = match store
            .get_multipart_info(bucket, object, &upload, &ObjectOptions::default())
            .await
        {
            Err(error) => error,
            Ok(_) => panic!("expected ordinary quorum failure"),
        };
        assert!(
            matches!(ordinary, StorageError::ErasureReadQuorum | StorageError::InsufficientReadQuorum(..)),
            "fixture must exercise a read quorum error"
        );
        let actual = store
            .lookup_multipart_completion_binding(bucket, object, &upload, &ObjectOptions::default())
            .await
            .expect_err("completed metadata cannot suppress preflight error");
        assert_eq!(std::mem::discriminant(&actual), std::mem::discriminant(&ordinary));
        assert!(binding_inventory(&dirs) == before, "preflight failure preserves actual storage");
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_completed_quorum_survives_corrupt_retained_control() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "binding-completed-independent";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x69)).await;
        crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        assert!(complete(&set, bucket, object, &upload, parts).await.is_err());
        crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
        for dir in &dirs {
            let control = dir
                .path()
                .join(RUSTFS_META_MULTIPART_BUCKET)
                .join(&path)
                .join(".mpu-source-state");
            assert!(control.is_file(), "real retained control exists");
            std::fs::write(control, b"corrupt retained control").expect("corrupt actual control");
        }
        assert!(matches!(
            set.get_multipart_info(bucket, object, &upload, &ObjectOptions::default())
                .await,
            Err(StorageError::InvalidUploadID(..))
        ));
        let before = binding_inventory(&dirs);
        let binding = set
            .lookup_recorded_multipart_completion(bucket, object, &upload, &ObjectOptions::default())
            .await
            .expect("completed evidence is independent")
            .expect("real completed write quorum");
        assert!(binding.active_info().is_none());
        assert!(
            binding_inventory(&dirs) == before,
            "lookup never repairs or inspects the corrupt retained control"
        );
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_refuses_mismatched_retained_owners() {
        for conflicting in [false, true] {
            let (dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = "binding-retained-owner";
            let object = "object";
            make_bucket_on_all(&disks, bucket).await;
            let (upload, _) = stage_upload(&set, bucket, object, &payload(0x73)).await;
            let path = SetDisks::get_upload_id_dir(bucket, object, &upload);
            for disk in &disks {
                let mut fi = disk
                    .read_version("", RUSTFS_META_MULTIPART_BUCKET, &path, "", &ReadOptions::default())
                    .await
                    .expect("actual source FI");
                strip_native_controls(&mut fi.metadata);
                if conflicting {
                    insert_str(&mut fi.metadata, "multipart-object", object.to_owned());
                }
                fi.metadata
                    .insert(RUSTFS_MULTIPART_OBJECT_KEY.to_owned(), "another-object".to_owned());
                disk.write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &path, fi)
                    .await
                    .expect("legacy owner mismatch");
                let root = disk.path().join(RUSTFS_META_MULTIPART_BUCKET).join(&path);
                let recovery = root.join(MULTIPART_RECOVERY_DIR);
                std::fs::create_dir_all(&recovery).expect("legacy recovery directory");
                std::fs::rename(root.join("xl.meta"), recovery.join("xl.meta")).expect("move actual legacy metadata to recovery");
            }
            assert!(matches!(
                set.get_multipart_info(bucket, object, &upload, &ObjectOptions::default())
                    .await,
                Err(StorageError::InvalidUploadID(..))
            ));
            let before = binding_inventory(&dirs);
            assert!(
                set.lookup_recorded_multipart_completion(bucket, object, &upload, &ObjectOptions::default())
                    .await
                    .is_err(),
                "retained namespace owner must match"
            );
            assert!(binding_inventory(&dirs) == before, "owner refusal preserves physical records");
        }
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_refuses_ambiguous_historical_versions() {
        let (dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "binding-ambiguous-history";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let opts = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &payload(0x71), &opts).await;
        set.clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &opts)
            .await
            .expect("real completed version");
        let duplicate = Uuid::new_v4();
        for disk in &disks {
            let mut fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("physical completion");
            // Adversarial duplicate namespace/upload identity, with otherwise
            // valid legacy metadata, must not contribute another vote.
            strip_native_controls(&mut fi.metadata);
            fi.version_id = Some(duplicate);
            disk.write_metadata(bucket, bucket, object, fi)
                .await
                .expect("duplicate historical identity");
        }
        set.put_object(
            bucket,
            object,
            &mut PutObjReader::from_vec(payload(0x72)),
            &ObjectOptions {
                write_completion: crate::object_api::WriteCompletion::TailDrained,
                ..opts.clone()
            },
        )
        .await
        .expect("unrelated latest successor");
        wait_for_completion_trash_cleanup(&dirs).await;
        let before = binding_inventory(&dirs);
        assert!(
            set.lookup_recorded_multipart_completion(bucket, object, &upload, &opts)
                .await
                .is_err(),
            "ambiguous historical versions remain uncertain"
        );
        assert!(
            binding_inventory(&dirs) == before,
            "ambiguity cannot acknowledge or alter stored versions"
        );
    }

    #[tokio::test]
    #[serial]
    async fn completion_binding_reads_real_crash_states_without_mutation() {
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};
        for mode in 0..3 {
            let (dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = "binding-recovery-evidence";
            let object = format!("native-{mode}");
            make_bucket_on_all(&disks, bucket).await;
            let (upload, parts) = stage_upload(&set, bucket, &object, &payload(0x65)).await;
            let path = SetDisks::get_upload_id_dir(bucket, &object, &upload);
            if mode == 2 {
                crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, &object);
                assert!(complete(&set, bucket, &object, &upload, parts.clone()).await.is_err());
                crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, &object);
            } else {
                let fault = rename_fault_injection::fail_rename_on(&object, &[2, 3]);
                let crash = rollback_fault_injection::arm(
                    &object,
                    0,
                    if mode == 0 {
                        rollback_fault_injection::Fault::CoordinatorPanic
                    } else {
                        rollback_fault_injection::Fault::RollbackCoordinatorPanic
                    },
                );
                assert!(complete(&set, bucket, &object, &upload, parts.clone()).await.is_err());
                drop(crash);
                drop(fault);
            }
            drop(
                set.acquire_write_lock_diag("evidence_tail_drained", bucket, &object)
                    .await
                    .expect("drain publication owner"),
            );
            let before = binding_inventory(&dirs);
            let ordinary = set
                .get_multipart_info(bucket, &object, &upload, &ObjectOptions::default())
                .await;
            let retained = set
                .check_multipart_upload_path_exists(bucket, &object, &upload, &path, MultipartMetadataQuorum::Read, true)
                .await;
            let mut heads = Vec::new();
            for disk in &disks {
                heads.push(disk.read_xl(RUSTFS_META_MULTIPART_BUCKET, &path, false).await.is_ok());
            }
            assert!(retained.is_ok(), "validated retained source exists in mode {mode}");
            if mode == 2 {
                assert!(heads.iter().all(|head| !head));
                assert!(matches!(ordinary, Err(StorageError::InvalidUploadID(..))));
            } else {
                assert!(ordinary.is_ok());
            }
            let binding = set
                .lookup_recorded_multipart_completion(bucket, &object, &upload, &ObjectOptions::default())
                .await
                .expect("lookup retained crash record")
                .expect("genuine retained record");
            assert!(binding.active_info().is_none());
            assert!(
                binding_inventory(&dirs) == before,
                "inspection preserves all directory entries and bytes in mode {mode}"
            );
            let retried = complete(&set, bucket, &object, &upload, parts).await;
            assert_eq!(
                retried
                    .as_ref()
                    .expect("real state remains completable")
                    .multipart_completion_replayed,
                mode == 2
            );
            assert!(retried.is_ok(), "real crash state remains completable");
        }
    }

    #[tokio::test]
    #[serial]
    async fn failed_complete_preserves_source_after_two_physical_publications_for_retry() {
        use crate::set_disk::core::io_primitives::rename_fault_injection;
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-source-quorum-rollback";
        let object = "failed_complete_preserves_source_after_two_physical_publications_for_retry";
        make_bucket_on_all(&disks, bucket).await;
        let old = payload(0x31);
        let (old_upload, old_parts) = stage_upload(&set, bucket, object, &old).await;
        complete(&set, bucket, object, &old_upload, old_parts)
            .await
            .expect("old destination commits");
        let old_files = snapshot_completion_files(&disks, bucket, object, false).await;
        let replacement = payload(0x62);
        let (upload, parts) = stage_upload(&set, bucket, object, &replacement).await;
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
        let fault = rename_fault_injection::fail_rename_on(object, &[2, 3]);
        let failed = complete(&set, bucket, object, &upload, parts.clone()).await;
        drop(fault);
        assert!(failed.is_err(), "two successful physical renames cannot meet write quorum three");
        assert_completion_files_preserved(&disks, bucket, &old_files).await;
        assert_eq!(read_object(&set, bucket, object).await.0, old);
        assert_completion_files_preserved(&disks, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
        let retried = complete(&set, bucket, object, &upload, parts)
            .await
            .expect("same upload and original ETags retry once");
        assert!(!retried.multipart_completion_replayed, "the failed publication was below write quorum");
        assert_eq!(read_object(&set, bucket, object).await.0, replacement);
        assert_completed_shards_match_source(&disks, bucket, object, &source_files).await;
    }

    #[tokio::test]
    #[serial]
    async fn minority_complete_after_coordinator_crash_cannot_replay_or_reclaim_source() {
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-source-minority-crash";
        let object = "minority_complete_after_coordinator_crash_cannot_replay_or_reclaim_source";
        make_bucket_on_all(&disks, bucket).await;
        let old = payload(0x32);
        let (old_upload, old_parts) = stage_upload(&set, bucket, object, &old).await;
        complete(&set, bucket, object, &old_upload, old_parts)
            .await
            .expect("old destination commits");
        let replacement = payload(0x63);
        let (upload, parts) = stage_upload(&set, bucket, object, &replacement).await;
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
        let fault = rename_fault_injection::fail_rename_on(object, &[2, 3]);
        let crash = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
        let first = complete(&set, bucket, object, &upload, parts.clone()).await;
        drop(crash);
        assert!(first.is_err(), "coordinator stopped after fanout and before undo");
        let mut published = 0;
        for disk in &disks {
            let fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("physical destination metadata");
            published += usize::from(
                rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                    == Some(upload.as_str()),
            );
        }
        assert_eq!(published, 2, "the crash must leave a real read-quorum minority publication");
        assert_completion_files_preserved(&disks, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
        complete(&set, bucket, object, &upload, parts.clone())
            .await
            .expect_err("two matching physical copies must not replay 200 or reclaim source");
        assert_completion_files_preserved(&disks, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
        let mut generations = HashSet::new();
        for disk in &disks {
            use crate::disk::multipart_source::{
                MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartSourceOperation, MultipartSourcePhase, MultipartSourceRequest,
                MultipartSourceResponse,
            };
            let inspected = disk
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: source.clone(),
                    operation: MultipartSourceOperation::Inspect { lineage: None },
                })
                .await
                .expect("inspect actual coordinator recovery after a second failed publication");
            let MultipartSourceResponse::Inspected(inspection) = inspected else {
                panic!("source inspection response")
            };
            let snapshot = inspection.snapshot.expect("durable recovered source state");
            assert_eq!(snapshot.phase, MultipartSourcePhase::Active);
            assert_eq!(snapshot.generation.epoch, 2, "each failed publication consumes its own generation");
            assert!(snapshot.head_sha256.is_some(), "recovery restores a real canonical head");
            generations.insert((snapshot.generation.epoch, snapshot.generation.nonce));
        }
        assert_eq!(generations.len(), 1, "second recovery activates one fresh common generation");
        drop(fault);
        let retried = complete(&set, bucket, object, &upload, parts)
            .await
            .expect("fresh final data directory permits retry after minority crash");
        assert!(
            !retried.multipart_completion_replayed,
            "a read-quorum minority was never a completed write quorum"
        );
        assert_eq!(read_object(&set, bucket, object).await.0, replacement);
        assert_completed_shards_match_source(&disks, bucket, object, &source_files).await;
    }

    #[tokio::test]
    #[serial]
    async fn minority_complete_read_quorum_heal_and_late_init_cannot_confirm_completion() {
        use crate::disk::multipart_source::{
            MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartSourceOperation, MultipartSourceRequest, publication_identity,
        };
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};
        use rustfs_heal_contracts::heal_channel::{DriveState, HealOpts, HealScanMode};

        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-minority-heal-late-init";
        let object = "minority-healed-version-keeps-unconfirmed-provenance";
        let body = payload(0x47);
        make_bucket_on_all(&disks, bucket).await;
        let versioned = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let late_disk = set.disks.write().await[3].take().expect("fourth physical participant");
        let upload = set
            .new_multipart_upload(bucket, object, &versioned)
            .await
            .expect("three initialized participants meet the original Create write quorum");
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload.upload_id);
        let (created, _) = set
            .check_upload_id_exists(bucket, object, &upload.upload_id, true)
            .await
            .expect("actual Create metadata before part upload or publication");
        let version = created.version_id.expect("Create preallocates one stable version");
        let original_directory = created.data_dir.expect("Create source directory");
        // Preserve the original Create callback's common FI, assigning only
        // the real fourth shard slot exactly as write_unique_file_info does.
        // No target metadata, publication result or native anchor is forged.
        let mut late_init = created.clone();
        late_init.erasure.index = created.erasure.distribution[3];
        late_init.fresh = true;
        assert!(matches!(
            late_disk.read_xl(RUSTFS_META_MULTIPART_BUCKET, &source, false).await,
            Err(DiskError::FileNotFound)
        ));
        let parts = vec![
            put_test_part_with_opts(&set, bucket, object, &upload.upload_id, 1, (&body, body.len() as i64), &versioned).await,
        ];
        let third_source_shard = disks[2]
            .read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{source}/{original_directory}/part.1"))
            .await
            .expect("acknowledged original third shard");
        let rejected_logical_slot = created.erasure.distribution[2] - 1;
        let fault = rename_fault_injection::fail_rename_on(object, &[rejected_logical_slot]);
        let crash = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
        let failed = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload.upload_id, parts.clone(), &versioned)
            .await;
        drop(crash);
        drop(fault);
        assert!(failed.is_err(), "lose the original owner before its Undo capabilities can be spent");
        for (slot, disk) in disks.iter().enumerate() {
            let current = disk
                .read_version("", bucket, object, &version.to_string(), &ReadOptions::default())
                .await;
            if slot < 2 {
                let fi = current.expect("two actual native publications");
                assert_eq!(
                    rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID),
                    Some(upload.upload_id.as_str())
                );
                assert_ne!(fi.data_dir, Some(original_directory));
            } else {
                assert!(matches!(current, Err(DiskError::FileNotFound | DiskError::FileVersionNotFound)));
            }
        }
        // Rejoin the never-initialized participant before real healing.
        // It may receive target FI/shards, but its unique Init callback is
        // still undispatched and no source root or native anchor exists.
        set.disks.write().await[3] = Some(late_disk.clone());
        assert!(matches!(
            late_disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &source, -1).await,
            Err(DiskError::FileNotFound)
        ));
        let (healed, error) = set
            .heal_object(
                bucket,
                object,
                &version.to_string(),
                &HealOpts {
                    scan_mode: HealScanMode::Deep,
                    ..Default::default()
                },
            )
            .await
            .expect("the real heal path reconstructs the missing physical shard from read quorum two");
        assert!(error.is_none(), "the online third participant must heal successfully: {error:?}");
        assert_eq!(healed.after.drives[2].state, DriveState::Ok.to_string());
        assert_eq!(healed.after.drives[3].state, DriveState::Ok.to_string());
        let third = disks[2]
            .read_version("", bucket, object, &version.to_string(), &ReadOptions::default())
            .await
            .expect("actual healed metadata on the third physical slot");
        let publication = publication_identity(&third)
            .expect("healing preserves the genuine completion tuple")
            .expect("native publication identity");
        assert_eq!(third.erasure.index, third.erasure.distribution[2]);
        assert_eq!(third.data_dir, Some(publication.final_data_dir));
        assert_eq!(
            disks[2]
                .read_all(bucket, &format!("{object}/{}/part.1", publication.final_data_dir))
                .await
                .expect("actual reconstructed third shard"),
            third_source_shard,
            "heal must reconstruct the correct physical shard, not copy a donor's shard index"
        );
        let entries = disks[2]
            .list_dir(bucket, bucket, &format!("{object}/{}", publication.final_data_dir), -1)
            .await
            .expect("healed physical data directory");
        assert!(
            entries
                .iter()
                .all(|entry| entry.trim_end_matches('/') != ".mpu-source-retirement"),
            "ordinary heal cannot manufacture this participant's native retirement anchor"
        );
        disks[2]
            .recover_multipart_source(MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: source.clone(),
                operation: MultipartSourceOperation::ConfirmTerminal {
                    expected: None,
                    publication: publication.clone(),
                    challenge: Uuid::new_v4(),
                },
            })
            .await
            .expect_err("a genuine healed FI is not this disk's own native publication witness");
        let fourth = late_disk
            .read_version("", bucket, object, &version.to_string(), &ReadOptions::default())
            .await
            .expect("real heal also reconstructs the never-initialized participant");
        assert_eq!(fourth.erasure.index, fourth.erasure.distribution[3]);
        assert_eq!(fourth.data_dir, Some(publication.final_data_dir));
        assert_eq!(
            publication_identity(&fourth)
                .expect("healed fourth tuple decodes")
                .expect("healed fourth tuple remains present"),
            publication,
            "ordinary heal preserves the real producer tuple without becoming its producer"
        );
        let fourth_entries = late_disk
            .list_dir(bucket, bucket, &format!("{object}/{}", publication.final_data_dir), -1)
            .await
            .expect("real fourth reconstructed data directory");
        assert!(
            fourth_entries
                .iter()
                .all(|entry| entry.trim_end_matches('/') != ".mpu-source-retirement")
        );
        assert!(matches!(
            late_disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &source, -1).await,
            Err(DiskError::FileNotFound)
        ));
        let inspected = late_disk
            .recover_multipart_source(MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: source.clone(),
                operation: MultipartSourceOperation::Inspect { lineage: None },
            })
            .await
            .expect("inspect truly absent fourth source root");
        let crate::disk::multipart_source::MultipartSourceResponse::Inspected(inspection) = inspected else {
            panic!("source inspection response")
        };
        assert!(inspection.snapshot.is_none() && inspection.original.is_none());
        late_disk
            .recover_multipart_source(MultipartSourceRequest {
                protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                path: source.clone(),
                operation: MultipartSourceOperation::ConfirmTerminal {
                    expected: None,
                    publication,
                    challenge: Uuid::new_v4(),
                },
            })
            .await
            .expect_err("RootMissing with valid healed target FI must still require this disk's own native anchor");
        assert_eq!(read_object(&set, bucket, object).await.0, body);
        let target_before = snapshot_completion_files(&disks, bucket, object, false).await;
        let error = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload.upload_id, parts.clone(), &versioned)
            .await
            .expect_err("three FI copies and only two native producers cannot replay 200");
        assert!(
            matches!(error, StorageError::ErasureWriteQuorum),
            "retry retains typed uncertainty: {error:?}"
        );
        assert_completion_files_preserved(&disks, bucket, &target_before).await;
        assert!(matches!(
            late_disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &source, -1).await,
            Err(DiskError::FileNotFound)
        ));

        late_disk
            .write_metadata(bucket, RUSTFS_META_MULTIPART_BUCKET, &source, late_init)
            .await
            .expect("release the fourth participant's unique original Init callback");
        for (offset, disk) in disks[2..].iter().enumerate() {
            let active = disk
                .read_version("", RUSTFS_META_MULTIPART_BUCKET, &source, &version.to_string(), &ReadOptions::default())
                .await
                .expect("both remaining original heads are physically present");
            assert_eq!(active.data_dir, Some(original_directory));
            assert_eq!(active.erasure.index, active.erasure.distribution[offset + 2]);
        }
        let successor_body = payload(0x78);
        let successor = set
            .put_object(
                bucket,
                object,
                &mut PutObjReader::from_vec(successor_body.clone()),
                &ObjectOptions {
                    write_completion: crate::object_api::WriteCompletion::TailDrained,
                    ..versioned.clone()
                },
            )
            .await
            .expect("ordinary versioned successor PUT commits after the unacknowledged minority");
        assert_ne!(successor.version_id, Some(version));
        let successor_before = snapshot_completion_files(&disks, bucket, object, false).await;
        let mut version_counts = Vec::new();
        for disk in &disks {
            let raw = disk
                .read_xl(bucket, object, false)
                .await
                .expect("actual successor version stack");
            let versions = FileMeta::load(&raw.buf)
                .expect("valid actual version stack")
                .get_all_file_info_versions(bucket, object, true)
                .expect("decode actual stored versions");
            assert_eq!(
                versions.versions.iter().filter(|fi| fi.version_id == Some(version)).count(),
                1,
                "the two producers and both real healed participants contain the historical C version"
            );
            version_counts.push(versions.versions.len());
        }
        let error = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload.upload_id, parts, &versioned)
            .await
            .expect_err("late Init cannot turn the healed historical version into a fresh native quorum");
        assert!(
            matches!(error, StorageError::ErasureWriteQuorum),
            "historical proof still requires actual producers: {error:?}"
        );
        assert_completion_files_preserved(&disks, bucket, &successor_before).await;
        assert_eq!(read_object(&set, bucket, object).await.0, successor_body);
        assert_eq!(
            set.get_object_info(bucket, object, &versioned)
                .await
                .expect("latest successor metadata")
                .version_id,
            successor.version_id
        );
        for (disk, expected_count) in disks.iter().zip(version_counts) {
            let raw = disk
                .read_xl(bucket, object, false)
                .await
                .expect("unchanged actual version stack");
            assert_eq!(
                FileMeta::load(&raw.buf)
                    .expect("valid actual version stack")
                    .get_all_file_info_versions(bucket, object, true)
                    .expect("decode actual stored versions")
                    .versions
                    .len(),
                expected_count,
                "retry neither adds a completion version nor rewrites the successor"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn minority_complete_with_partial_terminal_seals_recovers_through_all_participants() {
        use crate::disk::multipart_source::{
            MULTIPART_SOURCE_PROTOCOL_VERSION, MultipartProofKind, MultipartSourceOperation, MultipartSourceRequest,
            MultipartSourceResponse,
        };
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-partial-terminal-seal";
        let object = "minority-complete-partial-terminal-seals";
        make_bucket_on_all(&disks, bucket).await;
        let (old_upload, old_parts) = stage_upload(&set, bucket, object, &payload(0x25)).await;
        complete(&set, bucket, object, &old_upload, old_parts)
            .await
            .expect("old object commits");
        let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x65)).await;
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
        let fault = rename_fault_injection::fail_rename_on(object, &[2, 3]);
        let crash = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
        let interrupted = complete(&set, bucket, object, &upload, parts.clone()).await;
        drop(crash);
        drop(fault);
        assert!(interrupted.is_err(), "lose the coordinator before owned compensation");
        let challenge = Uuid::new_v4();
        let mut seals = 0;
        for (slot, disk) in disks.iter().enumerate() {
            let fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("physical target");
            if get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID) != Some(upload.as_str()) {
                continue;
            }
            let publication = publication_identity(&fi)
                .expect("publication marker decodes")
                .expect("native publication marker");
            let response = disk
                .recover_multipart_source(MultipartSourceRequest {
                    protocol_version: MULTIPART_SOURCE_PROTOCOL_VERSION,
                    path: source.clone(),
                    operation: MultipartSourceOperation::ConfirmTerminal {
                        expected: None,
                        publication: publication.clone(),
                        challenge,
                    },
                })
                .await
                .expect("seal one exact minority publication");
            let MultipartSourceResponse::TerminalConfirmed(proof) = response else {
                panic!("terminal confirmation response")
            };
            proof
                .verify_with_authority(&set.multipart_proof_verification_context())
                .expect("native authenticated seal");
            assert_eq!(proof.kind, MultipartProofKind::TerminalTarget);
            assert_eq!(proof.challenge, challenge);
            assert_eq!(proof.snapshot.physical_slot, slot);
            assert_eq!(proof.snapshot.publication.as_ref(), Some(&publication));
            seals += 1;
        }
        assert_eq!(seals, 2, "two local seals do not establish a terminal quorum");
        assert_completion_files_preserved(&disks, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
        let gate = Arc::new(TestCompletionAuthorization {
            allowed: std::sync::atomic::AtomicBool::new(false),
            calls: std::sync::atomic::AtomicUsize::new(0),
            expected_marker: None,
        });
        let guarded_opts = ObjectOptions {
            multipart_completion_authorization: Some(gate.clone()),
            ..Default::default()
        };
        let denied = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &guarded_opts)
            .await;
        assert!(
            matches!(denied, Err(Error::PrefixAccessDenied(..))),
            "restored source must be authorized before publication"
        );
        gate.allowed.store(true, std::sync::atomic::Ordering::SeqCst);
        let retried = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &guarded_opts)
            .await
            .expect("authorized recovery retains all-N blocked restore and activation");
        assert!(gate.calls.load(std::sync::atomic::Ordering::SeqCst) >= 2);
        assert!(
            !retried.multipart_completion_replayed,
            "a partial seal cannot acknowledge the old minority"
        );
        assert_eq!(read_object(&set, bucket, object).await.0, payload(0x65));
        assert_completed_shards_match_source(&disks, bucket, object, &source_files).await;
    }

    #[tokio::test]
    #[serial]
    async fn minority_complete_then_abort_cannot_replay_from_missing_source() {
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-aborted-minority-replay";
        let object = "minority-complete-abort-no-replay";
        make_bucket_on_all(&disks, bucket).await;
        let (old_upload, old_parts) = stage_upload(&set, bucket, object, &payload(0x42)).await;
        complete(&set, bucket, object, &old_upload, old_parts)
            .await
            .expect("old destination commits");
        let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x79)).await;
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
        let fault = rename_fault_injection::fail_rename_on(object, &[2, 3]);
        let crash = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
        let interrupted = complete(&set, bucket, object, &upload, parts.clone()).await;
        drop(crash);
        drop(fault);
        assert!(interrupted.is_err(), "coordinator must stop before undo after two publications");
        let mut published = 0;
        for disk in &disks {
            let fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("physical partial publication");
            published += usize::from(
                rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                    == Some(upload.as_str()),
            );
        }
        assert_eq!(published, 2, "two matching copies are below the completion write quorum");
        assert_completion_files_preserved(&disks, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
        let partial_destination = snapshot_completion_files(&disks, bucket, object, false).await;
        set.abort_multipart_upload(bucket, object, &upload, &ObjectOptions::default())
            .await
            .expect("Abort removes the retained canonical upload");
        for (disk, files) in disks.iter().zip(&source_files) {
            for (path, _) in files {
                assert!(
                    matches!(
                        disk.read_all(RUSTFS_META_MULTIPART_BUCKET, path).await,
                        Err(DiskError::FileNotFound | DiskError::VolumeNotFound)
                    ),
                    "Abort must actually remove {path}"
                );
            }
        }
        let retry = complete(&set, bucket, object, &upload, parts)
            .await
            .expect_err("missing upload must not turn a two-copy publication into replay 200");
        assert!(
            matches!(retry, StorageError::InvalidUploadID(..)),
            "all four readable disks prove no completed write quorum: {retry:?}"
        );
        assert_completion_files_preserved(&disks, bucket, &partial_destination).await;
    }

    #[tokio::test]
    #[serial]
    async fn absent_source_replay_requires_physical_write_quorum_and_validates_parts() {
        use crate::set_disk::core::io_primitives::rename_fault_injection;
        for committed_copies in [3, 4] {
            let (_dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = "mpu-missing-source-quorum";
            let object = if committed_copies == 3 {
                "missing-source-three-copy-replay"
            } else {
                "missing-source-four-copy-replay"
            };
            make_bucket_on_all(&disks, bucket).await;
            let versioned = ObjectOptions {
                versioned: true,
                ..Default::default()
            };
            let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &payload(0x7a), &versioned).await;
            let fault = rename_fault_injection::fail_rename_on(object, if committed_copies == 3 { &[3] } else { &[] });
            let completed = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
                .await
                .expect("a completed write quorum publishes");
            drop(fault);
            let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
            let mut physical_copies = Vec::new();
            for (index, disk) in disks.iter().enumerate() {
                assert!(
                    matches!(
                        disk.read_all(RUSTFS_META_MULTIPART_BUCKET, &format!("{source}/xl.meta"))
                            .await,
                        Err(DiskError::FileNotFound | DiskError::VolumeNotFound)
                    ),
                    "successful cleanup removes canonical upload metadata"
                );
                match disk.read_version("", bucket, object, "", &ReadOptions::default()).await {
                    Ok(fi)
                        if rustfs_utils::http::get_consistent_str(
                            &fi.metadata,
                            rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID,
                        ) == Some(upload.as_str()) =>
                    {
                        physical_copies.push(index)
                    }
                    Err(DiskError::FileNotFound | DiskError::VolumeNotFound) => {}
                    other => panic!("unexpected physical completion metadata: {other:?}"),
                }
            }
            assert_eq!(physical_copies.len(), committed_copies);
            if committed_copies == 3 {
                // Two visible copies and one unavailable prior participant
                // do not prove absence. Keep the result retryable.
                let index = physical_copies[0];
                let unavailable = set.disks.write().await[index].take().expect("known physical participant");
                let incomplete = set
                    .clone()
                    .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
                    .await;
                set.disks.write().await[index] = Some(unavailable);
                assert!(
                    matches!(incomplete, Err(StorageError::ErasureWriteQuorum)),
                    "an unreadable prior participant must not become NoSuchUpload or replay 200: {incomplete:?}"
                );
            }
            let retried = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
                .await
                .expect("three or four exact physical copies prove completed publication");
            assert!(retried.multipart_completion_replayed);
            assert_eq!(retried.version_id, completed.version_id);
            assert_eq!(retried.etag, completed.etag);
            let mut wrong_parts = parts;
            wrong_parts[0].etag = Some("wrong-original-part-etag".to_owned());
            let wrong = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload, wrong_parts, &versioned)
                .await
                .expect_err("a proven completion must validate its original part list");
            assert!(
                matches!(wrong, StorageError::InvalidPart(..)),
                "part mismatch belongs to the committed write-quorum identity: {wrong:?}"
            );
            for index in physical_copies {
                let raw = disks[index]
                    .read_xl(bucket, object, false)
                    .await
                    .expect("committed physical versions");
                let versions = FileMeta::load(&raw.buf)
                    .expect("decode committed versions")
                    .get_all_file_info_versions(bucket, object, true)
                    .expect("committed version stack");
                assert_eq!(versions.versions.len(), 1, "replay must not add a version");
                assert_eq!(versions.versions[0].version_id, completed.version_id);
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn historical_absent_source_replay_tolerates_one_unreadable_metadata_copy() {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-historical-corrupt-copy";
        let object = "historical-absent-source-corrupt-copy";
        make_bucket_on_all(&disks, bucket).await;
        let versioned = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &payload(0x6a), &versioned).await;
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
        let completed = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
            .await
            .expect("original completion reaches write quorum");
        let completed_files = snapshot_completion_files(&disks, bucket, object, false).await;
        let mut successor_body = PutObjReader::from_vec(payload(0x7b));
        let successor = set
            .put_object(bucket, object, &mut successor_body, &versioned)
            .await
            .expect("successor version commits");
        drop(
            set.acquire_write_lock_diag("historical_replay_corruption_fixture_tail", bucket, object)
                .await
                .expect("successor physical tail drains"),
        );
        let latest_files = snapshot_completion_files(&disks, bucket, object, false).await;
        let metadata_path = format!("{object}/xl.meta");
        let original_bad_disk_bytes = disks[3]
            .read_all(bucket, &metadata_path)
            .await
            .expect("fourth disk original metadata");
        for duplicate_version in [false, true] {
            let corrupt = if duplicate_version {
                let mut metadata = FileMeta::load(&original_bad_disk_bytes).expect("original fourth-disk metadata");
                let mut duplicate = metadata
                    .get_all_file_info_versions(bucket, object, true)
                    .expect("version stack")
                    .versions
                    .into_iter()
                    .find(|fi| fi.version_id == completed.version_id)
                    .expect("original completed version");
                duplicate.version_id = Some(Uuid::new_v4());
                metadata
                    .add_version(duplicate)
                    .expect("install duplicate completion identity");
                metadata
                    .marshal_msg()
                    .expect("valid envelope around duplicate matching versions")
            } else {
                let mut corrupt = original_bad_disk_bytes.to_vec();
                let mut cursor = Cursor::new(&corrupt[8..]);
                let metadata_len = usize::try_from(rmp::decode::read_bin_len(&mut cursor).expect("metadata bin framing"))
                    .expect("metadata length fits usize");
                let crc_start = 8 + usize::try_from(cursor.position()).expect("framing position fits usize") + metadata_len;
                assert_eq!(corrupt[crc_start], 0xce, "CRC uses the existing uint32 envelope");
                assert!(crc_start + 5 <= corrupt.len());
                corrupt[crc_start + 1] ^= 1;
                corrupt
            };
            disks[3]
                .write_all(bucket, &metadata_path, Bytes::from(corrupt.clone()))
                .await
                .expect("install exactly one bad physical metadata copy");
            let raw = disks[3]
                .read_xl(bucket, object, false)
                .await
                .expect("raw reader still accepts the outer envelope");
            if duplicate_version {
                let versions = FileMeta::load(&raw.buf)
                    .expect("duplicate fixture remains decodable")
                    .get_all_file_info_versions(bucket, object, true)
                    .expect("duplicate fixture version payloads");
                assert_eq!(
                    versions
                        .versions
                        .iter()
                        .filter(|fi| rustfs_utils::http::get_consistent_str(
                            &fi.metadata,
                            rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID
                        ) == Some(upload.as_str()))
                        .count(),
                    2
                );
            } else {
                assert!(
                    FileMeta::load(&raw.buf).is_err(),
                    "the failure must occur after read_xl, inside FileMeta::load"
                );
            }
            let replayed = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
                .await
                .expect("three valid historical copies independently prove completion");
            assert!(replayed.multipart_completion_replayed);
            assert_eq!(replayed.version_id, completed.version_id);
            assert_eq!(replayed.etag, completed.etag);
            let unavailable = set.disks.write().await[0]
                .take()
                .expect("one good physical copy becomes unavailable");
            let insufficient = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
                .await;
            set.disks.write().await[0] = Some(unavailable);
            assert!(
                matches!(insufficient, Err(StorageError::ErasureWriteQuorum)),
                "two good copies plus corrupt and unavailable participants must stay retryable: {insufficient:?}"
            );
            assert_completion_files_preserved(&disks[..3], bucket, &latest_files[..3]).await;
            assert_eq!(
                disks[3]
                    .read_all(bucket, &metadata_path)
                    .await
                    .expect("bad-copy bytes remain untouched")
                    .as_ref(),
                corrupt.as_slice()
            );
            for (index, disk) in disks.iter().enumerate() {
                for (path, _) in &source_files[index] {
                    assert!(
                        matches!(
                            disk.read_all(RUSTFS_META_MULTIPART_BUCKET, path).await,
                            Err(DiskError::FileNotFound | DiskError::VolumeNotFound)
                        ),
                        "replay must not recreate upload source {path}"
                    );
                }
                for (path, expected) in completed_files[index]
                    .iter()
                    .chain(&latest_files[index])
                    .filter(|(path, _)| path.ends_with("/part.1"))
                {
                    assert_eq!(
                        &disk
                            .read_all(bucket, path)
                            .await
                            .expect("historical and latest shard bytes remain"),
                        expected
                    );
                }
                if index < 3 {
                    let raw = disk
                        .read_xl(bucket, object, false)
                        .await
                        .expect("valid physical version stack");
                    let versions = FileMeta::load(&raw.buf)
                        .expect("valid metadata")
                        .get_all_file_info_versions(bucket, object, true)
                        .expect("valid versions");
                    assert_eq!(versions.versions.len(), 2, "replay adds no versions");
                    assert_eq!(
                        versions
                            .versions
                            .iter()
                            .filter(|fi| fi.version_id == completed.version_id)
                            .count(),
                        1
                    );
                    assert_eq!(
                        versions
                            .versions
                            .iter()
                            .filter(|fi| fi.version_id == successor.version_id)
                            .count(),
                        1
                    );
                }
            }
            disks[3]
                .write_all(bucket, &metadata_path, original_bad_disk_bytes.clone())
                .await
                .expect("restore intended fixture corruption");
        }
    }

    #[tokio::test]
    #[serial]
    async fn tiny_multipart_cold_root_missing_replay_requires_native_publication_witnesses() {
        use crate::disk::DeleteOptions;
        use crate::disk::multipart_source::ProofVerificationContext;
        use crate::layout::endpoints::{EndpointServerPools, PoolEndpoints, SetupType};
        use crate::set_disk::ops::object::hermetic_set_disks_support::hermetic_set_disks_isolated;
        for size in [0, 1] {
            let (_dirs, disks, set) = hermetic_set_disks_isolated(4).await;
            let bucket = "mpu-tiny-cold-terminal";
            let object = if size == 0 {
                "empty-parts-backed"
            } else {
                "one-byte-parts-backed"
            };
            make_bucket_on_all(&disks, bucket).await;
            let body = vec![0x71; size];
            let opts = ObjectOptions {
                versioned: true,
                ..Default::default()
            };
            let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &body, &opts).await;
            let completed = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
                .await
                .expect("tiny physical multipart completes");
            let version = completed.version_id.expect("versioned completion has a stable version");
            let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
            for disk in &disks {
                assert!(
                    matches!(
                        disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &source, -1).await,
                        Err(DiskError::FileNotFound)
                    ),
                    "normal success removes the entire source root"
                );
                let fi = disk
                    .read_version("", bucket, object, &version.to_string(), &ReadOptions::default())
                    .await
                    .expect("tiny completed physical FI");
                assert!(
                    !fi.inline_data() && fi.data_dir.is_some(),
                    "zero/one-byte MPU still publishes its physical data directory"
                );
            }
            let mut target_metadata = Vec::new();
            for disk in &disks {
                target_metadata.push(
                    disk.read_all(bucket, &format!("{object}/xl.meta"))
                        .await
                        .expect("original tiny target metadata"),
                );
            }
            let donor = &disks[3];
            let donor_fi = donor
                .read_version("", bucket, object, &version.to_string(), &ReadOptions::default())
                .await
                .expect("donor physical FI");
            let directory = donor_fi.data_dir.expect("tiny physical directory");
            let mut paths = vec![format!("{object}/xl.meta")];
            for part in &donor_fi.parts {
                paths.push(format!("{object}/{directory}/part.{}", part.number));
                paths.push(format!("{object}/{directory}/part.{}.meta", part.number));
                if let Some(integrity) = &part.integrity {
                    paths.push(format!("{object}/{directory}/{}", integrity.file_name()));
                }
            }
            paths.sort_unstable();
            paths.dedup();
            let mut donor_files = Vec::new();
            for path in paths {
                donor_files.push((
                    path.clone(),
                    donor
                        .read_all(bucket, &path)
                        .await
                        .expect("donor ordinary metadata and shard file"),
                ));
            }
            let endpoints = disks.iter().map(|disk| disk.endpoint()).collect::<Vec<_>>();
            let format = set.format.clone();
            let retired_instance = Arc::downgrade(&set.ctx);
            let retired_authority = match set.multipart_proof_verification_context() {
                ProofVerificationContext::Local(authority) => Arc::downgrade(&authority),
                ProofVerificationContext::RpcOnly => panic!("fixture must use a credential-free local authority"),
            };
            drop(set);
            drop(disks);
            assert!(
                retired_instance.upgrade().is_none(),
                "cold reopen must retain no original InstanceContext"
            );
            assert!(
                retired_authority.upgrade().is_none(),
                "cold reopen must retain no old authority or disk/set objects"
            );

            let mut reopened = Vec::new();
            for endpoint in &endpoints {
                reopened.push(
                    new_disk(
                        endpoint,
                        &DiskOption {
                            cleanup: false,
                            health_check: false,
                        },
                    )
                    .await
                    .expect("cold open formatted backend"),
                );
            }
            let context = Arc::new(crate::runtime::instance::InstanceContext::new());
            context.update_erasure_type(SetupType::Erasure).await;
            let topology = EndpointServerPools(vec![PoolEndpoints {
                legacy: false,
                set_count: 1,
                drives_per_set: 4,
                endpoints: endpoints.clone().into(),
                cmd_line: String::new(),
                platform: String::new(),
            }]);
            context
                .bind_multipart_proof_topology(&topology)
                .expect("new cold owner has a complete physical topology");
            let cold = SetDisks::new_with_instance_ctx(
                "tiny-multipart-cold-owner".to_owned(),
                Arc::new(RwLock::new(reopened.iter().cloned().map(Some).collect())),
                4,
                2,
                0,
                0,
                endpoints,
                format,
                Vec::new(),
                context,
            )
            .await;
            // Model an ordinary healed metadata/shard copy. The private
            // native publication witness is deliberately not copied.
            reopened[3]
                .delete(
                    bucket,
                    object,
                    DeleteOptions {
                        recursive: true,
                        ..Default::default()
                    },
                )
                .await
                .expect("replace one physical target with donor data");
            for (path, bytes) in &donor_files {
                reopened[3]
                    .write_all(bucket, path, bytes.clone())
                    .await
                    .expect("restore donor metadata/shard bytes only");
                assert_eq!(&reopened[3].read_all(bucket, path).await.expect("read exact donor file"), bytes);
            }
            let fi = reopened[3]
                .read_version("", bucket, object, &version.to_string(), &ReadOptions::default())
                .await
                .expect("donor FI remains ordinary readable metadata");
            assert_eq!(fi.erasure.distribution.get(3), Some(&fi.erasure.index));
            let replayed = cold
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
                .await
                .expect("three cold native witnesses prove the original completion");
            assert!(replayed.multipart_completion_replayed);
            assert_eq!(replayed.version_id, Some(version));
            assert_eq!(replayed.etag, completed.etag);
            cold.disks.write().await[0] = None;
            let unavailable = cold
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &opts)
                .await;
            cold.disks.write().await[0] = Some(reopened[0].clone());
            assert!(
                matches!(unavailable, Err(StorageError::ErasureWriteQuorum)),
                "two real native witnesses plus a readable donor copy cannot acknowledge replay: {unavailable:?}"
            );
            let replayed = cold
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts, &opts)
                .await
                .expect("restoring the third genuine witness recovers replay");
            assert!(replayed.multipart_completion_replayed);
            assert_eq!(replayed.version_id, Some(version));
            let mut reader = cold
                .get_object_reader(bucket, object, None, HeaderMap::new(), &opts)
                .await
                .expect("cold completed body");
            let mut actual = Vec::new();
            reader.stream.read_to_end(&mut actual).await.expect("whole cold tiny payload");
            assert_eq!(actual, body);
            for (slot, disk) in reopened.iter().enumerate() {
                assert_eq!(
                    disk.read_all(bucket, &format!("{object}/xl.meta"))
                        .await
                        .expect("unchanged target metadata"),
                    target_metadata[slot],
                    "cold replay must not rewrite or add a version"
                );
                let versions = FileMeta::load(&target_metadata[slot])
                    .expect("tiny version envelope")
                    .get_all_file_info_versions(bucket, object, true)
                    .expect("tiny version stack");
                assert_eq!(versions.versions.len(), 1);
                assert_eq!(versions.versions[0].version_id, Some(version));
                assert!(
                    matches!(
                        disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &source, -1).await,
                        Err(DiskError::FileNotFound)
                    ),
                    "replay never recreates the retired upload root"
                );
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn complete_and_root_missing_replay_bind_reconnected_local_disk_handles() {
        let (_dirs, original_disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-reconnected-authority";
        let object = "complete-reconnect-then-root-missing-replay";
        make_bucket_on_all(&original_disks, bucket).await;
        let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x54)).await;
        let mut disks = original_disks;
        let mut completed_etag = None;
        for replay in [false, true] {
            let mut reconnected = Vec::new();
            for disk in &disks {
                let fresh = new_disk(
                    &disk.endpoint(),
                    &DiskOption {
                        cleanup: false,
                        health_check: false,
                    },
                )
                .await
                .expect("fresh local reconnect handle");
                assert!(!Arc::ptr_eq(disk, &fresh), "fixture must exercise an unbound new handle");
                assert_eq!(
                    fresh.get_disk_id().await.expect("reconnected format identity"),
                    disk.get_disk_id().await.expect("original format identity")
                );
                reconnected.push(fresh);
            }
            *set.disks.write().await = reconnected.iter().cloned().map(Some).collect();
            // No fixture/native bind call is made on the new handles.
            // Both entry paths must attach the actual owning set context.
            let result = complete(&set, bucket, object, &upload, parts.clone())
                .await
                .expect("current snapshot is bound at the MPU entry point");
            assert_eq!(result.multipart_completion_replayed, replay);
            if replay {
                assert_eq!(result.etag, completed_etag);
            } else {
                completed_etag = result.etag;
            }
            assert_eq!(read_object(&set, bucket, object).await.0, payload(0x54));
            disks = reconnected;
        }
    }

    #[tokio::test]
    #[serial]
    async fn legacy_completed_object_without_native_marker_requires_physical_write_quorum() {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-legacy-terminal-replay";
        let object = "legacy-completion-without-native-capabilities";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x52)).await;
        let completed = complete(&set, bucket, object, &upload, parts.clone())
            .await
            .expect("original completion commits and removes all source rights");
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let mut legacy = Vec::new();
        for disk in &disks {
            assert!(
                matches!(
                    disk.list_dir(bucket, RUSTFS_META_MULTIPART_BUCKET, &source, -1).await,
                    Err(DiskError::FileNotFound)
                ),
                "fixture has no remaining source/Undo records"
            );
            let mut fi = disk
                .read_version("", bucket, object, "", &ReadOptions::default())
                .await
                .expect("completed metadata");
            strip_native_controls(&mut fi.metadata);
            disk.write_metadata("", bucket, object, fi.clone())
                .await
                .expect("legacy metadata fixture");
            legacy.push(fi);
        }
        let full = set.get_disks_internal().await;
        *set.disks.write().await = full
            .iter()
            .enumerate()
            .map(|(slot, disk)| if slot < 2 { disk.clone() } else { None })
            .collect();
        let minority = complete(&set, bucket, object, &upload, parts.clone()).await;
        *set.disks.write().await = full;
        assert!(
            matches!(minority, Err(StorageError::ErasureWriteQuorum)),
            "two readable physical copies cannot replay a legacy completion: {minority:?}"
        );
        let replayed = complete(&set, bucket, object, &upload, parts.clone())
            .await
            .expect("legacy write quorum remains compatible");
        assert!(replayed.multipart_completion_replayed);
        assert_eq!(replayed.etag, completed.etag);
        for (disk, fi) in disks.iter().zip(&legacy) {
            let mut malformed = fi.clone();
            insert_str(&mut malformed.metadata, "multipart-source-publication", "{malformed".to_owned());
            disk.write_metadata("", bucket, object, malformed)
                .await
                .expect("malformed present marker fixture");
        }
        complete(&set, bucket, object, &upload, parts)
            .await
            .expect_err("a malformed present native marker must never fall back to legacy replay");
        for (disk, fi) in disks.iter().zip(legacy) {
            disk.write_metadata("", bucket, object, fi)
                .await
                .expect("restore fixture metadata");
        }
        assert_eq!(read_object(&set, bucket, object).await.0, payload(0x52));
    }

    #[tokio::test]
    #[serial]
    async fn terminal_complete_cannot_overwrite_unversioned_successor_or_resurrect_deleted_object() {
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};

        for deleted in [false, true] {
            let (_dirs, store) = crate::bucket::metadata_sys::test_support::isolated_store_over_temp_disks().await;
            crate::bucket::metadata_sys::init_bucket_metadata_sys(store.clone(), Vec::new()).await;
            let bucket = "mpu-terminal-successor";
            let object = if deleted { "terminal-deleted" } else { "terminal-overwritten" };
            store
                .make_bucket(bucket, &MakeBucketOptions::default())
                .await
                .expect("initialize a real bucket lifetime and metadata system");
            let set = store.pools[0].disk_set[0].clone();
            let disks = set
                .get_disks_internal()
                .await
                .into_iter()
                .map(|disk| disk.expect("formatted local participant"))
                .collect::<Vec<_>>();
            let (upload, parts) = stage_upload(&set, bucket, object, &payload(0x39)).await;
            let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
            let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
            crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
            let crashed = complete(&set, bucket, object, &upload, parts.clone()).await;
            crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
            assert!(matches!(crashed, Err(StorageError::Unexpected)), "post-quorum crash must be reached");
            for (disk, files) in disks.iter().zip(&source_files) {
                assert!(matches!(
                    disk.read_xl(RUSTFS_META_MULTIPART_BUCKET, &source, false).await,
                    Err(DiskError::FileNotFound)
                ));
                for (path, expected) in &files[1..] {
                    assert_eq!(
                        &disk
                            .read_all(RUSTFS_META_MULTIPART_BUCKET, path)
                            .await
                            .expect("source payload remains recoverable"),
                        expected
                    );
                }
            }
            if deleted {
                set.delete_object(bucket, object, ObjectOptions::default())
                    .await
                    .expect("delete completed target");
            } else {
                let mut successor = PutObjReader::from_vec(payload(0x79));
                let successor = set
                    .put_object(bucket, object, &mut successor, &ObjectOptions::default())
                    .await
                    .expect("successor PUT commits");
                // Ordinary PUT may ACK at quorum. Its final physical leg
                // must finish before a byte-for-byte no-mutation baseline
                // can distinguish that tail from the old Complete retry.
                tokio::time::timeout(Duration::from_secs(30), async {
                    while set.ctx.namespace_commits_pending() {
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .expect("actual successor publication owners must drain before the snapshot");
                for (slot, disk) in disks.iter().enumerate() {
                    let fi = disk
                        .read_version("", bucket, object, "", &ReadOptions::default())
                        .await
                        .expect("all four successor publications must exist before the snapshot");
                    assert_eq!(fi.data_dir, successor.data_dir, "disk {slot} must publish successor D");
                    assert_eq!(fi.version_id, successor.version_id, "disk {slot} must retain successor version");
                    assert_eq!(fi.mod_time, successor.mod_time, "disk {slot} must publish the same successor attempt");
                    assert_eq!(
                        fi.metadata.get("etag"),
                        successor.etag.as_ref(),
                        "disk {slot} must publish successor content"
                    );
                    assert_eq!(
                        fi.erasure.distribution.get(slot),
                        Some(&fi.erasure.index),
                        "disk {slot} must own its physical shard"
                    );
                }
            }
            let target_before = if deleted {
                None
            } else {
                Some(snapshot_completion_files(&disks, bucket, object, false).await)
            };
            let error = complete(&set, bucket, object, &upload, parts)
                .await
                .expect_err("consumed upload must remain terminal after target replacement");
            assert!(
                matches!(error, StorageError::InvalidUploadID(..)),
                "affirmative terminal evidence returns NoSuchUpload: {error:?}"
            );
            if let Some(before) = target_before {
                assert_completion_files_preserved(&disks, bucket, &before).await;
                assert_eq!(read_object(&set, bucket, object).await.0, payload(0x79));
            } else {
                assert!(is_err_object_not_found(
                    &set.get_object_info(bucket, object, &ObjectOptions::default())
                        .await
                        .expect_err("deleted target must stay absent")
                ));
                for disk in &disks {
                    assert!(matches!(disk.read_xl(bucket, object, false).await, Err(DiskError::FileNotFound)));
                }
            }
            for disk in &disks {
                assert!(
                    matches!(
                        disk.read_xl(RUSTFS_META_MULTIPART_BUCKET, &source, false).await,
                        Err(DiskError::FileNotFound)
                    ),
                    "terminal retry never re-creates the canonical head"
                );
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn legacy_versioned_minority_complete_retry_reuses_one_stable_version() {
        use crate::set_disk::core::io_primitives::{rename_fault_injection, rollback_fault_injection};
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-legacy-stable-complete";
        let object = "legacy-versioned-minority-stable-completion";
        make_bucket_on_all(&disks, bucket).await;
        let versioned = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let (old_upload, old_parts) = stage_upload_with_create_opts(&set, bucket, object, &payload(0x38), &versioned).await;
        let old = set
            .clone()
            .complete_multipart_upload(bucket, object, &old_upload, old_parts, &versioned)
            .await
            .expect("original version commits");
        let legacy_create = ObjectOptions {
            version_id: Some(Uuid::nil().to_string()),
            ..versioned.clone()
        };
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &payload(0x68), &legacy_create).await;
        assert_only_null_upload_versions(&disks, bucket, object, &upload).await;
        let (staged, _) = set
            .check_upload_id_exists(bucket, object, &upload, true)
            .await
            .expect("legacy upload is readable");
        assert!(staged.version_id.is_none_or(|version| version.is_nil()));
        let expected_version = staged.data_dir.expect("legacy source has a stable directory UUID");
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
        let fault = rename_fault_injection::fail_rename_on(object, &[2, 3]);
        let crash = rollback_fault_injection::arm(object, 0, rollback_fault_injection::Fault::CoordinatorPanic);
        let first = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
            .await;
        drop(crash);
        drop(fault);
        assert!(first.is_err(), "coordinator stops after two physical publications and before undo");
        let mut published = 0;
        for disk in &disks {
            let raw = disk
                .read_xl(bucket, object, false)
                .await
                .expect("physical version stack after crash");
            let versions = FileMeta::load(&raw.buf)
                .expect("decode physical versions")
                .get_all_file_info_versions(bucket, object, true)
                .expect("physical versions");
            for fi in versions.versions {
                if rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                    == Some(upload.as_str())
                {
                    assert_eq!(
                        fi.version_id,
                        Some(expected_version),
                        "first attempt must use the stable fallback identity"
                    );
                    published += 1;
                }
            }
        }
        assert_eq!(published, 2, "the fixture must retain a genuine minority version");
        assert_completion_files_preserved(&disks, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
        let retried = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &versioned)
            .await
            .expect("legacy upload retries once without creating a ghost version");
        assert!(!retried.multipart_completion_replayed, "two copies cannot prove a completed write quorum");
        assert_eq!(retried.version_id, Some(expected_version));
        assert_eq!(read_object(&set, bucket, object).await.0, payload(0x68));
        assert_completed_shards_match_source(&disks, bucket, object, &source_files).await;
        for disk in &disks {
            let raw = disk
                .read_xl(bucket, object, false)
                .await
                .expect("physical versions after retry");
            let versions = FileMeta::load(&raw.buf)
                .expect("decode physical versions")
                .get_all_file_info_versions(bucket, object, true)
                .expect("all physical versions");
            assert_eq!(
                versions.versions.len(),
                2,
                "retry retains the original version and one completion, with no minority ghost"
            );
            assert_eq!(versions.versions.iter().filter(|fi| fi.version_id == old.version_id).count(), 1);
            let completed: Vec<_> = versions
                .versions
                .iter()
                .filter(|fi| {
                    rustfs_utils::http::get_consistent_str(&fi.metadata, rustfs_utils::http::SUFFIX_MULTIPART_UPLOAD_ID)
                        == Some(upload.as_str())
                })
                .collect();
            assert_eq!(completed.len(), 1, "one upload has one physical completion version");
            assert_eq!(completed[0].version_id, Some(expected_version));
            assert_eq!(
                completed[0].data_dir, retried.data_dir,
                "all physical copies use the retry's final directory"
            );
        }
    }

    #[tokio::test]
    #[serial]
    async fn preserved_source_replay_rejects_copied_and_misplaced_erasure_indexes() {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "mpu-replay-physical-index";
        let object = "preserved-source-replay-physical-index";
        make_bucket_on_all(&disks, bucket).await;
        let versioned = ObjectOptions {
            versioned: true,
            ..Default::default()
        };
        let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &payload(0x67), &versioned).await;
        let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
        let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
        let (source_fi, _) = set
            .check_upload_id_exists(bucket, object, &upload, true)
            .await
            .expect("original upload metadata");
        crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        let crashed = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
            .await;
        crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        assert!(matches!(crashed, Err(StorageError::Unexpected)), "post-quorum crash must be reached");
        let mut original = Vec::new();
        for disk in &disks {
            original.push(
                disk.read_version("", bucket, object, "", &ReadOptions::default())
                    .await
                    .expect("physical completion metadata"),
            );
        }
        for copied in [true, false] {
            let mut corrupt = original.clone();
            if copied {
                corrupt[1] = original[0].clone();
                corrupt[2] = original[0].clone();
            } else {
                corrupt[1].erasure.index = original[2].erasure.index;
                corrupt[2].erasure.index = original[1].erasure.index;
            }
            for (disk, fi) in disks.iter().zip(corrupt) {
                disk.write_metadata("", bucket, object, fi)
                    .await
                    .expect("install malformed physical shard metadata");
            }
            let replayed = set
                .replay_completed_multipart_upload(bucket, object, &upload, &parts, Some(&source_fi), &versioned)
                .await
                .expect("inspect exact completion copies");
            assert!(
                replayed.is_none(),
                "copied={copied}: mismatched physical shard indexes must not prove a completed write quorum"
            );
            assert_completion_files_preserved(&disks, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
            for (disk, fi) in disks.iter().zip(original.iter().cloned()) {
                disk.write_metadata("", bucket, object, fi)
                    .await
                    .expect("restore exact physical shard metadata");
            }
        }
        let replayed = set
            .clone()
            .complete_multipart_upload(bucket, object, &upload, parts, &versioned)
            .await
            .expect("correct physical indexes prove completion");
        assert!(replayed.multipart_completion_replayed);
        assert_eq!(replayed.version_id, original[0].version_id);
        assert_eq!(read_object(&set, bucket, object).await.0, payload(0x67));
    }

    #[tokio::test]
    #[serial]
    async fn versioned_post_commit_crash_replays_consumed_source_once_and_reclaims_it() {
        for legacy_nil in [false, true] {
            let (_dirs, disks, set) = hermetic_set_disks(4).await;
            let bucket = "mpu-source-versioned-replay";
            let object = if legacy_nil {
                "legacy-versioned-readable-source-replay"
            } else {
                "stable-versioned-readable-source-replay"
            };
            make_bucket_on_all(&disks, bucket).await;
            let versioned = ObjectOptions {
                versioned: true,
                ..Default::default()
            };
            let body = payload(0x64);
            let create_opts = ObjectOptions {
                version_id: legacy_nil.then(|| Uuid::nil().to_string()),
                ..versioned.clone()
            };
            let (upload, parts) = stage_upload_with_create_opts(&set, bucket, object, &body, &create_opts).await;
            if legacy_nil {
                assert_only_null_upload_versions(&disks, bucket, object, &upload).await;
            }
            let source = SetDisks::get_upload_id_dir(bucket, object, &upload);
            let source_files = snapshot_completion_files(&disks, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
            crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
            let crashed = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts.clone(), &versioned)
                .await;
            crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
            assert!(
                matches!(crashed, Err(StorageError::Unexpected)),
                "post-quorum crash point must be reached: {crashed:?}"
            );
            assert_completion_files_preserved(&disks, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
            let committed = set
                .get_object_info(bucket, object, &versioned)
                .await
                .expect("committed version metadata");
            let completed_version = committed.version_id.expect("concrete completion version");
            let mut successor_body = PutObjReader::from_vec(payload(0x75));
            let successor = set
                .put_object(bucket, object, &mut successor_body, &versioned)
                .await
                .expect("newer version commits");
            let retried = set
                .clone()
                .complete_multipart_upload(bucket, object, &upload, parts, &versioned)
                .await
                .expect("consumed source must replay the terminal historical version");
            assert!(retried.multipart_completion_replayed);
            assert_eq!(retried.version_id, Some(completed_version));
            assert_eq!(retried.etag, committed.etag);
            assert_eq!(
                set.get_object_info(bucket, object, &versioned)
                    .await
                    .expect("latest version")
                    .version_id,
                successor.version_id
            );
            for (disk, source_files) in disks.iter().zip(&source_files) {
                let raw = disk.read_xl(bucket, object, false).await.expect("version stack");
                let versions = crate::set_disk::FileMeta::load(&raw.buf)
                    .expect("decode version stack")
                    .get_all_file_info_versions(bucket, object, true)
                    .expect("all versions");
                assert_eq!(
                    versions
                        .versions
                        .iter()
                        .filter(|fi| fi.version_id == Some(completed_version))
                        .count(),
                    1,
                    "retry must not publish another completion version"
                );
                assert_eq!(versions.versions.len(), 2, "only original completion and successor remain");
                for (path, _) in source_files {
                    assert!(
                        matches!(
                            disk.read_all(RUSTFS_META_MULTIPART_BUCKET, path).await,
                            Err(DiskError::FileNotFound | DiskError::VolumeNotFound)
                        ),
                        "successful replay must reclaim the original source {path}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    #[serial]
    async fn post_commit_crash_publishes_new_version_and_leaves_reclaimable_upload() {
        let (_temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-crash-post";
        let object = "crash-post-object";
        make_bucket_on_all(&disk_stores, bucket).await;

        // Stage an upload and crash AFTER the commit rename but BEFORE cleanup.
        let new = payload(0xC3);
        let (u_new, parts_new) = stage_upload(&set_disks, bucket, object, &new).await;
        let parts_retry = parts_new.clone();
        let source = SetDisks::get_upload_id_dir(bucket, object, &u_new);
        let source_files = snapshot_completion_files(&disk_stores, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
        crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        let crashed = complete(&set_disks, bucket, object, &u_new, parts_new).await;
        assert!(
            matches!(crashed, Err(StorageError::Unexpected)),
            "the armed post-commit crash point must be the failure that surfaced, got {crashed:?}"
        );
        crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        drop(
            set_disks
                .acquire_write_lock_diag("post_commit_crash_tail_probe", bucket, object)
                .await
                .expect("the failed post-commit completion should release its object guard"),
        );

        // The commit landed: the new version reads back whole and correct.
        let (body, _etag) = read_object(&set_disks, bucket, object).await;
        assert_eq!(body, new, "a post-commit crash must leave the whole new version readable");

        // Exact-key listing intentionally exposes reclaimable directories
        // without a head in this legacy fixture. It does not prove an
        // ACTIVE source quorum or authorize another completion.
        assert!(
            upload_is_listed(&set_disks, bucket, object, &u_new).await,
            "the post-commit crash must leave its residual directory discoverable for reclamation"
        );
        assert!(
            set_disks.check_upload_id_exists(bucket, object, &u_new, true).await.is_err(),
            "consumed heads cannot form an ordinary source quorum"
        );

        assert_completion_files_preserved(&disk_stores, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;

        set_disks
            .check_multipart_upload_path_exists(
                bucket,
                object,
                &u_new,
                &SetDisks::get_upload_id_dir(bucket, object, &u_new),
                MultipartMetadataQuorum::Write,
                true,
            )
            .await
            .expect("upload authority must survive a crash before set-level staging cleanup");
        set_disks
            .abort_multipart_upload(bucket, object, &u_new, &ObjectOptions::default())
            .await
            .expect("ordinary Abort must reclaim the committed upload staging");

        // Abort reclaimed the upload, so the retry cannot read staging.
        // It must still return the committed
        // object: AWS CompleteMultipartUpload is idempotent for the same
        // upload id and part list, and the retry must not tear that object.
        let (body_before_retry, etag_before_retry) = read_object(&set_disks, bucket, object).await;
        assert_eq!(body_before_retry, new, "a post-commit crash must leave the whole new version readable");
        let retried = complete(&set_disks, bucket, object, &u_new, parts_retry)
            .await
            .expect("a retried complete after the commit landed must return the committed object");
        assert!(retried.multipart_completion_replayed, "the retry must not publish a second object");
        assert_eq!(retried.etag, etag_before_retry, "the retry must return the committed ETag");
        let (body_after_retry, etag_after_retry) = read_object(&set_disks, bucket, object).await;
        assert_eq!(body_after_retry, new, "the retry must not disturb the committed object");
        assert_eq!(etag_after_retry, etag_before_retry, "the retry must not rewrite the committed ETag");
        assert!(
            !upload_is_listed(&set_disks, bucket, object, &u_new).await,
            "the idempotent retry must reclaim staging left behind by the crash"
        );
    }

    async fn assert_post_commit_crash_replays_with_retained_upload_authority(body: Vec<u8>) {
        let (_dirs, disks, set) = hermetic_set_disks(4).await;
        let bucket = "multipart-retained-authority-replay";
        let object = "object";
        make_bucket_on_all(&disks, bucket).await;
        let (upload, parts) = stage_upload(&set, bucket, object, &body).await;
        crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        let result = complete(&set, bucket, object, &upload, parts.clone()).await;
        crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
        assert!(matches!(result, Err(StorageError::Unexpected)), "{result:?}");
        set.check_multipart_upload_path_exists(
            bucket,
            object,
            &upload,
            &SetDisks::get_upload_id_dir(bucket, object, &upload),
            MultipartMetadataQuorum::Write,
            true,
        )
        .await
        .expect("post-commit staging retains its authority until cleanup");
        let mut wrong_parts = parts.clone();
        wrong_parts[0].etag = Some("different-part".to_string());
        assert!(matches!(
            complete(&set, bucket, object, &upload, wrong_parts).await,
            Err(StorageError::InvalidPart(..))
        ));
        let replayed = complete(&set, bucket, object, &upload, parts)
            .await
            .expect("retained upload metadata must not hide the committed completion identity");
        assert!(replayed.multipart_completion_replayed, "retry must not publish another version");
        let (actual, etag) = read_object(&set, bucket, object).await;
        assert_eq!(actual, body);
        assert_eq!(replayed.etag, etag);
        assert!(!upload_is_listed(&set, bucket, object, &upload).await);
    }

    #[tokio::test]
    #[serial]
    async fn post_commit_crash_replays_complete_with_retained_upload_authority() {
        assert_post_commit_crash_replays_with_retained_upload_authority(payload(0x63)).await;
    }

    #[tokio::test]
    #[serial]
    async fn post_commit_crash_replays_empty_complete_with_retained_upload_authority() {
        assert_post_commit_crash_replays_with_retained_upload_authority(Vec::new()).await;
    }

    #[tokio::test]
    #[serial(storage_class_env)]
    async fn post_commit_crash_reclaims_old_data_after_restart() {
        assert_cleanup_receipt_after_restart(None).await;
    }

    #[tokio::test]
    #[serial(storage_class_env)]
    async fn post_commit_crash_preserves_uuid_child_after_restart() {
        assert_cleanup_receipt_after_restart(Some(b"child at the old UUID prefix")).await;
    }

    async fn assert_cleanup_receipt_after_restart(child_body: Option<&[u8]>) {
        let _proof = install_remote_version_state_fleet_proof_for_test("object-transaction-fencing-test");
        let (temp_dirs, disk_stores, set_disks) = hermetic_set_disks(4).await;
        let bucket = "multipart-crash-old-data-receipt";
        let object = "crash-old-data-object";
        make_bucket_on_all(&disk_stores, bucket).await;

        temp_env::async_with_vars(
            [
                (rustfs_config::ENV_OBJECT_TRANSACTION_FENCING_WRITE, Some("true")),
                (rustfs_config::ENV_OBJECT_TRANSACTION_FENCING_FLEET_CONFIRMED, Some("true")),
            ],
            async {
                let old = payload(0x51);
                let (u_old, parts_old) = stage_upload(&set_disks, bucket, object, &old).await;
                complete(&set_disks, bucket, object, &u_old, parts_old)
                    .await
                    .expect("the old version should commit");
                drop(
                    set_disks
                        .acquire_write_lock_diag("post_commit_receipt_fixture_ready", bucket, object)
                        .await
                        .expect("the initial multipart tail should drain before inspecting one disk"),
                );
                let old_dir = current_data_dir(&disk_stores[0], bucket, object).await;
                // The old shard directory is also a user key. Reclamation owns only the retired payload.
                let child = format!("{object}/{old_dir}");
                if let Some(body) = child_body {
                    set_disks
                        .put_object(bucket, &child, &mut PutObjReader::from_vec(body.to_vec()), &ObjectOptions::default())
                        .await
                        .expect("the UUID child should commit alongside the old shard");
                }

                let new = payload(0x52);
                let (u_new, parts_new) = stage_upload(&set_disks, bucket, object, &new).await;
                let source = SetDisks::get_upload_id_dir(bucket, object, &u_new);
                let source_files = snapshot_completion_files(&disk_stores, RUSTFS_META_MULTIPART_BUCKET, &source, true).await;
                let parts_retry = parts_new.clone();
                crash_inject::arm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
                let crashed = complete(&set_disks, bucket, object, &u_new, parts_new).await;
                assert!(
                    matches!(crashed, Err(StorageError::Unexpected)),
                    "the post-commit crash point must surface as unexpected, got {crashed:?}"
                );
                crash_inject::disarm(CrashPoint::MultipartAfterCommitBeforePartsCleanup, object);
                drop(
                    set_disks
                        .acquire_write_lock_diag("post_commit_receipt_tail_probe", bucket, object)
                        .await
                        .expect("the failed post-commit completion should release its object guard"),
                );

                assert_completion_files_preserved(&disk_stores, RUSTFS_META_MULTIPART_BUCKET, &source_files).await;
                set_disks
                    .check_multipart_upload_path_exists(
                        bucket, object, &u_new, &SetDisks::get_upload_id_dir(bucket, object, &u_new), MultipartMetadataQuorum::Write, true,
                    )
                    .await
                    .expect("upload authority must survive the post-commit crash");
                set_disks
                    .abort_multipart_upload(bucket, object, &u_new, &ObjectOptions::default())
                    .await
                    .expect("ordinary Abort must only remove upload staging");
                let replayed = complete(&set_disks, bucket, object, &u_new, parts_retry).await.expect("replay the committed upload and reclaim its original source");
                assert!(replayed.multipart_completion_replayed);

                let (body, _) = read_object(&set_disks, bucket, object).await;
                assert_eq!(body, new, "the committed replacement must remain readable after the crash");
                let mut receipts = 0;
                for disk in &disk_stores {
                    receipts += usize::from(cleanup_receipt_exists(disk, bucket, object, old_dir).await);
                    assert!(
                        data_dir_exists(disk, bucket, object, old_dir).await,
                        "post-commit crash must leave old data for restart reconciliation"
                    );
                }
                assert_eq!(
                    receipts, 4,
                    "the completed rename must persist old-data cleanup receipts on every disk before surfacing the post-commit crash"
                );

                let restarted_endpoints = temp_dirs
                    .iter()
                    .enumerate()
                    .map(|(disk_idx, dir)| {
                        let mut endpoint = Endpoint::try_from(dir.path().to_str().expect("tempdir path should be utf8"))
                            .expect("endpoint should parse");
                        endpoint.set_pool_index(0);
                        endpoint.set_set_index(0);
                        endpoint.set_disk_index(disk_idx);
                        endpoint
                    })
                    .collect::<Vec<_>>();
                let mut reloaded = Vec::with_capacity(restarted_endpoints.len());
                for endpoint in &restarted_endpoints {
                    reloaded.push(
                        new_disk(
                            endpoint,
                            &DiskOption {
                                cleanup: false,
                                health_check: false,
                            },
                        )
                        .await
                        .expect("disk should restart"),
                    );
                }
                let restarted_set = SetDisks::new_with_instance_ctx(
                    "restart-cleanup-receipt-test-owner".to_string(),
                    Arc::new(RwLock::new(reloaded.iter().cloned().map(Some).collect())),
                    4,
                    2,
                    0,
                    0,
                    restarted_endpoints,
                    set_disks.format.clone(),
                    Vec::new(),
                    Arc::new(crate::runtime::instance::InstanceContext::new()),
                )
                .await;
                let removed = restarted_set
                    .reconcile_old_data_cleanup_receipts(bucket, object)
                    .await
                    .expect("restart receipt reconciliation should succeed");
                assert_eq!(removed, 4, "restart receipt reconciliation should delete every committed target");
                let reclaimed = restarted_set
                    .reclaim_orphan_data_dirs(bucket, object)
                    .await
                    .expect("restart orphan reconciliation should succeed");
                assert_eq!(reclaimed, 0, "the post-commit crash should leave no receipt-less late commit orphan");
                for disk in &reloaded {
                    assert!(
                        !data_dir_exists(disk, bucket, object, old_dir).await,
                        "restart reconciler must reclaim the old shard"
                    );
                    assert!(!cleanup_receipt_exists(disk, bucket, object, old_dir).await);
                }
                let again = restarted_set
                    .reconcile_old_data_cleanup_receipts(bucket, object)
                    .await
                    .expect("restart receipt reconciliation should be retryable");
                assert_eq!(again, 0, "a drained receipt must not be counted twice");
                assert_eq!(read_object(&restarted_set, bucket, object).await.0, new);
                if let Some(body) = child_body {
                    assert_eq!(read_object(&restarted_set, bucket, &child).await.0, body);
                }
            },
        )
        .await;
    }
}

#[test]
fn resolve_complete_etag_prefers_preserved_source_etag() {
    // A replication-preserved ETag that no part combination can derive
    // (foreign-origin object) must win over the computed md5-of-parts.
    let foreign_etag = "11111111111111111111111111111111-7".to_string();
    let opts = ObjectOptions {
        preserve_etag: Some(foreign_etag.clone()),
        ..Default::default()
    };
    assert_eq!(resolve_complete_etag(&opts, &[], &[]), (foreign_etag, false));

    // Empty preserve value degrades to the next source.
    let opts_empty = ObjectOptions {
        preserve_etag: Some(String::new()),
        user_defined: std::collections::HashMap::from([("etag".to_string(), "override-etag".to_string())]),
        ..Default::default()
    };
    assert_eq!(resolve_complete_etag(&opts_empty, &[], &[]), ("override-etag".to_string(), false));

    // Without either source the ETag is computed from the parts.
    let computed = resolve_complete_etag(&ObjectOptions::default(), &[], &[]);
    assert_eq!(computed, (get_complete_multipart_md5(&[]), false));
}

#[test]
fn complete_etag_proof_requires_all_selected_parts_and_matching_overrides() {
    for proofs in [&[][..], &[true], &[true, true], &[true, false], &[false]] {
        let stored: Vec<_> = proofs
            .iter()
            .enumerate()
            .map(|(index, &encrypted_etag)| ObjectPartInfo {
                number: index + 1,
                etag: "0123456789abcdef0123456789abcdef".to_owned(),
                encrypted_etag,
                ..Default::default()
            })
            .collect();
        let uploaded: Vec<_> = stored
            .iter()
            .map(|part| CompletePart {
                part_num: part.number,
                etag: Some(part.etag.clone()),
                ..Default::default()
            })
            .collect();
        let computed = get_complete_multipart_md5(&uploaded);
        let protected = !proofs.is_empty() && proofs.iter().all(|&proof| proof);
        assert_eq!(
            resolve_complete_etag(&ObjectOptions::default(), &uploaded, &stored),
            (computed.clone(), protected)
        );

        for preserved in ["foreign-etag", computed.as_str(), ""] {
            for opts in [
                ObjectOptions {
                    preserve_etag: Some(preserved.to_owned()),
                    ..Default::default()
                },
                ObjectOptions {
                    user_defined: HashMap::from([("etag".to_owned(), preserved.to_owned())]),
                    ..Default::default()
                },
                ObjectOptions {
                    preserve_etag: Some(preserved.to_owned()),
                    user_defined: HashMap::from([("etag".to_owned(), "metadata-etag".to_owned())]),
                    ..Default::default()
                },
            ] {
                let expected_etag = if !preserved.is_empty() || opts.preserve_etag.is_none() {
                    preserved
                } else {
                    opts.user_defined.get("etag").map_or(computed.as_str(), String::as_str)
                };
                let result = resolve_complete_etag(&opts, &uploaded, &stored);
                assert_eq!(result, (expected_etag.to_owned(), protected && expected_etag == computed));
            }
        }
    }
}

/// Accumulate the per-part digests and the running full-object checksum the
/// way the `complete_multipart_upload` part loop does, so the record tests
/// below exercise the same inputs `multipart_object_checksum_record` gets in
/// production.
fn accumulate_parts(
    checksum_type: rustfs_rio::ChecksumType,
    parts: &[&[u8]],
    merge_full_object: bool,
) -> (rustfs_rio::Checksum, Vec<u8>) {
    let mut running = rustfs_rio::Checksum {
        checksum_type,
        ..Default::default()
    };
    let mut combined = Vec::new();
    for part in parts {
        let part_checksum = rustfs_rio::Checksum::new_from_data(checksum_type, part).expect("part checksum");
        if merge_full_object {
            running.add_part(&part_checksum, part.len() as i64).expect("add_part");
        }
        combined.extend_from_slice(part_checksum.raw.as_slice());
    }
    (running, combined)
}

/// A full-object multipart checksum must be persisted with the MULTIPART /
/// INCLUDES_MULTIPART flags, so the reader reports the object as multipart
/// and emits `x-amz-checksum-type: FULL_OBJECT`. Before the fix the record
/// carried the pre-merge type (the copy `Checksum` took at construction),
/// the reader never entered its MULTIPART branch, and GET/HEAD answered with
/// no checksum-type header at all.
#[test]
fn full_object_multipart_record_persists_merged_type_and_full_object_value() {
    let part1 = b"full-object multipart part one payload".as_slice();
    let part2 = b"full-object multipart part two payload".as_slice();
    let checksum_type = rustfs_rio::ChecksumType::from_string_with_obj_type("crc32", "FULL_OBJECT");
    assert!(checksum_type.full_object_requested());

    let (running, combined) = accumulate_parts(checksum_type, &[part1, part2], true);
    let record = multipart_object_checksum_record(running, checksum_type, &combined).expect("record");

    let (map, is_multipart) = rustfs_rio::read_checksums(record.as_ref(), 0);
    assert!(is_multipart, "full-object multipart record must read back as multipart");
    assert_eq!(
        map.get("x-amz-checksum-type").map(String::as_str),
        Some("FULL_OBJECT"),
        "full-object record must drive the FULL_OBJECT response header, got {map:?}"
    );

    // The persisted value stays the full-object checksum (CRC32 of the whole
    // object), never the COMPOSITE hash of the concatenated part digests, and
    // it carries no `-<parts>` suffix.
    let whole: Vec<u8> = part1.iter().chain(part2.iter()).copied().collect();
    let full_object = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, &whole).expect("full object");
    let composite = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, &combined).expect("composite");
    assert_ne!(full_object.encoded, composite.encoded, "test would not discriminate the two shapes");
    assert_eq!(map.get("CRC32").map(String::as_str), Some(full_object.encoded.as_str()));

    // Per-part digests are still recoverable from the record (INCLUDES_MULTIPART).
    let (part_map, _) = rustfs_rio::read_checksums(record.as_ref(), 2);
    let part2_checksum = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, part2).expect("part 2");
    assert_eq!(part_map.get("CRC32").map(String::as_str), Some(part2_checksum.encoded.as_str()));
}

/// The composite shape is unchanged by the fix: value hashed from the
/// concatenated part digests, `-<parts>` suffix, no FULL_OBJECT entry.
#[test]
fn composite_multipart_record_keeps_part_count_suffix() {
    let part1 = b"composite multipart part one payload".as_slice();
    let part2 = b"composite multipart part two payload".as_slice();
    let checksum_type = rustfs_rio::ChecksumType::from_string("sha256");
    assert!(!checksum_type.full_object_requested());

    let (running, combined) = accumulate_parts(checksum_type, &[part1, part2], false);
    let record = multipart_object_checksum_record(running, checksum_type, &combined).expect("record");

    let (map, is_multipart) = rustfs_rio::read_checksums(record.as_ref(), 0);
    assert!(is_multipart);
    assert_eq!(map.get("x-amz-checksum-type"), None, "composite must not claim FULL_OBJECT");
    let composite = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, &combined).expect("composite");
    assert_eq!(map.get("SHA256").map(String::as_str), Some(format!("{}-2", composite.encoded).as_str()));
}

/// Records written by builds from before the fix carry the bare algorithm
/// type with no MULTIPART flags and no trailing part block. Those bytes must
/// keep reading back to the same checksum value they always did — the fix
/// only changes what newly completed uploads write.
#[test]
fn legacy_full_object_record_without_flags_still_reads_back() {
    let part1 = b"full-object multipart part one payload".as_slice();
    let part2 = b"full-object multipart part two payload".as_slice();
    let checksum_type = rustfs_rio::ChecksumType::from_string_with_obj_type("crc32", "FULL_OBJECT");
    let (running, combined) = accumulate_parts(checksum_type, &[part1, part2], true);

    // Exactly what the pre-fix code emitted: the unmerged type, serialized
    // with the part digests offered but never appended.
    let legacy = running.to_bytes(&combined);

    let (map, is_multipart) = rustfs_rio::read_checksums(legacy.as_ref(), 0);
    assert!(!is_multipart, "legacy record has no MULTIPART flag");
    assert_eq!(map.get("x-amz-checksum-type"), None, "legacy record carries no type entry");
    let whole: Vec<u8> = part1.iter().chain(part2.iter()).copied().collect();
    let full_object = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, &whole).expect("full object");
    assert_eq!(
        map.get("CRC32").map(String::as_str),
        Some(full_object.encoded.as_str()),
        "legacy records must keep returning their stored checksum value"
    );
}

fn unwrap_checksum_mismatch(err: Error) -> rustfs_rio::ChecksumMismatch {
    match err {
        Error::Io(io_err) => io_err
            .get_ref()
            .and_then(|source| source.downcast_ref::<rustfs_rio::ChecksumMismatch>())
            .cloned()
            .unwrap_or_else(|| panic!("expected ChecksumMismatch, got Io({io_err:?})")),
        other => panic!("expected ChecksumMismatch Io error, got {other:?}"),
    }
}

async fn stage_checksummed_multipart_upload(
    set_disks: &Arc<SetDisks>,
    bucket: &str,
    object: &str,
    create_checksum_type: Option<rustfs_rio::ChecksumType>,
    parts: &[&[u8]],
) -> (String, Vec<CompletePart>, Vec<rustfs_rio::Checksum>) {
    let create_opts = ObjectOptions {
        want_checksum: create_checksum_type.map(|checksum_type| rustfs_rio::Checksum {
            checksum_type,
            ..Default::default()
        }),
        ..Default::default()
    };
    let upload = set_disks
        .new_multipart_upload(bucket, object, &create_opts)
        .await
        .expect("multipart upload should be created");
    let mut complete_parts = Vec::with_capacity(parts.len());
    let mut part_checksums = Vec::with_capacity(parts.len());
    for (index, bytes) in parts.iter().enumerate() {
        let len = i64::try_from(bytes.len()).expect("test payload length fits i64");
        let mut hash_reader = HashReader::from_stream(Cursor::new(bytes.to_vec()), len, len, None, None, false)
            .expect("hash reader should be constructed");
        let part_checksum = create_checksum_type.map(|ty| {
            let checksum = rustfs_rio::Checksum::new_from_data(ty.base(), bytes).expect("part checksum");
            hash_reader
                .add_non_trailing_checksum(Some(checksum.clone()), false)
                .expect("attach part checksum");
            checksum
        });
        let mut reader = PutObjReader::new(hash_reader);
        let part = set_disks
            .put_object_part(bucket, object, &upload.upload_id, index + 1, &mut reader, &create_opts)
            .await
            .expect("uploading part should succeed");
        let mut complete_part = CompletePart {
            part_num: part.part_num,
            etag: part.etag,
            ..Default::default()
        };
        if let (Some(ty), Some(cs)) = (create_checksum_type, part_checksum) {
            match ty.base() {
                rustfs_rio::ChecksumType::SHA256 => complete_part.checksum_sha256 = Some(cs.encoded.clone()),
                rustfs_rio::ChecksumType::CRC32 => complete_part.checksum_crc32 = Some(cs.encoded.clone()),
                other => panic!("unsupported test checksum type {other:?}"),
            }
            part_checksums.push(cs);
        }
        complete_parts.push(complete_part);
    }
    (upload.upload_id, complete_parts, part_checksums)
}

#[tokio::test]
async fn complete_multipart_upload_returns_checksum_mismatch_for_invalid_composite_and_preserves_upload_issue_9272() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "complete-checksum-composite-9272";
    let object = "object";
    make_bucket_on_all(&disks, bucket).await;

    let part1 = vec![0x61_u8; 5 * 1024 * 1024];
    let part2 = b"part-two-payload";
    let (upload_id, parts, part_checksums) =
        stage_checksummed_multipart_upload(&set, bucket, object, Some(rustfs_rio::ChecksumType::SHA256), &[&part1, part2]).await;

    let whole_payload: Vec<u8> = part1.iter().chain(part2.iter()).copied().collect();
    let whole_sha256 =
        rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, &whole_payload).expect("whole object sha256");

    let mut combined = Vec::new();
    for cs in &part_checksums {
        combined.extend_from_slice(&cs.raw);
    }
    let composite_base =
        rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, &combined).expect("composite sha256");
    let wrong_part_count =
        rustfs_rio::Checksum::new_with_type(rustfs_rio::ChecksumType::SHA256, &format!("{}-3", composite_base.encoded))
            .expect("wrong part count checksum");
    let wrong_algorithm = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"part").expect("crc32 checksum");

    for (label, bad_checksum) in [
        ("whole-object sha256", whole_sha256),
        ("wrong composite part count", wrong_part_count),
        ("mismatched algorithm", wrong_algorithm),
    ] {
        let err = set
            .clone()
            .complete_multipart_upload(
                bucket,
                object,
                &upload_id,
                parts.clone(),
                &ObjectOptions {
                    want_checksum: Some(bad_checksum),
                    ..Default::default()
                },
            )
            .await
            .expect_err(label);
        let _mismatch = unwrap_checksum_mismatch(err);

        let info_err = set
            .get_object_info(bucket, object, &ObjectOptions::default())
            .await
            .expect_err("failed completion must not publish object");
        assert!(is_err_object_not_found(&info_err), "{label}: got {info_err:?}");
        assert!(
            set.get_multipart_info(bucket, object, &upload_id, &ObjectOptions::default())
                .await
                .is_ok(),
            "{label}: upload must remain active after rejected completion"
        );
    }

    let matching_composite =
        rustfs_rio::Checksum::new_with_type(rustfs_rio::ChecksumType::SHA256, &format!("{}-2", composite_base.encoded))
            .expect("matching composite checksum");
    let completed = set
        .clone()
        .complete_multipart_upload(
            bucket,
            object,
            &upload_id,
            parts,
            &ObjectOptions {
                want_checksum: Some(matching_composite),
                ..Default::default()
            },
        )
        .await
        .expect("matching composite checksum should complete");
    assert_eq!(completed.size, i64::try_from(whole_payload.len()).expect("test payload length fits i64"));
}

#[tokio::test]
async fn complete_multipart_upload_returns_checksum_mismatch_for_full_object_and_unconfigured_uploads_issue_9272() {
    let (_dirs, disks, set) = hermetic_set_disks(4).await;
    let bucket = "complete-checksum-full-object-9272";
    make_bucket_on_all(&disks, bucket).await;

    let full_object_type = rustfs_rio::ChecksumType::from_string_with_obj_type("CRC32", "FULL_OBJECT");
    let payload = b"full-object-part-payload";
    let (full_upload_id, full_parts, _) =
        stage_checksummed_multipart_upload(&set, bucket, "full-obj", Some(full_object_type), &[payload]).await;

    let right_crc32 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, payload).expect("right crc32");
    let wrong_crc32 =
        rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"different-payload").expect("wrong crc32");
    let suffixed_crc32 = |parts| {
        rustfs_rio::Checksum::new_with_type(full_object_type, &format!("{}-{parts}", right_crc32.encoded))
            .expect("suffixed crc32")
    };

    for (label, bad_checksum) in [
        ("wrong value", wrong_crc32),
        ("composite suffix on FULL_OBJECT", suffixed_crc32(1)),
        ("zero-part suffix on FULL_OBJECT", suffixed_crc32(0)),
    ] {
        let err = set
            .clone()
            .complete_multipart_upload(
                bucket,
                "full-obj",
                &full_upload_id,
                full_parts.clone(),
                &ObjectOptions {
                    want_checksum: Some(bad_checksum),
                    ..Default::default()
                },
            )
            .await
            .expect_err(label);
        let _mismatch = unwrap_checksum_mismatch(err);
    }

    // Omitting the optional x-amz-checksum-type header passes a bare CRC32 checksum_type.
    let bare_right_crc32 =
        rustfs_rio::Checksum::new_with_type(rustfs_rio::ChecksumType::CRC32, &right_crc32.encoded).expect("bare crc32");
    let completed_full = set
        .clone()
        .complete_multipart_upload(
            bucket,
            "full-obj",
            &full_upload_id,
            full_parts,
            &ObjectOptions {
                want_checksum: Some(bare_right_crc32),
                ..Default::default()
            },
        )
        .await
        .expect("matching full-object CRC32 without optional checksum-type flag should succeed");
    assert_eq!(completed_full.size, i64::try_from(payload.len()).expect("test payload length fits i64"));

    // A stored multipart record carries MULTIPART | INCLUDES_MULTIPART with no wire suffix;
    // a matching value in that shape must still complete a FULL_OBJECT upload.
    let (internal_upload_id, internal_parts, _) =
        stage_checksummed_multipart_upload(&set, bucket, "full-obj-internal", Some(full_object_type), &[payload]).await;
    let mut internal_type = full_object_type;
    internal_type
        .merge(rustfs_rio::ChecksumType::MULTIPART)
        .merge(rustfs_rio::ChecksumType::INCLUDES_MULTIPART);
    let stored_record_crc32 = rustfs_rio::Checksum {
        checksum_type: internal_type,
        encoded: right_crc32.encoded.clone(),
        raw: right_crc32.raw.clone(),
        want_parts: 0,
    };
    let completed_internal = set
        .clone()
        .complete_multipart_upload(
            bucket,
            "full-obj-internal",
            &internal_upload_id,
            internal_parts,
            &ObjectOptions {
                want_checksum: Some(stored_record_crc32),
                ..Default::default()
            },
        )
        .await
        .expect("matching stored-record FULL_OBJECT checksum should complete");
    assert_eq!(
        completed_internal.size,
        i64::try_from(payload.len()).expect("test payload length fits i64")
    );

    let (plain_upload_id, plain_parts, _) = stage_checksummed_multipart_upload(&set, bucket, "plain-obj", None, &[payload]).await;
    let payload_sha256 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::SHA256, payload).expect("payload sha256");
    let unconfigured_err = set
        .clone()
        .complete_multipart_upload(
            bucket,
            "plain-obj",
            &plain_upload_id,
            plain_parts.clone(),
            &ObjectOptions {
                want_checksum: Some(payload_sha256),
                ..Default::default()
            },
        )
        .await
        .expect_err("unconfigured upload with mismatched digest must fail with ChecksumMismatch");
    let _mismatch = unwrap_checksum_mismatch(unconfigured_err);

    // Legacy stack compatibility (pinned by embedded_gateway_stack_test): an unconfigured
    // upload compares want_checksum against the empty combined part-digest buffer.
    let empty_crc32 = rustfs_rio::Checksum::new_from_data(rustfs_rio::ChecksumType::CRC32, b"").expect("empty crc32");
    let completed_plain = set
        .clone()
        .complete_multipart_upload(
            bucket,
            "plain-obj",
            &plain_upload_id,
            plain_parts,
            &ObjectOptions {
                want_checksum: Some(empty_crc32),
                ..Default::default()
            },
        )
        .await
        .expect("unconfigured upload with empty-buffer CRC32 should preserve legacy compatibility");
    assert_eq!(completed_plain.size, i64::try_from(payload.len()).expect("test payload length fits i64"));
}

#[test]
fn composite_completion_requires_each_part_checksum_but_full_object_does_not() {
    let parts = [
        CompletePart {
            part_num: 1,
            checksum_crc32: Some("AAAAAA==".to_owned()),
            ..Default::default()
        },
        CompletePart {
            part_num: 2,
            ..Default::default()
        },
    ];
    let err = require_composite_part_checksums(rustfs_rio::ChecksumType::CRC32, &parts)
        .expect_err("composite completion with a missing part checksum must fail");
    assert!(
        err.to_string().contains("It was missing for part 2 in the request."),
        "unexpected error: {err}"
    );

    let full_object = rustfs_rio::ChecksumType::from_string_with_obj_type("CRC32", "FULL_OBJECT");
    require_composite_part_checksums(full_object, &parts)
        .expect("FULL_OBJECT uploads do not require per-part completion checksums");
    require_composite_part_checksums(rustfs_rio::ChecksumType::CRC64_NVME, &parts)
        .expect("CRC64NVME uploads are full-object and do not require per-part completion checksums");
}
