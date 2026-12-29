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

//! Migration of bucket metadata and IAM config from legacy format to RustFS format.

use crate::bucket::metadata::BUCKET_METADATA_FILE;
use crate::bucket::metadata_sys::acquire_transaction_lock_for_store;
use crate::bucket::replication::ReplicationMigrationBridge;
use crate::disk::{BUCKET_META_PREFIX, MIGRATING_META_BUCKET, RUSTFS_META_BUCKET};
use crate::error::{Error, Result, is_err_strict_not_found, is_err_strict_volume_not_found, to_object_err};
use crate::object_api::{GetObjectReader, ObjectInfo, ObjectOptions, PutObjReader, WriteCompletion};
use crate::storage_api_contracts::{
    bucket::{BucketInfo, BucketOperations, BucketOptions},
    list::{ListOperations, StorageListObjectVersionsInfo, StorageListObjectsV2Info, StorageObjectInfoOrErr, StorageWalkOptions},
    object::{DeletedObject, EcstoreObjectOperations, HTTPPreconditions, ObjectIO, ObjectOperations, ObjectToDelete},
    range::HTTPRangeSpec,
};
use crate::store::ECStore;
use crate::store::await_bucket_namespace_operation;
use http::HeaderMap;
use rustfs_filemeta::FileInfo;
use rustfs_policy::auth::UserIdentity;
use rustfs_policy::policy::PolicyDoc;
use rustfs_utils::path::SLASH_SEPARATOR;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use time::OffsetDateTime;
use tracing::{debug, info};

/// IAM config prefix under meta bucket (e.g. config/iam/).
const IAM_CONFIG_PREFIX: &str = "config/iam";
const IAM_FORMAT_FILE_PATH: &str = "config/iam/format.json";
const IAM_USERS_PREFIX: &str = "config/iam/users/";
const IAM_SERVICE_ACCOUNTS_PREFIX: &str = "config/iam/service-accounts/";
const IAM_STS_PREFIX: &str = "config/iam/sts/";
const MINIO_GO_ZERO_TIME: OffsetDateTime = time::macros::datetime!(0001-01-01 00:00 UTC);
const IAM_GROUPS_PREFIX: &str = "config/iam/groups/";
const IAM_POLICIES_PREFIX: &str = "config/iam/policies/";
const IAM_POLICY_DB_PREFIX: &str = "config/iam/policydb/";
const REPLICATION_META_DIR: &str = ".replication";
const RESYNC_META_FILE: &str = "resync.bin";

type ListObjectsV2Info = StorageListObjectsV2Info<ObjectInfo>;
type ListObjectVersionsInfo = StorageListObjectVersionsInfo<ObjectInfo>;
type ObjectInfoOrErr = StorageObjectInfoOrErr<ObjectInfo, Error>;
type WalkOptions = StorageWalkOptions<fn(&FileInfo) -> bool>;

#[derive(Clone, Debug, thiserror::Error)]
enum MigrationMetadataError {
    #[error("empty legacy metadata: {0}")]
    Empty(String),
    #[error("incompatible legacy metadata: {0}")]
    Incompatible(String),
}

impl From<MigrationMetadataError> for Error {
    fn from(error: MigrationMetadataError) -> Self {
        let message = match &error {
            MigrationMetadataError::Empty(_) => "empty legacy metadata",
            MigrationMetadataError::Incompatible(_) => "incompatible legacy metadata",
        };
        // Keep the record path in the typed source, not in the quorum grouping key.
        Self::other_with_context(message, error)
    }
}

/// Converts a migration failure at the startup boundary, rendering the safe
/// record path while leaving storage-layer error grouping stable.
pub fn migration_startup_error(error: Error) -> std::io::Error {
    if let Error::Io(io_error) = &error
        && let Some(metadata_error) = io_error
            .get_ref()
            .and_then(|context| context.source())
            .and_then(|source| source.downcast_ref::<MigrationMetadataError>())
    {
        return std::io::Error::other(metadata_error.clone());
    }
    std::io::Error::other(error)
}

/// Callback used to decrypt an at-rest config blob during MinIO -> RustFS migration.
///
/// MinIO encrypts IAM identity/service-account files and the server config at rest
/// with a key derived from the root credentials. The migration paths live in
/// `ecstore`, which cannot depend on the IAM crate that owns the decryption keys,
/// so the caller injects the decryption logic. Given raw bytes read from the
/// legacy meta bucket, it returns the plaintext when a key succeeds, or `None`
/// when the blob cannot be decrypted (in which case the raw bytes are used as-is,
/// preserving the original plaintext-only behavior).
pub type LegacyBlobDecryptFn = Arc<dyn Fn(&[u8]) -> Option<Vec<u8>> + Send + Sync>;

/// [`LegacyBlobDecryptFn`] for IAM records, which also need to know where the
/// blob was stored.
///
/// With a KMS configured, MinIO encrypts every `config/iam/*` object under a
/// data key bound to the object's own location, so the bytes alone do not
/// decrypt. The first argument is that location relative to the legacy meta
/// bucket, for example `config/iam/format.json`.
pub type LegacyIamBlobDecryptFn = Arc<dyn Fn(&str, &[u8]) -> Option<Vec<u8>> + Send + Sync>;

#[derive(Debug, Serialize, Deserialize)]
struct CompatIamFormat {
    #[serde(default)]
    version: i64,
}

#[derive(Debug, Serialize, Deserialize)]
struct CompatGroupInfo {
    #[serde(default)]
    version: i64,
    #[serde(default = "default_group_status")]
    status: String,
    #[serde(default)]
    members: Vec<String>,
    #[serde(
        rename = "updatedAt",
        alias = "update_at",
        default,
        with = "rustfs_policy::serde_datetime::option"
    )]
    update_at: Option<OffsetDateTime>,
}

#[derive(Debug, Serialize, Deserialize)]
struct CompatMappedPolicy {
    #[serde(default)]
    version: i64,
    #[serde(rename = "policy", alias = "policies", default)]
    policy: String,
    #[serde(
        rename = "updatedAt",
        alias = "update_at",
        default,
        with = "rustfs_policy::serde_datetime::option"
    )]
    update_at: Option<OffsetDateTime>,
}

fn default_group_status() -> String {
    "enabled".to_string()
}

fn normalize_iam_config_blob(path: &str, data: &[u8]) -> std::result::Result<Option<Vec<u8>>, String> {
    if path == IAM_FORMAT_FILE_PATH {
        let mut format: CompatIamFormat =
            serde_json::from_slice(data).map_err(|err| format!("parse IAM format failed: {err}"))?;
        if format.version <= 0 {
            format.version = 1;
        }
        return serde_json::to_vec(&format)
            .map(Some)
            .map_err(|err| format!("serialize IAM format failed: {err}"));
    }

    if is_identity_path(path) {
        let mut identity: UserIdentity =
            serde_json::from_slice(data).map_err(|err| format!("parse IAM identity failed: {err}"))?;
        if (path.starts_with(IAM_USERS_PREFIX) || path.starts_with(IAM_SERVICE_ACCOUNTS_PREFIX))
            && identity
                .credentials
                .expiration
                .as_ref()
                .is_some_and(|expiration| *expiration == MINIO_GO_ZERO_TIME || *expiration == OffsetDateTime::UNIX_EPOCH)
        {
            identity.credentials.expiration = None;
        }
        if identity.update_at.is_none() {
            identity.update_at = Some(OffsetDateTime::now_utc());
        }
        return serde_json::to_vec(&identity)
            .map(Some)
            .map_err(|err| format!("serialize IAM identity failed: {err}"));
    }

    if is_group_path(path) {
        let mut group: CompatGroupInfo = serde_json::from_slice(data).map_err(|err| format!("parse IAM group failed: {err}"))?;
        if group.update_at.is_none() {
            group.update_at = Some(OffsetDateTime::now_utc());
        }
        return serde_json::to_vec(&group)
            .map(Some)
            .map_err(|err| format!("serialize IAM group failed: {err}"));
    }

    if is_policy_doc_path(path) {
        let mut doc = PolicyDoc::try_from(data.to_vec()).map_err(|err| format!("parse IAM policy doc failed: {err}"))?;
        if doc.create_date.is_none() {
            doc.create_date = doc.update_date;
        }
        if doc.update_date.is_none() {
            doc.update_date = doc.create_date;
        }
        return serde_json::to_vec(&doc)
            .map(Some)
            .map_err(|err| format!("serialize IAM policy doc failed: {err}"));
    }

    if is_policy_mapping_path(path) {
        let mut mapped: CompatMappedPolicy =
            serde_json::from_slice(data).map_err(|err| format!("parse IAM policy mapping failed: {err}"))?;
        if mapped.update_at.is_none() {
            mapped.update_at = Some(OffsetDateTime::now_utc());
        }
        return serde_json::to_vec(&mapped)
            .map(Some)
            .map_err(|err| format!("serialize IAM policy mapping failed: {err}"));
    }

    Ok(None)
}

fn is_identity_path(path: &str) -> bool {
    (path.starts_with(IAM_USERS_PREFIX) || path.starts_with(IAM_SERVICE_ACCOUNTS_PREFIX) || path.starts_with(IAM_STS_PREFIX))
        && path.ends_with("/identity.json")
}

fn is_group_path(path: &str) -> bool {
    path.starts_with(IAM_GROUPS_PREFIX) && path.ends_with("/members.json")
}

fn is_policy_doc_path(path: &str) -> bool {
    path.starts_with(IAM_POLICIES_PREFIX) && path.ends_with("/policy.json")
}

fn is_policy_mapping_path(path: &str) -> bool {
    path.starts_with(IAM_POLICY_DB_PREFIX) && path.ends_with(".json")
}

/// Keep the legacy import allowlist and decommission diagnostics in sync.
/// Labels must never include identity names, policy contents or credentials.
pub(crate) fn legacy_iam_migration_record_kind(path: &str) -> Option<&'static str> {
    if path == IAM_FORMAT_FILE_PATH {
        Some("IAM format")
    } else if is_identity_path(path) {
        Some("IAM identity")
    } else if is_group_path(path) {
        Some("IAM group")
    } else if is_policy_doc_path(path) {
        Some("IAM policy")
    } else if is_policy_mapping_path(path) {
        Some("IAM policy mapping")
    } else {
        None
    }
}

fn is_resync_meta_path(path: &str) -> bool {
    path.ends_with(&format!("{REPLICATION_META_DIR}/{RESYNC_META_FILE}"))
}

fn normalize_bucket_meta_blob(path: &str, data: &[u8]) -> std::result::Result<Option<Vec<u8>>, String> {
    if !is_resync_meta_path(path) {
        return Ok(None);
    }
    let status =
        ReplicationMigrationBridge::decode_resync_status(data).map_err(|err| format!("decode resync meta failed: {err}"))?;
    ReplicationMigrationBridge::encode_resync_status(&status)
        .map(Some)
        .map_err(|err| format!("encode resync meta failed: {err}"))
}

/// Migrates bucket metadata from legacy format to RustFS.
/// Uses list_bucket (from disk volumes) to get bucket names, since list_objects_v2 on the legacy
/// meta bucket may not work (legacy format differs from object layer expectations).
/// Skips buckets that already exist in RustFS (idempotent).
pub async fn try_migrate_bucket_metadata(store: Arc<ECStore>) -> Result<()> {
    let buckets_list = store
        .list_bucket(&BucketOptions {
            no_metadata: true,
            ..Default::default()
        })
        .await?;

    let buckets: Vec<String> = buckets_list.into_iter().map(|b| b.name).collect();

    try_migrate_bucket_metadata_for_buckets(store, &buckets).await
}

/// Migrate the already discovered startup candidates without repeating a
/// majority-only namespace listing. Every migration write retains its quorum.
pub async fn try_migrate_bucket_metadata_for_buckets(store: Arc<ECStore>, buckets: &[String]) -> Result<()> {
    if buckets.is_empty() {
        debug!("No migrating bucket metadata found");
        return Ok(());
    }

    debug!("Found {} migrating bucket metadata, migrating...", buckets.len());

    for bucket in buckets {
        migrate_bucket_records(&store, bucket).await?;
    }
    Ok(())
}

async fn migration_target_exists<S: EcstoreObjectOperations>(store: &S, path: &str) -> Result<bool> {
    match store
        .get_object_info(RUSTFS_META_BUCKET, path, &ObjectOptions::default())
        .await
    {
        Ok(_) => Ok(true),
        Err(err) if is_err_strict_not_found(&err) || is_err_strict_volume_not_found(&err) => Ok(false),
        Err(err) => Err(err),
    }
}

/// Names the target record in a failed migration write, as the existence
/// probe's error already does. The commit path returns bare disk errors, and on
/// Windows a blocked record is first seen here: reading through a regular-file
/// ancestor reports the record missing instead of refusing access to it.
fn migration_write_error(err: Error, path: &str) -> Error {
    to_object_err(err, vec![RUSTFS_META_BUCKET, path])
}

/// A startup probe can race another node importing the same record into a
/// different pool. A conditional PUT under the normal object locks checks
/// absence across pools again at commit, after placement.
fn migration_create_options() -> ObjectOptions {
    ObjectOptions {
        max_parity: true,
        http_preconditions: Some(HTTPPreconditions {
            if_none_match: Some("*".to_owned()),
            ..Default::default()
        }),
        write_completion: WriteCompletion::TailDrained,
        ..Default::default()
    }
}

/// Imports one bucket's legacy records in a single critical section.
///
/// The native `.metadata.bin` marks the bucket's RustFS incarnation: once it
/// exists, the bucket was imported already or created by RustFS, and the
/// legacy records do not belong to it. The replication resync record is
/// therefore imported only while `.metadata.bin` is missing, and before it, so
/// an interrupted import is completed by the next start.
async fn migrate_bucket_records(store: &Arc<ECStore>, bucket: &str) -> Result<()> {
    let meta_path = format!("{BUCKET_META_PREFIX}{SLASH_SEPARATOR}{bucket}{SLASH_SEPARATOR}{BUCKET_METADATA_FILE}");
    if migration_target_exists(store.as_ref(), &meta_path).await? {
        debug!("bucket metadata: {bucket} already exists in RustFS, skip");
        return Ok(());
    }
    let resync_path = format!(
        "{BUCKET_META_PREFIX}{SLASH_SEPARATOR}{bucket}{SLASH_SEPARATOR}{REPLICATION_META_DIR}{SLASH_SEPARATOR}{RESYNC_META_FILE}"
    );
    let mut records = Vec::with_capacity(2);
    for (path, label) in [
        (resync_path, "bucket replication resync"),
        (meta_path.clone(), "bucket metadata"),
    ] {
        if let Some(data) = read_legacy_bucket_record(store.as_ref(), &path).await? {
            records.push((path, label, data));
        }
    }
    if records.is_empty() {
        return Ok(());
    }

    // Other nodes may already serve requests while this one starts. Hold the
    // locks that bucket creation, deletion and configuration writers take
    // across every record, so the bucket cannot be deleted and recreated
    // between them, and write only while it exists without native metadata.
    let lifecycle_guard = store.acquire_bucket_lifecycle_read_lock(bucket).await?;
    let transaction_guard = await_bucket_namespace_operation(
        Some(&lifecycle_guard),
        bucket,
        "bucket metadata migration transaction acquisition",
        acquire_transaction_lock_for_store(store.clone(), bucket, "bucket_metadata_migration"),
    )
    .await
    .map_err(|err| migration_lock_error(err, &lifecycle_guard, None, bucket, &meta_path))?;
    // Startup listed this bucket at read quorum; recheck at the same quorum so
    // a set with half its drives offline still migrates.
    match store.check_bucket_presence_at_read_quorum(bucket).await {
        Ok(()) => {}
        Err(err) if is_err_strict_volume_not_found(&err) || is_err_strict_not_found(&err) => {
            debug!("bucket metadata: {bucket} skipped: the bucket was deleted");
            return Ok(());
        }
        Err(err) => return Err(err),
    }
    if migration_target_exists(store.as_ref(), &meta_path).await? {
        debug!("bucket metadata: {bucket} was written by another writer, skip");
        return Ok(());
    }

    // Live writers such as the resync status saver serialize on the record's
    // object lock and its preconditions, not on the bucket locks. Create the
    // record under that lock and only if it is still absent, as they do.
    let mut opts = migration_create_options();
    // The commit fences on both guards, so a loss during a write fails it.
    opts.add_bucket_lifecycle_lock_guard(&lifecycle_guard);
    opts.add_namespace_lock_guard(&transaction_guard);
    for (path, label, data) in records {
        #[cfg(test)]
        pause_record_write(&path).await;
        if lifecycle_guard.is_lock_lost() || transaction_guard.is_lock_lost() {
            return Err(migration_locks_lost(bucket, &path));
        }
        match store
            .put_object(RUSTFS_META_BUCKET, &path, &mut PutObjReader::from_vec(data), &opts)
            .await
        {
            Ok(_) => info!("Migrated {label}: {bucket}"),
            Err(Error::PreconditionFailed) => debug!("{label}: {bucket} was written by another writer, skip"),
            Err(err) => {
                let err = migration_lock_error(err, &lifecycle_guard, Some(&transaction_guard), bucket, &path);
                return Err(migration_write_error(err, &path));
            }
        }
    }
    Ok(())
}

#[cfg(test)]
struct RecordWritePause {
    entered: tokio::sync::oneshot::Sender<()>,
    release: tokio::sync::oneshot::Receiver<()>,
}

#[cfg(test)]
static RECORD_WRITE_PAUSES: std::sync::LazyLock<std::sync::Mutex<std::collections::HashMap<String, RecordWritePause>>> =
    std::sync::LazyLock::new(Default::default);

/// Pause the import at the next conditional write or its post-conflict probe.
#[cfg(test)]
fn pause_next_record_write(path: &str) -> (tokio::sync::oneshot::Receiver<()>, tokio::sync::oneshot::Sender<()>) {
    let (entered_tx, entered_rx) = tokio::sync::oneshot::channel();
    let (release_tx, release_rx) = tokio::sync::oneshot::channel();
    RECORD_WRITE_PAUSES.lock().expect("record write pause mutex").insert(
        path.to_owned(),
        RecordWritePause {
            entered: entered_tx,
            release: release_rx,
        },
    );
    (entered_rx, release_tx)
}

#[cfg(test)]
async fn pause_record_write(path: &str) {
    let pause = RECORD_WRITE_PAUSES.lock().expect("record write pause mutex").remove(path);
    if let Some(pause) = pause {
        let _ = pause.entered.send(());
        let _ = pause.release.await;
    }
}

/// Reads and normalizes one legacy bucket record; `None` when it is absent.
async fn read_legacy_bucket_record(store: &ECStore, path: &str) -> Result<Option<Vec<u8>>> {
    let opts = ObjectOptions {
        no_lock: true,
        ..Default::default()
    };
    let mut rd = match store
        .get_object_reader(MIGRATING_META_BUCKET, path, None, HeaderMap::new(), &opts)
        .await
    {
        Ok(r) => r,
        // Ordinary RustFS deployments have no legacy bucket, and optional
        // legacy settings (such as replication resync) may not exist.
        Err(err) if is_err_strict_not_found(&err) || is_err_strict_volume_not_found(&err) => return Ok(None),
        Err(err) => return Err(err),
    };

    let data = rd.read_all().await?;
    if data.is_empty() {
        return Err(MigrationMetadataError::Empty(path.to_owned()).into());
    }
    let data = normalize_bucket_meta_blob(path, &data)
        .map_err(|_| MigrationMetadataError::Incompatible(path.to_owned()))?
        .unwrap_or(data);
    Ok(Some(data))
}

/// A lost migration lock is transient: startup retries
/// `NamespaceLockQuorumUnavailable`, so the node retries the bucket.
fn migration_locks_lost(bucket: &str, path: &str) -> Error {
    Error::NamespaceLockQuorumUnavailable {
        mode: "bucket_metadata_migration",
        bucket: bucket.to_owned(),
        object: path.to_owned(),
        required: 1,
        achieved: 0,
    }
}

fn migration_lock_error(
    err: Error,
    lifecycle_guard: &rustfs_lock::NamespaceLockGuard,
    transaction_guard: Option<&rustfs_lock::NamespaceLockGuard>,
    bucket: &str,
    path: &str,
) -> Error {
    if lifecycle_guard.is_lock_lost() || transaction_guard.is_some_and(|guard| guard.is_lock_lost()) {
        migration_locks_lost(bucket, path)
    } else {
        err
    }
}

/// Migrates IAM config from legacy meta bucket `config/iam/` to RustFS meta bucket.
/// Lists all objects under the IAM prefix in the source, copies each to the target if not present.
/// Skips objects that already exist in RustFS (idempotent).
/// An absent legacy bucket is a no-op; migration errors prevent startup readiness.
pub async fn try_migrate_iam_config<S>(store: Arc<S>, decrypt_fn: Option<LegacyIamBlobDecryptFn>) -> Result<()>
where
    S: BucketOperations<Error = crate::error::Error>
        + ListOperations<
            Error = crate::error::Error,
            ListObjectsV2Info = ListObjectsV2Info,
            ListObjectVersionsInfo = ListObjectVersionsInfo,
            ObjectInfoOrErr = ObjectInfoOrErr,
            WalkOptions = WalkOptions,
            WalkCancellation = tokio_util::sync::CancellationToken,
            WalkResultSender = tokio::sync::mpsc::Sender<ObjectInfoOrErr>,
        > + ObjectIO<
            Error = crate::error::Error,
            RangeSpec = HTTPRangeSpec,
            HeaderMap = HeaderMap,
            ObjectOptions = ObjectOptions,
            ObjectInfo = ObjectInfo,
            GetObjectReader = GetObjectReader,
            PutObjectReader = PutObjReader,
        > + ObjectOperations<
            Error = crate::error::Error,
            ObjectInfo = ObjectInfo,
            ObjectOptions = ObjectOptions,
            FileInfo = FileInfo,
            ObjectToDelete = ObjectToDelete,
            DeletedObject = DeletedObject,
        >,
{
    if !legacy_iam_source_exists(
        store
            .get_bucket_info(
                MIGRATING_META_BUCKET,
                &BucketOptions {
                    no_metadata: true,
                    ..Default::default()
                },
            )
            .await,
    )? {
        debug!("No legacy IAM volume found");
        return Ok(());
    }

    // Only the stopped legacy store is read without a namespace lock.
    let read_opts = ObjectOptions {
        no_lock: true,
        ..Default::default()
    };
    let create_opts = ObjectOptions {
        iam_migration_create: true,
        ..migration_create_options()
    };
    let h = HeaderMap::new();
    let prefix = format!("{IAM_CONFIG_PREFIX}/");
    let mut continuation: Option<String> = None;
    let mut total_migrated = 0usize;

    loop {
        let list_result = match store
            .clone()
            .list_objects_v2(MIGRATING_META_BUCKET, &prefix, continuation.clone(), None, 500, false, None, false)
            .await
        {
            Ok(r) => r,
            Err(err) if is_err_strict_volume_not_found(&err) => return Ok(()),
            Err(err) => return Err(err),
        };

        for obj in list_result.objects {
            let path = &obj.name;
            // Unsupported records must not trigger target lookups, reads, or decryption.
            if legacy_iam_migration_record_kind(path).is_none() {
                continue;
            }
            if migration_target_exists(store.as_ref(), path).await? {
                debug!("IAM config already exists in RustFS, skip: {path}");
                continue;
            }
            let mut rd = store
                .get_object_reader(MIGRATING_META_BUCKET, path, None, h.clone(), &read_opts)
                .await?;
            let data = rd.read_all().await?;
            if data.is_empty() {
                return Err(MigrationMetadataError::Empty(path.to_owned()).into());
            }
            // MinIO encrypts IAM identity/service-account files at rest. Decrypt
            // before normalizing; fall back to the raw bytes when no key applies
            // (plaintext blobs, or nothing to decrypt) so existing behavior holds.
            let data = match &decrypt_fn {
                Some(decrypt) => decrypt(path, &data).unwrap_or(data),
                None => data,
            };
            let data = match normalize_iam_config_blob(path, &data) {
                Ok(Some(normalized)) => normalized,
                Ok(None) => {
                    debug!("skip unsupported IAM config path during migration: {path}");
                    continue;
                }
                // Parser errors may contain credential data. Report only the path.
                Err(_) => return Err(MigrationMetadataError::Incompatible(path.to_owned()).into()),
            };
            #[cfg(test)]
            pause_record_write(path).await;
            match store
                .put_object(RUSTFS_META_BUCKET, path, &mut PutObjReader::from_vec(data), &create_opts)
                .await
            {
                Ok(_) => {}
                Err(Error::PreconditionFailed) => {
                    #[cfg(test)]
                    pause_record_write(path).await;
                    // The native writer won. It may already have purged an expired
                    // mapping. Respect that deletion, but propagate an ambiguous read.
                    migration_target_exists(store.as_ref(), path).await?;
                    continue;
                }
                Err(err) => return Err(migration_write_error(err, path)),
            }
            info!("Migrated IAM config: {path}");
            total_migrated += 1;
        }

        continuation = next_iam_migration_page(list_result.is_truncated, continuation, list_result.next_continuation_token)?;
        if continuation.is_none() {
            break;
        }
    }

    if total_migrated > 0 {
        info!("IAM migration complete: {} object(s) migrated", total_migrated);
    }
    Ok(())
}

fn legacy_iam_source_exists(result: Result<BucketInfo>) -> Result<bool> {
    match result {
        Ok(_) => Ok(true),
        Err(error) if is_err_strict_volume_not_found(&error) => Ok(false),
        Err(error) => Err(error),
    }
}

fn next_iam_migration_page(truncated: bool, previous: Option<String>, next: Option<String>) -> Result<Option<String>> {
    if !truncated {
        return Ok(None);
    }
    let next = next.filter(|token| !token.is_empty());
    if next.is_none() || next == previous {
        return Err(Error::other("legacy IAM migration listing did not advance"));
    }
    Ok(next)
}

#[cfg(test)]
mod tests {
    #[test]
    fn legacy_iam_source_probe_skips_only_an_absent_volume() {
        use super::{BucketInfo, Error, legacy_iam_source_exists};

        assert!(!legacy_iam_source_exists(Err(Error::VolumeNotFound)).expect("absent legacy volume is a no-op"));
        assert!(legacy_iam_source_exists(Ok(BucketInfo::default())).expect("existing legacy volume must be migrated"));
        assert!(matches!(
            legacy_iam_source_exists(Err(Error::ErasureReadQuorum)),
            Err(Error::ErasureReadQuorum)
        ));
    }

    #[test]
    fn migration_write_errors_name_the_target_record_without_fragmenting_groups() {
        use super::{Error, migration_write_error};

        let first = migration_write_error(Error::FileAccessDenied, "buckets/first/.metadata.bin");
        let second = migration_write_error(Error::FileAccessDenied, "config/iam/format.json");
        assert!(matches!(first, Error::PrefixAccessDenied(..)), "unexpected error: {first:?}");
        assert!(
            first.to_string().contains(".rustfs.sys/buckets/first/.metadata.bin"),
            "the startup error must name the blocked record: {first}"
        );
        assert_eq!(first, second, "record paths must not fragment error grouping");

        let unrelated = migration_write_error(Error::other("disk offline"), "buckets/first/.metadata.bin");
        assert_eq!(
            unrelated,
            Error::other("disk offline"),
            "errors without a record form pass through unchanged"
        );
    }

    #[test]
    fn migration_errors_group_by_cause_and_retain_typed_record_context() {
        use super::{Error, MigrationMetadataError};

        for (make_error, message) in [
            (
                MigrationMetadataError::Empty as fn(String) -> MigrationMetadataError,
                "empty legacy metadata",
            ),
            (MigrationMetadataError::Incompatible, "incompatible legacy metadata"),
        ] {
            let first: Error = make_error("buckets/first/.metadata.bin".into()).into();
            let second: Error = make_error("buckets/second/.metadata.bin".into()).into();
            let cloned = first.clone();
            assert_eq!(first, second, "record paths must not fragment error grouping");
            assert_eq!(cloned, second, "cloning must preserve error grouping");
            assert_eq!(std::io::Error::from(cloned).to_string(), message);

            let io_error = std::io::Error::from(first);
            let detail = io_error
                .get_ref()
                .and_then(|context| context.source())
                .expect("record context must remain in the error source");
            assert!(detail.downcast_ref::<MigrationMetadataError>().is_some());
            assert!(detail.to_string().contains("buckets/first/.metadata.bin"));

            let startup_error = super::migration_startup_error(make_error("buckets/startup/.metadata.bin".into()).into());
            assert!(
                startup_error
                    .get_ref()
                    .is_some_and(|source| source.is::<MigrationMetadataError>())
            );
            assert_eq!(startup_error.to_string(), format!("{message}: buckets/startup/.metadata.bin"));
        }
        assert_ne!(
            Error::from(MigrationMetadataError::Empty("record".into())),
            Error::from(MigrationMetadataError::Incompatible("record".into())),
            "different migration failures must remain distinguishable"
        );
    }

    #[test]
    fn truncated_iam_listing_cannot_report_completed_migration() {
        use super::next_iam_migration_page;
        assert_eq!(next_iam_migration_page(false, Some("old".into()), None).expect("final page"), None);
        assert_eq!(
            next_iam_migration_page(true, Some("old".into()), Some("next".into())).expect("advancing page"),
            Some("next".into())
        );
        for next in [None, Some(String::new()), Some("old".into())] {
            assert!(next_iam_migration_page(true, Some("old".into()), next).is_err());
        }
    }

    use super::{normalize_bucket_meta_blob, normalize_iam_config_blob};
    use crate::bucket::replication::{
        BucketReplicationResyncStatus, ReplicationMigrationBridge, ResyncStatusType, TargetReplicationResyncStatus,
    };
    use rustfs_policy::auth::UserIdentity;
    use std::collections::HashMap;
    use time::OffsetDateTime;
    use time::format_description::well_known::Rfc3339;

    async fn legacy_iam_stores(
        path: &str,
        data: &[u8],
    ) -> (
        Vec<tempfile::TempDir>,
        std::sync::Arc<crate::store::ECStore>,
        std::sync::Arc<crate::store::ECStore>,
    ) {
        use crate::disk::MIGRATING_META_BUCKET;
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::object::ObjectIO;

        let (dirs, store, peer) = crate::services::rebalance::test_two_pool_stores_with_isolated_node_contexts(None).await;
        for dir in &dirs {
            tokio::fs::create_dir_all(dir.path().join(MIGRATING_META_BUCKET))
                .await
                .expect("create MinIO metadata volume");
        }
        store
            .put_object(
                MIGRATING_META_BUCKET,
                path,
                &mut PutObjReader::from_vec(data.to_vec()),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed legacy IAM record");
        (dirs, store, peer)
    }

    /// Both nodes pass the existence probe and stage a copy in distinct pools
    /// before either can publish. The second commit must observe the first.
    #[tokio::test]
    async fn minio_iam_migration_commits_once_across_pools() {
        use crate::config::com::read_config;
        use crate::disk::{DiskInfo, RUSTFS_META_BUCKET};
        use crate::object_api::ObjectOptions;
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};
        use crate::storage_api_contracts::object::ObjectOperations;
        use std::time::{Duration, Instant};

        let path = "config/iam/groups/concurrent-import/members.json";
        let (_dirs, store, peer) = legacy_iam_stores(path, br#"{"version":1,"members":["alice"]}"#).await;

        // Give each node a different free-space view without changing topology
        // or taking disks offline. Both pools stay readable throughout.
        for (node, full_pool) in [(&store, 0), (&peer, 1)] {
            let pool = &node.pools[full_pool];
            let set = pool.get_disks_by_key(path);
            let now = Instant::now();
            node.ctx.pool_space_cache.set_clock_for_test(now);
            node.ctx.pool_space_cache.insert(
                node.ctx.topology_generation(),
                pool.format.erasure.sets[set.set_index][0],
                vec![Some(DiskInfo::default()); pool.set_drive_count],
                now,
            );
        }
        let barrier = PutObjectCommitBarrier::install(RUSTFS_META_BUCKET, path, PutObjectCommitPause::BeforeNamespace);
        let mut imports = tokio::task::JoinSet::new();
        for node in [&store, &peer] {
            imports.spawn(super::try_migrate_iam_config(node.clone(), None));
            tokio::select! {
                () = barrier.wait_until_paused() => {},
                result = imports.join_next() => panic!("import exited before reaching the commit lock: {result:?}"),
            }
        }
        barrier.release();
        drop(barrier);
        for result in tokio::time::timeout(Duration::from_secs(15), imports.join_all())
            .await
            .expect("IAM commits must not deadlock")
        {
            result.expect("both startups accept the winning record");
        }

        let mut copies = 0;
        for pool in &store.pools {
            match pool
                .get_object_info(RUSTFS_META_BUCKET, path, &ObjectOptions::default())
                .await
            {
                Ok(_) => copies += 1,
                Err(err) => assert!(super::is_err_strict_not_found(&err), "unexpected pool read error: {err}"),
            }
        }
        assert_eq!(copies, 1, "only one pool may publish the record");
        let record = read_config(store, path).await.expect("read imported group");
        let group: super::CompatGroupInfo = serde_json::from_slice(&record).expect("valid group");
        assert_eq!(group.members, ["alice"]);
        assert_eq!(read_config(peer, path).await.expect("peer sees the winner"), record);
    }

    #[tokio::test]
    async fn minio_iam_migration_preserves_concurrent_native_format_on_retry() {
        use crate::config::com::{read_config, save_config};
        use std::time::Duration;

        let path = super::IAM_FORMAT_FILE_PATH;
        let (_dirs, store, peer) = legacy_iam_stores(path, br#"{"version":1}"#).await;
        let (entered, release) = super::pause_next_record_write(path);
        let import = tokio::spawn(super::try_migrate_iam_config(store.clone(), None));
        tokio::time::timeout(Duration::from_secs(10), entered)
            .await
            .expect("import reaches target write")
            .expect("import paused");
        let native = br#"{"version":2}"#;
        save_config(peer, path, native.to_vec()).await.expect("publish native format");
        release.send(()).expect("resume IAM import");
        tokio::time::timeout(Duration::from_secs(10), import)
            .await
            .expect("import completes")
            .expect("import task")
            .expect("keep the concurrent native record");

        super::try_migrate_iam_config(store.clone(), Some(std::sync::Arc::new(|_, _| panic!("already imported"))))
            .await
            .expect("startup retry skips the native format");
        assert_eq!(read_config(store, path).await.expect("read native format"), native.as_slice());
    }

    #[tokio::test]
    async fn minio_iam_migration_waits_for_a_provisional_record_to_roll_back() {
        use crate::config::com::{delete_config_no_lock, read_config, save_config_no_lock, with_config_object_write_lock};
        use crate::disk::RUSTFS_META_BUCKET;
        use crate::set_disk::{PutObjectCommitBarrier, PutObjectCommitPause};
        use std::time::Duration;

        let path = "config/iam/policydb/sts-users/provisional.json";
        let (_dirs, store, peer) = legacy_iam_stores(path, br#"{"version":1,"policy":"legacy"}"#).await;
        let (writing, resume_write) = super::pause_next_record_write(path);
        let import = super::try_migrate_iam_config(store.clone(), None);
        let rollback = async {
            writing.await.expect("import reached conditional PUT");
            with_config_object_write_lock(peer.clone(), path.to_owned(), move |guard| async move {
                // Model the readable interval before a failed rename is rolled back.
                // The peer retains the namespace lock for that entire interval.
                save_config_no_lock(peer.clone(), path, br#"{"version":1,"policy":"pending"}"#.to_vec(), &guard)
                    .await
                    .expect("stage peer record");
                let staged = PutObjectCommitBarrier::install(RUSTFS_META_BUCKET, path, PutObjectCommitPause::BeforeNamespace);
                resume_write.send(()).expect("resume conditional PUT");
                staged.wait_until_paused().await;
                delete_config_no_lock(peer, path)
                    .await
                    .expect("roll back before releasing the lock");
                staged.release();
            })
            .await
            .expect("hold the native write lock");
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(40), async { tokio::join!(import, rollback) })
            .await
            .expect("a provisional write must not block migration");
        result.expect("import after rollback");
        let record = read_config(store, path)
            .await
            .expect("the legacy mapping must have been imported");
        assert_eq!(serde_json::from_slice::<serde_json::Value>(&record).unwrap()["policy"], "legacy");
    }

    #[tokio::test]
    async fn minio_iam_migration_respects_peer_deletion_after_create_conflict() {
        use crate::config::com::{delete_config, save_config};
        use std::time::Duration;

        let path = "config/iam/policydb/sts-users/expired-temp.json";
        let legacy = br#"{"version":1,"policy":"legacy"}"#;
        let (_dirs, store, peer) = legacy_iam_stores(path, legacy).await;
        let (writing, resume_write) = super::pause_next_record_write(path);
        let import = super::try_migrate_iam_config(store.clone(), None);
        let publish_then_purge = async {
            writing.await.expect("import reached conditional PUT");
            save_config(peer.clone(), path, legacy.to_vec())
                .await
                .expect("peer publishes the mapping");
            let (conflict, resume_probe) = super::pause_next_record_write(path);
            resume_write.send(()).expect("resume conditional PUT");
            conflict.await.expect("create-only PUT lost to peer");
            delete_config(peer, path).await.expect("peer purges expired mapping");
            resume_probe.send(()).expect("resume authoritative probe");
        };
        let (result, ()) = tokio::time::timeout(Duration::from_secs(15), async { tokio::join!(import, publish_then_purge) })
            .await
            .expect("peer deletion must not block startup");
        result.expect("a subsequent native deletion wins");
        assert!(!super::migration_target_exists(store.as_ref(), path).await.unwrap());
    }

    #[tokio::test]
    async fn minio_iam_migration_rejects_ambiguous_native_records() {
        assert_ambiguous_iam_import("config/iam/policydb/users/conflicting.json", false).await;
    }

    #[tokio::test]
    async fn minio_iam_migration_rejects_ambiguity_after_create_conflict() {
        assert_ambiguous_iam_import("config/iam/policydb/users/conflicting-on-recheck.json", true).await;
    }

    async fn assert_ambiguous_iam_import(path: &str, conflict_during_import: bool) {
        use crate::config::com::read_config;
        use crate::disk::RUSTFS_META_BUCKET;
        use crate::error::Error;
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::object::ObjectIO;

        let (_dirs, store, peer) = legacy_iam_stores(path, br#"{"version":1,"policy":"legacy"}"#).await;
        let records = [
            br#"{"version":1,"policy":"first"}"#.as_slice(),
            br#"{"version":1,"policy":"second"}"#.as_slice(),
        ];
        let opts = ObjectOptions {
            mod_time: Some(OffsetDateTime::now_utc()),
            ..Default::default()
        };
        let publish = |index: usize| {
            let pool = &peer.pools[index];
            let opts = &opts;
            async move {
                pool.put_object(RUSTFS_META_BUCKET, path, &mut PutObjReader::from_vec(records[index].to_vec()), opts)
                    .await
                    .expect("seed conflicting native records at the same revision time");
            }
        };
        let import = super::try_migrate_iam_config(store.clone(), None);
        let result = if conflict_during_import {
            let (writing, resume_write) = super::pause_next_record_write(path);
            let race = async {
                writing.await.expect("import reached conditional PUT");
                publish(0).await;
                let (conflict, resume_probe) = super::pause_next_record_write(path);
                resume_write.send(()).expect("resume conditional PUT");
                conflict.await.expect("create-only PUT lost to peer");
                publish(1).await;
                resume_probe.send(()).expect("resume authoritative probe");
            };
            tokio::time::timeout(std::time::Duration::from_secs(15), async { tokio::join!(import, race) })
                .await
                .expect("conflict recheck must finish")
                .0
        } else {
            publish(0).await;
            publish(1).await;
            import.await
        };
        let err = result.expect_err("no authoritative native record can be selected");
        assert!(matches!(err, Error::ErasureReadQuorum | Error::InsufficientReadQuorum(_, _)), "{err}");
        for (pool, expected) in store.pools.iter().zip(records) {
            assert_eq!(read_config(pool.clone(), path).await.expect("read original record"), expected);
        }
    }

    #[test]
    fn test_normalize_policy_mapping_legacy_timestamp_and_fields() {
        let path = "config/iam/policydb/users/alice.json";
        let input = r#"{"version":1,"policies":"readwrite","update_at":"2026-03-09 02:22:44.998954 +00:00:00"}"#;

        let output = normalize_iam_config_blob(path, input.as_bytes())
            .expect("normalize should succeed")
            .expect("path should be supported");

        let v: serde_json::Value = serde_json::from_slice(&output).expect("output should be valid JSON");
        assert_eq!(v.get("policy").and_then(|x| x.as_str()), Some("readwrite"));
        assert!(v.get("policies").is_none(), "legacy field should be normalized");

        let updated_at = v
            .get("updatedAt")
            .and_then(|x| x.as_str())
            .expect("updatedAt should exist as string");
        assert!(updated_at.contains('T'), "updatedAt should be RFC3339-like");
    }

    #[test]
    fn test_encrypted_identity_requires_decrypt_before_normalize() {
        // Reproduces the MinIO drop-in migration gap: an IAM identity file that
        // MinIO encrypted at rest is NOT valid JSON, so normalize fails outright.
        // The migration's decrypt callback must run first to recover it.
        let path = "config/iam/users/alice/identity.json";
        let plaintext = br#"{"version":1,"credentials":{"accessKey":"alice","secretKey":"alicesecret"}}"#;

        // Simulate MinIO's at-rest encryption of the identity blob.
        let ciphertext = rustfs_crypto::encrypt_data(b"root-secret-key", plaintext).expect("encrypt identity blob");

        // Without decryption (old behavior): normalize can't parse ciphertext -> Err -> skipped.
        assert!(
            normalize_iam_config_blob(path, &ciphertext).is_err(),
            "ciphertext must not parse as a JSON identity"
        );

        // With the decrypt callback recovering plaintext first: normalize succeeds.
        let decrypt_fn: super::LegacyIamBlobDecryptFn =
            std::sync::Arc::new(|_path: &str, data: &[u8]| rustfs_crypto::decrypt_data(b"root-secret-key", data).ok());
        let recovered = decrypt_fn(path, &ciphertext).expect("callback should decrypt the identity blob");
        assert_eq!(recovered, plaintext);

        let normalized = normalize_iam_config_blob(path, &recovered)
            .expect("normalize should succeed on decrypted plaintext")
            .expect("identity path should be supported");
        let v: serde_json::Value = serde_json::from_slice(&normalized).expect("output should be valid JSON");
        assert!(v.get("updatedAt").is_some(), "normalize should backfill updatedAt");
    }

    #[test]
    fn test_normalize_minio_permanent_credential_expiration() {
        let cases = [
            ("config/iam/users/alice/identity.json", "0001-01-01T00:00:00Z", true),
            ("config/iam/users/alice/identity.json", "1970-01-01T00:00:00Z", true),
            ("config/iam/service-accounts/svc/identity.json", "0001-01-01T00:00:00Z", true),
            ("config/iam/service-accounts/svc/identity.json", "1970-01-01T00:00:00Z", true),
            ("config/iam/service-accounts/svc/identity.json", "1970-01-01T00:00:00.000000001Z", false),
            ("config/iam/sts/temp/identity.json", "0001-01-01T00:00:00Z", false),
            ("config/iam/sts/temp/identity.json", "1970-01-01T00:00:00Z", false),
            ("config/iam/users/alice/identity.json", "1969-12-31T23:59:59Z", false),
            ("config/iam/users/alice/identity.json", "1970-01-01T00:00:00.000000001Z", false),
            ("config/iam/users/alice/identity.json", "0001-01-01T00:00:00.000000001Z", false),
            ("config/iam/users/alice/identity.json", "2030-01-01T00:00:00Z", false),
        ];

        for (path, expiration, should_clear) in cases {
            let input = serde_json::json!({
                "version": 1,
                "credentials": {
                    "accessKey": "test-access",
                    "secretKey": "test-secret",
                    "sessionToken": "test-session-token",
                    "parentUser": "test-parent",
                    "expiration": expiration,
                }
            });
            let output = normalize_iam_config_blob(path, &serde_json::to_vec(&input).expect("serialize identity fixture"))
                .expect("normalize should succeed")
                .expect("identity path should be supported");
            let identity: UserIdentity = serde_json::from_slice(&output).expect("deserialize normalized identity");

            assert_eq!(identity.credentials.access_key, "test-access");
            assert_eq!(identity.credentials.secret_key, "test-secret");
            assert_eq!(identity.credentials.session_token, "test-session-token");
            assert_eq!(identity.credentials.parent_user, "test-parent");
            if should_clear {
                assert_eq!(identity.credentials.expiration, None, "path: {path}, expiration: {expiration}");
            } else {
                assert_eq!(
                    identity.credentials.expiration,
                    Some(OffsetDateTime::parse(expiration, &Rfc3339).expect("parse expected expiration")),
                    "path: {path}, expiration: {expiration}"
                );
            }
        }
    }

    #[test]
    fn test_normalize_bucket_meta_blob_resync_reencode() {
        let path = ".buckets/test/.replication/resync.bin";
        let mut status = BucketReplicationResyncStatus::new();
        status.id = 123;
        status.targets_map = HashMap::from([(
            "arn:replication::1:dest".to_string(),
            TargetReplicationResyncStatus {
                resync_id: "reset-1".to_string(),
                resync_status: ResyncStatusType::ResyncStarted,
                replicated_count: 1,
                ..Default::default()
            },
        )]);

        let input = ReplicationMigrationBridge::encode_resync_status(&status).expect("encode should succeed");
        let output = normalize_bucket_meta_blob(path, &input)
            .expect("normalize should succeed")
            .expect("resync path should be normalized");

        let decoded = ReplicationMigrationBridge::decode_resync_status(&output).expect("decode should succeed");
        assert_eq!(decoded.id, 123);
        assert_eq!(decoded.targets_map["arn:replication::1:dest"].resync_id, "reset-1");
    }

    fn decode_hex(s: &str) -> Vec<u8> {
        let s: String = s.chars().filter(|c| !c.is_whitespace()).collect();
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("valid hex fixture"))
            .collect()
    }

    /// backlog#580 Phase 2/4: end-to-end proof that `try_migrate_bucket_metadata`
    /// pulls a real MinIO-written bucket-metadata blob from a `.minio.sys` layout
    /// into `.rustfs.sys`, and that the migrated blob loads every config. Uses a
    /// throwaway 4-drive local ECStore. Fixture: `tests/fixtures/minio/README.md`.
    #[tokio::test]
    async fn migrates_real_minio_bucket_metadata_end_to_end() {
        use crate::bucket::metadata::{BUCKET_METADATA_FILE, BucketMetadata};
        use crate::config::com::read_config;
        use crate::disk::{BUCKET_META_PREFIX, MIGRATING_META_BUCKET, RUSTFS_META_BUCKET};
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::{ObjectIO, ObjectOperations};
        use rustfs_utils::path::SLASH_SEPARATOR;
        use tokio::fs;

        let blob = decode_hex(include_str!("../../tests/fixtures/minio/bucket_metadata.blob.hex"));

        let (base, disk_paths, ecstore) = minio_migration_store().await;

        super::try_migrate_bucket_metadata(ecstore.clone())
            .await
            .expect("fresh stores do not require a legacy metadata bucket");
        super::try_migrate_iam_config(ecstore.clone(), None)
            .await
            .expect("fresh stores do not require a legacy IAM bucket");

        let meta_path = format!("{BUCKET_META_PREFIX}{SLASH_SEPARATOR}interop{SLASH_SEPARATOR}{BUCKET_METADATA_FILE}");
        let put_opts = ObjectOptions::default();

        // --- Arrange the pre-migration state a MinIO import starts from: the ---
        // bucket exists and its config lives under `.minio.sys`, while `.rustfs.sys`
        // has no metadata for it yet.
        ecstore.make_bucket("interop", &MakeBucketOptions::default()).await.unwrap();
        let _ = ecstore
            .delete_object(RUSTFS_META_BUCKET, &meta_path, ObjectOptions::default())
            .await;
        // MinIO leaves its `.minio.sys` meta volume on every drive; recreate it so
        // the source object can be seeded through the object layer.
        for p in &disk_paths {
            fs::create_dir_all(p.join(MIGRATING_META_BUCKET)).await.ok();
        }
        let mut src = PutObjReader::from_vec(blob.clone());
        ecstore
            .put_object(MIGRATING_META_BUCKET, &meta_path, &mut src, &put_opts)
            .await
            .expect("seed .minio.sys bucket metadata");

        // An incompatible resync record fails the import before any record is
        // written: `.metadata.bin` completes the import, so a copy of it alone
        // would keep a later start from importing the resync record.
        let resync_path = format!("{BUCKET_META_PREFIX}/interop/.replication/resync.bin");
        ecstore
            .put_object(
                MIGRATING_META_BUCKET,
                &resync_path,
                &mut PutObjReader::from_vec(b"invalid resync metadata".to_vec()),
                &put_opts,
            )
            .await
            .expect("seed malformed legacy resync metadata");
        assert!(
            super::try_migrate_bucket_metadata(ecstore.clone()).await.is_err(),
            "incompatible native metadata must not be reported as a completed migration"
        );
        assert!(
            !super::migration_target_exists(ecstore.as_ref(), &meta_path)
                .await
                .expect("probe native record"),
            "a failed import must not publish the bucket metadata"
        );
        ecstore
            .delete_object(MIGRATING_META_BUCKET, &resync_path, ObjectOptions::default())
            .await
            .expect("remove invalid optional legacy resync record");

        // Retry the real startup migration after repairing the source.
        super::try_migrate_bucket_metadata(ecstore.clone())
            .await
            .expect("native bucket metadata migration completes");

        // --- The migrated `.rustfs.sys` blob must carry every MinIO config, ---
        // byte-identical to the source (typed XML/JSON parsing of these fields is
        // covered by the bucket-metadata parse-parity test).
        let migrated = read_config(ecstore.clone(), &meta_path)
            .await
            .expect("read migrated bucket metadata");
        BucketMetadata::check_header(&migrated).expect("migrated blob has a valid header");
        let bm = BucketMetadata::unmarshal(&migrated[4..]).expect("unmarshal migrated bucket metadata");
        let src = BucketMetadata::unmarshal(&blob[4..]).expect("unmarshal source bucket metadata");

        assert_eq!(bm.name, "interop");
        assert_eq!(bm.policy_config_json, src.policy_config_json, "policy migrated intact");
        assert_eq!(bm.lifecycle_config_xml, src.lifecycle_config_xml, "lifecycle migrated intact");
        assert_eq!(bm.object_lock_config_xml, src.object_lock_config_xml, "object-lock migrated intact");
        assert_eq!(bm.versioning_config_xml, src.versioning_config_xml, "versioning migrated intact");
        assert_eq!(bm.tagging_config_xml, src.tagging_config_xml, "tagging migrated intact");
        assert_eq!(bm.quota_config_json, src.quota_config_json, "quota migrated intact");
        assert_eq!(bm.notification_config_xml, src.notification_config_xml, "notification migrated intact");
        assert_eq!(bm.encryption_config_xml, src.encryption_config_xml, "encryption migrated intact");
        assert_eq!(bm.replication_config_xml, src.replication_config_xml, "replication migrated intact");
        assert!(!bm.lifecycle_config_xml.is_empty(), "lifecycle present");
        assert!(!bm.replication_config_xml.is_empty(), "replication present");

        fs::remove_dir_all(&base).await.ok();
    }

    /// Throwaway 4-drive local ECStore with an initialized bucket metadata system.
    async fn minio_migration_store() -> (std::path::PathBuf, Vec<std::path::PathBuf>, std::sync::Arc<crate::store::ECStore>) {
        use crate::disk::endpoint::Endpoint;
        use crate::layout::endpoints::{EndpointServerPools, Endpoints, PoolEndpoints};
        use crate::runtime::instance::InstanceContext;
        use crate::storage_api_contracts::bucket::{BucketOperations, BucketOptions};
        use crate::store::{ECStore, init_local_disks_with_instance_ctx};
        use std::sync::Arc;
        use tokio::fs;
        use tokio_util::sync::CancellationToken;
        use uuid::Uuid;

        let base = std::path::PathBuf::from(format!("/tmp/rustfs_minio_migrate_test_{}", Uuid::new_v4()));
        let disk_paths: Vec<_> = (1..=4).map(|i| base.join(format!("disk{i}"))).collect();
        for p in &disk_paths {
            fs::create_dir_all(p).await.unwrap();
        }
        let mut endpoints = Vec::new();
        for (i, p) in disk_paths.iter().enumerate() {
            let mut ep = Endpoint::try_from(p.to_str().unwrap()).unwrap();
            ep.set_pool_index(0);
            ep.set_set_index(0);
            ep.set_disk_index(i);
            endpoints.push(ep);
        }
        let endpoint_pools = EndpointServerPools(vec![PoolEndpoints {
            legacy: false,
            set_count: 1,
            drives_per_set: 4,
            endpoints: Endpoints::from(endpoints),
            cmd_line: "minio-migrate-test".to_string(),
            platform: format!("OS: {} | Arch: {}", std::env::consts::OS, std::env::consts::ARCH),
        }]);
        // Isolated instance context: these tests delete their disks at the end,
        // and dead entries in the shared registry break other cached envs.
        let instance_ctx = Arc::new(InstanceContext::new());
        init_local_disks_with_instance_ctx(&instance_ctx, endpoint_pools.clone())
            .await
            .unwrap();
        let ecstore = ECStore::new_with_instance_ctx(
            "127.0.0.1:0".parse().unwrap(),
            endpoint_pools,
            CancellationToken::new(),
            instance_ctx,
        )
        .await
        .unwrap();
        let existing: Vec<String> = ecstore
            .list_bucket(&BucketOptions {
                no_metadata: true,
                ..Default::default()
            })
            .await
            .unwrap()
            .into_iter()
            .map(|b| b.name)
            .collect();
        crate::bucket::metadata_sys::init_bucket_metadata_sys(ecstore.clone(), existing).await;
        (base, disk_paths, ecstore)
    }

    /// A node that starts while another one already serves the bucket must not
    /// overwrite a record that a configuration writer publishes under the
    /// bucket metadata transaction lock.
    #[tokio::test]
    async fn minio_metadata_migration_yields_to_a_bucket_metadata_writer() {
        use super::acquire_transaction_lock_for_store;
        use crate::bucket::metadata::BUCKET_METADATA_FILE;
        use crate::config::com::read_config;
        use crate::disk::{BUCKET_META_PREFIX, MIGRATING_META_BUCKET, RUSTFS_META_BUCKET};
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::{ObjectIO, ObjectOperations};
        use tokio::fs;

        let blob = decode_hex(include_str!("../../tests/fixtures/minio/bucket_metadata.blob.hex"));
        let (base, disk_paths, ecstore) = minio_migration_store().await;
        let bucket = "racing";
        let meta_path = format!("{BUCKET_META_PREFIX}/{bucket}/{BUCKET_METADATA_FILE}");
        ecstore.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        ecstore
            .delete_object(RUSTFS_META_BUCKET, &meta_path, ObjectOptions::default())
            .await
            .expect("start from a bucket without native metadata");
        for p in &disk_paths {
            fs::create_dir_all(p.join(MIGRATING_META_BUCKET)).await.ok();
        }
        ecstore
            .put_object(
                MIGRATING_META_BUCKET,
                &meta_path,
                &mut PutObjReader::from_vec(blob),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed .minio.sys bucket metadata");

        let writer = acquire_transaction_lock_for_store(ecstore.clone(), bucket, "test_bucket_metadata_writer")
            .await
            .expect("bucket metadata writer");
        let buckets = vec![bucket.to_owned()];
        let migration_store = ecstore.clone();
        let mut migration =
            tokio::spawn(async move { super::try_migrate_bucket_metadata_for_buckets(migration_store, &buckets).await });
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut migration).await;
        assert!(
            early.is_err(),
            "migration must wait for the bucket metadata writer, finished with {early:?}"
        );

        let native = b"native record written under the transaction lock".to_vec();
        ecstore
            .put_object(
                RUSTFS_META_BUCKET,
                &meta_path,
                &mut PutObjReader::from_vec(native.clone()),
                &ObjectOptions::default(),
            )
            .await
            .expect("writer publishes the native record");
        drop(writer);
        tokio::time::timeout(std::time::Duration::from_secs(10), migration)
            .await
            .expect("migration finishes after the writer")
            .expect("migration task")
            .expect("migration skips the record the writer published");
        assert_eq!(
            read_config(ecstore.clone(), &meta_path).await.expect("read native record"),
            native,
            "migration must not overwrite the writer's record"
        );

        fs::remove_dir_all(&base).await.ok();
    }

    /// Seeds a bucket whose metadata exists only in `.minio.sys`.
    async fn seed_legacy_only_bucket(
        ecstore: &std::sync::Arc<crate::store::ECStore>,
        disk_paths: &[std::path::PathBuf],
        bucket: &str,
    ) -> String {
        use crate::bucket::metadata::BUCKET_METADATA_FILE;
        use crate::disk::{BUCKET_META_PREFIX, MIGRATING_META_BUCKET, RUSTFS_META_BUCKET};
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::bucket::{BucketOperations, MakeBucketOptions};
        use crate::storage_api_contracts::object::{ObjectIO, ObjectOperations};
        let blob = decode_hex(include_str!("../../tests/fixtures/minio/bucket_metadata.blob.hex"));
        let meta_path = format!("{BUCKET_META_PREFIX}/{bucket}/{BUCKET_METADATA_FILE}");
        ecstore.make_bucket(bucket, &MakeBucketOptions::default()).await.unwrap();
        ecstore
            .delete_object(RUSTFS_META_BUCKET, &meta_path, ObjectOptions::default())
            .await
            .expect("start from a bucket without native metadata");
        for p in disk_paths {
            tokio::fs::create_dir_all(p.join(MIGRATING_META_BUCKET)).await.ok();
        }
        ecstore
            .put_object(
                MIGRATING_META_BUCKET,
                &meta_path,
                &mut PutObjReader::from_vec(blob),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed .minio.sys bucket metadata");
        meta_path
    }

    /// A plain bucket deletion holds only the bucket lifecycle writer. The
    /// migration must wait for it and then skip the deleted bucket instead of
    /// writing a record for it.
    #[tokio::test]
    async fn minio_metadata_migration_skips_a_bucket_deleted_under_the_lifecycle_lock() {
        use crate::storage_api_contracts::bucket::{BucketOperations, DeleteBucketOptions};
        let (base, disk_paths, ecstore) = minio_migration_store().await;
        let bucket = "racing";
        let meta_path = seed_legacy_only_bucket(&ecstore, &disk_paths, bucket).await;

        let deleter = ecstore
            .acquire_bucket_lifecycle_write_lock(bucket)
            .await
            .expect("bucket deletion lifecycle lock");
        let buckets = vec![bucket.to_owned()];
        let migration_store = ecstore.clone();
        let mut migration =
            tokio::spawn(async move { super::try_migrate_bucket_metadata_for_buckets(migration_store, &buckets).await });
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut migration).await;
        assert!(early.is_err(), "migration must wait for the bucket deletion, finished with {early:?}");

        ecstore
            .delete_bucket(
                bucket,
                &DeleteBucketOptions {
                    no_lock: true,
                    ..Default::default()
                },
            )
            .await
            .expect("delete the bucket under the lifecycle lock");
        drop(deleter);

        tokio::time::timeout(std::time::Duration::from_secs(10), migration)
            .await
            .expect("migration finishes after the deletion")
            .expect("migration task")
            .expect("migration skips the deleted bucket");
        assert!(
            !super::migration_target_exists(ecstore.as_ref(), &meta_path)
                .await
                .expect("probe native record"),
            "migration must not write a record for a deleted bucket"
        );

        tokio::fs::remove_dir_all(&base).await.ok();
    }

    /// Startup lists buckets at read quorum. With the bucket volume on only
    /// half of an even set, the migration must still find the bucket.
    #[tokio::test]
    async fn minio_metadata_migration_finds_a_bucket_at_read_quorum() {
        let (base, disk_paths, ecstore) = minio_migration_store().await;
        let bucket = "halfset";
        let meta_path = seed_legacy_only_bucket(&ecstore, &disk_paths, bucket).await;
        for p in &disk_paths[..2] {
            tokio::fs::remove_dir_all(p.join(bucket))
                .await
                .expect("drop the bucket volume from half the set");
        }

        super::try_migrate_bucket_metadata_for_buckets(ecstore.clone(), &[bucket.to_owned()])
            .await
            .expect("migration succeeds at read quorum");
        assert!(
            super::migration_target_exists(ecstore.as_ref(), &meta_path)
                .await
                .expect("probe native record"),
            "migration must write the record of a bucket present at read quorum"
        );

        tokio::fs::remove_dir_all(&base).await.ok();
    }

    const RESYNC_TARGET_ARN: &str = "arn:replication::1:dest";

    fn resync_record(resync_id: &str) -> Vec<u8> {
        let mut status = BucketReplicationResyncStatus::new();
        status.targets_map = HashMap::from([(
            RESYNC_TARGET_ARN.to_string(),
            TargetReplicationResyncStatus {
                resync_id: resync_id.to_string(),
                resync_status: ResyncStatusType::ResyncStarted,
                ..Default::default()
            },
        )]);
        ReplicationMigrationBridge::encode_resync_status(&status).expect("encode resync record")
    }

    /// Seeds a legacy replication resync record whose target carries `resync_id`.
    async fn seed_legacy_resync(ecstore: &std::sync::Arc<crate::store::ECStore>, bucket: &str, resync_id: &str) -> String {
        use crate::disk::{BUCKET_META_PREFIX, MIGRATING_META_BUCKET};
        use crate::object_api::{ObjectOptions, PutObjReader};
        use crate::storage_api_contracts::object::ObjectIO;
        let path = format!("{BUCKET_META_PREFIX}/{bucket}/.replication/resync.bin");
        ecstore
            .put_object(
                MIGRATING_META_BUCKET,
                &path,
                &mut PutObjReader::from_vec(resync_record(resync_id)),
                &ObjectOptions::default(),
            )
            .await
            .expect("seed .minio.sys resync record");
        path
    }

    /// Live `resync.bin` writers serialize only on the record's object lock
    /// and preconditions. A resync status update that publishes the record
    /// after the migration's checks, before its write, must be kept.
    #[tokio::test]
    async fn minio_metadata_migration_keeps_a_resync_record_published_after_its_checks() {
        use crate::bucket::replication::update_resync_status_cas;
        use crate::config::com::read_config;
        let (base, disk_paths, ecstore) = minio_migration_store().await;
        let bucket = "resync-published";
        let meta_path = seed_legacy_only_bucket(&ecstore, &disk_paths, bucket).await;
        let resync_path = seed_legacy_resync(&ecstore, bucket, "legacy-run").await;

        let (entered, release) = super::pause_next_record_write(&resync_path);
        let buckets = vec![bucket.to_owned()];
        let migration_store = ecstore.clone();
        let migration =
            tokio::spawn(async move { super::try_migrate_bucket_metadata_for_buckets(migration_store, &buckets).await });
        tokio::time::timeout(std::time::Duration::from_secs(10), entered)
            .await
            .expect("migration reaches the resync write")
            .expect("migration pause");

        let (_, wrote) = update_resync_status_cas(bucket, ecstore.clone(), |status| {
            status.targets_map.insert(
                RESYNC_TARGET_ARN.to_string(),
                TargetReplicationResyncStatus {
                    resync_id: "live-run".to_string(),
                    resync_status: ResyncStatusType::ResyncStarted,
                    ..Default::default()
                },
            );
            Ok(true)
        })
        .await
        .expect("live resync status update");
        assert!(wrote, "the live update publishes the record");

        release.send(()).expect("release the migration");
        tokio::time::timeout(std::time::Duration::from_secs(10), migration)
            .await
            .expect("migration finishes")
            .expect("migration task")
            .expect("migration keeps the live record");

        let native = read_config(ecstore.clone(), &resync_path)
            .await
            .expect("read native resync record");
        let native = ReplicationMigrationBridge::decode_resync_status(&native).expect("decode native resync record");
        assert_eq!(
            native.targets_map[RESYNC_TARGET_ARN].resync_id, "live-run",
            "migration must not overwrite the live resync record"
        );
        assert!(
            super::migration_target_exists(ecstore.as_ref(), &meta_path)
                .await
                .expect("probe native record"),
            "the bucket metadata is still imported"
        );

        tokio::fs::remove_dir_all(&base).await.ok();
    }

    /// The migration's create-only write must run under the record's object
    /// lock, so it waits for a writer that holds it and keeps its record.
    #[tokio::test]
    async fn minio_metadata_migration_writes_resync_under_its_object_lock() {
        use crate::config::com::{read_config, save_config_no_lock, with_config_object_write_lock};
        let (base, disk_paths, ecstore) = minio_migration_store().await;
        let bucket = "resync-live";
        let meta_path = seed_legacy_only_bucket(&ecstore, &disk_paths, bucket).await;
        let resync_path = seed_legacy_resync(&ecstore, bucket, "legacy-run").await;

        let (held_tx, held_rx) = tokio::sync::oneshot::channel();
        let (publish_tx, publish_rx) = tokio::sync::oneshot::channel::<()>();
        let writer_store = ecstore.clone();
        let writer_path = resync_path.clone();
        let writer = tokio::spawn(with_config_object_write_lock(
            ecstore.clone(),
            resync_path.clone(),
            move |guard| async move {
                held_tx.send(()).expect("report the held record lock");
                publish_rx.await.expect("publish signal");
                save_config_no_lock(writer_store, &writer_path, resync_record("live-run"), &guard).await
            },
        ));
        held_rx.await.expect("live writer holds the resync record lock");

        let buckets = vec![bucket.to_owned()];
        let migration_store = ecstore.clone();
        let mut migration =
            tokio::spawn(async move { super::try_migrate_bucket_metadata_for_buckets(migration_store, &buckets).await });
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut migration).await;
        assert!(
            early.is_err(),
            "migration must wait for the live writer's record lock, finished with {early:?}"
        );

        publish_tx.send(()).expect("release the live writer");
        writer
            .await
            .expect("live writer task")
            .expect("live writer lock")
            .expect("live writer publishes its record");
        tokio::time::timeout(std::time::Duration::from_secs(10), migration)
            .await
            .expect("migration finishes after the live writer")
            .expect("migration task")
            .expect("migration keeps the live record");

        let native = read_config(ecstore.clone(), &resync_path)
            .await
            .expect("read native resync record");
        let native = ReplicationMigrationBridge::decode_resync_status(&native).expect("decode native resync record");
        assert_eq!(
            native.targets_map[RESYNC_TARGET_ARN].resync_id, "live-run",
            "migration must not overwrite the live writer's resync record"
        );
        assert!(
            super::migration_target_exists(ecstore.as_ref(), &meta_path)
                .await
                .expect("probe native record"),
            "the bucket metadata is still imported"
        );

        tokio::fs::remove_dir_all(&base).await.ok();
    }

    /// DeleteBucket followed by CreateBucket must not interleave with the
    /// import: the new bucket must never receive the old bucket's legacy
    /// resync record, neither from this migration nor from a later start.
    #[tokio::test]
    async fn minio_metadata_migration_does_not_resurrect_resync_into_a_recreated_bucket() {
        use super::acquire_transaction_lock_for_store;
        use crate::config::com::read_config;
        use crate::storage_api_contracts::bucket::{BucketOperations, DeleteBucketOptions, MakeBucketOptions};
        let legacy_metadata = decode_hex(include_str!("../../tests/fixtures/minio/bucket_metadata.blob.hex"));
        let (base, disk_paths, ecstore) = minio_migration_store().await;
        let bucket = "resync-recreated";
        let meta_path = seed_legacy_only_bucket(&ecstore, &disk_paths, bucket).await;
        let resync_path = seed_legacy_resync(&ecstore, bucket, "legacy-run").await;

        // Park the migration on a configuration writer while it holds the
        // bucket lifecycle reader.
        let config_writer = acquire_transaction_lock_for_store(ecstore.clone(), bucket, "test_bucket_metadata_writer")
            .await
            .expect("bucket metadata writer");
        let buckets = vec![bucket.to_owned()];
        let migration_store = ecstore.clone();
        let mut migration =
            tokio::spawn(async move { super::try_migrate_bucket_metadata_for_buckets(migration_store, &buckets).await });
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut migration).await;
        assert!(
            early.is_err(),
            "migration must wait for the bucket metadata writer, finished with {early:?}"
        );

        // DeleteBucket and CreateBucket under one bucket lifecycle writer.
        let recreate_store = ecstore.clone();
        let mut recreate = tokio::spawn(async move {
            let _lifecycle = recreate_store.acquire_bucket_lifecycle_write_lock(bucket).await?;
            recreate_store
                .delete_bucket(
                    bucket,
                    &DeleteBucketOptions {
                        no_lock: true,
                        ..Default::default()
                    },
                )
                .await?;
            recreate_store
                .make_bucket(
                    bucket,
                    &MakeBucketOptions {
                        no_lock: true,
                        ..Default::default()
                    },
                )
                .await
        });
        let early = tokio::time::timeout(std::time::Duration::from_millis(500), &mut recreate).await;
        assert!(
            early.is_err(),
            "the bucket cannot be recreated while the migration holds it, finished with {early:?}"
        );

        drop(config_writer);
        tokio::time::timeout(std::time::Duration::from_secs(10), migration)
            .await
            .expect("migration finishes after the writer")
            .expect("migration task")
            .expect("migration imports the bucket");
        tokio::time::timeout(std::time::Duration::from_secs(10), recreate)
            .await
            .expect("recreation finishes after the migration")
            .expect("recreation task")
            .expect("delete and recreate the bucket");

        let recreated = read_config(ecstore.clone(), &meta_path)
            .await
            .expect("the recreated bucket has native metadata");
        assert_ne!(recreated, legacy_metadata, "the recreated bucket keeps its own metadata");
        assert!(
            !super::migration_target_exists(ecstore.as_ref(), &resync_path)
                .await
                .expect("probe native resync record"),
            "the recreated bucket must not receive the legacy resync record"
        );

        // A later start finds the legacy records again.
        super::try_migrate_bucket_metadata_for_buckets(ecstore.clone(), &[bucket.to_owned()])
            .await
            .expect("a later migration skips the recreated bucket");
        assert!(
            !super::migration_target_exists(ecstore.as_ref(), &resync_path)
                .await
                .expect("probe native resync record"),
            "a later start must not import the legacy resync record into the recreated bucket"
        );

        tokio::fs::remove_dir_all(&base).await.ok();
    }

    /// `.metadata.bin` completes the import, so it must stay unpublished
    /// when the resync record cannot be written; the next start then imports
    /// both records.
    #[tokio::test]
    async fn minio_metadata_migration_completes_an_interrupted_import_on_the_next_start() {
        use crate::config::com::read_config;
        use crate::disk::{BUCKET_META_PREFIX, RUSTFS_META_BUCKET};
        let (base, disk_paths, ecstore) = minio_migration_store().await;
        let bucket = "resync-interrupted";
        let meta_path = seed_legacy_only_bucket(&ecstore, &disk_paths, bucket).await;
        let resync_path = seed_legacy_resync(&ecstore, bucket, "legacy-run").await;

        // A regular file where the resync record's directory belongs fails its write.
        let blockers: Vec<_> = disk_paths
            .iter()
            .map(|disk| {
                disk.join(RUSTFS_META_BUCKET)
                    .join(BUCKET_META_PREFIX)
                    .join(bucket)
                    .join(".replication")
            })
            .collect();
        for blocker in &blockers {
            tokio::fs::create_dir_all(blocker.parent().expect("record directory"))
                .await
                .expect("create the bucket record directory");
            tokio::fs::write(blocker, b"blocker").await.expect("block the resync record");
        }
        assert!(
            super::try_migrate_bucket_metadata_for_buckets(ecstore.clone(), &[bucket.to_owned()])
                .await
                .is_err(),
            "a failed resync write must fail the import"
        );
        assert!(
            !super::migration_target_exists(ecstore.as_ref(), &meta_path)
                .await
                .expect("probe native record"),
            "the bucket metadata must stay unpublished until the resync record is imported"
        );

        for blocker in &blockers {
            tokio::fs::remove_file(blocker).await.expect("unblock the resync record");
        }
        super::try_migrate_bucket_metadata_for_buckets(ecstore.clone(), &[bucket.to_owned()])
            .await
            .expect("the next start completes the import");
        assert!(
            super::migration_target_exists(ecstore.as_ref(), &meta_path)
                .await
                .expect("probe native record"),
            "the next start imports the bucket metadata"
        );
        let native = read_config(ecstore.clone(), &resync_path)
            .await
            .expect("read native resync record");
        let native = ReplicationMigrationBridge::decode_resync_status(&native).expect("decode native resync record");
        assert_eq!(
            native.targets_map[RESYNC_TARGET_ARN].resync_id, "legacy-run",
            "the next start imports the legacy resync record"
        );

        tokio::fs::remove_dir_all(&base).await.ok();
    }
}
