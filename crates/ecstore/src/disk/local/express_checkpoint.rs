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

//! Per-disk preconditions for conditional directory checkpoint publication.
//! Bind the observed physical predecessor before the coordinator checks the
//! logical ETag. An old RPC must not replace a newer local publication.

use super::*;
use crate::disk::PoolMetaNativeFileIdentity as Identity;
use rustfs_utils::http::metadata_compat::{contains_key_str, get_consistent_str, insert_str, remove_str};

const OBJECT: &str = "s3express/state.json";
const CONDITION: &str = "express-checkpoint-parent-v1";

pub(crate) fn is_checkpoint(bucket: &str, key: &str) -> bool {
    bucket == RUSTFS_META_BUCKET && key == OBJECT
}

#[derive(serde::Deserialize, serde::Serialize, PartialEq, Eq, Debug)]
#[serde(deny_unknown_fields)]
enum Parent {
    Absent,
    Present(Identity),
    Unconfirmed,
}

impl Parent {
    fn observe(info: &FileInfo, error: Option<&DiskError>) -> Self {
        match error {
            Some(DiskError::FileNotFound | DiskError::FileVersionNotFound) => Self::Absent,
            None if !info.deleted && info.version_id.is_none_or(|v| v.is_nil()) => {
                Identity::from_file_info(info).map_or(Self::Unconfirmed, Self::Present)
            }
            _ => Self::Unconfirmed,
        }
    }

    fn take(info: &mut FileInfo) -> Result<Self> {
        let wire = get_consistent_str(&info.metadata, CONDITION)
            .filter(|s| s.len() <= 4096)
            .ok_or(DiskError::ConditionalDeleteConflict)?;
        let parent: Self = serde_json::from_str(wire).map_err(|_| DiskError::FileCorrupt)?;
        strip(info);
        if parent == Self::Unconfirmed {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        Ok(parent)
    }
}

/// The observed heads are in the same shard order as the outgoing file infos.
/// A lagging member may advance from its own observed predecessor. A missing
/// response is never interchangeable with an observed absent file.
pub(crate) fn bind(writes: &mut [FileInfo], heads: &[FileInfo], errors: &[Option<DiskError>]) -> Result<()> {
    if writes.len() != heads.len() || heads.len() != errors.len() {
        return Err(DiskError::FileCorrupt);
    }
    for ((write, head), error) in writes.iter_mut().zip(heads).zip(errors) {
        let parent = Parent::observe(head, error.as_ref());
        let wire = serde_json::to_string(&parent).map_err(|_| DiskError::FileCorrupt)?;
        insert_str(&mut write.metadata, CONDITION, wire);
    }
    Ok(())
}

pub(crate) fn strip(info: &mut FileInfo) {
    remove_str(&mut info.metadata, CONDITION);
}

fn decode_parent(bytes: &[u8]) -> Result<Parent> {
    let info = get_file_info(
        bytes,
        RUSTFS_META_BUCKET,
        OBJECT,
        "",
        FileInfoOpts {
            data: false,
            include_free_versions: false,
            include_part_checksums: true,
        },
    )?;
    info.validate_for_metadata_read()?;
    Ok(Parent::observe(&info, None))
}

// Only Linux's flat inline TMP path uses this condition. Its commit
// guard opens the existing destination without creating directories.
// The caller owns both mutation leases through the entire fused attempt.
#[cfg(target_os = "linux")]
pub(super) struct InlineParent(Parent);

#[cfg(target_os = "linux")]
impl InlineParent {
    pub(super) fn take(info: &mut FileInfo) -> Result<Option<Self>> {
        if !contains_key_str(&info.metadata, CONDITION) {
            return Ok(None);
        }
        Ok(Some(Self(Parent::take(info)?)))
    }

    pub(super) fn prepare(
        self,
        source_parent: &Path,
        destination_parent: &Path,
        destination_metadata: &Path,
        volume: &Path,
        root: &os::PublicationRoot,
    ) -> Result<(os::RenameCommitGuard, Option<os::ReadDestinationFile>)> {
        let guard = os::prepare_rename_commit_guard_flat_inline(source_parent, destination_parent, volume, root)
            .map_err(to_file_error)?;
        let Some(mut file) = os::open_checkpoint_destination(destination_metadata, &guard).map_err(to_file_error)? else {
            if self.0 == Parent::Absent {
                return Ok((guard, None));
            }
            return Err(DiskError::ConditionalDeleteConflict);
        };
        let bytes = pool_meta_native::read_opened_limited(&mut file, pool_meta_native::MAX_INVENTORY_BYTES)?;
        if decode_parent(&bytes)? != self.0 {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        Ok((guard, Some(os::ReadDestinationFile { bytes, file })))
    }
}

impl LocalDisk {
    async fn checkpoint_identity(&self, path: &Path) -> Result<Parent> {
        let Some(bytes) = pool_meta_native::read_optional(path, &self.publication_root).await? else {
            return Ok(Parent::Absent);
        };
        decode_parent(&bytes)
    }

    // The caller retains the metadata mutation lease through publication or
    // rollback. Repair and unconditioned bootstrap have no transport field.
    pub(super) async fn check_directory_checkpoint(
        &self,
        directory: &Path,
        info: &mut FileInfo,
        undo: Option<&DeleteOptions>,
    ) -> Result<()> {
        if !contains_key_str(&info.metadata, CONDITION) {
            return Ok(());
        }
        let parent = Parent::take(info)?;
        let current = self.checkpoint_identity(&directory.join(STORAGE_FORMAT_FILE)).await?;
        let matches = if let Some(opts) = undo {
            if !opts.undo_write || opts.undo_delete || current != Parent::Present(Identity::from_file_info(info)?) {
                return Err(DiskError::ConditionalDeleteConflict);
            }
            match (&parent, opts.old_data_dir) {
                (Parent::Absent, None) => true,
                (Parent::Present(_), Some(dir)) => {
                    let backup = directory.join(dir.to_string()).join(STORAGE_FORMAT_FILE_BACKUP);
                    self.checkpoint_identity(&backup).await? == parent
                }
                _ => false,
            }
        } else {
            current == parent
        };
        if !matches {
            return Err(DiskError::ConditionalDeleteConflict);
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::test::{ensure_test_volume, test_file_info};
    use super::*;

    fn info(etag: &str) -> FileInfo {
        let mut fi = test_file_info(OBJECT, Uuid::nil(), Some(Uuid::new_v4()), Some(Bytes::from_static(b"metadata")));
        fi.metadata.insert("etag".into(), etag.into());
        fi.set_inline_data();
        fi
    }

    fn next(etag: &str, parent: Option<&FileInfo>) -> FileInfo {
        let mut fi = info(etag);
        let error = parent.is_none().then_some(DiskError::FileNotFound);
        bind(std::slice::from_mut(&mut fi), &[parent.cloned().unwrap_or_default()], &[error]).expect("bind parent");
        fi
    }

    #[test]
    fn directory_checkpoint_scope_and_per_member_parent_evidence() {
        assert!(is_checkpoint(RUSTFS_META_BUCKET, OBJECT));
        assert!(!is_checkpoint("ordinary-bucket", OBJECT));
        assert!(!is_checkpoint(RUSTFS_META_BUCKET, "pool.bin"));
        assert!(!is_checkpoint(RUSTFS_META_BUCKET, "s3express/state.json.old"));
        let heads = [info("current"), info("lagging"), FileInfo::default(), FileInfo::default()];
        let mut writes = vec![info("next"); heads.len()];
        bind(
            &mut writes,
            &heads,
            &[None, None, Some(DiskError::FileNotFound), Some(DiskError::Timeout)],
        )
        .expect("bind distinct parents");
        for i in 0..2 {
            assert_eq!(Parent::take(&mut writes[i]).expect("known head"), Parent::observe(&heads[i], None));
            assert!(!contains_key_str(&writes[i].metadata, CONDITION));
        }
        assert_eq!(Parent::take(&mut writes[2]).expect("observed absence"), Parent::Absent);
        assert!(Parent::take(&mut writes[3]).is_err());
        assert!(bind(&mut writes, &heads, &[]).is_err());
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn directory_checkpoint_inline_guard_checks_exact_file_before_publication() {
        use std::os::unix::fs::{MetadataExt, symlink};
        let dir = tempfile::tempdir().expect("temporary disk");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("disk path")).expect("endpoint");
        let disk = LocalDisk::new(&endpoint, false).await.expect("local disk");
        ensure_test_volume(&disk, RUSTFS_META_BUCKET).await;
        ensure_test_volume(&disk, RUSTFS_META_TMP_BUCKET).await;
        let volume = disk.io_root().join(RUSTFS_META_BUCKET);
        let stage = disk.io_root().join(RUSTFS_META_TMP_BUCKET);
        let object = volume.join(OBJECT);
        let head = object.join(STORAGE_FORMAT_FILE);
        let previous = info("previous");
        let prepare = |parent: Option<&FileInfo>| {
            let mut fi = next("proposed", parent);
            let condition = InlineParent::take(&mut fi).expect("condition").expect("bound parent");
            assert!(!contains_key_str(&fi.metadata, CONDITION));
            condition.prepare(&stage, &object, &head, &volume, &disk.publication_root)
        };
        assert!(matches!(prepare(Some(&previous)), Err(DiskError::ConditionalDeleteConflict)));
        assert!(prepare(None).expect("absent parent").1.is_none());
        assert!(!object.exists());
        fs::create_dir_all(&object).await.expect("destination");
        let bytes = super::super::test::test_meta(previous.clone());
        fs::write(&head, &bytes).await.expect("parent");
        assert!(matches!(prepare(None), Err(DiskError::ConditionalDeleteConflict)));
        let (_, fixed) = prepare(Some(&previous)).expect("same parent");
        let fixed = fixed.expect("pinned head");
        assert_eq!(fixed.bytes.as_ref(), bytes.as_slice());
        assert_eq!(fixed.file.metadata().expect("descriptor").ino(), head.metadata().expect("path").ino());
        drop(fixed);
        fs::write(&head, b"corrupt").await.expect("corrupt head");
        assert!(prepare(Some(&previous)).is_err());
        let sparse = std::fs::File::create(&head).expect("sparse file");
        sparse
            .set_len(pool_meta_native::MAX_INVENTORY_BYTES as u64 + 1)
            .expect("exceed read cap");
        assert!(matches!(prepare(Some(&previous)), Err(DiskError::FileCorrupt)));
        drop(sparse);
        fs::remove_file(&head).await.expect("remove sparse fixture");
        fs::create_dir(&head).await.expect("not a file");
        assert!(matches!(prepare(None), Err(DiskError::FileCorrupt)));
        fs::remove_dir(&head).await.expect("remove directory");
        let adjacent = object.join("neighbor");
        fs::write(&adjacent, &bytes).await.expect("neighbor");
        symlink(&adjacent, &head).expect("substituted head");
        assert!(prepare(Some(&previous)).is_err());
        assert!(prepare(None).is_err());
        assert_eq!(fs::read(adjacent).await.expect("neighbor retained"), bytes);
    }

    #[tokio::test]
    async fn directory_checkpoint_late_rename_and_undo_cannot_replace_a_newer_head() {
        let dir = tempfile::tempdir().expect("temporary disk");
        let endpoint = Endpoint::try_from(dir.path().to_str().expect("disk path")).expect("endpoint");
        let disk = LocalDisk::new(&endpoint, false).await.expect("local disk");
        ensure_test_volume(&disk, RUSTFS_META_BUCKET).await;
        ensure_test_volume(&disk, RUSTFS_META_TMP_BUCKET).await;
        for stage in ["initial", "winner", "late"] {
            fs::create_dir_all(dir.path().join(RUSTFS_META_TMP_BUCKET).join(stage))
                .await
                .expect("staging directory");
        }
        let path = dir.path().join(RUSTFS_META_BUCKET).join(OBJECT).join(STORAGE_FORMAT_FILE);
        let first = next("first", None);
        disk.rename_data(RUSTFS_META_TMP_BUCKET, "initial", first.clone(), RUSTFS_META_BUCKET, OBJECT)
            .await
            .expect("initial CAS");
        let original = fs::read(&path).await.expect("original");
        let winner = next("winner", Some(&first));
        let result = disk
            .rename_data(RUSTFS_META_TMP_BUCKET, "winner", winner.clone(), RUSTFS_META_BUCKET, OBJECT)
            .await
            .expect("matching physical parent");
        let committed = fs::read(&path).await.expect("committed");
        let decoded = get_file_info(
            &committed,
            RUSTFS_META_BUCKET,
            OBJECT,
            "",
            FileInfoOpts {
                data: true,
                include_free_versions: false,
                include_part_checksums: true,
            },
        )
        .expect("decode disk head");
        assert_eq!(decoded.get_etag().as_deref(), Some("winner"));
        assert!(!contains_key_str(&decoded.metadata, CONDITION));

        for stale in [next("late", Some(&first)), next("second-initial", None)] {
            let err = disk
                .rename_data(RUSTFS_META_TMP_BUCKET, "late", stale, RUSTFS_META_BUCKET, OBJECT)
                .await
                .expect_err("late publication");
            assert!(matches!(err, DiskError::ConditionalDeleteConflict));
        }
        let rollback = |old_data_dir| DeleteOptions {
            undo_write: true,
            old_data_dir,
            ..Default::default()
        };
        let err = disk
            .undo_write_with_namespace_owner(RUSTFS_META_BUCKET, OBJECT, first, rollback(None), None)
            .await
            .expect_err("stale undo");
        assert!(matches!(err, DiskError::ConditionalDeleteConflict));
        assert_eq!(fs::read(&path).await.expect("winner retained"), committed);
        disk.undo_write_with_namespace_owner(RUSTFS_META_BUCKET, OBJECT, winner, rollback(result.rollback_data_dir), None)
            .await
            .expect("owned undo");
        assert_eq!(fs::read(&path).await.expect("original restored"), original);
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn directory_checkpoint_conditional_updates_cross_inline_storage_boundary() {
        use crate::object_api::{ObjectOptions, PutObjReader, WriteCompletion};
        use crate::storage_api_contracts::object::{HTTPPreconditions, ObjectIO as _};
        let (_dirs, store, _other) = crate::services::rebalance::test_two_pool_stores(None).await;
        let pool = &store.pools[0];
        let mut prior: Option<String> = None;
        for (byte, size) in [(1, 64), (2, 512 * 1024), (3, 32)] {
            let mut body = PutObjReader::from_vec(vec![byte; size]);
            let opts = ObjectOptions {
                http_preconditions: Some(HTTPPreconditions {
                    if_none_match: prior.is_none().then(|| "*".to_string()),
                    if_match: prior.take(),
                    ..Default::default()
                }),
                write_completion: WriteCompletion::TailDrained,
                ..Default::default()
            };
            let committed = pool
                .put_object(RUSTFS_META_BUCKET, OBJECT, &mut body, &opts)
                .await
                .expect("conditional update");
            assert!(!contains_key_str(&committed.user_defined, CONDITION));
            prior = Some(committed.etag.expect("checkpoint etag"));
            let mut stale = PutObjReader::from_vec(vec![42; 64]);
            assert!(pool.put_object(RUSTFS_META_BUCKET, OBJECT, &mut stale, &opts).await.is_err());
        }
    }
}
