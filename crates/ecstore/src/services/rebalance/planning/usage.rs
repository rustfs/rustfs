use crate::cache_value::metacache_set::{ListPathRawOptions, list_path_raw_with_outcome};
use crate::disk::{DiskAPI, error::DiskError};
use crate::error::{Error, Result};
use crate::set_disk::SetDisks;
use parking_lot::Mutex;
use rustfs_filemeta::{FileInfo, MetaCacheEntry, MetadataResolutionParams};
use std::sync::Arc;
use tokio_util::sync::CancellationToken;

fn version_usage_bytes(version: &FileInfo, width: usize) -> Result<u64> {
    // Restored versions still own local shards. Tier cleanup records and
    // delete markers only contribute metadata on this set.
    if version.deleted || version.tier_free_version() || version.is_remote() {
        return Ok(1024);
    }
    let ec = &version.erasure;
    if !version.has_valid_erasure_geometry() || ec.data_blocks.checked_add(ec.parity_blocks) != Some(width) {
        return Err(Error::FileCorrupt);
    }
    let size = u128::try_from(version.size).map_err(|_| Error::FileCorrupt)?;
    let physical = (size * width as u128).div_ceil(ec.data_blocks as u128);
    u64::try_from(physical + 4096).map_err(|_| Error::FileCorrupt)
}

pub(super) fn entry_usage_bytes(entry: &MetaCacheEntry, bucket: &str, width: usize) -> Result<u64> {
    if entry.is_dir() {
        return Ok(0);
    }
    let versions = entry.file_info_versions_with_free_versions(bucket)?;
    versions
        .versions
        .iter()
        .chain(&versions.free_versions)
        .try_fold(0_u64, |sum, version| {
            sum.checked_add(version_usage_bytes(version, width)?)
                .ok_or(Error::FileCorrupt)
        })
}

pub(super) async fn measure_set_usage(set: &SetDisks, buckets: &[String]) -> Result<u64> {
    if buckets.is_empty() {
        return Ok(0);
    }
    let (disks, _) = set.get_online_disks_with_healing(false).await;
    let mut total = 0_u64;
    for bucket in buckets {
        let options = ListPathRawOptions {
            disks: disks.iter().cloned().map(Some).collect(),
            bucket: bucket.clone(),
            ..Default::default()
        };
        let bytes = measure_bucket_usage(set.set_drive_count, options).await?;
        total = total.checked_add(bytes).ok_or(Error::FileCorrupt)?;
    }
    Ok(total)
}

async fn measure_bucket_usage(width: usize, options: ListPathRawOptions) -> Result<u64> {
    let quorum = width.div_ceil(2);
    if quorum == 0 || options.disks.len() < quorum {
        return Err(Error::ErasureReadQuorum);
    }
    let bucket = options.bucket.clone();
    let disks = options.disks.clone();
    let offline_slots = width.saturating_sub(disks.len());
    let resolver = MetadataResolutionParams {
        dir_quorum: quorum,
        obj_quorum: quorum,
        bucket: bucket.clone(),
        ..Default::default()
    };
    let cancel = CancellationToken::new();
    let total = Arc::new(Mutex::new(Ok(0_u64)));
    // The partial callback cannot return an error, and cancellation alone
    // can end the merged stream successfully. Retain the cause separately.
    let record = {
        let total = Arc::clone(&total);
        let cancel = cancel.clone();
        let bucket = bucket.clone();
        move |entry: Result<&MetaCacheEntry>| {
            let bytes = entry.and_then(|entry| entry_usage_bytes(entry, &bucket, width));
            let mut sum = total.lock();
            if let Ok(previous) = *sum {
                *sum = bytes.and_then(|size| previous.checked_add(size).ok_or(Error::FileCorrupt));
                if sum.is_err() {
                    cancel.cancel();
                }
            }
        }
    };
    let agreed = record.clone();
    let outcome = list_path_raw_with_outcome(
        cancel.clone(),
        ListPathRawOptions {
            recursive: true,
            incl_deleted: true,
            min_disks: quorum,
            skip_walkdir_total_timeout: true,
            agreed: Some(Box::new(move |entry| {
                agreed(Ok(&entry));
                Box::pin(async { Ok(()) })
            })),
            partial: Some(Box::new(move |entries, errs| {
                // A clean miss or a prefix directory cannot vote for an object.
                // Offline and failed readers could still hide enough copies.
                let object_hits = entries.as_ref().iter().flatten().filter(|entry| entry.is_object()).count();
                let unknown_slots = offline_slots + errs.iter().flatten().count();
                if object_hits >= quorum {
                    let object = entries.resolve(resolver.clone()).filter(MetaCacheEntry::is_object);
                    record(object.as_ref().ok_or(Error::ErasureReadQuorum));
                } else if object_hits + unknown_slots >= quorum {
                    record(Err(Error::ErasureReadQuorum));
                }
                Box::pin(async {})
            })),
            ..options
        },
    )
    .await;
    let bytes = total.lock().clone()?;
    if cancel.is_cancelled() {
        return Err(Error::OperationCanceled);
    }
    match outcome {
        Ok(outcome) if !outcome.limit_reached => Ok(bytes),
        Ok(_) => Err(Error::ErasureReadQuorum),
        Err(DiskError::VolumeNotFound | DiskError::FileNotFound) => {
            // An appended pool may lack this volume. Exclude a read quorum
            // on the remaining slots before counting it as empty.
            if bytes != 0 || disks.iter().flatten().count() <= width - quorum {
                return Err(Error::ErasureReadQuorum);
            }
            let probes = futures::future::join_all(disks.iter().flatten().map(|disk| disk.stat_volume(&bucket))).await;
            if probes
                .into_iter()
                .all(|probe| matches!(probe, Err(DiskError::VolumeNotFound)))
            {
                Ok(0)
            } else {
                Err(Error::ErasureReadQuorum)
            }
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache_value::metacache_set::TestReaderBehavior;
    use rustfs_filemeta::{FileMeta, TRANSITION_COMPLETE, metadata_keys};

    fn version(size: i64, data: usize, parity: usize) -> FileInfo {
        let mut version = FileInfo::new("object", data, parity);
        version.erasure.index = 1;
        version.mod_time = Some(time::OffsetDateTime::now_utc());
        version.size = size;
        version
    }

    fn listing(readers: Vec<TestReaderBehavior>) -> ListPathRawOptions {
        ListPathRawOptions {
            disks: vec![None; readers.len()],
            test_reader_behaviors: readers,
            bucket: "bucket".to_owned(),
            ..Default::default()
        }
    }

    fn object_entry(name: &str, info: FileInfo) -> MetaCacheEntry {
        let mut meta = FileMeta::new();
        meta.add_version(info).expect("create object version");
        MetaCacheEntry {
            name: name.to_owned(),
            metadata: meta.marshal_msg().expect("encode object metadata"),
            ..Default::default()
        }
    }

    #[tokio::test]
    async fn usage_walk_skips_subquorum_residue_and_counts_the_next_object() {
        use TestReaderBehavior::{Entries, Eof};

        let live = object_entry("live", version(10, 2, 2));
        let residue = object_entry("deleting", version(10, 2, 2));
        let readers = vec![Entries(vec![residue, live.clone()]), Entries(vec![live]), Eof, Eof];
        assert_eq!(measure_bucket_usage(4, listing(readers)).await, Ok(4096 + 20));
    }

    #[tokio::test]
    async fn usage_walk_keeps_prefix_and_directory_marker_votes_separate() {
        use TestReaderBehavior::Entries;

        let prefix = Entries(vec![MetaCacheEntry {
            name: "dir/".to_owned(),
            ..Default::default()
        }]);
        let marker = Entries(vec![object_entry("dir/", version(10, 2, 2))]);
        let residue = vec![marker.clone(), prefix.clone(), prefix.clone(), prefix.clone()];
        assert_eq!(measure_bucket_usage(4, listing(residue)).await, Ok(0));
        let readable = vec![prefix.clone(), marker.clone(), prefix.clone(), marker];
        assert_eq!(measure_bucket_usage(4, listing(readable)).await, Ok(4096 + 20));

        let corrupt = Entries(vec![MetaCacheEntry {
            name: "dir/".to_owned(),
            metadata: b"corrupt".to_vec(),
            ..Default::default()
        }]);
        let unresolved = vec![prefix.clone(), corrupt.clone(), prefix, corrupt];
        assert_eq!(measure_bucket_usage(4, listing(unresolved)).await, Err(Error::ErasureReadQuorum));
    }

    #[tokio::test]
    async fn usage_walk_rejects_possible_object_quorum_on_offline_or_failed_readers() {
        use TestReaderBehavior::{Entries, Eof, ProducerError};

        let hit = Entries(vec![object_entry("object", version(10, 2, 2))]);
        let failed = ProducerError(DiskError::Timeout);
        for readers in [vec![hit.clone(), Eof, Eof], vec![hit, Eof, Eof, failed.clone()]] {
            assert_eq!(measure_bucket_usage(4, listing(readers)).await, Err(Error::ErasureReadQuorum));
        }

        // One missing drive alone cannot supply the two additional votes.
        let hit = Entries(vec![object_entry("object", version(10, 3, 3))]);
        let residue = vec![hit.clone(), Eof, Eof, Eof, Eof];
        assert_eq!(measure_bucket_usage(6, listing(residue)).await, Ok(0));
        let inconclusive = vec![hit, Eof, Eof, Eof, failed];
        assert_eq!(measure_bucket_usage(6, listing(inconclusive)).await, Err(Error::ErasureReadQuorum));
    }

    #[test]
    fn usage_follows_each_versions_erasure_and_local_residency() {
        let mut object = version(10, 3, 1);
        assert_eq!(version_usage_bytes(&object, 4).expect("reduced redundancy"), 4096 + 14);
        assert_eq!(version_usage_bytes(&version(10, 2, 2), 4).expect("standard"), 4096 + 20);
        object.transition_status = TRANSITION_COMPLETE.to_owned();
        assert_eq!(version_usage_bytes(&object, 4).expect("tiered"), 1024);
        object.metadata.insert(
            metadata_keys::RESTORE.to_owned(),
            r#"ongoing-request="false", expiry-date="9999-01-01T00:00:00Z""#.to_owned(),
        );
        assert_eq!(version_usage_bytes(&object, 4).expect("restored"), 4096 + 14);
        object.deleted = true;
        assert_eq!(version_usage_bytes(&object, 4).expect("delete marker"), 1024);
    }

    #[test]
    fn usage_rejects_invalid_sizes_and_geometry() {
        for object in [version(-1, 2, 2), version(i64::MAX, 2, 2), version(1, 2, 1)] {
            assert_eq!(version_usage_bytes(&object, 4), Err(Error::FileCorrupt));
        }
    }

    #[tokio::test]
    async fn usage_walk_includes_the_object_after_the_old_sample_limit() {
        let metadata = object_entry("object", version(1, 1, 0)).metadata;
        let entries = (0..50_001)
            .map(|i| MetaCacheEntry {
                name: format!("object-{i:05}"),
                metadata: metadata.clone(),
                ..Default::default()
            })
            .collect();
        let bytes = measure_bucket_usage(1, listing(vec![TestReaderBehavior::Entries(entries)]))
            .await
            .expect("walk must reach EOF");
        assert_eq!(bytes, 50_001 * 4097);
    }

    #[tokio::test]
    async fn usage_walk_rejects_unreadable_and_truncated_listings() {
        let invalid = MetaCacheEntry {
            name: "object".to_owned(),
            metadata: b"corrupt".to_vec(),
            ..Default::default()
        };
        let options = listing(vec![TestReaderBehavior::Entries(vec![invalid.clone()])]);
        assert!(measure_bucket_usage(1, options).await.is_err());
        let options = listing(vec![TestReaderBehavior::Entries(vec![invalid]), TestReaderBehavior::Eof]);
        assert_eq!(measure_bucket_usage(3, options).await, Err(Error::ErasureReadQuorum));
        let options = listing(vec![TestReaderBehavior::LimitReached(vec![])]);
        let error = measure_bucket_usage(1, options).await.expect_err("missing scan boundary");
        assert!(
            error
                .to_string()
                .contains("bounded listing reader ended without a scan boundary")
        );

        // A readable prefix still cannot establish the usage of the entire set.
        let first = object_entry("object", version(1, 1, 0));
        let options = listing(vec![TestReaderBehavior::LimitReached(vec![first])]);
        assert_eq!(measure_bucket_usage(1, options).await, Err(Error::ErasureReadQuorum));
    }
}
