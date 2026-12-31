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
    Bytes, DATA_MOVEMENT_MULTIPART_PREFIX, DiskError, DiskStore, FileInfo, HashMap, HashSet, LOG_COMPONENT_ECSTORE,
    LOG_SUBSYSTEM_SET_DISK, OBJECT_OP_IGNORED_ERRS, ObjProps, OffsetDateTime, SLASH_SEPARATOR, SetDisks, Sha256,
    TRANSITION_COMPLETE, Uuid, debug, disk, error, file_info_is_valid_for_metadata, hex, warn,
};
use crate::disk::DiskAPI;
#[cfg(test)]
use crate::disk::DiskOption;
#[cfg(test)]
use crate::disk::endpoint::Endpoint;
use crate::disk::error_reduce::read_quorum_successes;
#[cfg(test)]
use crate::disk::new_disk;
use crate::layout::disks_layout::MAX_ERASURE_SET_DRIVE_COUNT;
use rustfs_filemeta::metadata_keys;
use rustfs_utils::http;
use sha2::Digest;
use smallvec::SmallVec;

const MAX_INCOMPLETE_OVERWRITE_ROLLBACK_STEPS: usize = 4;
const EVENT_METADATA_QUORUM: &str = "metadata_quorum";

pub(super) struct MetadataQuorum {
    pub(super) read_quorum: i32,
    pub(super) write_quorum: i32,
    successful_replies: usize,
}

impl MetadataQuorum {
    pub(super) fn require_quorum(&self, required: usize, quorum_error: DiskError) -> disk::error::Result<()> {
        // The initial vote established successful replies as the winner.
        // Applying the operation's threshold needs only their count.
        if self.successful_replies < required {
            return Err(quorum_error);
        }
        Ok(())
    }
}

pub(super) enum MetadataQuorumFailure {
    Absent(DiskError),
    DiskReplies(DiskError),
    Parity {
        error: DiskError,
        healthy_replies: usize,
        expected_data_quorum: usize,
    },
}

impl MetadataQuorumFailure {
    /// Report the final decision after any read-side peer recovery.
    pub(super) fn into_logged_error(self, parts_metadata: &[FileInfo], errs: &[Option<DiskError>]) -> DiskError {
        match self {
            Self::Absent(error) => error,
            Self::DiskReplies(error) => {
                let (bucket, object, version_id) = SetDisks::quorum_metadata_identity(parts_metadata);
                debug!(
                    bucket,
                    object,
                    version_id = ?version_id,
                    error = ?error,
                    ?errs,
                    "object_quorum_from_meta: read quorum failed"
                );
                error
            }
            Self::Parity {
                error,
                healthy_replies,
                expected_data_quorum,
            } => {
                let (bucket, object, version_id) = SetDisks::quorum_metadata_identity(parts_metadata);
                match &error {
                    DiskError::MetadataGenerationSplit => error!(
                        event = EVENT_METADATA_QUORUM,
                        component = LOG_COMPONENT_ECSTORE,
                        subsystem = LOG_SUBSYSTEM_SET_DISK,
                        result = "metadata_generation_split",
                        bucket,
                        object,
                        healthy_replies,
                        "Live object metadata and null delete markers disagree"
                    ),
                    DiskError::FileCorrupt => error!(
                        bucket,
                        object,
                        version_id = ?version_id,
                        healthy_replies,
                        ?errs,
                        "object_quorum_from_meta: irreconcilable parity across healthy replies (corrupt metadata)"
                    ),
                    _ if healthy_replies < expected_data_quorum => debug!(
                        bucket,
                        object,
                        version_id = ?version_id,
                        healthy_replies,
                        expected_data_quorum,
                        ?errs,
                        "object_quorum_from_meta: sub-quorum metadata replies (parity_blocks < 0)"
                    ),
                    _ => warn!(
                        bucket,
                        object,
                        version_id = ?version_id,
                        healthy_replies,
                        expected_data_quorum,
                        ?errs,
                        "object_quorum_from_meta: parity_blocks < 0"
                    ),
                }
                error
            }
        }
    }
}

pub(super) struct IncompleteOverwriteSlotRollback {
    pub(super) slot_index: usize,
    pub(super) rollback_dir: Uuid,
    pub(super) undo_file_info: FileInfo,
    pub(super) proof: disk::OverwriteRollbackProof,
}

pub(super) struct IncompleteOverwriteResolution {
    pub(super) online_disks: Vec<Option<DiskStore>>,
    pub(super) fi: FileInfo,
    pub(super) parts_metadata: Vec<FileInfo>,
    pub(super) rollbacks: Vec<IncompleteOverwriteSlotRollback>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum SubWriteQuorumOverwriteEvidence {
    None,
    Witnessed,
    UnwitnessedBackup,
}

#[derive(Clone, Copy)]
struct FileInfoIdentityGroup {
    key: FileInfoQuorumKey,
    count: usize,
    mod_time: Option<OffsetDateTime>,
}

/// Metadata identity used when selecting a quorum member.  The historical
/// content hash remains unchanged for compatibility with diagnostics and
/// external callers; this second digest prevents two objects with the same
/// metadata but different decode geometry from sharing a quorum.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
struct FileInfoQuorumKey {
    content_hash: [u8; 32],
    decode_layout_hash: [u8; 32],
}

/// What proves that an erasure set holds no version of a key.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum KeyAbsence {
    /// Every drive answers that it has none.
    EveryDrive,
    /// No drive has any, and fewer than half cannot answer. A committed
    /// version is on at least half of the drives, so one of the others would
    /// hold it.
    Quorum,
}

impl SetDisks {
    /// Read one key's complete version stack without enumerating its parent.
    pub(crate) async fn read_object_version_history(
        &self,
        bucket: &str,
        object: &str,
        absence: KeyAbsence,
    ) -> disk::error::Result<Option<rustfs_filemeta::MetaCacheEntry>> {
        let disks = self.get_disks_internal().await;
        if disks.len() != self.set_drive_count || disks.is_empty() {
            return Err(DiskError::ErasureReadQuorum);
        }
        let disk_object = rustfs_utils::path::encode_dir_object(object);
        let (mut raw, mut errors) = Self::read_all_raw_file_info(&disks, bucket, &disk_object, false).await;
        for (metadata, error) in raw.iter_mut().zip(&mut errors) {
            if metadata.as_ref().is_some_and(|metadata| metadata.buf.is_empty()) {
                *metadata = None;
                *error = Some(DiskError::FileCorrupt);
            }
        }
        // An unavailable disk is not evidence that a version group is absent.
        // Unlike a walk, an exact read must also decide the all-missing case.
        if raw.iter().all(Option::is_none) {
            let unanswered = errors
                .iter()
                .filter(|error| {
                    !matches!(
                        error,
                        Some(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
                    )
                })
                .count();
            let absent = match absence {
                KeyAbsence::EveryDrive => unanswered == 0,
                KeyAbsence::Quorum => unanswered < self.set_drive_count.div_ceil(2),
            };
            return if absent { Ok(None) } else { Err(DiskError::ErasureReadQuorum) };
        }
        let entries = rustfs_filemeta::MetaCacheEntries(
            raw.into_iter()
                .map(|raw| {
                    raw.map(|raw| rustfs_filemeta::MetaCacheEntry {
                        name: object.to_owned(),
                        metadata: raw.buf,
                        cached: None,
                        reusable: false,
                    })
                })
                .collect(),
        );
        // Reuse the listing's per-version authority, including the object's
        // actual erasure layout. Never turn unreadable/stale metadata into a
        // singleton made from the preceding write's ObjectInfo.
        Self::resolve_listed_versions(bucket, entries, &errors, self.set_drive_count, self.default_parity_count)?
            .map(Some)
            .ok_or(DiskError::ErasureReadQuorum)
    }

    /// Resolve each listed version using the same metadata authority as an exact read.
    pub(crate) fn resolve_listed_versions(
        bucket: &str,
        entries: rustfs_filemeta::MetaCacheEntries,
        read_errors: &[Option<DiskError>],
        disk_count: usize,
        default_parity: usize,
    ) -> disk::error::Result<Option<rustfs_filemeta::MetaCacheEntry>> {
        use rustfs_filemeta::{FileMeta, MetaCacheEntry};

        if disk_count == 0 || entries.0.len() > disk_count || entries.0.len() != read_errors.len() {
            return Err(DiskError::ErasureReadQuorum);
        }
        let Some(first) = entries.0.iter().flatten().next() else {
            return Ok(None);
        };
        let name = first.name.clone();
        if first.is_dir() {
            let quorum = if default_parity == 0 {
                disk_count
            } else {
                disk_count.div_ceil(2)
            };
            let matches = entries
                .0
                .iter()
                .flatten()
                .filter(|entry| entry.is_dir() && entry.name == name)
                .count();
            return Ok((matches >= quorum).then(|| first.clone()));
        }

        let mut versions = HashMap::<Option<Uuid>, Vec<FileInfo>>::new();
        let mut missing = vec![Some(DiskError::DiskNotFound); disk_count];
        for (slot, (entry, error)) in entries.0.into_iter().zip(read_errors).enumerate() {
            missing[slot] = error.clone().or(Some(DiskError::FileVersionNotFound));
            let Some(entry) = entry else { continue };
            if error.is_some() {
                continue;
            }
            if entry.is_dir() || entry.name != name {
                missing[slot] = Some(DiskError::FileCorrupt);
                continue;
            }
            let decoded = match entry.file_info_versions_with_free_versions(bucket) {
                Ok(decoded) => decoded,
                Err(error) => {
                    missing[slot] = Some(error.into());
                    continue;
                }
            };
            let decoded = decoded.versions.into_iter().chain(decoded.free_versions).collect::<Vec<_>>();
            let mut seen = HashSet::new();
            if decoded
                .iter()
                .any(|info| !file_info_is_valid_for_metadata(info) || !seen.insert(info.version_id))
            {
                missing[slot] = Some(DiskError::FileCorrupt);
                continue;
            }
            for info in decoded {
                let version_id = info.version_id;
                versions
                    .entry(version_id)
                    .or_insert_with(|| vec![FileInfo::default(); disk_count])[slot] = info;
            }
        }
        let complete = missing.iter().all(|error| {
            matches!(
                error,
                Some(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
            )
        });
        let mut metadata = FileMeta::new();
        for (version_id, parts) in versions {
            let errors = parts
                .iter()
                .zip(&missing)
                .map(|(info, error)| {
                    if file_info_is_valid_for_metadata(info) {
                        None
                    } else {
                        error.clone()
                    }
                })
                .collect::<Vec<_>>();
            let (read_quorum, write_quorum) = match Self::object_quorum_from_meta(&parts, &errors, default_parity) {
                Ok((read, write)) => (
                    usize::try_from(read).map_err(|_| DiskError::FileCorrupt)?,
                    usize::try_from(write).map_err(|_| DiskError::FileCorrupt)?,
                ),
                Err(DiskError::FileNotFound | DiskError::FileVersionNotFound) if complete => continue,
                Err(DiskError::FileNotFound | DiskError::FileVersionNotFound) => return Err(DiskError::ErasureReadQuorum),
                Err(DiskError::ErasureReadQuorum) if complete => continue,
                Err(error) => return Err(error),
            };
            let selected = if crate::bucket::utils::is_meta_bucketname(bucket) && version_id.is_none() {
                // A null-version system record must carry the same commit proof
                // as GET. Listing only needs the selected metadata, so no disk
                // handles are retained from the shared read selector.
                Self::select_committed_fileinfo(&vec![None; disk_count], &parts, &errors, "", read_quorum, write_quorum)?.1
            } else {
                let mod_time = Self::common_time(&Self::list_object_modtimes(&parts, &errors), read_quorum);
                Self::pick_valid_fileinfo(&parts, mod_time, None, read_quorum)?
            };
            metadata.add_version(selected)?;
        }
        if metadata.versions.is_empty() {
            // With no decodable version, the per-version quorum loop cannot
            // reject corrupt or unavailable replicas. Only complete, readable
            // evidence may establish that this key has no authoritative version.
            return if complete {
                Ok(None)
            } else {
                Err(DiskError::ErasureReadQuorum)
            };
        }
        Ok(Some(MetaCacheEntry {
            name,
            metadata: metadata.marshal_msg()?,
            cached: Some(metadata),
            reusable: false,
        }))
    }

    pub(super) fn all_not_found_metadata(errs: &[Option<DiskError>]) -> bool {
        !errs.is_empty()
            && errs.iter().all(|err| match err {
                Some(err) => {
                    matches!(
                        err,
                        DiskError::FileNotFound
                            | DiskError::FileVersionNotFound
                            | DiskError::VolumeNotFound
                            | DiskError::DiskNotFound
                    ) || OBJECT_OP_IGNORED_ERRS.contains(err)
                }
                None => false,
            })
            && errs.iter().any(|err| {
                matches!(
                    err,
                    Some(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
                )
            })
    }

    pub(super) fn reduce_common_data_dir(data_dirs: &[Option<Uuid>], write_quorum: usize) -> Option<Uuid> {
        let mut votes = data_dirs.iter().flatten().copied();
        let first = votes.next()?;
        // A strict majority of all slots cannot be tied by any remaining vote.
        let decisive = write_quorum.max(data_dirs.len() / 2 + 1);
        let mut first_count = 1;
        let dissent = loop {
            if first_count >= decisive {
                return Some(first);
            }
            match votes.next() {
                Some(vote) if vote == first => first_count += 1,
                Some(vote) => break vote,
                None => return (first_count >= write_quorum).then_some(first),
            }
        };
        Self::reduce_write_quorum_after_dissent(first, first_count, dissent, votes, write_quorum)
    }

    pub(super) fn reduce_write_quorum_after_dissent<T: Copy + Eq + std::hash::Hash>(
        first: T,
        first_count: usize,
        dissent: T,
        observations: impl Iterator<Item = T>,
        write_quorum: usize,
    ) -> Option<T> {
        let mut counts = HashMap::from([(first, first_count), (dissent, 1)]);
        for observation in observations {
            *counts.entry(observation).or_insert(0) += 1;
        }

        let mut max = 0;
        let mut winner = None;
        for (observation, count) in counts {
            if count > max {
                max = count;
                winner = Some(observation);
            }
        }

        if max >= write_quorum { winner } else { None }
    }

    pub(super) fn get_upload_id_dir(bucket: &str, object: &str, upload_id: &str) -> String {
        let decoded = base64_simd::URL_SAFE_NO_PAD.decode_to_vec(upload_id.as_bytes());
        let upload_uuid = match decoded.as_deref() {
            Ok(bytes) => match std::str::from_utf8(bytes) {
                Ok(s) => s.split_once('.').map_or(upload_id, |(_, rhs)| rhs),
                Err(_) => upload_id,
            },
            Err(_) => "",
        };

        let sha_dir = Self::get_multipart_sha_dir(bucket, object);
        let mut out = String::with_capacity(sha_dir.len() + 1 + upload_uuid.len());
        out.push_str(&sha_dir);
        out.push('/');
        out.push_str(upload_uuid);
        out
    }

    pub(super) fn get_multipart_upload_dir(bucket: &str, object: &str, upload_id: &str, data_movement: bool) -> String {
        let upload_dir = Self::get_upload_id_dir(bucket, object, upload_id);
        if data_movement {
            format!("{DATA_MOVEMENT_MULTIPART_PREFIX}/{upload_dir}")
        } else {
            upload_dir
        }
    }

    pub(super) fn get_multipart_sha_dir(bucket: &str, object: &str) -> String {
        let mut hasher = Sha256::new();
        hasher.update(bucket.as_bytes());
        hasher.update(b"/");
        hasher.update(object.as_bytes());
        hex(hasher.finalize())
    }

    pub(super) fn common_parity(parities: &[i32], default_parity_count: i32) -> i32 {
        let n = parities.len() as i32;
        let mut valid_parities = parities.iter().copied().filter(|&p| p != -1);
        let Some(first_parity) = valid_parities.next() else {
            return -1;
        };
        let read_quorum = |parity| {
            if default_parity_count > 0 && parity == 0 {
                // A delete marker needs a majority even when its parity is zero.
                n / 2 + 1
            } else {
                n - parity
            }
        };
        let mut same_count = 1i32;
        if valid_parities.all(|p| {
            same_count += 1;
            p == first_parity
        }) {
            return if same_count >= read_quorum(first_parity) {
                first_parity
            } else {
                -1
            };
        }

        // The first mismatch is included in same_count but cannot vote for first_parity.
        let first_count = same_count - 1;
        if first_count > n / 2 && first_count >= read_quorum(first_parity) {
            return first_parity;
        }

        if parities.len() <= MAX_ERASURE_SET_DRIVE_COUNT {
            let mut counts = [0; MAX_ERASURE_SET_DRIVE_COUNT / 2 + 1];
            let supported_counts = &mut counts[..=parities.len() / 2];
            let in_range = parities.iter().copied().filter(|&parity| parity != -1).all(|parity| {
                if let Ok(index) = usize::try_from(parity)
                    && let Some(count) = supported_counts.get_mut(index)
                {
                    *count += 1;
                    true
                } else {
                    false
                }
            });
            if in_range {
                // At most one parity up to n/2 can meet its read quorum: the
                // quorums for any two distinct values add up to more than n.
                return (0..=n / 2)
                    .zip(supported_counts.iter().copied())
                    .find_map(|(parity, count)| (count >= read_quorum(parity)).then_some(parity))
                    .unwrap_or(-1);
            }
        }

        let mut occ_map: HashMap<i32, i32> = HashMap::new();
        for &p in parities {
            *occ_map.entry(p).or_insert(0) += 1;
        }

        let mut max_occ = 0;
        let mut cparity = 0;
        for (&parity, &occ) in &occ_map {
            if parity == -1 {
                // Ignore non defined parity
                continue;
            }

            if occ < read_quorum(parity) {
                // Ignore this parity since we don't have enough shards for read quorum
                continue;
            }

            if occ > max_occ {
                max_occ = occ;
                cparity = parity;
            }
        }

        if max_occ == 0 {
            // Did not find anything useful
            return -1;
        }
        cparity
    }

    pub(super) fn list_object_modtimes(
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
    ) -> SmallVec<Option<OffsetDateTime>, MAX_ERASURE_SET_DRIVE_COUNT> {
        let mut times = SmallVec::with_capacity(parts_metadata.len());
        times.extend(
            parts_metadata
                .iter()
                .enumerate()
                .map(|(i, metadata)| if errs[i].is_none() { metadata.mod_time } else { None }),
        );
        times
    }

    pub(super) fn common_time(times: &[Option<OffsetDateTime>], quorum: usize) -> Option<OffsetDateTime> {
        let (time, count) = Self::common_time_and_occurrence(times);
        if count >= quorum { time } else { None }
    }

    pub(super) fn common_time_and_occurrence(times: &[Option<OffsetDateTime>]) -> (Option<OffsetDateTime>, usize) {
        let mut valid_times = times.iter().flatten().copied();
        let Some(first_time) = valid_times.next() else {
            return (None, 0);
        };
        let mut count = 1usize;
        if valid_times.by_ref().all(|t| {
            count += 1;
            t == first_time
        }) {
            return ((first_time.unix_timestamp_nanos() != 0).then_some(first_time), count);
        }

        // The first mismatch consumed one slot without voting for first_time.
        let first_count = count - 1;
        if first_count > times.len() / 2 {
            let count = first_count + valid_times.filter(|time| *time == first_time).count();
            let nanos = first_time.unix_timestamp_nanos();
            let winner = (nanos != 0)
                .then(|| OffsetDateTime::from_unix_timestamp_nanos(nanos).ok())
                .flatten();
            return (winner, count);
        }

        let (latest, maxima) = if times.len() <= MAX_ERASURE_SET_DRIVE_COUNT {
            let mut votes: SmallVec<(i128, usize), MAX_ERASURE_SET_DRIVE_COUNT> = SmallVec::new();
            for time in times.iter().flatten() {
                let nanos = time.unix_timestamp_nanos();
                if let Some((_, count)) = votes.iter_mut().find(|(value, _)| *value == nanos) {
                    *count += 1;
                } else {
                    votes.push((nanos, 1));
                }
            }
            votes.into_iter().max_by_key(|&(nanos, count)| (count, nanos))
        } else {
            let mut votes = HashMap::new();
            for time in times.iter().flatten() {
                *votes.entry(time.unix_timestamp_nanos()).or_insert(0) += 1;
            }
            votes.into_iter().max_by_key(|&(nanos, count)| (count, nanos))
        }
        .unwrap_or_default();

        if latest == 0 {
            return (None, maxima);
        }

        if let Ok(time) = OffsetDateTime::from_unix_timestamp_nanos(latest) {
            (Some(time), maxima)
        } else {
            (None, maxima)
        }
    }

    pub(super) fn common_etag<'a>(etags: &[Option<&'a str>], quorum: usize) -> Option<&'a str> {
        let (etag, count) = Self::common_etags(etags);
        if count >= quorum { etag } else { None }
    }

    pub(super) fn common_etags<'a>(etags: &[Option<&'a str>]) -> (Option<&'a str>, usize) {
        let mut votes = etags.iter().flatten().copied();
        let Some(first) = votes.next() else {
            return (None, 0);
        };
        let (first_count, dissent) =
            match votes.try_fold(1, |count, etag| if etag == first { Ok(count + 1) } else { Err((count, etag)) }) {
                Ok(count) => return (Some(first), count),
                Err(prefix) => prefix,
            };

        if first_count > etags.len() / 2 {
            return (Some(first), first_count + votes.filter(|etag| *etag == first).count());
        }

        let mut etags_map = HashMap::from([(first, first_count), (dissent, 1)]);
        for etag in votes {
            *etags_map.entry(etag).or_insert(0) += 1;
        }

        let mut maxima = 0; // Counter for remembering max occurrence of elements.
        let mut latest = None;

        for (&etag, &count) in &etags_map {
            if count < maxima {
                continue;
            }

            // We are at or above maxima
            if count > maxima {
                maxima = count;
                latest = Some(etag);
            }
        }

        (latest, maxima)
    }

    pub(super) fn list_object_etags<'a>(
        parts_metadata: &'a [FileInfo],
        errs: &[Option<DiskError>],
    ) -> SmallVec<Option<&'a str>, MAX_ERASURE_SET_DRIVE_COUNT> {
        parts_metadata
            .iter()
            .enumerate()
            .map(|(i, metadata)| {
                if errs[i].is_some() {
                    None
                } else {
                    metadata.metadata.get("etag").map(String::as_str)
                }
            })
            .collect()
    }

    pub(super) fn list_object_parities(
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
    ) -> SmallVec<i32, MAX_ERASURE_SET_DRIVE_COUNT> {
        let total_shards = parts_metadata.len();
        let total_shards_i32 = i32::try_from(total_shards).unwrap_or(i32::MAX);
        let half = total_shards_i32 / 2;
        let mut parities = SmallVec::with_capacity(total_shards);
        parities.resize(total_shards, -1);

        for (index, metadata) in parts_metadata.iter().enumerate() {
            if errs[index].is_some() {
                parities[index] = -1;
                continue;
            }

            if !file_info_is_valid_for_metadata(metadata) {
                parities[index] = -1;
                continue;
            }

            // A parity count outside [0, total_shards] cannot describe a real
            // layout on this set: it comes from corrupt or foreign metadata
            // (e.g. stray leftovers, rustfs#5801). Treat the entry as invalid
            // instead of clamping to i32::MAX, which would poison
            // `common_parity`'s occurrence counting.
            let erasure_parity = i32::try_from(metadata.erasure.parity_blocks).unwrap_or(-1);
            let erasure_parity = if (0..=total_shards_i32).contains(&erasure_parity) {
                erasure_parity
            } else {
                -1
            };
            if metadata.is_canonical_delete_marker() || metadata.size == 0 {
                parities[index] = half;
            } else if erasure_parity < 0 {
                parities[index] = -1;
            } else if metadata.transition_status == TRANSITION_COMPLETE {
                let majority_metadata_parity = total_shards_i32 - (half + 1);
                parities[index] = majority_metadata_parity.max(erasure_parity);
            } else {
                parities[index] = erasure_parity;
            }
        }
        parities
    }

    // The parity vote treats canonical markers as half-set layouts. Classify
    // that mismatch only when all other evidence is a clean miss or a valid
    // live null-version layout with one common parity.
    fn has_null_generation_split(parts: &[FileInfo], errs: &[Option<DiskError>], parities: &[i32]) -> bool {
        let mut marker_parity = None;
        let mut live_parity = None;
        for ((info, err), &parity) in parts.iter().zip(errs).zip(parities) {
            match err {
                Some(DiskError::FileNotFound | DiskError::FileVersionNotFound) => continue,
                Some(_) => return false,
                None => {}
            }
            if parity < 0 || info.version_id.is_some_and(|id| !id.is_nil()) {
                return false;
            }
            if info.is_canonical_delete_marker() {
                marker_parity = Some(parity);
            } else if info.deleted
                || info.size <= 0
                || !info.transition_status.is_empty()
                || info.erasure.data_blocks.checked_add(info.erasure.parity_blocks) != Some(parts.len())
                || live_parity.is_some_and(|previous| previous != parity)
            {
                return false;
            } else {
                live_parity = Some(parity);
            }
        }
        matches!((live_parity, marker_parity), (Some(live), Some(marker)) if live != marker)
    }

    /// Identity carried by the first usable metadata reply. Quorum failures
    /// log it so a 503 can be correlated with the object that caused it.
    fn quorum_metadata_identity(parts_metadata: &[FileInfo]) -> (&str, &str, Option<Uuid>) {
        parts_metadata
            .iter()
            .find(|info| !info.name.is_empty())
            .or_else(|| parts_metadata.first())
            .map(|info| (info.volume.as_str(), info.name.as_str(), info.version_id))
            .unwrap_or(("", "", None))
    }

    #[tracing::instrument(level = "debug", skip(parts_metadata))]
    pub(super) fn object_quorum_from_meta(
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        default_parity_count: usize,
    ) -> disk::error::Result<(i32, i32)> {
        Self::evaluate_object_quorum(parts_metadata, errs, default_parity_count)
            .map(|quorum| (quorum.read_quorum, quorum.write_quorum))
            .map_err(|failure| failure.into_logged_error(parts_metadata, errs))
    }

    pub(super) fn evaluate_object_quorum(
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        default_parity_count: usize,
    ) -> std::result::Result<MetadataQuorum, MetadataQuorumFailure> {
        if Self::all_not_found_metadata(errs) {
            // Preserve explicit-version absence from the disk replies before
            // the object/API error boundary assigns the S3 error code.
            let error = if errs.iter().any(|err| matches!(err, Some(DiskError::FileVersionNotFound))) {
                DiskError::FileVersionNotFound
            } else {
                DiskError::FileNotFound
            };
            return Err(MetadataQuorumFailure::Absent(error));
        }

        let expected_rquorum = if default_parity_count == 0 {
            parts_metadata.len()
        } else {
            parts_metadata.len() / 2
        };

        let successful_replies =
            read_quorum_successes(errs, OBJECT_OP_IGNORED_ERRS, expected_rquorum).map_err(MetadataQuorumFailure::DiskReplies)?;

        if default_parity_count == 0 {
            return Ok(MetadataQuorum {
                read_quorum: parts_metadata.len() as i32,
                write_quorum: parts_metadata.len() as i32,
                successful_replies,
            });
        }

        let parities = Self::list_object_parities(parts_metadata, errs);

        let parity_blocks = Self::common_parity(&parities, default_parity_count as i32);

        if parity_blocks < 0 {
            // A consistent layout can require more replies than the initial
            // half-set probe. Reaching that probe alone is not corruption;
            // only invalid or conflicting healthy replies establish that.
            let healthy_replies = successful_replies;
            let consistent_parity = parities
                .iter()
                .find(|&&parity| parity >= 0)
                .filter(|&&parity| parities.iter().filter(|&&candidate| candidate == parity).count() == healthy_replies);
            let error = if healthy_replies >= expected_rquorum && consistent_parity.is_none() {
                if Self::has_null_generation_split(parts_metadata, errs, &parities) {
                    DiskError::MetadataGenerationSplit
                } else {
                    DiskError::FileCorrupt
                }
            } else {
                DiskError::ErasureReadQuorum
            };
            return Err(MetadataQuorumFailure::Parity {
                error,
                healthy_replies,
                expected_data_quorum: parts_metadata.len().saturating_sub(default_parity_count),
            });
        }

        let data_blocks = parts_metadata.len() as i32 - parity_blocks;
        let write_quorum = if data_blocks == parity_blocks {
            data_blocks + 1
        } else {
            data_blocks
        };

        Ok(MetadataQuorum {
            read_quorum: data_blocks,
            write_quorum,
            successful_replies,
        })
    }

    #[tracing::instrument(level = "debug", skip(disks, parts_metadata))]
    pub(super) fn list_online_disks<'a>(
        disks: &[Option<DiskStore>],
        parts_metadata: &'a [FileInfo],
        errs: &[Option<DiskError>],
        quorum: usize,
    ) -> (Vec<Option<DiskStore>>, Option<OffsetDateTime>, Option<&'a str>) {
        let mod_times = Self::list_object_modtimes(parts_metadata, errs);

        let mod_time = Self::common_time(&mod_times, quorum);

        if mod_time.is_none() {
            let etags = Self::list_object_etags(parts_metadata, errs);
            let etag_op = Self::common_etag(&etags, quorum);
            if let Some(etag) = etag_op {
                let mut new_disk = vec![None; disks.len()];
                for (i, etag_item) in etags.iter().enumerate() {
                    if let Some(etag_item) = etag_item
                        && etag_item == &etag
                        && file_info_is_valid_for_metadata(&parts_metadata[i])
                    {
                        new_disk[i].clone_from(&disks[i]);
                    }
                }

                return (new_disk, None, Some(etag));
            }
        }

        let mut new_disk = vec![None; disks.len()];

        for (i, &t) in mod_times.iter().enumerate() {
            if mod_time == t && file_info_is_valid_for_metadata(&parts_metadata[i]) {
                new_disk[i].clone_from(&disks[i]);
            }
        }

        (new_disk, mod_time, None)
    }

    fn usable_fileinfo_count(parts_metadata: &[FileInfo], errs: &[Option<DiskError>]) -> (usize, bool) {
        let mut has_read_error = false;
        let mut usable_metadata = 0;
        for (meta, err) in parts_metadata.iter().zip(errs.iter()) {
            if err.is_some() {
                has_read_error = true;
                continue;
            }

            if file_info_is_valid_for_metadata(meta) {
                usable_metadata += 1;
            }
        }

        (usable_metadata, has_read_error)
    }

    pub(super) fn latest_fileinfo_selection_quorum(
        version_id: &str,
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        read_quorum: usize,
        write_quorum: usize,
    ) -> usize {
        if !version_id.is_empty() || write_quorum <= read_quorum {
            return read_quorum;
        }

        let (usable_metadata, has_read_error) = Self::usable_fileinfo_count(parts_metadata, errs);

        if usable_metadata < write_quorum {
            return read_quorum;
        }

        if !has_read_error {
            return write_quorum;
        }

        if let Some((first, _)) = parts_metadata
            .iter()
            .zip(errs.iter())
            .find(|(meta, err)| err.is_none() && file_info_is_valid_for_metadata(meta))
        {
            let same_count = parts_metadata
                .iter()
                .zip(errs.iter())
                .filter(|(meta, err)| {
                    err.is_none()
                        && file_info_is_valid_for_metadata(meta)
                        && super::core::metadata_quorum::metadata_early_stop_candidate_matches(first, meta)
                })
                .count();
            if same_count >= write_quorum {
                return write_quorum;
            }
        }

        let mut identity_counts = HashMap::with_capacity(usable_metadata);
        for (meta, err) in parts_metadata.iter().zip(errs.iter()) {
            if err.is_some() || !file_info_is_valid_for_metadata(meta) {
                continue;
            }

            let key = Self::file_info_quorum_key(meta);

            let count = identity_counts.entry(key).or_insert(0);
            *count += 1;
            if *count >= write_quorum {
                return write_quorum;
            }
        }

        read_quorum
    }

    /// The commit-proof rule kept for internal metadata in the system bucket.
    /// Pool metadata's PREPARE/COMMIT recovery and identity epochs treat an
    /// ordinary read as proof that a record committed: when enough copies
    /// answer to prove write quorum, the latest version must hold it, and a
    /// degraded read never serves a newer version below write quorum. A split
    /// write therefore stays unreadable until native recovery resolves it.
    fn select_committed_fileinfo(
        disks: &[Option<DiskStore>],
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        version_id: &str,
        read_quorum: usize,
        write_quorum: usize,
    ) -> disk::error::Result<(Vec<Option<DiskStore>>, FileInfo)> {
        let selection_quorum =
            Self::latest_fileinfo_selection_quorum(version_id, parts_metadata, errs, read_quorum, write_quorum);
        let (usable_metadata, has_read_error) = Self::usable_fileinfo_count(parts_metadata, errs);

        if version_id.is_empty()
            && write_quorum > read_quorum
            && has_read_error
            && usable_metadata >= write_quorum
            && selection_quorum == read_quorum
        {
            return Self::pick_degraded_latest_fileinfo(disks, parts_metadata, errs, read_quorum, write_quorum);
        }

        let (online_disks, mod_time, etag) = Self::list_online_disks(disks, parts_metadata, errs, selection_quorum);
        let fi = Self::pick_valid_fileinfo(parts_metadata, mod_time, etag, selection_quorum)?;

        Ok((online_disks, fi))
    }

    /// Select the version a read of `bucket` serves: S3 buckets use MinIO's
    /// read-quorum rule (`select_valid_fileinfo`); the system bucket keeps the
    /// commit-proof rule (`select_committed_fileinfo`).
    #[allow(clippy::too_many_arguments)]
    pub(super) fn select_fileinfo_for_read(
        bucket: &str,
        disks: &[Option<DiskStore>],
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        version_id: &str,
        read_quorum: usize,
        write_quorum: usize,
    ) -> disk::error::Result<(Vec<Option<DiskStore>>, FileInfo)> {
        if crate::bucket::utils::is_meta_bucketname(bucket) {
            Self::select_committed_fileinfo(disks, parts_metadata, errs, version_id, read_quorum, write_quorum)
        } else {
            Self::select_valid_fileinfo(disks, parts_metadata, errs, read_quorum)
        }
    }

    /// Select the version an S3 read serves with MinIO's rule (`getObjectFileInfo`
    /// -> `listOnlineDisks` -> `pickValidFileInfo`): the modification time
    /// shared by the most copies wins when it reaches `read_quorum`, a tie
    /// goes to the newer time, and one content identity at that time must
    /// itself reach `read_quorum`. Heal picks the latest version the same
    /// way, so a read returns the version heal converges the set to; a write
    /// that failed after reaching exactly `read_quorum` copies is readable
    /// instead of failing until heal runs, as listing already shows it.
    ///
    /// `read_quorum` follows the parity most copies agree on, which delete
    /// markers and empty versions can lower below the selected version's own
    /// data blocks; like MinIO's `getLatestFileInfo`, a version with local
    /// shards also needs that many copies, or HEAD would report a version
    /// GET cannot decode.
    pub(super) fn select_valid_fileinfo(
        disks: &[Option<DiskStore>],
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        read_quorum: usize,
    ) -> disk::error::Result<(Vec<Option<DiskStore>>, FileInfo)> {
        let (online_disks, mod_time, etag) = Self::list_online_disks(disks, parts_metadata, errs, read_quorum);
        let (fi, copies) = Self::find_file_info_in_quorum_with_copy_bound(parts_metadata, &mod_time, etag, read_quorum)?;
        if !fi.deleted && !fi.is_remote() && fi.size > 0 && copies < fi.erasure.data_blocks {
            // The shortcut counts byte-identical copies only. Check whether
            // the content identity has enough copies to decode.
            let identity = Self::file_info_quorum_hash(&fi);
            let copies = parts_metadata
                .iter()
                .filter(|meta| file_info_is_valid_for_metadata(meta) && Self::file_info_quorum_hash(meta) == identity)
                .take(fi.erasure.data_blocks)
                .count();
            if copies < fi.erasure.data_blocks {
                return Err(DiskError::ErasureReadQuorum);
            }
        }

        Ok((online_disks, fi))
    }

    pub(super) fn pick_valid_fileinfo(
        metas: &[FileInfo],
        mod_time: Option<OffsetDateTime>,
        etag: Option<&str>,
        quorum: usize,
    ) -> disk::error::Result<FileInfo> {
        Self::find_file_info_in_quorum(metas, &mod_time, etag, quorum)
    }

    pub(super) fn is_null_version_request(version_id: &str) -> bool {
        version_id.is_empty() || Uuid::parse_str(version_id).is_ok_and(|id| id.is_nil())
    }

    fn is_clean_metadata_absence_error(err: &DiskError) -> bool {
        matches!(err, DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::VolumeNotFound)
    }

    /// Quick complete-set check before inspecting per-disk `xl.meta.bkp` files:
    /// requires a non-system null-version target, every set member online and
    /// answering either with valid metadata or clean absence (never offline,
    /// timeout, or corrupt), at least one live metadata copy, and every live
    /// identity at the newest modification time strictly below its write quorum
    /// even when conservatively counting all absent drives toward that
    /// generation (so freshly replaced drives that could have held a committed
    /// quorum copy still fail closed).
    pub(super) fn may_have_incomplete_null_overwrite(
        &self,
        bucket: &str,
        version_id: &str,
        disks: &[Option<DiskStore>],
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
    ) -> bool {
        if crate::bucket::utils::is_meta_bucketname(bucket)
            || !Self::is_null_version_request(version_id)
            || disks.len() != self.set_drive_count
            || disks.is_empty()
            || parts_metadata.len() != disks.len()
            || errs.len() != disks.len()
            || disks.iter().any(Option::is_none)
        {
            return false;
        }
        let mut has_live_metadata = false;
        for (fi, err) in parts_metadata.iter().zip(errs.iter()) {
            match err {
                None => {
                    if !file_info_is_valid_for_metadata(fi)
                        || fi.version_id.is_some_and(|id| !id.is_nil())
                        || fi.num_versions > 1
                        || fi.deleted
                    {
                        return false;
                    }
                    has_live_metadata = true;
                }
                Some(err) if Self::is_clean_metadata_absence_error(err) => {}
                Some(_) => return false,
            }
        }
        if !has_live_metadata {
            return false;
        }
        Self::newest_live_generation_below_write_quorum(parts_metadata, errs, self.default_write_quorum()).is_some()
    }

    fn newest_live_generation_below_write_quorum(
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        default_write_quorum: usize,
    ) -> Option<OffsetDateTime> {
        let absent_count = errs.iter().filter(|err| err.is_some()).count();
        let latest_mod_time = parts_metadata
            .iter()
            .zip(errs.iter())
            .filter(|(fi, err)| err.is_none() && file_info_is_valid_for_metadata(fi))
            .filter_map(|(fi, _)| fi.mod_time)
            .max()?;

        let mut counts: HashMap<FileInfoQuorumKey, (usize, usize)> = HashMap::new();
        for (fi, err) in parts_metadata.iter().zip(errs.iter()) {
            if err.is_some() || !file_info_is_valid_for_metadata(fi) || fi.mod_time != Some(latest_mod_time) {
                continue;
            }
            let mut write_quorum = fi.write_quorum(default_write_quorum);
            if default_write_quorum < parts_metadata.len() && (fi.is_canonical_delete_marker() || fi.size == 0) {
                write_quorum = write_quorum.min(parts_metadata.len() / 2 + 1);
            }
            let entry = counts.entry(Self::file_info_quorum_key(fi)).or_insert((0, write_quorum));
            entry.0 += 1;
            if entry.0.saturating_add(absent_count) >= entry.1 {
                return None;
            }
        }

        (!counts.is_empty()).then_some(latest_mod_time)
    }

    pub(super) fn fileinfo_copy_count(parts_metadata: &[FileInfo], errs: &[Option<DiskError>], selected: &FileInfo) -> usize {
        let selected_key = Self::file_info_quorum_key(selected);
        parts_metadata
            .iter()
            .zip(errs.iter())
            .filter(|(fi, err)| {
                err.is_none() && file_info_is_valid_for_metadata(fi) && Self::file_info_quorum_key(fi) == selected_key
            })
            .count()
    }

    fn is_delete_recovery_subdir(sub_entries: &[String]) -> bool {
        sub_entries.iter().any(|name| {
            let trimmed = name.trim_end_matches(SLASH_SEPARATOR);
            matches!(
                trimmed,
                "delete-prepared"
                    | "delete-target"
                    | "delete-commit-finished"
                    | crate::disk::local::DELETE_QUORUM_COMMITTED_FILE
                    | "xl.meta.delete-marker.rollback"
            )
        })
    }

    async fn inspect_slot_overwrite_evidence(
        disk: &DiskStore,
        #[cfg(feature = "test-util")] slot: usize,
        bucket: &str,
        object: &str,
        disk_object: &str,
        live_fi: &FileInfo,
        complete: &mut bool,
    ) -> SubWriteQuorumOverwriteEvidence {
        let listing = disk.list_dir("", bucket, disk_object, -1);
        #[cfg(feature = "test-util")]
        let listing = async {
            if super::force_shard_timeout(bucket, slot) {
                return Err(DiskError::Timeout);
            }
            listing.await
        };
        let entries = match listing.await {
            Ok(entries) => entries,
            Err(DiskError::VolumeNotFound) => {
                *complete = false;
                return SubWriteQuorumOverwriteEvidence::None;
            }
            Err(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::PathNotFound) => {
                return SubWriteQuorumOverwriteEvidence::None;
            }
            Err(_) => {
                *complete = false;
                return SubWriteQuorumOverwriteEvidence::UnwitnessedBackup;
            }
        };

        let mut saw_backup = false;
        let mut saw_receipt_candidate = false;

        for entry in entries {
            if !entry.ends_with(SLASH_SEPARATOR) {
                continue;
            }
            let Ok(candidate_dir) = Uuid::parse_str(entry.trim_end_matches(SLASH_SEPARATOR)) else {
                continue;
            };
            let sub_path = format!("{disk_object}{SLASH_SEPARATOR}{candidate_dir}");
            let sub_entries = match disk.list_dir("", bucket, &sub_path, -1).await {
                Ok(sub_entries) => sub_entries,
                Err(DiskError::VolumeNotFound) => {
                    *complete = false;
                    continue;
                }
                Err(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::PathNotFound) => continue,
                Err(_) => {
                    *complete = false;
                    return SubWriteQuorumOverwriteEvidence::UnwitnessedBackup;
                }
            };
            if Self::is_delete_recovery_subdir(&sub_entries) {
                continue;
            }
            let has_bkp = sub_entries.iter().any(|name| name == crate::disk::STORAGE_FORMAT_FILE_BACKUP);
            let has_receipt = sub_entries.iter().any(|name| name == disk::OVERWRITE_ABORT_RECEIPT);
            // Only a directory still holding `xl.meta.bkp` can represent an
            // un-restored overwrite backup. An orphaned `xl.meta.overwrite-aborted`
            // left behind if crash/unlink interrupted cleanup after `undo_write`
            // already consumed `xl.meta.bkp` must not fail closed forever.
            if has_bkp {
                saw_backup = true;
                if has_receipt {
                    saw_receipt_candidate = true;
                }
            }
        }

        if !saw_backup {
            return SubWriteQuorumOverwriteEvidence::None;
        }
        if !saw_receipt_candidate {
            return SubWriteQuorumOverwriteEvidence::UnwitnessedBackup;
        }
        match Self::load_overwrite_rollback_backup_on_disk(disk, bucket, object, disk_object, live_fi, false, false).await {
            Some(Some(_)) => SubWriteQuorumOverwriteEvidence::Witnessed,
            Some(None) => SubWriteQuorumOverwriteEvidence::UnwitnessedBackup,
            None => {
                *complete = false;
                SubWriteQuorumOverwriteEvidence::UnwitnessedBackup
            }
        }
    }

    /// When `R < W` (such as 1x4 `EC:2` or 3x2 `EC:3`), a read-quorum selection
    /// can pick a sub-write-quorum unversioned generation (`R <= copies < W`).
    /// Inspect those sub-write-quorum candidates on disk to distinguish a clean
    /// split (serve/heal normally) from an aborted overwrite carrying a valid
    /// `xl.meta.overwrite-aborted` + `xl.meta.bkp` pair (always fail closed,
    /// even when other drives in the set are offline or replaced) or an
    /// unwitnessed `xl.meta.bkp` when the full set proves `< W`.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn inspect_sub_write_quorum_overwrite_evidence(
        &self,
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        version_id: &str,
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        selected: &FileInfo,
    ) -> (SubWriteQuorumOverwriteEvidence, bool) {
        if disks.len() != self.set_drive_count
            || disks.is_empty()
            || parts_metadata.len() != disks.len()
            || errs.len() != disks.len()
            || !file_info_is_valid_for_metadata(selected)
        {
            return (SubWriteQuorumOverwriteEvidence::None, false);
        }
        // No secondary probe is required for these requests. Only an
        // incomplete observation should suppress later object-local evidence.
        if crate::bucket::utils::is_meta_bucketname(bucket)
            || !Self::is_null_version_request(version_id)
            || selected.version_id.is_some_and(|id| !id.is_nil())
            || selected.num_versions > 1
            || selected.deleted
        {
            return (SubWriteQuorumOverwriteEvidence::None, true);
        }
        let default_write_quorum = self.default_write_quorum();
        let mut selected_wq = selected.write_quorum(default_write_quorum);
        if default_write_quorum < parts_metadata.len() && (selected.is_canonical_delete_marker() || selected.size == 0) {
            selected_wq = selected_wq.min(parts_metadata.len() / 2 + 1);
        }
        if Self::fileinfo_copy_count(parts_metadata, errs, selected) >= selected_wq {
            return (SubWriteQuorumOverwriteEvidence::None, true);
        }

        let full_set_provably_below_wq = self.may_have_incomplete_null_overwrite(bucket, version_id, disks, parts_metadata, errs);
        let disk_object = rustfs_utils::path::encode_dir_object(object);
        let selected_key = Self::file_info_quorum_key(selected);
        let mut complete = true;
        let mut has_witnessed = false;
        let mut has_unwitnessed = false;

        for (slot_index, (fi, err)) in parts_metadata.iter().zip(errs.iter()).enumerate() {
            if err.is_some()
                || !file_info_is_valid_for_metadata(fi)
                || fi.version_id.is_some_and(|id| !id.is_nil())
                || fi.num_versions > 1
                || fi.deleted
            {
                continue;
            }
            let is_candidate = Self::file_info_quorum_key(fi) == selected_key
                || fi.mod_time > selected.mod_time
                || (selected.mod_time.is_some() && fi.mod_time == selected.mod_time);
            if !is_candidate {
                continue;
            }
            let Some(disk) = disks.get(slot_index).and_then(Option::as_ref) else {
                complete = false;
                has_unwitnessed = true;
                continue;
            };
            match Self::inspect_slot_overwrite_evidence(
                disk,
                #[cfg(feature = "test-util")]
                slot_index,
                bucket,
                object,
                &disk_object,
                fi,
                &mut complete,
            )
            .await
            {
                SubWriteQuorumOverwriteEvidence::None => {}
                SubWriteQuorumOverwriteEvidence::Witnessed => has_witnessed = true,
                SubWriteQuorumOverwriteEvidence::UnwitnessedBackup => has_unwitnessed = true,
            }
        }

        let evidence = if has_witnessed {
            SubWriteQuorumOverwriteEvidence::Witnessed
        } else if has_unwitnessed && full_set_provably_below_wq {
            SubWriteQuorumOverwriteEvidence::UnwitnessedBackup
        } else {
            SubWriteQuorumOverwriteEvidence::None
        };
        (evidence, complete)
    }

    /// Resolve a split null-version set left behind when an unversioned
    /// overwrite failed below write quorum and `undo_write` was indeterminate
    /// or failed on a subset of drives. With every drive in the set answering,
    /// modification times only order candidate inspection. The aborted writer's
    /// durable receipt must bind both metadata files and the reconstructed
    /// predecessor itself must be present on a write quorum of distinct slots.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn discover_incomplete_overwrite_rollbacks(
        &self,
        disks: &[Option<DiskStore>],
        bucket: &str,
        object: &str,
        version_id: &str,
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        read_data: bool,
        include_part_checksums: bool,
    ) -> disk::error::Result<Option<IncompleteOverwriteResolution>> {
        if !self.may_have_incomplete_null_overwrite(bucket, version_id, disks, parts_metadata, errs) {
            return Ok(None);
        }

        let disk_object = rustfs_utils::path::encode_dir_object(object);
        let mut candidate_metadata = parts_metadata.to_vec();
        let candidate_errs = errs.to_vec();
        for (meta, err) in candidate_metadata.iter_mut().zip(candidate_errs.iter()) {
            if err.is_some() {
                *meta = FileInfo::default();
            }
        }
        let mut rolled_back_slots = vec![false; disks.len()];
        let mut rollbacks = Vec::new();
        let default_write_quorum = self.default_write_quorum();

        for _ in 0..MAX_INCOMPLETE_OVERWRITE_ROLLBACK_STEPS {
            let Some(latest_mod_time) =
                Self::newest_live_generation_below_write_quorum(&candidate_metadata, &candidate_errs, default_write_quorum)
            else {
                break;
            };

            let target_slots = (0..disks.len())
                .filter(|&slot| {
                    !rolled_back_slots[slot]
                        && candidate_errs[slot].is_none()
                        && file_info_is_valid_for_metadata(&candidate_metadata[slot])
                        && candidate_metadata[slot].mod_time == Some(latest_mod_time)
                })
                .collect::<Vec<_>>();
            if target_slots.is_empty() {
                break;
            }

            let mut step_rolled_back = false;
            for slot_index in target_slots {
                let disk = disks
                    .get(slot_index)
                    .and_then(Option::as_ref)
                    .ok_or(DiskError::ErasureReadQuorum)?;
                let live_fi = &candidate_metadata[slot_index];
                let loaded = Self::load_overwrite_rollback_backup_on_disk(
                    disk,
                    bucket,
                    object,
                    &disk_object,
                    live_fi,
                    read_data,
                    include_part_checksums,
                )
                .await
                .ok_or(DiskError::ErasureReadQuorum)?;
                let Some((rollback_dir, bkp_fi, proof)) = loaded else {
                    continue;
                };
                let mut undo_file_info = live_fi.clone();
                if undo_file_info.data_dir == bkp_fi.data_dir {
                    undo_file_info.data_dir = None;
                }
                candidate_metadata[slot_index] = bkp_fi;
                rolled_back_slots[slot_index] = true;
                rollbacks.push(IncompleteOverwriteSlotRollback {
                    slot_index,
                    rollback_dir,
                    undo_file_info,
                    proof,
                });
                step_rolled_back = true;
            }

            if !step_rolled_back {
                break;
            }

            if let Ok((_, write_quorum)) =
                Self::object_quorum_from_meta(&candidate_metadata, &candidate_errs, self.default_parity_count)
                && let Ok(write_quorum) = usize::try_from(write_quorum)
                && let Ok((online_disks, fi)) =
                    Self::select_valid_fileinfo(disks, &candidate_metadata, &candidate_errs, write_quorum)
            {
                let selected = Self::file_info_quorum_key(&fi);
                let mut copies = 0;
                for (index, candidate) in candidate_metadata.iter().enumerate() {
                    if candidate_errs[index].is_none() && Self::file_info_quorum_key(candidate) == selected {
                        copies += 1;
                    } else if rolled_back_slots[index] {
                        // Never restore a slot to a different predecessor.
                        return Ok(None);
                    }
                }
                if copies < fi.write_quorum(default_write_quorum) {
                    continue;
                }
                return Ok(Some(IncompleteOverwriteResolution {
                    online_disks,
                    fi,
                    parts_metadata: candidate_metadata,
                    rollbacks,
                }));
            }
        }

        Ok(None)
    }

    async fn load_overwrite_rollback_backup_on_disk(
        disk: &DiskStore,
        bucket: &str,
        object: &str,
        disk_object: &str,
        live_fi: &FileInfo,
        read_data: bool,
        include_part_checksums: bool,
    ) -> Option<Option<(Uuid, FileInfo, disk::OverwriteRollbackProof)>> {
        let entries = match disk.list_dir("", bucket, disk_object, -1).await {
            Ok(entries) => entries,
            Err(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::PathNotFound) => return Some(None),
            Err(_) => return None,
        };

        let live_key = Self::file_info_quorum_key(live_fi);
        let mut best = None;
        let mut live_bytes = None;

        for entry in entries {
            if !entry.ends_with(SLASH_SEPARATOR) {
                continue;
            }
            let Ok(candidate_dir) = Uuid::parse_str(entry.trim_end_matches(SLASH_SEPARATOR)) else {
                continue;
            };
            let sub_path = format!("{disk_object}{SLASH_SEPARATOR}{candidate_dir}");
            let sub_entries = match disk.list_dir("", bucket, &sub_path, -1).await {
                Ok(sub_entries) => sub_entries,
                Err(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::PathNotFound) => continue,
                Err(_) => return None,
            };

            if !sub_entries.iter().any(|name| name == disk::OVERWRITE_ABORT_RECEIPT)
                || !sub_entries.iter().any(|name| name == crate::disk::STORAGE_FORMAT_FILE_BACKUP)
            {
                continue;
            }
            if Self::is_delete_recovery_subdir(&sub_entries) {
                continue;
            }

            let bkp_path = format!("{sub_path}{SLASH_SEPARATOR}{}", crate::disk::STORAGE_FORMAT_FILE_BACKUP);
            let bkp_bytes = match disk.read_all(bucket, &bkp_path).await {
                Ok(bytes) => bytes,
                Err(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::PathNotFound) => continue,
                Err(_) => return None,
            };

            let current = match &live_bytes {
                Some(bytes) => bytes,
                None => {
                    let bytes = disk
                        .read_all(bucket, &format!("{disk_object}/{}", disk::STORAGE_FORMAT_FILE))
                        .await
                        .ok()?;
                    let actual = rustfs_filemeta::get_file_info(
                        &bytes,
                        bucket,
                        object,
                        "",
                        rustfs_filemeta::FileInfoOpts {
                            data: read_data,
                            include_free_versions: false,
                            include_part_checksums,
                        },
                    )
                    .ok()?;
                    if actual.version_id.is_some_and(|id| !id.is_nil())
                        || actual.num_versions > 1
                        || actual.deleted
                        || actual.mod_time != live_fi.mod_time
                        || actual.data_dir != live_fi.data_dir
                        || actual.get_etag() != live_fi.get_etag()
                    {
                        return None;
                    }
                    live_bytes.insert(bytes)
                }
            };
            let proof = disk::OverwriteRollbackProof::from_metadata(current, &bkp_bytes);
            let receipt = match disk
                .read_all(bucket, &format!("{sub_path}/{}", disk::OVERWRITE_ABORT_RECEIPT))
                .await
            {
                Ok(receipt) => receipt,
                Err(DiskError::FileNotFound | DiskError::PathNotFound) => continue,
                Err(_) => return None,
            };
            if receipt.as_ref() != proof.receipt() {
                continue;
            }

            let Ok(bkp_meta) = rustfs_filemeta::FileMeta::load(&bkp_bytes) else {
                continue;
            };
            if bkp_meta.versions.len() != 1 || bkp_meta.versions[0].header.version_id.is_some_and(|id| !id.is_nil()) {
                continue;
            }
            let expected_dir = bkp_meta
                .find_unshared_data_dir_for_version(Some(Uuid::nil()))
                .unwrap_or_else(|| crate::disk::local::inline_metadata_rollback_dir(Uuid::nil(), &bkp_meta));
            if expected_dir != candidate_dir {
                continue;
            }

            let Ok(mut bkp_fi) = rustfs_filemeta::get_file_info(
                &bkp_bytes,
                bucket,
                object,
                "",
                rustfs_filemeta::FileInfoOpts {
                    data: read_data,
                    include_free_versions: false,
                    include_part_checksums,
                },
            ) else {
                continue;
            };
            if bkp_fi.validate_for_metadata_read().is_err() {
                continue;
            }
            if read_data
                && (bkp_fi.data.as_ref().is_some_and(|d| !d.is_empty()) || bkp_fi.size == 0)
                && !bkp_fi.inline_data()
                && (bkp_fi.size == 0 || bkp_fi.version_id.is_none_or(|v| v.is_nil()))
            {
                bkp_fi.set_inline_data();
            }
            if !file_info_is_valid_for_metadata(&bkp_fi)
                || bkp_fi.version_id.is_some_and(|id| !id.is_nil())
                || bkp_fi.deleted
                || Self::file_info_quorum_key(&bkp_fi) == live_key
            {
                continue;
            }
            if !bkp_fi.deleted && !bkp_fi.is_remote() && !bkp_fi.inline_data() && bkp_fi.size > 0 {
                match disk.check_parts(bucket, object, &bkp_fi).await {
                    Ok(resp)
                        if resp.results.is_empty()
                            || resp.results.len() != bkp_fi.parts.len()
                            || resp.results.iter().any(|status| {
                                !matches!(
                                    *status,
                                    disk::CHECK_PART_SUCCESS | disk::CHECK_PART_FILE_NOT_FOUND | disk::CHECK_PART_FILE_CORRUPT
                                )
                            }) =>
                    {
                        return None;
                    }
                    Ok(resp)
                        if !resp.results.is_empty() && resp.results.iter().all(|res| *res == crate::disk::CHECK_PART_SUCCESS) => {
                    }
                    Ok(_) | Err(DiskError::FileNotFound | DiskError::FileVersionNotFound | DiskError::PathNotFound) => continue,
                    Err(_) => return None,
                }
            }

            if best.is_some() {
                // Two matching predecessor receipts for one live image disagree.
                return None;
            }
            best = Some((candidate_dir, bkp_fi, proof));
        }

        Some(best)
    }

    pub(crate) fn hydrate_selected_fileinfo_part_checksums(fi: &mut FileInfo) -> disk::error::Result<()> {
        fi.hydrate_shard_integrity().map_err(DiskError::from)?;
        fi.hydrate_part_content_digest().map_err(DiskError::from)?;
        fi.hydrate_data_movement_part_checksums().map_err(DiskError::from)?;
        for part in &fi.parts {
            let Some(checksums) = part.checksums.as_ref() else {
                continue;
            };
            let mut algorithms = HashSet::with_capacity(checksums.len());
            for (name, value) in checksums {
                let Some(checksum) = rustfs_rio::Checksum::new_from_string(name, value) else {
                    return Err(DiskError::FileCorrupt);
                };
                if checksum.checksum_type.is(rustfs_rio::ChecksumType::MULTIPART) {
                    return Err(DiskError::FileCorrupt);
                }
                if !algorithms.insert(checksum.checksum_type.base().0) {
                    return Err(DiskError::FileCorrupt);
                }
            }
        }
        Ok(())
    }

    fn update_hash_bytes(hasher: &mut Sha256, value: &[u8]) {
        hasher.update(value.len().to_le_bytes());
        hasher.update(value);
    }

    fn update_hash_str(hasher: &mut Sha256, value: &str) {
        Self::update_hash_bytes(hasher, value.as_bytes());
    }

    fn update_hash_optional_uuid(hasher: &mut Sha256, value: Option<Uuid>) {
        if let Some(value) = value {
            hasher.update([1]);
            hasher.update(value.as_bytes());
        } else {
            hasher.update([0]);
        }
    }

    fn update_hash_optional_time(hasher: &mut Sha256, value: Option<OffsetDateTime>) {
        if let Some(value) = value {
            hasher.update([1]);
            hasher.update(value.unix_timestamp_nanos().to_le_bytes());
        } else {
            hasher.update([0]);
        }
    }

    fn update_hash_optional_u32(hasher: &mut Sha256, value: Option<u32>) {
        if let Some(value) = value {
            hasher.update([1]);
            hasher.update(value.to_le_bytes());
        } else {
            hasher.update([0]);
        }
    }

    fn update_hash_optional_u64(hasher: &mut Sha256, value: Option<u64>) {
        if let Some(value) = value {
            hasher.update([1]);
            hasher.update(value.to_le_bytes());
        } else {
            hasher.update([0]);
        }
    }

    fn update_hash_optional_bytes(hasher: &mut Sha256, value: Option<&Bytes>) {
        if let Some(value) = value {
            hasher.update([1]);
            Self::update_hash_bytes(hasher, value);
        } else {
            hasher.update([0]);
        }
    }

    fn update_hash_optional_str(hasher: &mut Sha256, value: Option<&str>) {
        if let Some(value) = value {
            hasher.update([1]);
            Self::update_hash_str(hasher, value);
        } else {
            hasher.update([0]);
        }
    }

    fn file_info_has_encryption_metadata(meta: &FileInfo) -> bool {
        meta.metadata.keys().any(|name| http::is_object_encryption_marker(name))
    }

    fn internal_metadata_suffix(name: &str) -> Option<&str> {
        name.get(http::RUSTFS_INTERNAL_PREFIX.len()..)
            .filter(|_| http::starts_with_ignore_ascii_case(name, http::RUSTFS_INTERNAL_PREFIX))
            .or_else(|| {
                name.get(http::MINIO_INTERNAL_PREFIX.len()..)
                    .filter(|_| http::starts_with_ignore_ascii_case(name, http::MINIO_INTERNAL_PREFIX))
            })
    }

    fn is_replication_quorum_metadata_key(name: &str) -> bool {
        if name.eq_ignore_ascii_case(metadata_keys::REPLICATION_STATUS) {
            return true;
        }

        let Some(suffix) = Self::internal_metadata_suffix(name) else {
            return false;
        };

        suffix.eq_ignore_ascii_case(http::SUFFIX_REPLICA_STATUS)
            || suffix.eq_ignore_ascii_case(http::SUFFIX_REPLICA_TIMESTAMP)
            || suffix.eq_ignore_ascii_case(http::SUFFIX_REPLICATION_STATUS)
            || suffix.eq_ignore_ascii_case(http::SUFFIX_REPLICATION_TIMESTAMP)
            || suffix.eq_ignore_ascii_case(http::SUFFIX_PURGESTATUS)
            || http::starts_with_ignore_ascii_case(suffix, http::SUFFIX_REPLICATION_RESET_ARN_PREFIX)
            // Raw compatibility keys are normalized and hashed separately below.
            || http::starts_with_ignore_ascii_case(suffix, http::SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX)
    }

    fn update_hash_quorum_metadata_map(hasher: &mut Sha256, entries: &HashMap<String, String>) {
        let mut entries: SmallVec<_, 8> = entries
            .iter()
            .filter(|(name, _)| !Self::is_replication_quorum_metadata_key(name))
            .collect();
        entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
        hasher.update(entries.len().to_le_bytes());
        for &(name, value) in &entries {
            Self::update_hash_str(hasher, name);
            Self::update_hash_str(hasher, value);
        }
    }

    pub(crate) fn file_info_quorum_hash(meta: &FileInfo) -> [u8; 32] {
        let mut hasher = Sha256::new();
        Self::update_file_info_quorum_hash(&mut hasher, meta);
        let digest = hasher.finalize();
        let mut key = [0u8; 32];
        key.copy_from_slice(digest.as_slice());
        key
    }

    fn file_info_quorum_key(meta: &FileInfo) -> FileInfoQuorumKey {
        let mut hasher = Sha256::new();
        Self::update_hash_str(&mut hasher, &meta.erasure.algorithm);
        hasher.update([u8::from(meta.uses_legacy_checksum)]);
        hasher.update(meta.erasure.data_blocks.to_le_bytes());
        hasher.update(meta.erasure.parity_blocks.to_le_bytes());
        hasher.update(meta.erasure.block_size.to_le_bytes());
        hasher.update(meta.erasure.distribution.len().to_le_bytes());
        for disk_index in &meta.erasure.distribution {
            hasher.update(disk_index.to_le_bytes());
        }
        let digest = hasher.finalize();
        let mut decode_layout_hash = [0u8; 32];
        decode_layout_hash.copy_from_slice(digest.as_slice());
        FileInfoQuorumKey {
            content_hash: Self::file_info_quorum_hash(meta),
            decode_layout_hash,
        }
    }

    /// Hash the per-target delete-marker versions through their normalized form
    /// so the dual internal prefixes carrying the same mapping share one
    /// identity, while a genuine disagreement between disks still changes the
    /// hash and surfaces as a quorum difference.
    fn update_hash_target_delete_marker_versions(hasher: &mut Sha256, metadata: &HashMap<String, String>) {
        let (versions, corrupt) = http::target_delete_marker_versions(metadata);
        hasher.update([u8::from(corrupt)]);
        let mut versions = versions.iter().collect::<Vec<_>>();
        versions.sort_by(|left, right| left.0.cmp(right.0));
        hasher.update(versions.len().to_le_bytes());
        for (arn, version_id) in versions {
            Self::update_hash_str(hasher, arn);
            Self::update_hash_str(hasher, version_id);
        }
    }

    fn update_file_info_quorum_hash(hasher: &mut Sha256, meta: &FileInfo) {
        hasher.update(meta.size.to_le_bytes());
        hasher.update([u8::from(meta.deleted), u8::from(meta.mark_deleted)]);
        hasher.update([u8::from(meta.expire_restored)]);
        hasher.update([
            u8::from(meta.is_remote()),
            u8::from(Self::file_info_has_encryption_metadata(meta)),
            u8::from(meta.is_compressed()),
        ]);
        Self::update_hash_optional_time(hasher, meta.mod_time);
        Self::update_hash_str(hasher, &meta.transition_status);
        Self::update_hash_str(hasher, &meta.transition_tier);
        Self::update_hash_str(hasher, &meta.transitioned_objname);
        Self::update_hash_optional_uuid(hasher, meta.transition_version_id);
        Self::update_hash_optional_str(hasher, meta.transition_version.as_deref());
        hasher.update([match meta.transition_version_state {
            rustfs_filemeta::TransitionVersionState::Unknown => 0,
            rustfs_filemeta::TransitionVersionState::KnownDisabled => 1,
            rustfs_filemeta::TransitionVersionState::SuspendedNull => 2,
            rustfs_filemeta::TransitionVersionState::Exact => 3,
        }]);
        Self::update_hash_optional_u32(hasher, meta.mode);
        Self::update_hash_optional_u64(hasher, meta.written_by_version);

        Self::update_hash_optional_uuid(hasher, meta.version_id);
        Self::update_hash_optional_uuid(hasher, meta.data_dir);

        Self::update_hash_optional_bytes(hasher, meta.checksum.as_ref());

        Self::update_hash_quorum_metadata_map(hasher, &meta.metadata);
        Self::update_hash_target_delete_marker_versions(hasher, &meta.metadata);

        hasher.update(meta.parts.len().to_le_bytes());
        for part in meta.parts.iter() {
            hasher.update(part.number.to_le_bytes());
            hasher.update(part.size.to_le_bytes());
            hasher.update(part.actual_size.to_le_bytes());
            Self::update_hash_str(hasher, &part.etag);

            Self::update_hash_optional_time(hasher, part.mod_time);

            Self::update_hash_optional_bytes(hasher, part.index.as_ref());
            Self::update_hash_optional_str(hasher, part.error.as_deref());

            if let Some(checksums) = &part.checksums {
                let mut checksum_entries: SmallVec<_, 4> = SmallVec::with_capacity(checksums.len());
                checksum_entries.extend(checksums.iter());
                checksum_entries.sort_unstable_by(|left, right| left.0.cmp(right.0));
                hasher.update(checksum_entries.len().to_le_bytes());
                for &(name, value) in &checksum_entries {
                    Self::update_hash_str(hasher, name);
                    Self::update_hash_str(hasher, value);
                }
            } else {
                hasher.update(0usize.to_le_bytes());
            }
        }

        if !meta.is_canonical_delete_marker() && meta.size != 0 {
            hasher.update(meta.erasure.data_blocks.to_le_bytes());
            hasher.update(meta.erasure.parity_blocks.to_le_bytes());
            hasher.update(meta.erasure.distribution.len().to_le_bytes());
            for disk_index in meta.erasure.distribution.iter() {
                hasher.update(disk_index.to_le_bytes());
            }
        }
    }

    fn latest_fileinfo_identity_groups(
        parts_metadata: &[FileInfo],
        identities: &[Option<FileInfoQuorumKey>],
    ) -> SmallVec<FileInfoIdentityGroup, MAX_ERASURE_SET_DRIVE_COUNT> {
        let mut groups: SmallVec<FileInfoIdentityGroup, MAX_ERASURE_SET_DRIVE_COUNT> = SmallVec::new();
        for (meta, identity) in parts_metadata.iter().zip(identities.iter()) {
            let Some(key) = *identity else {
                continue;
            };
            if let Some(group) = groups.iter_mut().find(|group| group.key == key) {
                group.count += 1;
                continue;
            }

            groups.push(FileInfoIdentityGroup {
                key,
                count: 1,
                mod_time: meta.mod_time,
            });
        }

        groups
    }

    fn pick_fileinfo_identity(
        disks: &[Option<DiskStore>],
        parts_metadata: &[FileInfo],
        identities: &[Option<FileInfoQuorumKey>],
        key: FileInfoQuorumKey,
        quorum: usize,
    ) -> disk::error::Result<(Vec<Option<DiskStore>>, FileInfo)> {
        let mut online_disks = vec![None; disks.len()];
        let mut selected = None;
        let mut count = 0;

        for (i, ((meta, identity), disk)) in parts_metadata.iter().zip(identities.iter()).zip(disks.iter()).enumerate() {
            if *identity != Some(key) {
                continue;
            }

            count += 1;
            online_disks[i].clone_from(disk);
            if selected.is_none() {
                selected = Some(meta.clone());
            }
        }

        if count < quorum {
            return Err(DiskError::ErasureReadQuorum);
        }

        selected
            .map(|mut fi| {
                fi.is_latest = fi.successor_mod_time.is_none();
                (online_disks, fi)
            })
            .ok_or(DiskError::ErasureReadQuorum)
    }

    fn pick_degraded_latest_fileinfo(
        disks: &[Option<DiskStore>],
        parts_metadata: &[FileInfo],
        errs: &[Option<DiskError>],
        read_quorum: usize,
        write_quorum: usize,
    ) -> disk::error::Result<(Vec<Option<DiskStore>>, FileInfo)> {
        let mut identities: SmallVec<_, MAX_ERASURE_SET_DRIVE_COUNT> =
            SmallVec::with_capacity(parts_metadata.len().min(errs.len()));
        identities.extend(parts_metadata.iter().zip(errs.iter()).map(|(meta, err)| {
            (err.is_none() && file_info_is_valid_for_metadata(meta)).then(|| Self::file_info_quorum_key(meta))
        }));
        let groups = Self::latest_fileinfo_identity_groups(parts_metadata, &identities);
        let (mut latest, remaining) = groups.split_first().ok_or(DiskError::ErasureReadQuorum)?;
        let mut split_latest = false;
        let mut older_readable: Option<&FileInfoIdentityGroup> = None;

        for group in remaining {
            match group.mod_time.cmp(&latest.mod_time) {
                std::cmp::Ordering::Greater => {
                    // The previous latest group is newer than every older candidate.
                    if latest.count >= read_quorum {
                        older_readable = Some(latest);
                    }
                    latest = group;
                    split_latest = false;
                }
                std::cmp::Ordering::Equal => {
                    split_latest = true;
                    if group.count > latest.count {
                        latest = group;
                    }
                }
                std::cmp::Ordering::Less => {
                    // A strict comparison keeps the first disk on a tie.
                    if group.count >= read_quorum
                        && older_readable.is_none_or(|current| (group.mod_time, group.count) > (current.mod_time, current.count))
                    {
                        older_readable = Some(group);
                    }
                }
            }
        }

        if latest.count >= write_quorum {
            return Self::pick_fileinfo_identity(disks, parts_metadata, &identities, latest.key, write_quorum);
        }
        if split_latest {
            return Err(DiskError::ErasureReadQuorum);
        }

        let readable = older_readable.ok_or(DiskError::ErasureReadQuorum)?;
        Self::pick_fileinfo_identity(disks, parts_metadata, &identities, readable.key, read_quorum)
    }

    pub(super) fn find_file_info_in_quorum(
        metas: &[FileInfo],
        mod_time: &Option<OffsetDateTime>,
        etag: Option<&str>,
        quorum: usize,
    ) -> disk::error::Result<FileInfo> {
        Self::find_file_info_in_quorum_with_copy_bound(metas, mod_time, etag, quorum).map(|(fi, _)| fi)
    }

    /// `find_file_info_in_quorum`, also returning a lower bound on copies
    /// carrying the selected content identity.
    ///
    /// Two identities can share the top count only in a data = parity set
    /// split exactly in half at one modification time, such as a metadata
    /// update that failed after reaching half the drives. The identity held
    /// by the lowest-index disk wins, so every read and heal picks the same
    /// side and a retried metadata write can repair the split.
    fn find_file_info_in_quorum_with_copy_bound(
        metas: &[FileInfo],
        mod_time: &Option<OffsetDateTime>,
        etag: Option<&str>,
        quorum: usize,
    ) -> disk::error::Result<(FileInfo, usize)> {
        if quorum < 1 {
            warn!("find_file_info_in_quorum: quorum < 1");
            return Err(DiskError::ErasureReadQuorum);
        }

        let matches_etag = |meta: &FileInfo| {
            mod_time.is_none() && etag.is_some_and(|expected| meta.metadata.get("etag").map(String::as_str) == Some(expected))
        };
        let matches_time_or_etag = |meta: &FileInfo| mod_time == &meta.mod_time || matches_etag(meta);

        let mut candidates = metas
            .iter()
            .filter(|meta| file_info_is_valid_for_metadata(meta) && matches_time_or_etag(meta));
        if let Some(first) = candidates.next() {
            // A majority of all slots cannot be overtaken. Count through the
            // decode floor as well so the caller can skip recounting this identity.
            let enough = quorum.max(first.erasure.data_blocks).max(metas.len() / 2 + 1);
            let mut total_valid = 1usize;
            let mut same_count = 1usize;
            while same_count < enough {
                let Some(meta) = candidates.next() else {
                    break;
                };
                total_valid += 1;
                if super::core::metadata_quorum::metadata_early_stop_candidate_matches(first, meta) {
                    same_count += 1;
                }
            }
            if same_count >= quorum && same_count > total_valid - same_count {
                let mut fi = first.clone();
                fi.is_latest = fi.successor_mod_time.is_none();
                return Ok((fi, same_count));
            }
        }

        let mut meta_hashes: SmallVec<_, MAX_ERASURE_SET_DRIVE_COUNT> = SmallVec::with_capacity(metas.len());
        meta_hashes.resize(metas.len(), None);

        for (i, meta) in metas.iter().enumerate() {
            if !file_info_is_valid_for_metadata(meta) {
                debug!(
                    index = i,
                    valid = false,
                    version_id = ?meta.version_id,
                    mod_time = ?meta.mod_time,
                    "find_file_info_in_quorum: skipping invalid meta"
                );
                continue;
            }

            debug!(
                index = i,
                valid = true,
                version_id = ?meta.version_id,
                mod_time = ?meta.mod_time,
                deleted = meta.deleted,
                size = meta.size,
                "find_file_info_in_quorum: inspecting meta"
            );

            let etag_only = matches_etag(meta);
            let mod_valid = mod_time == &meta.mod_time;

            if etag_only || mod_valid {
                meta_hashes[i] = Some(Self::file_info_quorum_key(meta));
            } else {
                debug!(
                    index = i,
                    etag_only_match = etag_only,
                    mod_valid_match = mod_valid,
                    "find_file_info_in_quorum: meta does not match common etag or mod_time, skipping hash calculation"
                );
            }
        }

        let counts_by_identity = || {
            let mut counts = HashMap::new();
            for hash in meta_hashes.iter().flatten().copied() {
                *counts.entry(hash).or_insert(0) += 1;
            }
            counts
        };

        let mut count_map = None;
        let (max_val, max_count) = if meta_hashes.len() <= MAX_ERASURE_SET_DRIVE_COUNT {
            let mut counts = [0; MAX_ERASURE_SET_DRIVE_COUNT];
            for (slot, hash) in meta_hashes.iter().enumerate() {
                if hash.is_some() {
                    let first = meta_hashes[..slot]
                        .iter()
                        .position(|previous| previous == hash)
                        .unwrap_or(slot);
                    counts[first] += 1;
                }
            }

            let mut winner = None;
            let mut max_count = 0;
            for (hash, count) in meta_hashes.iter().zip(counts) {
                if count > max_count {
                    max_count = count;
                    winner = *hash;
                }
            }
            (winner, max_count)
        } else {
            let counts = counts_by_identity();
            let max_count = counts.values().copied().max().unwrap_or(0);
            let winner = meta_hashes
                .iter()
                .flatten()
                .find(|hash| counts.get(*hash) == Some(&max_count))
                .copied();
            count_map = Some(counts);
            (winner, max_count)
        };

        if max_count < quorum {
            let count_map = count_map.unwrap_or_else(counts_by_identity);
            warn!(
                quorum,
                max_count,
                max_val = ?max_val,
                count_map = ?count_map,
                "find_file_info_in_quorum: fileinfo content identity did not reach quorum"
            );
            return Err(DiskError::ErasureReadQuorum);
        }

        // Only metadata validated above receives a digest.
        let matching = || {
            metas
                .iter()
                .zip(meta_hashes.iter())
                .filter_map(|(meta, hash)| (hash.is_some() && *hash == max_val).then_some(meta))
        };
        let object_props = |meta: &FileInfo| ObjProps {
            successor_mod_time: meta.successor_mod_time,
            num_versions: meta.num_versions,
        };
        let mut matches = matching();
        let Some(first) = matches.next() else {
            warn!("find_file_info_in_quorum: fileinfo not found");
            return Err(DiskError::ErasureReadQuorum);
        };
        let first_props = object_props(first);
        let first_votes_needed = quorum - 1;
        let first_has_quorum = matches
            .clone()
            .map(object_props)
            .filter(|props| *props == first_props)
            .take(first_votes_needed)
            .count()
            == first_votes_needed;
        // Keep the first shape in disk order that reaches quorum.
        let quorum_props = if first_has_quorum {
            Some(first_props)
        } else {
            let mut other_counts = HashMap::new();
            for props in matches.map(object_props).filter(|props| *props != first_props) {
                *other_counts.entry(props).or_insert(0) += 1;
            }
            matching()
                .map(object_props)
                .find(|props| other_counts.get(props).is_some_and(|&count| count >= quorum))
        };
        let mut fi = first.clone();
        if let Some(props) = quorum_props {
            fi.successor_mod_time = props.successor_mod_time;
            fi.num_versions = props.num_versions;
            fi.is_latest = props.successor_mod_time.is_none();
        }
        Ok((fi, max_count))
    }

    fn cyclic_distribution_offset(distribution: &[usize], disk_count: usize) -> Option<usize> {
        if distribution.len() != disk_count {
            return None;
        }
        let offset = distribution.first()?.checked_sub(1)?;
        (offset < disk_count && distribution.iter().copied().eq((offset + 1..=disk_count).chain(1..=offset))).then_some(offset)
    }

    /// Ownership-taking variant of `shuffle_disks_and_parts_metadata_by_index`
    /// (backlog#873): callers that already own the vectors avoid one deep
    /// `FileInfo` clone per disk by moving entries into their shuffled slots.
    ///
    /// Semantics match the borrowing variant, including the fallback to the
    /// mod-time based placement when `parity_blocks` or more sources are
    /// inconsistent; the consistency check runs as a read-only first pass so
    /// the fallback still sees the untouched inputs.
    pub(super) fn shuffle_disks_and_parts_metadata_by_index_owned(
        mut disks: Vec<Option<DiskStore>>,
        mut parts_metadata: Vec<FileInfo>,
        fi: &FileInfo,
    ) -> (Vec<Option<DiskStore>>, Vec<FileInfo>) {
        let distribution = &fi.erasure.distribution;

        let mut inconsistent = 0;
        for (k, v) in parts_metadata.iter().enumerate() {
            if disks[k].is_none() || !v.has_valid_erasure_geometry() || distribution[k] != v.erasure.index {
                inconsistent += 1;
            }
        }

        // Writers normally assign a rotation of 1..=N. When every shard is
        // eligible, rotate both owned buffers to the logical shard order.
        if inconsistent == 0
            && disks.len() == parts_metadata.len()
            && let Some(offset) = Self::cyclic_distribution_offset(distribution, disks.len())
        {
            disks.rotate_right(offset);
            parts_metadata.rotate_right(offset);
            return (disks, parts_metadata);
        }

        let use_by_index = inconsistent < fi.erasure.parity_blocks;
        let init = fi.mod_time.is_none();

        let mut shuffled_disks = vec![None; disks.len()];
        let mut shuffled_parts_metadata = vec![FileInfo::default(); parts_metadata.len()];

        for k in 0..parts_metadata.len() {
            if disks[k].is_none() {
                continue;
            }
            let eligible = if use_by_index {
                parts_metadata[k].has_valid_erasure_geometry() && distribution[k] == parts_metadata[k].erasure.index
            } else {
                init || parts_metadata[k].has_valid_erasure_geometry()
            };
            if !eligible {
                continue;
            }

            // Defensive: a corrupt/adversarial `distribution` value of `0` would
            // underflow `block_idx - 1`, and a value `> N` would index out of
            // bounds. Skip such entries instead of panicking (backlog#949).
            let Some(slot) = distribution[k]
                .checked_sub(1)
                .filter(|slot| *slot < shuffled_parts_metadata.len() && *slot < shuffled_disks.len())
            else {
                continue;
            };
            shuffled_parts_metadata[slot] = std::mem::take(&mut parts_metadata[k]);
            shuffled_disks[slot] = disks[k].take();
        }

        (shuffled_disks, shuffled_parts_metadata)
    }

    pub(super) fn shuffle_disks_and_parts_metadata_by_index(
        disks: &[Option<DiskStore>],
        parts_metadata: &[FileInfo],
        fi: &FileInfo,
    ) -> (Vec<Option<DiskStore>>, Vec<FileInfo>) {
        let slots = disks.len().max(parts_metadata.len());
        let mut sources: SmallVec<Option<usize>, MAX_ERASURE_SET_DRIVE_COUNT> = std::iter::repeat_n(None, slots).collect();
        let distribution = &fi.erasure.distribution;

        let mut inconsistent = 0;
        for (k, v) in parts_metadata.iter().enumerate() {
            if disks[k].is_none() {
                inconsistent += 1;
                continue;
            }

            if !v.has_valid_erasure_geometry() {
                inconsistent += 1;
                continue;
            }

            if distribution[k] != v.erasure.index {
                inconsistent += 1;
                continue;
            }

            // Defensive: reject out-of-range distribution values instead of
            // underflowing/indexing out of bounds (backlog#949).
            let Some(slot) = distribution[k]
                .checked_sub(1)
                .filter(|slot| *slot < parts_metadata.len() && *slot < disks.len())
            else {
                inconsistent += 1;
                continue;
            };
            sources[slot] = Some(k);
        }

        if inconsistent >= fi.erasure.parity_blocks {
            return Self::shuffle_disks_and_parts_metadata(disks, parts_metadata, fi);
        }

        // Decide which placement to use before cloning any per-shard metadata.
        let shuffled_disks = sources[..disks.len()]
            .iter()
            .map(|source| source.and_then(|index| disks[index].clone()))
            .collect();
        let shuffled_parts_metadata = sources[..parts_metadata.len()]
            .iter()
            .map(|source| source.map(|index| parts_metadata[index].clone()).unwrap_or_default())
            .collect();
        (shuffled_disks, shuffled_parts_metadata)
    }

    pub(super) fn shuffle_disks_and_parts_metadata(
        disks: &[Option<DiskStore>],
        parts_metadata: &[FileInfo],
        fi: &FileInfo,
    ) -> (Vec<Option<DiskStore>>, Vec<FileInfo>) {
        let init = fi.mod_time.is_none();

        let mut shuffled_disks = vec![None; disks.len()];
        let mut shuffled_parts_metadata = vec![FileInfo::default(); parts_metadata.len()];
        let distribution = &fi.erasure.distribution;

        for (k, v) in disks.iter().enumerate() {
            if v.is_none() {
                continue;
            }

            if !init && !parts_metadata[k].has_valid_erasure_geometry() {
                continue;
            }

            // if !init && fi.xlv1 != parts_metadata[k].xlv1 {
            //     continue;
            // }

            // Defensive: reject out-of-range distribution values instead of
            // underflowing/indexing out of bounds (backlog#949).
            let Some(slot) = distribution[k]
                .checked_sub(1)
                .filter(|slot| *slot < shuffled_parts_metadata.len() && *slot < shuffled_disks.len())
            else {
                continue;
            };
            shuffled_parts_metadata[slot] = parts_metadata[k].clone();
            shuffled_disks[slot].clone_from(&disks[k]);
        }

        (shuffled_disks, shuffled_parts_metadata)
    }

    pub(super) fn shuffle_parts_metadata(parts_metadata: &[FileInfo], distribution: &[usize]) -> Vec<FileInfo> {
        if distribution.is_empty() {
            return parts_metadata.to_vec();
        }
        let mut shuffled_parts_metadata = vec![FileInfo::default(); parts_metadata.len()];
        // Shuffle slice xl metadata for expected distribution.
        for (index, part) in parts_metadata.iter().enumerate() {
            // Defensive: skip missing or out-of-range distribution values
            // instead of underflowing/indexing out of bounds (backlog#949).
            let Some(slot) = distribution
                .get(index)
                .and_then(|block_index| block_index.checked_sub(1))
                .filter(|slot| *slot < shuffled_parts_metadata.len())
            else {
                continue;
            };
            shuffled_parts_metadata[slot] = part.clone();
        }
        shuffled_parts_metadata
    }

    pub(super) fn shuffle_disks(disks: &[Option<DiskStore>], distribution: &[usize]) -> Vec<Option<DiskStore>> {
        if distribution.is_empty() {
            return disks.to_vec();
        }

        let mut shuffled_disks = vec![None; disks.len()];

        for (i, v) in disks.iter().enumerate() {
            // Defensive: skip missing or out-of-range distribution values
            // instead of underflowing/indexing out of bounds (backlog#949).
            let Some(slot) = distribution
                .get(i)
                .and_then(|idx| idx.checked_sub(1))
                .filter(|slot| *slot < shuffled_disks.len())
            else {
                continue;
            };
            shuffled_disks[slot].clone_from(v);
        }

        shuffled_disks
    }

    pub(super) fn shuffle_disks_owned(mut disks: Vec<Option<DiskStore>>, distribution: &[usize]) -> Vec<Option<DiskStore>> {
        if distribution.is_empty() {
            return disks;
        }
        // A verified rotation is cheaper than scattering for wider layouts.
        if disks.len() >= 8
            && let Some(offset) = Self::cyclic_distribution_offset(distribution, disks.len())
        {
            disks.rotate_right(offset);
            return disks;
        }

        let scatter = |disks: &mut [Option<DiskStore>], shuffled: &mut [Option<DiskStore>]| {
            for (index, disk) in disks.iter_mut().enumerate() {
                let Some(slot) = distribution
                    .get(index)
                    .and_then(|block_index| block_index.checked_sub(1))
                    .filter(|slot| *slot < shuffled.len())
                else {
                    continue;
                };
                shuffled[slot] = disk.take();
            }
        };

        if disks.len() <= MAX_ERASURE_SET_DRIVE_COUNT {
            let mut slots = [const { None }; MAX_ERASURE_SET_DRIVE_COUNT];
            let shuffled = &mut slots[..disks.len()];
            scatter(&mut disks, shuffled);
            disks.swap_with_slice(shuffled);
            disks
        } else {
            let mut shuffled = vec![None; disks.len()];
            scatter(&mut disks, &mut shuffled);
            shuffled
        }
    }

    pub(super) fn shuffle_check_parts(parts_errs: &[usize], distribution: &[usize]) -> Vec<usize> {
        if distribution.is_empty() {
            return parts_errs.to_vec();
        }
        let mut shuffled_parts_errs = vec![0; parts_errs.len()];
        for (i, v) in parts_errs.iter().enumerate() {
            // Defensive: skip missing or out-of-range distribution values
            // instead of underflowing/indexing out of bounds (backlog#949).
            let Some(slot) = distribution
                .get(i)
                .and_then(|idx| idx.checked_sub(1))
                .filter(|slot| *slot < shuffled_parts_errs.len())
            else {
                continue;
            };
            shuffled_parts_errs[slot] = *v;
        }
        shuffled_parts_errs
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn metadata_quorum_test_fileinfo(mod_time: OffsetDateTime, erasure_index: usize) -> FileInfo {
        let mut fi = FileInfo::new("bucket/object", 2, 2);
        fi.name = "bucket/object".to_string();
        fi.size = 8 * 1024 * 1024;
        fi.mod_time = Some(mod_time);
        fi.data_dir = Some(Uuid::new_v4());
        fi.metadata.insert("etag".to_string(), "object-etag".to_string());
        fi.add_object_part(1, "part-etag".to_string(), 8 * 1024 * 1024, Some(mod_time), 8 * 1024 * 1024, None, None);
        fi.erasure.index = erasure_index;
        fi
    }

    fn transition_metadata_quorum_fileinfo(erasure_index: usize) -> FileInfo {
        let mut fi = FileInfo::new("bucket/object", 5, 1);
        fi.name = "bucket/object".to_string();
        fi.size = 8 * 1024 * 1024;
        fi.mod_time = Some(OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp"));
        fi.metadata.insert("etag".to_string(), "object-etag".to_string());
        fi.transition_status = TRANSITION_COMPLETE.to_string();
        fi.transition_tier = "WARM".to_string();
        fi.transitioned_objname = "remote/object".to_string();
        fi.transition_version_id = Some(Uuid::new_v4());
        fi.erasure.index = erasure_index;
        fi
    }

    fn expect_metadata_quorum_error(metas: Vec<FileInfo>, mod_time: OffsetDateTime, message: &str) {
        let err = SetDisks::find_file_info_in_quorum(&metas, &Some(mod_time), None, 3).expect_err(message);
        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    #[test]
    fn metadata_quorum_counts_first_valid_candidate_after_rejected_slots() {
        let time = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
        let good = metadata_quorum_test_fileinfo(time, 1);
        let mut stale = good.clone();
        stale.mod_time = Some(time - time::Duration::seconds(1));
        let metas = [FileInfo::default(), stale, good.clone(), good.clone()];
        let (winner, count) = SetDisks::find_file_info_in_quorum_with_copy_bound(&metas, &Some(time), None, 2)
            .expect("only the matching copies should vote");
        assert_eq!(winner.mod_time, good.mod_time);
        assert_eq!(count, 2);
    }

    #[test]
    fn metadata_quorum_stops_after_proving_majority_and_decode_floor() {
        let time = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
        let mut first = metadata_quorum_test_fileinfo(time, 1);
        first.erasure = FileInfo::new("bucket/object", 5, 1).erasure;
        let metas: Vec<_> = (1..=6)
            .map(|index| {
                let mut meta = first.clone();
                meta.erasure.index = index;
                meta
            })
            .collect();

        let (selected, copies) = SetDisks::find_file_info_in_quorum_with_copy_bound(&metas, &Some(time), None, 3)
            .expect("matching metadata should reach quorum");
        assert_eq!(selected.erasure.index, 1);
        assert_eq!(copies, 5, "count through the decode floor, then skip the remaining comparison");
    }

    #[test]
    fn mixed_modtimes_prefer_newest_tied_vote_with_inline_or_heap_slots() {
        let older = OffsetDateTime::UNIX_EPOCH - time::Duration::seconds(2);
        let newer = older + time::Duration::seconds(1);
        for disk_count in [MAX_ERASURE_SET_DRIVE_COUNT, MAX_ERASURE_SET_DRIVE_COUNT + 2] {
            let mut times = vec![Some(older), Some(newer), Some(older), Some(newer)];
            times.resize(disk_count, None);
            assert_eq!(SetDisks::common_time_and_occurrence(&times), (Some(newer), 2));
            assert_eq!(SetDisks::common_time(&times, 3), None);
        }
    }

    #[test]
    fn mixed_modtimes_keep_utc_representation_and_count_all_majority_votes() {
        let utc = OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(5);
        let offset = time::UtcOffset::from_hms(1, 0, 0).expect("valid fixed offset");
        let same_instant = utc.to_offset(offset);
        let other = utc + time::Duration::seconds(1);
        let times = [Some(same_instant), Some(utc), Some(utc), Some(other), Some(utc)];
        let (winner, count) = SetDisks::common_time_and_occurrence(&times);
        let winner = winner.expect("a majority timestamp");
        assert_eq!(winner, utc);
        assert_eq!(winner.offset(), time::UtcOffset::UTC);
        assert_eq!(count, 4);

        let epoch = OffsetDateTime::UNIX_EPOCH;
        let times = [Some(epoch), Some(epoch), Some(epoch), Some(other), None];
        assert_eq!(SetDisks::common_time_and_occurrence(&times), (None, 3));
    }

    #[test]
    fn uniform_epoch_modtimes_have_votes_without_a_timestamp() {
        let times = [Some(OffsetDateTime::UNIX_EPOCH), None, Some(OffsetDateTime::UNIX_EPOCH)];
        assert_eq!(SetDisks::common_time_and_occurrence(&times), (None, 2));
        assert_eq!(SetDisks::common_time(&times, 2), None);
    }

    #[test]
    fn degraded_metadata_quorum_counts_only_replies_that_have_an_identity() {
        let newer = OffsetDateTime::from_unix_timestamp(1_700_000_002).expect("valid timestamp");
        let older = newer - time::Duration::seconds(1);
        let newer_meta = metadata_quorum_test_fileinfo(newer, 1);
        let older_meta = metadata_quorum_test_fileinfo(older, 2);
        let mut metas = [
            newer_meta.clone(),
            older_meta.clone(),
            newer_meta.clone(),
            older_meta,
            newer_meta,
        ];
        for (slot, metadata) in metas.iter_mut().take(4).enumerate() {
            metadata.erasure.index = slot + 1;
        }
        let errors = [None, None, None, None, Some(DiskError::DiskNotFound)];
        let (_, selected) = SetDisks::pick_degraded_latest_fileinfo(&vec![None; 5], &metas, &errors, 2, 3)
            .expect("older metadata has read quorum and newer metadata lacks write quorum");
        assert_eq!(selected.mod_time, Some(older));
    }

    #[test]
    fn degraded_metadata_quorum_preserves_disk_order_and_rejects_a_split_latest_generation() {
        let latest = OffsetDateTime::from_unix_timestamp(1_700_000_002).expect("valid timestamp");
        let older = latest - time::Duration::seconds(1);
        let data_dir = Uuid::new_v4();
        let mut metas: Vec<_> = ["latest", "first", "second", "second", "first", "offline"]
            .into_iter()
            .enumerate()
            .map(|(slot, etag)| {
                let mut meta = metadata_quorum_test_fileinfo(if slot == 0 { latest } else { older }, slot + 1);
                meta.data_dir = Some(data_dir);
                meta.erasure = FileInfo::new("bucket/object", 4, 2).erasure;
                meta.erasure.index = slot + 1;
                meta.metadata.insert("etag".to_owned(), etag.to_owned());
                meta
            })
            .collect();
        let disks = vec![None; 6];
        let errs = [None, None, None, None, None, Some(DiskError::DiskNotFound)];
        let (_, selected) = SetDisks::pick_degraded_latest_fileinfo(&disks, &metas, &errs, 2, 3)
            .expect("equal older groups are ordered by first disk");
        assert_eq!(selected.metadata.get("etag").map(String::as_str), Some("first"));

        metas[5].mod_time = Some(latest);
        assert!(matches!(
            SetDisks::pick_degraded_latest_fileinfo(&disks, &metas, &[None, None, None, None, None, None], 2, 3),
            Err(DiskError::ErasureReadQuorum)
        ));
    }

    #[test]
    fn metadata_quorum_fallback_can_select_a_different_version_stack_shape() {
        let time = OffsetDateTime::from_unix_timestamp(1_700_000_000).expect("valid timestamp");
        let mut first = metadata_quorum_test_fileinfo(time, 1);
        first.num_versions = 1;
        let mut other = first.clone();
        other.num_versions = 2;
        other.successor_mod_time = Some(time + time::Duration::seconds(1));

        let selected = SetDisks::find_file_info_in_quorum(&[first, other.clone(), other], &Some(time), None, 2)
            .expect("version-stack shape with quorum");
        assert_eq!(selected.num_versions, 2);
        assert_eq!(selected.successor_mod_time, Some(time + time::Duration::seconds(1)));
        assert!(!selected.is_latest);
    }

    #[test]
    fn metadata_quorum_retains_the_first_shape_with_nonconsecutive_votes() {
        let time = OffsetDateTime::UNIX_EPOCH;
        let first = metadata_quorum_test_fileinfo(time, 1);
        let mut other = first.clone();
        other.num_versions = first.num_versions + 1;
        other.successor_mod_time = Some(time + time::Duration::seconds(1));

        let (selected, votes) = SetDisks::find_file_info_in_quorum_with_copy_bound(
            &[first.clone(), other.clone(), other, first.clone()],
            &Some(time),
            None,
            2,
        )
        .expect("the first version-stack shape has quorum");
        assert_eq!(votes, 4);
        assert_eq!(selected.num_versions, first.num_versions);
        assert_eq!(selected.successor_mod_time, first.successor_mod_time);
    }

    #[test]
    fn metadata_quorum_tie_keeps_disk_order_with_inline_or_heap_slots() {
        let mod_time = OffsetDateTime::UNIX_EPOCH;
        let mut first = metadata_quorum_test_fileinfo(mod_time, 1);
        first.metadata.insert("etag".to_owned(), "first".to_owned());
        let mut second = first.clone();
        second.metadata.insert("etag".to_owned(), "second".to_owned());
        for disks in [4, MAX_ERASURE_SET_DRIVE_COUNT, MAX_ERASURE_SET_DRIVE_COUNT + 2] {
            let metas: Vec<_> = (0..disks)
                .map(|slot| if slot % 2 == 0 { first.clone() } else { second.clone() })
                .collect();
            let selected = SetDisks::find_file_info_in_quorum(&metas, &Some(mod_time), None, disks / 2)
                .expect("each identity has read quorum");
            assert_eq!(selected.get_etag().as_deref(), Some("first"));
        }
    }

    #[test]
    fn common_etag_uniform_votes_do_not_count_missing_slots() {
        let etags = [None, Some(""), None, Some("")];
        assert_eq!(SetDisks::common_etags(&etags), (Some(""), 2));
        assert_eq!(SetDisks::common_etag(&etags, 3), None);
    }

    #[test]
    fn mixed_etags_count_later_matches_after_the_first_dissent() {
        let etags = [
            Some("first"),
            None,
            Some("first"),
            Some("first"),
            Some("first"),
            Some("second"),
            Some("first"),
        ];
        assert_eq!(SetDisks::common_etags(&etags), (Some("first"), 5));
        assert_eq!(SetDisks::common_etag(&etags, 6), None);
    }

    #[test]
    fn metadata_quorum_covers_etag_fallback_and_object_quorum_failures() {
        let mut parts_metadata = (1..=3)
            .map(|index| {
                let mut fi = metadata_quorum_test_fileinfo(OffsetDateTime::now_utc(), index);
                fi.mod_time = None;
                fi
            })
            .collect::<Vec<_>>();
        parts_metadata[2]
            .metadata
            .insert("etag".to_string(), "minority-etag".to_string());
        let errs = vec![None; parts_metadata.len()];
        let disks = vec![None; parts_metadata.len()];

        let (_online, mod_time, etag) = SetDisks::list_online_disks(&disks, &parts_metadata, &errs, 2);
        assert!(mod_time.is_none());
        assert_eq!(etag, Some("object-etag"));

        let zero_parity = SetDisks::object_quorum_from_meta(&parts_metadata, &errs, 0)
            .expect("zero default parity should require all metadata shards");
        assert_eq!(zero_parity, (3, 3));

        let invalid = vec![FileInfo::default(); 4];
        let err = SetDisks::object_quorum_from_meta(&invalid, &vec![None; 4], 2)
            .expect_err("invalid metadata without a common parity must fail closed");
        // A full set of healthy replies whose metadata cannot be reconciled is
        // corrupt (heal-actionable), not a retryable quorum outage (rustfs#5801).
        assert_eq!(err, DiskError::FileCorrupt);
    }

    #[test]
    fn metadata_quorum_map_digest_matches_sorted_entries_across_scratch_capacity() {
        for count in [0_usize, 8, 9, 40] {
            let mut entries: HashMap<_, _> = (0..count)
                .rev()
                .map(|index| (format!("x-amz-meta-{index:02}"), format!("value-{index:02}")))
                .collect();
            entries.insert(
                format!("{}{}", http::MINIO_INTERNAL_PREFIX, http::SUFFIX_REPLICATION_STATUS),
                "noise".to_owned(),
            );
            let mut actual = Sha256::new();
            SetDisks::update_hash_quorum_metadata_map(&mut actual, &entries);

            let mut expected = Sha256::new();
            expected.update(count.to_le_bytes());
            for index in 0..count {
                SetDisks::update_hash_str(&mut expected, &format!("x-amz-meta-{index:02}"));
                SetDisks::update_hash_str(&mut expected, &format!("value-{index:02}"));
            }
            assert_eq!(actual.finalize(), expected.finalize());
        }
    }

    #[test]
    fn part_checksum_quorum_hash_is_independent_of_map_order() {
        let mut left = metadata_quorum_test_fileinfo(OffsetDateTime::UNIX_EPOCH, 1);
        let mut right = left.clone();
        for count in [0, 4, 5, 12] {
            let pairs = (0..count).map(|index| (format!("algorithm-{index}"), format!("value-{index}")));
            left.parts[0].checksums = Some(pairs.clone().collect());
            right.parts[0].checksums = Some(pairs.rev().collect());
            assert_eq!(SetDisks::file_info_quorum_hash(&left), SetDisks::file_info_quorum_hash(&right));
        }
    }

    #[test]
    fn fileinfo_quorum_hash_includes_optional_checksums_and_ignores_replication_noise() {
        let mod_time = OffsetDateTime::now_utc();
        let mut left = metadata_quorum_test_fileinfo(mod_time, 1);
        left.mode = Some(0o640);
        left.written_by_version = Some(42);
        left.checksum = Some(Bytes::from_static(b"object-checksum"));
        left.parts[0].index = Some(Bytes::from_static(b"part-index"));
        left.parts[0].error = Some("repair-pending".to_string());
        left.parts[0].checksums = Some(HashMap::from([
            ("sha256".to_string(), "left".to_string()),
            ("crc32".to_string(), "right".to_string()),
        ]));
        left.metadata.insert(
            format!("{}{}", http::RUSTFS_INTERNAL_PREFIX, http::SUFFIX_REPLICATION_STATUS),
            "replica-a".to_string(),
        );

        let mut right = left.clone();
        right.parts[0].checksums = Some(HashMap::from([
            ("crc32".to_string(), "right".to_string()),
            ("sha256".to_string(), "left".to_string()),
        ]));
        right.metadata.insert(
            format!("{}{}", http::MINIO_INTERNAL_PREFIX, http::SUFFIX_REPLICATION_STATUS),
            "replica-b".to_string(),
        );
        assert_eq!(
            SetDisks::file_info_quorum_hash(&left),
            SetDisks::file_info_quorum_hash(&right),
            "checksum map ordering and replication metadata must not split quorum identity"
        );

        right.parts[0]
            .checksums
            .as_mut()
            .expect("checksums should exist")
            .insert("sha256".to_string(), "changed".to_string());
        assert_ne!(SetDisks::file_info_quorum_hash(&left), SetDisks::file_info_quorum_hash(&right));
    }

    #[test]
    fn decode_geometry_is_required_for_fileinfo_quorum_selection() {
        let mod_time = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp");
        let mut base = metadata_quorum_test_fileinfo(mod_time, 1);
        base.erasure.block_size = 64 * 1024;
        let mut same_layout = vec![base; 3];
        for (index, fi) in same_layout.iter_mut().enumerate() {
            fi.erasure.index = index + 1;
        }
        let mut different_layout = same_layout[2].clone();
        different_layout.erasure.block_size = 256 * 1024;

        assert_eq!(
            SetDisks::file_info_quorum_hash(&same_layout[0]),
            SetDisks::file_info_quorum_hash(&different_layout),
            "the compatibility hash remains unchanged when only decode geometry differs"
        );

        same_layout[2] = different_layout;
        let selected = SetDisks::find_file_info_in_quorum(&same_layout, &Some(mod_time), None, 2)
            .expect("the two matching geometries should form a quorum");
        assert_eq!(selected.erasure.block_size, 64 * 1024);
        let err = SetDisks::find_file_info_in_quorum(&same_layout, &Some(mod_time), None, 3)
            .expect_err("mixed block sizes must never be combined into a quorum");
        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    #[test]
    fn purge_pending_quorum_hash_keeps_erasure_layouts_separate() {
        let mod_time = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp");
        let version_id = Uuid::new_v4();
        let data_dir = Uuid::new_v4();
        let mut honest = FileInfo::new("bucket/object", 5, 1);
        honest.name = "bucket/object".to_string();
        honest.version_id = Some(version_id);
        honest.data_dir = Some(data_dir);
        honest.mod_time = Some(mod_time);
        honest.size = 1;
        honest.deleted = true;
        honest.add_object_part(1, "part-etag".to_string(), 1, Some(mod_time), 1, None, None);

        let mut parts_metadata = (1..=6)
            .map(|index| {
                let mut metadata = honest.clone();
                metadata.erasure.index = index;
                metadata
            })
            .collect::<Vec<_>>();
        let mut tampered_layout = FileInfo::new("bucket/object", 3, 3).erasure;
        tampered_layout.index = 1;
        parts_metadata[0].erasure = tampered_layout;
        let errs = vec![None; 6];

        assert_eq!(
            SetDisks::object_quorum_from_meta(&parts_metadata, &errs, 3)
                .expect("five honest EC:1 payload copies should determine object quorum"),
            (5, 5)
        );
        let selected = SetDisks::find_file_info_in_quorum(&parts_metadata, &Some(mod_time), None, 5)
            .expect("the five matching EC:1 payload copies should determine metadata identity");
        assert_eq!(selected.erasure.data_blocks, 5);
        assert_eq!(selected.erasure.parity_blocks, 1);
    }

    #[test]
    fn quorum_helpers_reject_zero_quorum_and_shuffle_check_parts_by_distribution() {
        let err = SetDisks::find_file_info_in_quorum(&[], &None, None, 0).expect_err("zero quorum cannot select metadata");
        assert_eq!(err, DiskError::ErasureReadQuorum);

        assert_eq!(SetDisks::shuffle_check_parts(&[2, 1, 0], &[]), vec![2, 1, 0]);
        assert_eq!(SetDisks::shuffle_check_parts(&[2, 1, 0], &[3, 1, 2]), vec![1, 0, 2]);
    }

    #[test]
    fn quorum_metadata_identity_reports_the_first_named_reply() {
        assert_eq!(SetDisks::quorum_metadata_identity(&[]), ("", "", None));

        let unnamed = FileInfo {
            volume: "fallback-bucket".to_string(),
            ..Default::default()
        };
        assert_eq!(
            SetDisks::quorum_metadata_identity(std::slice::from_ref(&unnamed)),
            ("fallback-bucket", "", None),
            "an unnamed reply still identifies the bucket it came from"
        );

        let version = Uuid::new_v4();
        let mut named = FileInfo::new("bucket/object", 5, 1);
        named.volume = "bucket".to_string();
        named.name = "object".to_string();
        named.version_id = Some(version);
        assert_eq!(
            SetDisks::quorum_metadata_identity(&[unnamed, named]),
            ("bucket", "object", Some(version)),
            "the first named reply is the identity used for correlation"
        );
    }

    #[test]
    fn metadata_quorum_uses_simple_majority_for_transitioned_objects() {
        let parts_metadata = (1..=6).map(transition_metadata_quorum_fileinfo).collect::<Vec<_>>();
        let errs = vec![None; parts_metadata.len()];

        let parities = SetDisks::list_object_parities(&parts_metadata, &errs);
        let quorum = SetDisks::object_quorum_from_meta(&parts_metadata, &errs, 1)
            .expect("transitioned metadata should resolve object quorum");

        assert_eq!(parities.as_slice(), &[2; 6]);
        assert_eq!(quorum, (4, 4));
    }

    #[test]
    fn find_file_info_in_quorum_rejects_encrypted_plain_metadata_split() {
        let mod_time = OffsetDateTime::now_utc();
        let mut encrypted_a = metadata_quorum_test_fileinfo(mod_time, 1);
        let mut encrypted_b = metadata_quorum_test_fileinfo(mod_time, 2);
        let plain = metadata_quorum_test_fileinfo(mod_time, 3);
        encrypted_a
            .metadata
            .insert("x-rustfs-encryption-key".to_string(), "encrypted-key".to_string());
        encrypted_b
            .metadata
            .insert("x-rustfs-encryption-key".to_string(), "encrypted-key".to_string());

        expect_metadata_quorum_error(
            vec![encrypted_a, encrypted_b, plain],
            mod_time,
            "mixed encrypted and plain metadata must not reach quorum",
        );
    }

    #[test]
    fn find_file_info_in_quorum_rejects_compressed_plain_metadata_split() {
        let mod_time = OffsetDateTime::now_utc();
        let mut compressed_a = metadata_quorum_test_fileinfo(mod_time, 1);
        let mut compressed_b = metadata_quorum_test_fileinfo(mod_time, 2);
        let plain = metadata_quorum_test_fileinfo(mod_time, 3);
        http::insert_str(&mut compressed_a.metadata, http::SUFFIX_COMPRESSION, "lz4".to_string());
        http::insert_str(&mut compressed_b.metadata, http::SUFFIX_COMPRESSION, "lz4".to_string());

        expect_metadata_quorum_error(
            vec![compressed_a, compressed_b, plain],
            mod_time,
            "mixed compressed and plain metadata must not reach quorum",
        );
    }

    #[test]
    fn find_file_info_in_quorum_rejects_remote_local_metadata_split() {
        let mod_time = OffsetDateTime::now_utc();
        let mut remote = metadata_quorum_test_fileinfo(mod_time, 1);
        let local_a = metadata_quorum_test_fileinfo(mod_time, 2);
        let local_b = metadata_quorum_test_fileinfo(mod_time, 3);
        remote.transition_status = TRANSITION_COMPLETE.to_string();
        remote.transition_tier = "WARM".to_string();
        remote.transitioned_objname = "remote/object".to_string();
        remote.transition_version_id = Some(Uuid::new_v4());

        expect_metadata_quorum_error(
            vec![remote, local_a, local_b],
            mod_time,
            "mixed remote and local metadata must not reach quorum",
        );
    }

    async fn shuffle_test_disks(tempdir: &tempfile::TempDir, count: usize) -> Vec<Option<DiskStore>> {
        let endpoint =
            Endpoint::try_from(tempdir.path().to_str().expect("tempdir path should be utf8")).expect("endpoint should parse");
        let disk = new_disk(
            &endpoint,
            &DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("disk should be created");
        // The shuffle only inspects Some/None and clones the Arc handle, so
        // one shared disk handle per slot is sufficient.
        (0..count).map(|_| Some(disk.clone())).collect()
    }

    fn shuffle_fixture(consistent: bool) -> (FileInfo, Vec<FileInfo>) {
        let mut fi = FileInfo::new("bucket/object", 2, 1);
        fi.mod_time = Some(time::OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp"));
        fi.size = 1;
        fi.add_object_part(1, String::new(), 1, None, 1, None, None);

        let slots = fi.erasure.distribution.len();
        let parts = (0..slots)
            .map(|k| {
                let mut part_fi = fi.clone();
                part_fi.erasure.index = if consistent {
                    fi.erasure.distribution[k]
                } else {
                    // Misplace every source so the by-index pass is rejected
                    // and the mod-time fallback placement runs instead.
                    fi.erasure.distribution[(k + 1) % slots]
                };
                part_fi
            })
            .collect();
        (fi, parts)
    }

    #[tokio::test]
    async fn owned_shuffle_matches_borrowing_variant_when_consistent() {
        let tempdir = tempfile::tempdir().expect("tempdir should be created");
        let (mut fi, mut parts) = shuffle_fixture(true);
        fi.erasure.distribution = vec![3, 1, 2];
        for (part, &slot) in parts.iter_mut().zip(&fi.erasure.distribution) {
            part.erasure.distribution.clone_from(&fi.erasure.distribution);
            part.erasure.index = slot;
        }
        let disks = shuffle_test_disks(&tempdir, parts.len()).await;
        let disk_storage = disks.as_ptr();
        let metadata_storage = parts.as_ptr();

        let (expected_disks, expected_parts) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&disks, &parts, &fi);
        let (owned_disks, owned_parts) = SetDisks::shuffle_disks_and_parts_metadata_by_index_owned(disks, parts, &fi);

        assert_eq!(owned_disks.as_ptr(), disk_storage, "reuse the physical disk slot buffer");
        assert_eq!(owned_parts.as_ptr(), metadata_storage, "reuse the metadata slot buffer");

        assert_eq!(owned_parts, expected_parts, "owned shuffle must place identical metadata");
        let expected_slots: Vec<bool> = expected_disks.iter().map(Option::is_some).collect();
        let owned_slots: Vec<bool> = owned_disks.iter().map(Option::is_some).collect();
        assert_eq!(owned_slots, expected_slots, "owned shuffle must fill identical disk slots");
    }

    #[tokio::test]
    async fn owned_shuffle_matches_borrowing_variant_on_fallback() {
        let tempdir = tempfile::tempdir().expect("tempdir should be created");
        let (fi, parts) = shuffle_fixture(false);
        let disks = shuffle_test_disks(&tempdir, parts.len()).await;

        let (expected_disks, expected_parts) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&disks, &parts, &fi);
        let (owned_disks, owned_parts) = SetDisks::shuffle_disks_and_parts_metadata_by_index_owned(disks, parts, &fi);

        assert_eq!(owned_parts, expected_parts, "fallback placement must match the borrowing variant");
        let expected_slots: Vec<bool> = expected_disks.iter().map(Option::is_some).collect();
        let owned_slots: Vec<bool> = owned_disks.iter().map(Option::is_some).collect();
        assert_eq!(owned_slots, expected_slots, "fallback disk slots must match the borrowing variant");
    }

    #[tokio::test]
    async fn owned_shuffle_preserves_fresh_put_metadata() {
        let tempdir = tempfile::tempdir().expect("tempdir should be created");
        let fi = FileInfo::new("bucket/object", 2, 1);
        let parts = vec![fi.clone(); fi.erasure.distribution.len()];
        let disks = shuffle_test_disks(&tempdir, parts.len()).await;

        let (owned_disks, owned_parts) = SetDisks::shuffle_disks_and_parts_metadata_by_index_owned(disks, parts, &fi);

        assert!(owned_disks.iter().all(Option::is_some), "fresh PUT must retain every online disk");
        assert_eq!(
            owned_parts,
            vec![fi; owned_disks.len()],
            "fresh PUT metadata with pending shard indexes must survive init fallback"
        );
    }

    // backlog#949: corrupt/adversarial distribution values (0 or > N) must not
    // trigger a `usize` underflow / out-of-bounds panic in the shuffle helpers.
    #[test]
    fn shuffle_parts_metadata_survives_corrupt_distribution() {
        let parts = vec![FileInfo::default(); 4];
        // distribution[0] = 0 underflows; distribution[1] = 9 is out of range.
        let result = SetDisks::shuffle_parts_metadata(&parts, &[0, 9, 3, 4]);
        assert_eq!(result.len(), parts.len(), "output length must be preserved");
    }

    #[test]
    fn shuffle_check_parts_survives_corrupt_distribution() {
        let errs = vec![10usize, 20, 30, 40];
        let result = SetDisks::shuffle_check_parts(&errs, &[0, 9, 3, 4]);
        assert_eq!(result.len(), errs.len(), "output length must be preserved");
        // In-range entries are still placed; corrupt ones are safely skipped.
        assert_eq!(result[2], 30, "distribution[2]=3 places errs[2] into slot 2");
        assert_eq!(result[3], 40, "distribution[3]=4 places errs[3] into slot 3");
    }

    #[tokio::test]
    async fn shuffle_disks_survives_corrupt_distribution() {
        let tempdir = tempfile::tempdir().expect("tempdir should be created");
        let disks = shuffle_test_disks(&tempdir, 4).await;
        // distribution[0] = 0 underflows; distribution[1] = 9 is out of range.
        let result = SetDisks::shuffle_disks(&disks, &[0, 9, 3, 4]);
        assert_eq!(result.len(), disks.len(), "output length must be preserved");
    }

    #[tokio::test]
    async fn owned_disk_shuffle_matches_borrowing_variant() {
        let first_dir = tempfile::tempdir().expect("first tempdir should be created");
        let second_dir = tempfile::tempdir().expect("second tempdir should be created");
        let first = shuffle_test_disks(&first_dir, 1).await.pop().unwrap();
        let second = shuffle_test_disks(&second_dir, 1).await.pop().unwrap();

        for len in [4, 8, MAX_ERASURE_SET_DRIVE_COUNT, MAX_ERASURE_SET_DRIVE_COUNT + 1] {
            let mut disks = vec![None; len];
            disks[0].clone_from(&first);
            disks[2].clone_from(&second);
            let rotation: Vec<_> = (3..=len).chain(1..=2).collect();
            let identity: Vec<_> = (1..=len).collect();
            let mut non_cyclic = identity.clone();
            non_cyclic.swap(0, 2);
            let invalid = [3, 3, 0, len + 1];

            for distribution in [&[][..], &identity, &rotation, &non_cyclic, &invalid] {
                let expected = SetDisks::shuffle_disks(&disks, distribution);
                let input = disks.clone();
                let input_allocation = input.as_ptr();

                let actual = SetDisks::shuffle_disks_owned(input, distribution);

                assert_eq!(actual.len(), expected.len(), "the disk count must be preserved");
                if len <= MAX_ERASURE_SET_DRIVE_COUNT {
                    assert_eq!(actual.as_ptr(), input_allocation, "normal set widths reuse the disk vector");
                }
                for (actual, expected) in actual.iter().zip(&expected) {
                    match (actual, expected) {
                        (Some(actual), Some(expected)) => assert!(std::sync::Arc::ptr_eq(actual, expected)),
                        (None, None) => {}
                        _ => panic!("owned shuffle differs from the borrowed placement"),
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn shuffle_disks_and_parts_metadata_survives_corrupt_distribution() {
        let tempdir = tempfile::tempdir().expect("tempdir should be created");
        let (mut fi, parts) = shuffle_fixture(true);
        let slots = parts.len();

        // Corrupt the selected FileInfo's distribution: a `0` (underflow) and an
        // out-of-range value. Length and `erasure.index` stay well-formed so the
        // corruption is only in the distribution values.
        fi.erasure.distribution = vec![0; slots];
        fi.erasure.distribution[0] = slots + 5;

        let disks = shuffle_test_disks(&tempdir, slots).await;

        // None of these must panic on the corrupt distribution.
        let (d1, _) = SetDisks::shuffle_disks_and_parts_metadata(&disks, &parts, &fi);
        assert_eq!(d1.len(), disks.len());
        let (d2, _) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&disks, &parts, &fi);
        assert_eq!(d2.len(), disks.len());
        let (d3, _) = SetDisks::shuffle_disks_and_parts_metadata_by_index_owned(disks, parts, &fi);
        assert_eq!(d3.len(), slots);
    }

    #[tokio::test]
    async fn shuffle_variants_skip_missing_disks_and_invalid_metadata() {
        let tempdir = tempfile::tempdir().expect("tempdir should be created");
        let (fi, mut parts) = shuffle_fixture(true);
        let mut disks = shuffle_test_disks(&tempdir, parts.len()).await;
        disks[0] = None;
        parts[1] = FileInfo::default();

        let (by_index_disks, by_index_parts) = SetDisks::shuffle_disks_and_parts_metadata_by_index(&disks, &parts, &fi);
        assert!(
            by_index_disks.iter().filter(|disk| disk.is_some()).count() <= disks.iter().filter(|disk| disk.is_some()).count()
        );
        assert!(by_index_parts.iter().any(|part| !part.is_valid()));

        let (fallback_disks, fallback_parts) = SetDisks::shuffle_disks_and_parts_metadata(&disks, &parts, &fi);
        assert!(fallback_disks.iter().any(Option::is_none));
        assert!(fallback_parts.iter().any(|part| !part.is_valid()));
    }

    #[test]
    fn target_delete_marker_version_metadata_is_included_in_quorum_hash() {
        let suffix = "replication-delete-marker-version-arn:rustfs:replication::target:bucket";
        assert!(SetDisks::is_replication_quorum_metadata_key(&format!(
            "{}{}",
            http::RUSTFS_INTERNAL_PREFIX,
            suffix
        )));
        assert!(SetDisks::is_replication_quorum_metadata_key(&format!(
            "{}{}",
            http::MINIO_INTERNAL_PREFIX,
            suffix
        )));
        assert!(!SetDisks::is_replication_quorum_metadata_key("x-rustfs-internal-unrelated"));

        let mut left = metadata_quorum_test_fileinfo(OffsetDateTime::now_utc(), 1);
        let mut right = left.clone();
        left.metadata
            .insert(format!("{}{}", http::RUSTFS_INTERNAL_PREFIX, suffix), "target-version-a".to_string());
        right
            .metadata
            .insert(format!("{}{}", http::MINIO_INTERNAL_PREFIX, suffix), "target-version-b".to_string());
        assert_ne!(SetDisks::file_info_quorum_hash(&left), SetDisks::file_info_quorum_hash(&right));

        let mut dual_prefixed = left.clone();
        dual_prefixed
            .metadata
            .insert(format!("{}{}", http::MINIO_INTERNAL_PREFIX, suffix), "target-version-a".to_string());
        assert_eq!(
            SetDisks::file_info_quorum_hash(&left),
            SetDisks::file_info_quorum_hash(&dual_prefixed),
            "compatible prefixes carrying the same mapping must share one identity"
        );
    }

    /// Guards the switch to `rustfs_utils::http::starts_with_ignore_ascii_case`:
    /// internal prefixes must keep matching case-insensitively, and keys shorter
    /// than the prefix must keep being rejected. Misclassifying either way leaks
    /// internal metadata into the quorum hash (or drops it out of it).
    #[test]
    fn internal_metadata_suffix_is_prefix_case_insensitive_and_rejects_short_keys() {
        assert_eq!(
            SetDisks::internal_metadata_suffix("X-RustFS-Internal-Replica-Status"),
            Some("Replica-Status"),
            "mixed-case RustFS prefix must match and preserve the suffix casing"
        );
        assert_eq!(
            SetDisks::internal_metadata_suffix("X-MINIO-INTERNAL-replica-status"),
            Some("replica-status"),
            "mixed-case MinIO prefix must match"
        );
        assert_eq!(SetDisks::internal_metadata_suffix(http::RUSTFS_INTERNAL_PREFIX), Some(""));

        // Keys shorter than either prefix, and non-internal keys, stay unmatched.
        assert_eq!(SetDisks::internal_metadata_suffix(""), None);
        assert_eq!(SetDisks::internal_metadata_suffix("x-rustfs-interna"), None);
        assert_eq!(SetDisks::internal_metadata_suffix("x-minio-interna"), None);
        assert_eq!(SetDisks::internal_metadata_suffix("x-amz-meta-custom"), None);

        // The suffix-prefix comparisons behind the classifier follow the same rules.
        assert!(SetDisks::is_replication_quorum_metadata_key(
            "X-RustFS-Internal-Replication-Reset-arn:rustfs:replication::target:bucket"
        ));
        assert!(SetDisks::is_replication_quorum_metadata_key(
            "X-Minio-Internal-Replication-Delete-Marker-Version-arn:rustfs:replication::target:bucket"
        ));
        assert!(!SetDisks::is_replication_quorum_metadata_key("x-rustfs-interna"));
        assert!(!SetDisks::is_replication_quorum_metadata_key("x-rustfs-internal-replication-res"));
    }

    /// rustfs#5801: parity counts outside [0, total_shards] come from corrupt
    /// or foreign metadata and must be treated as invalid entries instead of
    /// clamped values that poison `common_parity`'s occurrence counting.
    #[test]
    fn out_of_range_parity_is_treated_as_invalid_entry() {
        let mod_time = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp");
        let mut metas: Vec<FileInfo> = (0..4).map(|i| metadata_quorum_test_fileinfo(mod_time, i)).collect();
        for fi in &mut metas {
            fi.erasure.parity_blocks = usize::MAX;
        }
        let errs: Vec<Option<DiskError>> = vec![None; 4];

        let parities = SetDisks::list_object_parities(&metas, &errs);
        assert_eq!(parities.as_slice(), &[-1; 4], "garbage parity must not survive as a candidate");
    }

    /// rustfs#5801: when a read quorum of healthy disks answers but their
    /// parity values are irreconcilable, the object metadata is corrupt —
    /// return `FileCorrupt` (heal-actionable, non-retryable) instead of the
    /// retryable-looking `ErasureReadQuorum`.
    #[test]
    fn irreconcilable_parity_with_healthy_quorum_is_file_corrupt() {
        let mod_time = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp");
        let mut metas: Vec<FileInfo> = (0..4).map(|i| metadata_quorum_test_fileinfo(mod_time, i)).collect();
        for fi in &mut metas {
            fi.erasure.parity_blocks = usize::MAX;
        }
        let errs: Vec<Option<DiskError>> = vec![None; 4];

        let err = SetDisks::object_quorum_from_meta(&metas, &errs, 2).expect_err("garbage parity cannot form a quorum");
        assert_eq!(err, DiskError::FileCorrupt);
    }

    #[test]
    fn consistent_parity_below_its_data_shard_quorum_is_not_corruption() {
        for (drive_count, parity) in [(6, 2), (8, 2), (12, 4)] {
            let data = drive_count - parity;
            let mut metas = (1..=drive_count)
                .map(|index| {
                    let mut info = FileInfo::new("bucket/object", data, parity);
                    info.size = 1024;
                    info.erasure.index = index;
                    info
                })
                .collect::<Vec<_>>();
            let mut errs = vec![Some(DiskError::DiskNotFound); drive_count];
            errs[..data].fill(None);
            assert_eq!(
                SetDisks::object_quorum_from_meta(&metas, &errs, parity).expect("exact data quorum should resolve"),
                (data as i32, data as i32)
            );

            errs[data - 1] = Some(DiskError::DiskNotFound);
            assert_eq!(
                SetDisks::object_quorum_from_meta(&metas, &errs, parity).expect_err("one fewer shard cannot resolve"),
                DiskError::ErasureReadQuorum,
                "layout {drive_count}/{parity} has consistent metadata but insufficient shards"
            );

            metas[0].erasure.parity_blocks = usize::MAX;
            assert_eq!(
                SetDisks::object_quorum_from_meta(&metas, &errs, parity).expect_err("corrupt healthy replies must be rejected"),
                DiskError::FileCorrupt
            );
        }
    }

    #[test]
    fn parity_selection_cannot_lower_the_full_read_reply_threshold() {
        let parts: Vec<_> = (1..=8)
            .map(|index| {
                let mut info = FileInfo::new("bucket/object", 8, 0);
                info.size = 1024;
                info.erasure.index = index;
                info
            })
            .collect();
        let mut errs = [
            None,
            None,
            None,
            None,
            None,
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
        ];
        let Ok(quorum) = SetDisks::evaluate_object_quorum(&parts, &errs, 2) else {
            panic!("five live votes should select the zero-parity layout");
        };
        assert_eq!((quorum.read_quorum, quorum.write_quorum), (8, 8));
        assert_eq!(quorum.require_quorum(8, DiskError::ErasureReadQuorum), Err(DiskError::ErasureReadQuorum));

        errs.fill(None);
        let Ok(quorum) = SetDisks::evaluate_object_quorum(&parts, &errs, 2) else {
            panic!("eight live votes should select the zero-parity layout");
        };
        assert_eq!(quorum.require_quorum(8, DiskError::ErasureReadQuorum), Ok(()));
    }

    #[test]
    fn metadata_reply_count_preserves_majority_write_quorum() {
        let parts: Vec<_> = (1..=8)
            .map(|index| {
                let mut info = FileInfo::new("bucket/object", 4, 4);
                info.size = 1024;
                info.erasure.index = index;
                info
            })
            .collect();
        // A half-set tie can read, but writes need one additional reply.
        let mut errs = [
            None,
            None,
            None,
            None,
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
            Some(DiskError::Timeout),
        ];
        let Ok(quorum) = SetDisks::evaluate_object_quorum(&parts, &errs, 4) else {
            panic!("four live votes should select the EC 4+4 layout");
        };
        assert_eq!((quorum.read_quorum, quorum.write_quorum), (4, 5));
        assert_eq!(quorum.require_quorum(4, DiskError::ErasureReadQuorum), Ok(()));
        assert_eq!(
            quorum.require_quorum(5, DiskError::ErasureWriteQuorum),
            Err(DiskError::ErasureWriteQuorum)
        );

        errs[4] = None;
        let Ok(quorum) = SetDisks::evaluate_object_quorum(&parts, &errs, 4) else {
            panic!("five live votes should select the EC 4+4 layout");
        };
        assert_eq!(quorum.require_quorum(5, DiskError::ErasureWriteQuorum), Ok(()));
    }

    /// Too few healthy replies remains a genuine quorum condition where a
    /// retry may succeed once disks recover.
    #[test]
    fn insufficient_healthy_replies_stays_erasure_read_quorum() {
        let mod_time = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp");
        let mut metas: Vec<FileInfo> = (0..4).map(|i| metadata_quorum_test_fileinfo(mod_time, i)).collect();
        metas[0].erasure.parity_blocks = usize::MAX;
        let errs: Vec<Option<DiskError>> = vec![
            None,
            Some(DiskError::DiskNotFound),
            Some(DiskError::DiskNotFound),
            Some(DiskError::DiskNotFound),
        ];

        let err = SetDisks::object_quorum_from_meta(&metas, &errs, 2).expect_err("one healthy reply is below quorum");
        assert_eq!(err, DiskError::ErasureReadQuorum);
    }

    fn ec_fileinfo_with_layout(
        layout: (usize, usize),
        mod_time: OffsetDateTime,
        data_dir: Uuid,
        erasure_index: usize,
        etag: &str,
    ) -> FileInfo {
        let (data_blocks, parity_blocks) = layout;
        let mut fi = FileInfo::new("mp-1", data_blocks, parity_blocks);
        fi.volume = "jepsen".to_string();
        fi.name = "mp-1".to_string();
        fi.version_id = Some(Uuid::nil());
        fi.size = 4096;
        fi.mod_time = Some(mod_time);
        fi.data_dir = Some(data_dir);
        fi.metadata.insert("etag".to_string(), etag.to_string());
        fi.add_object_part(1, etag.to_string(), 4096, Some(mod_time), 4096, None, None);
        fi.erasure.index = erasure_index;
        fi
    }

    #[tokio::test]
    async fn may_have_incomplete_null_overwrite_allows_clean_absence_when_strictly_below_write_quorum() {
        let tempdir = tempfile::tempdir().expect("tempdir");
        let disks = shuffle_test_disks(&tempdir, 16).await;
        let set = SetDisks::new(
            "metadata-incomplete-overwrite-test".to_string(),
            std::sync::Arc::new(tokio::sync::RwLock::new(disks.clone())),
            16,
            4,
            0,
            0,
            Vec::new(),
            crate::layout::format::FormatV3::new(1, 1),
            Vec::new(),
        )
        .await;

        let t1 = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("t1");
        let t2 = OffsetDateTime::from_unix_timestamp(1_705_312_400).expect("t2");
        let v1_dir = Uuid::new_v4();
        let v2_dir = Uuid::new_v4();

        // 11 drives hold V1, 4 drives hold partial V2, 1 drive cleanly answers absence (4 + 1 = 5 < write_quorum = 12).
        let mut metas = Vec::with_capacity(16);
        for slot in 0..16 {
            if slot < 11 {
                metas.push(ec_fileinfo_with_layout((12, 4), t1, v1_dir, slot + 1, "etag-v1"));
            } else if slot < 15 {
                metas.push(ec_fileinfo_with_layout((12, 4), t2, v2_dir, slot + 1, "etag-v2"));
            } else {
                metas.push(FileInfo::default());
            }
        }

        for clean_absence in [
            DiskError::FileNotFound,
            DiskError::FileVersionNotFound,
            DiskError::VolumeNotFound,
        ] {
            let mut errs = vec![None; 16];
            errs[15] = Some(clean_absence.clone());
            assert!(
                set.may_have_incomplete_null_overwrite("jepsen", "", &disks, &metas, &errs),
                "clean absence {clean_absence:?} with 4 V2 + 1 absent < 12 must allow rollback"
            );
        }

        for non_absence in [
            DiskError::DiskNotFound,
            DiskError::Timeout,
            DiskError::FileCorrupt,
            DiskError::Unexpected,
        ] {
            let mut errs = vec![None; 16];
            errs[15] = Some(non_absence.clone());
            assert!(
                !set.may_have_incomplete_null_overwrite("jepsen", "", &disks, &metas, &errs),
                "non-absence error {non_absence:?} must fail closed"
            );
        }

        // Invalid FileInfo on a supposedly error-free slot must fail closed.
        assert!(
            !set.may_have_incomplete_null_overwrite("jepsen", "", &disks, &metas, &vec![None; 16]),
            "invalid default FileInfo with err=None must fail closed"
        );

        // Genuinely nonexistent object (all 16 FileNotFound) must not trigger rollback.
        let all_missing_metas = vec![FileInfo::default(); 16];
        let all_missing_errs = vec![Some(DiskError::FileNotFound); 16];
        assert!(
            !set.may_have_incomplete_null_overwrite("jepsen", "", &disks, &all_missing_metas, &all_missing_errs),
            "all-absent object must return false"
        );

        // Linearizability guard: 4 V1 + 8 V2 + 4 FileNotFound => 8 + 4 = 12 >= write_quorum(12) must fail closed.
        let mut ambiguous_metas = Vec::with_capacity(16);
        let mut ambiguous_errs = vec![None; 16];
        for (slot, err_slot) in ambiguous_errs.iter_mut().enumerate() {
            if slot < 4 {
                ambiguous_metas.push(ec_fileinfo_with_layout((12, 4), t1, v1_dir, slot + 1, "etag-v1"));
            } else if slot < 12 {
                ambiguous_metas.push(ec_fileinfo_with_layout((12, 4), t2, v2_dir, slot + 1, "etag-v2"));
            } else {
                ambiguous_metas.push(FileInfo::default());
                *err_slot = Some(DiskError::FileNotFound);
            }
        }
        assert!(
            !set.may_have_incomplete_null_overwrite("jepsen", "", &disks, &ambiguous_metas, &ambiguous_errs),
            "8 V2 + 4 absent reaches write_quorum(12) and must fail closed"
        );

        // Replacement-drive linearizability guard on 6-drive EC:3 (write_quorum = 4):
        // 2 V1 + 2 V2 + 2 FileNotFound => 2 + 2 = 4 >= 4 must fail closed, while 3 V1 + 2 V2 + 1 FileNotFound => 3 < 4 allows rollback.
        let disks6 = disks[..6].to_vec();
        let set6 = SetDisks::new(
            "metadata-incomplete-overwrite-ec3-test".to_string(),
            std::sync::Arc::new(tokio::sync::RwLock::new(disks6.clone())),
            6,
            3,
            0,
            0,
            Vec::new(),
            crate::layout::format::FormatV3::new(1, 1),
            Vec::new(),
        )
        .await;
        let ec3_metas = vec![
            ec_fileinfo_with_layout((3, 3), t1, v1_dir, 1, "etag-v1"),
            ec_fileinfo_with_layout((3, 3), t1, v1_dir, 2, "etag-v1"),
            ec_fileinfo_with_layout((3, 3), t2, v2_dir, 3, "etag-v2"),
            ec_fileinfo_with_layout((3, 3), t2, v2_dir, 4, "etag-v2"),
            FileInfo::default(),
            FileInfo::default(),
        ];
        let ec3_errs_two_missing = vec![
            None,
            None,
            None,
            None,
            Some(DiskError::FileNotFound),
            Some(DiskError::FileNotFound),
        ];
        assert!(
            !set6.may_have_incomplete_null_overwrite("jepsen", "", &disks6, &ec3_metas, &ec3_errs_two_missing),
            "2 V2 + 2 replaced drives reaches write_quorum(4) and must fail closed"
        );

        let mut ec3_metas_one_missing = ec3_metas;
        ec3_metas_one_missing[4] = ec_fileinfo_with_layout((3, 3), t1, v1_dir, 5, "etag-v1");
        let ec3_errs_one_missing = vec![None, None, None, None, None, Some(DiskError::FileNotFound)];
        assert!(
            set6.may_have_incomplete_null_overwrite("jepsen", "", &disks6, &ec3_metas_one_missing, &ec3_errs_one_missing),
            "3 V1 + 2 V2 + 1 absent proves V2 <= 3 < write_quorum(4)"
        );
    }

    #[tokio::test]
    async fn discover_incomplete_overwrite_rollbacks_recovers_split_with_clean_absence() {
        let bucket = "jepsen";
        let object = "mp-1";
        let mut tempdirs = Vec::with_capacity(6);
        let mut disks = Vec::with_capacity(6);
        for _ in 0..6 {
            let dir = tempfile::tempdir().expect("disk tempdir");
            let endpoint = Endpoint::try_from(dir.path().to_str().expect("utf8 tempdir")).expect("endpoint should parse");
            let disk = new_disk(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("disk should initialize");
            disk.make_volume(bucket).await.expect("bucket volume");
            tempdirs.push(dir);
            disks.push(Some(disk));
        }

        let set = SetDisks::new(
            "metadata-discover-absence-test".to_string(),
            std::sync::Arc::new(tokio::sync::RwLock::new(disks.clone())),
            6,
            2,
            0,
            0,
            Vec::new(),
            crate::layout::format::FormatV3::new(1, 1),
            Vec::new(),
        )
        .await;

        let t1 = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("t1");
        let t2 = OffsetDateTime::from_unix_timestamp(1_705_312_400).expect("t2");
        let v1_dir = Uuid::new_v4();
        let v2_dir = Uuid::new_v4();

        // 6-drive EC:2 (read_quorum = 4, write_quorum = 4):
        // Slots 0..3 hold V1; slots 3..5 hold uncommitted V2 with `<v1_dir>/xl.meta.bkp`; slot 5 is FileNotFound.
        let mut parts_metadata = Vec::with_capacity(6);
        let mut errs = vec![None; 6];
        let mut abort_receipts = Vec::new();
        for slot in 0..6 {
            let v1 = ec_fileinfo_with_layout((4, 2), t1, v1_dir, slot + 1, "etag-v1");
            let shard_len = usize::try_from(v1.erasure.shard_file_size(v1.size)).expect("shard len");
            let mut v1_meta = rustfs_filemeta::FileMeta::new();
            v1_meta.add_version(v1).expect("v1 filemeta");
            let v1_bytes = v1_meta.marshal_msg().expect("marshal v1");

            if slot < 3 {
                let obj_dir = tempdirs[slot].path().join(bucket).join(object);
                std::fs::create_dir_all(obj_dir.join(v1_dir.to_string())).expect("v1 dir");
                std::fs::write(obj_dir.join(crate::disk::STORAGE_FORMAT_FILE), &v1_bytes).expect("write v1 xl.meta");
                std::fs::write(obj_dir.join(v1_dir.to_string()).join("part.1"), vec![0x11; shard_len]).expect("write v1 part");
                parts_metadata.push(
                    rustfs_filemeta::get_file_info(
                        &v1_bytes,
                        bucket,
                        object,
                        "",
                        rustfs_filemeta::FileInfoOpts {
                            data: false,
                            include_free_versions: false,
                            include_part_checksums: false,
                        },
                    )
                    .expect("decode v1"),
                );
            } else if slot < 5 {
                let v2 = ec_fileinfo_with_layout((4, 2), t2, v2_dir, slot + 1, "etag-v2");
                let mut v2_meta = rustfs_filemeta::FileMeta::new();
                v2_meta.add_version(v2).expect("v2 filemeta");
                let v2_bytes = v2_meta.marshal_msg().expect("marshal v2");
                let obj_dir = tempdirs[slot].path().join(bucket).join(object);
                std::fs::create_dir_all(obj_dir.join(v1_dir.to_string())).expect("v1 backup dir");
                std::fs::create_dir_all(obj_dir.join(v2_dir.to_string())).expect("v2 dir");
                std::fs::write(obj_dir.join(crate::disk::STORAGE_FORMAT_FILE), &v2_bytes).expect("write v2 xl.meta");
                std::fs::write(obj_dir.join(v2_dir.to_string()).join("part.1"), vec![0x22; shard_len]).expect("write v2 part");
                std::fs::write(obj_dir.join(v1_dir.to_string()).join("part.1"), vec![0x11; shard_len]).expect("preserve v1 part");
                std::fs::write(obj_dir.join(v1_dir.to_string()).join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), &v1_bytes)
                    .expect("write v1 xl.meta.bkp");
                let proof = disk::OverwriteRollbackProof::from_metadata(&v2_bytes, &v1_bytes);
                abort_receipts.push((obj_dir.join(v1_dir.to_string()).join(disk::OVERWRITE_ABORT_RECEIPT), proof));
                parts_metadata.push(
                    rustfs_filemeta::get_file_info(
                        &v2_bytes,
                        bucket,
                        object,
                        "",
                        rustfs_filemeta::FileInfoOpts {
                            data: false,
                            include_free_versions: false,
                            include_part_checksums: false,
                        },
                    )
                    .expect("decode v2"),
                );
            } else {
                parts_metadata.push(FileInfo::default());
                errs[slot] = Some(DiskError::FileNotFound);
            }
        }

        // Without producer abort receipts, discovery must refuse to roll back.
        assert!(
            set.discover_incomplete_overwrite_rollbacks(&disks, bucket, object, "", &parts_metadata, &errs, false, false)
                .await
                .expect("clean observation")
                .is_none(),
            "unwitnessed backup without abort receipt must fail closed"
        );
        for (receipt_path, proof) in &abort_receipts {
            std::fs::write(receipt_path, proof.receipt()).expect("write overwrite abort receipt");
        }

        let resolution = set
            .discover_incomplete_overwrite_rollbacks(&disks, bucket, object, "", &parts_metadata, &errs, false, false)
            .await
            .expect("clean observation")
            .expect("split with 1 clean FileNotFound and 2 uncommitted V2 must recover V1");
        assert_eq!(resolution.fi.mod_time, Some(t1));
        assert_eq!(resolution.fi.data_dir, Some(v1_dir));
        assert_eq!(resolution.online_disks.iter().filter(|d| d.is_some()).count(), 5);
        assert_eq!(resolution.rollbacks.len(), 2);
        assert_eq!(resolution.rollbacks[0].slot_index, 3);
        assert_eq!(resolution.rollbacks[0].rollback_dir, v1_dir);
        assert_eq!(resolution.rollbacks[1].slot_index, 4);
        assert_eq!(resolution.rollbacks[1].rollback_dir, v1_dir);

        // Losing a live metadata file after the initial observation makes
        // rollback inconclusive even if its backup and receipt still exist.
        let live = tempdirs[3]
            .path()
            .join(bucket)
            .join(object)
            .join(crate::disk::STORAGE_FORMAT_FILE);
        std::fs::remove_file(live).expect("remove only the fixture's live metadata");
        assert!(matches!(
            set.discover_incomplete_overwrite_rollbacks(&disks, bucket, object, "", &parts_metadata, &errs, false, false)
                .await,
            Err(DiskError::ErasureReadQuorum)
        ));

        // Replacing the clean absence with an offline disk error must fail closed.
        let mut offline_errs = errs;
        offline_errs[5] = Some(DiskError::DiskNotFound);
        assert!(
            set.discover_incomplete_overwrite_rollbacks(&disks, bucket, object, "", &parts_metadata, &offline_errs, false, false)
                .await
                .expect("offline set skips discovery")
                .is_none(),
            "offline disk error must prevent incomplete overwrite rollback"
        );
    }

    #[tokio::test]
    async fn inspect_sub_write_quorum_overwrite_evidence_classifies_1x4_cases_and_fast_gates() {
        let bucket = "jepsen";
        let object = "rw-evidence";
        let mut tempdirs = Vec::with_capacity(4);
        let mut disks = Vec::with_capacity(4);
        for _ in 0..4 {
            let dir = tempfile::tempdir().expect("disk tempdir");
            let endpoint = Endpoint::try_from(dir.path().to_str().expect("utf8 tempdir")).expect("endpoint should parse");
            let disk = new_disk(
                &endpoint,
                &DiskOption {
                    cleanup: false,
                    health_check: false,
                },
            )
            .await
            .expect("disk should initialize");
            disk.make_volume(bucket).await.expect("bucket volume");
            tempdirs.push(dir);
            disks.push(Some(disk));
        }

        let set = SetDisks::new(
            "metadata-sub-wq-evidence-1x4".to_string(),
            std::sync::Arc::new(tokio::sync::RwLock::new(disks.clone())),
            4,
            2,
            0,
            0,
            Vec::new(),
            crate::layout::format::FormatV3::new(1, 1),
            Vec::new(),
        )
        .await;

        let t1 = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("t1");
        let t2 = OffsetDateTime::from_unix_timestamp(1_705_312_400).expect("t2");
        let t3 = OffsetDateTime::from_unix_timestamp(1_705_312_500).expect("t3");
        let v1_dir = Uuid::new_v4();
        let v2_dir = Uuid::new_v4();
        let v3_dir = Uuid::new_v4();

        let make_meta = |t, dir, slot, etag| {
            let fi = ec_fileinfo_with_layout((2, 2), t, dir, slot + 1, etag);
            let shard_len = usize::try_from(fi.erasure.shard_file_size(fi.size)).expect("shard len");
            let mut fm = rustfs_filemeta::FileMeta::new();
            fm.add_version(fi).expect("add version");
            let bytes = fm.marshal_msg().expect("marshal");
            let decoded = rustfs_filemeta::get_file_info(
                &bytes,
                bucket,
                object,
                "",
                rustfs_filemeta::FileInfoOpts {
                    data: false,
                    include_free_versions: false,
                    include_part_checksums: false,
                },
            )
            .expect("decode");
            (bytes, decoded, shard_len)
        };

        // P6b: clean 2x V2 + 2x V1 on 1x4 (R=2, W=3) with no xl.meta.bkp -> None.
        let mut p6b_metas = Vec::with_capacity(4);
        for (slot, tempdir) in tempdirs.iter().enumerate() {
            let (t, dir, etag) = if slot < 2 {
                (t2, v2_dir, "etag-v2")
            } else {
                (t1, v1_dir, "etag-v1")
            };
            let (bytes, fi, shard_len) = make_meta(t, dir, slot, etag);
            let obj_dir = tempdir.path().join(bucket).join(object);
            std::fs::create_dir_all(obj_dir.join(dir.to_string())).expect("dir");
            std::fs::write(obj_dir.join(crate::disk::STORAGE_FORMAT_FILE), &bytes).expect("xl.meta");
            std::fs::write(obj_dir.join(dir.to_string()).join("part.1"), vec![0x22; shard_len]).expect("part.1");
            p6b_metas.push(fi);
        }
        let errs = vec![None; 4];
        assert_eq!(SetDisks::fileinfo_copy_count(&p6b_metas, &errs, &p6b_metas[0]), 2);
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, "", &p6b_metas, &errs, &p6b_metas[0])
                .await
                .0,
            SubWriteQuorumOverwriteEvidence::None
        );

        // Delete-recovery subdir carrying xl.meta.bkp + delete-prepared must be ignored.
        let dr_dir = tempdirs[0].path().join(bucket).join(object).join(Uuid::new_v4().to_string());
        std::fs::create_dir_all(&dr_dir).expect("dr dir");
        std::fs::write(dr_dir.join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), b"dr-bkp").expect("dr bkp");
        std::fs::write(dr_dir.join("delete-prepared"), b"dr-prep").expect("dr prep");
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, "", &p6b_metas, &errs, &p6b_metas[0])
                .await
                .0,
            SubWriteQuorumOverwriteEvidence::None
        );
        std::fs::remove_dir_all(&dr_dir).expect("remove dr dir");

        // Orphaned xl.meta.overwrite-aborted without xl.meta.bkp (e.g. crash between
        // undo_write and receipt unlink) must NOT brick GET/HEAD/heal on R < W sets.
        let orphan_dir = tempdirs[0].path().join(bucket).join(object).join(Uuid::new_v4().to_string());
        std::fs::create_dir_all(&orphan_dir).expect("orphan receipt dir");
        std::fs::write(orphan_dir.join(disk::OVERWRITE_ABORT_RECEIPT), [0x5Au8; 64]).expect("orphan receipt");
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, "", &p6b_metas, &errs, &p6b_metas[0])
                .await
                .0,
            SubWriteQuorumOverwriteEvidence::None
        );
        let mut degraded_p6b_disks = disks.clone();
        degraded_p6b_disks[3] = None;
        let mut degraded_p6b_errs = errs.clone();
        degraded_p6b_errs[3] = Some(DiskError::DiskNotFound);
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(
                &degraded_p6b_disks,
                bucket,
                object,
                "",
                &p6b_metas,
                &degraded_p6b_errs,
                &p6b_metas[0],
            )
            .await
            .0,
            SubWriteQuorumOverwriteEvidence::None
        );
        std::fs::remove_dir_all(&orphan_dir).expect("remove orphan receipt dir");

        // P1b / P1a: 2x V3 + bkp(V2), 1x V2, 1x V1 on 1x4.
        let mut p1_metas = Vec::with_capacity(4);
        let mut receipts = Vec::new();
        for (slot, tempdir) in tempdirs.iter().enumerate() {
            let obj_dir = tempdir.path().join(bucket).join(object);
            std::fs::remove_dir_all(&obj_dir).expect("clean obj dir");
            if slot < 2 {
                let (v3_bytes, v3_fi, shard_len) = make_meta(t3, v3_dir, slot, "etag-v3");
                let (v2_bytes, _, _) = make_meta(t2, v2_dir, slot, "etag-v2");
                std::fs::create_dir_all(obj_dir.join(v3_dir.to_string())).expect("v3 dir");
                std::fs::create_dir_all(obj_dir.join(v2_dir.to_string())).expect("v2 dir");
                std::fs::write(obj_dir.join(crate::disk::STORAGE_FORMAT_FILE), &v3_bytes).expect("v3 xl.meta");
                std::fs::write(obj_dir.join(v3_dir.to_string()).join("part.1"), vec![0x33; shard_len]).expect("v3 part");
                std::fs::write(obj_dir.join(v2_dir.to_string()).join("part.1"), vec![0x22; shard_len]).expect("v2 part");
                std::fs::write(obj_dir.join(v2_dir.to_string()).join(crate::disk::STORAGE_FORMAT_FILE_BACKUP), &v2_bytes)
                    .expect("v2 bkp");
                let proof = disk::OverwriteRollbackProof::from_metadata(&v3_bytes, &v2_bytes);
                receipts.push((obj_dir.join(v2_dir.to_string()).join(disk::OVERWRITE_ABORT_RECEIPT), proof));
                p1_metas.push(v3_fi);
            } else if slot == 2 {
                let (v2_bytes, v2_fi, shard_len) = make_meta(t2, v2_dir, slot, "etag-v2");
                std::fs::create_dir_all(obj_dir.join(v2_dir.to_string())).expect("v2 dir");
                std::fs::write(obj_dir.join(crate::disk::STORAGE_FORMAT_FILE), &v2_bytes).expect("v2 xl.meta");
                std::fs::write(obj_dir.join(v2_dir.to_string()).join("part.1"), vec![0x22; shard_len]).expect("v2 part");
                p1_metas.push(v2_fi);
            } else {
                let (v1_bytes, v1_fi, shard_len) = make_meta(t1, v1_dir, slot, "etag-v1");
                std::fs::create_dir_all(obj_dir.join(v1_dir.to_string())).expect("v1 dir");
                std::fs::write(obj_dir.join(crate::disk::STORAGE_FORMAT_FILE), &v1_bytes).expect("v1 xl.meta");
                std::fs::write(obj_dir.join(v1_dir.to_string()).join("part.1"), vec![0x11; shard_len]).expect("v1 part");
                p1_metas.push(v1_fi);
            }
        }

        // Unwitnessed backup (no receipt) -> UnwitnessedBackup when full set proves < W.
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, "", &p1_metas, &errs, &p1_metas[0])
                .await
                .0,
            SubWriteQuorumOverwriteEvidence::UnwitnessedBackup
        );

        // Degraded set with unwitnessed backup only (no abort receipt) returns None so
        // committed writes whose early-ack backup reclaim has not yet run remain readable.
        let mut degraded_disks = disks.clone();
        degraded_disks[3] = None;
        let mut degraded_errs = errs.clone();
        degraded_errs[3] = Some(DiskError::DiskNotFound);
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(
                &degraded_disks,
                bucket,
                object,
                "",
                &p1_metas,
                &degraded_errs,
                &p1_metas[0],
            )
            .await
            .0,
            SubWriteQuorumOverwriteEvidence::None
        );
        // Fast zero-I/O gates: versioned request and system bucket must return None.
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(
                &disks,
                bucket,
                object,
                &Uuid::new_v4().to_string(),
                &p1_metas,
                &errs,
                &p1_metas[0],
            )
            .await
            .0,
            SubWriteQuorumOverwriteEvidence::None
        );
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(
                &disks,
                crate::disk::RUSTFS_META_BUCKET,
                object,
                "",
                &p1_metas,
                &errs,
                &p1_metas[0],
            )
            .await
            .0,
            SubWriteQuorumOverwriteEvidence::None
        );

        // Healthy generation (>= W=3 copies) must bypass disk inspection and return None.
        let healthy_metas = vec![
            p1_metas[0].clone(),
            p1_metas[0].clone(),
            p1_metas[0].clone(),
            p1_metas[3].clone(),
        ];
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(
                &disks,
                bucket,
                object,
                "",
                &healthy_metas,
                &errs,
                &healthy_metas[0],
            )
            .await.0,
            SubWriteQuorumOverwriteEvidence::None
        );

        // Forged receipt -> UnwitnessedBackup (fail closed).
        for (path, _) in &receipts {
            std::fs::write(path, [0xAAu8; 64]).expect("forged receipt");
        }
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, "", &p1_metas, &errs, &p1_metas[0])
                .await,
            (SubWriteQuorumOverwriteEvidence::UnwitnessedBackup, true)
        );

        // Valid 64-byte abort receipts -> Witnessed on full set, AND STILL Witnessed when
        // another drive is offline (`DiskNotFound`) or replaced empty (`FileNotFound`, 2+1 >= W).
        for (path, proof) in &receipts {
            std::fs::write(path, proof.receipt()).expect("valid receipt");
        }
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, "", &p1_metas, &errs, &p1_metas[0])
                .await,
            (SubWriteQuorumOverwriteEvidence::Witnessed, true)
        );
        let current = tempdirs[0]
            .path()
            .join(bucket)
            .join(object)
            .join(crate::disk::STORAGE_FORMAT_FILE);
        let saved = std::fs::read(&current).expect("current metadata");
        std::fs::remove_file(&current).expect("interrupt receipt verification");
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, "", &p1_metas, &errs, &p1_metas[0])
                .await,
            (SubWriteQuorumOverwriteEvidence::Witnessed, false)
        );
        std::fs::write(current, saved).expect("restore live metadata");
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(
                &degraded_disks,
                bucket,
                object,
                "",
                &p1_metas,
                &degraded_errs,
                &p1_metas[0],
            )
            .await
            .0,
            SubWriteQuorumOverwriteEvidence::Witnessed
        );
        let mut replaced_errs = errs.clone();
        replaced_errs[3] = Some(DiskError::FileNotFound);
        assert_eq!(
            set.inspect_sub_write_quorum_overwrite_evidence(&disks, bucket, object, "", &p1_metas, &replaced_errs, &p1_metas[0],)
                .await
                .0,
            SubWriteQuorumOverwriteEvidence::Witnessed
        );
    }
}
