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

//! Per-erasure-set disk-walk UNION enumerator for heal (backlog#920).
//!
//! B5's heal enumeration lists versions through the READ-QUORUM metadata view
//! (`list_object_versions`), so a version present on FEWER than read-quorum disks
//! is never enumerated and therefore never healed. This module walks each disk in
//! the set directly (mirroring MinIO cmd/global-heal.go `healErasureSet`:
//! `listPathRaw` with `objQuorum = 1` feeding `mergeXLV2Versions`) and surfaces
//! every `(object, version)` present on ANY disk, feeding each to the existing
//! per-version `SetDisks::heal_object`.

use super::super::{
    Arc, CancellationToken, DiskError, ListPathRawOptions, MetaCacheEntries, MetaCacheEntry, SetDisks, debug, disk, list_path_raw,
};
#[cfg(test)]
use crate::disk::DiskAPI;
use crate::object_api::ObjectInfo;
use rustfs_filemeta::FileMeta;
use std::collections::HashSet;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

/// Background walks skip the total timeout, so the per-read stall budget is what
/// catches a drive that stops answering. Keep it generous: a heal walk is not
/// latency-sensitive, and one slow read is not a dead drive.
const BACKGROUND_WALKDIR_STALL_TIMEOUT: Duration = Duration::from_secs(60);

/// A single `(object, version)` unit surfaced by the disk-walk union enumerator.
///
/// `is_delete_marker` is OBSERVABILITY-ONLY (metrics / logging / e2e assertions);
/// it must not gate healing logic — the delete-marker vs data path is chosen
/// inside `ops/heal.rs` from the resolved latest metadata. `version_id` is
/// exact: an enumerated nil/absent UUID selects the null slot, never latest.
#[derive(Debug, Clone)]
pub struct HealWalkVersion {
    /// object key
    pub name: String,
    /// Exact version id, including the nil UUID for the null slot.
    pub version_id: Option<String>,
    /// version modification time as Unix nanoseconds
    pub mod_time_unix_nanos: Option<i128>,
    /// object snapshot for lifecycle evaluation
    pub lifecycle_object_info: Option<ObjectInfo>,
    /// whether this version is a delete marker (observability only)
    pub is_delete_marker: bool,
}

/// One collected object (a single sorted key) with all its expanded versions.
#[derive(Debug, Clone)]
struct HealWalkObject {
    name: String,
    versions: Vec<HealWalkVersion>,
}

/// Shared collector fed by the `agreed`/`partial` callbacks of `list_path_raw`.
/// `list_path_raw` emits at most one callback per distinct object key in sorted
/// order, so each successful ingest corresponds to exactly one new object.
struct HealWalkCollector {
    bucket: String,
    /// Full S3 prefix used after moving the walk to a non-root base directory.
    /// The local walker emits the base directory marker before applying its
    /// relative filter, so the boundary must also be checked on the decoded key.
    prefix: String,
    /// Last object key returned for the current page.
    forward_to: Option<String>,
    batch_objects: usize,
    version_budget: usize,
    include_lifecycle_object_info: bool,
    /// Explicit admin heal with `remove=true` needs corrupt entries surfaced as
    /// nil-version items so the per-object heal can decide whether to discard
    /// them, instead of aborting the whole walk page during decode.
    emit_corrupt_entries: bool,
    objects: Mutex<Vec<HealWalkObject>>,
    decode_error: Mutex<Option<DiskError>>,
    version_total: AtomicUsize,
    truncated: AtomicBool,
    cancel: CancellationToken,
}

impl HealWalkCollector {
    fn accepts_name(&self, name: &str) -> bool {
        name.starts_with(&self.prefix) && self.forward_to.as_deref().is_none_or(|forward_to| name > forward_to)
    }

    fn lock_objects(&self) -> disk::error::Result<std::sync::MutexGuard<'_, Vec<HealWalkObject>>> {
        self.objects.lock().map_err(|_| {
            self.cancel.cancel();
            DiskError::FileCorrupt
        })
    }

    fn record_decode_error(&self, error: rustfs_filemeta::Error) {
        if let Ok(mut first_error) = self.decode_error.lock()
            && first_error.is_none()
        {
            *first_error = Some(error.into());
        }
        self.cancel.cancel();
    }

    fn record_object(&self, name: String, versions: Vec<HealWalkVersion>) -> Option<(usize, usize)> {
        let mut objects = self.lock_objects().ok()?;
        let mut added = 0;
        if let Some(existing) = objects.iter_mut().find(|object| object.name == name) {
            let mut seen: HashSet<String> = existing
                .versions
                .iter()
                .filter_map(|version| version.version_id.clone())
                .collect();
            for version in versions {
                if seen.insert(version.version_id.clone().unwrap_or_default()) {
                    existing.versions.push(version);
                    added += 1;
                }
            }
        } else {
            added = versions.len();
            objects.push(HealWalkObject { name, versions });
        }
        let ver_total = self.version_total.fetch_add(added, Ordering::SeqCst) + added;
        Some((objects.len(), ver_total))
    }

    fn take_decode_error(&self) -> disk::error::Result<Option<DiskError>> {
        self.decode_error.lock().map(|mut error| error.take()).map_err(|_| {
            self.cancel.cancel();
            DiskError::FileCorrupt
        })
    }

    /// Whether the CRC-checked `meta` block decodes no valid version at all.
    ///
    /// An entry whose metadata still decodes any version is partial corruption:
    /// emitting an unversioned placeholder would let a latest-only read succeed
    /// and silently skip the damaged version. Listing metadata omits trailing
    /// `InlineData`, so payload availability is checked when heal reads the full
    /// index, not here.
    fn whole_index_unreadable(entry: &MetaCacheEntry, bucket: &str) -> bool {
        let Ok(meta) = FileMeta::load_without_inline_validation(&entry.metadata) else {
            return true;
        };
        !meta
            .versions
            .iter()
            .any(|version| version.file_info_for_read(bucket, &entry.name).is_ok())
    }

    /// An unreadable whole-index entry has no exact version selector; keep it
    /// unversioned instead of posing as the nil version slot.
    fn corrupt_version(name: &str) -> HealWalkVersion {
        HealWalkVersion {
            name: name.to_string(),
            version_id: None,
            mod_time_unix_nanos: None,
            lifecycle_object_info: None,
            is_delete_marker: false,
        }
    }

    fn record_and_bound(&self, name: String, versions: Vec<HealWalkVersion>) {
        let Some((objs_len, ver_total)) = self.record_object(name, versions) else {
            return;
        };
        // Bound at an object boundary (this object is fully included).
        if objs_len >= self.batch_objects || ver_total >= self.version_budget {
            self.truncated.store(true, Ordering::SeqCst);
            self.cancel.cancel();
        }
    }

    /// Expand one resolved entry into its versions and record it. Cancels the
    /// walk once EITHER page bound (distinct object names OR expanded versions)
    /// is met — always at a sorted object-key boundary so a heavily-versioned
    /// object is never split across pages.
    fn ingest(&self, entry: MetaCacheEntry) {
        if !self.accepts_name(&entry.name) {
            return;
        }

        // Skip pure directory entries; they carry no versions to heal here.
        if entry.is_dir() {
            return;
        }

        // Expand to one HealWalkVersion per FileInfo. KEEP remote/transitioned and
        // free-version records: their LOCAL xl.meta may still need healing.
        let fiv = match entry.file_info_versions_with_free_versions(&self.bucket) {
            Ok(fiv) => fiv,
            Err(err) => {
                if !self.emit_corrupt_entries || !Self::whole_index_unreadable(&entry, &self.bucket) {
                    self.record_decode_error(err);
                    return;
                }
                debug!(entry = %entry.name, error = ?err, "heal disk-walk emitting corrupt entry for explicit remove");
                self.record_and_bound(entry.name.clone(), vec![Self::corrupt_version(&entry.name)]);
                return;
            }
        };

        let mut versions = Vec::with_capacity(fiv.versions.len() + fiv.free_versions.len());
        for fi in fiv.versions.iter().chain(fiv.free_versions.iter()) {
            let version_uuid = fi.version_id.filter(|version_id| !version_id.is_nil());
            let lifecycle_object_info = if self.include_lifecycle_object_info {
                Some(ObjectInfo::from_file_info_with_version_id(fi, &self.bucket, &entry.name, version_uuid))
            } else {
                None
            };
            versions.push(HealWalkVersion {
                name: entry.name.clone(),
                version_id: Some(fi.version_id.unwrap_or_default().to_string()),
                mod_time_unix_nanos: fi.mod_time.map(|mod_time| mod_time.unix_timestamp_nanos()),
                lifecycle_object_info,
                is_delete_marker: fi.deleted,
            });
        }

        if versions.is_empty() {
            return;
        }

        self.record_and_bound(entry.name, versions);
    }

    /// Collect versions from ALL partial entries across disks, deduplicate by
    /// `(name, version_id)`, and record a single merged object. This ensures
    /// that a version present on only a minority of disks (e.g. stale data on a
    /// returning node that was deleted on the quorum) is surfaced for healing.
    fn ingest_merged(&self, entries: &MetaCacheEntries) {
        let mut name = String::new();
        let mut corrupt_name = None;
        let mut decode_error = None;
        let mut seen = HashSet::new();
        let mut versions = Vec::new();

        for entry in entries.0.iter().flatten() {
            if !self.accepts_name(&entry.name) || entry.is_dir() || entry.name.is_empty() {
                continue;
            }
            if name.is_empty() {
                name = entry.name.clone();
            }
            let fiv = match entry.file_info_versions_with_free_versions(&self.bucket) {
                Ok(fiv) => fiv,
                Err(err) => {
                    debug!(entry = %entry.name, error = ?err, "heal disk-walk merged skipped entry with unreadable versions");
                    if self.emit_corrupt_entries && Self::whole_index_unreadable(entry, &self.bucket) {
                        if corrupt_name.is_none() {
                            corrupt_name = Some(entry.name.clone());
                        }
                    } else if decode_error.is_none() {
                        decode_error = Some(err);
                    }
                    continue;
                }
            };
            for fi in fiv.versions.iter().chain(fiv.free_versions.iter()) {
                let version_uuid = fi.version_id.filter(|version_id| !version_id.is_nil());
                let vid = Some(fi.version_id.unwrap_or_default().to_string());
                if seen.insert(vid.clone()) {
                    let lifecycle_object_info = if self.include_lifecycle_object_info {
                        Some(ObjectInfo::from_file_info_with_version_id(fi, &self.bucket, &entry.name, version_uuid))
                    } else {
                        None
                    };
                    versions.push(HealWalkVersion {
                        name: entry.name.clone(),
                        version_id: vid,
                        mod_time_unix_nanos: fi.mod_time.map(|mod_time| mod_time.unix_timestamp_nanos()),
                        lifecycle_object_info,
                        is_delete_marker: fi.deleted,
                    });
                }
            }
        }

        if let Some(err) = decode_error
            && (self.emit_corrupt_entries || versions.is_empty())
        {
            self.record_decode_error(err);
            return;
        }
        if versions.is_empty() {
            let Some(unreadable_name) = corrupt_name else {
                return;
            };
            let version = Self::corrupt_version(&unreadable_name);
            self.record_and_bound(unreadable_name, vec![version]);
            return;
        }
        if corrupt_name.is_some() {
            self.record_decode_error(rustfs_filemeta::Error::FileCorrupt);
            return;
        }
        if name.is_empty() {
            return;
        }

        self.record_and_bound(name, versions);
    }
}

/// Finalize a collected disk-walk page: compute the resume cursor and apply
/// inclusive-forward de-overlap.
///
/// `next_forward` is derived from the PRE-de-overlap last collected object name
/// (the walk's `forward_to` is inclusive, so the next page re-reads that exact
/// key and drops it here). Leading objects whose name == `forward_to` are dropped
/// to avoid re-healing the boundary object.
fn finalize_heal_walk_page(
    mut objects: Vec<HealWalkObject>,
    forward_to: Option<&str>,
    truncated: bool,
) -> (Vec<HealWalkVersion>, Option<String>, bool) {
    let next_forward = objects.last().map(|o| o.name.clone());

    if let Some(fw) = forward_to {
        while objects.first().map(|o| o.name.as_str()) == Some(fw) {
            objects.remove(0);
        }
    }

    let versions: Vec<HealWalkVersion> = objects.into_iter().flat_map(|o| o.versions).collect();

    if truncated {
        (versions, next_forward, true)
    } else {
        (versions, None, false)
    }
}

/// The fewest drives that must complete a source walk. With at most
/// `read_quorum - 1` of `source_count` sources failing, every version held by
/// read quorum of sources is on a source that answered. `list_path_raw` counts
/// the excluded replacement drives as failed readers, so on the whole set it
/// tolerates the targets plus `read_quorum - 1` sources.
fn source_walk_min_disks(source_count: usize, read_quorum: usize) -> usize {
    source_count.saturating_add(1).saturating_sub(read_quorum).max(1)
}

impl SetDisks {
    /// Walk every disk in this set and return one page of the cross-disk UNION of
    /// versions (see module docs). Returns `(versions, next_forward, truncated)`.
    ///
    /// - `batch_objects` (>= 2) and `version_budget` are a DUAL page bound: the
    ///   walk stops at the first sorted object-key boundary where EITHER the
    ///   distinct-object-name count reaches `batch_objects` or the expanded
    ///   version count reaches `version_budget`.
    /// - `forward_to` resumes the walk (inclusive); the boundary object is
    ///   de-overlapped here so no version is healed twice across pages.
    ///
    /// `min_disks: 1` means the page is produced from WHATEVER disks respond, so a
    /// version on a single surviving disk is still surfaced.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn heal_walk_versions_page(
        &self,
        bucket: &str,
        prefix: &str,
        forward_to: Option<&str>,
        batch_objects: usize,
        version_budget: usize,
        include_lifecycle_object_info: bool,
        emit_corrupt_entries: bool,
    ) -> disk::error::Result<(Vec<HealWalkVersion>, Option<String>, bool)> {
        let disks = self.get_disks_internal().await;
        self.heal_walk_disks_page(
            disks,
            1,
            bucket,
            prefix,
            forward_to,
            batch_objects,
            version_budget,
            include_lifecycle_object_info,
            emit_corrupt_entries,
        )
        .await
    }

    /// Walk the source drives of a replacement and return one page that lists
    /// every version those drives can rebuild, with the same paging contract as
    /// [`Self::heal_walk_versions_page`].
    ///
    /// `replacement_targets` name the replacement drives of this set by
    /// endpoint display name. They take no part in the walk: a blank
    /// replacement answers with an empty namespace, which would otherwise count
    /// as a complete answer when every source drive fails to answer. A version
    /// is rebuilt from read quorum of source drives, so the walk fails when
    /// read quorum or more of the sources fail to answer; otherwise every
    /// rebuildable version is on a drive that answered. A prefix that the drives
    /// which answered do not hold is an empty page.
    ///
    /// # Errors
    ///
    /// Returns [`DiskError::DiskNotFound`] when a target is not a drive of this set, and the
    /// listing error (such as [`DiskError::Timeout`]) when too few source
    /// drives complete the walk.
    #[allow(clippy::too_many_arguments)]
    pub(crate) async fn heal_walk_source_versions_page(
        &self,
        bucket: &str,
        prefix: &str,
        forward_to: Option<&str>,
        batch_objects: usize,
        version_budget: usize,
        include_lifecycle_object_info: bool,
        replacement_targets: &[String],
    ) -> disk::error::Result<(Vec<HealWalkVersion>, Option<String>, bool)> {
        let mut disks = self.get_disks_internal().await;
        let mut target_slots = HashSet::new();
        for target in replacement_targets {
            let Some(index) = self
                .set_endpoints
                .iter()
                .position(|endpoint| endpoint.display_name() == target.as_str())
            else {
                debug!(target = %target, "heal disk-walk replacement target is not a drive of this erasure set");
                return Err(DiskError::DiskNotFound);
            };
            if let Some(slot) = disks.get_mut(index) {
                *slot = None;
            }
            target_slots.insert(index);
        }
        let source_count = disks.len().saturating_sub(target_slots.len());
        // Config writes use max parity, so a *smaller* set of sources than
        // the default data quorum may hold an entire recoverable IAM entry.
        let read_quorum = self.default_read_quorum().min(disks.len().div_ceil(2));
        let min_disks = source_walk_min_disks(source_count, read_quorum);
        self.heal_walk_disks_page(
            disks,
            min_disks,
            bucket,
            prefix,
            forward_to,
            batch_objects,
            version_budget,
            include_lifecycle_object_info,
            false,
        )
        .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn heal_walk_disks_page(
        &self,
        disks: Vec<Option<crate::disk::DiskStore>>,
        min_disks: usize,
        bucket: &str,
        prefix: &str,
        forward_to: Option<&str>,
        batch_objects: usize,
        version_budget: usize,
        include_lifecycle_object_info: bool,
        emit_corrupt_entries: bool,
    ) -> disk::error::Result<(Vec<HealWalkVersion>, Option<String>, bool)> {
        assert!(batch_objects >= 2, "heal_walk_versions_page requires batch_objects >= 2");

        let collector = Arc::new(HealWalkCollector {
            bucket: bucket.to_string(),
            prefix: prefix.to_string(),
            forward_to: forward_to.map(str::to_owned),
            batch_objects,
            version_budget: version_budget.max(1),
            include_lifecycle_object_info,
            emit_corrupt_entries: emit_corrupt_entries && self.set_drive_count == 1,
            objects: Mutex::new(Vec::new()),
            decode_error: Mutex::new(None),
            version_total: AtomicUsize::new(0),
            truncated: AtomicBool::new(false),
            cancel: CancellationToken::new(),
        });

        let agreed_collector = collector.clone();
        let partial_collector = collector.clone();

        // `scan_dir` applies `filter_prefix` to names relative to `path`. Keep
        // the full prefix in the collector as a second boundary check because
        // the walker emits the base directory marker before that filter.
        let path = rustfs_utils::path::base_dir_from_prefix(prefix);
        let filter_prefix = if prefix.is_empty() {
            None
        } else {
            Some(
                prefix
                    .trim_start_matches(&path)
                    .trim_start_matches('/')
                    .trim_end_matches('/')
                    .to_owned(),
            )
        };

        let opts = ListPathRawOptions {
            disks,
            bucket: bucket.to_string(),
            path,
            recursive: true,
            incl_deleted: true,
            filter_prefix,
            forward_to: forward_to.map(str::to_string),
            min_disks,
            report_not_found: false,
            per_disk_limit: 0,
            skip_walkdir_total_timeout: true,
            walkdir_stall_timeout: Some(BACKGROUND_WALKDIR_STALL_TIMEOUT),
            agreed: Some(Box::new(move |entry: MetaCacheEntry| {
                let collector = agreed_collector.clone();
                Box::pin(async move {
                    collector.ingest(entry);
                    Ok(())
                })
            })),
            partial: Some(Box::new(move |entries: MetaCacheEntries, _errs: &[Option<DiskError>]| {
                let collector = partial_collector.clone();
                Box::pin(async move {
                    // Collect versions from ALL entries across disks, not just the
                    // winner of resolve_union. When a returning node carries a stale
                    // version that was deleted on the quorum, resolve_union would
                    // pick only one entry and lose the stale version, preventing
                    // its cleanup during heal.
                    collector.ingest_merged(&entries);
                })
            })),
            finished: None,
            ..Default::default()
        };

        // Drive the walk. A tolerated missing-path / not-found is treated as an
        // empty page rather than an error (nothing to heal on this prefix).
        let walk_result = list_path_raw(collector.cancel.clone(), opts).await;
        if let Some(err) = collector.take_decode_error()? {
            return Err(err);
        }

        match walk_result {
            Ok(()) => {}
            Err(DiskError::FileNotFound) | Err(DiskError::VolumeNotFound) => {
                debug!(bucket, prefix, "heal disk-walk treated missing path as empty page");
            }
            Err(err) => return Err(err),
        }

        let objects = {
            let mut objects = collector.lock_objects()?;
            std::mem::take(&mut *objects)
        };
        let truncated = collector.truncated.load(Ordering::SeqCst);
        Ok(finalize_heal_walk_page(objects, forward_to, truncated))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::set_disk::ops::object::hermetic_set_disks_support::hermetic_set_disks_isolated;
    use rustfs_filemeta::{ChecksumAlgo, ErasureAlgo, FileMetaVersion, MetaObject, VersionType};
    use time::OffsetDateTime;
    use uuid::Uuid;

    fn test_collector() -> Arc<HealWalkCollector> {
        test_collector_for("", None)
    }

    fn test_collector_for(prefix: &str, forward_to: Option<&str>) -> Arc<HealWalkCollector> {
        Arc::new(HealWalkCollector {
            bucket: "bucket".to_string(),
            prefix: prefix.to_string(),
            forward_to: forward_to.map(str::to_owned),
            batch_objects: 2,
            version_budget: 2,
            include_lifecycle_object_info: false,
            emit_corrupt_entries: false,
            objects: Mutex::new(Vec::new()),
            decode_error: Mutex::new(None),
            version_total: AtomicUsize::new(0),
            truncated: AtomicBool::new(false),
            cancel: CancellationToken::new(),
        })
    }

    #[test]
    fn collector_rechecks_full_prefix_and_forward_cursor() {
        let collector = test_collector_for("a/b/", Some("a/b/child"));

        assert!(!collector.accepts_name("a/"), "base marker outside the requested prefix must be ignored");
        assert!(!collector.accepts_name("a/b-other/object"), "sibling prefixes must not be included");
        assert!(
            !collector.accepts_name("a/b/before"),
            "objects before the inclusive cursor must be ignored"
        );
        assert!(
            !collector.accepts_name("a/b/child"),
            "the completed boundary must not consume the next page budget"
        );
        assert!(collector.accepts_name("a/b/child/deep"), "descendants after the cursor must be included");
    }

    #[tokio::test]
    async fn heal_walk_scopes_non_root_prefix_to_nested_objects() {
        use rustfs_filemeta::FileInfo;

        let (temp_dirs, disks, set_disks) = hermetic_set_disks_isolated(4).await;
        let bucket = "nested-prefix-bucket";
        for disk in &disks {
            disk.make_volume(bucket).await.expect("test bucket should be created");
        }
        let objects = [
            "a/",
            "a/b",
            "a/b/direct",
            "a/b/child/deep",
            "a/b/child/later",
            "a/b-other/sibling",
            "a/c/outside",
            "single",
            "中文/%2F+ key/item",
        ];

        // A single replica is below read quorum. The raw UNION must still
        // discover every version, including explicit directory markers.
        for (index, object) in objects.iter().enumerate() {
            let mut info = FileInfo::new(object, 4, 2);
            info.volume = bucket.to_string();
            info.name = object.to_string();
            info.version_id = Some(Uuid::from_u128(u128::try_from(index + 1).expect("index fits UUID")));
            info.versioned = true;
            info.size = if object.ends_with('/') { 0 } else { 100 };
            info.mod_time = Some(
                OffsetDateTime::from_unix_timestamp(i64::try_from(index + 1).expect("index fits timestamp"))
                    .expect("fixture timestamp"),
            );
            let mut metadata = FileMeta::new();
            metadata
                .add_version(info)
                .expect("fixture metadata should accept the version");
            let object_dir = temp_dirs[0]
                .path()
                .join(bucket)
                .join(rustfs_utils::path::encode_dir_object(object));
            tokio::fs::create_dir_all(&object_dir)
                .await
                .expect("object directory should be created");
            tokio::fs::write(
                object_dir.join(crate::disk::STORAGE_FORMAT_FILE),
                metadata.marshal_msg().expect("fixture metadata should serialize"),
            )
            .await
            .expect("fixture metadata should be written");
        }

        for prefix in ["", "a/", "a/b", "a/b/", "single", "中文/", "中文/%2F+", "absent/"] {
            let mut expected: Vec<_> = objects.iter().copied().filter(|object| object.starts_with(prefix)).collect();
            expected.sort_unstable();
            let mut actual = Vec::new();
            let mut forward: Option<String> = None;
            let mut pages = 0;
            loop {
                let (versions, next, truncated) = set_disks
                    .heal_walk_versions_page(bucket, prefix, forward.as_deref(), 2, 1, false, false)
                    .await
                    .expect("prefix disk walk should succeed");
                pages += 1;
                actual.extend(versions.into_iter().map(|version| version.name));
                if !truncated {
                    assert!(next.is_none(), "complete prefix page must clear its cursor");
                    break;
                }
                let next = next.expect("truncated prefix page must return a cursor");
                assert!(next.starts_with(prefix), "cursor must retain the full logical key");
                assert!(forward.as_ref().is_none_or(|previous| &next > previous), "cursor must advance");
                forward = Some(next);
                assert!(pages < 20, "prefix pagination must terminate");
            }
            actual.sort_unstable();
            assert_eq!(actual, expected, "prefix {prefix:?} must enumerate every matching key exactly once");
        }
    }

    #[test]
    fn collectors_preserve_historical_null_identity() {
        use rustfs_filemeta::FileInfo;
        let latest = Uuid::from_u128(7);
        for null_marker in [false, true] {
            let mut metadata = FileMeta::new();
            for (version, seconds, deleted) in [(Uuid::nil(), 1, null_marker), (latest, 2, false)] {
                // Delete markers have no erasure payload geometry.
                let mut info = if deleted {
                    FileInfo::default()
                } else {
                    FileInfo::new("object", 4, 2)
                };
                info.name = "object".to_string();
                info.volume = "bucket".to_string();
                info.version_id = Some(version);
                info.versioned = true;
                info.deleted = deleted;
                info.size = if deleted { 0 } else { 100 };
                info.mod_time = Some(OffsetDateTime::from_unix_timestamp(seconds).expect("fixture timestamp"));
                metadata.add_version(info).expect("fixture version should be valid");
            }
            let entry = MetaCacheEntry {
                name: "object".to_string(),
                metadata: metadata.marshal_msg().expect("fixture metadata should serialize"),
                ..Default::default()
            };
            for merged in [false, true] {
                let collector = test_collector();
                if merged {
                    collector.ingest_merged(&MetaCacheEntries(vec![Some(entry.clone()), Some(entry.clone())]));
                } else {
                    collector.ingest(entry.clone());
                }
                let objects = collector.lock_objects().expect("collector should remain readable");
                assert_eq!(objects.len(), 1);
                let versions = &objects[0].versions;
                assert_eq!(versions.len(), 2, "one exact unit per version, including merged duplicates");
                let null = versions
                    .iter()
                    .find(|item| item.version_id.as_deref() == Some(Uuid::nil().to_string().as_str()))
                    .expect("historical null must remain an explicit selector");
                assert_eq!(null.is_delete_marker, null_marker);
                assert!(
                    versions
                        .iter()
                        .any(|item| item.version_id.as_deref() == Some(latest.to_string().as_str()))
                );
            }
        }
    }

    fn crc_valid_semantically_corrupt_entry(name: &str) -> MetaCacheEntry {
        let mut metadata = FileMeta::new();
        metadata
            .add_version_filemata(FileMetaVersion {
                version_type: VersionType::Object,
                object: Some(MetaObject {
                    version_id: Some(Uuid::new_v4()),
                    erasure_algorithm: ErasureAlgo::ReedSolomon,
                    erasure_m: 2,
                    erasure_n: 2,
                    erasure_block_size: 1 << 20,
                    bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
                    part_numbers: vec![1, 2],
                    part_sizes: vec![10],
                    part_actual_sizes: vec![10, 20],
                    mod_time: Some(OffsetDateTime::now_utc()),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .expect("corrupt test version should be accepted before semantic decoding");

        MetaCacheEntry {
            name: name.to_string(),
            metadata: metadata.marshal_msg().expect("test metadata should encode with a valid CRC"),
            ..Default::default()
        }
    }

    fn crc_valid_partially_corrupt_entry(name: &str) -> MetaCacheEntry {
        let mut metadata = FileMeta::new();
        let mut latest = rustfs_filemeta::FileInfo::new(name, 2, 2);
        latest.name = name.to_string();
        latest.volume = "bucket".to_string();
        latest.version_id = Some(Uuid::from_u128(1));
        latest.versioned = true;
        latest.size = 100;
        latest.mod_time = Some(OffsetDateTime::from_unix_timestamp(1).expect("fixture timestamp"));
        metadata.add_version(latest).expect("healthy latest version");
        metadata
            .add_version_filemata(FileMetaVersion {
                version_type: VersionType::Object,
                object: Some(MetaObject {
                    version_id: Some(Uuid::from_u128(2)),
                    erasure_algorithm: ErasureAlgo::ReedSolomon,
                    erasure_m: 2,
                    erasure_n: 2,
                    erasure_block_size: 1 << 20,
                    bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
                    part_numbers: vec![1],
                    part_sizes: vec![10],
                    part_actual_sizes: vec![10, 20],
                    mod_time: Some(OffsetDateTime::from_unix_timestamp(2).expect("fixture timestamp")),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .expect("corrupt older version should be accepted before semantic decoding");

        MetaCacheEntry {
            name: name.to_string(),
            metadata: metadata.marshal_msg().expect("test metadata should encode with a valid CRC"),
            ..Default::default()
        }
    }

    fn corrupt_emitting_collector() -> Arc<HealWalkCollector> {
        Arc::new(HealWalkCollector {
            bucket: "bucket".to_string(),
            prefix: String::new(),
            forward_to: None,
            batch_objects: 10,
            version_budget: 100,
            include_lifecycle_object_info: false,
            emit_corrupt_entries: true,
            objects: Mutex::new(Vec::new()),
            decode_error: Mutex::new(None),
            version_total: AtomicUsize::new(0),
            truncated: AtomicBool::new(false),
            cancel: CancellationToken::new(),
        })
    }

    #[test]
    fn partial_multi_version_corruption_fails_closed_instead_of_emitting_unversioned_entry() {
        for merged in [false, true] {
            let collector = corrupt_emitting_collector();
            let entry = crc_valid_partially_corrupt_entry("partial-object");
            if merged {
                collector.ingest_merged(&MetaCacheEntries(vec![Some(entry)]));
            } else {
                collector.ingest(entry);
            }

            let error = collector
                .take_decode_error()
                .expect("decode error state should remain readable")
                .expect("partial multi-version corruption must fail the walk closed");
            assert_eq!(error, DiskError::FileCorrupt, "merged={merged}");
            assert!(collector.cancel.is_cancelled(), "merged={merged}");
            assert!(
                collector.lock_objects().expect("collector should remain readable").is_empty(),
                "merged={merged}: a latest-only read would hide the corrupt older version"
            );
        }
    }

    #[test]
    fn optional_part_checksums_do_not_turn_partial_damage_into_whole_index_corruption() {
        let mut entry = crc_valid_partially_corrupt_entry("bad-checksums");
        let mut metadata = FileMeta::load(&entry.metadata).unwrap();
        let readable = metadata
            .versions
            .iter_mut()
            .find(|v| v.header.version_id == Some(Uuid::from_u128(1)))
            .unwrap();
        let mut version = readable.parse_version_meta().unwrap();
        rustfs_utils::http::insert_bytes(
            &mut version.object.as_mut().unwrap().meta_sys,
            rustfs_utils::http::SUFFIX_PART_CHECKSUMS,
            b"not-json".to_vec(),
        );
        *readable = version.try_into().unwrap();
        assert!(readable.into_fileinfo("bucket", &entry.name, true).is_err());
        entry.metadata = metadata.marshal_msg().unwrap();
        assert!(!HealWalkCollector::whole_index_unreadable(&entry, "bucket"));
    }

    #[test]
    fn listing_stripped_inline_latest_is_not_whole_index_corruption() {
        use bytes::Bytes;
        use rustfs_filemeta::FileInfo;

        let name = "inline-healthy";
        let mut metadata = FileMeta::new();
        let mut latest = FileInfo::new(name, 2, 1);
        latest.name = name.to_string();
        latest.volume = "bucket".to_string();
        latest.version_id = Some(Uuid::from_u128(1));
        latest.versioned = true;
        latest.mod_time = Some(OffsetDateTime::from_unix_timestamp(1).expect("fixture timestamp"));
        latest.set_inline_data();
        latest.data = Some(Bytes::from(vec![0x52; 64]));
        metadata.add_version(latest).expect("healthy inline latest version");
        metadata
            .add_version_filemata(FileMetaVersion {
                version_type: VersionType::Object,
                object: Some(MetaObject {
                    version_id: Some(Uuid::from_u128(2)),
                    erasure_algorithm: ErasureAlgo::ReedSolomon,
                    erasure_m: 2,
                    erasure_n: 2,
                    erasure_block_size: 1 << 20,
                    bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
                    part_numbers: vec![1],
                    part_sizes: vec![10],
                    part_actual_sizes: vec![10, 20],
                    mod_time: Some(OffsetDateTime::from_unix_timestamp(2).expect("fixture timestamp")),
                    ..Default::default()
                }),
                ..Default::default()
            })
            .expect("corrupt older version should be accepted before semantic decoding");

        let full = metadata.marshal_msg().expect("fixture metadata should serialize");
        let (tmp_buf, _major, minor) = FileMeta::check_xl2_v1(&full).expect("valid xl header");
        let (size, rest) = FileMeta::read_bytes_header(tmp_buf).expect("valid metadata header");
        let header_len = full.len() - rest.len();
        let crc_len = if minor >= 2 { 5 } else { 0 };
        let want = usize::try_from(size).expect("metadata size fits usize") + header_len + crc_len;
        assert!(want < full.len(), "fixture must carry trailing inline data");
        let entry = MetaCacheEntry {
            name: name.to_string(),
            metadata: full[..want].to_vec(),
            ..Default::default()
        };

        assert!(
            !HealWalkCollector::whole_index_unreadable(&entry, "bucket"),
            "a listing-stripped healthy inline version still proves the meta block decoded"
        );
        let collector = corrupt_emitting_collector();
        collector.ingest(entry);
        assert_eq!(
            collector
                .take_decode_error()
                .expect("decode error state should remain readable")
                .expect("partial corruption beside a healthy inline latest must fail closed"),
            DiskError::FileCorrupt
        );
        assert!(
            collector.lock_objects().expect("collector should remain readable").is_empty(),
            "a latest-only inline read must not hide the corrupt older version"
        );
    }

    #[test]
    fn whole_index_corruption_still_emits_unversioned_entry_for_explicit_remove() {
        let collector = corrupt_emitting_collector();
        collector.ingest(crc_valid_semantically_corrupt_entry("whole-corrupt"));

        assert!(
            collector
                .take_decode_error()
                .expect("decode error state should remain readable")
                .is_none(),
            "whole-index corruption is surfaced to the per-object discard check"
        );
        let objects = collector.lock_objects().expect("collector should remain readable");
        assert_eq!(objects.len(), 1);
        assert_eq!(objects[0].versions.len(), 1);
        assert_eq!(objects[0].versions[0].version_id, None);
    }

    fn version(name: &str, id: &str, dm: bool) -> HealWalkVersion {
        HealWalkVersion {
            name: name.to_string(),
            version_id: Some(id.to_string()),
            mod_time_unix_nanos: None,
            lifecycle_object_info: None,
            is_delete_marker: dm,
        }
    }

    fn object_with_versions(name: &str, count: usize) -> HealWalkObject {
        HealWalkObject {
            name: name.to_string(),
            versions: (0..count).map(|i| version(name, &format!("{name}-v{i}"), false)).collect(),
        }
    }

    /// A single heavily-versioned object whose version count exceeds the budget
    /// is returned WHOLE in one page (never split), and the page is flagged
    /// truncated with a resume cursor pointing at that object.
    #[test]
    fn union_page_bounded_by_version_budget_on_heavily_versioned_object() {
        let big = object_with_versions("big.bin", 50);
        // The collector cancels AFTER completing the object, so the buffer holds
        // exactly this one object even though 50 >> the version budget of 10.
        let (versions, next_forward, truncated) = finalize_heal_walk_page(vec![big], None, true);

        assert_eq!(versions.len(), 50, "the heavily-versioned object must not be split across pages");
        assert!(truncated, "exceeding the version budget must mark the page truncated");
        assert_eq!(
            next_forward.as_deref(),
            Some("big.bin"),
            "resume cursor must point at the boundary object"
        );
    }

    /// Inclusive-forward de-overlap: the boundary object re-read on the next page
    /// (name == forward_to) is dropped, so its versions are not healed twice.
    #[test]
    fn union_page_de_overlaps_inclusive_forward_boundary() {
        let a = object_with_versions("a.bin", 2);
        let b = object_with_versions("b.bin", 3);
        // forward_to == "a.bin": the walk re-reads a.bin (inclusive) then b.bin.
        let (versions, next_forward, truncated) = finalize_heal_walk_page(vec![a, b], Some("a.bin"), true);

        assert!(
            versions.iter().all(|v| v.name == "b.bin"),
            "the boundary object a.bin must be de-overlapped, got {versions:?}"
        );
        assert_eq!(versions.len(), 3);
        assert_eq!(next_forward.as_deref(), Some("b.bin"));
        assert!(truncated);
    }

    /// A non-truncated final page clears the resume cursor.
    #[test]
    fn union_page_non_truncated_clears_cursor() {
        let a = object_with_versions("a.bin", 1);
        let (versions, next_forward, truncated) = finalize_heal_walk_page(vec![a], None, false);
        assert_eq!(versions.len(), 1);
        assert_eq!(next_forward, None, "a complete final page must not carry a resume cursor");
        assert!(!truncated);
    }

    /// `ingest_merged` must surface versions from ALL entries, not just the
    /// winner of `resolve_union`. This covers the stale-object-after-reconnect
    /// scenario (issue #5029): a returning node carries a data version that was
    /// deleted on the quorum; `resolve_union` picks one entry and loses the
    /// other, but `ingest_merged` must see both.
    #[test]
    fn ingest_merged_surfaces_versions_from_divergent_entries() {
        use rustfs_filemeta::{FileInfo, FileMeta, MetaCacheEntries, MetaCacheEntry};
        use time::OffsetDateTime;
        use uuid::Uuid;

        let t0 = OffsetDateTime::from_unix_timestamp(1_705_312_300).expect("valid timestamp");
        let t1 = OffsetDateTime::from_unix_timestamp(1_705_312_400).expect("valid timestamp");

        // Node3: stale data version (V1) — only present on one disk.
        let make_entry = |name: &str, version_u128: u128, deleted: bool, ts: OffsetDateTime| -> MetaCacheEntry {
            let mut fi = FileInfo::new(name, 4, 2);
            fi.volume = "bucket".to_string();
            fi.name = name.to_string();
            fi.version_id = Some(Uuid::from_u128(version_u128));
            fi.versioned = true;
            fi.deleted = deleted;
            fi.size = if deleted { 0 } else { 100 };
            fi.mod_time = Some(ts);
            fi.metadata = [("etag".to_string(), format!("etag-{version_u128:x}"))].into();

            let mut meta = FileMeta::new();
            meta.add_version(fi).expect("test metadata should accept version");
            let encoded = meta.marshal_msg().expect("test metadata should marshal");

            MetaCacheEntry {
                name: name.to_string(),
                metadata: encoded,
                cached: Some(meta),
                reusable: false,
            }
        };

        let stale_entry = make_entry("a.txt", 0xBEEF, false, t0); // data version on returning node
        let delete_entry = make_entry("a.txt", 0xCAFE, true, t1); // delete marker on quorum nodes

        let collector = Arc::new(HealWalkCollector {
            bucket: "bucket".to_string(),
            prefix: "".to_string(),
            forward_to: None,
            batch_objects: 1000,
            version_budget: 10_000,
            include_lifecycle_object_info: false,
            emit_corrupt_entries: false,
            objects: Mutex::new(Vec::new()),
            version_total: AtomicUsize::new(0),
            decode_error: Mutex::new(None),
            truncated: AtomicBool::new(false),
            cancel: CancellationToken::new(),
        });

        // Simulate the partial callback: two entries with different versions.
        let entries = MetaCacheEntries(vec![Some(stale_entry), Some(delete_entry.clone()), Some(delete_entry)]);
        collector.ingest_merged(&entries);

        let objects = collector.lock_objects().expect("mutex should not be poisoned");
        assert_eq!(objects.len(), 1, "both entries share the same object name");
        let versions = &objects[0].versions;
        let version_ids: std::collections::HashSet<Option<String>> = versions.iter().map(|v| v.version_id.clone()).collect();
        assert!(
            version_ids.contains(&Some("00000000-0000-0000-0000-00000000beef".to_string())),
            "ingest_merged must surface the stale data version from the returning node: {version_ids:?}"
        );
        assert!(
            version_ids.contains(&Some("00000000-0000-0000-0000-00000000cafe".to_string())),
            "ingest_merged must also surface the delete marker from the quorum: {version_ids:?}"
        );
        assert_eq!(versions.len(), 2, "exactly two unique versions must be collected");
    }

    #[test]
    fn poisoned_collector_state_cancels_the_walk() {
        let collector = test_collector();
        let poison_target = Arc::clone(&collector);
        let _ = std::thread::spawn(move || {
            let _guard = poison_target.objects.lock().expect("fresh mutex should lock");
            panic!("poison heal collector");
        })
        .join();

        let error = collector.lock_objects().expect_err("poisoned collection must fail closed");
        assert_eq!(error, DiskError::FileCorrupt);
        assert!(collector.cancel.is_cancelled(), "a poisoned page collector must cancel its walk");
        assert!(collector.objects.lock().is_err(), "poisoned state must remain fail-closed");
    }

    #[test]
    fn semantic_decode_failure_records_error_and_cancels_walk() {
        let collector = test_collector();
        let entry = crc_valid_semantically_corrupt_entry("corrupt-object");

        collector.ingest(entry);

        let error = collector
            .take_decode_error()
            .expect("decode error state should remain readable")
            .expect("semantic metadata corruption must be recorded");
        assert_eq!(error, DiskError::FileCorrupt);
        assert!(collector.cancel.is_cancelled(), "semantic metadata corruption must cancel the disk walk");
    }

    #[tokio::test]
    async fn heal_walk_returns_crc_valid_semantic_decode_failure() {
        let bucket = "bucket";
        let object = "corrupt-object";
        let (temp_dirs, disks, set_disks) = hermetic_set_disks_isolated(1).await;
        disks[0].make_volume(bucket).await.expect("test bucket should be created");

        let object_dir = temp_dirs[0].path().join(bucket).join(object);
        tokio::fs::create_dir_all(&object_dir)
            .await
            .expect("test object directory should be created");
        tokio::fs::write(
            object_dir.join(crate::disk::STORAGE_FORMAT_FILE),
            crc_valid_semantically_corrupt_entry(object).metadata,
        )
        .await
        .expect("corrupt test metadata should be written");

        let error = set_disks
            .heal_walk_versions_page(bucket, "", None, 2, 2, false, false)
            .await
            .expect_err("semantic metadata corruption must fail the heal disk walk");

        assert_eq!(error, DiskError::FileCorrupt);
    }

    #[tokio::test]
    async fn heal_walk_single_drive_emits_unreadable_entry_without_selector_for_explicit_remove() {
        let bucket = "bucket";
        let object = "corrupt-object";
        let (temp_dirs, disks, set_disks) = hermetic_set_disks_isolated(1).await;
        disks[0].make_volume(bucket).await.expect("test bucket should be created");
        let object_dir = temp_dirs[0].path().join(bucket).join(object);
        tokio::fs::create_dir_all(&object_dir)
            .await
            .expect("test object directory should be created");
        tokio::fs::write(
            object_dir.join(crate::disk::STORAGE_FORMAT_FILE),
            crc_valid_semantically_corrupt_entry(object).metadata,
        )
        .await
        .expect("corrupt test metadata should be written");

        let page = set_disks
            .heal_walk_versions_page(bucket, "", None, 2, 2, false, true)
            .await
            .expect("explicit-remove walk should surface the unreadable whole-index entry");
        assert_eq!(page.0.len(), 1, "one corrupt object should be surfaced");
        assert_eq!(page.0[0].name, object);
        assert_eq!(
            page.0[0].version_id, None,
            "whole-index corruption must not masquerade as the nil version slot"
        );
    }

    #[tokio::test]
    async fn heal_walk_multi_drive_does_not_emit_unreadable_entry_for_explicit_remove() {
        let bucket = "bucket";
        let object = "corrupt-object";
        let (temp_dirs, disks, set_disks) = hermetic_set_disks_isolated(2).await;
        for (index, disk) in disks.iter().enumerate() {
            disk.make_volume(bucket).await.expect("test bucket should be created");
            let object_dir = temp_dirs[index].path().join(bucket).join(object);
            tokio::fs::create_dir_all(&object_dir)
                .await
                .expect("test object directory should be created");
            tokio::fs::write(
                object_dir.join(crate::disk::STORAGE_FORMAT_FILE),
                crc_valid_semantically_corrupt_entry(object).metadata,
            )
            .await
            .expect("corrupt test metadata should be written");
        }

        let error = set_disks
            .heal_walk_versions_page(bucket, "", None, 2, 2, false, true)
            .await
            .expect_err("multi-drive explicit remove must not emit unreadable entries as nil/absent versions");
        assert_eq!(error, DiskError::FileCorrupt);
    }

    #[test]
    fn source_walk_tolerates_one_source_less_than_read_quorum() {
        // Three sources at read quorum 2: one may fail, a second may not.
        assert_eq!(source_walk_min_disks(3, 2), 2);
        // Sixteen drives, four parity, one replaced: 15 sources, read quorum 12.
        assert_eq!(source_walk_min_disks(15, 12), 4);
        // Too few sources to rebuild anything still needs one answer.
        assert_eq!(source_walk_min_disks(1, 2), 1);
        assert_eq!(source_walk_min_disks(2, 2), 1);
    }

    const CONFIG_OBJECT: &str = "config/iam/format.json";

    /// Write one version of `object` in the system bucket of each drive in
    /// `holders`, as a committed system configuration object.
    async fn write_system_config(temp_dirs: &[tempfile::TempDir], holders: &[usize], object: &str, disk_count: usize) {
        use rustfs_filemeta::FileInfo;

        let parity = disk_count / 2;
        let mut info = FileInfo::new(object, disk_count - parity, parity);
        info.volume = crate::disk::RUSTFS_META_BUCKET.to_string();
        info.name = object.to_string();
        info.version_id = None;
        info.size = 0;
        info.mod_time = Some(OffsetDateTime::from_unix_timestamp(1).expect("fixture timestamp"));
        for &index in holders {
            info.erasure.index = info.erasure.distribution[index];
            assert!(info.has_valid_erasure_geometry());
            let mut metadata = FileMeta::new();
            metadata
                .add_version(info.clone())
                .expect("fixture metadata should accept the version");
            let bytes = metadata.marshal_msg().expect("fixture metadata should serialize");
            let object_dir = temp_dirs[index]
                .path()
                .join(crate::disk::RUSTFS_META_BUCKET)
                .join(rustfs_utils::path::encode_dir_object(object));
            tokio::fs::create_dir_all(&object_dir)
                .await
                .expect("object directory should be created");
            tokio::fs::write(object_dir.join(crate::disk::STORAGE_FORMAT_FILE), &bytes)
                .await
                .expect("fixture metadata should be written");
        }
    }

    fn target_name(set_disks: &SetDisks, index: usize) -> Vec<String> {
        vec![set_disks.set_endpoints[index].display_name().into_owned()]
    }

    async fn take_offline(set_disks: &SetDisks, indexes: &[usize]) {
        let mut disks = set_disks.disks.write().await;
        for &index in indexes {
            disks[index] = None;
        }
    }

    fn names(page: &(Vec<HealWalkVersion>, Option<String>, bool)) -> Vec<&str> {
        page.0.iter().map(|version| version.name.as_str()).collect()
    }

    /// The review case: both source drives fail to answer and the blank
    /// replacement holds no configuration. The union walk reports an empty,
    /// complete page; the source walk must not.
    #[tokio::test]
    async fn source_walk_fails_when_no_source_answers() {
        let (temp_dirs, _disks, set_disks) = hermetic_set_disks_isolated(3).await;
        write_system_config(&temp_dirs, &[0, 1], CONFIG_OBJECT, 3).await;
        take_offline(&set_disks, &[0, 1]).await;

        let union = set_disks
            .heal_walk_versions_page(crate::disk::RUSTFS_META_BUCKET, "config/", None, 1000, 10_000, false, false)
            .await
            .expect("the union walk accepts the blank replacement's answer");
        assert!(union.0.is_empty(), "the union walk sees no configuration");

        set_disks
            .heal_walk_source_versions_page(
                crate::disk::RUSTFS_META_BUCKET,
                "config/",
                None,
                1000,
                10_000,
                false,
                &target_name(&set_disks, 2),
            )
            .await
            .expect_err("a source walk with no answering source must fail");
    }

    #[tokio::test]
    async fn source_walk_must_not_hide_max_parity_configuration() {
        use crate::set_disk::ops::object::hermetic_set_disks_support::hermetic_set_disks_for_pool_with_default_parity_isolated;
        let (dirs, _disks, set) = hermetic_set_disks_for_pool_with_default_parity_isolated(6, 0, 1).await;
        write_system_config(&dirs, &[0, 1, 2], CONFIG_OBJECT, 6).await;
        take_offline(&set, &[0, 1, 2]).await;
        set.heal_walk_source_versions_page(
            crate::disk::RUSTFS_META_BUCKET,
            "config/",
            None,
            1000,
            10_000,
            false,
            &target_name(&set, 5),
        )
        .await
        .expect_err("two empty sources cannot rule out an object on three failed sources");
    }

    #[tokio::test]
    async fn replacement_iam_remnant_needs_explicit_misses_and_a_blank_target() {
        let (dirs, _disks, set) = hermetic_set_disks_isolated(3).await;
        let object = "config/iam/users/alice/identity.json";
        let target = target_name(&set, 0);
        write_system_config(&dirs, &[2], object, 3).await;
        let bucket = crate::disk::RUSTFS_META_BUCKET;
        let page = set
            .heal_walk_source_versions_page(bucket, "config/", None, 1000, 10_000, false, &target)
            .await
            .expect("list the unversioned source");
        assert_eq!(names(&page), [object]);
        let version = page.0[0].version_id.as_deref().expect("explicit null slot");
        assert_eq!(version, Uuid::nil().to_string());
        let (_, error) = set
            .heal_object(bucket, object, version, &Default::default())
            .await
            .expect("inspect the exact version");
        assert_eq!(error, Some(DiskError::ErasureReadQuorum));
        assert!(set.replacement_iam_remnant(object, &target).await.expect("probe lone source"));
        assert!(
            !set.replacement_iam_remnant(object, &target_name(&set, 2))
                .await
                .expect("nonblank target")
        );
        assert!(
            !set.replacement_iam_remnant(object, &["unknown".to_owned()])
                .await
                .expect("unknown target")
        );
        write_system_config(&dirs, &[1], object, 3).await;
        assert!(!set.replacement_iam_remnant(object, &target).await.expect("restored quorum"));
        let metadata = dirs[1]
            .path()
            .join(crate::disk::RUSTFS_META_BUCKET)
            .join(object)
            .join(crate::disk::STORAGE_FORMAT_FILE);
        tokio::fs::write(metadata, b"invalid").await.expect("damage one source");
        assert!(!set.replacement_iam_remnant(object, &target).await.expect("corrupt source"));
        take_offline(&set, &[1]).await;
        assert!(!set.replacement_iam_remnant(object, &target).await.expect("offline source"));
    }

    #[tokio::test]
    async fn source_walk_lists_configuration_with_one_source_down() {
        // Four drives, two parity: read quorum 2 of the three sources.
        let (temp_dirs, _disks, set_disks) = hermetic_set_disks_isolated(4).await;
        write_system_config(&temp_dirs, &[0, 1, 2], CONFIG_OBJECT, 4).await;
        take_offline(&set_disks, &[0]).await;

        let page = set_disks
            .heal_walk_source_versions_page(
                crate::disk::RUSTFS_META_BUCKET,
                "config/",
                None,
                1000,
                10_000,
                false,
                &target_name(&set_disks, 3),
            )
            .await
            .expect("two of three sources prove the listing complete");
        assert_eq!(names(&page), vec![CONFIG_OBJECT]);

        take_offline(&set_disks, &[1]).await;
        set_disks
            .heal_walk_source_versions_page(
                crate::disk::RUSTFS_META_BUCKET,
                "config/",
                None,
                1000,
                10_000,
                false,
                &target_name(&set_disks, 3),
            )
            .await
            .expect_err("read quorum of failed sources may hide a rebuildable object");
    }

    #[tokio::test]
    async fn source_walk_returns_empty_page_for_absent_configuration() {
        // Every drive holds the system bucket, none a configuration prefix.
        let (_temp_dirs, _disks, set_disks) = hermetic_set_disks_isolated(3).await;

        let page = set_disks
            .heal_walk_source_versions_page(
                crate::disk::RUSTFS_META_BUCKET,
                "config/",
                None,
                1000,
                10_000,
                false,
                &target_name(&set_disks, 2),
            )
            .await
            .expect("sources without a configuration prefix hold no configuration");
        assert!(page.0.is_empty());
        assert!(!page.2, "an empty prefix is a complete page");
    }

    #[tokio::test]
    async fn source_walk_rejects_a_target_outside_the_set() {
        let (_temp_dirs, _disks, set_disks) = hermetic_set_disks_isolated(3).await;

        let error = set_disks
            .heal_walk_source_versions_page(
                crate::disk::RUSTFS_META_BUCKET,
                "config/",
                None,
                1000,
                10_000,
                false,
                &["http://elsewhere:9000/data".to_string()],
            )
            .await
            .expect_err("a target that is not a drive of the set must be refused");
        assert_eq!(error, DiskError::DiskNotFound);
    }
}
