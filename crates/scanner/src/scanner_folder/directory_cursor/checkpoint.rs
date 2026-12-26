// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Instant, SystemTime};

use super::{DirectoryScope, DirectoryStamp, DirectoryWork, FolderScanMode, native_io, pages::NamePage};
use crate::data_usage_define::{
    DataUsageCacheInfo, DataUsageCacheSource, DataUsageEntry, DataUsageScanIdentity, DataUsageScanProgress,
};
use serde::ser::{SerializeMap, SerializeStruct};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

const RETRIED_REVALIDATION_VERSION: u8 = 3;

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct Scope {
    bucket: String,
    source: DataUsageCacheSource,
    identity: DataUsageScanIdentity,
    progress: DataUsageScanProgress,
    mode: u8,
    prefixes: Option<[u8; 32]>,
    watch: Option<[u8; 32]>,
}

impl Scope {
    fn may_adopt(&self, current: &Self) -> bool {
        self.bucket == current.bucket
            && self.source == current.source
            // The publication epoch is process-local and moves across leader
            // handoff/restart; the physical directory work it guards does not.
            && self.identity.is_valid()
            && current.identity.is_valid()
            && self.identity.same_checkpoint_scope(&current.identity)
            && self.mode == current.mode
            && self.prefixes == current.prefixes
            && self.progress.started_plan == current.progress.started_plan
            && self.watch == current.watch
            && (self.progress == current.progress || current.progress.started_plan != current.progress.requested_plan)
    }
    pub(super) fn new(owner: &DirectoryScope) -> Self {
        let mode = match owner.mode {
            FolderScanMode::Namespace => 0,
            FolderScanMode::ErasureCandidate {
                reuse_namespace,
                parent_has_metadata,
            } => 1 + u8::from(reuse_namespace) + 2 * u8::from(parent_has_metadata),
        };
        let prefixes = owner.prefix_scope.as_ref().map(|scope| {
            let mut entries: Vec<_> = scope.selected_top_level_entries.iter().collect();
            entries.sort_unstable();
            let mut hash = Sha256::new();
            for entry in entries {
                hash.update(u64::try_from(entry.len()).unwrap_or(u64::MAX).to_le_bytes());
                hash.update(entry.as_bytes());
            }
            hash.finalize().into()
        });
        Self {
            bucket: owner.bucket.to_string(),
            source: owner.source,
            identity: owner.identity,
            progress: owner.progress,
            mode,
            prefixes,
            watch: owner.watch,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Physical {
    pub(crate) endpoint: String,
    device: u64,
    inode: u64,
    changed: (i64, i64),
    modified: SystemTime,
}

impl Physical {
    pub(super) fn apply_times(&self, stamp: &mut DirectoryStamp) {
        stamp.modified = self.modified;
        #[cfg(unix)]
        {
            stamp.changed = self.changed;
        }
    }
    #[cfg(unix)]
    pub(super) fn of(endpoint: &str, stamp: &DirectoryStamp) -> Option<Self> {
        Some(Self {
            endpoint: endpoint.to_owned(),
            device: stamp.device,
            inode: stamp.inode,
            changed: stamp.changed,
            modified: stamp.modified,
        })
    }
    #[cfg(windows)]
    pub(super) fn of(endpoint: &str, stamp: &DirectoryStamp) -> Option<Self> {
        let (device, inode, created) = stamp.physical?;
        Some(Self {
            endpoint: endpoint.to_owned(),
            device,
            inode,
            changed: (created, 0),
            modified: stamp.modified,
        })
    }
    #[cfg(not(any(unix, windows)))]
    pub(super) fn of(_endpoint: &str, _stamp: &DirectoryStamp) -> Option<Self> {
        None
    }
}

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Aggregate {
    pub(super) through: String,
    pub(super) value: DataUsageEntry,
}

/// Immutable directory membership and the last fully counted compacted child.
/// The active child's provisional contribution is never part of this receipt.
#[derive(Clone, Debug, Deserialize)]
pub struct DirectoryCheckpoint {
    version: u8,
    pub(super) parent: String,
    scope: Scope,
    pub(super) physical: Option<Physical>,
    pub(super) pages: Vec<NamePage>,
    pub(super) anchor: Option<native_io::DirectoryAnchor>,
    pub(super) entries_read: u64,
    pub(super) sealed: bool,
    pub(super) part: Option<String>,
    pub(super) metadata: bool,
    pub(super) aggregate: Option<Aggregate>,
    endpoint: String,
    digest: [u8; 32],
    /// Diagnostic time of the last acknowledged aggregate, never a save time.
    #[serde(default)]
    pub(super) measured_at: Option<u64>,
    /// Creation time of the listed directory. It lets a completed listing
    /// survive a change of the directory's contents without trusting a reused
    /// inode. It can only narrow adoption, so the coverage checksum omits it
    /// and older readers keep requiring identical directory times.
    #[serde(default)]
    pub(super) birth: Option<SystemTime>,
    /// Versions two and three count (pivot, end] followed by [start, pivot].
    /// Version three records that a second coverage reanchor was used.
    #[serde(default)]
    pub(super) pivot: Option<String>,
}

impl Serialize for DirectoryCheckpoint {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        if self.measured_at.is_none() && self.birth.is_none() && self.pivot.is_none() {
            // Enumeration-only receipts retain the compact version-one bytes
            // so optional diagnostics do not enlarge each name-budget quantum.
            let mut state = serializer.serialize_struct("DirectoryCheckpoint", 13)?;
            state.serialize_field("version", &self.version)?;
            state.serialize_field("parent", &self.parent)?;
            state.serialize_field("scope", &self.scope)?;
            state.serialize_field("physical", &self.physical)?;
            state.serialize_field("pages", &self.pages)?;
            state.serialize_field("anchor", &self.anchor)?;
            state.serialize_field("entries_read", &self.entries_read)?;
            state.serialize_field("sealed", &self.sealed)?;
            state.serialize_field("part", &self.part)?;
            state.serialize_field("metadata", &self.metadata)?;
            state.serialize_field("aggregate", &self.aggregate)?;
            state.serialize_field("endpoint", &self.endpoint)?;
            state.serialize_field("digest", &self.digest)?;
            return state.end();
        }
        // Version-one readers accept named fields and ignore the additive
        // ones. Keep the existing coverage checksum unchanged.
        let additive = [self.measured_at.is_some(), self.birth.is_some(), self.pivot.is_some()];
        let mut map = serializer.serialize_map(Some(13 + additive.into_iter().filter(|present| *present).count()))?;
        map.serialize_entry("version", &self.version)?;
        map.serialize_entry("parent", &self.parent)?;
        map.serialize_entry("scope", &self.scope)?;
        map.serialize_entry("physical", &self.physical)?;
        map.serialize_entry("pages", &self.pages)?;
        map.serialize_entry("anchor", &self.anchor)?;
        map.serialize_entry("entries_read", &self.entries_read)?;
        map.serialize_entry("sealed", &self.sealed)?;
        map.serialize_entry("part", &self.part)?;
        map.serialize_entry("metadata", &self.metadata)?;
        map.serialize_entry("aggregate", &self.aggregate)?;
        map.serialize_entry("endpoint", &self.endpoint)?;
        map.serialize_entry("digest", &self.digest)?;
        if let Some(measured_at) = self.measured_at {
            map.serialize_entry("measured_at", &measured_at)?;
        }
        if let Some(birth) = &self.birth {
            map.serialize_entry("birth", birth)?;
        }
        if let Some(pivot) = &self.pivot {
            map.serialize_entry("pivot", pivot)?;
        }
        map.end()
    }
}

/// Physical progress orders only callbacks from the same directory generation.
/// The coordinator uses these receipts for fair scheduling, never for coverage.
#[derive(Clone, Debug)]
pub(crate) struct DirectoryReadProgress {
    pub(crate) parent: String,
    pub(crate) physical: Physical,
    position: (u64, bool),
}
impl DirectoryReadProgress {
    pub(crate) fn same_source(&self, other: &Self) -> bool {
        self.parent == other.parent && self.physical == other.physical
    }
    pub(crate) fn extends(&self, older: &Self) -> bool {
        self.same_source(older) && self.position >= older.position
    }
}

#[derive(Clone, Debug)]
pub(crate) struct DirectoryProgress {
    pub(crate) parent: String,
    pub(crate) physical: Physical,
    manifest: [u8; 32],
    through: String,
    pivot: Option<String>,
}
impl DirectoryProgress {
    pub(crate) fn same_source(&self, previous: &Self) -> bool {
        self.parent == previous.parent
            && self.physical == previous.physical
            && self.manifest == previous.manifest
            && self.pivot == previous.pivot
    }
    pub(crate) fn extends(&self, previous: &Self) -> bool {
        let position = |receipt: &Self| receipt.pivot.as_ref().is_some_and(|pivot| &receipt.through <= pivot);
        self.same_source(previous) && (position(self), &self.through) >= (position(previous), &previous.through)
    }
    pub(crate) fn covers(&self, path: &str) -> bool {
        compacted_child_covers(&self.parent, self.pivot.as_deref(), &self.through, path)
    }
}

fn compacted_child_covers(parent: &str, pivot: Option<&str>, through: &str, path: &str) -> bool {
    path.strip_prefix(parent)
        .and_then(|tail| tail.strip_prefix('/'))
        .and_then(|tail| tail.split('/').next())
        .is_some_and(|child| match pivot {
            None => child <= through,
            Some(pivot) if through > pivot => child > pivot && child <= through,
            Some(pivot) => child > pivot || child <= through,
        })
}

impl DirectoryCheckpoint {
    /// Deserialize each replica's independent receipt, then intern equal
    /// verified immutable name pages across the bucket's active directories.
    pub(crate) fn verified_work(work: Vec<Self>, info: &DataUsageCacheInfo) -> Vec<Self> {
        let mut shared = HashMap::new();
        work.into_iter()
            .filter(|receipt| receipt.is_bound_to(info))
            .map(|mut receipt| {
                for page in &mut receipt.pages {
                    let canonical = shared.entry(*page.digest()).or_insert_with(|| page.clone());
                    *page = canonical.clone();
                }
                receipt
            })
            .collect()
    }
    pub(crate) fn parent(&self) -> &str {
        &self.parent
    }

    pub(crate) fn is_circular(&self) -> bool {
        self.pivot.is_some()
    }

    pub(crate) fn revalidation_retry_used(&self) -> bool {
        self.version == RETRIED_REVALIDATION_VERSION
    }

    /// Retain the scheduling position and membership only as long as the
    /// directory stamp still matches. No count crosses the writer generation.
    pub(crate) fn restart_at_counted_child(
        &self,
        info: &DataUsageCacheInfo,
        progress: DataUsageScanProgress,
        watch: Option<[u8; 32]>,
    ) -> Option<Self> {
        if self.parent != info.name
            || self.scope.mode != 0
            || self.scope.prefixes.is_some()
            || Some(self.endpoint.as_str()) != info.scan_directory_source.as_deref()
        {
            return None;
        }
        let pivot = self
            .aggregate
            .as_ref()
            .map(|done| &done.through)
            .or(self.pivot.as_ref())?
            .clone();
        let manifest = self.bound_manifest(info)?;
        let mut fresh = self.clone();
        fresh.version = if self.is_circular() { RETRIED_REVALIDATION_VERSION } else { 2 };
        fresh.scope.progress = progress;
        fresh.scope.watch = watch;
        fresh.scope.identity = info.scan_identity?;
        fresh.pivot = Some(pivot);
        fresh.aggregate = None;
        fresh.measured_at = None;
        fresh.birth = None;
        fresh.digest = fresh.checksum(manifest)?;
        Some(fresh)
    }

    pub(super) fn manifest(&self) -> [u8; 32] {
        let mut hash = Sha256::new();
        for p in &self.pages {
            hash.update(p.digest());
        }
        hash.finalize().into()
    }
    fn checksum(&self, manifest: [u8; 32]) -> Option<[u8; 32]> {
        // Nested usage distributions can contain maps. Canonicalize those
        // map keys before hashing so restart hash randomization is irrelevant.
        let mut aggregate = serde_json::to_value(&self.aggregate).ok()?;
        aggregate.sort_all_objects();
        let header = rmp_serde::to_vec_named(&(
            self.version,
            &self.parent,
            &self.scope,
            &self.physical,
            &self.anchor,
            self.entries_read,
            self.sealed,
            &self.part,
            self.metadata,
            manifest,
            aggregate,
            &self.endpoint,
        ))
        .ok()?;
        let mut hash = Sha256::new();
        hash.update(header);
        if let Some(pivot) = &self.pivot {
            hash.update(pivot.as_bytes());
        }
        Some(hash.finalize().into())
    }
    pub(crate) fn is_bound_to(&self, info: &DataUsageCacheInfo) -> bool {
        self.bound_manifest(info).is_some()
    }

    // A changed child downgrades the enclosing sweep, including any compacted
    // totals. Validate the old receipt before binding it to the mixed plan.
    pub(in crate::scanner_folder) fn downgrade_after_mutation(mut self, old: &DataUsageCacheInfo) -> Option<Self> {
        let manifest = self.bound_manifest(old)?;
        self.scope.progress = old.scan_progress?.downgrade_after_mutation(old.scan_mutation_origin);
        self.digest = self.checksum(manifest)?;
        Some(self)
    }

    fn bound_manifest(&self, info: &DataUsageCacheInfo) -> Option<[u8; 32]> {
        let matches_scope = self.scope.bucket == info.name
            && self.scope.identity.is_valid()
            && info
                .scan_identity
                .is_some_and(|identity| identity.is_valid() && self.scope.identity.same_checkpoint_scope(&identity))
            && Some(self.scope.source) == info.source
            && info
                .scan_progress
                .is_some_and(|p| p.started_plan == self.scope.progress.started_plan)
            && (self.parent == info.name
                || self
                    .parent
                    .strip_prefix(&info.name)
                    .and_then(|p| p.strip_prefix('/'))
                    .is_some_and(|tail| tail.split('/').all(super::valid_component)));
        if matches_scope { self.validated_manifest() } else { None }
    }
    pub(crate) fn scheduling_progress(
        &self,
        info: &DataUsageCacheInfo,
    ) -> (Option<DirectoryReadProgress>, Option<DirectoryProgress>) {
        let Some(physical) = self.physical.as_ref() else {
            return (None, None);
        };
        if self.entries_read == 0 && self.aggregate.is_none() {
            return (None, None);
        }
        let Some(manifest) = self.bound_manifest(info) else {
            return (None, None);
        };
        let listing = (self.entries_read > 0).then(|| DirectoryReadProgress {
            parent: self.parent.clone(),
            physical: physical.clone(),
            position: (self.entries_read, self.sealed),
        });
        let compacted = self
            .aggregate
            .as_ref()
            .map(|done| self.compacted_progress(physical, manifest, &done.through));
        (listing, compacted)
    }
    fn compacted_progress(&self, physical: &Physical, manifest: [u8; 32], through: &str) -> DirectoryProgress {
        DirectoryProgress {
            parent: self.parent.clone(),
            physical: physical.clone(),
            manifest,
            through: through.to_owned(),
            pivot: self.pivot.clone(),
        }
    }
    pub(crate) fn progress(&self, info: &DataUsageCacheInfo) -> Option<DirectoryProgress> {
        let done = self.aggregate.as_ref()?;
        let physical = self.physical.as_ref()?;
        let manifest = self.bound_manifest(info)?;
        Some(self.compacted_progress(physical, manifest, &done.through))
    }
    pub(crate) fn covers_bound_path(&self, info: &DataUsageCacheInfo, path: &str) -> bool {
        self.aggregate.as_ref().is_some_and(|done| {
            compacted_child_covers(&self.parent, self.pivot.as_deref(), &done.through, path) && self.is_bound_to(info)
        })
    }
    /// A display contribution contains only acknowledged compacted children.
    pub(crate) fn display_usage(&self, info: &DataUsageCacheInfo) -> Option<(DirectoryProgress, &DataUsageEntry, Option<u64>)> {
        Some((self.progress(info)?, &self.aggregate.as_ref()?.value, self.measured_at))
    }
    pub(crate) fn endpoint(&self) -> &str {
        &self.endpoint
    }
    fn valid_for(&self, parent: &str, owner: &Scope) -> bool {
        self.parent == parent && self.scope.may_adopt(owner) && self.validated_manifest().is_some()
    }
    fn validated_manifest(&self) -> Option<[u8; 32]> {
        if !(self.physical.as_ref().is_some_and(|source| source.endpoint == self.endpoint)
            && (self.sealed || self.anchor.is_some()))
        {
            return None;
        }
        match (self.version, &self.pivot) {
            (1, None) => {}
            (2 | RETRIED_REVALIDATION_VERSION, Some(pivot))
                if self.sealed
                    && self.parent == self.scope.bucket
                    && self.scope.mode == 0
                    && self.scope.prefixes.is_none()
                    && super::valid_component(pivot)
                    && self.pages.iter().any(|page| page.contains(pivot)) => {}
            _ => return None,
        }
        let manifest = self.manifest();
        (self.checksum(manifest) == Some(self.digest)
            && self.pages.iter().all(NamePage::valid)
            && self.part.as_deref().is_none_or(super::super::is_erasure_part_name)
            && self.aggregate.as_ref().is_none_or(|done| {
                self.sealed
                    && super::valid_component(&done.through)
                    && done.value.children.is_empty()
                    && done.value.failed_objects == 0
                    && self.pages.iter().any(|page| page.contains(&done.through))
            }))
        .then_some(manifest)
    }
    pub(super) fn birth_conflicts(&self, birth: Option<SystemTime>) -> bool {
        self.birth.zip(birth).is_some_and(|(listed, current)| listed != current)
    }

    pub(super) fn restore_allowed(
        &self,
        parent: &str,
        owner: &Scope,
        physical: &Option<Physical>,
        birth: Option<SystemTime>,
    ) -> bool {
        self.valid_for(parent, owner)
            && self.physical.is_some()
            && &self.physical == physical
            && !self.birth_conflicts(birth)
            && (self.sealed || self.anchor.is_some())
    }
    /// The times at which a completed listing was taken, when the same
    /// directory has only gained or lost children since then. A native read
    /// position is never carried across such a change, and object data
    /// directories are cheap to list again.
    pub(super) fn listed_before_mutation(
        &self,
        parent: &str,
        owner: &Scope,
        current: &Physical,
        birth: Option<SystemTime>,
    ) -> Option<&Physical> {
        let listed = self.physical.as_ref()?;
        (self.sealed
            && self.scope.mode == 0
            && (self.pivot.is_none() || self.aggregate.is_some())
            && self.birth.is_some()
            && self.birth == birth
            && listed != current
            && listed.endpoint == current.endpoint
            && (listed.device, listed.inode) == (current.device, current.inode)
            && self.valid_for(parent, owner))
        .then_some(listed)
    }
}

pub(in crate::scanner_folder) type Saved = Arc<Mutex<Option<DirectoryCheckpoint>>>;

pub(super) struct Recorder {
    pub(super) slot: Saved,
    pub(super) scope: Scope,
    parent: String,
    physical: Option<Physical>,
    birth: Option<SystemTime>,
    pub(super) anchor: Option<native_io::DirectoryAnchor>,
    pub(super) entries_read: u64,
    pub(super) part: Option<String>,
    pub(super) metadata: bool,
    pub(super) valid_names: bool,
    endpoint: String,
    revalidation_retry_used: bool,
    pub(super) last_update: Instant,
}

impl Recorder {
    pub(super) fn new(
        slot: Saved,
        parent: &str,
        scope: Scope,
        endpoint: String,
        physical: Option<Physical>,
        birth: Option<SystemTime>,
        previous: Option<&DirectoryCheckpoint>,
    ) -> Self {
        Self {
            slot,
            scope,
            parent: parent.to_owned(),
            physical,
            birth,
            endpoint,
            anchor: previous.and_then(|p| p.anchor.clone()),
            entries_read: previous.map_or(0, |p| p.entries_read),
            part: previous.and_then(|p| p.part.clone()),
            metadata: previous.is_some_and(|p| p.metadata),
            valid_names: true,
            revalidation_retry_used: previous.is_some_and(DirectoryCheckpoint::revalidation_retry_used),
            last_update: Instant::now(),
        }
    }
    pub(super) fn save(&self, work: &DirectoryWork) {
        // An ordinary object directory is cheaper to reopen. Only a reader
        // which can actually resume or a closed directory can be checkpointed.
        let sealed = work.names.ready();
        let aggregate = if work.compacted && !work.gap {
            work.names.through().map(|through| Aggregate {
                through: through.to_owned(),
                value: work.compacted_total.clone(),
            })
        } else {
            None
        };
        let snapshot = if self.valid_names
            && self.physical.as_ref().is_some_and(|source| source.endpoint == self.endpoint)
            && (sealed || self.anchor.is_some())
        {
            let mut checkpoint = DirectoryCheckpoint {
                version: match (work.names.pivot.is_some(), self.revalidation_retry_used) {
                    (false, _) => 1,
                    (true, false) => 2,
                    (true, true) => RETRIED_REVALIDATION_VERSION,
                },
                pivot: work.names.pivot.clone(),
                parent: self.parent.clone(),
                scope: self.scope.clone(),
                physical: self.physical.clone(),
                anchor: (!sealed).then(|| self.anchor.clone()).flatten(),
                entries_read: self.entries_read,
                pages: work.names.snapshot(),
                sealed,
                part: self.part.clone(),
                metadata: self.metadata,
                aggregate,
                endpoint: self.endpoint.clone(),
                digest: [0; 32],
                measured_at: work.measured_at,
                birth: self.birth.filter(|_| sealed),
            };
            checkpoint.checksum(checkpoint.manifest()).map(|digest| {
                checkpoint.digest = digest;
                checkpoint
            })
        } else {
            None
        };
        *self.slot.lock().unwrap_or_else(|p| p.into_inner()) = snapshot;
    }
}

#[cfg(all(test, target_os = "linux"))]
impl DirectoryCheckpoint {
    pub(in crate::scanner_folder) fn listing_position(&self) -> (u64, bool) {
        (self.entries_read, self.sealed)
    }
    pub(in crate::scanner_folder) fn replace_birth(&mut self, birth: Option<SystemTime>) {
        self.birth = birth;
    }
}

#[cfg(test)]
mod storage_fixture;
