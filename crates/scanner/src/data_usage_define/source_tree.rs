// Copyright 2026 RustFS Team
// Licensed under the Apache License, Version 2.0.

use super::*;
use std::borrow::Cow;

/// A linked tree paused on a different physical replica. It contains only
/// traversal fields, so dormant sources cannot recursively contain each other.
#[derive(Clone, Debug, Deserialize)]
pub struct SourceTree {
    bucket: String,
    identity: DataUsageScanIdentity,
    started_plan: DataUsageScanPlanDigest,
    entries: HashMap<String, DataUsageEntry>,
    resume_after: Option<String>,
    checkpoint: Option<DataUsageScanCheckpoint>,
    coverage: Option<DataUsageScanCoverageReceipt>,
    cursor: Option<DataUsageRawEnumerationCursor>,
    index: Option<RawEnumerationPageIndex>,
    ancestors: Vec<RawEnumerationPageIndex>,
    #[serde(default)]
    coverage_measured_at: Option<u64>,
    #[serde(default)]
    maintenance_revisit: MaintenanceRevisit,
}

impl Serialize for SourceTree {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut map = serializer.serialize_map(Some(
            10 + usize::from(self.coverage_measured_at.is_some()) + usize::from(!self.maintenance_revisit.is_empty()),
        ))?;
        map.serialize_entry("bucket", &self.bucket)?;
        map.serialize_entry("identity", &self.identity)?;
        map.serialize_entry("started_plan", &self.started_plan)?;
        map.serialize_entry("entries", &OrderedEntries(&self.entries))?;
        map.serialize_entry("resume_after", &self.resume_after)?;
        map.serialize_entry("checkpoint", &self.checkpoint)?;
        map.serialize_entry("coverage", &self.coverage)?;
        map.serialize_entry("cursor", &self.cursor)?;
        map.serialize_entry("index", &self.index)?;
        map.serialize_entry("ancestors", &self.ancestors)?;
        if let Some(measured_at) = self.coverage_measured_at {
            map.serialize_entry("coverage_measured_at", &measured_at)?;
        }
        if !self.maintenance_revisit.is_empty() {
            map.serialize_entry("maintenance_revisit", &self.maintenance_revisit)?;
        }
        map.end()
    }
}

struct OrderedEntries<'a>(&'a HashMap<String, DataUsageEntry>);

impl Serialize for OrderedEntries<'_> {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        ordered_entries(self.0, serializer)
    }
}

impl SourceTree {
    fn matches(&self, bucket: &str, identity: DataUsageScanIdentity, started_plan: DataUsageScanPlanDigest) -> bool {
        self.bucket == bucket
            && self.identity.is_valid()
            && identity.is_valid()
            && self.identity.same_checkpoint_scope(&identity)
            && self.started_plan == started_plan
    }

    /// An inactive receipt may preserve an existing source position. Only an
    /// active, verified traversal can contribute new progress.
    pub(super) fn frontier(&self, info: &DataUsageCacheInfo) -> Option<&str> {
        let (identity, progress) = (info.scan_identity?, info.scan_progress?);
        if !self.matches(&info.name, identity, progress.started_plan) {
            return None;
        }
        self.coverage.as_ref().map(|receipt| receipt.through.as_str())
    }

    pub(super) fn maintenance_revisit(&self) -> MaintenanceRevisit {
        self.maintenance_revisit
    }

    /// Validate a dormant linked replica tree against the pre-mutation sweep
    /// state before re-binding its coverage receipt to the downgraded plan.
    /// Corrupt or mismatched dormant trees are dropped rather than re-signed.
    pub(crate) fn downgrade_after_mutation(self, old: &DataUsageCacheInfo) -> Option<Self> {
        let (old_identity, old_progress) = (old.scan_identity?, old.scan_progress?);
        if old.source.is_none()
            || !self.matches(&old.name, old_identity, old_progress.started_plan)
            || !self
                .entries
                .get(&hash_path(&self.bucket).0)
                .is_some_and(|root| !root.compacted)
        {
            return None;
        }
        let mut staged = DataUsageCache {
            info: DataUsageCacheInfo {
                name: self.bucket,
                leader_epoch: old.leader_epoch,
                source: old.source,
                cache_key_format: old.cache_key_format,
                scan_identity: Some(self.identity),
                scan_progress: Some(DataUsageScanProgress {
                    started_plan: self.started_plan,
                    requested_plan: old_progress.requested_plan,
                }),
                scan_resume_after: self.resume_after,
                scan_checkpoint: self.checkpoint,
                scan_coverage_receipt: self.coverage,
                scan_coverage_measured_at: self.coverage_measured_at,
                scan_raw_enumeration_cursor: self.cursor,
                scan_raw_enumeration_page_index: self.index,
                scan_raw_enumeration_path_page_indexes: self.ancestors,
                ..Default::default()
            },
            cache: self.entries,
        };
        staged.checked_flatten_complete_scope(&staged.info.name)?;
        let frontier = staged.validated_scan_frontier().map(str::to_owned);
        if staged.info.scan_coverage_receipt.is_some() && frontier.is_none() {
            return None;
        }
        if staged.info.scan_coverage_receipt.is_none()
            && (staged.info.scan_resume_after.is_some() || staged.info.scan_checkpoint.is_some())
            && staged.validated_bare_scan_cursor().is_none()
        {
            return None;
        }
        if staged.info.scan_raw_enumeration_cursor.is_some() && staged.validated_raw_enumeration_cursor().is_none() {
            return None;
        }
        if staged.info.scan_raw_enumeration_page_index.is_some() && staged.validated_raw_enumeration_page_index().is_none() {
            return None;
        }
        if !staged
            .info
            .scan_raw_enumeration_path_page_indexes
            .iter()
            .all(|index| staged.raw_enumeration_page_index_is_valid(index))
        {
            return None;
        }
        let downgraded = old_progress.downgrade_after_mutation(old.scan_mutation_origin);
        staged.info.scan_progress = Some(downgraded);
        if let Some(frontier) = frontier {
            staged.seal_scan_frontier(Some(&frontier)).ok()?;
        }
        Some(Self {
            bucket: staged.info.name,
            identity: self.identity,
            started_plan: downgraded.started_plan,
            entries: staged.cache,
            resume_after: staged.info.scan_resume_after,
            checkpoint: staged.info.scan_checkpoint,
            coverage: staged.info.scan_coverage_receipt,
            coverage_measured_at: staged.info.scan_coverage_measured_at,
            cursor: staged.info.scan_raw_enumeration_cursor,
            index: staged.info.scan_raw_enumeration_page_index,
            ancestors: staged.info.scan_raw_enumeration_path_page_indexes,
            maintenance_revisit: self.maintenance_revisit,
        })
    }
}

// Dormant trees live in the checkpoint header stream. A cold process has
// fresh HashMap seeds; preserve stable bytes for immutable Merkle pages.
fn ordered_entries<S: serde::Serializer>(
    entries: &HashMap<String, DataUsageEntry>,
    serializer: S,
) -> std::result::Result<S::Ok, S::Error> {
    let mut sorted = entries.iter().collect::<Vec<_>>();
    sorted.sort_unstable_by(|a, b| a.0.cmp(b.0));
    serializer.collect_map(sorted.into_iter().map(|(name, entry)| (name, entry.ordered_encoding())))
}

const COMPACT_SOURCE_LEN: usize = 3 + 43 + 1 + 43; // v2: plus two base64url SHA-256 digests and their separator.

impl DataUsageCacheInfo {
    /// Preserve a legacy key while its checksummed traversal is in flight. New
    /// receipts for long endpoints use two full SHA-256 digests, so path length
    /// cannot consume the name budget on each copy of a directory receipt.
    pub(crate) fn directory_source_key(&self, generation: &str, endpoint: &str) -> String {
        let legacy = format!("{generation}|{endpoint}");
        // A UUID and a short endpoint already fit within the compact representation.
        if legacy.len() <= COMPACT_SOURCE_LEN
            || self.scan_directory_source.as_ref() == Some(&legacy)
            || self.scan_source_trees.contains_key(&legacy)
            || self.scan_directory_work.iter().any(|work| work.endpoint() == legacy)
        {
            return legacy;
        }
        format!("v2:{}|{}", directory_fingerprint(generation), directory_fingerprint(endpoint))
    }
}

fn directory_fingerprint(value: &str) -> String {
    use sha2::{Digest, Sha256};
    rustfs_utils::crypto::base64_encode_url_safe_no_pad(&Sha256::digest(value.as_bytes()))
}

impl DataUsageCache {
    pub(crate) fn activate_directory_source(&mut self, source: String, endpoints: &HashSet<String>) {
        let (Some(identity), Some(progress)) = (self.info.scan_identity, self.info.scan_progress) else {
            return;
        };
        let previous = self.info.scan_directory_source.replace(source.clone());
        // Every production endpoint has an erasure-set slot. A disk replacement
        // cannot retain a backup under the same slot or under a retired endpoint.
        let current_location = directory_source_location(&source);
        let live_locations: HashSet<_> = endpoints.iter().map(|endpoint| directory_fingerprint(endpoint)).collect();
        let other_live_location = |key: &str| {
            let location = directory_source_location(key);
            location != current_location && live_locations.contains(location.as_ref())
        };
        self.info
            .scan_directory_work
            .retain(|work| work.endpoint() == source || other_live_location(work.endpoint()));
        self.info.scan_source_trees.retain(|key, tree| {
            tree.matches(&self.info.name, identity, progress.started_plan) && (key == &source || other_live_location(key))
        });
        let Some(previous) = previous else {
            // Pre-source checkpoints identify an erasure set but never recorded
            // which disk supplied the partial tree. The same keys can have
            // different metadata on another replica. Keep the certified usage,
            // repair obligations and observations outside this traversal.
            if self.has_scan_position() {
                self.clear_active_directory_traversal();
            }
            return;
        };
        if previous == source {
            return;
        }
        let entries = std::mem::take(&mut self.cache);
        let linked = entries.get(&hash_path(&self.info.name).0).is_some_and(|root| !root.compacted);
        let previous_tree = SourceTree {
            bucket: self.info.name.clone(),
            identity,
            started_plan: progress.started_plan,
            entries,
            resume_after: self.info.scan_resume_after.take(),
            checkpoint: self.info.scan_checkpoint.take(),
            coverage: self.info.scan_coverage_receipt.take(),
            coverage_measured_at: self.info.scan_coverage_measured_at.take(),
            cursor: self.info.scan_raw_enumeration_cursor.take(),
            index: self.info.scan_raw_enumeration_page_index.take(),
            ancestors: std::mem::take(&mut self.info.scan_raw_enumeration_path_page_indexes),
            maintenance_revisit: std::mem::take(&mut self.info.scan_maintenance_revisit),
        };
        if linked && other_live_location(&previous) {
            self.info.scan_source_trees.insert(previous, Arc::new(previous_tree));
        }
        if let Some(tree) = self.info.scan_source_trees.remove(&source) {
            let tree = Arc::unwrap_or_clone(tree);
            self.cache = tree.entries;
            self.info.scan_resume_after = tree.resume_after;
            self.info.scan_coverage_receipt = tree.coverage;
            self.info.scan_coverage_measured_at = tree.coverage_measured_at;
            self.info.scan_checkpoint = tree.checkpoint;
            self.info.scan_raw_enumeration_cursor = tree.cursor;
            self.info.scan_raw_enumeration_page_index = tree.index;
            self.info.scan_raw_enumeration_path_page_indexes = tree.ancestors;
            self.info.scan_maintenance_revisit = tree.maintenance_revisit;
            // A dormant tree must provide the same coverage/graph guarantees
            // required of an active checkpoint. Validate its receipt under the
            // saved identity before re-signing it under the adopted epoch;
            // signing first would turn corrupt accounting into trusted work.
            self.info.scan_identity = Some(tree.identity);
            let graph_valid = self.checked_flatten_complete_scope(&self.info.name).is_some();
            let frontier = self.validated_scan_frontier().map(str::to_owned);
            let receipt_valid = self.info.scan_coverage_receipt.is_none() || frontier.is_some();
            self.info.scan_identity = Some(identity);
            if !graph_valid || !receipt_valid {
                self.clear_active_directory_traversal();
                return;
            }
            if tree.identity != identity
                && let Some(frontier) = frontier
                && self.seal_scan_frontier(Some(&frontier)).is_err()
            {
                self.clear_active_directory_traversal();
            }
        }
    }
    pub(crate) fn clear_active_directory_traversal(&mut self) {
        self.cache.clear();
        self.info.scan_resume_after = None;
        self.info.scan_checkpoint = None;
        self.info.scan_coverage_receipt = None;
        self.info.scan_coverage_measured_at = None;
        self.info.scan_raw_enumeration_cursor = None;
        self.info.scan_raw_enumeration_page_index = None;
        self.info.scan_raw_enumeration_path_page_indexes.clear();
        self.info.scan_maintenance_revisit = MaintenanceRevisit::default();
    }
}

fn directory_source_location(source: &str) -> Cow<'_, str> {
    match source.split_once('|') {
        Some((generation, location)) if generation.starts_with("v2:") => Cow::Borrowed(location),
        Some((_, endpoint)) => Cow::Owned(directory_fingerprint(endpoint)),
        None => Cow::Owned(directory_fingerprint(source)),
    }
}

#[cfg(test)]
mod handoff_tests;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn long_source_keys_preserve_inflight_legacy_receipts_and_detect_disk_replacement() {
        let endpoint = format!("/mnt/{}/disk", "tenant".repeat(30));
        let mut info = DataUsageCacheInfo::default();
        let compact = info.directory_source_key("old-generation", &endpoint);
        assert_eq!(compact.len(), COMPACT_SOURCE_LEN);
        let legacy = format!("old-generation|{endpoint}");
        assert_eq!(directory_source_location(&compact), directory_source_location(&legacy));
        info.scan_directory_source = Some(legacy.clone());
        assert_eq!(info.directory_source_key("old-generation", &endpoint), legacy);
        let replaced = info.directory_source_key("new-generation", &endpoint);
        assert_ne!(replaced, compact);
        assert_eq!(directory_source_location(&replaced), directory_source_location(&compact));
        assert_ne!(
            directory_source_location(&compact),
            directory_source_location(&info.directory_source_key("old-generation", &format!("{endpoint}2")))
        );
    }

    #[derive(Serialize, Deserialize)]
    struct LegacySourceTree {
        bucket: String,
        identity: DataUsageScanIdentity,
        started_plan: DataUsageScanPlanDigest,
        entries: HashMap<String, DataUsageEntry>,
        resume_after: Option<String>,
        checkpoint: Option<DataUsageScanCheckpoint>,
        coverage: Option<DataUsageScanCoverageReceipt>,
        cursor: Option<DataUsageRawEnumerationCursor>,
        index: Option<RawEnumerationPageIndex>,
        ancestors: Vec<RawEnumerationPageIndex>,
    }

    #[test]
    fn source_tree_measurement_metadata_preserves_legacy_codecs() {
        let tree = SourceTree {
            bucket: "bucket".into(),
            identity: DataUsageScanIdentity {
                version: DATA_USAGE_SCAN_CHECKPOINT_VERSION,
                bucket_incarnation: uuid::Uuid::from_u128(1),
                set_layout: DataUsageScanPlanDigest([2; 32]),
                publication_epoch: 0,
                tier_registry_generation: 0,
                scan_mode: HealScanMode::Normal,
            },
            started_plan: DataUsageScanPlanDigest([3; 32]),
            entries: HashMap::from([("bucket".into(), DataUsageEntry::default())]),
            resume_after: None,
            checkpoint: None,
            coverage: None,
            cursor: None,
            index: None,
            ancestors: Vec::new(),
            coverage_measured_at: Some(10_000),
            maintenance_revisit: MaintenanceRevisit {
                policies: MaintenancePolicies {
                    lifecycle: MaintenancePolicy::Active(DataUsageScanPlanDigest([7; 32])),
                    ..Default::default()
                },
                rewinds: 1,
                recovery: [
                    MaintenanceRecovery::Used,
                    MaintenanceRecovery::AwaitingRead,
                    MaintenanceRecovery::Ready,
                ],
            },
        };
        let bytes = rmp_serde::to_vec(&tree).expect("encode additive named source tree");
        let current: SourceTree = rmp_serde::from_slice(&bytes).expect("current reader keeps additive fields");
        assert_eq!(
            (current.coverage_measured_at, current.maintenance_revisit),
            (Some(10_000), tree.maintenance_revisit)
        );
        let bytes = rmp_serde::to_vec(&(tree.maintenance_revisit.policies, 1_u64)).expect("encode old revisit position");
        let previous: MaintenanceRevisit = rmp_serde::from_slice(&bytes).expect("decode without recovery state");
        assert_eq!(previous.recovery, [MaintenanceRecovery::Ready; 3]);
        let bytes = rmp_serde::to_vec(&tree).expect("encode additive named source tree");
        let old: LegacySourceTree = rmp_serde::from_slice(&bytes).expect("old reader ignores diagnostic time");
        let bytes = rmp_serde::to_vec(&old).expect("encode old positional source tree");
        let recovered: SourceTree = rmp_serde::from_slice(&bytes).expect("new reader accepts old positional source tree");
        assert_eq!(recovered.bucket, tree.bucket);
        assert_eq!(recovered.entries.len(), 1);
        assert_eq!(recovered.coverage_measured_at, None);
        assert!(recovered.maintenance_revisit.is_empty());
    }
}
