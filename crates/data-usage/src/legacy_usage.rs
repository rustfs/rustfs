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
//! Strict reader for usage snapshots produced before the current cycle protocol.

use crate::DataUsageInfo;
use serde::{Deserialize, Serialize};
use std::{collections::HashMap, time::SystemTime};

/// A frozen legacy estimate for a single v2 bootstrap, separate from measured usage.
pub const LEGACY_QUOTA_BOOTSTRAP_OBJECT_NAME: &str = ".usage.legacy-quota.json";

#[derive(Clone, Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LegacyQuotaEstimate {
    pub sampled_at: SystemTime,
    #[serde(deserialize_with = "deserialize_unique_sizes")]
    pub sizes: HashMap<String, u64>,
}

impl LegacyQuotaEstimate {
    /// The caller has validated the legacy wire before projecting the estimate.
    pub fn from_validated_snapshot(snapshot: &DataUsageInfo) -> Option<Self> {
        Some(Self {
            sampled_at: snapshot.last_update?,
            sizes: snapshot
                .buckets_usage
                .iter()
                .map(|(name, usage)| (name.clone(), usage.size))
                .collect(),
        })
    }
}

#[derive(Debug, Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub struct LegacyQuotaBootstrap {
    schema_version: u16,
    rebuild_generation: String,
    pub estimate: Option<LegacyQuotaEstimate>,
}

impl LegacyQuotaBootstrap {
    pub fn for_marker(marker: &DataUsageInfo, estimate: Option<LegacyQuotaEstimate>) -> Option<Self> {
        let archive = Self {
            schema_version: 1,
            rebuild_generation: marker.usage_snapshot_rebuild_generation.clone()?,
            estimate,
        };
        archive.matches_marker(marker).then_some(archive)
    }

    /// The existing rebuild UUID survives older writers that fence the marker.
    pub fn matches_marker(&self, marker: &DataUsageInfo) -> bool {
        self.schema_version == 1
            && !self.rebuild_generation.is_empty()
            && marker.has_usage_bootstrap_marker_shape()
            && !marker.usage_snapshot_initial_bootstrap
            && marker.usage_snapshot_rebuild_generation.as_ref() == Some(&self.rebuild_generation)
            && marker
                .last_update
                .is_some_and(|cutoff| self.estimate.as_ref().is_none_or(|estimate| estimate.sampled_at <= cutoff))
    }
}

fn deserialize_unique_sizes<'de, D: serde::Deserializer<'de>>(deserializer: D) -> Result<HashMap<String, u64>, D::Error> {
    LegacyUniqueMap::deserialize(deserializer).map(|values| values.0)
}

struct LegacyOptional<T> {
    present: bool,
    value: Option<T>,
}

impl<T> Default for LegacyOptional<T> {
    fn default() -> Self {
        Self {
            present: false,
            value: None,
        }
    }
}

fn deserialize_legacy_optional<'de, D, T>(deserializer: D) -> Result<LegacyOptional<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer).map(|value| LegacyOptional { present: true, value })
}

struct LegacyUniqueMap<V>(std::collections::HashMap<String, V>);

impl<'de, V> Deserialize<'de> for LegacyUniqueMap<V>
where
    V: Deserialize<'de>,
{
    fn deserialize<D>(deserializer: D) -> Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct UniqueMapVisitor<V>(std::marker::PhantomData<V>);

        impl<'de, V> serde::de::Visitor<'de> for UniqueMapVisitor<V>
        where
            V: Deserialize<'de>,
        {
            type Value = LegacyUniqueMap<V>;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("a JSON object without duplicate keys")
            }

            fn visit_map<A>(self, mut entries: A) -> Result<Self::Value, A::Error>
            where
                A: serde::de::MapAccess<'de>,
            {
                let mut values = std::collections::HashMap::new();
                while let Some((key, value)) = entries.next_entry::<String, V>()? {
                    match values.entry(key) {
                        std::collections::hash_map::Entry::Vacant(entry) => {
                            entry.insert(value);
                        }
                        std::collections::hash_map::Entry::Occupied(entry) => {
                            return Err(serde::de::Error::custom(format!("duplicate map key `{}`", entry.key())));
                        }
                    }
                }
                Ok(LegacyUniqueMap(values))
            }
        }

        deserializer.deserialize_map(UniqueMapVisitor(std::marker::PhantomData))
    }
}

impl<V> LegacyUniqueMap<V> {
    fn len(&self) -> usize {
        self.0.len()
    }

    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }

    fn get(&self, key: &str) -> Option<&V> {
        self.0.get(key)
    }

    fn iter(&self) -> impl Iterator<Item = (&String, &V)> {
        self.0.iter()
    }

    fn values(&self) -> impl Iterator<Item = &V> {
        self.0.values()
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyBucketTargetUsageWire {
    #[serde(rename = "replication_pending_size")]
    _replication_pending_size: serde::de::IgnoredAny,
    #[serde(rename = "replication_failed_size")]
    _replication_failed_size: serde::de::IgnoredAny,
    #[serde(rename = "replicated_size")]
    _replicated_size: serde::de::IgnoredAny,
    #[serde(rename = "replica_size")]
    _replica_size: serde::de::IgnoredAny,
    #[serde(rename = "replication_pending_count")]
    _replication_pending_count: serde::de::IgnoredAny,
    #[serde(rename = "replication_failed_count")]
    _replication_failed_count: serde::de::IgnoredAny,
    #[serde(rename = "replicated_count")]
    _replicated_count: serde::de::IgnoredAny,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyBucketUsageWire {
    size: u64,
    #[serde(rename = "replication_pending_size_v1")]
    _replication_pending_size_v1: serde::de::IgnoredAny,
    #[serde(rename = "replication_failed_size_v1")]
    _replication_failed_size_v1: serde::de::IgnoredAny,
    #[serde(rename = "replicated_size_v1")]
    _replicated_size_v1: serde::de::IgnoredAny,
    #[serde(rename = "replication_pending_count_v1")]
    _replication_pending_count_v1: serde::de::IgnoredAny,
    #[serde(rename = "replication_failed_count_v1")]
    _replication_failed_count_v1: serde::de::IgnoredAny,
    objects_count: u64,
    #[serde(rename = "object_size_histogram")]
    _object_size_histogram: LegacyUniqueMap<u64>,
    #[serde(rename = "object_versions_histogram")]
    _object_versions_histogram: LegacyUniqueMap<u64>,
    versions_count: u64,
    delete_markers_count: u64,
    #[serde(rename = "replica_size")]
    _replica_size: serde::de::IgnoredAny,
    #[serde(rename = "replica_count")]
    _replica_count: serde::de::IgnoredAny,
    #[serde(rename = "replication_info")]
    _replication_info: LegacyUniqueMap<LegacyBucketTargetUsageWire>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyDiskUsageStatusWire {
    #[serde(rename = "disk_id")]
    _disk_id: serde::de::IgnoredAny,
    #[serde(rename = "pool_index")]
    _pool_index: serde::de::IgnoredAny,
    #[serde(rename = "set_index")]
    _set_index: serde::de::IgnoredAny,
    #[serde(rename = "disk_index")]
    _disk_index: serde::de::IgnoredAny,
    #[serde(rename = "last_update")]
    _last_update: serde::de::IgnoredAny,
    #[serde(rename = "snapshot_exists")]
    _snapshot_exists: serde::de::IgnoredAny,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyTierStatsWire {
    #[serde(rename = "total_size")]
    _total_size: serde::de::IgnoredAny,
    #[serde(rename = "num_versions")]
    _num_versions: serde::de::IgnoredAny,
    #[serde(rename = "num_objects")]
    _num_objects: serde::de::IgnoredAny,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyAllTierStatsWire {
    #[serde(rename = "tiers")]
    _tiers: LegacyUniqueMap<LegacyTierStatsWire>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LegacyUsageWire {
    #[serde(rename = "total_capacity")]
    _total_capacity: serde::de::IgnoredAny,
    #[serde(rename = "total_used_capacity")]
    _total_used_capacity: serde::de::IgnoredAny,
    #[serde(rename = "total_free_capacity")]
    _total_free_capacity: serde::de::IgnoredAny,
    #[serde(rename = "last_update")]
    _last_update: serde::de::IgnoredAny,
    #[serde(default, deserialize_with = "deserialize_legacy_optional")]
    scanner_epoch: LegacyOptional<u64>,
    objects_total_count: u64,
    versions_total_count: u64,
    delete_markers_total_count: u64,
    objects_total_size: u64,
    #[serde(rename = "replication_info")]
    _replication_info: LegacyUniqueMap<LegacyBucketTargetUsageWire>,
    #[serde(default, deserialize_with = "deserialize_legacy_optional")]
    tier_stats: LegacyOptional<LegacyAllTierStatsWire>,
    buckets_count: u64,
    buckets_usage: LegacyUniqueMap<LegacyBucketUsageWire>,
    #[serde(default, deserialize_with = "deserialize_legacy_optional")]
    usage_snapshot_complete: LegacyOptional<bool>,
    #[serde(default, deserialize_with = "deserialize_legacy_optional")]
    usage_snapshot_partial: LegacyOptional<bool>,
    bucket_sizes: LegacyUniqueMap<u64>,
    #[serde(rename = "disk_usage_status")]
    _disk_usage_status: Vec<LegacyDiskUsageStatusWire>,
}

fn decode_legacy_usage_wire(data: &[u8], usage: &DataUsageInfo) -> Option<LegacyUsageWire> {
    let wire = serde_json::from_slice::<LegacyUsageWire>(data).ok()?;
    if wire.scanner_epoch.present != usage.scanner_epoch.is_some()
        || wire.scanner_epoch.value != usage.scanner_epoch
        || wire.tier_stats.present != usage.tier_stats.is_some()
    {
        return None;
    }
    Some(wire)
}

fn decode_rc_usage_wire(data: &[u8], usage: &DataUsageInfo) -> Option<LegacyUsageWire> {
    decode_legacy_usage_wire(data, usage)
        .filter(|wire| wire.usage_snapshot_complete.value.is_some() && !wire.usage_snapshot_partial.present)
}

/// Whether the stored JSON has precisely the fields this reader would write.
/// Callers must first decode the same bytes as a `DataUsageInfo` so that
/// duplicate known fields are rejected before comparing the wire shape.
pub fn has_canonical_usage_wire(data: &[u8], usage: &DataUsageInfo) -> bool {
    serde_json::from_slice::<serde_json::Value>(data)
        .is_ok_and(|wire| serde_json::to_value(usage).is_ok_and(|known| known == wire))
}

/// Recognize the known rc.1–rc.3 envelope without trusting its contents.
pub fn has_legacy_rc_usage_wire(data: &[u8], usage: &DataUsageInfo) -> bool {
    decode_rc_usage_wire(data, usage).is_some()
}

/// Whether a legacy slot contains a snapshot from before durable usage
/// fencing. Such a snapshot can trigger a complete rescan but can never seed
/// an authoritative scanner cycle. The predicate expects the typed decode of
/// the same bytes, since the older wire schema only checks some field types.
///
/// Beta writers published partial walks and usually left the deprecated size
/// map empty. Later namespace cleanup could reserialize these legacy objects
/// with explicit false markers. An epoch, a scanner cycle, or any newer
/// proof field terminates this compatibility path.
pub fn is_unfenced_legacy_usage_snapshot(data: &[u8], usage: &DataUsageInfo) -> bool {
    if usage.scanner_cycle.is_some()
        || usage.scanner_epoch.is_some()
        || (usage.last_update.is_none() && usage != &DataUsageInfo::default())
    {
        return false;
    }
    let Some(wire) = decode_legacy_usage_wire(data, usage) else {
        return false;
    };
    !wire.scanner_epoch.present
        && !wire.tier_stats.present
        && (!wire.usage_snapshot_complete.present || wire.usage_snapshot_complete.value == Some(false))
        && (!wire.usage_snapshot_partial.present || wire.usage_snapshot_partial.value == Some(false))
        && u64::try_from(wire.buckets_usage.len()).is_ok_and(|count| count <= wire.buckets_count)
        && (wire.bucket_sizes.is_empty()
            || (wire.bucket_sizes.len() == wire.buckets_usage.len()
                && wire
                    .buckets_usage
                    .iter()
                    .all(|(bucket, usage)| wire.bucket_sizes.get(bucket) == Some(&usage.size))))
}

fn legacy_empty_usage_fence(data: &[u8], usage: &DataUsageInfo) -> Option<Option<u64>> {
    if usage.last_update.is_none() || usage.scanner_cycle.is_some() {
        return None;
    }
    if usage.scanner_epoch.is_some_and(|epoch| epoch == 0 || epoch >= u64::MAX - 1) {
        return None;
    }
    let expected = DataUsageInfo {
        last_update: usage.last_update,
        scanner_epoch: usage.scanner_epoch,
        ..Default::default()
    };
    if usage != &expected {
        return None;
    }

    // RUSTFS_COMPAT_TODO(backlog-2102): accept only the exact empty usage fence serialized by rc.2/rc.3. Remove after those releases are no longer supported direct-upgrade sources.
    let wire = decode_rc_usage_wire(data, usage)?;
    Some(wire.scanner_epoch.value)
}

/// Decode an incomplete rc.1–rc.3 usage fence. The outer option identifies
/// the recognized format; the inner option contains a claimable epoch.
pub fn legacy_incomplete_usage_fence_epoch(data: &[u8], usage: &DataUsageInfo) -> Option<Option<u64>> {
    legacy_empty_usage_fence(data, usage).or_else(|| legacy_non_empty_usage_fence(data, usage))
}

// RUSTFS_COMPAT_TODO(backlog-2122): accept rc.1-rc.3 usage floors that were fenced before a scanner cycle completed. Remove after those releases are no longer supported direct-upgrade sources.
fn legacy_non_empty_usage_fence(data: &[u8], usage: &DataUsageInfo) -> Option<Option<u64>> {
    if usage.last_update.is_none()
        || usage.scanner_cycle.is_some()
        || usage.usage_snapshot_bootstrap_pending
        || usage.usage_snapshot_complete
        || usage.usage_snapshot_converged.is_some()
        || usage.usage_snapshot_authoritative_baseline.is_some()
        || !usage.usage_snapshot_set_states.is_empty()
        || usage.usage_snapshot_partial
        || usage.buckets_count == 0
        || u64::try_from(usage.buckets_usage.len()).ok() != Some(usage.buckets_count)
    {
        return None;
    }
    if usage.scanner_epoch.is_some_and(|epoch| epoch == 0 || epoch >= u64::MAX - 1) {
        return None;
    }
    let wire = decode_rc_usage_wire(data, usage)?;
    if wire.usage_snapshot_complete.value != Some(false)
        || wire.buckets_count == 0
        || u64::try_from(wire.buckets_usage.len()).ok() != Some(wire.buckets_count)
        || wire.bucket_sizes.len() != wire.buckets_usage.len()
        || wire
            .buckets_usage
            .iter()
            .any(|(bucket, bucket_usage)| wire.bucket_sizes.get(bucket) != Some(&bucket_usage.size))
    {
        return None;
    }
    let (objects, versions, delete_markers, size) = wire.buckets_usage.values().try_fold(
        (0_u64, 0_u64, 0_u64, 0_u64),
        |(objects, versions, delete_markers, size), bucket| {
            Some((
                objects.checked_add(bucket.objects_count)?,
                versions.checked_add(bucket.versions_count)?,
                delete_markers.checked_add(bucket.delete_markers_count)?,
                size.checked_add(bucket.size)?,
            ))
        },
    )?;
    if (objects, versions, delete_markers, size)
        != (
            wire.objects_total_count,
            wire.versions_total_count,
            wire.delete_markers_total_count,
            wire.objects_total_size,
        )
    {
        return None;
    }
    Some(wire.scanner_epoch.value)
}
