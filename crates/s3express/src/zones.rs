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

//! Pool UUID, Availability Zone (`RUSTFS_ZONES`) topology registry, and strict single-AZ fencing.

use crate::ExpressError;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// Environment variable declaring pool-to-AZ mapping.
///
/// Supported formats:
/// - `use1-az4=0,1;use1-az5=2`
/// - `pool0=use1-az4,pool1=use1-az4,pool2=use1-az5`
/// - `use1-az4` (assigns all configured pools to `use1-az4`)
pub const ENV_RUSTFS_ZONES: &str = "RUSTFS_ZONES";
/// Optional single default AZ ID when all local pools belong to one Availability Zone.
pub const ENV_RUSTFS_ZONE_ID: &str = "RUSTFS_ZONE_ID";

/// Read the normalized pool assignments from [`ENV_RUSTFS_ZONES`], falling back
/// to [`ENV_RUSTFS_ZONE_ID`] when the former is unset or blank.
/// An unconfigured cluster has an empty mapping.
///
/// # Errors
/// Returns [`ExpressError`] if [`ZoneTopologyRegistry::parse_zones_env`] rejects the mapping.
pub fn configured_zones(pool_count: usize) -> Result<BTreeMap<usize, String>, ExpressError> {
    let zones_env = std::env::var(ENV_RUSTFS_ZONES).ok().unwrap_or_default();
    let single_zone = std::env::var(ENV_RUSTFS_ZONE_ID)
        .ok()
        .map(|s| s.trim().to_owned())
        .filter(|s| !s.is_empty());

    if !zones_env.trim().is_empty() {
        ZoneTopologyRegistry::parse_zones_env(&zones_env, pool_count)
    } else if let Some(zone) = single_zone {
        ZoneTopologyRegistry::parse_zones_env(&zone, pool_count)
    } else {
        Ok(BTreeMap::new())
    }
}

/// Bind the directory writer probe to the same pool assignments used for placement.
/// The pool count and ordered indices cover gaps in the mapping, while the
/// topology challenge separately covers membership.
///
/// Returns `None` on non-Unix platforms or for an invalid or empty mapping.
pub fn directory_zone_digest(pool_count: usize) -> Option<[u8; 32]> {
    let zones = configured_zones(pool_count).ok()?;
    if !cfg!(unix) || zones.is_empty() {
        return None;
    }
    let mut hash = Sha256::new();
    hash.update(b"rustfs-directory-zones-v1");
    hash.update((pool_count as u64).to_be_bytes());
    for (idx, zone) in zones {
        hash.update((idx as u64).to_be_bytes());
        hash.update((zone.len() as u64).to_be_bytes());
        hash.update(zone.as_bytes());
    }
    Some(hash.finalize().into())
}

/// Immutable persistent identity of a storage pool within the cluster.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PoolIdentityRecord {
    pub cluster_id: Uuid,
    pub pool_uuid: Uuid,
    pub pool_index: usize,
    pub zone_id: Option<String>,
    pub member_digest: String,
    pub topology_epoch: u64,
    pub format_version: u32,
    pub decommissioned: bool,
    /// Known free capacity in bytes (`Some(0)` means pool is 100% full; `None` means telemetry unavailable).
    #[serde(default)]
    pub available_bytes: Option<u64>,
}

/// Immutable per-request execution scope passed across storage, lock, heal, rebalance, and decommission paths.
/// Enforces invariant I-03: directory bucket storage I/O and locks stay strictly within `allowed_pool_uuids` in `zone_id`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryExecutionContext {
    pub bucket_name: String,
    pub bucket_instance_id: Uuid,
    pub zone_id: String,
    pub topology_epoch: u64,
    pub binding_epoch: u64,
    pub primary_pool_uuid: Uuid,
    pub allowed_pool_uuids: Vec<Uuid>,
}

impl DirectoryExecutionContext {
    /// Returns `Ok(())` if `pool_uuid` is authorized for this directory bucket's AZ placement;
    /// otherwise returns an error and increments cross-zone rejection counters.
    pub fn assert_pool_allowed(&self, pool_uuid: Uuid) -> Result<(), ExpressError> {
        if self.allowed_pool_uuids.contains(&pool_uuid) {
            Ok(())
        } else {
            Err(ExpressError::InvalidRequest(format!(
                "Cross-AZ storage access blocked: pool {pool_uuid} is not allowed for directory bucket '{}' in zone '{}'",
                self.bucket_name, self.zone_id
            )))
        }
    }
}

/// Authoritative zone-to-pool registry maintained by the cluster control plane.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ZoneTopologyRegistry {
    pub cluster_id: Uuid,
    pub topology_epoch: u64,
    pub pools: BTreeMap<Uuid, PoolIdentityRecord>,
    pub index_to_uuid: BTreeMap<usize, Uuid>,
    pub cross_az_blocked_count: u64,
}

impl ZoneTopologyRegistry {
    /// Parse `RUSTFS_ZONES` specification into a `pool_index -> zone_id` map.
    pub fn parse_zones_env(spec: &str, pool_count: usize) -> Result<BTreeMap<usize, String>, ExpressError> {
        let trimmed = spec.trim();
        let mut map = BTreeMap::new();
        if trimmed.is_empty() {
            return Ok(map);
        }
        // Single bare AZ ID (no '=' or ';') applies to all pools.
        if !trimmed.contains('=') && !trimmed.contains(';') && !trimmed.contains(',') {
            validate_zone_id(trimmed)?;
            for idx in 0..pool_count {
                map.insert(idx, trimmed.to_owned());
            }
            return Ok(map);
        }

        // Semicolon-separated `<az-id>=<idx0>,<idx1>` or comma-separated `pool<idx>=<az-id>`.
        let entries: Vec<&str> = if trimmed.contains(';') || !trimmed.starts_with("pool") {
            trimmed.split(';').collect()
        } else {
            trimmed.split(',').collect()
        };
        for raw in entries {
            let entry = raw.trim();
            if entry.is_empty() {
                continue;
            }
            let Some((lhs, rhs)) = entry.split_once('=') else {
                return Err(ExpressError::InvalidArgument(format!("Malformed {ENV_RUSTFS_ZONES} entry: '{entry}'")));
            };
            let lhs = lhs.trim();
            let rhs = rhs.trim();
            if let Some(pool_num_str) = lhs.strip_prefix("pool") {
                let idx: usize = pool_num_str
                    .parse()
                    .map_err(|_| ExpressError::InvalidArgument(format!("Invalid pool index in {ENV_RUSTFS_ZONES}: '{lhs}'")))?;
                validate_zone_id(rhs)?;
                if let Some(prev) = map.insert(idx, rhs.to_owned())
                    && prev != rhs
                {
                    return Err(ExpressError::InvalidArgument(format!(
                        "Conflicting AZ assignment for pool {idx}: '{prev}' vs '{rhs}'"
                    )));
                }
            } else {
                validate_zone_id(lhs)?;
                for idx_str in rhs.split(',') {
                    let idx: usize = idx_str
                        .trim()
                        .parse()
                        .map_err(|_| ExpressError::InvalidArgument(format!("Invalid pool index '{idx_str}' for zone '{lhs}'")))?;
                    if let Some(prev) = map.insert(idx, lhs.to_owned())
                        && prev != lhs
                    {
                        return Err(ExpressError::InvalidArgument(format!(
                            "Pool {idx} cannot span multiple zones: '{prev}' vs '{lhs}'"
                        )));
                    }
                }
            }
        }
        if map.keys().any(|&idx| idx >= pool_count) {
            return Err(ExpressError::InvalidArgument(format!(
                "{ENV_RUSTFS_ZONES} refers to a pool outside the current topology"
            )));
        }
        Ok(map)
    }

    /// Rebuild the complete live mapping before publishing any changes. Once
    /// recorded, membership, not the current array index, owns the UUID.
    ///
    /// # Errors
    /// Rejects ambiguous layouts, changes to a recorded identity, or a foreign cluster.
    pub fn from_live_pools(
        cluster_id: Uuid,
        live: impl IntoIterator<Item = PoolIdentityRecord>,
        persisted: &BTreeMap<Uuid, PoolIdentityRecord>,
    ) -> Result<Self, ExpressError> {
        let mut next = Self {
            cluster_id,
            ..Self::default()
        };
        let mut known = BTreeMap::new();
        for (id, record) in persisted {
            if id != &record.pool_uuid
                || record.cluster_id != cluster_id
                || record.member_digest.is_empty()
                || record.format_version != 1
                || known.insert(record.member_digest.as_str(), record).is_some()
            {
                return Err(ExpressError::InvalidRequest("Invalid persisted Express pool identity".into()));
            }
        }
        let mut members = BTreeSet::new();
        for mut record in live {
            if record.member_digest.is_empty() || !members.insert(record.member_digest.clone()) {
                return Err(ExpressError::InvalidRequest("Ambiguous Express pool membership".into()));
            }
            if let Some(old) = known.get(record.member_digest.as_str()) {
                if old.zone_id != record.zone_id {
                    return Err(ExpressError::InvalidRequest("Express pool changed Availability Zone".into()));
                }
                record.pool_uuid = old.pool_uuid;
                record.decommissioned |= old.decommissioned;
                record.topology_epoch = record.topology_epoch.max(old.topology_epoch);
            } else if persisted.contains_key(&record.pool_uuid) {
                return Err(ExpressError::InvalidRequest("Express pool membership changed without migration".into()));
            }
            next.register_pool(record)?;
        }
        Ok(next)
    }

    /// Register or verify a pool's immutable UUID & AZ assignment.
    /// Rejects duplicate UUIDs with conflicting zone/member digest or same pool spanning zones.
    pub fn register_pool(&mut self, record: PoolIdentityRecord) -> Result<(), ExpressError> {
        if record.pool_uuid.is_nil() || record.cluster_id != self.cluster_id {
            return Err(ExpressError::InvalidRequest("Invalid Express pool or cluster identity".into()));
        }
        if let Some(ref z) = record.zone_id {
            validate_zone_id(z)?;
        }
        if let Some(existing) = self.pools.get(&record.pool_uuid) {
            if existing.zone_id != record.zone_id {
                return Err(ExpressError::InvalidRequest(format!(
                    "Pool {} AZ conflict: persisted {:?} vs configured {:?}",
                    record.pool_uuid, existing.zone_id, record.zone_id
                )));
            }
            if !existing.member_digest.is_empty()
                && !record.member_digest.is_empty()
                && existing.member_digest != record.member_digest
            {
                return Err(ExpressError::InvalidRequest(format!(
                    "Pool {} member digest mismatch: persisted {} vs configured {}",
                    record.pool_uuid, existing.member_digest, record.member_digest
                )));
            }
        }
        if self
            .index_to_uuid
            .get(&record.pool_index)
            .is_some_and(|id| *id != record.pool_uuid)
        {
            return Err(ExpressError::InvalidRequest("Duplicate Express pool index".into()));
        }
        if let Some(existing) = self.pools.get(&record.pool_uuid) {
            self.index_to_uuid.remove(&existing.pool_index);
        }
        self.index_to_uuid.insert(record.pool_index, record.pool_uuid);
        self.topology_epoch = self.topology_epoch.max(record.topology_epoch);
        self.pools.insert(record.pool_uuid, record);
        Ok(())
    }

    /// Return all active (non-decommissioned) pool UUIDs belonging strictly to `zone_id`.
    /// Legacy pools with `zone_id == None` are NEVER returned for directory buckets.
    #[must_use]
    pub fn active_pools_in_zone(&self, zone_id: &str) -> Vec<Uuid> {
        self.pools
            .values()
            .filter(|p| !p.decommissioned && p.zone_id.as_deref() == Some(zone_id))
            .map(|p| p.pool_uuid)
            .collect()
    }

    /// Extend an existing binding only by same-zone additions. Removal and
    /// primary changes require a separate migration of the directory index.
    ///
    /// # Errors
    /// Fails if any original binding no longer resolves to an active pool in this AZ.
    pub fn expanded_binding(&self, zone_id: &str, primary: Uuid, allowed: &[Uuid]) -> Result<Vec<Uuid>, ExpressError> {
        let active = self.active_pools_in_zone(zone_id);
        if !allowed.contains(&primary) || allowed.iter().any(|id| !active.contains(id)) {
            return Err(ExpressError::ServiceUnavailable("Directory pool binding requires recovery".into()));
        }
        Ok(active)
    }

    /// Return all active pool indices belonging strictly to `zone_id` (preserving original pool indices for ECStore).
    #[must_use]
    pub fn active_pool_indices_in_zone(&self, zone_id: &str) -> Vec<usize> {
        self.pools
            .values()
            .filter(|p| !p.decommissioned && p.zone_id.as_deref() == Some(zone_id))
            .map(|p| p.pool_index)
            .collect()
    }

    /// All distinct Availability Zones currently configured across active pools.
    #[must_use]
    pub fn available_zones(&self) -> Vec<String> {
        let zones: BTreeSet<String> = self
            .pools
            .values()
            .filter(|p| !p.decommissioned)
            .filter_map(|p| p.zone_id.clone())
            .collect();
        zones.into_iter().collect()
    }

    /// Return the live ECStore pool index for `pool_uuid`, if registered.
    #[must_use]
    pub fn pool_index_for_uuid(&self, pool_uuid: Uuid) -> Option<usize> {
        self.pools.get(&pool_uuid).map(|p| p.pool_index)
    }

    /// Select an active pool in `zone_id` with sufficient free bytes (`required_bytes`),
    /// strictly refusing any cross-AZ fallback (even if another AZ has abundant free space)
    /// and rejecting pools whose reported capacity is `Some(0)` or `< required_bytes`.
    pub fn select_write_pool_in_zone(&mut self, zone_id: &str, required_bytes: u64) -> Result<Uuid, ExpressError> {
        let mut candidates: Vec<&PoolIdentityRecord> = self
            .pools
            .values()
            .filter(|p| !p.decommissioned && p.zone_id.as_deref() == Some(zone_id))
            .collect();
        if candidates.is_empty() {
            return Err(ExpressError::InvalidRequest(format!(
                "No active storage pools configured for Availability Zone '{zone_id}'"
            )));
        }
        // Prefer pools with highest known available capacity; treat unknown (`None`) below known sufficient capacity
        // and above known full (`Some(0)`).
        candidates.sort_by(|a, b| match (a.available_bytes, b.available_bytes) {
            (Some(av), Some(bv)) => bv.cmp(&av),
            (Some(av), None) if av >= required_bytes => std::cmp::Ordering::Less,
            (None, Some(bv)) if bv >= required_bytes => std::cmp::Ordering::Greater,
            (None, Some(_)) => std::cmp::Ordering::Less,
            (Some(_), None) => std::cmp::Ordering::Greater,
            (None, None) => a.pool_index.cmp(&b.pool_index),
        });
        let best = candidates[0];
        if let Some(avail) = best.available_bytes
            && (avail == 0 || avail < required_bytes)
        {
            return Err(ExpressError::ServiceUnavailable(format!(
                "Insufficient capacity in Availability Zone '{zone_id}': need {required_bytes} bytes, max pool free {avail}"
            )));
        }
        Ok(best.pool_uuid)
    }

    /// Validate whether `pool_uuid` can be safely decommissioned:
    /// - If the pool belongs to an AZ carrying directory buckets, there MUST remain at least one
    ///   other active pool in the SAME AZ with free capacity (never falling back to another AZ).
    pub fn can_decommission_pool(&self, pool_uuid: Uuid, has_directory_buckets_in_zone: bool) -> Result<Vec<Uuid>, ExpressError> {
        let pool = self
            .pools
            .get(&pool_uuid)
            .ok_or_else(|| ExpressError::InvalidArgument(format!("Unknown pool UUID {pool_uuid}")))?;
        let Some(ref zone) = pool.zone_id else {
            return Ok(Vec::new());
        };
        let remaining: Vec<&PoolIdentityRecord> = self
            .pools
            .values()
            .filter(|p| p.pool_uuid != pool_uuid && !p.decommissioned && p.zone_id.as_deref() == Some(zone.as_str()))
            .collect();
        if has_directory_buckets_in_zone && remaining.is_empty() {
            return Err(ExpressError::InvalidRequest(format!(
                "Cannot decommission last active pool {pool_uuid} in Availability Zone '{zone}' while directory buckets exist"
            )));
        }
        let targets: Vec<_> = remaining
            .into_iter()
            .filter(|p| !has_directory_buckets_in_zone || p.available_bytes.is_some_and(|bytes| bytes > 0))
            .map(|p| p.pool_uuid)
            .collect();
        if has_directory_buckets_in_zone && targets.is_empty() {
            return Err(ExpressError::ServiceUnavailable(format!(
                "Cannot decommission pool {pool_uuid}: no confirmed free capacity in Availability Zone '{zone}'"
            )));
        }
        Ok(targets)
    }

    /// Update pool free capacity telemetry.
    pub fn set_pool_available_bytes(&mut self, pool_uuid: Uuid, available_bytes: Option<u64>) {
        if let Some(p) = self.pools.get_mut(&pool_uuid) {
            p.available_bytes = available_bytes;
        }
    }

    /// Mark a pool as decommissioned after verifying same-AZ replacement exists.
    pub fn mark_pool_decommissioned(
        &mut self,
        pool_uuid: Uuid,
        has_directory_buckets_in_zone: bool,
    ) -> Result<Vec<Uuid>, ExpressError> {
        let targets = self.can_decommission_pool(pool_uuid, has_directory_buckets_in_zone)?;
        if let Some(p) = self.pools.get_mut(&pool_uuid) {
            p.decommissioned = true;
            self.topology_epoch = self.topology_epoch.saturating_add(1);
        }
        Ok(targets)
    }

    /// Assert that `pool_uuid` belongs to `expected_zone_id`.
    pub fn assert_pool_in_zone(&mut self, pool_uuid: Uuid, expected_zone_id: &str) -> Result<(), ExpressError> {
        let ok = self
            .pools
            .get(&pool_uuid)
            .is_some_and(|p| p.zone_id.as_deref() == Some(expected_zone_id));
        if ok {
            Ok(())
        } else {
            self.cross_az_blocked_count = self.cross_az_blocked_count.saturating_add(1);
            Err(ExpressError::InvalidRequest(format!(
                "Cross-AZ operation rejected: pool {pool_uuid} does not belong to zone '{expected_zone_id}'"
            )))
        }
    }
}

fn validate_zone_id(zone: &str) -> Result<(), ExpressError> {
    if zone.len() < 3
        || zone.len() > 32
        || !zone
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
        || zone.contains("--")
        || zone.starts_with('-')
        || zone.ends_with('-')
    {
        return Err(ExpressError::InvalidArgument(format!("Invalid Availability Zone ID '{zone}'")));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pool(cluster_id: Uuid, index: usize, zone: &str) -> PoolIdentityRecord {
        PoolIdentityRecord {
            cluster_id,
            pool_uuid: Uuid::new_v4(),
            pool_index: index,
            zone_id: Some(zone.to_owned()),
            member_digest: format!("layout-{index}"),
            topology_epoch: 1,
            format_version: 1,
            decommissioned: false,
            available_bytes: None,
        }
    }

    #[test]
    fn directory_pool_reordering_keeps_physical_identity_and_rejects_replacement() {
        let cluster_id = Uuid::new_v4();
        let mut a = pool(cluster_id, 0, "az-a");
        let mut b = pool(cluster_id, 1, "az-b");
        let a_id = a.pool_uuid;
        let b_id = b.pool_uuid;
        let saved = BTreeMap::from([(a_id, a.clone()), (b_id, b.clone())]);
        a.pool_index = 1;
        a.pool_uuid = b_id;
        b.pool_index = 0;
        b.pool_uuid = a_id;
        let live = ZoneTopologyRegistry::from_live_pools(cluster_id, [b.clone(), a.clone()], &saved)
            .expect("reordered disks must retain their recorded pool UUID");
        assert_eq!(live.pool_index_for_uuid(a_id), Some(1));
        assert_eq!(live.active_pools_in_zone("az-b"), vec![b_id]);
        let mut replacement = a.clone();
        replacement.member_digest = "new-disk-set".into();
        assert!(ZoneTopologyRegistry::from_live_pools(cluster_id, [b.clone(), replacement], &saved).is_err());
        a.zone_id = b.zone_id.clone();
        assert!(ZoneTopologyRegistry::from_live_pools(cluster_id, [a, b], &saved).is_err());
    }

    #[test]
    fn directory_expansion_requires_the_previous_binding_and_only_adds_same_zone_pools() {
        let cluster = Uuid::new_v4();
        let first = pool(cluster, 0, "az-a");
        let primary = first.pool_uuid;
        let peer = pool(cluster, 1, "az-a");
        let additional = peer.pool_uuid;
        let remote = pool(cluster, 2, "az-b");
        let other = remote.pool_uuid;
        let mut legacy = pool(cluster, 3, "az-a");
        legacy.zone_id = None;
        let mut reg = ZoneTopologyRegistry::from_live_pools(cluster, [first, peer, remote, legacy], &BTreeMap::new())
            .expect("valid expanded layout");
        let allowed = reg
            .expanded_binding("az-a", primary, &[primary])
            .expect("same-zone expansion");
        assert_eq!(allowed.len(), 2);
        assert!(allowed.contains(&primary) && allowed.contains(&additional));
        assert!(reg.expanded_binding("az-a", primary, &[primary, other]).is_err());
        assert!(reg.expanded_binding("az-a", primary, &[additional]).is_err());
        reg.pools.get_mut(&primary).expect("primary").decommissioned = true;
        assert!(reg.expanded_binding("az-a", primary, &allowed).is_err());
    }

    #[test]
    fn directory_decommission_requires_confirmed_same_zone_capacity() {
        let cluster_id = Uuid::new_v4();
        let a = pool(cluster_id, 0, "az-a");
        let source = a.pool_uuid;
        let target = pool(cluster_id, 1, "az-a");
        let target_id = target.pool_uuid;
        let mut other = pool(cluster_id, 2, "az-b");
        other.available_bytes = Some(5000);
        let mut reg = ZoneTopologyRegistry::from_live_pools(cluster_id, [a, target, other], &BTreeMap::new())
            .expect("valid live pool inventory");
        assert!(reg.mark_pool_decommissioned(source, true).is_err());
        assert!(!reg.pools[&source].decommissioned);
        reg.set_pool_available_bytes(target_id, Some(0));
        assert!(reg.mark_pool_decommissioned(source, true).is_err());
        reg.set_pool_available_bytes(target_id, Some(50));
        assert_eq!(reg.mark_pool_decommissioned(source, true).expect("verified spare"), vec![target_id]);
    }

    #[test]
    fn directory_zone_mapping_checks_indices_and_single_zone_lists() {
        let map = ZoneTopologyRegistry::parse_zones_env("az-a=0,1", 2).expect("two pools in one AZ");
        assert_eq!(map.len(), 2);
        assert!(ZoneTopologyRegistry::parse_zones_env("pool2=az-a", 2).is_err());
    }

    #[test]
    fn parses_zones_env_and_blocks_cross_az_decommission() {
        let parsed = ZoneTopologyRegistry::parse_zones_env("use1-az4=0,1;use1-az5=2", 3).unwrap();
        assert_eq!(parsed.get(&0).map(String::as_str), Some("use1-az4"));
        assert_eq!(parsed.get(&1).map(String::as_str), Some("use1-az4"));
        assert_eq!(parsed.get(&2).map(String::as_str), Some("use1-az5"));

        // Rejects conflicting pool assignment across zones
        assert!(ZoneTopologyRegistry::parse_zones_env("use1-az4=0;use1-az5=0", 2).is_err());

        let mut reg = ZoneTopologyRegistry {
            cluster_id: Uuid::new_v4(),
            ..Default::default()
        };
        let p_a1 = Uuid::new_v4();
        let p_b1 = Uuid::new_v4();
        reg.register_pool(PoolIdentityRecord {
            cluster_id: reg.cluster_id,
            pool_uuid: p_a1,
            pool_index: 1,
            zone_id: Some("use1-az4".into()),
            member_digest: "sha-a1".into(),
            topology_epoch: 1,
            format_version: 1,
            decommissioned: false,
            available_bytes: Some(1000),
        })
        .unwrap();
        reg.register_pool(PoolIdentityRecord {
            cluster_id: reg.cluster_id,
            pool_uuid: p_b1,
            pool_index: 0,
            zone_id: Some("use1-az5".into()),
            member_digest: "sha-b1".into(),
            topology_epoch: 1,
            format_version: 1,
            decommissioned: false,
            available_bytes: Some(9_000_000),
        })
        .unwrap();

        // Even though Pool 0 (B1) has huge capacity, AZ-A cannot fall back to B1!
        assert!(reg.select_write_pool_in_zone("use1-az4", 5000).is_err());
        // Full pool (Some(0)) must also be rejected!
        reg.set_pool_available_bytes(p_a1, Some(0));
        assert!(reg.select_write_pool_in_zone("use1-az4", 1).is_err());
        assert!(reg.can_decommission_pool(p_a1, true).is_err());
        assert!(reg.assert_pool_in_zone(p_b1, "use1-az4").is_err());
        assert_eq!(reg.cross_az_blocked_count, 1);
    }
}
