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

//! CHAOS-01 exercises the real deep heal path on the committed append base.
//! A healthy scan proves coverage without requiring a shard to be damaged.

use super::*;
use rustfs_heal_contracts::heal_channel::{HealOpts, HealScanMode};
use rustfs_madmin::heal_commands::HealResultItem;
use rustfs_s3express::encryption::DirectoryEncryptionEngine;

/// Run inside the first append request, before publication. Only the caller
/// that observes both this scan and a committed append may report coverage.
pub(super) async fn verify_append_base(
    store: &Arc<ECStore>,
    bucket_name: &str,
    key: &str,
    bucket_instance_id: Uuid,
    object_id: Uuid,
    offset: u64,
) -> Result<Uuid, ExpressError> {
    let unavailable = || ExpressError::ServiceUnavailable("Cannot verify the committed append base for deep heal".into());
    let Checkpoint::Loaded(state, _) = load_state(store, None).await? else {
        return Err(unavailable());
    };
    let bucket = state.buckets.get(bucket_name).ok_or_else(unavailable)?;
    let object = bucket.objects.get(key).ok_or_else(unavailable)?;
    let [segment] = object.segments.as_slice() else {
        return Err(unavailable());
    };
    if bucket.bucket_instance_id != bucket_instance_id
        || object.object_id != object_id
        || object.part_count != 1
        || offset == 0
        || object.logical_size != offset
        || segment.plain_len != offset
        || segment.offset_in_object != 0
        || segment.layout_gen != 2
        || segment.segment_id != 0
        || segment.attempt_id.is_nil()
        || segment.inline_bytes.is_some()
        || segment.encryption.is_none()
        || segment.physical_key != internal_physical_key(bucket_instance_id, object_id, 0, segment.attempt_id)
    {
        return Err(unavailable());
    }

    // Release the pool metadata guard before ECStore re-enters the heal path.
    let live = {
        let meta = read_pool_meta(&store.pool_meta).await?;
        directory_pools_from_meta(store, &state, &meta)?
    };
    let pool_idx = bound_pool_index(&live, &bucket.zone_id, &bucket.allowed_pool_uuids, segment.pool_uuid)?;
    let pool = store.pools.get(pool_idx).ok_or_else(unavailable)?;
    let set = pool.get_disks_by_key(&segment.physical_key);
    if set.set_index != segment.set_idx || set.set_endpoints.is_empty() || set.set_endpoints.iter().any(|e| !e.is_local) {
        return Err(unavailable());
    }
    let opts = HealOpts {
        scan_mode: HealScanMode::Deep,
        pool: Some(pool_idx),
        set: Some(segment.set_idx),
        ..Default::default()
    };
    let physical_key = segment.physical_key.clone();
    let sealed_len = DirectoryEncryptionEngine::sealed_segment_len(segment.plain_len).ok_or_else(unavailable)?;
    let base_attempt_id = segment.attempt_id;
    drop(state);

    let proof = store
        .heal_object_with_proof(RUSTFS_META_BUCKET, &physical_key, "", &opts)
        .await
        .map_err(|_| ExpressError::ServiceUnavailable("Append base deep heal failed".into()))?;
    if proof.error.is_some() || proof.absence.is_some() {
        return Err(ExpressError::ServiceUnavailable("Append base deep heal did not complete".into()));
    }
    let endpoints = set.set_endpoints.iter().map(ToString::to_string).collect::<Vec<_>>();
    verify_scan(&proof.item, &physical_key, sealed_len, &endpoints)?;
    Ok(base_attempt_id)
}

fn verify_scan(item: &HealResultItem, physical_key: &str, sealed_len: u64, endpoints: &[String]) -> Result<(), ExpressError> {
    // Storage sets integrity_verified only for an authenticated full scan.
    // A successful return alone also covers legacy, unverified objects.
    if item.bucket != RUSTFS_META_BUCKET
        || item.object != physical_key
        || item.resolved_version_id != Some([0; 16])
        || u64::try_from(item.object_size).ok() != Some(sealed_len)
        || !item.integrity_verified
        || item.legacy_identity_unverified
        || !(item.metadata_verified || item.repair_verified)
        || endpoints.is_empty()
        || item.disk_count != endpoints.len()
        || item.after.drives.len() != endpoints.len()
        || item
            .after
            .drives
            .iter()
            .zip(endpoints)
            .any(|(drive, endpoint)| drive.state != "ok" || drive.endpoint != *endpoint)
    {
        return Err(ExpressError::ServiceUnavailable(
            "Incomplete integrity proof for append base deep heal".into(),
        ));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_madmin::heal_commands::HealDriveInfo;

    #[test]
    fn deep_heal_requires_the_exact_unversioned_segment_and_every_drive() {
        let endpoints = (0..4).map(|n| format!("/data{n}")).collect::<Vec<_>>();
        let key = internal_physical_key(Uuid::new_v4(), Uuid::new_v4(), 0, Uuid::new_v4());
        let mut item = HealResultItem {
            bucket: RUSTFS_META_BUCKET.into(),
            object: key.clone(),
            resolved_version_id: Some([0; 16]),
            object_size: 4112,
            integrity_verified: true,
            metadata_verified: true,
            disk_count: endpoints.len(),
            ..Default::default()
        };
        for endpoint in &endpoints {
            item.after.drives.push(HealDriveInfo {
                endpoint: endpoint.clone(),
                state: "ok".into(),
                ..Default::default()
            });
        }
        let check = |item: &HealResultItem| verify_scan(item, &key, 4112, &endpoints);
        check(&item).expect("healthy deep scan");
        assert!(verify_scan(&item, "another-attempt", 4112, &endpoints).is_err());
        assert!(verify_scan(&item, &key, 4096, &endpoints).is_err());
        let mut unverified = item.clone();
        unverified.integrity_verified = false;
        assert!(check(&unverified).is_err());
        unverified = item.clone();
        unverified.after.drives[1].endpoint.clone_from(&endpoints[0]);
        assert!(check(&unverified).is_err());
        unverified = item.clone();
        unverified.resolved_version_id = None;
        assert!(check(&unverified).is_err());
        item.after.drives[1].state = "missing".into();
        assert!(check(&item).is_err());
        item.after.drives[1].state = "ok".into();
        item.after.drives.pop();
        assert!(check(&item).is_err());
    }
}
