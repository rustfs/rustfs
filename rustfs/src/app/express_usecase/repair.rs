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

//! Check physical heal destinations against a fresh, authoritative checkpoint.
//! An erasure quorum alone cannot distinguish a live shard from the remaining
//! members of an in-progress physical deletion.
use super::*;
use rustfs_s3express::state::{DirectoryDecision, DirectoryOperation, MANIFEST_PAGE_LAYOUT};

pub(super) fn check<'a>(store: &'a Arc<ECStore>, key: &'a str) -> futures::future::BoxFuture<'a, Option<(usize, usize)>> {
    Box::pin(async move {
        // The caller has already registered the canonical physical key. A
        // delete after this read must revoke that registration before unlink.
        let Checkpoint::Loaded(state, _) = load_state(store, None).await.ok()? else { return None };
        let mut parts = key.split('/');
        let bucket_id = Uuid::parse_str(parts.nth(1)?).ok()?;
        let object = Uuid::parse_str(parts.next()?).ok()?;
        let bucket = state.buckets.values().find(|b| b.bucket_instance_id == bucket_id)?;
        let segment = match state
            .directory_operations
            .values()
            .find_map(|op| required_index(op, bucket_id, object, key))
        {
            Some(page) => page,
            None => resolve(store, bucket, object, key).await?,
        };
        let meta = read_pool_meta(&store.pool_meta).await.ok()?;
        let live = directory_pools_from_meta(store, &state, &meta).ok()?;
        let pool = bound_pool_index(&live, &bucket.zone_id, &bucket.allowed_pool_uuids, segment.pool_uuid).ok()?;
        let set = store.pools.get(pool)?.get_disks_by_key(key).set_index;
        (segment.layout_gen == 1 || segment.set_idx == set).then_some((pool, set))
    })
}

fn owns(segment: &PhysicalSegmentRef, bucket: Uuid, object: Uuid, key: &str) -> bool {
    segment.inline_bytes.is_none()
        && (matches!(segment.layout_gen, 1 | 2) || manifest::is_page(segment))
        && segment.physical_key == key
        && key == internal_physical_key(bucket, object, segment.segment_id, segment.attempt_id)
}

// A committed but unexpanded descriptor page still owns the only list
// of child addresses. Recovery first changes its layout to 2 in a CAS.
// From that point it is ordinary release work and cannot authorize a heal.
fn required_index(op: &DirectoryOperation, bucket: Uuid, object: Uuid, key: &str) -> Option<PhysicalSegmentRef> {
    if op.decision != DirectoryDecision::Commit || op.bucket_instance_id != bucket || op.object_id != object {
        return None;
    }
    op.segments
        .iter()
        .find(|s| s.layout_gen == MANIFEST_PAGE_LAYOUT && s.encryption.is_none() && owns(s, bucket, object, key))
        .cloned()
}

async fn resolve(store: &Arc<ECStore>, bucket: &DirectoryBucketRecord, object: Uuid, key: &str) -> Option<PhysicalSegmentRef> {
    let bucket_id = bucket.bucket_instance_id;
    let live = |s: &&PhysicalSegmentRef| owns(s, bucket_id, object, key);
    // Only live references may authorize a repair of a data segment.
    if let Some(part) = bucket
        .uploads
        .values()
        .filter(|u| u.bucket_instance_id == bucket_id && u.object_id == object)
        .flat_map(|u| u.parts.values().map(|p| &p.segment))
        .find(live)
    {
        return Some(part.clone());
    }
    let entry = bucket.objects.values().find(|o| o.object_id == object)?;
    if let Some(segment) = entry.segments.iter().find(live) {
        return Some(segment.clone());
    }
    // Only descriptor pages still own physical children. A packed data page
    // embeds frames and must never authorize a repair of a retired leaf.
    let engine = global_express_engine()?;
    if engine.cluster_id != store.id {
        return None;
    }
    for page in entry.segments.iter().filter(|p| p.layout_gen == MANIFEST_PAGE_LAYOUT) {
        if page.physical_key == key {
            return None;
        }
        // An unrelated damaged page cannot prevent a positive match
        // against the verified contents of a later healthy page.
        let Ok(parts) =
            manifest::read_page(store, &engine, bucket_id, object, &bucket.zone_id, &bucket.allowed_pool_uuids, page).await
        else {
            continue;
        };
        if let Some(part) = parts.into_iter().find(|s| owns(s, bucket_id, object, key)) {
            return Some(part);
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn directory_segment_repair_must_match_the_exact_live_attempt() {
        let (bucket, object, attempt) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let key = internal_physical_key(bucket, object, 1, attempt);
        let mut segment = PhysicalSegmentRef {
            segment_id: 1,
            attempt_id: attempt,
            pool_uuid: Uuid::new_v4(),
            set_idx: 0,
            physical_key: key.clone(),
            layout_gen: 2,
            offset_in_object: 0,
            plain_len: 1,
            sha256_hex: "11".repeat(32),
            encryption: None,
            inline_bytes: None,
        };
        for layout in [1, 2, MANIFEST_PAGE_LAYOUT, rustfs_s3express::state::DATA_PAGE_LAYOUT] {
            segment.layout_gen = layout;
            assert!(owns(&segment, bucket, object, &key));
        }
        assert!(!owns(&segment, bucket, Uuid::new_v4(), &key));
        assert!(!owns(&segment, Uuid::new_v4(), object, &key));
        assert!(!owns(&segment, bucket, object, &internal_physical_key(bucket, object, 1, Uuid::new_v4())));
        segment.layout_gen = 999;
        assert!(!owns(&segment, bucket, object, &key));
        segment.layout_gen = 2;
        segment.inline_bytes = Some(vec![1]);
        assert!(!owns(&segment, bucket, object, &key));
        segment.inline_bytes = None;
        segment.attempt_id = Uuid::new_v4();
        assert!(!owns(&segment, bucket, object, &key));
    }

    #[test]
    fn directory_segment_repair_only_allows_the_unexpanded_commit_index() {
        let (bucket, object, attempt) = (Uuid::new_v4(), Uuid::new_v4(), Uuid::new_v4());
        let key = internal_physical_key(bucket, object, 1, attempt);
        let mut op = DirectoryOperation {
            decision: DirectoryDecision::Prepared,
            bucket_instance_id: bucket,
            object_id: object,
            content_gen: 1,
            affected_keys: vec!["log".into()],
            segments: vec![PhysicalSegmentRef {
                segment_id: 1,
                attempt_id: attempt,
                pool_uuid: Uuid::new_v4(),
                set_idx: 0,
                physical_key: key.clone(),
                layout_gen: MANIFEST_PAGE_LAYOUT,
                offset_in_object: 0,
                plain_len: 64,
                sha256_hex: "11".repeat(32),
                encryption: None,
                inline_bytes: None,
            }],
        };
        assert!(required_index(&op, bucket, object, &key).is_none());
        op.decision = DirectoryDecision::Abort;
        assert!(required_index(&op, bucket, object, &key).is_none());
        op.decision = DirectoryDecision::Commit;
        assert_eq!(required_index(&op, bucket, object, &key).as_ref(), op.segments.first());
        assert!(required_index(&op, bucket, Uuid::new_v4(), &key).is_none());
        assert!(required_index(&op, Uuid::new_v4(), object, &key).is_none());
        for layout in [1, 2, rustfs_s3express::state::DATA_PAGE_LAYOUT] {
            op.segments[0].layout_gen = layout;
            assert!(required_index(&op, bucket, object, &key).is_none());
        }
    }
}
