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

//! Immutable append indexes. The checkpoint owns a short tail and immutable pages.
//! A page and its following data segment share one durable reservation, one
//! pool reader fence and one conditional publication. Never store payloads here.
use super::*;
use rustfs_s3express::state::{GcCandidate, MANIFEST_PAGE_LAYOUT, MAX_OBJECT_PARTS};

pub(super) const WIDTH: usize = 64;
const PAGE_BYTES_LIMIT: usize = 4 * 1024 * 1024;

fn invalid() -> ExpressError {
    ExpressError::ServiceUnavailable("Invalid Express append manifest".into())
}

pub(super) fn is_page(segment: &PhysicalSegmentRef) -> bool {
    segment.layout_gen == MANIFEST_PAGE_LAYOUT
}

pub(super) struct Draft {
    first_part: u32,
    offset: u64,
    len: u64,
    bytes: Vec<u8>,
}

pub(super) struct Page {
    pub(super) reference: PhysicalSegmentRef,
    pub(super) bytes: Vec<u8>,
}

impl Draft {
    pub(super) fn bind(self, bucket: Uuid, object: Uuid, pool_uuid: Uuid) -> Page {
        let attempt_id = Uuid::new_v4();
        let physical_key = internal_physical_key(bucket, object, self.first_part, attempt_id);
        Page {
            reference: PhysicalSegmentRef {
                segment_id: self.first_part,
                attempt_id,
                pool_uuid,
                set_idx: 0,
                physical_key,
                layout_gen: MANIFEST_PAGE_LAYOUT,
                offset_in_object: self.offset,
                plain_len: self.len,
                sha256_hex: faster_hex::hex_string(&Sha256::digest(&self.bytes)),
                encryption: None,
                inline_bytes: None,
            },
            bytes: self.bytes,
        }
    }
}

fn eligible(s: &PhysicalSegmentRef) -> bool {
    s.layout_gen == 2 && s.inline_bytes.is_none() && s.encryption.is_some()
}

pub(super) fn draft(obj: &DirectoryObjectEntry) -> Result<Option<Draft>, ExpressError> {
    let count = usize::try_from(obj.part_count).map_err(|_| invalid())?;
    if obj.part_count >= MAX_OBJECT_PARTS || count < WIDTH || !count.is_multiple_of(WIDTH) {
        return Ok(None);
    }
    // Only the trailing full group can change. All earlier pages are immutable.
    let start = obj.segments.len().checked_sub(WIDTH).ok_or_else(invalid)?;
    let parts = &obj.segments[start..];
    if !parts.iter().all(eligible) {
        return Ok(None);
    }
    let offset = parts[0].offset_in_object;
    let bytes = serde_json::to_vec(parts).map_err(|_| invalid())?;
    if bytes.len() > PAGE_BYTES_LIMIT {
        return Ok(None);
    }
    Ok(Some(Draft {
        first_part: u32::try_from(count - WIDTH).map_err(|_| invalid())?,
        offset,
        len: obj.logical_size.checked_sub(offset).ok_or_else(invalid)?,
        bytes,
    }))
}

fn matches_key(segment: &PhysicalSegmentRef, bucket: Uuid, object: Uuid) -> bool {
    segment.physical_key == internal_physical_key(bucket, object, segment.segment_id, segment.attempt_id)
}

fn verify_parts(page: &PhysicalSegmentRef, parts: &[PhysicalSegmentRef], bucket: Uuid, object: Uuid) -> Result<(), ExpressError> {
    if !is_page(page) || !matches_key(page, bucket, object) || parts.len() != WIDTH {
        return Err(invalid());
    }
    let mut offset = page.offset_in_object;
    for part in parts {
        if !eligible(part) || !matches_key(part, bucket, object) || part.offset_in_object != offset {
            return Err(invalid());
        }
        offset = offset.checked_add(part.plain_len).ok_or_else(invalid)?;
    }
    if page.offset_in_object.checked_add(page.plain_len) != Some(offset) {
        return Err(invalid());
    }
    Ok(())
}

// Run on the locked, private candidate *after* normal offset, identity,
// condition and checksum validation. Never compact a stale prefix.
pub(super) fn install(
    obj: &mut DirectoryObjectEntry,
    bucket: Uuid,
    page: PhysicalSegmentRef,
    pending: &mut Vec<GcCandidate>,
) -> Result<(), ExpressError> {
    let end = obj.segments.len().checked_sub(1).ok_or_else(invalid)?;
    let start = end.checked_sub(WIDTH).ok_or_else(invalid)?;
    let parts = &obj.segments[start..end];
    verify_parts(&page, parts, bucket, obj.object_id)?;
    if usize::try_from(obj.part_count).ok() != usize::try_from(page.segment_id).ok().and_then(|i| i.checked_add(WIDTH + 1))
        || faster_hex::hex_string(&Sha256::digest(serde_json::to_vec(parts).map_err(|_| invalid())?)) != page.sha256_hex
    {
        return Err(invalid());
    }
    // A recovered GC record may overlap a live prefix. Once folded, the root
    // can no longer expose those leaf keys to the liveness scan. Retire only
    // the duplicate work in the same CAS that links the page.
    if !pending.is_empty() {
        let protected: std::collections::HashSet<_> = parts.iter().map(|p| p.physical_key.as_str()).collect();
        pending.retain_mut(|candidate| {
            candidate.segments.retain(|s| !protected.contains(s.physical_key.as_str()));
            !candidate.segments.is_empty()
        });
    }
    obj.segments.splice(start..end, [page]);
    Ok(())
}

fn decode(page: &PhysicalSegmentRef, bytes: &[u8], bucket: Uuid, object: Uuid) -> Result<Vec<PhysicalSegmentRef>, ExpressError> {
    if bytes.len() > PAGE_BYTES_LIMIT || faster_hex::hex_string(&Sha256::digest(bytes)) != page.sha256_hex {
        return Err(invalid());
    }
    let parts: Vec<PhysicalSegmentRef> = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    verify_parts(page, &parts, bucket, object)?;
    Ok(parts)
}

// The pool and set are resolved exactly as for data segments. We read the
// descriptor bytes only, without ever passing them to the payload decoder.
async fn read_page(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket: Uuid,
    object: Uuid,
    zone: &str,
    allowed: &[Uuid],
    page: &PhysicalSegmentRef,
) -> Result<Vec<PhysicalSegmentRef>, ExpressError> {
    if !is_page(page) || !matches_key(page, bucket, object) {
        return Err(invalid());
    }
    let mut physical = page.clone();
    physical.layout_gen = 2;
    let bytes = read_segment_from_pool(store, engine, zone, allowed, &physical).await?;
    decode(page, &bytes, bucket, object)
}

pub(super) async fn expand(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket: Uuid,
    zone: &str,
    allowed: &[Uuid],
    obj: &mut DirectoryObjectEntry,
) -> Result<(), ExpressError> {
    if !obj.segments.iter().any(is_page) {
        return Ok(());
    }
    let count = usize::try_from(obj.part_count).map_err(|_| invalid())?;
    if obj.part_count > MAX_OBJECT_PARTS {
        return Err(invalid());
    }
    let mut parts = Vec::with_capacity(count);
    for segment in std::mem::take(&mut obj.segments) {
        if is_page(&segment) {
            if usize::try_from(segment.segment_id).ok() != Some(parts.len()) || parts.len() + WIDTH > count {
                return Err(invalid());
            }
            parts.extend(read_page(store, engine, bucket, obj.object_id, zone, allowed, &segment).await?);
        } else {
            parts.push(segment);
        }
    }
    if parts.len() != count {
        return Err(invalid());
    }
    obj.segments = parts;
    Ok(())
}

// Only expand retired pages, never abandoned reservations. Persist the
// individual cleanup records and the page itself as plain work before
// deleting anything. A failed checkpoint therefore cannot orphan the leaves.
pub(super) async fn expand_retired(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    state: &mut ZonalStateMachine,
    tx: Uuid,
    page: &PhysicalSegmentRef,
) -> Result<(), ExpressError> {
    let zone = state
        .pool_identities
        .get(&page.pool_uuid)
        .and_then(|p| p.zone_id.as_deref())
        .ok_or_else(invalid)?;
    let candidate = state
        .gc_queue
        .iter_mut()
        .find(|c| c.tx_id == tx && c.content_gen != 0)
        .ok_or_else(invalid)?;
    let parts = read_page(
        store,
        engine,
        candidate.bucket_instance_id,
        candidate.object_id,
        zone,
        &[page.pool_uuid],
        page,
    )
    .await?;
    let marker = candidate.segments.iter_mut().find(|s| *s == page).ok_or_else(invalid)?;
    marker.layout_gen = 2;
    candidate.segments.extend(parts);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use rustfs_s3express::encryption::{DirectoryEncryptionIdentity, DirectoryObjectEncryptionMeta, WrappedSegmentKey};

    const BUCKET: Uuid = Uuid::from_u128(1);
    const OBJECT: Uuid = Uuid::from_u128(2);
    const POOL: Uuid = Uuid::from_u128(3);

    fn entry() -> DirectoryObjectEntry {
        DirectoryObjectEntry {
            object_id: OBJECT,
            content_gen: 1,
            name_rev: 1,
            logical_size: 0,
            etag: String::new(),
            created_at_unix: 1,
            last_modified_unix: 1,
            content_type: String::new(),
            user_metadata: BTreeMap::new(),
            storage_class: "EXPRESS_ONEZONE".into(),
            encryption_algorithm: DirectorySseAlgorithm::Aes256,
            kms_key_id: None,
            bucket_key_enabled: false,
            checksum: None,
            internal_crcs: None,
            part_count: 0,
            is_inline: false,
            segments: vec![],
        }
    }

    fn push(obj: &mut DirectoryObjectEntry) {
        let id = obj.part_count;
        let attempt_id = Uuid::from_u128(100 + u128::from(id));
        obj.segments.push(PhysicalSegmentRef {
            segment_id: id,
            attempt_id,
            pool_uuid: POOL,
            set_idx: 0,
            physical_key: internal_physical_key(BUCKET, OBJECT, id, attempt_id),
            layout_gen: 2,
            offset_in_object: obj.logical_size,
            plain_len: 6,
            sha256_hex: "a".repeat(64),
            encryption: Some(DirectoryObjectEncryptionMeta {
                algorithm: DirectorySseAlgorithm::Aes256,
                kms_key_id: None,
                bucket_key_enabled: false,
                format_version: DirectoryEncryptionIdentity::FORMAT_WRAPPED,
                wrapped_key: Some(WrappedSegmentKey::Local(vec![11; 60])),
                nonce: [3; 12],
            }),
            inline_bytes: None,
        });
        obj.part_count += 1;
        obj.logical_size += 6;
    }

    #[test]
    fn ten_thousand_parts_roundtrip_uses_bounded_append_indexes() {
        let mut obj = entry();
        let mut pages = BTreeMap::new();
        let mut largest = 0;
        for _ in 0..MAX_OBJECT_PARTS {
            let pending = draft(&obj).expect("draft");
            push(&mut obj);
            if let Some(plan) = pending {
                let page = plan.bind(BUCKET, OBJECT, POOL);
                pages.insert(page.reference.physical_key.clone(), page.bytes);
                install(&mut obj, BUCKET, page.reference, &mut vec![]).expect("lock validated");
            }
            largest = largest.max(obj.segments.len());
        }
        assert_eq!(pages.len(), 156);
        assert!(largest <= 220);
        assert_eq!(obj.segments.len(), 172);
        assert!(draft(&obj).expect("at limit").is_none());
        let root = serde_json::to_vec(&obj).expect("checkpoint");
        assert!(root.len() < 128 * 1024);
        let restored: DirectoryObjectEntry = serde_json::from_slice(&root).expect("load");
        let mut raw = Vec::new();
        for segment in restored.segments {
            if is_page(&segment) {
                let bytes = &pages[&segment.physical_key];
                raw.extend(decode(&segment, bytes, BUCKET, OBJECT).expect("page"));
            } else {
                raw.push(segment);
            }
        }
        assert_eq!(raw.len(), 10_000);
        for (i, s) in raw.iter().enumerate() {
            assert_eq!(usize::try_from(s.segment_id).expect("part"), i);
            assert_eq!(s.offset_in_object, u64::from(s.segment_id) * 6);
        }
    }

    #[test]
    fn publication_removes_only_stale_gc_work_for_newly_indexed_leaves() {
        let mut obj = entry();
        for _ in 0..WIDTH {
            push(&mut obj);
        }
        let page = draft(&obj).expect("draft").expect("page").bind(BUCKET, OBJECT, POOL);
        let mut retired = obj.segments[0].clone();
        retired.physical_key.push_str("-obsolete");
        let mut pending = vec![GcCandidate {
            tx_id: Uuid::new_v4(),
            bucket_instance_id: BUCKET,
            object_id: OBJECT,
            content_gen: 1,
            segments: vec![obj.segments[2].clone(), retired.clone()],
            eligible_after_unix: 1,
        }];
        push(&mut obj);
        install(&mut obj, BUCKET, page.reference, &mut pending).expect("publish");
        assert_eq!(pending[0].segments, vec![retired]);
        assert_eq!(obj.segments.len(), 2);
    }

    #[test]
    fn reject_stale_corrupted_foreign_or_legacy_page_without_modifying_tail() {
        let mut obj = entry();
        for _ in 0..WIDTH {
            push(&mut obj);
        }
        let page = draft(&obj).expect("draft").expect("full").bind(BUCKET, OBJECT, POOL);
        let layout = serde_json::to_value(&page.reference).expect("page");
        assert_eq!(layout["layout_gen"], "append-page-v1");
        assert!(serde_json::from_value::<u64>(layout["layout_gen"].clone()).is_err());
        let mut alias = layout;
        alias["layout_gen"] = serde_json::json!(3);
        assert!(serde_json::from_value::<PhysicalSegmentRef>(alias).is_err());
        assert!(decode(&page.reference, &page.bytes, BUCKET, Uuid::nil()).is_err());
        assert!(decode(&page.reference, &page.bytes[1..], BUCKET, OBJECT).is_err());
        obj.segments[5].inline_bytes = Some(vec![0]);
        assert!(draft(&obj).expect("legacy").is_none());
        obj.segments[5].inline_bytes = None;
        obj.segments[5].sha256_hex = "f".repeat(64);
        push(&mut obj);
        let before = obj.clone();
        assert!(install(&mut obj, BUCKET, page.reference, &mut vec![]).is_err());
        assert_eq!(obj, before);
    }
}
