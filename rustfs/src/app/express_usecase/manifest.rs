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

//! Immutable append pages. The checkpoint owns a short tail and page references.
//! A page and its following data segment share one durable reservation, one
//! pool reader fence and one conditional publication. Only encrypted frames may
//! be folded into a page. They are never embedded in the checkpoint.
use super::*;
use rustfs_s3express::state::{DATA_PAGE_LAYOUT, GcCandidate, MANIFEST_PAGE_LAYOUT, MAX_OBJECT_PARTS};

mod compact;
mod data;
pub(super) use data::{Frame, PageProof, capture, remember};

pub(super) const WIDTH: usize = 64;
const PAGE_BYTES_LIMIT: usize = 4 * 1024 * 1024;

fn invalid() -> ExpressError {
    ExpressError::ServiceUnavailable("Invalid Express append manifest".into())
}

pub(super) fn is_page(segment: &PhysicalSegmentRef) -> bool {
    matches!(segment.layout_gen, MANIFEST_PAGE_LAYOUT | DATA_PAGE_LAYOUT)
}

pub(super) fn is_data_page(segment: &PhysicalSegmentRef) -> bool {
    segment.layout_gen == DATA_PAGE_LAYOUT
}

pub(super) struct Draft {
    first_part: u32,
    offset: u64,
    len: u64,
    bytes: Vec<u8>,
    proof: Option<PageProof>,
}

pub(super) struct Page {
    pub(super) reference: PhysicalSegmentRef,
    pub(super) bytes: Vec<u8>,
    pub(super) proof: Option<PageProof>,
}

impl Draft {
    pub(super) fn bind(self, bucket: Uuid, object: Uuid, pool_uuid: Uuid) -> Page {
        let attempt_id = self.proof.as_ref().map_or_else(Uuid::new_v4, PageProof::attempt);
        let physical_key = internal_physical_key(bucket, object, self.first_part, attempt_id);
        Page {
            reference: PhysicalSegmentRef {
                segment_id: self.first_part,
                attempt_id,
                pool_uuid,
                set_idx: 0,
                physical_key,
                layout_gen: if self.proof.is_some() {
                    DATA_PAGE_LAYOUT
                } else {
                    MANIFEST_PAGE_LAYOUT
                },
                offset_in_object: self.offset,
                plain_len: self.len,
                sha256_hex: faster_hex::hex_string(&Sha256::digest(&self.bytes)),
                encryption: None,
                inline_bytes: None,
            },
            bytes: self.bytes,
            proof: self.proof,
        }
    }
}

fn eligible(s: &PhysicalSegmentRef) -> bool {
    s.layout_gen == 2 && s.inline_bytes.is_none() && s.encryption.is_some()
}

pub(super) fn draft(obj: &DirectoryObjectEntry) -> Result<Option<Draft>, ExpressError> {
    draft_with_format(obj, None)
}

/// Only use this path after the directory fleet can read compact pages.
pub(super) fn draft_compact(obj: &DirectoryObjectEntry, bucket: Uuid) -> Result<Option<Draft>, ExpressError> {
    if obj.encryption_algorithm != DirectorySseAlgorithm::Aes256 || obj.kms_key_id.is_some() || obj.bucket_key_enabled {
        return draft(obj);
    }
    draft_with_format(obj, Some(bucket))
}

fn draft_with_format(obj: &DirectoryObjectEntry, compact_bucket: Option<Uuid>) -> Result<Option<Draft>, ExpressError> {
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
    let first_part = u32::try_from(count - WIDTH).map_err(|_| invalid())?;
    let (bytes, proof) = match compact_bucket.and_then(|bucket| compact::encode(parts, bucket, obj.object_id, first_part)) {
        Some(index) => data::try_seal(parts, index),
        None => (serde_json::to_vec(parts).map_err(|_| invalid())?, None),
    };
    if bytes.len() > PAGE_BYTES_LIMIT {
        return Ok(None);
    }
    Ok(Some(Draft {
        first_part,
        offset,
        len: obj.logical_size.checked_sub(offset).ok_or_else(invalid)?,
        bytes,
        proof,
    }))
}

fn matches_key(segment: &PhysicalSegmentRef, bucket: Uuid, object: Uuid) -> bool {
    segment.physical_key == internal_physical_key(bucket, object, segment.segment_id, segment.attempt_id)
}

fn verify_parts(page: &PhysicalSegmentRef, parts: &[PhysicalSegmentRef], bucket: Uuid, object: Uuid) -> Result<(), ExpressError> {
    if !is_page(page)
        || page.inline_bytes.is_some()
        || page.encryption.is_some()
        || !matches_key(page, bucket, object)
        || parts.len() != WIDTH
    {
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

// A reservation may have been written before the format cutover. Accept only
// an exact digest of the current, locked tail in one of the two encodings.
fn matches_tail(
    page: &PhysicalSegmentRef,
    parts: &[PhysicalSegmentRef],
    bucket: Uuid,
    object: Uuid,
) -> Result<bool, ExpressError> {
    if is_data_page(page) {
        let Some(index) = compact::encode(parts, bucket, object, page.segment_id) else {
            return Err(invalid());
        };
        return Ok(data::matches_proof(page, &index));
    }
    let matches = |bytes: &[u8]| faster_hex::hex_string(&Sha256::digest(bytes)) == page.sha256_hex;
    if let Some(bytes) = compact::encode(parts, bucket, object, page.segment_id)
        && matches(&bytes)
    {
        return Ok(true);
    }
    Ok(matches(&serde_json::to_vec(parts).map_err(|_| invalid())?))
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
        || !matches_tail(&page, parts, bucket, obj.object_id)?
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
    if is_data_page(&page) {
        // Only the data page takes ownership of all bytes. An index page
        // continues to depend on the original leaf objects indefinitely.
        // The caller converts this transient effect into the same operation's
        // exact disposal set before the checkpoint can be committed.
        let tx_id = page.attempt_id;
        let segments = obj.segments.splice(start..end, [page]).collect();
        pending.push(GcCandidate {
            tx_id,
            bucket_instance_id: bucket,
            object_id: obj.object_id,
            content_gen: obj.content_gen.saturating_sub(1).max(1),
            segments,
            eligible_after_unix: 0,
        });
    } else {
        obj.segments.splice(start..end, [page]);
    }
    Ok(())
}

fn decode(page: &PhysicalSegmentRef, bytes: &[u8], bucket: Uuid, object: Uuid) -> Result<Vec<PhysicalSegmentRef>, ExpressError> {
    let limit = if is_data_page(page) {
        data::PAGE_LIMIT
    } else {
        PAGE_BYTES_LIMIT
    };
    if bytes.len() > limit || faster_hex::hex_string(&Sha256::digest(bytes)) != page.sha256_hex {
        return Err(invalid());
    }
    if is_data_page(page) {
        return data::decode(page, bytes, bucket, object);
    }
    let parts = if bytes.starts_with(compact::MAGIC) {
        compact::decode(page, bytes, bucket, object)?
    } else {
        serde_json::from_slice(bytes).map_err(|_| invalid())?
    };
    verify_parts(page, &parts, bucket, object)?;
    Ok(parts)
}

// Validate the outer page before any individual frame enters the reader.
pub(super) async fn read_page(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket: Uuid,
    object: Uuid,
    zone: &str,
    allowed: &[Uuid],
    page: &PhysicalSegmentRef,
) -> Result<Vec<PhysicalSegmentRef>, ExpressError> {
    if !is_page(page) || page.inline_bytes.is_some() || page.encryption.is_some() || !matches_key(page, bucket, object) {
        return Err(invalid());
    }
    let mut physical = page.clone();
    physical.layout_gen = 2;
    let bytes = read_segment_from_pool(store, engine, zone, allowed, &physical).await?;
    decode(page, &bytes, bucket, object)
}

pub(super) enum ReadWindow {
    All,
    Bytes(std::ops::Range<u64>),
    Part(usize),
}

pub(super) async fn expand(
    store: &Arc<ECStore>,
    engine: &ExpressEngine,
    bucket: Uuid,
    zone: &str,
    allowed: &[Uuid],
    obj: &mut DirectoryObjectEntry,
    window: ReadWindow,
) -> Result<usize, ExpressError> {
    let object = obj.object_id;
    expand_window(bucket, obj, window, |page| async move {
        read_page(store, engine, bucket, object, zone, allowed, &page).await
    })
    .await
}

// Only the private read snapshot is projected. Logical length and part_count
// still describe the entire generation. Ordinals count every logical part,
// including zero-length parts and parts in pages that do not need I/O.
async fn expand_window<F, Fut>(
    bucket: Uuid,
    obj: &mut DirectoryObjectEntry,
    window: ReadWindow,
    mut load: F,
) -> Result<usize, ExpressError>
where
    F: FnMut(PhysicalSegmentRef) -> Fut,
    Fut: std::future::Future<Output = Result<Vec<PhysicalSegmentRef>, ExpressError>>,
{
    if !obj.segments.iter().any(is_page) {
        return Ok(0);
    }
    let count = usize::try_from(obj.part_count).map_err(|_| invalid())?;
    if obj.part_count > MAX_OBJECT_PARTS || obj.segments.len() > count {
        return Err(invalid());
    }
    let mut ordinal = 0usize;
    let mut offset = 0u64;
    let mut first_part = None;
    let mut selected_count = 0;
    let mut selected = Vec::new();
    // Check the entire root before trusting a skipped extent. A hole, overlap
    // or bad page ordinal must never silently redirect a range or part read.
    for segment in std::mem::take(&mut obj.segments) {
        if segment.offset_in_object != offset {
            return Err(invalid());
        }
        let end = offset.checked_add(segment.plain_len).ok_or_else(invalid)?;
        let width = if is_page(&segment) {
            if usize::try_from(segment.segment_id).ok() != Some(ordinal)
                || segment.inline_bytes.is_some()
                || segment.encryption.is_some()
                || !matches_key(&segment, bucket, obj.object_id)
                || segment.sha256_hex.len() != 64
                || !segment.sha256_hex.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(invalid());
            }
            WIDTH
        } else if matches!(segment.layout_gen, 1 | 2) {
            1
        } else {
            return Err(invalid());
        };
        let keep = match &window {
            ReadWindow::All => true,
            ReadWindow::Bytes(range) => offset < end && offset < range.end && range.start < end,
            ReadWindow::Part(index) => (ordinal..ordinal + width).contains(index),
        };
        if keep {
            first_part.get_or_insert(ordinal);
            selected_count += width;
            selected.push(segment);
        }
        ordinal += width;
        offset = end;
    }
    if ordinal != count || offset != obj.logical_size {
        return Err(invalid());
    }
    let mut parts = Vec::with_capacity(selected_count);
    for segment in selected {
        if is_page(&segment) {
            let leaves = load(segment).await?;
            if leaves.len() != WIDTH {
                return Err(invalid());
            }
            parts.extend(leaves);
        } else {
            parts.push(segment);
        }
    }
    obj.segments = parts;
    Ok(first_part.unwrap_or(0))
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;
    use rustfs_s3express::encryption::{DirectoryEncryptionIdentity, DirectoryObjectEncryptionMeta, WrappedSegmentKey};

    mod sealed;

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

    pub(super) fn full_tail() -> DirectoryObjectEntry {
        let mut obj = entry();
        for _ in 0..WIDTH {
            push(&mut obj);
        }
        obj
    }

    fn compact_page(obj: &DirectoryObjectEntry) -> Page {
        draft_compact(obj, BUCKET)
            .expect("draft compact page")
            .expect("full tail")
            .bind(BUCKET, OBJECT, POOL)
    }

    fn encrypted_tail() -> (DirectoryObjectEntry, Vec<(DirectoryEncryptionIdentity, Vec<u8>)>) {
        use rustfs_s3express::encryption::DirectoryEncryptionEngine;
        use rustfs_sse::LocalSseDekProvider;

        let mut obj = full_tail();
        let mut sealed = Vec::new();
        for (i, part) in obj.segments.iter_mut().enumerate() {
            let key = [u8::try_from(i).expect("small ordinal"); 32];
            // Preserve non-ordinal identities, as for a completed MPU.
            part.segment_id += 1;
            part.attempt_id = Uuid::new_v4();
            part.physical_key = internal_physical_key(BUCKET, OBJECT, part.segment_id, part.attempt_id);
            part.set_idx = i % 8;
            part.pool_uuid = Uuid::from_u128(3 + u128::from(part.segment_id % 2));
            let id = DirectoryEncryptionIdentity {
                bucket_instance_id: BUCKET,
                object_id: OBJECT,
                segment_id: part.segment_id,
                attempt_id: part.attempt_id,
                format_version: DirectoryEncryptionIdentity::FORMAT_WRAPPED,
            };
            let (ciphertext, mut meta) = DirectoryEncryptionEngine::new(key)
                .seal_segment(&id, DirectorySseAlgorithm::Aes256, None, false, b"abcdef")
                .expect("seal six-byte append");
            let envelope = LocalSseDekProvider::encrypt_dek(key, [42; 32]).expect("wrap per-part key");
            meta.wrapped_key = Some(WrappedSegmentKey::Local(envelope.into_bytes()));
            part.encryption = Some(meta);
            part.sha256_hex = faster_hex::hex_string(&Sha256::digest(b"abcdef"));
            sealed.push((id, ciphertext));
        }
        (obj, sealed)
    }

    #[test]
    fn compact_page_roundtrips_real_sse_s3_envelopes_and_segment_identities() {
        use rustfs_s3express::encryption::DirectoryEncryptionEngine;
        use rustfs_sse::LocalSseDekProvider;

        let (mut obj, sealed) = encrypted_tail();
        let legacy = draft(&obj).expect("legacy draft").expect("full tail");
        let page = compact_page(&obj);
        assert!(page.bytes.starts_with(compact::MAGIC));
        assert_eq!(page.bytes.len(), 13_621);
        assert!(page.bytes.len() * 4 < legacy.bytes.len());
        let restored = decode(&page.reference, &page.bytes, BUCKET, OBJECT).expect("decode compact page");
        assert_eq!(restored, obj.segments);
        for (part, (id, ciphertext)) in restored.iter().zip(sealed) {
            let meta = part.encryption.as_ref().expect("part metadata");
            let Some(WrappedSegmentKey::Local(envelope)) = meta.wrapped_key.as_ref() else {
                panic!("missing local key");
            };
            let dek = LocalSseDekProvider::decrypt_dek(std::str::from_utf8(envelope).expect("envelope"), [42; 32])
                .expect("unwrap restored key");
            let plaintext = DirectoryEncryptionEngine::new(dek)
                .open_segment(&id, meta, "reader", 1, 1, &ciphertext)
                .expect("open restored part");
            assert_eq!(plaintext, b"abcdef");
        }
        push(&mut obj);
        install(&mut obj, BUCKET, page.reference.clone(), &mut vec![]).expect("install compact page");
        assert_eq!(obj.segments.len(), 2);
        assert_eq!(obj.segments[0], page.reference);
    }

    #[test]
    fn compact_page_rejects_cross_object_rebinding_and_changed_tail() {
        let mut obj = full_tail();
        let page = compact_page(&obj);
        let mut foreign = page.reference.clone();
        foreign.physical_key = internal_physical_key(BUCKET, POOL, foreign.segment_id, foreign.attempt_id);
        assert!(decode(&foreign, &page.bytes, BUCKET, POOL).is_err());
        let mut shifted = page.reference.clone();
        shifted.offset_in_object += 1;
        assert!(decode(&shifted, &page.bytes, BUCKET, OBJECT).is_err());
        obj.segments[4].set_idx += 1;
        push(&mut obj);
        let before = obj.clone();
        assert!(install(&mut obj, BUCKET, page.reference, &mut vec![]).is_err());
        assert_eq!(obj, before);
    }

    #[test]
    fn compact_writer_falls_back_to_json_for_mixed_or_unsupported_envelopes() {
        for key in [
            WrappedSegmentKey::Kms(vec![1; 60]),
            WrappedSegmentKey::Local(vec![1; 61]),
            WrappedSegmentKey::Local(vec![1; 256]),
        ] {
            let mut obj = full_tail();
            obj.segments[0].encryption.as_mut().expect("metadata").wrapped_key = Some(key);
            let page = compact_page(&obj);
            assert_eq!(page.bytes, serde_json::to_vec(&obj.segments).expect("legacy encoding"));
            assert_eq!(decode(&page.reference, &page.bytes, BUCKET, OBJECT).expect("legacy page"), obj.segments);
        }
    }

    proptest! {
        #[test]
        fn compact_reader_rejects_corruption_and_rehashed_bad_framing(
            offset in 0usize..16_384,
            bit in 0u8..8,
            extra in proptest::collection::vec(any::<u8>(), 1..64),
        ) {
            let mut page = compact_page(&full_tail());
            let pos = offset % page.bytes.len();
            page.bytes[pos] ^= 1 << bit;
            prop_assert!(decode(&page.reference, &page.bytes, BUCKET, OBJECT).is_err());
            page.bytes[pos] ^= 1 << bit;
            for bad in [&page.bytes[..pos], &[page.bytes.as_slice(), extra.as_slice()].concat()] {
                page.reference.sha256_hex = faster_hex::hex_string(&Sha256::digest(bad));
                prop_assert!(decode(&page.reference, bad, BUCKET, OBJECT).is_err());
            }
        }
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

    fn projected_root() -> (DirectoryObjectEntry, BTreeMap<Uuid, Vec<u8>>) {
        let mut obj = entry();
        let mut pages = BTreeMap::new();
        for i in 0..=WIDTH * 3 {
            let plan = if i == WIDTH * 2 {
                draft_compact(&obj, BUCKET)
            } else {
                draft(&obj)
            }
            .expect("draft page");
            push(&mut obj);
            let part = obj.segments.last_mut().expect("appended segment");
            if (WIDTH..WIDTH * 2).contains(&i) {
                part.attempt_id = Uuid::new_v4();
                part.physical_key = internal_physical_key(BUCKET, OBJECT, part.segment_id, part.attempt_id);
                remember(capture(BUCKET, OBJECT, part, part.offset_in_object, &[1; 22]));
            } else if (WIDTH * 2..WIDTH * 3).contains(&i) {
                obj.logical_size -= part.plain_len;
                part.plain_len = 0;
            } else if i == WIDTH * 3 {
                part.layout_gen = 1;
            }
            if let Some(draft) = plan {
                let page = draft.bind(BUCKET, OBJECT, Uuid::from_u128(99));
                assert_eq!(is_data_page(&page.reference), i == WIDTH * 2);
                pages.insert(page.reference.attempt_id, page.bytes);
                install(&mut obj, BUCKET, page.reference, &mut vec![]).expect("install page");
            }
        }
        (obj, pages)
    }

    #[tokio::test]
    async fn range_and_part_windows_read_only_intersecting_pages() {
        // An index, a sealed page, an all-empty index and a direct legacy tail.
        let (obj, pages) = projected_root();
        for (window, expected_loads, first, count) in [
            (ReadWindow::All, vec![0, 64, 128], 0, 193),
            (ReadWindow::Bytes(0..384), vec![0], 0, 64),
            (ReadWindow::Bytes(383..385), vec![0, 64], 0, 128),
            (ReadWindow::Bytes(384..385), vec![64], 64, 64),
            (ReadWindow::Bytes(767..774), vec![64], 64, 65),
            (ReadWindow::Bytes(768..774), vec![], 192, 1),
            (ReadWindow::Part(63), vec![0], 0, 64),
            (ReadWindow::Part(64), vec![64], 64, 64),
            (ReadWindow::Part(128), vec![128], 128, 64),
            (ReadWindow::Part(192), vec![], 192, 1),
        ] {
            let mut loads = Vec::new();
            let mut selected = obj.clone();
            let base = expand_window(BUCKET, &mut selected, window, |page| {
                loads.push(page.segment_id);
                std::future::ready(decode(&page, &pages[&page.attempt_id], BUCKET, OBJECT))
            })
            .await
            .expect("projected snapshot");
            assert_eq!(loads, expected_loads);
            assert_eq!((base, selected.segments.len()), (first, count));
            assert_eq!((selected.logical_size, selected.part_count), (774, 193));
            for part in &selected.segments {
                if is_data_page(part) {
                    assert_eq!(part.pool_uuid, Uuid::from_u128(99));
                    assert!(part.encryption.is_some() && part.inline_bytes.is_some());
                } else {
                    assert!(!is_page(part));
                    assert_eq!(part.pool_uuid, POOL);
                }
            }
        }
    }

    #[tokio::test]
    async fn invalid_skipped_page_or_tail_is_rejected_before_page_io() {
        let (root, _) = projected_root();
        for violation in 0..6 {
            let mut obj = root.clone();
            match violation {
                0 => obj.segments[0].offset_in_object = 1,
                1 => obj.segments[0].segment_id = 1,
                2 => obj.segments[2].physical_key.clear(),
                3 => obj.part_count -= 1,
                4 => obj.segments[3].plain_len = u64::MAX,
                _ => obj.segments[3].layout_gen = 99,
            }
            let mut loads = 0;
            let result = expand_window(BUCKET, &mut obj, ReadWindow::Bytes(384..385), |_| {
                loads += 1;
                std::future::ready(Err(invalid()))
            })
            .await;
            assert!(result.is_err());
            assert_eq!(loads, 0);
        }
    }
}
