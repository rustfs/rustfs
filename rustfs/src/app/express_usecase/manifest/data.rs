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

//! One immutable append page is a compact index followed by independently
//! authenticated ciphertext frames in their original order. Only already
//! committed writes and verified reads may populate the cache. Missing records,
//! capacity pressure and oversized pages all fall back to the index format.
use super::*;
use parking_lot::Mutex;
use rustfs_s3express::encryption::DirectoryEncryptionEngine;
use std::collections::VecDeque;

const MAGIC: &[u8; 8] = b"RFSXDAT\x01";
pub(super) const PAGE_LIMIT: usize = 32 * 1024;
const BYTE_LIMIT: usize = 8 * 1024 * 1024;
const FRAME_LIMIT: usize = 4096;
const PROOF_LIMIT: usize = 1024;

pub(crate) struct Frame {
    segment: PhysicalSegmentRef,
    ciphertext: Box<[u8]>,
    digest: [u8; 32],
}

pub(crate) fn capture(bucket: Uuid, object: Uuid, segment: &PhysicalSegmentRef, offset: u64, ciphertext: &[u8]) -> Option<Frame> {
    let (key, _) = compact::local_key(segment)?;
    if !eligible(segment)
        || ciphertext.len() > PAGE_LIMIT
        || u64::try_from(ciphertext.len()).ok()? != DirectoryEncryptionEngine::sealed_segment_len(segment.plain_len)?
        || !(1..=usize::from(u8::MAX)).contains(&key.len())
        || segment.sha256_hex.len() != 64
        || !matches_key(segment, bucket, object)
    {
        return None;
    }
    let mut segment = segment.clone();
    segment.offset_in_object = offset;
    Some(Frame {
        segment,
        ciphertext: ciphertext.into(),
        digest: Sha256::digest(ciphertext).into(),
    })
}

#[derive(Default)]
struct Cache {
    entries: BTreeMap<Uuid, Frame>,
    order: VecDeque<Uuid>,
    bytes: usize,
}

type FrameSpan = (usize, usize, [u8; 32]);

impl Cache {
    fn insert(&mut self, frame: Frame) {
        let id = frame.segment.attempt_id;
        if self.entries.contains_key(&id) {
            return;
        }
        while self.bytes + frame.ciphertext.len() > BYTE_LIMIT || self.entries.len() >= FRAME_LIMIT {
            let Some(oldest) = self.order.pop_front() else { return };
            if let Some(old) = self.entries.remove(&oldest) {
                self.bytes -= old.ciphertext.len();
            }
        }
        self.bytes += frame.ciphertext.len();
        self.order.push_back(id);
        self.entries.insert(id, frame);
    }

    fn snapshot_for_assembly(&self, parts: &[PhysicalSegmentRef], index: &[u8]) -> Option<(Vec<u8>, Vec<FrameSpan>)> {
        let header_len = MAGIC.len() + 2 + index.len();
        let len = parts.iter().try_fold(header_len, |total, part| {
            let frame = self.entries.get(&part.attempt_id)?;
            if frame.segment != *part {
                return None;
            }
            total.checked_add(frame.ciphertext.len()).filter(|n| *n <= PAGE_LIMIT)
        })?;
        let mut bytes = Vec::with_capacity(len);
        bytes.extend_from_slice(MAGIC);
        bytes.extend_from_slice(&u16::try_from(index.len()).ok()?.to_be_bytes());
        bytes.extend_from_slice(index);
        let mut spans = Vec::with_capacity(parts.len());
        for part in parts {
            let frame = self.entries.get(&part.attempt_id)?;
            let start = bytes.len();
            bytes.extend_from_slice(&frame.ciphertext);
            spans.push((start, bytes.len(), frame.digest));
        }
        Some((bytes, spans))
    }

    #[cfg(test)]
    fn assemble(&self, parts: &[PhysicalSegmentRef], index: &[u8]) -> Option<Vec<u8>> {
        let (bytes, spans) = self.snapshot_for_assembly(parts, index)?;
        verify_assembled_frames(bytes, &spans)
    }
}

fn verify_assembled_frames(bytes: Vec<u8>, spans: &[FrameSpan]) -> Option<Vec<u8>> {
    for &(start, end, expected) in spans {
        if <[u8; 32]>::from(Sha256::digest(&bytes[start..end])) != expected {
            return None;
        }
    }
    Some(bytes)
}

static CACHE: std::sync::LazyLock<Mutex<Cache>> = std::sync::LazyLock::new(Mutex::default);

/// Called after a successful commit or an authenticated read. No lock is held across I/O.
pub(crate) fn remember(frame: Option<Frame>) {
    if let Some(frame) = frame {
        CACHE.lock().insert(frame);
    }
}

// Keep only the paired index and full-page digests live until the caller
// finishes the conditional publication. Cache eviction after assembly cannot
// affect publication. A lost proof never authorizes replacement of any leaf.
struct Digests {
    index: [u8; 32],
    page: [u8; 32],
}
static PROOFS: Mutex<BTreeMap<Uuid, Digests>> = Mutex::new(BTreeMap::new());

pub(crate) struct PageProof(Uuid);

impl PageProof {
    pub(super) fn attempt(&self) -> Uuid {
        self.0
    }
}

impl Drop for PageProof {
    fn drop(&mut self) {
        PROOFS.lock().remove(&self.0);
    }
}

pub(super) fn try_seal(parts: &[PhysicalSegmentRef], index: Vec<u8>) -> (Vec<u8>, Option<PageProof>) {
    let Some((raw_page, spans)) = CACHE.lock().snapshot_for_assembly(parts, &index) else {
        return (index, None);
    };
    // Verify per-frame SHA-256 integrity outside CACHE.lock() so concurrent appends never contend on hashing.
    let Some(page) = verify_assembled_frames(raw_page, &spans) else {
        return (index, None);
    };
    let attempt = Uuid::new_v4();
    let digests = Digests {
        index: Sha256::digest(&index).into(),
        page: Sha256::digest(&page).into(),
    };
    let mut proofs = PROOFS.lock();
    if proofs.len() >= PROOF_LIMIT || proofs.contains_key(&attempt) {
        return (index, None);
    }
    proofs.insert(attempt, digests);
    (page, Some(PageProof(attempt)))
}

pub(super) fn matches_proof(page: &PhysicalSegmentRef, index: &[u8]) -> bool {
    let digest: [u8; 32] = Sha256::digest(index).into();
    PROOFS
        .lock()
        .get(&page.attempt_id)
        .is_some_and(|expected| expected.index == digest && faster_hex::hex_string(&expected.page) == page.sha256_hex)
}

pub(super) fn decode(
    page: &PhysicalSegmentRef,
    bytes: &[u8],
    bucket: Uuid,
    object: Uuid,
) -> Result<Vec<PhysicalSegmentRef>, ExpressError> {
    let (size, rest) = bytes
        .strip_prefix(MAGIC)
        .and_then(|s| s.split_first_chunk::<2>())
        .ok_or_else(invalid)?;
    let (index, mut frames) = rest
        .split_at_checked(usize::from(u16::from_be_bytes(*size)))
        .ok_or_else(invalid)?;
    let mut parts = compact::decode(page, index, bucket, object)?;
    verify_parts(page, &parts, bucket, object)?;
    for part in &mut parts {
        let n = DirectoryEncryptionEngine::sealed_segment_len(part.plain_len)
            .and_then(|n| usize::try_from(n).ok())
            .ok_or_else(invalid)?;
        let (frame, remaining) = frames.split_at_checked(n).ok_or_else(invalid)?;
        frames = remaining;
        // Only this private read snapshot carries ciphertext. Decrypt with
        // the original identity while holding the enclosing page's pool lock.
        part.inline_bytes = Some(frame.to_vec());
        part.layout_gen = DATA_PAGE_LAYOUT;
        part.pool_uuid = page.pool_uuid;
        part.set_idx = page.set_idx;
        part.physical_key.clone_from(&page.physical_key);
    }
    if !frames.is_empty() {
        return Err(invalid());
    }
    Ok(parts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_enforces_fifo_entry_and_byte_bounds_without_trusting_changed_ciphertext() {
        let parts = super::super::tests::full_tail().segments;
        let mut cache = Cache::default();
        let frame = |segment: PhysicalSegmentRef, len: usize| {
            let ciphertext = vec![42; len].into_boxed_slice();
            Frame {
                segment,
                digest: Sha256::digest(&ciphertext).into(),
                ciphertext,
            }
        };
        for part in &parts {
            cache.insert(frame(part.clone(), 22));
        }
        assert!(cache.assemble(&parts, &[0; 16]).is_some());
        let oldest = parts[0].attempt_id;
        cache.entries.get_mut(&oldest).expect("cached frame").ciphertext[0] ^= 1;
        assert!(cache.assemble(&parts, &[0; 16]).is_none());

        let insert = |cache: &mut Cache, count: usize, len: usize| {
            for _ in 0..count {
                let mut part = parts[0].clone();
                part.attempt_id = Uuid::new_v4();
                cache.insert(frame(part, len));
            }
        };
        insert(&mut cache, FRAME_LIMIT, 22);
        assert!(!cache.entries.contains_key(&oldest));
        assert_eq!(cache.order.len(), FRAME_LIMIT);
        assert_eq!(cache.entries.len(), FRAME_LIMIT);
        assert_eq!(cache.bytes, FRAME_LIMIT * 22);
        insert(&mut cache, BYTE_LIMIT / PAGE_LIMIT + 1, PAGE_LIMIT);
        assert_eq!(cache.bytes, BYTE_LIMIT);
        assert_eq!(cache.entries.len(), BYTE_LIMIT / PAGE_LIMIT);
        assert_eq!(cache.order.len(), cache.entries.len());
    }
}
