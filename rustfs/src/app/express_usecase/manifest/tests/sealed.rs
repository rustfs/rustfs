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

use super::*;
use rustfs_s3express::encryption::DirectoryEncryptionEngine;
use rustfs_sse::LocalSseDekProvider;

fn cached_tail(payload_len: usize) -> DirectoryObjectEntry {
    let mut obj = full_tail();
    obj.content_gen = 64;
    obj.logical_size = 0;
    let frame = vec![13; payload_len + 16];
    for part in &mut obj.segments {
        part.attempt_id = Uuid::new_v4();
        part.physical_key = internal_physical_key(BUCKET, OBJECT, part.segment_id, part.attempt_id);
        part.plain_len = u64::try_from(payload_len).expect("payload length");
        part.offset_in_object = obj.logical_size;
        remember(capture(BUCKET, OBJECT, part, obj.logical_size, &frame));
        obj.logical_size += part.plain_len;
    }
    obj
}

#[test]
fn data_page_roundtrips_original_ciphertexts_and_returns_only_displaced_leaves() {
    let (mut obj, sealed) = encrypted_tail();
    for (part, (_, ciphertext)) in obj.segments.iter().zip(&sealed) {
        let mut incoming = part.clone();
        incoming.offset_in_object = 0;
        remember(capture(BUCKET, OBJECT, &incoming, part.offset_in_object, ciphertext));
    }
    let page = compact_page(&obj);
    assert!(is_data_page(&page.reference));
    assert_eq!(page.bytes.len(), 13_621 + 10 + 64 * 22);
    let layout = serde_json::to_value(&page.reference).expect("serialize page");
    assert_eq!(layout["layout_gen"], "append-data-v1");
    let reference = serde_json::from_value(layout).expect("restore page");
    let restored = decode(&reference, &page.bytes, BUCKET, OBJECT).expect("decode data page");
    assert_eq!(restored.len(), WIDTH);
    for (part, (id, original)) in restored.iter().zip(sealed) {
        let bytes = part.inline_bytes.as_deref().expect("ciphertext");
        assert_eq!(bytes, original);
        assert_eq!(part.pool_uuid, page.reference.pool_uuid);
        assert_eq!(part.set_idx, page.reference.set_idx);
        assert_eq!(part.segment_id, id.segment_id);
        assert_eq!(part.attempt_id, id.attempt_id);
        assert!(is_data_page(part));
        let meta = part.encryption.as_ref().expect("original encryption");
        let Some(WrappedSegmentKey::Local(envelope)) = meta.wrapped_key.as_ref() else {
            panic!("missing envelope");
        };
        let key = LocalSseDekProvider::decrypt_dek(std::str::from_utf8(envelope).expect("envelope"), [42; 32])
            .expect("unwrap original DEK");
        let clear = DirectoryEncryptionEngine::new(key)
            .open_segment(&id, meta, "reader", 1, 1, bytes)
            .expect("open frame");
        assert_eq!(clear, b"abcdef");
    }
    let original = obj.segments.clone();
    push(&mut obj);
    let mut released = Vec::new();
    install(&mut obj, BUCKET, reference, &mut released).expect("install under proof");
    assert_eq!(obj.segments[0], page.reference);
    assert_eq!(obj.segments.len(), 2);
    assert!(obj.segments.iter().all(|s| s.inline_bytes.is_none()));
    assert_eq!(released.len(), 1);
    assert_eq!(released[0].segments, original);
    assert_eq!(released[0].tx_id, page.reference.attempt_id);
}

#[test]
fn missing_changed_or_oversized_frames_leave_the_leaf_addresses_live() {
    let mut changed = cached_tail(6);
    changed.segments[32].set_idx += 1;
    let mut missing = cached_tail(6);
    missing.segments[0].attempt_id = Uuid::new_v4();
    missing.segments[0].physical_key = internal_physical_key(BUCKET, OBJECT, 0, missing.segments[0].attempt_id);
    for mut obj in [changed, missing, cached_tail(512)] {
        let page = compact_page(&obj);
        assert_eq!(page.reference.layout_gen, MANIFEST_PAGE_LAYOUT);
        assert!(page.proof.is_none());
        assert_eq!(
            decode(&page.reference, &page.bytes, BUCKET, OBJECT).expect("original leaves"),
            obj.segments
        );
        push(&mut obj);
        let mut released = Vec::new();
        install(&mut obj, BUCKET, page.reference, &mut released).expect("install index");
        assert!(released.is_empty());
    }
}

#[test]
fn expired_proof_or_stale_tail_never_displaces_a_leaf() {
    let mut obj = cached_tail(6);
    let page = compact_page(&obj);
    let stale = compact_page(&obj);
    assert!(page.proof.is_some());
    assert!(stale.proof.is_some());
    drop(page.proof);
    push(&mut obj);
    let mut released = Vec::new();
    let before = obj.clone();
    assert!(install(&mut obj, BUCKET, page.reference, &mut released).is_err());
    assert_eq!(obj, before);
    obj.segments[0].sha256_hex = "b".repeat(64);
    let before = obj.clone();
    assert!(install(&mut obj, BUCKET, stale.reference, &mut released).is_err());
    assert_eq!(obj, before);
    assert!(released.is_empty());
}

#[test]
fn capture_rejects_inconsistent_source_or_encoded_length() {
    let obj = full_tail();
    let seg = &obj.segments[0];
    assert!(capture(BUCKET, OBJECT, seg, 0, &[1; 22]).is_some());
    assert!(capture(BUCKET, OBJECT, seg, 0, &[1; 21]).is_none());
    assert!(capture(BUCKET, POOL, seg, 0, &[1; 22]).is_none());
    assert!(capture(OBJECT, OBJECT, seg, 0, &[1; 22]).is_none());
}

proptest! {
    #[test]
    fn data_page_rejects_modified_frame_and_rehashed_truncation(
        position in 0usize..32_768,
        bit in 0u8..8,
    ) {
        let mut page = compact_page(&cached_tail(6));
        prop_assert!(is_data_page(&page.reference));
        let pos = position % page.bytes.len();
        page.bytes[pos] ^= 1 << bit;
        prop_assert!(decode(&page.reference, &page.bytes, BUCKET, OBJECT).is_err());
        page.bytes[pos] ^= 1 << bit;
        page.bytes.truncate(pos);
        page.reference.sha256_hex = faster_hex::hex_string(&Sha256::digest(&page.bytes));
        prop_assert!(decode(&page.reference, &page.bytes, BUCKET, OBJECT).is_err());
    }
}
