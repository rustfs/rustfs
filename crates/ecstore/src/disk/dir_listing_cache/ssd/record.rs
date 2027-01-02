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

//! On-disk record format. A page is the unit of lookup, a way the unit of replacement.

use rustfs_filemeta::FileMeta;
use sha2::{Digest, Sha256};
use uuid::Uuid;

pub(super) const PAGE: usize = 4096;
pub(super) const PAGE_BYTES: u64 = 4096;
// Two independently checksummed ways per page. Concurrent writers can
// evict each other. A short, mixed or torn record is just another miss.
pub(super) const WAY: usize = PAGE / 2;
pub(super) const KEY: usize = 32;
pub(super) const SESSION: usize = KEY + 16;
pub(super) const GENERATION: usize = SESSION + 8;
pub(super) const HEADER: usize = GENERATION + 2;
pub(super) const END: usize = WAY - 32;

pub(super) fn decode(way: &[u8], session: Uuid, generation: u64) -> Option<&[u8]> {
    if way.len() != WAY || Sha256::digest(&way[..END])[..] != way[END..] {
        return None;
    }
    // Generation counters are process-local. Do not revive a previous
    // session's entry after a mutation in this generation slot.
    if way[KEY..SESSION] == *session.as_bytes() {
        if way[SESSION..GENERATION] != generation.to_le_bytes() {
            return None;
        }
    } else if generation != 0 {
        return None;
    }
    let len = usize::from(u16::from_le_bytes(way[GENERATION..HEADER].try_into().ok()?));
    let bytes = way[..END].get(HEADER..HEADER.checked_add(len)?)?;
    envelope(bytes).then_some(bytes)
}

// Only admit the exact XL2 listing prefix. In particular, never persist the
// raw fallback buffer of a legacy, truncated or unrecognised xl.meta.
pub(super) fn envelope(bytes: &[u8]) -> bool {
    let Ok((body, 1, minor @ 1..)) = FileMeta::check_xl2_v1(bytes) else { return false };
    let Ok((size, rest)) = FileMeta::read_bytes_header(body) else { return false };
    usize::try_from(size)
        .ok()
        .and_then(|n| n.checked_add(if minor >= 2 { 5 } else { 0 }))
        == Some(rest.len())
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn record(bytes: &[u8], len: u16) -> [u8; WAY] {
        let mut way = [0; WAY];
        way[SESSION..GENERATION].copy_from_slice(&7_u64.to_le_bytes());
        way[GENERATION..HEADER].copy_from_slice(&len.to_le_bytes());
        way[HEADER..HEADER + bytes.len()].copy_from_slice(bytes);
        let digest = Sha256::digest(&way[..END]);
        way[END..].copy_from_slice(&digest);
        way
    }

    #[test]
    fn generation_is_scoped_to_the_session() {
        let prefix = b"XL2 \x01\0\x01\0\xc6\0\0\0\x01a";
        let way = record(prefix, u16::try_from(prefix.len()).unwrap());
        let next = Uuid::from_u128(1);
        assert_eq!(decode(&way, Uuid::nil(), 7), Some(prefix.as_slice()));
        assert!(decode(&way, Uuid::nil(), 8).is_none());
        assert!(decode(&way, Uuid::nil(), 0).is_none());
        assert!(decode(&way, next, 7).is_none());
        assert_eq!(decode(&way, next, 0), Some(prefix.as_slice()));
    }

    proptest! {
        #[test]
        fn malformed_records_are_bounded(payload in proptest::collection::vec(any::<u8>(),0..=END-HEADER), len in any::<u16>(), cut in 0..WAY) {
            let way = record(&payload,len);
            prop_assert!(decode(&way[..cut],Uuid::nil(),7).is_none());
            if let Some(bytes) = decode(&way,Uuid::nil(),7) {
                prop_assert_eq!(bytes.len(),usize::from(len));
                prop_assert!(bytes.len() <= END-HEADER);
                prop_assert!(envelope(bytes));
            }
        }
    }
}
