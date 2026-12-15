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

use crate::error::{Error, Result};
use crate::filemeta::msgp_decode::{MAX_MSGP_ELEMENT_SIZE, prealloc_hint};
use bytes::Bytes;
use serde::{Deserialize, Serialize};
use smallvec::SmallVec;
use std::collections::HashSet;
use std::io::Cursor;
use uuid::Uuid;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct InlineData(#[serde(with = "inline_sequence")] Bytes);

// Bytes defaults to a binary blob. Preserve the Vec<u8> sequence used by older Serde readers.
mod inline_sequence {
    use super::*;

    pub(super) fn serialize<S: serde::Serializer>(value: &Bytes, serializer: S) -> std::result::Result<S::Ok, S::Error> {
        value.as_ref().serialize(serializer)
    }

    pub(super) fn deserialize<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<Bytes, D::Error> {
        Vec::<u8>::deserialize(deserializer).map(Bytes::from)
    }
}

impl From<Bytes> for InlineData {
    fn from(bytes: Bytes) -> Self {
        Self(bytes)
    }
}

const INLINE_DATA_VER: u8 = 1;
type InlineEntries<'a> = SmallVec<[(&'a str, &'a [u8]); 4]>;

impl InlineData {
    fn contains_key_by<F>(&self, mut should_remove: F) -> Result<bool>
    where
        F: FnMut(&[u8]) -> bool,
    {
        let buf = self.after_version();
        if buf.is_empty() {
            return Ok(false);
        }

        let mut scan_cur = Cursor::new(buf);
        let mut scan_fields_len = rmp::decode::read_map_len(&mut scan_cur)? as usize;

        while scan_fields_len > 0 {
            scan_fields_len -= 1;

            let str_len = rmp::decode::read_str_len(&mut scan_cur)? as usize;
            let key_start = scan_cur.position() as usize;
            let key_end = key_start + str_len;
            let key = buf
                .get(key_start..key_end)
                .ok_or_else(|| Error::other("InlineData key out of range"))?;
            scan_cur.set_position(key_end as u64);

            let bin_len = rmp::decode::read_bin_len(&mut scan_cur)? as usize;
            let value_start = scan_cur.position() as usize;
            let value_end = value_start + bin_len;
            if value_end > buf.len() {
                return Err(Error::other("InlineData value out of range"));
            }
            scan_cur.set_position(value_end as u64);

            if should_remove(key) {
                return Ok(true);
            }
        }

        Ok(false)
    }

    fn borrowed_entries(&self) -> Result<InlineEntries<'_>> {
        let buf = self.after_version();
        if buf.is_empty() {
            return Ok(SmallVec::new());
        }
        let mut cur = Cursor::new(buf);
        let count = usize::try_from(rmp::decode::read_map_len(&mut cur)?).map_err(Error::other)?;
        let mut entries = SmallVec::with_capacity(prealloc_hint(count));
        for _ in 0..count {
            let key_len = usize::try_from(rmp::decode::read_str_len(&mut cur)?).map_err(Error::other)?;
            if key_len > MAX_MSGP_ELEMENT_SIZE {
                return Err(Error::other("InlineData key exceeds the msgpack element limit"));
            }
            let start = usize::try_from(cur.position()).map_err(Error::other)?;
            let end = start
                .checked_add(key_len)
                .ok_or_else(|| Error::other("InlineData key out of range"))?;
            let key = buf
                .get(start..end)
                .ok_or_else(|| Error::other("InlineData key out of range"))?;
            let key = std::str::from_utf8(key).map_err(|err| Error::FromUtf8(err.to_string()))?;
            cur.set_position(u64::try_from(end).map_err(Error::other)?);

            let value_len = usize::try_from(rmp::decode::read_bin_len(&mut cur)?).map_err(Error::other)?;
            let start = usize::try_from(cur.position()).map_err(Error::other)?;
            let end = start
                .checked_add(value_len)
                .ok_or_else(|| Error::other("InlineData value out of range"))?;
            let value = buf
                .get(start..end)
                .ok_or_else(|| Error::other("InlineData value out of range"))?;
            cur.set_position(u64::try_from(end).map_err(Error::other)?);
            entries.push((key, value));
        }
        Ok(entries)
    }

    pub(crate) fn key_set(&self) -> Result<HashSet<Vec<u8>>> {
        if !self.version_ok() {
            return Err(Error::FileCorrupt);
        }
        Ok(self
            .borrowed_entries()?
            .into_iter()
            .map(|(key, _)| key.as_bytes().to_vec())
            .collect())
    }

    pub(crate) fn remove_keys(&mut self, keys: &HashSet<Vec<u8>>) -> Result<bool> {
        if keys.is_empty() {
            return Ok(false);
        }
        self.remove_keys_by(|key| keys.contains(key))
    }

    fn remove_keys_by<F>(&mut self, should_remove: F) -> Result<bool>
    where
        F: FnMut(&[u8]) -> bool,
    {
        let Some(updated) = self.without_keys_by(should_remove)? else {
            return Ok(false);
        };
        *self = updated;
        Ok(true)
    }

    fn without_keys_by<F>(&self, mut should_remove: F) -> Result<Option<Self>>
    where
        F: FnMut(&[u8]) -> bool,
    {
        let mut entries = self.borrowed_entries()?;
        let original_count = entries.len();
        entries.retain(|(key, _)| !should_remove(key.as_bytes()));
        if entries.len() == original_count {
            return Ok(None);
        }
        if entries.is_empty() {
            return Ok(Some(Self::new()));
        }

        Self::encode_entries(&entries, None).map(Some)
    }

    fn encode_entries<'a>(entries: &[(&'a str, &'a [u8])], appended: Option<(&'a str, &'a [u8])>) -> Result<Self> {
        let count = u32::try_from(entries.len() + usize::from(appended.is_some())).map_err(Error::other)?;
        let items = entries.iter().copied().chain(appended);
        // Bytes can adopt a full Vec without allocating a separate owner. Include the
        // version byte and the exact MessagePack map, string and binary prefix lengths.
        let map_prefix = match count {
            0..=15 => 1,
            16..=65535 => 3,
            _ => 5,
        };
        let capacity = items.clone().try_fold(1_usize + map_prefix, |size, (key, value)| {
            let key_prefix = match key.len() {
                0..=31 => 1,
                32..=255 => 2,
                256..=65535 => 3,
                _ => 5,
            };
            let value_prefix = match value.len() {
                0..=255 => 2,
                256..=65535 => 3,
                _ => 5,
            };
            size.checked_add(key.len())
                .and_then(|size| size.checked_add(value.len()))
                .and_then(|size| size.checked_add(key_prefix + value_prefix))
                .ok_or_else(|| Error::other("InlineData encoded size overflow"))
        })?;
        let mut encoded = Vec::with_capacity(capacity);
        encoded.push(INLINE_DATA_VER);
        rmp::encode::write_map_len(&mut encoded, count)?;
        for (key, value) in items {
            rmp::encode::write_str(&mut encoded, key)?;
            rmp::encode::write_bin(&mut encoded, value)?;
        }
        Ok(Self(encoded.into()))
    }

    pub fn new() -> Self {
        Self(Bytes::new())
    }
    pub fn update(&mut self, buf: &[u8]) {
        self.0 = Bytes::copy_from_slice(buf)
    }
    pub fn as_slice(&self) -> &[u8] {
        self.0.as_ref()
    }
    pub fn version_ok(&self) -> bool {
        Self::version_ok_slice(&self.0)
    }

    pub(crate) fn version_ok_slice(raw: &[u8]) -> bool {
        raw.first().is_none_or(|version| *version > 0 && *version <= INLINE_DATA_VER)
    }

    pub fn after_version(&self) -> &[u8] {
        if self.0.is_empty() { &self.0 } else { &self.0[1..] }
    }

    pub fn entries(&self) -> Result<usize> {
        if self.0.is_empty() || !self.version_ok() {
            return Ok(0);
        }

        let buf = self.after_version();

        let mut cur = Cursor::new(buf);

        let fields_len = rmp::decode::read_map_len(&mut cur)?;

        Ok(fields_len as usize)
    }

    #[inline]
    fn read_entry_slice<'a>(buf: &'a [u8], cur: &mut Cursor<&'a [u8]>, reject_empty_key: bool) -> Result<(&'a str, &'a [u8])> {
        let str_len = rmp::decode::read_str_len(cur)? as usize;
        if str_len > MAX_MSGP_ELEMENT_SIZE {
            return Err(Error::other(format!(
                "corrupt msgpack element: length {str_len} exceeds the {MAX_MSGP_ELEMENT_SIZE} byte limit"
            )));
        }
        let key_start = cur.position() as usize;
        let key_end = key_start
            .checked_add(str_len)
            .ok_or_else(|| Error::other("InlineData key out of range"))?;
        let key_bytes = buf
            .get(key_start..key_end)
            .ok_or_else(|| Error::from(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "failed to fill whole buffer")))?;
        let field = std::str::from_utf8(key_bytes).map_err(|e| Error::FromUtf8(e.to_string()))?;
        if reject_empty_key && field.is_empty() {
            return Err(Error::other("InlineData key empty"));
        }
        cur.set_position(key_end as u64);

        let bin_len = rmp::decode::read_bin_len(cur)? as usize;
        let start = cur.position() as usize;
        let end = start
            .checked_add(bin_len)
            .ok_or_else(|| Error::other("InlineData value out of range"))?;
        let value = buf
            .get(start..end)
            .ok_or_else(|| Error::other("InlineData value out of range"))?;
        cur.set_position(end as u64);
        Ok((field, value))
    }

    pub(crate) fn has_only_key(raw: &[u8], expected: &str) -> bool {
        if raw.is_empty() || !Self::version_ok_slice(raw) {
            return false;
        }
        let buf = &raw[1..];
        let mut cur = Cursor::new(buf);
        rmp::decode::read_map_len(&mut cur).is_ok_and(|count| count == 1)
            && Self::read_entry_slice(buf, &mut cur, true).is_ok_and(|(key, _)| key == expected)
    }

    pub fn find(&self, key: &str) -> Result<Option<Vec<u8>>> {
        Self::find_in_slice(&self.0, key)
    }

    #[inline]
    pub(crate) fn find_slice_in_raw<'a>(raw: &'a [u8], key: &str, fallback_key: Option<&str>) -> Result<Option<&'a [u8]>> {
        if raw.is_empty() || raw[0] == 0 || raw[0] > INLINE_DATA_VER {
            return Ok(None);
        }

        let buf = &raw[1..];
        let mut cur = Cursor::new(buf);
        let mut fields_len = rmp::decode::read_map_len(&mut cur)?;
        let mut fallback = None;

        while fields_len > 0 {
            fields_len -= 1;
            let (field, value) = Self::read_entry_slice(buf, &mut cur, false)?;
            if field == key {
                return Ok(Some(value));
            }
            if fallback.is_none() && fallback_key == Some(field) {
                fallback = Some(value);
            }
        }

        Ok(fallback)
    }

    pub(crate) fn find_in_slice(raw: &[u8], key: &str) -> Result<Option<Vec<u8>>> {
        Ok(Self::find_slice_in_raw(raw, key, None)?.map(<[u8]>::to_vec))
    }

    pub fn validate(&self) -> Result<()> {
        Self::validate_slice(&self.0)
    }

    pub(crate) fn validate_slice(raw: &[u8]) -> Result<()> {
        if raw.is_empty() {
            return Ok(());
        }

        let buf = &raw[1..];
        let mut cur = Cursor::new(buf);
        let mut fields_len = rmp::decode::read_map_len(&mut cur)?;

        while fields_len > 0 {
            fields_len -= 1;
            let _ = Self::read_entry_slice(buf, &mut cur, true)?;
        }

        Ok(())
    }

    pub fn replace(&mut self, key: &str, value: Vec<u8>) -> Result<()> {
        *self = self.with_replaced(key, &value, None)?;
        Ok(())
    }

    pub(crate) fn with_replaced(&self, key: &str, value: &[u8], legacy_key: Option<&str>) -> Result<Self> {
        let mut entries = self.borrowed_entries()?;
        if let Some(legacy_key) = legacy_key {
            entries.retain(|(candidate, _)| *candidate != legacy_key);
        }
        let mut replaced = false;
        for (entry_key, entry_value) in &mut entries {
            if *entry_key == key {
                *entry_value = value;
                replaced = true;
            }
        }
        Self::encode_entries(&entries, (!replaced).then_some((key, value)))
    }

    pub fn remove_key(&mut self, key: &str) -> Result<bool> {
        let Some(updated) = self.without_key(key, None)? else {
            return Ok(false);
        };
        *self = updated;
        Ok(true)
    }

    pub(crate) fn without_key(&self, key: &str, legacy_key: Option<&str>) -> Result<Option<Self>> {
        let matches =
            |candidate: &[u8]| candidate == key.as_bytes() || legacy_key.is_some_and(|alias| candidate == alias.as_bytes());
        if !self.contains_key_by(matches)? {
            return Ok(None);
        }
        self.without_keys_by(matches)
    }

    pub fn remove(&mut self, remove_keys: Vec<Uuid>) -> Result<bool> {
        let mut encoded_keys = Vec::with_capacity(remove_keys.len());
        for key in remove_keys {
            let mut buf = Uuid::encode_buffer();
            encoded_keys.push(key.hyphenated().encode_lower(&mut buf).to_string().into_bytes());
        }

        self.remove_keys_by(|candidate| encoded_keys.iter().any(|key| candidate == key.as_slice()))
    }

    pub fn remove_two(&mut self, first: Uuid, second: Uuid) -> Result<bool> {
        self.remove_pair(first, second, false)
    }

    pub(crate) fn remove_pair(&mut self, first: Uuid, second: Uuid, remove_null: bool) -> Result<bool> {
        if self.after_version().is_empty() {
            return Ok(false);
        }

        let mut first_buf = Uuid::encode_buffer();
        let mut second_buf = Uuid::encode_buffer();
        let first_key = first.hyphenated().encode_lower(&mut first_buf).as_bytes();
        let second_key = second.hyphenated().encode_lower(&mut second_buf).as_bytes();
        self.remove_keys_by(|key| {
            key == first_key || key == second_key || (remove_null && key == crate::NULL_VERSION_ID.as_bytes())
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_inline_slice_keeps_its_owner_and_detaches_on_replacement() {
        let file = Bytes::from(b"header\x01\x81\xa1a\xc4\x01A".to_vec());
        let tail = file.slice(6..);
        let mut data = InlineData::from(tail.clone());
        assert_eq!(data.as_slice().as_ptr(), tail.as_ptr());
        let saved = data.clone();
        drop(file);
        drop(tail);
        data.replace("a", b"B".to_vec()).expect("replace inline value");
        assert_eq!(data.as_slice(), b"\x01\x81\xa1a\xc4\x01B");
        assert_eq!(saved.as_slice(), b"\x01\x81\xa1a\xc4\x01A");
    }

    #[test]
    fn encoded_inline_maps_have_no_spare_capacity_at_msgpack_boundaries() {
        let check = |entries: &[(&str, &[u8])]| {
            let data = InlineData::encode_entries(entries, None).expect("encode inline map");
            let raw = Vec::from(data.0);
            assert_eq!(raw.len(), raw.capacity(), "inline data should fit one allocation");
        };
        for count in [0, 1, 15, 16, 65535, 65536] {
            check(&vec![("k", b"".as_slice()); count]);
        }
        for len in [1, 31, 32, 255, 256, 65535, 65536] {
            let key = "k".repeat(len);
            check(&[(&key, &vec![1; len])]);
        }
    }

    #[test]
    fn inline_serde_matches_the_legacy_byte_sequence() {
        for raw in [b"".as_slice(), b"\x01\x81\xa1a\xc4\x03\x00\x80\xff"] {
            let data = InlineData::from(Bytes::copy_from_slice(raw));
            let legacy = rmp_serde::to_vec(&raw.to_vec()).expect("legacy sequence");
            assert_eq!(rmp_serde::to_vec(&data).expect("inline sequence"), legacy);
            assert_eq!(rmp_serde::from_slice::<InlineData>(&legacy).expect("legacy read"), data);
            assert_eq!(serde_json::to_vec(&data).expect("JSON"), serde_json::to_vec(raw).expect("legacy JSON"));
        }
    }

    #[test]
    fn inline_lookup_prefers_primary_and_only_uses_fallback_after_a_valid_scan() {
        let raw = b"\x01\x83\xa1a\xc4\x01A\xa1a\xc4\x01B\xa1n\xc4\x01N";
        assert_eq!(InlineData::find_slice_in_raw(raw, "n", Some("a")).unwrap(), Some(b"N".as_slice()));
        assert_eq!(InlineData::find_slice_in_raw(raw, "x", Some("a")).unwrap(), Some(b"A".as_slice()));
        assert!(InlineData::find_slice_in_raw(&raw[..raw.len() - 1], "x", Some("a")).is_err());
    }

    #[test]
    fn inline_replace_preserves_order_duplicate_keys_and_wire_bytes() {
        let old = b"\x01\x83\xa1a\xc4\x01A\xa1b\xc4\x01B\xa1a\xc4\x01C";
        let data = InlineData(Bytes::from_static(old));

        let replaced = data.with_replaced("a", b"new", None).expect("replace both matching entries");
        assert_eq!(replaced.as_slice(), b"\x01\x83\xa1a\xc4\x03new\xa1b\xc4\x01B\xa1a\xc4\x03new");

        let appended = data.with_replaced("c", b"", None).expect("append an empty value");
        assert_eq!(appended.as_slice(), b"\x01\x84\xa1a\xc4\x01A\xa1b\xc4\x01B\xa1a\xc4\x01C\xa1c\xc4\x00");
        assert_eq!(data.as_slice(), old);

        let mut truncated = InlineData(Bytes::copy_from_slice(&old[..old.len() - 1]));
        assert!(truncated.replace("a", b"new".to_vec()).is_err());
        assert_eq!(truncated.as_slice(), &old[..old.len() - 1]);
    }

    #[test]
    fn remove_key_miss_keeps_inline_data_unchanged() {
        let mut data = InlineData::new();
        data.replace("keep", b"value".to_vec()).expect("seed inline data");
        let before = data.as_slice().to_vec();

        let removed = data.remove_key("missing").expect("remove_key should succeed");

        assert!(!removed);
        assert_eq!(data.as_slice(), before.as_slice());
    }

    #[test]
    fn remove_two_keeps_empty_inline_maps_unchanged() {
        for wire in [&[][..], &[INLINE_DATA_VER][..], &[INLINE_DATA_VER, 0x80][..]] {
            let mut data = InlineData(Bytes::copy_from_slice(wire));
            assert!(!data.remove_two(Uuid::nil(), Uuid::from_u128(1)).expect("empty map"));
            assert_eq!(data.as_slice(), wire);
        }
    }

    #[test]
    fn remove_two_removes_only_matching_keys() {
        let first = Uuid::new_v4();
        let second = Uuid::new_v4();
        let keep = Uuid::new_v4();
        let mut data = InlineData::new();
        data.replace(first.hyphenated().to_string().as_str(), b"first".to_vec())
            .expect("seed first key");
        data.replace(second.hyphenated().to_string().as_str(), b"second".to_vec())
            .expect("seed second key");
        data.replace(keep.hyphenated().to_string().as_str(), b"keep".to_vec())
            .expect("seed keep key");

        let removed = data.remove_two(first, second).expect("remove_two should succeed");

        assert!(removed);
        assert_eq!(data.find(first.hyphenated().to_string().as_str()).expect("find first"), None);
        assert_eq!(data.find(second.hyphenated().to_string().as_str()).expect("find second"), None);
        assert_eq!(
            data.find(keep.hyphenated().to_string().as_str()).expect("find keep"),
            Some(b"keep".to_vec())
        );
    }

    #[test]
    fn remove_keys_preserves_wire_bytes_and_rejects_truncated_payloads() {
        let mut original = InlineData::new();
        for id in 0_u128..8 {
            original
                .replace(&Uuid::from_u128(id).to_string(), vec![u8::try_from(id).expect("small id"); 128])
                .expect("seed inline map");
        }
        for mask in 0_u32..256 {
            let keys: HashSet<_> = (0_u128..8)
                .filter(|id| mask & (1 << id) != 0)
                .map(|id| Uuid::from_u128(id).to_string().into_bytes())
                .collect();
            let mut actual = original.clone();
            actual.remove_keys(&keys).expect("batch removal");
            let retained: Vec<_> = (0_u128..8).filter(|id| mask & (1 << id) == 0).collect();
            let mut expected = InlineData::new();
            for id in retained {
                expected
                    .replace(&Uuid::from_u128(id).to_string(), vec![u8::try_from(id).expect("small id"); 128])
                    .expect("encode survivor");
            }
            assert_eq!(actual, expected, "mask={mask}");
        }
        let keys = HashSet::from([Uuid::nil().to_string().into_bytes()]);
        for end in 2..original.as_slice().len() {
            let mut truncated = InlineData::new();
            truncated.update(&original.as_slice()[..end]);
            let before = truncated.clone();
            assert!(truncated.remove_keys(&keys).is_err(), "end={end}");
            assert_eq!(truncated, before);
        }
    }
}
