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

//! Version meta parsing with legacy compatibility.
//!
//! **Rule**: To parse version meta bytes (from `FileMetaShallowVersion.meta` or raw `&[u8]`),
//! always use one of:
//! - `FileMetaShallowVersion::parse_version_meta()` or `into_fileinfo()`
//! - `FileMetaVersion::try_from(buf)`
//!
//! Do NOT use `FileMetaVersion::default()` + `unmarshal_msg()` directly, as that fails on
//! legacy (rmp_serde) format. `try_from` falls back to rmp_serde when hand-written decode fails.

use super::msgp_decode::{
    prealloc_hint, read_bin_slice, read_exact_vec, read_nil_or_array_len, read_nil_or_map_len, read_nil_or_submap_len,
    read_slice, read_small_str, read_str_bytes_slice, read_str_slice, skip_msgp_value,
};
use super::*;
use crate::{ChecksumInfo, TransitionVersionState};
use rustfs_utils::HashAlgorithm;
use rustfs_utils::http::{
    RESTORE_COPYBACK_PROTOCOL_V1, RUSTFS_INTERNAL_PREFIX, SUFFIX_CRC, SUFFIX_FREE_VERSION, SUFFIX_INLINE_DATA,
    SUFFIX_PART_CHECKSUMS, SUFFIX_PURGESTATUS, SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX,
    SUFFIX_REPLICATION_RESET_ARN_PREFIX, SUFFIX_RESTORE_COPYBACK, SUFFIX_RESTORE_OPERATION_ID, SUFFIX_RESTORE_WORKER_LOCK,
    SUFFIX_TIER_FV_ID, SUFFIX_TIER_FV_MARKER, SUFFIX_TRANSITION_STATUS, SUFFIX_TRANSITION_TIER,
    SUFFIX_TRANSITION_TIER_DESTINATION_ID, SUFFIX_TRANSITIONED_OBJECTNAME, SUFFIX_TRANSITIONED_VERSION_ID,
    SUFFIX_TRANSITIONED_VERSION_STATE, contains_key_bytes, get_bytes, get_consistent_bytes, get_str, has_internal_suffix,
    insert_bytes, is_internal_key, remove_bytes, strip_internal_prefix, strip_internal_prefix_preserving_case,
    target_delete_marker_versions,
};
use sha2::{Digest as _, Sha256};
use smallvec::SmallVec;

const MSGPACK_EXT8: u8 = 0xc7;
const MSGPACK_EXT16: u8 = 0xc8;
const MSGPACK_EXT32: u8 = 0xc9;
const MSGPACK_FIXEXT4: u8 = 0xd6;
const MSGPACK_FIXEXT8: u8 = 0xd7;
const MSGPACK_TIME_EXT_LEGACY: i8 = 5;
const MSGPACK_TIME_EXT_OFFICIAL: i8 = -1;
const MSGPACK_TIME_LEN: u8 = 12;
const MAX_TRANSITION_VERSION_LEN: usize = 1024;
const INLINE_METADATA_SORT_ENTRIES: usize = 8;

/// Sentinel signature returned when a version has no computable body (invalid /
/// missing inner object). Mirrors MinIO's `signatureErr` so such versions never
/// collide with a real all-zero legacy signature.
const SIGNATURE_ERR: [u8; 4] = [b'e', b'r', b'r', 0];

/// Order-independent hash of a `String -> String` map, mirroring MinIO's
/// `hashDeterministicString`. Msgpack map serialization order is not stable
/// across disks, so map fields must be folded in with XOR (order-independent)
/// rather than left in the marshaled body. Uses xxh64 (RustFS-internal only;
/// signatures are recomputed on write and never compared against MinIO's).
fn hash_deterministic_string(m: &HashMap<String, String>) -> u64 {
    let mut crc: u64 = 0xc2b4_0bba_c11a_7295;
    for (k, v) in m {
        crc ^= (xxhash_rust::xxh64::xxh64(k.as_bytes(), 0) ^ 0x4ee3_bbaf_7ab2_506b)
            .wrapping_add(xxhash_rust::xxh64::xxh64(v.as_bytes(), 0) ^ 0x8da4_c8da_6619_4257);
    }
    crc
}

/// Order-independent hash of a `String -> Vec<u8>` map, mirroring MinIO's
/// `hashDeterministicBytes`. See [`hash_deterministic_string`].
fn hash_deterministic_bytes(m: &HashMap<String, Vec<u8>>) -> u64 {
    let mut crc: u64 = 0x1bbc_7e1d_de65_4743;
    for (k, v) in m {
        crc ^= (xxhash_rust::xxh64::xxh64(k.as_bytes(), 0) ^ 0x4ee3_bbaf_7ab2_506b)
            .wrapping_add(xxhash_rust::xxh64::xxh64(v, 0) ^ 0x8da4_c8da_6619_4257);
    }
    crc
}

/// Fold a 64-bit crc into the 4-byte header signature, matching MinIO's
/// `binary.LittleEndian.PutUint32(tmp, uint32(crc ^ (crc>>32)))`.
fn fold_signature(crc: u64) -> [u8; 4] {
    ((crc ^ (crc >> 32)) as u32).to_le_bytes()
}

struct Xxh64Writer {
    buf: [u8; 256],
    len: usize,
    stream: Option<xxhash_rust::xxh64::Xxh64>,
}

impl Xxh64Writer {
    #[inline]
    fn new() -> Self {
        Self {
            buf: [0u8; 256],
            len: 0,
            stream: None,
        }
    }

    #[inline]
    fn finish(self) -> u64 {
        if let Some(mut stream) = self.stream {
            stream.update(&self.buf[..self.len]);
            stream.digest()
        } else {
            xxhash_rust::xxh64::xxh64(&self.buf[..self.len], XXHASH_SEED)
        }
    }
}

impl std::io::Write for Xxh64Writer {
    #[inline]
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        if self.len + buf.len() <= self.buf.len() {
            self.buf[self.len..self.len + buf.len()].copy_from_slice(buf);
            self.len += buf.len();
        } else {
            let stream = self.stream.get_or_insert_with(|| xxhash_rust::xxh64::Xxh64::new(XXHASH_SEED));
            stream.update(&self.buf[..std::mem::take(&mut self.len)]);
            stream.update(buf);
        }
        Ok(buf.len())
    }

    #[inline]
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn read_msgp_string<R: std::io::Read>(rd: &mut R) -> Result<String> {
    let len = rmp::decode::read_str_len(rd)? as usize;
    let buf = read_exact_vec(rd, len)?;
    Ok(String::from_utf8(buf)?)
}

fn read_msgp_bin<R: std::io::Read>(rd: &mut R) -> Result<Vec<u8>> {
    let len = rmp::decode::read_bin_len(rd)? as usize;
    read_exact_vec(rd, len)
}

const MSGP_OBJECT_KEY_STACK_CAP: usize = 16;

/// Writes an `OffsetDateTime` as the ext8 / legacy (type 5, 12-byte
/// seconds+nanos) msgpack time encoding used by the V1 (Legacy) object body.
/// `read_msgp_time` decodes exactly this shape via `MSGPACK_TIME_EXT_LEGACY`.
fn write_msgp_time<W: std::io::Write>(wr: &mut W, t: OffsetDateTime) -> Result<()> {
    wr.write_all(&[MSGPACK_EXT8, MSGPACK_TIME_LEN, MSGPACK_TIME_EXT_LEGACY as u8])?;
    let mut buf = [0u8; MSGPACK_TIME_LEN as usize];
    buf[0..8].copy_from_slice(&t.unix_timestamp().to_be_bytes());
    buf[8..12].copy_from_slice(&t.nanosecond().to_be_bytes());
    wr.write_all(&buf)?;
    Ok(())
}

fn deserialize_legacy_uuid_bytes<'de, D>(deserializer: D) -> std::result::Result<Vec<u8>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    struct LegacyUuidBytesVisitor;

    impl<'de> serde::de::Visitor<'de> for LegacyUuidBytesVisitor {
        type Value = Vec<u8>;

        fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            formatter.write_str("nil or binary UUID bytes")
        }

        fn visit_none<E>(self) -> std::result::Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Vec::new())
        }

        fn visit_unit<E>(self) -> std::result::Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(Vec::new())
        }

        fn visit_bytes<E>(self, value: &[u8]) -> std::result::Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(value.to_vec())
        }

        fn visit_byte_buf<E>(self, value: Vec<u8>) -> std::result::Result<Self::Value, E>
        where
            E: serde::de::Error,
        {
            Ok(value)
        }

        fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
        where
            A: serde::de::SeqAccess<'de>,
        {
            let mut value = Vec::new();
            while let Some(byte) = seq.next_element()? {
                value.push(byte);
            }
            Ok(value)
        }
    }

    deserializer.deserialize_any(LegacyUuidBytesVisitor)
}

fn decode_msgp_time_payload(ext_type: i8, payload: &[u8]) -> Result<OffsetDateTime> {
    let (secs, nanos) = match (ext_type, payload.len()) {
        (MSGPACK_TIME_EXT_LEGACY, 12) => {
            let secs = i64::from_be_bytes(payload[..8].try_into().unwrap());
            let nanos = u32::from_be_bytes(payload[8..12].try_into().unwrap());
            (secs, nanos)
        }
        (MSGPACK_TIME_EXT_OFFICIAL, 4) => (u32::from_be_bytes(payload.try_into().unwrap()) as i64, 0),
        (MSGPACK_TIME_EXT_OFFICIAL, 8) => {
            let v = u64::from_be_bytes(payload.try_into().unwrap());
            let nanos = (v >> 34) as u32;
            let secs = (v & ((1 << 34) - 1)) as i64;
            (secs, nanos)
        }
        (MSGPACK_TIME_EXT_OFFICIAL, 12) => {
            let nanos = u32::from_be_bytes(payload[..4].try_into().unwrap());
            let secs = i64::from_be_bytes(payload[4..12].try_into().unwrap());
            (secs, nanos)
        }
        _ => {
            return Err(Error::other(format!(
                "unsupported msgpack time ext type {ext_type} len {}",
                payload.len()
            )));
        }
    };

    if nanos > 999_999_999 {
        return Err(Error::other(format!("invalid msgpack time nanos: {nanos}")));
    }

    OffsetDateTime::from_unix_timestamp_nanos(secs as i128 * 1_000_000_000 + nanos as i128).map_err(Error::from)
}

fn read_msgp_time<R: std::io::Read>(rd: &mut R) -> Result<OffsetDateTime> {
    let mut tag = [0u8; 1];
    rd.read_exact(&mut tag)?;

    let (len, ext_type) = match tag[0] {
        MSGPACK_FIXEXT4 => {
            let mut typ = [0u8; 1];
            rd.read_exact(&mut typ)?;
            (4usize, typ[0] as i8)
        }
        MSGPACK_FIXEXT8 => {
            let mut typ = [0u8; 1];
            rd.read_exact(&mut typ)?;
            (8usize, typ[0] as i8)
        }
        MSGPACK_EXT8 => {
            let mut len = [0u8; 1];
            let mut typ = [0u8; 1];
            rd.read_exact(&mut len)?;
            rd.read_exact(&mut typ)?;
            (len[0] as usize, typ[0] as i8)
        }
        MSGPACK_EXT16 => {
            let mut len = [0u8; 2];
            let mut typ = [0u8; 1];
            rd.read_exact(&mut len)?;
            rd.read_exact(&mut typ)?;
            (u16::from_be_bytes(len) as usize, typ[0] as i8)
        }
        MSGPACK_EXT32 => {
            let mut len = [0u8; 4];
            let mut typ = [0u8; 1];
            rd.read_exact(&mut len)?;
            rd.read_exact(&mut typ)?;
            (u32::from_be_bytes(len) as usize, typ[0] as i8)
        }
        other => return Err(Error::other(format!("unsupported msgpack time marker: 0x{other:02x}"))),
    };

    let payload = read_exact_vec(rd, len)?;
    decode_msgp_time_payload(ext_type, &payload)
}

fn parse_legacy_uuid_bytes(bytes: &[u8], field: &str) -> Result<Option<Uuid>> {
    if bytes.is_empty() {
        return Ok(None);
    }

    if bytes.len() != 16 {
        return Err(Error::other(format!("legacy {field} must be 16 bytes, got {}", bytes.len())));
    }

    let id = Uuid::from_slice(bytes).map_err(Error::from)?;
    Ok((!id.is_nil()).then_some(id))
}

/// Decode a stored transitioned-version-id from a version's `meta_sys`.
///
/// Legacy RustFS writes used 16 raw UUID bytes. New writes and MinIO-migrated
/// records use the provider's exact UTF-8 version text. Empty, nil UUID, and
/// malformed bytes are not usable remote versions.
fn transition_version_state_from_bytes(value: Option<&[u8]>) -> Result<TransitionVersionState> {
    let Some(value) = value else {
        return Ok(TransitionVersionState::Unknown);
    };
    match value {
        b"known-disabled" => Ok(TransitionVersionState::KnownDisabled),
        b"suspended-null" => Ok(TransitionVersionState::SuspendedNull),
        b"exact" => Ok(TransitionVersionState::Exact),
        b"unknown" => Ok(TransitionVersionState::Unknown),
        _ => Err(Error::FileCorrupt),
    }
}

fn transitioned_version_from_bytes(value: Option<&[u8]>, state: TransitionVersionState) -> Option<String> {
    let value = value?;
    if value.is_empty() {
        return None;
    }
    if state == TransitionVersionState::Unknown
        && let Ok(id) = Uuid::from_slice(value)
    {
        return (!id.is_nil()).then(|| id.to_string());
    }
    let Ok(value) = std::str::from_utf8(value) else {
        return None;
    };
    if value.is_empty()
        || value.len() > MAX_TRANSITION_VERSION_LEN
        || value.chars().any(char::is_control)
        || Uuid::parse_str(value).is_ok_and(|id| id.is_nil())
    {
        None
    } else {
        Some(value.to_string())
    }
}

fn transition_version_metadata_value(raw: &[u8], decoded: Option<&str>) -> String {
    decoded.map(str::to_owned).unwrap_or_else(|| {
        if raw.is_empty() {
            String::new()
        } else {
            String::from_utf8_lossy(raw).into_owned()
        }
    })
}

fn is_transition_version_metadata_key(key: &str) -> bool {
    strip_internal_prefix_preserving_case(key).is_some_and(|suffix| suffix.eq_ignore_ascii_case(SUFFIX_TRANSITIONED_VERSION_ID))
}

fn validate_transition_version_state(state: TransitionVersionState, version: Option<&str>) -> Result<()> {
    let valid = match state {
        TransitionVersionState::Unknown | TransitionVersionState::KnownDisabled => version.is_none(),
        TransitionVersionState::SuspendedNull => version == Some("null"),
        TransitionVersionState::Exact => version.is_some_and(|value| value != "null"),
    };
    valid.then_some(()).ok_or(Error::FileCorrupt)
}

#[derive(Default)]
struct DerivedInternalMetadata<'a> {
    checksum: Option<&'a [u8]>,
    part_checksums: Option<&'a [u8]>,
    transition_status: Option<&'a [u8]>,
    transitioned_object: Option<&'a [u8]>,
    transitioned_version: Option<&'a [u8]>,
    transitioned_version_state: Option<&'a [u8]>,
    transition_tier: Option<&'a [u8]>,
}

impl<'a> DerivedInternalMetadata<'a> {
    fn from_meta_sys(meta_sys: &'a HashMap<String, Vec<u8>>) -> Result<Self> {
        Self::from_key_value_iter(meta_sys.iter().map(|(k, v)| (k.as_str(), v.as_slice())))
    }

    fn from_meta_sys_slices(meta_sys: &[(&'a str, &'a [u8])]) -> Result<Self> {
        Self::from_key_value_iter(meta_sys.iter().copied())
    }

    fn from_key_value_iter<I>(iter: I) -> Result<Self>
    where
        I: IntoIterator<Item = (&'a str, &'a [u8])>,
    {
        const _: () = {
            assert!(SUFFIX_CRC.len() == 3);
            assert!(SUFFIX_PART_CHECKSUMS.len() == 14);
            assert!(SUFFIX_TRANSITION_TIER.len() == 15);
            assert!(SUFFIX_TRANSITION_STATUS.len() == 17);
            assert!(SUFFIX_TRANSITIONED_OBJECTNAME.len() == 19);
            assert!(SUFFIX_TRANSITIONED_VERSION_ID.len() == 22);
            assert!(SUFFIX_TRANSITIONED_VERSION_STATE.len() == 26);
        };
        let mut canonical = Self::default();
        let mut legacy = Self::default();
        for (key, value) in iter {
            let Some(suffix) = rustfs_utils::http::strip_internal_prefix_preserving_case(key) else {
                continue;
            };
            let (canonical_slot, legacy_slot, expected_suffix) = match suffix.len() {
                3 => (&mut canonical.checksum, &mut legacy.checksum, SUFFIX_CRC),
                14 => (&mut canonical.part_checksums, &mut legacy.part_checksums, SUFFIX_PART_CHECKSUMS),
                15 => (&mut canonical.transition_tier, &mut legacy.transition_tier, SUFFIX_TRANSITION_TIER),
                17 => (&mut canonical.transition_status, &mut legacy.transition_status, SUFFIX_TRANSITION_STATUS),
                19 => (
                    &mut canonical.transitioned_object,
                    &mut legacy.transitioned_object,
                    SUFFIX_TRANSITIONED_OBJECTNAME,
                ),
                22 => (
                    &mut canonical.transitioned_version,
                    &mut legacy.transitioned_version,
                    SUFFIX_TRANSITIONED_VERSION_ID,
                ),
                26 => (
                    &mut canonical.transitioned_version_state,
                    &mut legacy.transitioned_version_state,
                    SUFFIX_TRANSITIONED_VERSION_STATE,
                ),
                _ => continue,
            };
            let slot = if suffix == expected_suffix
                && (key.starts_with(RUSTFS_INTERNAL_PREFIX) || key.starts_with(rustfs_utils::http::MINIO_INTERNAL_PREFIX))
            {
                canonical_slot
            } else if rustfs_utils::http::eq_slice_ignore_ascii_case(suffix.as_bytes(), expected_suffix.as_bytes()) {
                legacy_slot
            } else {
                continue;
            };
            if slot.is_some_and(|current| current != value) {
                return Err(Error::FileCorrupt);
            }
            *slot = Some(value);
        }
        fn merge_consistent<'a>(canonical: Option<&'a [u8]>, legacy: Option<&'a [u8]>) -> Result<Option<&'a [u8]>> {
            if let (Some(canonical), Some(legacy)) = (canonical, legacy)
                && canonical != legacy
            {
                return Err(Error::FileCorrupt);
            }
            Ok(canonical.or(legacy))
        }

        Ok(Self {
            checksum: canonical.checksum.or(legacy.checksum),
            part_checksums: canonical.part_checksums.or(legacy.part_checksums),
            transition_status: merge_consistent(canonical.transition_status, legacy.transition_status)?,
            transitioned_object: merge_consistent(canonical.transitioned_object, legacy.transitioned_object)?,
            transitioned_version: merge_consistent(canonical.transitioned_version, legacy.transitioned_version)?,
            transitioned_version_state: merge_consistent(
                canonical.transitioned_version_state,
                legacy.transitioned_version_state,
            )?,
            transition_tier: merge_consistent(canonical.transition_tier, legacy.transition_tier)?,
        })
    }
}

struct UniquePartChecksums(HashMap<String, String>);

impl<'de> serde::Deserialize<'de> for UniquePartChecksums {
    fn deserialize<D>(deserializer: D) -> std::result::Result<Self, D::Error>
    where
        D: serde::Deserializer<'de>,
    {
        struct UniquePartChecksumsVisitor;

        impl<'de> serde::de::Visitor<'de> for UniquePartChecksumsVisitor {
            type Value = UniquePartChecksums;

            fn expecting(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.write_str("an array of unique checksum name and value pairs")
            }

            fn visit_seq<A>(self, mut seq: A) -> std::result::Result<Self::Value, A::Error>
            where
                A: serde::de::SeqAccess<'de>,
            {
                let mut checksums = HashMap::with_capacity(seq.size_hint().unwrap_or_default());
                while let Some((key, value)) = seq.next_element::<(String, String)>()? {
                    if checksums.insert(key, value).is_some() {
                        return Err(serde::de::Error::custom("duplicate part checksum name"));
                    }
                }
                Ok(UniquePartChecksums(checksums))
            }
        }

        deserializer.deserialize_seq(UniquePartChecksumsVisitor)
    }
}

impl FileInfo {
    pub fn hydrate_data_movement_part_checksums(&mut self) -> Result<()> {
        let present = self
            .metadata
            .keys()
            .any(|key| has_internal_suffix(key, SUFFIX_PART_CHECKSUMS));
        if !present {
            return Ok(());
        }
        let encoded = rustfs_utils::http::get_consistent_str(&self.metadata, SUFFIX_PART_CHECKSUMS).ok_or(Error::FileCorrupt)?;
        let persisted = serde_json::from_str::<Vec<(usize, UniquePartChecksums)>>(encoded).map_err(|_| Error::FileCorrupt)?;
        let mut part_indices = HashMap::with_capacity(self.parts.len());
        for (index, part) in self.parts.iter().enumerate() {
            if part_indices.insert(part.number, index).is_some() {
                return Err(Error::FileCorrupt);
            }
        }
        for (part_number, UniquePartChecksums(checksums)) in persisted {
            let index = part_indices.remove(&part_number).ok_or(Error::FileCorrupt)?;
            let part = self.parts.get_mut(index).ok_or(Error::FileCorrupt)?;
            part.checksums = Some(checksums);
        }
        Ok(())
    }
}

fn apply_transition_version_state(meta_sys: &mut HashMap<String, Vec<u8>>, state: TransitionVersionState, has_state_key: bool) {
    if state == TransitionVersionState::Unknown && !has_state_key {
        remove_bytes(meta_sys, SUFFIX_TRANSITIONED_VERSION_STATE);
    } else {
        insert_bytes(meta_sys, SUFFIX_TRANSITIONED_VERSION_STATE, state.as_str().as_bytes().to_vec());
    }
}

fn set_transition_version_state(
    meta_sys: &mut HashMap<String, Vec<u8>>,
    state: TransitionVersionState,
    source_metadata: &HashMap<String, String>,
) {
    let has_state_key = rustfs_utils::http::metadata_compat::contains_key_str(source_metadata, SUFFIX_TRANSITIONED_VERSION_STATE);
    apply_transition_version_state(meta_sys, state, has_state_key);
}

fn transitioned_version_bytes(version: Option<impl Into<Vec<u8>>>, version_id: Option<Uuid>) -> Option<Vec<u8>> {
    version
        .map(Into::into)
        .or_else(|| version_id.map(|id| id.as_bytes().to_vec()))
}

fn parse_legacy_erasure_algo(value: &str) -> ErasureAlgo {
    match value {
        "ReedSolomon" => ErasureAlgo::ReedSolomon,
        _ => ErasureAlgo::Invalid,
    }
}

fn parse_legacy_checksum_algo(value: &str) -> ChecksumAlgo {
    match value {
        "HighwayHash" => ChecksumAlgo::HighwayHash,
        _ => ChecksumAlgo::Invalid,
    }
}

#[derive(Debug, Deserialize)]
enum LegacyMetaV2VersionType {
    #[serde(rename = "Object")]
    Object,
    #[serde(rename = "Delete")]
    Delete,
    #[serde(rename = "DeleteMarker")]
    DeleteMarker,
}

#[derive(Debug, Deserialize)]
struct LegacyMetaV2Version {
    version_type: LegacyMetaV2VersionType,
    object: Option<LegacyMetaV2Object>,
    delete_marker: Option<LegacyMetaV2DeleteMarker>,
    write_version: u64,
}

#[derive(Debug, Deserialize)]
struct LegacyMetaV2Object {
    #[serde(default, deserialize_with = "deserialize_legacy_uuid_bytes")]
    version_id: Vec<u8>,
    #[serde(default, deserialize_with = "deserialize_legacy_uuid_bytes")]
    data_dir: Vec<u8>,
    erasure_algorithm: String,
    erasure_m: usize,
    erasure_n: usize,
    erasure_block_size: usize,
    erasure_index: usize,
    erasure_dist: Vec<u8>,
    bitrot_checksum_algo: String,
    part_numbers: Vec<usize>,
    part_etags: Vec<String>,
    part_sizes: Vec<usize>,
    part_actual_sizes: Vec<i64>,
    part_indices: Vec<Vec<u8>>,
    size: i64,
    mod_time: Option<OffsetDateTime>,
    meta_sys: HashMap<String, Vec<u8>>,
    meta_user: HashMap<String, String>,
}

#[derive(Debug, Deserialize)]
struct LegacyMetaV2DeleteMarker {
    #[serde(default, deserialize_with = "deserialize_legacy_uuid_bytes")]
    version_id: Vec<u8>,
    mod_time: Option<OffsetDateTime>,
    meta_sys: HashMap<String, Vec<u8>>,
}

#[derive(Serialize, Deserialize, Debug, Default, PartialEq, Clone, Eq, PartialOrd, Ord)]
pub struct FileMetaShallowVersion {
    pub header: FileMetaVersionHeader,
    pub meta: Vec<u8>, // FileMetaVersion.marshal_msg
}

impl FileMetaShallowVersion {
    /// Parse version meta with legacy format compatibility.
    /// Use this instead of `FileMetaVersion::default()` + `unmarshal_msg()` to handle old-version xl.meta.
    pub fn parse_version_meta(&self) -> Result<FileMetaVersion> {
        FileMetaVersion::try_from(self.meta.as_slice())
    }

    pub fn into_fileinfo(&self, volume: &str, path: &str, all_parts: bool) -> Result<FileInfo> {
        FileMetaVersion::decode_fileinfo_from_slice(self.meta.as_slice(), volume, path, all_parts, true)
    }
}

impl TryFrom<FileMetaVersion> for FileMetaShallowVersion {
    type Error = Error;

    fn try_from(value: FileMetaVersion) -> std::result::Result<Self, Self::Error> {
        let header = value.header();
        let meta = value.marshal_msg()?;
        Ok(Self { meta, header })
    }
}

#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq)]
pub struct FileMetaVersion {
    #[serde(rename = "Type")]
    pub version_type: VersionType,
    #[serde(rename = "V1Obj")]
    pub legacy_object: Option<MetaObjectV1>,
    #[serde(rename = "V2Obj")]
    pub object: Option<MetaObject>,
    #[serde(rename = "DelObj")]
    pub delete_marker: Option<MetaDeleteMarker>,
    #[serde(rename = "v")]
    pub write_version: u64, // rustfs version
    /// True when parsed via rmp_serde fallback (legacy format). Used for checksum algorithm selection.
    #[serde(skip)]
    pub uses_legacy_checksum: bool,
}

#[cfg(test)]
thread_local! {
    pub(super) static V2_OBJECT_SCAN_COUNT: std::cell::Cell<usize> = const { std::cell::Cell::new(0) };
}

#[derive(Clone, Copy)]
pub(super) struct V2ObjectSliceSummary {
    pub version_id: Option<Uuid>,
    pub data_dir: Option<Uuid>,
    pub physical_data_dir: Option<Uuid>,
    pub transition_complete: bool,
    pub has_reconciled_transition: bool,
}

impl FileMetaVersion {
    /// Fast borrowed scanner for `V2Obj` slices. Returning `Ok` guarantees
    /// `FileMetaVersion::try_from` would succeed with the identical summary fields;
    /// any non-`V2Obj` or invalid input returns `Err` so callers fall back to `try_from`.
    pub(super) fn inspect_v2_object_slice(buf: &[u8]) -> Result<V2ObjectSliceSummary> {
        #[cfg(test)]
        V2_OBJECT_SCAN_COUNT.with(|count| count.set(count.get() + 1));
        #[derive(Default)]
        struct RawV2Scan<'a> {
            has_object: bool,
            version_id: Option<Uuid>,
            data_dir: Option<Uuid>,
            erasure_algorithm: ErasureAlgo,
            bitrot_checksum_algo: ChecksumAlgo,
            has_mod_time: bool,
            has_inline_data: bool,
            has_transition_dest_id: bool,
            has_transition_ver_state: bool,
            rustfs_transition_status: Option<&'a [u8]>,
            minio_transition_status: Option<&'a [u8]>,
            // Mirrors get_consistent_bytes: every copyback alias must agree
            // and be non-empty, otherwise the marker counts as absent.
            restore_copyback: Option<&'a [u8]>,
            restore_copyback_conflict: bool,
            restore_hdr: Option<&'a str>,
        }

        let mut cur = std::io::Cursor::new(buf);
        let mut fields = rmp::decode::read_map_len(&mut cur)?;
        let mut version_type = VersionType::Invalid;
        let mut s = RawV2Scan::default();

        while fields > 0 {
            fields -= 1;
            match read_str_bytes_slice(&mut cur)? {
                b"Type" => version_type = VersionType::from_u8(rmp::decode::read_int::<i64, _>(&mut cur)? as u8),
                b"V2Obj" => {
                    let Some(mut obj_fields) = read_nil_or_submap_len(&mut cur)? else {
                        s.has_object = false;
                        continue;
                    };
                    s = RawV2Scan {
                        has_object: true,
                        ..Default::default()
                    };

                    while obj_fields > 0 {
                        obj_fields -= 1;
                        match read_str_bytes_slice(&mut cur)? {
                            b"ID" => s.version_id = read_opt_uuid_slice(&mut cur)?,
                            b"DDir" => s.data_dir = read_opt_uuid_slice(&mut cur)?,
                            b"EcAlgo" => {
                                s.erasure_algorithm = ErasureAlgo::from_u8(rmp::decode::read_int::<i64, _>(&mut cur)? as u8)
                            }
                            b"EcM" | b"EcN" | b"EcBSize" | b"EcIndex" | b"Size" => {
                                let _: i64 = rmp::decode::read_int(&mut cur)?;
                            }
                            b"EcDist" | b"PartNums" | b"PartSizes" => {
                                for _ in 0..rmp::decode::read_array_len(&mut cur)? {
                                    let _: i64 = rmp::decode::read_int(&mut cur)?;
                                }
                            }
                            b"CSumAlgo" => {
                                s.bitrot_checksum_algo = ChecksumAlgo::from_u8(rmp::decode::read_int::<i64, _>(&mut cur)? as u8)
                            }
                            b"PartETags" => {
                                for _ in 0..read_nil_or_array_len(&mut cur)?.unwrap_or(0) {
                                    let _ = read_str_slice(&mut cur)?;
                                }
                            }
                            b"PartASizes" => {
                                for _ in 0..read_nil_or_array_len(&mut cur)?.unwrap_or(0) {
                                    let _: i64 = rmp::decode::read_int(&mut cur)?;
                                }
                            }
                            b"PartIdx" => {
                                for _ in 0..rmp::decode::read_array_len(&mut cur)? {
                                    let _ = read_bin_slice(&mut cur)?;
                                }
                            }
                            b"MTime" => {
                                let nanos: i64 = rmp::decode::read_int(&mut cur)?;
                                // Signed 64-bit nanoseconds span 1677–2262. Only the epoch decodes as absent.
                                s.has_mod_time = nanos != 0;
                            }
                            b"MetaSys" => {
                                (
                                    s.has_inline_data,
                                    s.has_transition_dest_id,
                                    s.has_transition_ver_state,
                                    s.rustfs_transition_status,
                                    s.minio_transition_status,
                                    s.restore_copyback,
                                    s.restore_copyback_conflict,
                                ) = (false, false, false, None, None, None, false);
                                for _ in 0..read_nil_or_map_len(&mut cur)?.unwrap_or(0) {
                                    let k = read_str_bytes_slice(&mut cur)?;
                                    let v = read_bin_slice(&mut cur)?;
                                    match k {
                                        b"x-rustfs-internal-inline-data" | b"x-minio-internal-inline-data" => {
                                            s.has_inline_data = true;
                                        }
                                        b"x-rustfs-internal-transition-status" => s.rustfs_transition_status = Some(v),
                                        b"x-minio-internal-transition-status" => s.minio_transition_status = Some(v),
                                        b"x-rustfs-internal-transition-tier-destination-id"
                                        | b"x-minio-internal-transition-tier-destination-id" => {
                                            s.has_transition_dest_id = true;
                                        }
                                        b"x-rustfs-internal-transitioned-version-state"
                                        | b"x-minio-internal-transitioned-version-state" => {
                                            s.has_transition_ver_state = true;
                                        }
                                        other => {
                                            let key = std::str::from_utf8(other).map_err(|e| Error::FromUtf8(e.to_string()))?;
                                            if strip_internal_prefix_preserving_case(key)
                                                .is_some_and(|suffix| suffix.eq_ignore_ascii_case(SUFFIX_RESTORE_COPYBACK))
                                            {
                                                if v.is_empty() || s.restore_copyback.is_some_and(|seen| seen != v) {
                                                    s.restore_copyback_conflict = true;
                                                }
                                                s.restore_copyback = Some(v);
                                            }
                                        }
                                    }
                                }
                            }
                            b"MetaUsr" => {
                                s.restore_hdr = None;
                                for _ in 0..read_nil_or_map_len(&mut cur)?.unwrap_or(0) {
                                    let k = read_str_bytes_slice(&mut cur)?;
                                    let v = read_str_slice(&mut cur)?;
                                    if k == metadata_keys::RESTORE.as_bytes() {
                                        s.restore_hdr = Some(v);
                                    } else {
                                        std::str::from_utf8(k).map_err(|e| Error::FromUtf8(e.to_string()))?;
                                    }
                                }
                            }
                            other => {
                                std::str::from_utf8(other).map_err(|e| Error::FromUtf8(e.to_string()))?;
                                skip_msgp_value(&mut cur)?;
                            }
                        }
                    }
                }
                b"V1Obj" | b"DelObj" => return Err(Error::other("non-V2Obj uses full decoder")),
                b"v" => {
                    if rmp::decode::read_int::<i64, _>(&mut cur)? < 0 {
                        return Err(Error::other("negative write_version not supported"));
                    }
                }
                other => {
                    std::str::from_utf8(other).map_err(|e| Error::FromUtf8(e.to_string()))?;
                    skip_msgp_value(&mut cur)?;
                }
            }
        }

        if version_type != VersionType::Object
            || !s.has_object
            || !s.erasure_algorithm.valid()
            || !s.bitrot_checksum_algo.valid()
            || !s.has_mod_time
        {
            return Err(Error::other("non-valid V2Obj uses full decoder"));
        }

        let transition_complete =
            s.rustfs_transition_status.or(s.minio_transition_status) == Some(TRANSITION_COMPLETE.as_bytes());
        let restore_copyback_pending =
            !s.restore_copyback_conflict && s.restore_copyback == Some(RESTORE_COPYBACK_PROTOCOL_V1.as_bytes());
        let physical_data_dir = if s.has_inline_data
            || (transition_complete
                && !restore_copyback_pending
                && !s.restore_hdr.is_some_and(|hdr| {
                    crate::parse_restore_obj_status(hdr).is_ok_and(|st| crate::fileinfo::RestoreStatusOps::on_disk(&st))
                })) {
            None
        } else {
            s.data_dir
        };

        Ok(V2ObjectSliceSummary {
            version_id: s.version_id,
            data_dir: s.data_dir,
            physical_data_dir,
            transition_complete,
            has_reconciled_transition: s.has_transition_dest_id && s.has_transition_ver_state,
        })
    }

    pub fn valid(&self) -> bool {
        if !self.version_type.valid() {
            return false;
        }

        match self.version_type {
            VersionType::Object => self
                .object
                .as_ref()
                .map(|v| {
                    v.erasure_algorithm.valid()
                        && v.bitrot_checksum_algo.valid()
                        && v.mod_time.is_some_and(|time| {
                            let nanos = time.unix_timestamp_nanos();
                            nanos != 0 && i64::try_from(nanos).is_ok()
                        })
                })
                .unwrap_or_default(),
            VersionType::Legacy => self.legacy_object.as_ref().map(MetaObjectV1::valid).unwrap_or_default(),
            VersionType::Delete => self
                .delete_marker
                .as_ref()
                .map(|v| {
                    v.mod_time.is_some_and(|time| {
                        time > OffsetDateTime::UNIX_EPOCH && i64::try_from(time.unix_timestamp_nanos()).is_ok()
                    })
                })
                .unwrap_or_default(),
            _ => false,
        }
    }

    pub fn get_data_dir(&self) -> Option<Uuid> {
        if self.valid() {
            {
                if self.version_type == VersionType::Object {
                    self.object.as_ref().map(|v| v.data_dir).unwrap_or_default()
                } else {
                    None
                }
            }
        } else {
            Default::default()
        }
    }

    pub fn get_version_id(&self) -> Option<Uuid> {
        match self.version_type {
            VersionType::Object => self.object.as_ref().map(|v| v.version_id).unwrap_or_default(),
            VersionType::Delete => self.delete_marker.as_ref().map(|v| v.version_id).unwrap_or_default(),
            VersionType::Legacy => self.legacy_object.as_ref().and_then(MetaObjectV1::version_id),
            VersionType::Invalid => None,
        }
    }

    pub fn get_mod_time(&self) -> Option<OffsetDateTime> {
        match self.version_type {
            VersionType::Object => self.object.as_ref().map(|v| v.mod_time).unwrap_or_default(),
            VersionType::Delete => self.delete_marker.as_ref().map(|v| v.mod_time).unwrap_or_default(),
            VersionType::Legacy => self.legacy_object.as_ref().and_then(|v| v.stat.mod_time),
            VersionType::Invalid => None,
        }
    }

    fn decode_data_dir_from_v2_object(buf: &[u8]) -> Result<Option<Uuid>> {
        Ok(Self::inspect_v2_object_slice(buf)?.data_dir)
    }

    // decode_data_dir_from_meta reads data_dir from meta TODO: directly parse only data_dir from meta buf, msg.skip
    pub fn decode_data_dir_from_meta(buf: &[u8]) -> Result<Option<Uuid>> {
        if let Ok(data_dir) = Self::decode_data_dir_from_v2_object(buf) {
            return Ok(data_dir);
        }
        Ok(Self::try_from(buf)?.get_data_dir())
    }

    pub fn decode_from<R: std::io::Read>(&mut self, rd: &mut R) -> Result<()> {
        let mut fields = rmp::decode::read_map_len(rd)?;
        *self = FileMetaVersion::default();
        let mut inline_key = [0u8; MSGP_OBJECT_KEY_STACK_CAP];
        let mut heap_key = Vec::new();

        while fields > 0 {
            fields -= 1;

            let key = read_small_str(rd, &mut inline_key, &mut heap_key)?;

            match key {
                "Type" => {
                    let v: i64 = rmp::decode::read_int(rd)?;
                    self.version_type = VersionType::from_u8(v as u8);
                }
                "V1Obj" => {
                    if let Some(obj_fields) = read_nil_or_submap_len(rd)? {
                        let mut obj = MetaObjectV1::default();
                        obj.decode_fields(rd, obj_fields)?;
                        self.legacy_object = Some(obj);
                    } else {
                        self.legacy_object = None;
                    }
                }
                "V2Obj" => {
                    if let Some(obj_fields) = read_nil_or_submap_len(rd)? {
                        let mut obj = MetaObject::default();
                        obj.decode_fields(rd, obj_fields)?;
                        self.object = Some(obj);
                    } else {
                        self.object = None;
                    }
                }
                "DelObj" => {
                    if let Some(dm_fields) = read_nil_or_submap_len(rd)? {
                        let mut dm = MetaDeleteMarker::default();
                        dm.decode_fields(rd, dm_fields)?;
                        self.delete_marker = Some(dm);
                    } else {
                        self.delete_marker = None;
                    }
                }
                "v" => {
                    let v: i64 = rmp::decode::read_int(rd)?;
                    if v < 0 {
                        return Err(Error::other("negative write_version not supported"));
                    }
                    self.write_version = v as u64;
                }
                other => {
                    tracing::debug!(field = %other, "decode_from: skipping unknown field");
                    skip_msgp_value(rd)?;
                }
            }
        }

        Ok(())
    }

    pub fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        // Variable map size: omit V1Obj/V2Obj/DelObj when None
        let mut map_len: u32 = 2; // "Type" + "v"
        if self.legacy_object.is_some() {
            map_len += 1;
        }
        if self.object.is_some() {
            map_len += 1;
        }
        if self.delete_marker.is_some() {
            map_len += 1;
        }

        rmp::encode::write_map_len(wr, map_len)?;

        // Type
        rmp::encode::write_str(wr, "Type")?;
        rmp::encode::write_uint(wr, self.version_type.to_u8() as u64)?;

        // V1Obj — legacy body must round-trip; dropping it silently corrupted
        // Legacy versions on re-encode (backlog#799 B18).
        if let Some(ref legacy) = self.legacy_object {
            rmp::encode::write_str(wr, "V1Obj")?;
            legacy.encode_to(wr)?;
        }

        // V2Obj
        if let Some(ref obj) = self.object {
            rmp::encode::write_str(wr, "V2Obj")?;
            obj.encode_to(wr)?;
        }

        // DelObj
        if let Some(ref dm) = self.delete_marker {
            rmp::encode::write_str(wr, "DelObj")?;
            dm.encode_to(wr)?;
        }

        // v
        rmp::encode::write_str(wr, "v")?;
        rmp::encode::write_uint(wr, self.write_version)?;

        Ok(())
    }

    pub fn unmarshal_msg(&mut self, buf: &[u8]) -> Result<u64> {
        let mut cur = std::io::Cursor::new(buf);
        self.decode_from(&mut cur)?;
        Ok(cur.position())
    }

    pub fn marshal_msg(&self) -> Result<Vec<u8>> {
        let cap = match self.object.as_ref() {
            Some(obj) => 16 + obj.estimated_encoded_len(),
            None => 256,
        };
        let mut wr = Vec::with_capacity(cap);
        self.encode_to(&mut wr)?;
        Ok(wr)
    }

    pub fn free_version(&self) -> bool {
        self.version_type == VersionType::Delete && self.delete_marker.as_ref().map(|m| m.free_version()).unwrap_or_default()
    }

    pub fn header(&self) -> FileMetaVersionHeader {
        FileMetaVersionHeader::from(self)
    }

    pub fn into_fileinfo(&self, volume: &str, path: &str, all_parts: bool) -> Result<FileInfo> {
        self.to_fileinfo_with_part_checksums(volume, path, all_parts, true)
    }

    pub(super) fn decode_fileinfo_from_slice(
        value: &[u8],
        volume: &str,
        path: &str,
        all_parts: bool,
        include_part_checksums: bool,
    ) -> Result<FileInfo> {
        if all_parts && let Ok(mut borrowed) = BorrowedMetaObject::decode_version_slice(value) {
            return borrowed.take_fileinfo_with_part_checksums(volume, path, include_part_checksums);
        }

        FileMetaVersion::try_from(value)
            .and_then(|v| v.into_fileinfo_with_part_checksums(volume, path, all_parts, include_part_checksums))
    }

    pub(super) fn into_fileinfo_with_part_checksums(
        self,
        volume: &str,
        path: &str,
        all_parts: bool,
        include_part_checksums: bool,
    ) -> Result<FileInfo> {
        if self.version_type == VersionType::Object {
            let mut fi = self.object.unwrap_or_default().into_fileinfo_with_part_checksums(
                volume,
                path,
                all_parts,
                include_part_checksums,
            )?;
            fi.uses_legacy_checksum = self.uses_legacy_checksum;
            return Ok(fi);
        }
        self.to_fileinfo_with_part_checksums(volume, path, all_parts, include_part_checksums)
    }

    pub(super) fn to_fileinfo_with_part_checksums(
        &self,
        volume: &str,
        path: &str,
        all_parts: bool,
        include_part_checksums: bool,
    ) -> Result<FileInfo> {
        let mut fi = match self.version_type {
            VersionType::Invalid | VersionType::Legacy => {
                if let Some(ref legacy) = self.legacy_object {
                    legacy.to_fileinfo(volume, path)
                } else {
                    FileInfo {
                        name: path.to_string(),
                        volume: volume.to_string(),
                        ..Default::default()
                    }
                }
            }
            VersionType::Object => {
                let default_object = MetaObject::default();
                self.object
                    .as_ref()
                    .unwrap_or(&default_object)
                    .to_fileinfo_with_part_checksums(volume, path, all_parts, include_part_checksums)?
            }
            VersionType::Delete => {
                let default_marker = MetaDeleteMarker::default();
                self.delete_marker
                    .as_ref()
                    .unwrap_or(&default_marker)
                    .into_fileinfo(volume, path, all_parts)?
            }
        };
        fi.uses_legacy_checksum = self.uses_legacy_checksum;
        Ok(fi)
    }

    /// Support for Legacy version type
    pub fn is_legacy(&self) -> bool {
        self.version_type == VersionType::Legacy
    }

    /// Compute the header signature for this version.
    ///
    /// The signature must be identical across all disks that hold the same
    /// logical version, yet differ whenever any body field differs (tags,
    /// user/system metadata, parts, size, ...). Otherwise a partial-write
    /// divergence (e.g. `PutObjectTagging` reaching only some disks) shares the
    /// same `version_id`+`mod_time` and becomes undetectable / unhealable — the
    /// bug tracked in backlog#861 (B12), where this was hardcoded to `[0;4]`.
    ///
    /// Per-disk-varying fields (`erasure_index`) are excluded so identical
    /// content never falsely diverges. Semantics follow MinIO's
    /// `xlMetaV2Version.getSignature`.
    pub fn get_signature(&self) -> [u8; 4] {
        match self.version_type {
            VersionType::Object => self.object.as_ref().map(MetaObject::get_signature).unwrap_or(SIGNATURE_ERR),
            VersionType::Delete => self
                .delete_marker
                .as_ref()
                .map(MetaDeleteMarker::get_signature)
                .unwrap_or(SIGNATURE_ERR),
            VersionType::Legacy => self
                .legacy_object
                .as_ref()
                .map(MetaObjectV1::get_signature)
                .unwrap_or(SIGNATURE_ERR),
            _ => SIGNATURE_ERR,
        }
    }

    /// Check if this version uses data directory
    pub fn uses_data_dir(&self) -> bool {
        match self.version_type {
            VersionType::Object => self.object.as_ref().map(|obj| obj.uses_data_dir()).unwrap_or(false),
            VersionType::Legacy => false,
            _ => false,
        }
    }

    /// Check if this version uses inline data
    pub fn uses_inline_data(&self) -> bool {
        match self.version_type {
            VersionType::Object => self.object.as_ref().map(|obj| obj.inlinedata()).unwrap_or(false),
            VersionType::Legacy => false,
            _ => false,
        }
    }
}

const BORROWED_META_SYS_INLINE_CAP: usize = 16;

struct BorrowedMetaObject<'a> {
    version_id: Option<Uuid>,
    data_dir: Option<Uuid>,
    erasure_algorithm: ErasureAlgo,
    erasure_m: usize,
    erasure_n: usize,
    erasure_block_size: usize,
    erasure_index: usize,
    erasure_dist: Vec<usize>,
    bitrot_checksum_algo: ChecksumAlgo,
    parts: Vec<ObjectPartInfo>,
    part_mask: u8,
    size: i64,
    mod_time: Option<OffsetDateTime>,
    meta_sys_inline: [(&'a str, &'a [u8]); BORROWED_META_SYS_INLINE_CAP],
    meta_sys_len: usize,
    meta_sys_overflow: Vec<(&'a str, &'a [u8])>,
    meta_user: HashMap<String, String>,
    user_has_internal: bool,
}

impl Default for BorrowedMetaObject<'_> {
    #[inline]
    fn default() -> Self {
        Self {
            version_id: None,
            data_dir: None,
            erasure_algorithm: ErasureAlgo::default(),
            erasure_m: 0,
            erasure_n: 0,
            erasure_block_size: 0,
            erasure_index: 0,
            erasure_dist: Vec::new(),
            bitrot_checksum_algo: ChecksumAlgo::default(),
            parts: Vec::new(),
            part_mask: 0,
            size: 0,
            mod_time: None,
            meta_sys_inline: [("", &[]); BORROWED_META_SYS_INLINE_CAP],
            meta_sys_len: 0,
            meta_sys_overflow: Vec::new(),
            meta_user: HashMap::new(),
            user_has_internal: false,
        }
    }
}

fn read_opt_uuid_slice(cur: &mut std::io::Cursor<&[u8]>) -> Result<Option<Uuid>> {
    let bin_len = rmp::decode::read_bin_len(cur)? as usize;
    if bin_len != 16 {
        return Err(Error::other(format!("DDir must be 16 bytes, got {bin_len}")));
    }
    let id = Uuid::from_slice(read_slice(cur, 16)?).map_err(Error::from)?;
    Ok((!id.is_nil()).then_some(id))
}

impl<'a> BorrowedMetaObject<'a> {
    const PART_NUMS: u8 = 1 << 0;
    const PART_ETAGS: u8 = 1 << 1;
    const PART_SIZES: u8 = 1 << 2;
    const PART_ASIZES: u8 = 1 << 3;
    const PART_IDX: u8 = 1 << 4;

    #[inline]
    fn meta_sys_slice(&self) -> &[(&'a str, &'a [u8])] {
        if self.meta_sys_overflow.is_empty() {
            &self.meta_sys_inline[..self.meta_sys_len]
        } else {
            &self.meta_sys_overflow
        }
    }

    fn mark_part_field(&mut self, bit: u8) -> Result<()> {
        if self.part_mask & bit != 0 || (bit != Self::PART_NUMS && self.part_mask & Self::PART_NUMS == 0) {
            return Err(Error::other("out-of-order or duplicate part field"));
        }
        self.part_mask |= bit;
        Ok(())
    }

    fn decode_version_slice(buf: &'a [u8]) -> Result<Self> {
        let mut cur = std::io::Cursor::new(buf);
        let mut fields = rmp::decode::read_map_len(&mut cur)?;
        let mut version_type = VersionType::Invalid;
        let mut out: Option<Self> = None;

        while fields > 0 {
            fields -= 1;
            match read_str_bytes_slice(&mut cur)? {
                b"Type" => version_type = VersionType::from_u8(rmp::decode::read_int::<i64, _>(&mut cur)? as u8),
                b"V2Obj" => {
                    if let Some(obj_fields) = read_nil_or_submap_len(&mut cur)? {
                        let obj = out.insert(Self::default());
                        obj.decode_fields(&mut cur, obj_fields)?;
                    } else {
                        out = None;
                    }
                }
                b"V1Obj" | b"DelObj" => return Err(Error::other("non-V2Obj uses full decoder")),
                b"v" => {
                    if rmp::decode::read_int::<i64, _>(&mut cur)? < 0 {
                        return Err(Error::other("negative write_version not supported"));
                    }
                }
                other => {
                    std::str::from_utf8(other).map_err(|e| Error::FromUtf8(e.to_string()))?;
                    skip_msgp_value(&mut cur)?;
                }
            }
        }

        let Some(out) = out else {
            return Err(Error::other("non-valid V2Obj uses full decoder"));
        };
        let parts_valid = out.parts.is_empty()
            || (out.part_mask & (Self::PART_SIZES | Self::PART_ASIZES)) == (Self::PART_SIZES | Self::PART_ASIZES);
        if version_type == VersionType::Object
            && parts_valid
            && out.erasure_algorithm.valid()
            && out.bitrot_checksum_algo.valid()
            && out.mod_time.is_some()
        {
            Ok(out)
        } else {
            Err(Error::other("non-valid V2Obj uses full decoder"))
        }
    }

    fn decode_fields(&mut self, cur: &mut std::io::Cursor<&'a [u8]>, mut fields: usize) -> Result<()> {
        while fields > 0 {
            fields -= 1;
            match read_str_bytes_slice(cur)? {
                b"ID" => self.version_id = read_opt_uuid_slice(cur)?,
                b"DDir" => self.data_dir = read_opt_uuid_slice(cur)?,
                b"EcAlgo" => self.erasure_algorithm = ErasureAlgo::from_u8(rmp::decode::read_int::<i64, _>(cur)? as u8),
                b"EcM" => self.erasure_m = rmp::decode::read_int::<i64, _>(cur)? as usize,
                b"EcN" => self.erasure_n = rmp::decode::read_int::<i64, _>(cur)? as usize,
                b"EcBSize" => self.erasure_block_size = rmp::decode::read_int::<i64, _>(cur)? as usize,
                b"EcIndex" => self.erasure_index = rmp::decode::read_int::<i64, _>(cur)? as usize,
                b"EcDist" => {
                    let len = rmp::decode::read_array_len(cur)? as usize;
                    self.erasure_dist.clear();
                    self.erasure_dist.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        self.erasure_dist
                            .push(usize::from(rmp::decode::read_int::<i64, _>(cur)? as u8));
                    }
                }
                b"CSumAlgo" => self.bitrot_checksum_algo = ChecksumAlgo::from_u8(rmp::decode::read_int::<i64, _>(cur)? as u8),
                b"PartNums" => {
                    self.mark_part_field(Self::PART_NUMS)?;
                    let len = rmp::decode::read_array_len(cur)? as usize;
                    self.parts.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        self.parts.push(ObjectPartInfo {
                            etag: String::new(),
                            number: rmp::decode::read_int::<i64, _>(cur)? as usize,
                            size: 0,
                            actual_size: 0,
                            mod_time: None,
                            index: None,
                            checksums: None,
                            error: None,
                            integrity: None,
                            encrypted_etag: false,
                        });
                    }
                }
                b"PartETags" => {
                    self.mark_part_field(Self::PART_ETAGS)?;
                    if let Some(len) = read_nil_or_array_len(cur)?
                        && len != 0
                    {
                        if len != self.parts.len() {
                            return Err(Error::other("PartETags length mismatch"));
                        }
                        for part in &mut self.parts {
                            part.etag = read_str_slice(cur)?.to_owned();
                        }
                    }
                }
                b"PartSizes" => {
                    self.mark_part_field(Self::PART_SIZES)?;
                    if rmp::decode::read_array_len(cur)? as usize != self.parts.len() {
                        return Err(Error::other("PartSizes length mismatch"));
                    }
                    for part in &mut self.parts {
                        part.size = rmp::decode::read_int::<i64, _>(cur)? as usize;
                    }
                }
                b"PartASizes" => {
                    self.mark_part_field(Self::PART_ASIZES)?;
                    if read_nil_or_array_len(cur)?.unwrap_or(0) != self.parts.len() {
                        return Err(Error::other("PartASizes length mismatch"));
                    }
                    for part in &mut self.parts {
                        part.actual_size = rmp::decode::read_int(cur)?;
                    }
                }
                b"PartIdx" => {
                    self.mark_part_field(Self::PART_IDX)?;
                    let len = rmp::decode::read_array_len(cur)? as usize;
                    if len != 0 {
                        if len != self.parts.len() {
                            return Err(Error::other("PartIdx length mismatch"));
                        }
                        for part in &mut self.parts {
                            let b = read_bin_slice(cur)?;
                            if !b.is_empty() {
                                part.index = Some(Bytes::copy_from_slice(b));
                            }
                        }
                    }
                }
                b"Size" => self.size = rmp::decode::read_int(cur)?,
                b"MTime" => {
                    let nanos: i64 = rmp::decode::read_int(cur)?;
                    let time = OffsetDateTime::from_unix_timestamp_nanos(nanos as i128)?;
                    self.mod_time = (time != OffsetDateTime::UNIX_EPOCH).then_some(time);
                }
                b"MetaSys" => {
                    self.meta_sys_len = 0;
                    self.meta_sys_overflow.clear();
                    let Some(len) = read_nil_or_map_len(cur)? else {
                        continue;
                    };
                    if len > 64 {
                        return Err(Error::other("large MetaSys uses HashMap decoder"));
                    }
                    let use_overflow = len > BORROWED_META_SYS_INLINE_CAP;
                    if use_overflow {
                        self.meta_sys_overflow.reserve(len);
                    }
                    for _ in 0..len {
                        let k = read_str_slice(cur)?;
                        let v = read_bin_slice(cur)?;
                        let active = if use_overflow {
                            self.meta_sys_overflow.as_mut_slice()
                        } else {
                            &mut self.meta_sys_inline[..self.meta_sys_len]
                        };
                        if let Some((_, existing_v)) = active.iter_mut().find(|(ek, _)| *ek == k) {
                            *existing_v = v;
                        } else if use_overflow {
                            self.meta_sys_overflow.push((k, v));
                        } else {
                            self.meta_sys_inline[self.meta_sys_len] = (k, v);
                            self.meta_sys_len += 1;
                        }
                    }
                }
                b"MetaUsr" => {
                    let Some(len) = read_nil_or_map_len(cur)? else {
                        self.meta_user.clear();
                        self.user_has_internal = false;
                        continue;
                    };
                    self.meta_user.clear();
                    self.user_has_internal = false;
                    let mut saw_non_standard_storage_class = false;
                    self.meta_user
                        .reserve(prealloc_hint(len.saturating_add(self.meta_sys_slice().len())));
                    for _ in 0..len {
                        let k = read_str_slice(cur)?;
                        let v = read_str_slice(cur)?;
                        if k == AMZ_META_UNENCRYPTED_CONTENT_LENGTH || k == AMZ_META_UNENCRYPTED_CONTENT_MD5 {
                            continue;
                        }
                        if k == metadata_keys::STORAGE_CLASS {
                            if v == "STANDARD" {
                                if saw_non_standard_storage_class {
                                    self.meta_user.remove(metadata_keys::STORAGE_CLASS);
                                    saw_non_standard_storage_class = false;
                                }
                                continue;
                            }
                            saw_non_standard_storage_class = true;
                        }
                        if !self.user_has_internal && is_internal_key(k) {
                            self.user_has_internal = true;
                        }
                        self.meta_user.insert(k.to_owned(), v.to_owned());
                    }
                }
                other => {
                    std::str::from_utf8(other).map_err(|e| Error::FromUtf8(e.to_string()))?;
                    skip_msgp_value(cur)?;
                }
            }
        }
        Ok(())
    }

    fn take_fileinfo_with_part_checksums(&mut self, volume: &str, path: &str, include_part_checksums: bool) -> Result<FileInfo> {
        let erasure = ErasureInfo {
            algorithm: self.erasure_algorithm.as_str().to_owned(),
            data_blocks: self.erasure_m,
            parity_blocks: self.erasure_n,
            block_size: self.erasure_block_size,
            index: self.erasure_index,
            distribution: std::mem::take(&mut self.erasure_dist),
            checksums: Vec::new(),
        };
        let parts_len = self.parts.len();
        let parts = std::mem::take(&mut self.parts);
        let meta_user = std::mem::take(&mut self.meta_user);
        let meta_sys = self.meta_sys_slice();
        MetaObject::finish_fileinfo_from_meta_sys(
            volume,
            path,
            self.version_id.filter(|&vid| !vid.is_nil()),
            self.data_dir,
            self.mod_time,
            self.size,
            erasure,
            parts,
            parts_len,
            parts_len,
            |i, parts| (parts[i].number, parts[i].size),
            meta_user,
            self.user_has_internal,
            MetaSysSource::Borrowed(meta_sys),
            true,
            include_part_checksums,
        )
    }
}

enum MetaSysSource<'a> {
    Borrowed(&'a [(&'a str, &'a [u8])]),
    Owned(HashMap<String, Vec<u8>>),
}

enum MetaSysPair<'a> {
    Borrowed(&'a str, &'a [u8]),
    Owned(String, Vec<u8>),
}

impl MetaSysPair<'_> {
    #[inline]
    fn as_parts(&self) -> (&str, &[u8]) {
        match self {
            Self::Borrowed(k, v) => (k, v),
            Self::Owned(k, v) => (k.as_str(), v.as_slice()),
        }
    }

    #[inline]
    fn into_key(self) -> String {
        match self {
            Self::Borrowed(k, _) => k.to_owned(),
            Self::Owned(k, _) => k,
        }
    }

    #[inline]
    fn into_string_pair(self) -> (String, String) {
        match self {
            Self::Borrowed(k, v) => (k.to_owned(), std::str::from_utf8(v).map(str::to_owned).unwrap_or_default()),
            Self::Owned(k, v) => (k, String::from_utf8(v).unwrap_or_default()),
        }
    }
}

impl TryFrom<&[u8]> for FileMetaVersion {
    type Error = Error;

    fn try_from(value: &[u8]) -> std::result::Result<Self, Self::Error> {
        let mut ver = FileMetaVersion::default();
        if ver.unmarshal_msg(value).is_ok() && ver.valid() {
            ver.uses_legacy_checksum = false;
            return Ok(ver);
        }

        if let Ok(legacy_ver) = rmp_serde::from_slice::<LegacyMetaV2Version>(value) {
            let mut ver = FileMetaVersion::try_from(legacy_ver)?;
            ver.uses_legacy_checksum = true;
            return Ok(ver);
        }

        // Fallback for legacy ver_meta: rmp_serde format
        let mut ver: Self = rmp_serde::from_slice(value).map_err(Error::other)?;
        ver.uses_legacy_checksum = true;
        Ok(ver)
    }
}

impl TryFrom<LegacyMetaV2Version> for FileMetaVersion {
    type Error = Error;

    fn try_from(value: LegacyMetaV2Version) -> std::result::Result<Self, Self::Error> {
        let (version_type, object, delete_marker) = match value.version_type {
            LegacyMetaV2VersionType::Object => (VersionType::Object, value.object.map(TryInto::try_into).transpose()?, None),
            LegacyMetaV2VersionType::Delete | LegacyMetaV2VersionType::DeleteMarker => {
                (VersionType::Delete, None, value.delete_marker.map(TryInto::try_into).transpose()?)
            }
        };

        Ok(Self {
            version_type,
            legacy_object: None,
            object,
            delete_marker,
            write_version: value.write_version,
            uses_legacy_checksum: true,
        })
    }
}

impl From<FileInfo> for FileMetaVersion {
    fn from(value: FileInfo) -> Self {
        if value.is_storage_delete_marker() {
            FileMetaVersion {
                version_type: VersionType::Delete,
                legacy_object: None,
                delete_marker: Some(MetaDeleteMarker::from(value)),
                object: None,
                write_version: 0,
                uses_legacy_checksum: false,
            }
        } else {
            // A `deleted` FileInfo that is not a canonical delete marker is only
            // legitimate as a purge-pending payload, which carries real erasure
            // geometry and is intentionally serialized as an Object. A `deleted`
            // FileInfo with neither a canonical-marker shape nor valid erasure
            // geometry would silently serialize as a zero-geometry MetaObject that
            // later fails `validate_for_metadata_read`. Write paths validate first
            // (`validate_for_erasure_write` / `validate_for_metadata_read`), so this
            // is a caller bug — surface it rather than writing malformed metadata
            // silently. (`From` is infallible, so this cannot return an error.)
            if value.deleted && !value.has_valid_erasure_geometry() {
                tracing::warn!(
                    event = "filemeta_non_canonical_deleted_fileinfo_as_object",
                    component = "filemeta",
                    "serializing a deleted FileInfo that is neither a canonical delete marker nor a valid erasure payload as an Object version; upstream validation should have rejected it"
                );
            }
            FileMetaVersion {
                version_type: VersionType::Object,
                legacy_object: None,
                delete_marker: None,
                object: Some(MetaObject::from(value)),
                write_version: 0,
                uses_legacy_checksum: false,
            }
        }
    }
}

impl TryFrom<FileMetaShallowVersion> for FileMetaVersion {
    type Error = Error;

    fn try_from(value: FileMetaShallowVersion) -> std::result::Result<Self, Self::Error> {
        FileMetaVersion::try_from(value.meta.as_slice())
    }
}

#[derive(Serialize, Deserialize, Debug, PartialEq, Default, Clone, Eq, Hash)]
pub struct FileMetaVersionHeader {
    pub version_id: Option<Uuid>,
    pub mod_time: Option<OffsetDateTime>,
    pub signature: [u8; 4],
    pub version_type: VersionType,
    pub flags: u8,
    pub ec_n: u8,
    pub ec_m: u8,
}

pub(crate) struct CanonicalV3HeaderFields {
    pub(crate) uuid_bytes: [u8; 16],
    pub(crate) unix_nanos: i64,
    pub(crate) signature: [u8; 4],
    pub(crate) version_type: VersionType,
    pub(crate) flags: u8,
    pub(crate) ec_n: u8,
    pub(crate) ec_m: u8,
}

#[inline]
pub(crate) fn ec_fields_match_strict(s_ec_m: u8, s_ec_n: u8, o_ec_m: u8, o_ec_n: u8) -> bool {
    let s_has_ec = s_ec_m > 0 && s_ec_n > 0;
    let o_has_ec = o_ec_m > 0 && o_ec_n > 0;
    s_has_ec != o_has_ec || (s_ec_n == o_ec_n && s_ec_m == o_ec_m)
}

#[inline]
pub(crate) fn parse_canonical_v3_header_fields(buf: &[u8]) -> Option<CanonicalV3HeaderFields> {
    let chunk = buf.first_chunk::<38>()?;
    if chunk[0] != 0x97 || chunk[1] != 0xc4 || chunk[2] != 0x10 || chunk[19] != 0xd3 || chunk[28] != 0xc4 || chunk[29] != 0x04 {
        return None;
    }
    let [vt, flags, ec_n, ec_m] = [chunk[34], chunk[35], chunk[36], chunk[37]];
    if (vt | flags | ec_n | ec_m) >= 0x80 {
        return None;
    }
    let uuid_bytes: [u8; 16] = chunk[3..19].try_into().ok()?;
    let unix_nanos = i64::from_be_bytes(chunk[20..28].try_into().ok()?);
    let signature: [u8; 4] = chunk[30..34].try_into().ok()?;
    Some(CanonicalV3HeaderFields {
        uuid_bytes,
        unix_nanos,
        signature,
        version_type: VersionType::from_u8(vt),
        flags,
        ec_n,
        ec_m,
    })
}

impl FileMetaVersionHeader {
    pub(super) fn canonical_mod_time(unix_nanos: i64) -> Result<Option<OffsetDateTime>> {
        if unix_nanos == 0 {
            return Ok(None);
        }
        let secs = unix_nanos.div_euclid(1_000_000_000);
        let subsec_nanos = u32::try_from(unix_nanos.rem_euclid(1_000_000_000)).unwrap_or(0);
        Ok(Some(OffsetDateTime::from_unix_timestamp(secs)?.replace_nanosecond(subsec_nanos)?))
    }

    fn reset_for_unmarshal(&mut self) {
        self.version_id = None;
        self.mod_time = None;
        self.signature = [0; 4];
        self.version_type = VersionType::Invalid;
        self.flags = 0;
        self.ec_n = 0;
        self.ec_m = 0;
    }

    pub fn has_ec(&self) -> bool {
        self.ec_m > 0 && self.ec_n > 0
    }

    pub fn matches_not_strict(&self, o: &FileMetaVersionHeader) -> bool {
        let mut ok = self.version_id == o.version_id && self.version_type == o.version_type && self.matches_ec(o);
        // Disk-loaded headers keep the null version as Some(nil), not None: all null
        // versions share one id, so mod_time is the only thing distinguishing an
        // interrupted overwrite from the committed version.
        if self.version_id.is_none() || self.version_id == Some(Uuid::nil()) {
            ok = ok && self.mod_time == o.mod_time;
        }

        ok
    }

    pub fn matches_ec(&self, o: &FileMetaVersionHeader) -> bool {
        if self.has_ec() && o.has_ec() {
            return self.ec_n == o.ec_n && self.ec_m == o.ec_m;
        }

        true
    }

    pub fn free_version(&self) -> bool {
        self.flags & XL_FLAG_FREE_VERSION != 0
    }

    pub fn sorts_before(&self, o: &FileMetaVersionHeader) -> bool {
        if self == o {
            return false;
        }

        // Prefer newest modtime.
        if self.mod_time != o.mod_time {
            return self.mod_time > o.mod_time;
        }

        // The following doesn't make too much sense, but we want sort to be consistent nonetheless.
        // Prefer lower types
        if self.version_type != o.version_type {
            return self.version_type < o.version_type;
        }
        // Consistent sort on signature
        match self.signature.cmp(&o.signature) {
            Ordering::Greater => {
                return true;
            }
            Ordering::Less => {
                return false;
            }
            _ => {}
        }
        // Consistent sort on version_id
        match self.version_id.cmp(&o.version_id) {
            Ordering::Greater => {
                return true;
            }
            Ordering::Less => {
                return false;
            }
            _ => {}
        }

        if self.flags != o.flags {
            return self.flags > o.flags;
        }

        false
    }

    pub fn uses_data_dir(&self) -> bool {
        self.flags & Flags::UsesDataDir as u8 != 0
    }

    pub fn marshal_msg(&self) -> Result<Vec<u8>> {
        let mut wr = Vec::with_capacity(42);
        self.encode_to(&mut wr)?;
        Ok(wr)
    }

    pub(super) fn append_bin_to(&self, wr: &mut Vec<u8>) -> Result<()> {
        let ty = self.version_type.to_u8();
        if (ty | self.flags | self.ec_n | self.ec_m) < 0x80 {
            // Bin8 containing the exact 38-byte layout read by parse_canonical_v3_header_fields.
            let mut bin = [0; 40];
            bin[..5].copy_from_slice(&[0xc4, 38, 0x97, 0xc4, 16]);
            bin[5..21].copy_from_slice(self.version_id.unwrap_or_default().as_bytes());
            bin[21] = 0xd3;
            let nanos = self.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH).unix_timestamp_nanos() as i64;
            bin[22..30].copy_from_slice(&nanos.to_be_bytes());
            bin[30..32].copy_from_slice(&[0xc4, 4]);
            bin[32..36].copy_from_slice(&self.signature);
            bin[36..].copy_from_slice(&[ty, self.flags, self.ec_n, self.ec_m]);
            wr.extend_from_slice(&bin);
            return Ok(());
        }

        // Larger values need a uint8 marker, so backfill the variable length.
        rmp::encode::write_bin_len(wr, 0)?;
        let start = wr.len();
        self.encode_to(wr)?;
        wr[start - 1] = u8::try_from(wr.len() - start).map_err(Error::other)?;
        Ok(())
    }

    pub fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        // array len 7
        rmp::encode::write_array_len(wr, 7)?;

        // version_id
        rmp::encode::write_bin(wr, self.version_id.unwrap_or_default().as_bytes())?;
        // mod_time
        rmp::encode::write_i64(wr, self.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH).unix_timestamp_nanos() as i64)?;
        // signature
        rmp::encode::write_bin(wr, self.signature.as_slice())?;
        // version_type
        rmp::encode::write_uint8(wr, self.version_type.to_u8())?;
        // flags
        rmp::encode::write_uint8(wr, self.flags)?;
        // ec_n
        rmp::encode::write_uint8(wr, self.ec_n)?;
        // ec_m
        rmp::encode::write_uint8(wr, self.ec_m)?;

        Ok(())
    }

    pub fn unmarshal_v(&mut self, version: u8, buf: &[u8]) -> Result<u64> {
        match version {
            1 => self.unmarshal_v1(buf),
            2 => self.unmarshal_v2(buf),
            3 => self.unmarshal_msg(buf),
            _ => Err(Error::other(format!("unknown xl header version: {version}"))),
        }
    }

    pub fn unmarshal_v1(&mut self, buf: &[u8]) -> Result<u64> {
        self.reset_for_unmarshal();

        let mut cur = Cursor::new(buf);
        let alen = rmp::decode::read_array_len(&mut cur)?;
        if alen != 4 {
            return Err(Error::other(format!("version header array len err need 4 got {alen}")));
        }

        rmp::decode::read_bin_len(&mut cur)?;
        let mut version_id = [0u8; 16];
        cur.read_exact(&mut version_id)?;
        self.version_id = Some(Uuid::from_bytes(version_id));

        let unix: i128 = rmp::decode::read_int(&mut cur)?;
        let time = OffsetDateTime::from_unix_timestamp_nanos(unix)?;
        if time != OffsetDateTime::UNIX_EPOCH {
            self.mod_time = Some(time);
        }

        let typ: u8 = rmp::decode::read_int(&mut cur)?;
        self.version_type = VersionType::from_u8(typ);
        self.flags = rmp::decode::read_int(&mut cur)?;

        Ok(cur.position())
    }

    pub fn unmarshal_v2(&mut self, buf: &[u8]) -> Result<u64> {
        self.reset_for_unmarshal();

        let mut cur = Cursor::new(buf);
        let alen = rmp::decode::read_array_len(&mut cur)?;
        if alen != 5 {
            return Err(Error::other(format!("version header array len err need 5 got {alen}")));
        }

        rmp::decode::read_bin_len(&mut cur)?;
        let mut version_id = [0u8; 16];
        cur.read_exact(&mut version_id)?;
        self.version_id = Some(Uuid::from_bytes(version_id));

        let unix: i128 = rmp::decode::read_int(&mut cur)?;
        let time = OffsetDateTime::from_unix_timestamp_nanos(unix)?;
        if time != OffsetDateTime::UNIX_EPOCH {
            self.mod_time = Some(time);
        }

        rmp::decode::read_bin_len(&mut cur)?;
        cur.read_exact(&mut self.signature)?;

        let typ: u8 = rmp::decode::read_int(&mut cur)?;
        self.version_type = VersionType::from_u8(typ);
        self.flags = rmp::decode::read_int(&mut cur)?;

        Ok(cur.position())
    }

    pub fn unmarshal_msg(&mut self, buf: &[u8]) -> Result<u64> {
        if let Some(fields) = parse_canonical_v3_header_fields(buf) {
            let mod_time = Self::canonical_mod_time(fields.unix_nanos)?;
            self.version_id = Some(Uuid::from_bytes(fields.uuid_bytes));
            self.mod_time = mod_time;
            self.signature = fields.signature;
            self.version_type = fields.version_type;
            self.flags = fields.flags;
            self.ec_n = fields.ec_n;
            self.ec_m = fields.ec_m;
            return Ok(38);
        }

        self.reset_for_unmarshal();

        let mut cur = Cursor::new(buf);
        let alen = rmp::decode::read_array_len(&mut cur)?;
        if alen != 7 {
            return Err(Error::other(format!("version header array len err need 7 got {alen}")));
        }

        // version_id
        rmp::decode::read_bin_len(&mut cur)?;
        let mut buf = [0u8; 16];
        cur.read_exact(&mut buf)?;
        self.version_id = {
            let id = Uuid::from_bytes(buf);
            // if id.is_nil() { None } else { Some(id) }
            Some(id)
        };

        // mod_time
        let unix: i128 = rmp::decode::read_int(&mut cur)?;

        let time = OffsetDateTime::from_unix_timestamp_nanos(unix)?;
        if time == OffsetDateTime::UNIX_EPOCH {
            self.mod_time = None;
        } else {
            self.mod_time = Some(time);
        }

        // signature
        rmp::decode::read_bin_len(&mut cur)?;
        cur.read_exact(&mut self.signature)?;

        // version_type
        let typ: u8 = rmp::decode::read_int(&mut cur)?;
        self.version_type = VersionType::from_u8(typ);

        // flags
        self.flags = rmp::decode::read_int(&mut cur)?;
        // ec_n
        self.ec_n = rmp::decode::read_int(&mut cur)?;
        // ec_m
        self.ec_m = rmp::decode::read_int(&mut cur)?;

        Ok(cur.position())
    }

    /// Get signature for header
    pub fn get_signature(&self) -> [u8; 4] {
        self.signature
    }

    /// Check if this header represents inline data
    pub fn inline_data(&self) -> bool {
        self.flags & Flags::InlineData as u8 != 0
    }

    /// Update signature based on version content
    pub fn update_signature(&mut self, version: &FileMetaVersion) {
        self.signature = version.get_signature();
    }
}

impl PartialOrd for FileMetaVersionHeader {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for FileMetaVersionHeader {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.mod_time.cmp(&other.mod_time) {
            core::cmp::Ordering::Equal => {}
            ord => return ord,
        }

        match self.version_type.cmp(&other.version_type) {
            core::cmp::Ordering::Equal => {}
            ord => return ord,
        }
        match self.signature.cmp(&other.signature) {
            core::cmp::Ordering::Equal => {}
            ord => return ord,
        }
        match self.version_id.cmp(&other.version_id) {
            core::cmp::Ordering::Equal => {}
            ord => return ord,
        }
        self.flags.cmp(&other.flags)
    }
}

impl From<&FileMetaVersion> for FileMetaVersionHeader {
    fn from(value: &FileMetaVersion) -> Self {
        let flags = {
            let mut f: u8 = 0;
            if value.free_version() {
                f |= Flags::FreeVersion as u8;
            }

            if value.version_type == VersionType::Object && value.object.as_ref().map(|v| v.uses_data_dir()).unwrap_or_default() {
                f |= Flags::UsesDataDir as u8;
            }

            if value.version_type == VersionType::Object && value.object.as_ref().map(|v| v.inlinedata()).unwrap_or_default() {
                f |= Flags::InlineData as u8;
            }

            f
        };

        let (ec_n, ec_m) = match (value.version_type == VersionType::Object, value.object.as_ref()) {
            (true, Some(obj)) => (obj.erasure_n as u8, obj.erasure_m as u8),
            _ => (0, 0),
        };

        Self {
            version_id: value.get_version_id(),
            mod_time: value.get_mod_time(),
            signature: value.get_signature(),
            version_type: value.version_type.clone(),
            flags,
            ec_n,
            ec_m,
        }
    }
}

impl From<FileMetaVersion> for FileMetaVersionHeader {
    fn from(value: FileMetaVersion) -> Self {
        Self::from(&value)
    }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
// Because of custom message_pack, field order must be guaranteed
pub struct MetaObject {
    #[serde(rename = "ID")]
    pub version_id: Option<Uuid>, // Version ID
    #[serde(rename = "DDir")]
    pub data_dir: Option<Uuid>, // Data dir ID
    #[serde(rename = "EcAlgo")]
    pub erasure_algorithm: ErasureAlgo, // Erasure coding algorithm
    #[serde(rename = "EcM")]
    pub erasure_m: usize, // Erasure data blocks
    #[serde(rename = "EcN")]
    pub erasure_n: usize, // Erasure parity blocks
    #[serde(rename = "EcBSize")]
    pub erasure_block_size: usize, // Erasure block size
    #[serde(rename = "EcIndex")]
    pub erasure_index: usize, // Erasure disk index
    #[serde(rename = "EcDist")]
    pub erasure_dist: Vec<u8>, // Erasure distribution
    #[serde(rename = "CSumAlgo")]
    pub bitrot_checksum_algo: ChecksumAlgo, // Bitrot checksum algo
    #[serde(rename = "PartNums")]
    pub part_numbers: Vec<usize>, // Part Numbers
    #[serde(rename = "PartETags")]
    pub part_etags: Vec<String>, // Part ETags
    #[serde(rename = "PartSizes")]
    pub part_sizes: Vec<usize>, // Part Sizes
    #[serde(rename = "PartASizes")]
    pub part_actual_sizes: Vec<i64>, // Part ActualSizes (compression)
    #[serde(rename = "PartIdx")]
    pub part_indices: Vec<Bytes>, // Part Indexes (compression)
    #[serde(rename = "Size")]
    pub size: i64, // Object version size
    #[serde(rename = "MTime")]
    pub mod_time: Option<OffsetDateTime>, // Object version modified time
    #[serde(rename = "MetaSys")]
    pub meta_sys: HashMap<String, Vec<u8>>, // Object version internal metadata
    #[serde(rename = "MetaUsr")]
    pub meta_user: HashMap<String, String>, // Object version metadata set by user
}

impl TryFrom<LegacyMetaV2Object> for MetaObject {
    type Error = Error;

    fn try_from(value: LegacyMetaV2Object) -> std::result::Result<Self, Self::Error> {
        Ok(Self {
            version_id: parse_legacy_uuid_bytes(&value.version_id, "version_id")?,
            data_dir: parse_legacy_uuid_bytes(&value.data_dir, "data_dir")?,
            erasure_algorithm: parse_legacy_erasure_algo(&value.erasure_algorithm),
            erasure_m: value.erasure_m,
            erasure_n: value.erasure_n,
            erasure_block_size: value.erasure_block_size,
            erasure_index: value.erasure_index,
            erasure_dist: value.erasure_dist,
            bitrot_checksum_algo: parse_legacy_checksum_algo(&value.bitrot_checksum_algo),
            part_numbers: value.part_numbers,
            part_etags: value.part_etags,
            part_sizes: value.part_sizes,
            part_actual_sizes: value.part_actual_sizes,
            part_indices: value.part_indices.into_iter().map(Bytes::from).collect(),
            size: value.size,
            mod_time: value.mod_time,
            meta_sys: value.meta_sys,
            meta_user: value.meta_user,
        })
    }
}

#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq)]
pub struct MetaObjectV1 {
    #[serde(rename = "Version")]
    pub version: String,
    #[serde(rename = "Format")]
    pub format: String,
    #[serde(rename = "Stat")]
    pub stat: MetaObjectV1Stat,
    #[serde(rename = "Erasure")]
    pub erasure: MetaObjectV1Erasure,
    #[serde(rename = "Meta")]
    pub meta: HashMap<String, String>,
    #[serde(rename = "Parts")]
    pub parts: Vec<MetaObjectV1Part>,
    #[serde(rename = "VersionID")]
    pub version_id: String,
    #[serde(rename = "DataDir")]
    pub data_dir: String,
}

#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq)]
pub struct MetaObjectV1Stat {
    #[serde(rename = "Size")]
    pub size: i64,
    #[serde(rename = "ModTime")]
    pub mod_time: Option<OffsetDateTime>,
    #[serde(rename = "Name")]
    pub name: String,
    #[serde(rename = "Dir")]
    pub dir: bool,
    #[serde(rename = "Mode")]
    pub mode: u32,
}

#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq)]
pub struct MetaObjectV1ChecksumInfo {
    #[serde(rename = "PartNumber")]
    pub part_number: usize,
    #[serde(rename = "Algorithm")]
    pub algorithm: String,
    #[serde(rename = "Hash")]
    pub hash: Vec<u8>,
}

#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq)]
pub struct MetaObjectV1Erasure {
    #[serde(rename = "Algorithm")]
    pub algorithm: String,
    #[serde(rename = "DataBlocks")]
    pub data_blocks: usize,
    #[serde(rename = "ParityBlocks")]
    pub parity_blocks: usize,
    #[serde(rename = "BlockSize")]
    pub block_size: usize,
    #[serde(rename = "Index")]
    pub index: usize,
    #[serde(rename = "Distribution")]
    pub distribution: Vec<usize>,
    #[serde(rename = "Checksums")]
    pub checksums: Vec<MetaObjectV1ChecksumInfo>,
}

#[derive(Serialize, Deserialize, Debug, Default, Clone, PartialEq)]
pub struct MetaObjectV1Part {
    #[serde(rename = "e")]
    pub etag: String,
    #[serde(rename = "n")]
    pub number: usize,
    #[serde(rename = "s")]
    pub size: usize,
    #[serde(rename = "as")]
    pub actual_size: i64,
    #[serde(rename = "mt")]
    pub mod_time: Option<OffsetDateTime>,
    #[serde(rename = "i")]
    pub index: Option<Bytes>,
    #[serde(rename = "crc")]
    pub checksums: Option<HashMap<String, String>>,
    #[serde(rename = "err")]
    pub error: Option<String>,
}

impl MetaObjectV1 {
    fn version_id(&self) -> Option<Uuid> {
        if self.version_id.is_empty() {
            None
        } else {
            Uuid::parse_str(&self.version_id).ok().filter(|id| !id.is_nil())
        }
    }

    fn valid(&self) -> bool {
        if self.format != "xl" || self.stat.mod_time.is_none() {
            return false;
        }

        let data_blocks = self.erasure.data_blocks;
        let parity_blocks = self.erasure.parity_blocks;
        data_blocks > 0
            && data_blocks >= parity_blocks
            && self.erasure.index > 0
            && self.erasure.index <= data_blocks + parity_blocks
            && crate::fileinfo::is_valid_distribution(&self.erasure.distribution, data_blocks + parity_blocks)
    }

    fn decode_fields<R: std::io::Read>(&mut self, rd: &mut R, mut fields: usize) -> Result<()> {
        *self = Self::default();

        while fields > 0 {
            fields -= 1;
            let key = read_msgp_string(rd)?;
            match key.as_str() {
                "Version" => self.version = read_msgp_string(rd)?,
                "Format" => self.format = read_msgp_string(rd)?,
                "Stat" => self.stat.decode_from(rd)?,
                "Erasure" => self.erasure.decode_from(rd)?,
                "Meta" => {
                    let len = rmp::decode::read_map_len(rd)? as usize;
                    self.meta.clear();
                    for _ in 0..len {
                        self.meta.insert(read_msgp_string(rd)?, read_msgp_string(rd)?);
                    }
                }
                "Parts" => {
                    let len = rmp::decode::read_array_len(rd)? as usize;
                    self.parts.clear();
                    self.parts.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let mut part = MetaObjectV1Part::default();
                        part.decode_from(rd)?;
                        self.parts.push(part);
                    }
                }
                "VersionID" => self.version_id = read_msgp_string(rd)?,
                "DataDir" => self.data_dir = read_msgp_string(rd)?,
                _ => skip_msgp_value(rd)?,
            }
        }

        Ok(())
    }

    /// Symmetric encoder for the V1 (Legacy) object body. Kept field-for-field
    /// consistent with `decode_from` so a Legacy version round-trips through
    /// `FileMetaVersion::encode_to` without losing its body (backlog#799 B18).
    fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        rmp::encode::write_map_len(wr, 8)?;

        rmp::encode::write_str(wr, "Version")?;
        rmp::encode::write_str(wr, &self.version)?;

        rmp::encode::write_str(wr, "Format")?;
        rmp::encode::write_str(wr, &self.format)?;

        rmp::encode::write_str(wr, "Stat")?;
        self.stat.encode_to(wr)?;

        rmp::encode::write_str(wr, "Erasure")?;
        self.erasure.encode_to(wr)?;

        rmp::encode::write_str(wr, "Meta")?;
        rmp::encode::write_map_len(wr, self.meta.len() as u32)?;
        let mut sorted_meta: Vec<(&String, &String)> = self.meta.iter().collect();
        sorted_meta.sort_unstable_by_key(|(a, _)| *a);
        for (k, v) in sorted_meta {
            rmp::encode::write_str(wr, k)?;
            rmp::encode::write_str(wr, v)?;
        }

        rmp::encode::write_str(wr, "Parts")?;
        rmp::encode::write_array_len(wr, self.parts.len() as u32)?;
        for part in &self.parts {
            part.encode_to(wr)?;
        }

        rmp::encode::write_str(wr, "VersionID")?;
        rmp::encode::write_str(wr, &self.version_id)?;

        rmp::encode::write_str(wr, "DataDir")?;
        rmp::encode::write_str(wr, &self.data_dir)?;

        Ok(())
    }

    fn get_signature(&self) -> [u8; 4] {
        let mut hasher = xxhash_rust::xxh64::Xxh64::new(XXHASH_SEED);
        hasher.update(self.version.as_bytes());
        hasher.update(self.format.as_bytes());
        hasher.update(&self.stat.size.to_le_bytes());
        hasher.update(&self.stat.mode.to_le_bytes());
        if let Some(mod_time) = self.stat.mod_time {
            hasher.update(&mod_time.unix_timestamp_nanos().to_le_bytes());
        }
        hasher.update(self.erasure.algorithm.as_bytes());
        hasher.update(&(self.erasure.data_blocks as u64).to_le_bytes());
        hasher.update(&(self.erasure.parity_blocks as u64).to_le_bytes());
        hasher.update(&(self.erasure.block_size as u64).to_le_bytes());
        for v in &self.erasure.distribution {
            hasher.update(&(*v as u64).to_le_bytes());
        }
        for checksum in &self.erasure.checksums {
            hasher.update(&(checksum.part_number as u64).to_le_bytes());
            hasher.update(checksum.algorithm.as_bytes());
            hasher.update(&checksum.hash);
        }
        let mut meta_keys: Vec<_> = self.meta.iter().collect();
        meta_keys.sort_by(|a, b| a.0.cmp(b.0));
        for (k, v) in meta_keys {
            hasher.update(k.as_bytes());
            hasher.update(v.as_bytes());
        }
        for part in &self.parts {
            hasher.update(&(part.number as u64).to_le_bytes());
            hasher.update(&(part.size as u64).to_le_bytes());
            hasher.update(&part.actual_size.to_le_bytes());
            hasher.update(part.etag.as_bytes());
            if let Some(mod_time) = part.mod_time {
                hasher.update(&mod_time.unix_timestamp_nanos().to_le_bytes());
            }
            if let Some(index) = &part.index {
                hasher.update(index);
            }
        }
        let hash = hasher.finish();
        let bytes = hash.to_le_bytes();
        [bytes[0], bytes[1], bytes[2], bytes[3]]
    }

    fn to_fileinfo(&self, volume: &str, path: &str) -> FileInfo {
        FileInfo {
            volume: volume.to_string(),
            name: path.to_string(),
            version_id: self.version_id(),
            mod_time: self.stat.mod_time,
            size: self.stat.size,
            mode: Some(self.stat.mode),
            metadata: self.meta.clone(),
            parts: self.parts.iter().cloned().map(Into::into).collect(),
            erasure: self.erasure.clone().into(),
            num_versions: 1,
            data_dir: Uuid::parse_str(&self.data_dir).ok().filter(|id| !id.is_nil()),
            ..Default::default()
        }
    }
}

impl MetaObjectV1Stat {
    fn decode_from<R: std::io::Read>(&mut self, rd: &mut R) -> Result<()> {
        let mut fields = rmp::decode::read_map_len(rd)?;
        *self = Self::default();

        while fields > 0 {
            fields -= 1;
            let key = read_msgp_string(rd)?;
            match key.as_str() {
                "Size" => self.size = rmp::decode::read_int(rd)?,
                "ModTime" => self.mod_time = Some(read_msgp_time(rd)?),
                "Name" => self.name = read_msgp_string(rd)?,
                "Dir" => self.dir = rmp::decode::read_bool(rd)?,
                "Mode" => self.mode = rmp::decode::read_u32(rd)?,
                _ => skip_msgp_value(rd)?,
            }
        }

        Ok(())
    }

    fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        // `ModTime` is only written when present, mirroring `decode_from` (which
        // sets it only when the field exists) so a `None` mod_time stays absent
        // rather than round-tripping to `Some(UNIX_EPOCH)`.
        let map_len: u32 = if self.mod_time.is_some() { 5 } else { 4 };
        rmp::encode::write_map_len(wr, map_len)?;

        rmp::encode::write_str(wr, "Size")?;
        rmp::encode::write_sint(wr, self.size)?;

        if let Some(mod_time) = self.mod_time {
            rmp::encode::write_str(wr, "ModTime")?;
            write_msgp_time(wr, mod_time)?;
        }

        rmp::encode::write_str(wr, "Name")?;
        rmp::encode::write_str(wr, &self.name)?;

        rmp::encode::write_str(wr, "Dir")?;
        rmp::encode::write_bool(wr, self.dir)?;

        rmp::encode::write_str(wr, "Mode")?;
        // `Mode` decodes with the strict `read_u32`, which only accepts the U32
        // marker — a narrower `write_uint` marker would fail to round-trip.
        rmp::encode::write_u32(wr, self.mode)?;

        Ok(())
    }
}

impl MetaObjectV1Erasure {
    fn decode_from<R: std::io::Read>(&mut self, rd: &mut R) -> Result<()> {
        let mut fields = rmp::decode::read_map_len(rd)?;
        *self = Self::default();

        while fields > 0 {
            fields -= 1;
            let key = read_msgp_string(rd)?;
            match key.as_str() {
                "Algorithm" => self.algorithm = read_msgp_string(rd)?,
                "DataBlocks" => self.data_blocks = rmp::decode::read_int::<i64, _>(rd)? as usize,
                "ParityBlocks" => self.parity_blocks = rmp::decode::read_int::<i64, _>(rd)? as usize,
                "BlockSize" => self.block_size = rmp::decode::read_int::<i64, _>(rd)? as usize,
                "Index" => self.index = rmp::decode::read_int::<i64, _>(rd)? as usize,
                "Distribution" => {
                    let len = rmp::decode::read_array_len(rd)? as usize;
                    self.distribution.clear();
                    self.distribution.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        self.distribution.push(rmp::decode::read_int::<i64, _>(rd)? as usize);
                    }
                }
                "Checksums" => {
                    let len = rmp::decode::read_array_len(rd)? as usize;
                    self.checksums.clear();
                    self.checksums.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let mut checksum = MetaObjectV1ChecksumInfo::default();
                        checksum.decode_from(rd)?;
                        self.checksums.push(checksum);
                    }
                }
                _ => skip_msgp_value(rd)?,
            }
        }

        Ok(())
    }

    fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        rmp::encode::write_map_len(wr, 7)?;

        rmp::encode::write_str(wr, "Algorithm")?;
        rmp::encode::write_str(wr, &self.algorithm)?;

        rmp::encode::write_str(wr, "DataBlocks")?;
        rmp::encode::write_sint(wr, self.data_blocks as i64)?;

        rmp::encode::write_str(wr, "ParityBlocks")?;
        rmp::encode::write_sint(wr, self.parity_blocks as i64)?;

        rmp::encode::write_str(wr, "BlockSize")?;
        rmp::encode::write_sint(wr, self.block_size as i64)?;

        rmp::encode::write_str(wr, "Index")?;
        rmp::encode::write_sint(wr, self.index as i64)?;

        rmp::encode::write_str(wr, "Distribution")?;
        rmp::encode::write_array_len(wr, self.distribution.len() as u32)?;
        for v in &self.distribution {
            rmp::encode::write_sint(wr, *v as i64)?;
        }

        rmp::encode::write_str(wr, "Checksums")?;
        rmp::encode::write_array_len(wr, self.checksums.len() as u32)?;
        for checksum in &self.checksums {
            checksum.encode_to(wr)?;
        }

        Ok(())
    }
}

impl MetaObjectV1ChecksumInfo {
    fn decode_from<R: std::io::Read>(&mut self, rd: &mut R) -> Result<()> {
        let mut fields = rmp::decode::read_map_len(rd)?;
        *self = Self::default();

        while fields > 0 {
            fields -= 1;
            let key = read_msgp_string(rd)?;
            match key.as_str() {
                "PartNumber" => self.part_number = rmp::decode::read_int::<i64, _>(rd)? as usize,
                "Algorithm" => self.algorithm = read_msgp_string(rd)?,
                "Hash" => self.hash = read_msgp_bin(rd)?,
                _ => skip_msgp_value(rd)?,
            }
        }

        Ok(())
    }

    fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        rmp::encode::write_map_len(wr, 3)?;

        rmp::encode::write_str(wr, "PartNumber")?;
        rmp::encode::write_sint(wr, self.part_number as i64)?;

        rmp::encode::write_str(wr, "Algorithm")?;
        rmp::encode::write_str(wr, &self.algorithm)?;

        rmp::encode::write_str(wr, "Hash")?;
        rmp::encode::write_bin(wr, &self.hash)?;

        Ok(())
    }
}

impl MetaObjectV1Part {
    fn decode_from<R: std::io::Read>(&mut self, rd: &mut R) -> Result<()> {
        let mut fields = rmp::decode::read_map_len(rd)?;
        *self = Self::default();

        while fields > 0 {
            fields -= 1;
            let key = read_msgp_string(rd)?;
            match key.as_str() {
                "e" => self.etag = read_msgp_string(rd)?,
                "n" => self.number = rmp::decode::read_int::<i64, _>(rd)? as usize,
                "s" => self.size = rmp::decode::read_int::<i64, _>(rd)? as usize,
                "as" => self.actual_size = rmp::decode::read_int(rd)?,
                "mt" => self.mod_time = Some(read_msgp_time(rd)?),
                "i" => self.index = Some(Bytes::from(read_msgp_bin(rd)?)),
                "crc" => {
                    let len = rmp::decode::read_map_len(rd)? as usize;
                    let mut checksums = HashMap::with_capacity(prealloc_hint(len));
                    for _ in 0..len {
                        checksums.insert(read_msgp_string(rd)?, read_msgp_string(rd)?);
                    }
                    self.checksums = Some(checksums);
                }
                "err" => self.error = Some(read_msgp_string(rd)?),
                _ => skip_msgp_value(rd)?,
            }
        }

        Ok(())
    }

    fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        // Non-optional scalars are always written; optional fields only when
        // present, so a decoded part round-trips (absent stays absent).
        let mut map_len: u32 = 4; // e, n, s, as
        if self.mod_time.is_some() {
            map_len += 1;
        }
        if self.index.is_some() {
            map_len += 1;
        }
        if self.checksums.is_some() {
            map_len += 1;
        }
        if self.error.is_some() {
            map_len += 1;
        }
        rmp::encode::write_map_len(wr, map_len)?;

        rmp::encode::write_str(wr, "e")?;
        rmp::encode::write_str(wr, &self.etag)?;

        rmp::encode::write_str(wr, "n")?;
        rmp::encode::write_sint(wr, self.number as i64)?;

        rmp::encode::write_str(wr, "s")?;
        rmp::encode::write_sint(wr, self.size as i64)?;

        rmp::encode::write_str(wr, "as")?;
        rmp::encode::write_sint(wr, self.actual_size)?;

        if let Some(mt) = self.mod_time {
            rmp::encode::write_str(wr, "mt")?;
            write_msgp_time(wr, mt)?;
        }

        if let Some(ref index) = self.index {
            rmp::encode::write_str(wr, "i")?;
            rmp::encode::write_bin(wr, index)?;
        }

        if let Some(ref checksums) = self.checksums {
            rmp::encode::write_str(wr, "crc")?;
            rmp::encode::write_map_len(wr, checksums.len() as u32)?;
            let mut sorted_checksums: Vec<(&String, &String)> = checksums.iter().collect();
            sorted_checksums.sort_unstable_by_key(|(a, _)| *a);
            for (k, v) in sorted_checksums {
                rmp::encode::write_str(wr, k)?;
                rmp::encode::write_str(wr, v)?;
            }
        }

        if let Some(ref err) = self.error {
            rmp::encode::write_str(wr, "err")?;
            rmp::encode::write_str(wr, err)?;
        }

        Ok(())
    }
}

impl From<MetaObjectV1Erasure> for ErasureInfo {
    fn from(value: MetaObjectV1Erasure) -> Self {
        ErasureInfo {
            algorithm: value.algorithm,
            data_blocks: value.data_blocks,
            parity_blocks: value.parity_blocks,
            block_size: value.block_size,
            index: value.index,
            distribution: value.distribution,
            checksums: value.checksums.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<MetaObjectV1ChecksumInfo> for ChecksumInfo {
    fn from(value: MetaObjectV1ChecksumInfo) -> Self {
        ChecksumInfo {
            part_number: value.part_number,
            algorithm: match value.algorithm.as_str() {
                "sha256" => HashAlgorithm::SHA256,
                "highwayhash256" => HashAlgorithm::HighwayHash256,
                "highwayhash256S" => HashAlgorithm::HighwayHash256S,
                "blake2b" | "blake2b512" => HashAlgorithm::BLAKE2b512,
                "md5" => HashAlgorithm::Md5,
                _ => HashAlgorithm::HighwayHash256S,
            },
            hash: Bytes::from(value.hash),
        }
    }
}

impl From<MetaObjectV1Part> for ObjectPartInfo {
    fn from(value: MetaObjectV1Part) -> Self {
        ObjectPartInfo {
            etag: value.etag,
            number: value.number,
            size: value.size,
            actual_size: value.actual_size,
            mod_time: value.mod_time,
            index: value.index,
            checksums: value.checksums,
            error: value.error,
            integrity: None,
            encrypted_etag: false,
        }
    }
}

impl MetaObject {
    pub fn unmarshal_msg(&mut self, buf: &[u8]) -> Result<u64> {
        let mut cur = std::io::Cursor::new(buf);
        self.decode_from(&mut cur)?;
        Ok(cur.position())
    }

    // marshal_msg custom messagepack naming consistent with go
    pub fn marshal_msg(&self) -> Result<Vec<u8>> {
        let mut wr = Vec::with_capacity(self.estimated_encoded_len());
        self.encode_to(&mut wr)?;
        Ok(wr)
    }

    fn estimated_encoded_len(&self) -> usize {
        256 + self.part_etags.len().saturating_mul(48)
            + self.part_indices.iter().map(Bytes::len).sum::<usize>()
            + self.meta_sys.iter().map(|(k, v)| k.len() + v.len() + 6).sum::<usize>()
            + self.meta_user.iter().map(|(k, v)| k.len() + v.len() + 6).sum::<usize>()
    }

    /// Compute this object version's header signature, mirroring MinIO's
    /// `xlMetaV2Object.Signature`. See [`FileMetaVersion::get_signature`] for
    /// why divergence detection requires covering every body field.
    pub fn get_signature(&self) -> [u8; 4] {
        // Fold maps in with an order-independent hash: msgpack map order is not
        // stable across disks, so they must not be part of the marshaled body.
        let mut crc = hash_deterministic_string(&self.meta_user);
        crc ^= hash_deterministic_bytes(&self.meta_sys);

        // Zero fields that legitimately vary per disk within an erasure set, and
        // treat an all-empty PartETags vector the same as an absent one so two
        // disks that encode `[]` vs `["", ""]` do not falsely diverge.
        let mut hasher = Xxh64Writer::new();
        let include_part_etags = !self.part_etags.iter().all(String::is_empty);
        if self.encode_to_with_options(&mut hasher, 0, include_part_etags, false).is_ok() {
            crc ^= hasher.finish();
        }

        fold_signature(crc)
    }

    fn encode_to_with_options<W: std::io::Write>(
        &self,
        wr: &mut W,
        erasure_index: usize,
        include_part_etags: bool,
        include_maps: bool,
    ) -> Result<()> {
        // Variable map size: omit PartIdx when empty
        let mut map_len = 18u32;
        if self.part_indices.is_empty() {
            map_len -= 1;
        }
        rmp::encode::write_map_len(wr, map_len)?;

        // ID
        rmp::encode::write_str(wr, "ID")?;
        rmp::encode::write_bin(wr, self.version_id.unwrap_or_default().as_bytes())?;

        // DDir
        rmp::encode::write_str(wr, "DDir")?;
        rmp::encode::write_bin(wr, self.data_dir.unwrap_or_default().as_bytes())?;

        // EcAlgo
        rmp::encode::write_str(wr, "EcAlgo")?;
        rmp::encode::write_uint(wr, self.erasure_algorithm.to_u8() as u64)?;

        // EcM
        rmp::encode::write_str(wr, "EcM")?;
        rmp::encode::write_sint(wr, self.erasure_m as i64)?;

        // EcN
        rmp::encode::write_str(wr, "EcN")?;
        rmp::encode::write_sint(wr, self.erasure_n as i64)?;

        // EcBSize
        rmp::encode::write_str(wr, "EcBSize")?;
        rmp::encode::write_sint(wr, self.erasure_block_size as i64)?;

        // EcIndex
        rmp::encode::write_str(wr, "EcIndex")?;
        rmp::encode::write_sint(wr, erasure_index as i64)?;

        // EcDist
        rmp::encode::write_str(wr, "EcDist")?;
        rmp::encode::write_array_len(wr, self.erasure_dist.len() as u32)?;
        for v in &self.erasure_dist {
            rmp::encode::write_uint(wr, *v as u64)?;
        }

        // CSumAlgo
        rmp::encode::write_str(wr, "CSumAlgo")?;
        rmp::encode::write_uint(wr, self.bitrot_checksum_algo.to_u8() as u64)?;

        // PartNums
        rmp::encode::write_str(wr, "PartNums")?;
        rmp::encode::write_array_len(wr, self.part_numbers.len() as u32)?;
        for n in &self.part_numbers {
            rmp::encode::write_sint(wr, *n as i64)?;
        }

        // PartETags (write nil when empty)
        rmp::encode::write_str(wr, "PartETags")?;
        if !include_part_etags || self.part_etags.is_empty() {
            rmp::encode::write_nil(wr)?;
        } else {
            rmp::encode::write_array_len(wr, self.part_etags.len() as u32)?;
            for et in &self.part_etags {
                rmp::encode::write_str(wr, et)?;
            }
        }

        // PartSizes
        rmp::encode::write_str(wr, "PartSizes")?;
        rmp::encode::write_array_len(wr, self.part_sizes.len() as u32)?;
        for s in &self.part_sizes {
            rmp::encode::write_sint(wr, *s as i64)?;
        }

        // PartASizes (write nil when empty)
        rmp::encode::write_str(wr, "PartASizes")?;
        if self.part_actual_sizes.is_empty() {
            rmp::encode::write_nil(wr)?;
        } else {
            rmp::encode::write_array_len(wr, self.part_actual_sizes.len() as u32)?;
            for s in &self.part_actual_sizes {
                rmp::encode::write_sint(wr, *s)?;
            }
        }

        // PartIdx (omit when empty)
        if !self.part_indices.is_empty() {
            rmp::encode::write_str(wr, "PartIdx")?;
            rmp::encode::write_array_len(wr, self.part_indices.len() as u32)?;
            for idx in &self.part_indices {
                rmp::encode::write_bin(wr, idx)?;
            }
        }

        // Size
        rmp::encode::write_str(wr, "Size")?;
        rmp::encode::write_sint(wr, self.size)?;

        // MTime Unix timestamp nanos
        rmp::encode::write_str(wr, "MTime")?;
        let nanos = self.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH).unix_timestamp_nanos();
        rmp::encode::write_sint(wr, nanos as i64)?;

        // MetaSys (write nil when empty; sort keys for deterministic xl.meta bytes across heals/restarts)
        rmp::encode::write_str(wr, "MetaSys")?;
        if !include_maps || self.meta_sys.is_empty() {
            rmp::encode::write_nil(wr)?;
        } else {
            rmp::encode::write_map_len(wr, self.meta_sys.len() as u32)?;
            let mut sorted_meta_sys: SmallVec<[_; INLINE_METADATA_SORT_ENTRIES]> = SmallVec::with_capacity(self.meta_sys.len());
            sorted_meta_sys.extend(self.meta_sys.iter());
            sorted_meta_sys.sort_unstable_by_key(|(a, _)| *a);
            for &(k, v) in &sorted_meta_sys {
                rmp::encode::write_str(wr, k)?;
                rmp::encode::write_bin(wr, v)?;
            }
        }

        // MetaUsr (write nil when empty; sort keys for deterministic xl.meta bytes across heals/restarts)
        rmp::encode::write_str(wr, "MetaUsr")?;
        if !include_maps || self.meta_user.is_empty() {
            rmp::encode::write_nil(wr)?;
        } else {
            rmp::encode::write_map_len(wr, self.meta_user.len() as u32)?;
            let mut sorted_meta_user: SmallVec<[_; INLINE_METADATA_SORT_ENTRIES]> = SmallVec::with_capacity(self.meta_user.len());
            sorted_meta_user.extend(self.meta_user.iter());
            sorted_meta_user.sort_unstable_by_key(|(a, _)| *a);
            for &(k, v) in &sorted_meta_user {
                rmp::encode::write_str(wr, k)?;
                rmp::encode::write_str(wr, v)?;
            }
        }

        Ok(())
    }

    pub fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        self.encode_to_with_options(wr, self.erasure_index, !self.part_etags.is_empty(), true)
    }

    pub fn decode_from<R: std::io::Read>(&mut self, rd: &mut R) -> Result<()> {
        let fields = rmp::decode::read_map_len(rd).map_err(|e| {
            tracing::error!(error = %e, "decode_from: read_map_len failed");
            e
        })? as usize;
        self.decode_fields(rd, fields)
    }

    fn decode_fields<R: std::io::Read>(&mut self, rd: &mut R, mut fields: usize) -> Result<()> {
        *self = MetaObject::default();
        let mut inline_key = [0u8; MSGP_OBJECT_KEY_STACK_CAP];
        let mut heap_key = Vec::new();

        while fields > 0 {
            fields -= 1;

            let key = read_small_str(rd, &mut inline_key, &mut heap_key).inspect_err(|e| {
                tracing::error!(error = %e, "decode_from: read key failed");
            })?;

            match key {
                "ID" => {
                    let _ = rmp::decode::read_bin_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_bin_len ID failed");
                        e
                    })?;
                    let mut buf = [0u8; 16];
                    rd.read_exact(&mut buf).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_exact ID buf failed");
                        e
                    })?;
                    let id = Uuid::from_bytes(buf);
                    self.version_id = if id.is_nil() { None } else { Some(id) };
                }
                "DDir" => {
                    let _ = rmp::decode::read_bin_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_bin_len DDir failed");
                        e
                    })?;
                    let mut buf = [0u8; 16];
                    rd.read_exact(&mut buf).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_exact DDir buf failed");
                        e
                    })?;
                    let id = Uuid::from_bytes(buf);
                    self.data_dir = if id.is_nil() { None } else { Some(id) };
                }
                "EcAlgo" => {
                    let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_int EcAlgo failed");
                        e
                    })?;
                    self.erasure_algorithm = ErasureAlgo::from_u8(v as u8);
                }
                "EcM" => {
                    let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_int EcM failed");
                        e
                    })?;
                    self.erasure_m = v as usize;
                }
                "EcN" => {
                    let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_int EcN failed");
                        e
                    })?;
                    self.erasure_n = v as usize;
                }
                "EcBSize" => {
                    let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_int EcBSize failed");
                        e
                    })?;
                    self.erasure_block_size = v as usize;
                }
                "EcIndex" => {
                    let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_int EcIndex failed");
                        e
                    })?;
                    self.erasure_index = v as usize;
                }
                "EcDist" => {
                    let len = rmp::decode::read_array_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_array_len EcDist failed");
                        e
                    })? as usize;
                    self.erasure_dist.clear();
                    self.erasure_dist.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_int EcDist item failed");
                            e
                        })?;
                        self.erasure_dist.push(v as u8);
                    }
                }
                "CSumAlgo" => {
                    let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_int CSumAlgo failed");
                        e
                    })?;
                    self.bitrot_checksum_algo = ChecksumAlgo::from_u8(v as u8);
                }
                "PartNums" => {
                    let len = rmp::decode::read_array_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_array_len PartNums failed");
                        e
                    })? as usize;
                    self.part_numbers.clear();
                    self.part_numbers.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_int PartNums item failed");
                            e
                        })?;
                        self.part_numbers.push(v as usize);
                    }
                }
                "PartETags" => {
                    let len = match read_nil_or_array_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read PartETags failed");
                        e
                    })? {
                        None => {
                            self.part_etags.clear();
                            continue;
                        }
                        Some(n) => n,
                    };
                    self.part_etags.clear();
                    self.part_etags.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let s_len = rmp::decode::read_str_len(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_str_len PartETags item failed");
                            e
                        })?;
                        let sbuf = read_exact_vec(rd, s_len as usize).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read PartETags sbuf failed");
                            e
                        })?;
                        let s = String::from_utf8(sbuf).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: from_utf8 PartETags item failed");
                            e
                        })?;
                        self.part_etags.push(s);
                    }
                }
                "PartSizes" => {
                    let len = rmp::decode::read_array_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_array_len PartSizes failed");
                        e
                    })? as usize;
                    self.part_sizes.clear();
                    self.part_sizes.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_int PartSizes item failed");
                            e
                        })?;
                        self.part_sizes.push(v as usize);
                    }
                }
                "PartASizes" => {
                    let len = match read_nil_or_array_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read PartASizes failed");
                        e
                    })? {
                        None => {
                            self.part_actual_sizes.clear();
                            continue;
                        }
                        Some(n) => n,
                    };
                    self.part_actual_sizes.clear();
                    self.part_actual_sizes.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_int PartASizes item failed");
                            e
                        })?;
                        self.part_actual_sizes.push(v);
                    }
                }
                "PartIdx" => {
                    let len = rmp::decode::read_array_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_array_len PartIdx failed");
                        e
                    })? as usize;
                    self.part_indices.clear();
                    self.part_indices.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let blen = rmp::decode::read_bin_len(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_bin_len PartIdx item failed");
                            e
                        })? as usize;
                        let buf = read_exact_vec(rd, blen).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read PartIdx buf failed");
                            e
                        })?;
                        self.part_indices.push(Bytes::from(buf));
                    }
                }
                "Size" => {
                    let v: i64 = rmp::decode::read_int(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_int Size failed");
                        e
                    })?;
                    self.size = v;
                }
                "MTime" => {
                    let nanos: i64 = rmp::decode::read_int(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read_int MTime failed");
                        e
                    })?;
                    let time = OffsetDateTime::from_unix_timestamp_nanos(nanos as i128).inspect_err(|&e| {
                        tracing::error!(error = %e, "decode_from: from_unix_timestamp_nanos MTime failed");
                    })?;
                    self.mod_time = if time == OffsetDateTime::UNIX_EPOCH {
                        None
                    } else {
                        Some(time)
                    };
                }
                "MetaSys" => {
                    let len = match read_nil_or_map_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read MetaSys failed");
                        e
                    })? {
                        None => {
                            self.meta_sys.clear();
                            continue;
                        }
                        Some(n) => n,
                    };
                    self.meta_sys.clear();
                    self.meta_sys.reserve(prealloc_hint(len));
                    for _ in 0..len {
                        let k_len = rmp::decode::read_str_len(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_str_len MetaSys key failed");
                            e
                        })?;
                        let kbuf = read_exact_vec(rd, k_len as usize).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read MetaSys kbuf failed");
                            e
                        })?;
                        let k = String::from_utf8(kbuf).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: from_utf8 MetaSys key failed");
                            e
                        })?;

                        let blen = rmp::decode::read_bin_len(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_bin_len MetaSys value failed");
                            e
                        })? as usize;
                        let v = read_exact_vec(rd, blen).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read MetaSys value failed");
                            e
                        })?;

                        self.meta_sys.insert(k, v);
                    }
                }
                "MetaUsr" => {
                    let len = match read_nil_or_map_len(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: read MetaUsr failed");
                        e
                    })? {
                        None => {
                            self.meta_user.clear();
                            continue;
                        }
                        Some(n) => n,
                    };
                    self.meta_user.clear();
                    self.meta_user.reserve(prealloc_hint(len.saturating_add(self.meta_sys.len())));
                    for _ in 0..len {
                        let k_len = rmp::decode::read_str_len(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_str_len MetaUsr key failed");
                            e
                        })?;
                        let kbuf = read_exact_vec(rd, k_len as usize).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read MetaUsr kbuf failed");
                            e
                        })?;
                        let k = String::from_utf8(kbuf).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: from_utf8 MetaUsr key failed");
                            e
                        })?;

                        let v_len = rmp::decode::read_str_len(rd).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read_str_len MetaUsr value failed");
                            e
                        })?;
                        let vbuf = read_exact_vec(rd, v_len as usize).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: read MetaUsr vbuf failed");
                            e
                        })?;
                        let v = String::from_utf8(vbuf).map_err(|e| {
                            tracing::error!(error = %e, "decode_from: from_utf8 MetaUsr value failed");
                            e
                        })?;

                        self.meta_user.insert(k, v);
                    }
                }
                other => {
                    // Skip unknown fields for forward compatibility with Go (dc.Skip())
                    tracing::debug!(field = %other, "decode_from: skipping unknown field");
                    skip_msgp_value(rd).map_err(|e| {
                        tracing::error!(error = %e, "decode_from: skip unknown field failed");
                        e
                    })?;
                }
            }
        }

        Ok(())
    }

    pub fn into_fileinfo(&self, volume: &str, path: &str, all_parts: bool) -> Result<FileInfo> {
        self.to_fileinfo_with_part_checksums(volume, path, all_parts, true)
    }

    fn to_fileinfo_with_part_checksums(
        &self,
        volume: &str,
        path: &str,
        all_parts: bool,
        include_part_checksums: bool,
    ) -> Result<FileInfo> {
        Self {
            version_id: self.version_id,
            data_dir: self.data_dir,
            erasure_algorithm: self.erasure_algorithm.clone(),
            erasure_m: self.erasure_m,
            erasure_n: self.erasure_n,
            erasure_block_size: self.erasure_block_size,
            erasure_index: self.erasure_index,
            erasure_dist: self.erasure_dist.clone(),
            bitrot_checksum_algo: self.bitrot_checksum_algo.clone(),
            part_numbers: self.part_numbers.clone(),
            part_etags: if all_parts { self.part_etags.clone() } else { Vec::new() },
            part_sizes: self.part_sizes.clone(),
            part_actual_sizes: self.part_actual_sizes.clone(),
            part_indices: if all_parts { self.part_indices.clone() } else { Vec::new() },
            size: self.size,
            mod_time: self.mod_time,
            meta_sys: self.meta_sys.clone(),
            meta_user: self.meta_user.clone(),
        }
        .into_fileinfo_with_part_checksums(volume, path, all_parts, include_part_checksums)
    }

    fn into_fileinfo_with_part_checksums(
        mut self,
        volume: &str,
        path: &str,
        all_parts: bool,
        include_part_checksums: bool,
    ) -> Result<FileInfo> {
        let version_id = self.version_id.filter(|&vid| !vid.is_nil());
        let meta_sys = std::mem::take(&mut self.meta_sys);

        let parts = if all_parts {
            let n = self.part_numbers.len();
            // Required fields: `part_sizes`/`part_actual_sizes` must match `part_numbers`
            // exactly. These arrays are decoded from independent msgpack length prefixes
            // (`decode_from`), so a truncated/half-written/bitrot xl.meta can leave them
            // shorter (or longer) than `part_numbers`. Indexing without this guard would
            // panic; silently defaulting to 0 would miscompute Content-Length / Range /
            // multipart boundaries and hand corrupt data to the client (worse than an
            // error). `n == 0` preserves the legitimate "no-part object / legacy / empty
            // array" wire (MinIO parity: empty PartNumbers is valid).
            if n != 0 && (self.part_sizes.len() != n || self.part_actual_sizes.len() != n) {
                return Err(Error::FileCorrupt);
            }
            let mut etags = (self.part_etags.len() == n).then(|| self.part_etags.into_iter());
            let mut indices = (self.part_indices.len() == n).then(|| self.part_indices.into_iter());
            let mut parts = Vec::with_capacity(n);

            for i in 0..n {
                // etag/index stay soft-guarded: they are recomputable / optional, an empty
                // PartETags is legitimate MinIO interop, and a length mismatch there does
                // not corrupt returned data.
                parts.push(ObjectPartInfo {
                    number: self.part_numbers[i],
                    size: self.part_sizes[i],
                    actual_size: self.part_actual_sizes[i],
                    etag: etags.as_mut().and_then(Iterator::next).unwrap_or_default(),
                    index: indices.as_mut().and_then(Iterator::next).filter(|idx| !idx.is_empty()),
                    ..Default::default()
                });
            }
            parts
        } else {
            Vec::new()
        };

        let mut metadata = self.meta_user;
        metadata.remove(AMZ_META_UNENCRYPTED_CONTENT_LENGTH);
        metadata.remove(AMZ_META_UNENCRYPTED_CONTENT_MD5);
        if metadata.get(metadata_keys::STORAGE_CLASS).is_some_and(|v| v == "STANDARD") {
            metadata.remove(metadata_keys::STORAGE_CLASS);
        }
        let user_has_internal = metadata.keys().any(|k| is_internal_key(k));
        let erasure = ErasureInfo {
            algorithm: self.erasure_algorithm.as_str().to_owned(),
            data_blocks: self.erasure_m,
            parity_blocks: self.erasure_n,
            block_size: self.erasure_block_size,
            index: self.erasure_index,
            distribution: self.erasure_dist.into_iter().map(usize::from).collect(),
            ..Default::default()
        };
        let part_numbers = self.part_numbers;
        let part_sizes = self.part_sizes;
        Self::finish_fileinfo_from_meta_sys(
            volume,
            path,
            version_id,
            self.data_dir,
            self.mod_time,
            self.size,
            erasure,
            parts,
            part_numbers.len(),
            part_sizes.len(),
            |i, _| (part_numbers[i], part_sizes[i]),
            metadata,
            user_has_internal,
            MetaSysSource::Owned(meta_sys),
            all_parts,
            include_part_checksums,
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn finish_fileinfo_from_meta_sys(
        volume: &str,
        path: &str,
        version_id: Option<Uuid>,
        data_dir: Option<Uuid>,
        mod_time: Option<OffsetDateTime>,
        size: i64,
        erasure: ErasureInfo,
        parts: Vec<ObjectPartInfo>,
        part_nums_len: usize,
        part_sizes_len: usize,
        part_num_and_size: impl Fn(usize, &[ObjectPartInfo]) -> (usize, usize),
        mut metadata: HashMap<String, String>,
        user_has_internal: bool,
        meta_sys: MetaSysSource<'_>,
        all_parts: bool,
        include_part_checksums: bool,
    ) -> Result<FileInfo> {
        let derived_metadata = match &meta_sys {
            MetaSysSource::Borrowed(s) => DerivedInternalMetadata::from_meta_sys_slices(s)?,
            MetaSysSource::Owned(m) => DerivedInternalMetadata::from_meta_sys(m)?,
        };
        let mut has_replication_candidate = user_has_internal;
        let mut has_part_checksums = user_has_internal || derived_metadata.part_checksums.is_some();
        let mut has_upload_integrity = user_has_internal;
        let mut has_shard_or_inline_integrity = user_has_internal;

        let checksum = derived_metadata
            .checksum
            .filter(|checksum| !checksum.is_empty())
            .map(Bytes::copy_from_slice);

        let transition_status = derived_metadata
            .transition_status
            .filter(|value| !value.is_empty())
            .map(|v| String::from_utf8_lossy(v).to_string())
            .unwrap_or_default();
        let transitioned_objname = derived_metadata
            .transitioned_object
            .filter(|value| !value.is_empty())
            .map(|v| String::from_utf8_lossy(v).to_string())
            .unwrap_or_default();
        let transition_version_state = transition_version_state_from_bytes(derived_metadata.transitioned_version_state)?;
        let transition_version = transitioned_version_from_bytes(derived_metadata.transitioned_version, transition_version_state);
        if derived_metadata.transitioned_version_state.is_some() {
            validate_transition_version_state(transition_version_state, transition_version.as_deref())?;
        }
        let transition_version_id = transition_version.as_deref().and_then(|value| Uuid::parse_str(value).ok());
        let transition_tier = derived_metadata
            .transition_tier
            .filter(|value| !value.is_empty())
            .map(|v| String::from_utf8_lossy(v).to_string())
            .unwrap_or_default();

        metadata.reserve(match &meta_sys {
            MetaSysSource::Borrowed(s) => s.len(),
            MetaSysSource::Owned(m) => m.len(),
        });
        let mut fold_entry = |pair: MetaSysPair<'_>| {
            let (k, v) = pair.as_parts();
            let Some(suffix) = strip_internal_prefix_preserving_case(k) else {
                return;
            };
            if !suffix.is_ascii() {
                if has_internal_suffix(k, SUFFIX_TIER_FV_ID) || has_internal_suffix(k, SUFFIX_TIER_FV_MARKER) {
                    return;
                }
                if rustfs_utils::http::eq_slice_ignore_ascii_case(suffix.as_bytes(), SUFFIX_TRANSITIONED_VERSION_ID.as_bytes()) {
                    let val = transition_version_metadata_value(v, transition_version.as_deref());
                    metadata.insert(pair.into_key(), val);
                    return;
                }
                has_replication_candidate = true;
                has_part_checksums = true;
                has_upload_integrity = true;
                has_shard_or_inline_integrity = true;
            } else {
                match suffix.as_bytes().first().map(u8::to_ascii_lowercase) {
                    Some(b't') => {
                        if rustfs_utils::http::eq_slice_ignore_ascii_case(suffix.as_bytes(), SUFFIX_TIER_FV_MARKER.as_bytes()) {
                            return;
                        }
                        if rustfs_utils::http::eq_slice_ignore_ascii_case(
                            suffix.as_bytes(),
                            SUFFIX_TRANSITIONED_VERSION_ID.as_bytes(),
                        ) {
                            let val = transition_version_metadata_value(v, transition_version.as_deref());
                            metadata.insert(pair.into_key(), val);
                            return;
                        }
                    }
                    Some(b'p') => {
                        if rustfs_utils::http::eq_slice_ignore_ascii_case(suffix.as_bytes(), SUFFIX_PURGESTATUS.as_bytes()) {
                            has_replication_candidate = true;
                        } else if rustfs_utils::http::eq_slice_ignore_ascii_case(
                            suffix.as_bytes(),
                            SUFFIX_PART_CHECKSUMS.as_bytes(),
                        ) {
                            has_part_checksums = true;
                        }
                    }
                    Some(b'r') => has_replication_candidate = true,
                    Some(b's') => {
                        if rustfs_utils::http::eq_slice_ignore_ascii_case(
                            suffix.as_bytes(),
                            crate::shard_integrity::SUFFIX_UPLOAD_INTEGRITY.as_bytes(),
                        ) {
                            has_upload_integrity = true;
                        } else if rustfs_utils::http::eq_slice_ignore_ascii_case(
                            suffix.as_bytes(),
                            crate::shard_integrity::SUFFIX_SHARD_INTEGRITY.as_bytes(),
                        ) || rustfs_utils::http::eq_slice_ignore_ascii_case(
                            suffix.as_bytes(),
                            crate::shard_integrity::SUFFIX_INLINE_INTEGRITY.as_bytes(),
                        ) {
                            has_shard_or_inline_integrity = true;
                        }
                    }
                    _ => {}
                }
            }
            let (k_str, v_str) = pair.into_string_pair();
            metadata.insert(k_str, v_str);
        };
        match meta_sys {
            MetaSysSource::Borrowed(s) => {
                for &(k, v) in s {
                    fold_entry(MetaSysPair::Borrowed(k, v));
                }
            }
            MetaSysSource::Owned(m) => {
                for (k, v) in m {
                    fold_entry(MetaSysPair::Owned(k, v));
                }
            }
        }

        let replication_state_internal = if has_replication_candidate {
            get_internal_replication_state(&metadata)
        } else {
            None
        };

        let mut deleted = false;

        if let Some(v) = replication_state_internal.as_ref() {
            if !v.composite_version_purge_status().is_empty() {
                deleted = true;
            }

            let st = v.composite_replication_status();
            if !st.is_empty() {
                metadata.insert(metadata_keys::REPLICATION_STATUS.to_string(), st.to_string());
            }
        }

        let mut file_info = FileInfo {
            version_id,
            erasure,
            data_dir,
            mod_time,
            size,
            name: path.to_string(),
            volume: volume.to_string(),
            parts: if all_parts { parts } else { Vec::new() },
            metadata,
            replication_state_internal,
            deleted,
            checksum,
            transition_status,
            transitioned_objname,
            transition_version_id,
            transition_version,
            transition_version_state,
            transition_tier,
            ..Default::default()
        };
        if all_parts && include_part_checksums && has_part_checksums {
            file_info.hydrate_data_movement_part_checksums()?;
        }
        if part_nums_len != 0
            && has_upload_integrity
            && rustfs_utils::http::contains_key_str(&file_info.metadata, crate::shard_integrity::SUFFIX_UPLOAD_INTEGRITY)
        {
            return Err(Error::FileCorrupt);
        }
        if has_shard_or_inline_integrity
            && let Some(commitments) = crate::shard_integrity::descriptor_from_metadata(&file_info.metadata)?
        {
            let layout = crate::shard_integrity::IntegrityLayout::new(
                file_info.erasure.data_blocks,
                file_info.erasure.parity_blocks,
                file_info.erasure.block_size,
                file_info.uses_legacy_checksum,
            )?;
            if commitments.len() != part_nums_len || commitments.len() != part_sizes_len {
                return Err(Error::FileCorrupt);
            }
            for (i, commitment) in commitments.into_iter().enumerate() {
                let (part_number, part_size) = part_num_and_size(i, &file_info.parts);
                if commitment.layout != layout
                    || usize::try_from(commitment.number).map_err(|_| Error::FileCorrupt)? != part_number
                    || usize::try_from(commitment.size).map_err(|_| Error::FileCorrupt)? != part_size
                {
                    return Err(Error::FileCorrupt);
                }
                if all_parts {
                    file_info.parts[i].integrity = Some(commitment);
                }
            }
        }
        Ok(file_info)
    }

    pub fn set_transition(&mut self, fi: &FileInfo) {
        insert_bytes(&mut self.meta_sys, SUFFIX_TRANSITION_STATUS, fi.transition_status.as_bytes().to_vec());
        insert_bytes(
            &mut self.meta_sys,
            SUFFIX_TRANSITIONED_OBJECTNAME,
            fi.transitioned_objname.as_bytes().to_vec(),
        );
        if let Some(transition_version) = transitioned_version_bytes(fi.transition_version.as_deref(), fi.transition_version_id) {
            insert_bytes(&mut self.meta_sys, SUFFIX_TRANSITIONED_VERSION_ID, transition_version);
        } else {
            remove_bytes(&mut self.meta_sys, SUFFIX_TRANSITIONED_VERSION_ID);
        }
        set_transition_version_state(&mut self.meta_sys, fi.transition_version_state, &fi.metadata);
        insert_bytes(&mut self.meta_sys, SUFFIX_TRANSITION_TIER, fi.transition_tier.as_bytes().to_vec());
        if let Some(destination_id) = get_str(&fi.metadata, SUFFIX_TRANSITION_TIER_DESTINATION_ID) {
            insert_bytes(&mut self.meta_sys, SUFFIX_TRANSITION_TIER_DESTINATION_ID, destination_id.into_bytes());
        }
    }

    pub fn remove_restore_hdrs(&mut self) {
        self.meta_user.remove(metadata_keys::RESTORE);
        self.meta_user.remove(metadata_keys::RESTORE_EXPIRY_DAYS);
        self.meta_user.remove(metadata_keys::RESTORE_REQUEST_DATE);
        remove_bytes(&mut self.meta_sys, SUFFIX_RESTORE_COPYBACK);
        remove_bytes(&mut self.meta_sys, SUFFIX_RESTORE_OPERATION_ID);
        remove_bytes(&mut self.meta_sys, SUFFIX_RESTORE_WORKER_LOCK);
    }

    pub fn uses_data_dir(&self) -> bool {
        if !self.meta_sys.is_empty()
            && self
                .meta_sys
                .get("x-rustfs-internal-transition-status")
                .or_else(|| self.meta_sys.get("x-minio-internal-transition-status"))
                .is_some_and(|status| status.as_slice() == TRANSITION_COMPLETE.as_bytes())
            && get_consistent_bytes(&self.meta_sys, SUFFIX_RESTORE_COPYBACK) != Some(RESTORE_COPYBACK_PROTOCOL_V1.as_bytes())
        {
            return false;
        }

        is_restored_object_on_disk(&self.meta_user)
    }

    pub fn inlinedata(&self) -> bool {
        !self.meta_sys.is_empty() && contains_key_bytes(&self.meta_sys, SUFFIX_INLINE_DATA)
    }

    pub fn reset_inline_data(&mut self) {
        remove_bytes(&mut self.meta_sys, SUFFIX_INLINE_DATA);
    }

    /// Remove restore headers
    pub fn remove_restore_headers(&mut self) {
        // Remove any restore-related metadata
        self.meta_sys.retain(|k, _| !k.starts_with("X-Amz-Restore"));
    }

    /// Builds the free-version cleanup record appended when a transitioned
    /// version is removed from xl.meta. The record keeps the remote tier
    /// identity so the lifecycle worker can issue the idempotent remote delete
    /// and only then remove the record; until then the recovery scan and the
    /// usage scanner keep re-enqueueing it. S3 and lifecycle deletes also
    /// persist a committed tier-journal entry for the same remote delete. The
    /// decommission path copies this record unchanged before source cleanup,
    /// including when the transition state is unknown — see
    /// docs/architecture/decommission-compatibility.md.
    pub fn init_free_version(&self, fi: &FileInfo) -> Result<(FileMetaVersion, bool)> {
        if fi.skip_tier_free_version() {
            return Ok((FileMetaVersion::default(), false));
        }
        if let Some(status) = get_bytes(&self.meta_sys, SUFFIX_TRANSITION_STATUS)
            && status.as_slice() == TRANSITION_COMPLETE.as_bytes()
        {
            let vid = Uuid::parse_str(&fi.tier_free_version_id())?;
            let mut free_entry = FileMetaVersion {
                version_type: VersionType::Delete,
                write_version: 0,
                ..Default::default()
            };
            free_entry.delete_marker = Some(MetaDeleteMarker {
                version_id: Some(vid),
                mod_time: self.mod_time,
                meta_sys: HashMap::<String, Vec<u8>>::new(),
            });

            let delete_marker = free_entry.delete_marker.as_mut().unwrap();

            insert_bytes(&mut delete_marker.meta_sys, SUFFIX_FREE_VERSION, vec![]);

            for suffix in [
                SUFFIX_TRANSITION_TIER,
                SUFFIX_TRANSITIONED_OBJECTNAME,
                SUFFIX_TRANSITIONED_VERSION_ID,
                SUFFIX_TRANSITIONED_VERSION_STATE,
            ] {
                if let Some(v) = get_bytes(&self.meta_sys, suffix) {
                    insert_bytes(&mut delete_marker.meta_sys, suffix, v);
                }
            }
            if contains_key_bytes(&self.meta_sys, SUFFIX_TRANSITION_TIER_DESTINATION_ID) {
                let destination_id = get_consistent_bytes(&self.meta_sys, SUFFIX_TRANSITION_TIER_DESTINATION_ID)
                    .filter(|value| value.len() == 64 && value.iter().all(u8::is_ascii_hexdigit))
                    .ok_or(Error::FileCorrupt)?;
                insert_bytes(
                    &mut delete_marker.meta_sys,
                    SUFFIX_TRANSITION_TIER_DESTINATION_ID,
                    destination_id.to_vec(),
                );
            }
            return Ok((free_entry, true));
        }
        Ok((FileMetaVersion::default(), false))
    }
}

impl From<FileInfo> for MetaObject {
    fn from(value: FileInfo) -> Self {
        let transition_version = transitioned_version_bytes(value.transition_version, value.transition_version_id);
        let has_transition_status = !value.transition_status.is_empty();
        let has_transition_version_state_key = has_transition_status
            && rustfs_utils::http::metadata_compat::contains_key_str(&value.metadata, SUFFIX_TRANSITIONED_VERSION_STATE);

        let parts_len = value.parts.len();
        let mut part_numbers = Vec::with_capacity(parts_len);
        let mut part_etags = Vec::with_capacity(parts_len);
        let mut part_sizes = Vec::with_capacity(parts_len);
        let mut part_actual_sizes = Vec::with_capacity(parts_len);
        let mut part_indices = Vec::with_capacity(parts_len);
        for part in value.parts {
            part_numbers.push(part.number);
            part_etags.push(part.etag);
            part_sizes.push(part.size);
            part_actual_sizes.push(part.actual_size);
            part_indices.push(part.index.unwrap_or_default());
        }

        let extra_sys = usize::from(has_transition_status) * 4
            + usize::from(!value.transitioned_objname.is_empty()) * 2
            + usize::from(transition_version.is_some()) * 2
            + usize::from(!value.transition_tier.is_empty()) * 2
            + usize::from(value.checksum.is_some()) * 2;
        // Up to three entries fit in the first table allocation. Avoid a
        // counting pass when extraction is the only source of entries.
        let internal_count = if extra_sys == 0 && value.metadata.len() <= 3 {
            0
        } else {
            value
                .metadata
                .keys()
                .filter(|key| is_internal_key(key) && !is_skip_meta_key(key))
                .count()
        };
        let mut meta_sys = HashMap::with_capacity(internal_count + extra_sys);
        let mut meta_user = value.metadata;
        for (k, v) in meta_user.extract_if(|key, _| is_internal_key(key)) {
            if !is_skip_meta_key(&k) {
                meta_sys.insert(k, v.into_bytes());
            }
        }
        // Avoid retaining a large sparse table after removing internal metadata.
        if meta_user.len() < meta_user.capacity() / 2 {
            meta_user.shrink_to_fit();
        }

        if has_transition_status {
            insert_bytes(&mut meta_sys, SUFFIX_TRANSITION_STATUS, value.transition_status.into_bytes());
        }

        if !value.transitioned_objname.is_empty() {
            insert_bytes(&mut meta_sys, SUFFIX_TRANSITIONED_OBJECTNAME, value.transitioned_objname.into_bytes());
        }

        if let Some(transition_version) = transition_version {
            insert_bytes(&mut meta_sys, SUFFIX_TRANSITIONED_VERSION_ID, transition_version);
        }
        if has_transition_status {
            apply_transition_version_state(&mut meta_sys, value.transition_version_state, has_transition_version_state_key);
        }

        if !value.transition_tier.is_empty() {
            insert_bytes(&mut meta_sys, SUFFIX_TRANSITION_TIER, value.transition_tier.into_bytes());
        }

        if let Some(content_hash) = value.checksum {
            insert_bytes(&mut meta_sys, SUFFIX_CRC, Vec::from(content_hash));
        }

        Self {
            version_id: value.version_id,
            data_dir: value.data_dir,
            size: value.size,
            mod_time: value.mod_time,
            erasure_algorithm: ErasureAlgo::ReedSolomon,
            erasure_m: value.erasure.data_blocks,
            erasure_n: value.erasure.parity_blocks,
            erasure_block_size: value.erasure.block_size,
            erasure_index: value.erasure.index,
            erasure_dist: value.erasure.distribution.iter().map(|x| *x as u8).collect(),
            bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
            part_numbers,
            part_etags,
            part_sizes,
            part_actual_sizes,
            part_indices,
            meta_sys,
            meta_user,
        }
    }
}

/// Rebuild the structured replication state from its durable internal metadata.
///
/// Mutation paths that update internal replication keys on an existing
/// [`FileInfo`] must use this parser before serializing xl.meta so the metadata
/// map and the structured state cannot diverge.
pub fn get_internal_replication_state(metadata: &HashMap<String, String>) -> Option<ReplicationState> {
    let mut rs = ReplicationState::default();
    let mut has = false;
    let mut has_delete_marker_version_keys = false;

    for (k, v) in metadata.iter() {
        if has_internal_suffix(k, SUFFIX_PURGESTATUS) {
            rs.version_purge_status_internal = Some(v.clone());
            rs.purge_targets = version_purge_statuses_map(v.as_str());
            has = true;
            continue;
        }

        if let Some(sub_key) = strip_internal_prefix_preserving_case(k) {
            if sub_key.eq_ignore_ascii_case(SUFFIX_REPLICA_TIMESTAMP) {
                has = true;
                rs.replica_timestamp = Some(parse_replication_timestamp(v).unwrap_or(OffsetDateTime::UNIX_EPOCH));
            } else if sub_key.eq_ignore_ascii_case(SUFFIX_REPLICA_STATUS) {
                has = true;
                rs.replica_status = ReplicationStatusType::from(v.as_str());
            } else if sub_key.eq_ignore_ascii_case(SUFFIX_REPLICATION_TIMESTAMP) {
                has = true;
                rs.replication_timestamp = Some(parse_replication_timestamp(v).unwrap_or(OffsetDateTime::UNIX_EPOCH))
            } else if sub_key.eq_ignore_ascii_case(SUFFIX_REPLICATION_STATUS) {
                has = true;
                rs.replication_status_internal = Some(v.clone());
                rs.targets = replication_statuses_map(v.as_str());
            } else if sub_key
                .get(..SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX))
            {
                has_delete_marker_version_keys = true;
            } else if let Some(arn) = rustfs_utils::http::internal_key_strip_suffix_prefix(k, SUFFIX_REPLICATION_RESET_ARN_PREFIX)
            {
                has = true;
                // Store the canonical full-header key so the map matches
                // the key `target_reset_header()` produces on the
                // write/lookup side. Storing the bare ARN keyed the map
                // inconsistently (bare on read, full on write), which
                // could drop reset state across merge/reflatten cycles
                // (backlog#799 B16).
                rs.reset_statuses_map
                    .insert(crate::replication::target_reset_header(&arn), v.clone());
            }
        }
    }

    // Re-derive the per-target delete-marker versions from the durable keys.
    // `ReplicationState` skips this map on the wire, so the metadata is the only
    // authority. `corrupt` means the dual internal prefixes disagreed: surface it
    // rather than guessing, so callers fail closed instead of purging the wrong
    // target version.
    if has_delete_marker_version_keys {
        (rs.target_delete_marker_version_ids, rs.target_delete_marker_version_ids_corrupt) =
            target_delete_marker_versions(metadata);
        has |= !rs.target_delete_marker_version_ids.is_empty();
        has |= rs.target_delete_marker_version_ids_corrupt;
    }

    if has { Some(rs) } else { None }
}

#[derive(Serialize, Deserialize, Debug, Clone, Default, PartialEq)]
pub struct MetaDeleteMarker {
    #[serde(rename = "ID")]
    pub version_id: Option<Uuid>, // Version ID for delete marker
    #[serde(rename = "MTime")]
    pub mod_time: Option<OffsetDateTime>, // Object delete marker modified time
    #[serde(rename = "MetaSys")]
    pub meta_sys: HashMap<String, Vec<u8>>, // Delete marker internal metadata
}

impl TryFrom<LegacyMetaV2DeleteMarker> for MetaDeleteMarker {
    type Error = Error;

    fn try_from(value: LegacyMetaV2DeleteMarker) -> std::result::Result<Self, Self::Error> {
        Ok(Self {
            version_id: parse_legacy_uuid_bytes(&value.version_id, "version_id")?,
            mod_time: value.mod_time,
            meta_sys: value.meta_sys,
        })
    }
}

impl MetaDeleteMarker {
    /// Return a deterministic identity for an exact delete-marker body.
    /// MessagePack map order is intentionally excluded from the identity.
    pub fn stable_identity(&self) -> [u8; 32] {
        const DOMAIN: &[u8] = b"rustfs-delete-marker-identity-v1\0";

        let mut hasher = Sha256::new();
        hasher.update(DOMAIN);
        match self.version_id {
            Some(version_id) => {
                hasher.update([1]);
                hasher.update(version_id.as_bytes());
            }
            None => hasher.update([0]),
        }
        match self.mod_time {
            Some(mod_time) => {
                hasher.update([1]);
                hasher.update(mod_time.unix_timestamp_nanos().to_be_bytes());
            }
            None => hasher.update([0]),
        }

        let mut metadata = self.meta_sys.iter().collect::<Vec<_>>();
        metadata.sort_unstable_by(|(left, _), (right, _)| left.as_bytes().cmp(right.as_bytes()));
        hasher.update(u64::try_from(metadata.len()).unwrap_or(u64::MAX).to_be_bytes());
        for (key, value) in metadata {
            hasher.update(u64::try_from(key.len()).unwrap_or(u64::MAX).to_be_bytes());
            hasher.update(key.as_bytes());
            hasher.update(u64::try_from(value.len()).unwrap_or(u64::MAX).to_be_bytes());
            hasher.update(value);
        }
        hasher.finalize().into()
    }

    pub fn free_version(&self) -> bool {
        contains_key_bytes(&self.meta_sys, SUFFIX_FREE_VERSION)
    }

    pub fn into_fileinfo(&self, volume: &str, path: &str, _all_parts: bool) -> Result<FileInfo> {
        let metadata = self
            .meta_sys
            .clone()
            .into_iter()
            .map(|(k, v)| (k, String::from_utf8_lossy(&v).to_string()))
            .collect();
        let replication_state_internal = get_internal_replication_state(&metadata);

        let mut fi = FileInfo {
            version_id: self.version_id.filter(|&vid| !vid.is_nil()),
            name: path.to_string(),
            volume: volume.to_string(),
            deleted: true,
            mod_time: self.mod_time,
            metadata,
            replication_state_internal,
            ..Default::default()
        };

        if self.free_version() {
            fi.set_tier_free_version();
            let derived_metadata = DerivedInternalMetadata::from_meta_sys(&self.meta_sys)?;
            fi.transition_tier = derived_metadata
                .transition_tier
                .filter(|value| !value.is_empty())
                .map(|value| String::from_utf8_lossy(value).to_string())
                .unwrap_or_default();
            fi.transitioned_objname = derived_metadata
                .transitioned_object
                .filter(|value| !value.is_empty())
                .map(|value| String::from_utf8_lossy(value).to_string())
                .unwrap_or_default();
            fi.transition_version_state = transition_version_state_from_bytes(derived_metadata.transitioned_version_state)?;
            fi.transition_version =
                transitioned_version_from_bytes(derived_metadata.transitioned_version, fi.transition_version_state);
            for (key, value) in &self.meta_sys {
                if is_transition_version_metadata_key(key) {
                    fi.metadata
                        .insert(key.to_owned(), transition_version_metadata_value(value, fi.transition_version.as_deref()));
                }
            }
            fi.transition_version_id = fi.transition_version.as_deref().and_then(|value| Uuid::parse_str(value).ok());
            if derived_metadata.transitioned_version_state.is_some() {
                validate_transition_version_state(fi.transition_version_state, fi.transition_version.as_deref())?;
            }
        }

        Ok(fi)
    }

    pub fn encode_to<W: std::io::Write>(&self, wr: &mut W) -> Result<()> {
        self.encode_to_with_meta(wr, true)
    }

    fn encode_to_with_meta<W: std::io::Write>(&self, wr: &mut W, include_meta_sys: bool) -> Result<()> {
        rmp::encode::write_map_len(wr, 3)?;

        // ID
        rmp::encode::write_str(wr, "ID")?;
        rmp::encode::write_bin(wr, self.version_id.unwrap_or_default().as_bytes())?;

        // MTime Unix timestamp nanos
        rmp::encode::write_str(wr, "MTime")?;
        let nanos = self.mod_time.unwrap_or(OffsetDateTime::UNIX_EPOCH).unix_timestamp_nanos();
        rmp::encode::write_sint(wr, nanos as i64)?;

        // MetaSys (sort keys for deterministic xl.meta bytes across heals/restarts)
        rmp::encode::write_str(wr, "MetaSys")?;
        if !include_meta_sys || self.meta_sys.is_empty() {
            rmp::encode::write_map_len(wr, 0)?;
        } else {
            rmp::encode::write_map_len(wr, self.meta_sys.len() as u32)?;
            let mut sorted_meta_sys: Vec<(&String, &Vec<u8>)> = self.meta_sys.iter().collect();
            sorted_meta_sys.sort_unstable_by_key(|(a, _)| *a);
            for (k, v) in sorted_meta_sys {
                rmp::encode::write_str(wr, k)?;
                rmp::encode::write_bin(wr, v)?;
            }
        }

        Ok(())
    }

    pub fn decode_from<R: std::io::Read>(&mut self, rd: &mut R) -> Result<()> {
        let fields = rmp::decode::read_map_len(rd)? as usize;
        self.decode_fields(rd, fields)
    }

    fn decode_fields<R: std::io::Read>(&mut self, rd: &mut R, mut fields: usize) -> Result<()> {
        *self = MetaDeleteMarker::default();
        let mut inline_key = [0u8; MSGP_OBJECT_KEY_STACK_CAP];
        let mut heap_key = Vec::new();

        while fields > 0 {
            fields -= 1;

            let key = read_small_str(rd, &mut inline_key, &mut heap_key)?;

            match key {
                "ID" => {
                    let _ = rmp::decode::read_bin_len(rd)?;
                    let mut buf = [0u8; 16];
                    rd.read_exact(&mut buf)?;
                    let id = Uuid::from_bytes(buf);
                    self.version_id = if id.is_nil() { None } else { Some(id) };
                }
                "MTime" => {
                    let nanos: i64 = rmp::decode::read_int(rd)?;
                    let time = OffsetDateTime::from_unix_timestamp_nanos(nanos as i128)?;
                    self.mod_time = if time == OffsetDateTime::UNIX_EPOCH {
                        None
                    } else {
                        Some(time)
                    };
                }
                "MetaSys" => {
                    let len = rmp::decode::read_map_len(rd)? as usize;
                    self.meta_sys.clear();
                    for _ in 0..len {
                        let k_len = rmp::decode::read_str_len(rd)?;
                        let kbuf = read_exact_vec(rd, k_len as usize)?;
                        let k = String::from_utf8(kbuf)?;

                        let blen = rmp::decode::read_bin_len(rd)? as usize;
                        let v = read_exact_vec(rd, blen)?;

                        self.meta_sys.insert(k, v);
                    }
                }
                other => {
                    // Skip unknown fields for forward compatibility, matching
                    // MetaObject::decode_from. A newer writer's extra keys must not
                    // break decoding of a delete marker (backlog#799 B17).
                    tracing::debug!(field = %other, "MetaDeleteMarker::decode_from: skipping unknown field");
                    skip_msgp_value(rd)?;
                }
            }
        }

        Ok(())
    }

    pub fn unmarshal_msg(&mut self, buf: &[u8]) -> Result<u64> {
        let mut cur = std::io::Cursor::new(buf);
        self.decode_from(&mut cur)?;
        Ok(cur.position())
    }

    pub fn marshal_msg(&self) -> Result<Vec<u8>> {
        let cap = 64 + self.meta_sys.iter().map(|(k, v)| k.len() + v.len() + 6).sum::<usize>();
        let mut wr = Vec::with_capacity(cap);
        self.encode_to(&mut wr)?;
        Ok(wr)
    }

    /// Compute this delete marker's header signature, mirroring MinIO's
    /// `xlMetaV2DeleteMarker.Signature`. See [`FileMetaVersion::get_signature`].
    pub fn get_signature(&self) -> [u8; 4] {
        // MetaSys is order-unstable across disks; fold it in separately.
        let mut crc = hash_deterministic_bytes(&self.meta_sys);
        let mut hasher = Xxh64Writer::new();
        if self.encode_to_with_meta(&mut hasher, false).is_ok() {
            crc ^= hasher.finish();
        }

        fold_signature(crc)
    }
}

impl From<FileInfo> for MetaDeleteMarker {
    fn from(value: FileInfo) -> Self {
        let mut meta_sys = HashMap::new();
        let mut durable_metadata: HashMap<String, (&str, bool)> = HashMap::new();
        for (key, metadata_value) in &value.metadata {
            if !is_internal_key(key) || is_skip_meta_key(key) {
                continue;
            }
            if rustfs_utils::http::internal_key_strip_suffix_prefix(key, SUFFIX_REPLICATION_RESET_ARN_PREFIX).is_some()
                || rustfs_utils::http::internal_key_strip_suffix_prefix(key, SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX)
                    .is_some()
            {
                meta_sys.insert(key.clone(), metadata_value.as_bytes().to_vec());
                continue;
            }
            let Some(suffix) = strip_internal_prefix(key) else {
                continue;
            };
            let rustfs_preferred = key
                .get(..RUSTFS_INTERNAL_PREFIX.len())
                .is_some_and(|prefix| prefix.eq_ignore_ascii_case(RUSTFS_INTERNAL_PREFIX));
            match durable_metadata.entry(suffix) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert((metadata_value, rustfs_preferred));
                }
                std::collections::hash_map::Entry::Occupied(mut entry) if rustfs_preferred && !entry.get().1 => {
                    entry.insert((metadata_value, true));
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
            }
        }
        for (suffix, (metadata_value, _)) in durable_metadata {
            insert_bytes(&mut meta_sys, &suffix, metadata_value.as_bytes().to_vec());
        }
        if value.tier_free_version() {
            insert_bytes(&mut meta_sys, SUFFIX_FREE_VERSION, vec![]);
        }
        if !value.transition_status.is_empty() {
            insert_bytes(&mut meta_sys, SUFFIX_TRANSITION_STATUS, value.transition_status.as_bytes().to_vec());
        }
        if !value.transitioned_objname.is_empty() {
            insert_bytes(
                &mut meta_sys,
                SUFFIX_TRANSITIONED_OBJECTNAME,
                value.transitioned_objname.as_bytes().to_vec(),
            );
        }
        if let Some(transition_version) =
            transitioned_version_bytes(value.transition_version.as_deref(), value.transition_version_id)
        {
            insert_bytes(&mut meta_sys, SUFFIX_TRANSITIONED_VERSION_ID, transition_version);
        }
        if !value.transition_status.is_empty() || value.tier_free_version() {
            set_transition_version_state(&mut meta_sys, value.transition_version_state, &value.metadata);
        }
        if !value.transition_tier.is_empty() {
            insert_bytes(&mut meta_sys, SUFFIX_TRANSITION_TIER, value.transition_tier.as_bytes().to_vec());
        }
        if let Some(state) = value.replication_state_internal.as_ref() {
            persist_delete_marker_replication_state(&mut meta_sys, state);
            persist_reset_statuses(&mut meta_sys, &state.reset_statuses_map);
            persist_target_delete_marker_versions(&mut meta_sys, &state.target_delete_marker_version_ids, &value.metadata);
        }
        Self {
            version_id: value.version_id,
            mod_time: value.mod_time,
            meta_sys,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, Default, Clone, PartialOrd, Ord, Hash)]
pub enum VersionType {
    #[default]
    Invalid = 0,
    Object = 1,
    Delete = 2,
    Legacy = 3,
}

impl VersionType {
    pub fn valid(&self) -> bool {
        matches!(*self, VersionType::Object | VersionType::Delete | VersionType::Legacy)
    }

    pub fn to_u8(&self) -> u8 {
        match self {
            VersionType::Invalid => 0,
            VersionType::Object => 1,
            VersionType::Delete => 2,
            VersionType::Legacy => 3,
        }
    }

    pub fn from_u8(n: u8) -> Self {
        match n {
            1 => VersionType::Object,
            2 => VersionType::Delete,
            3 => VersionType::Legacy,
            _ => VersionType::Invalid,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Default, Clone)]
pub enum ChecksumAlgo {
    #[default]
    Invalid = 0,
    HighwayHash = 1,
}

impl ChecksumAlgo {
    pub fn valid(&self) -> bool {
        *self > ChecksumAlgo::Invalid
    }
    pub fn to_u8(&self) -> u8 {
        match self {
            ChecksumAlgo::Invalid => 0,
            ChecksumAlgo::HighwayHash => 1,
        }
    }
    pub fn from_u8(u: u8) -> Self {
        match u {
            1 => ChecksumAlgo::HighwayHash,
            _ => ChecksumAlgo::Invalid,
        }
    }
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq, PartialOrd, Default, Clone)]
pub enum Flags {
    #[default]
    FreeVersion = 1 << 0,
    UsesDataDir = 1 << 1,
    InlineData = 1 << 2,
}

// mergeXLV2Versions
pub fn merge_file_meta_versions(
    quorum: usize,
    strict: bool,
    requested_versions: usize,
    versions: &[Vec<FileMetaShallowVersion>],
) -> Vec<FileMetaShallowVersion> {
    let streams: Vec<Vec<(&FileMetaVersionHeader, &[u8])>> = versions
        .iter()
        .map(|v| v.iter().map(|ver| (&ver.header, ver.meta.as_slice())).collect())
        .collect();
    merge_file_meta_borrowed_streams(quorum, strict, requested_versions, streams)
}

/// Picks the most common header among the tops that share `latest`'s version
/// id; a tie keeps the header that sorts first (the newest).
fn most_common_header_for_version_id<'a>(
    tops: &[(&'a FileMetaVersionHeader, &'a [u8])],
    mut latest: (&'a FileMetaVersionHeader, &'a [u8]),
    strict: bool,
) -> ((&'a FileMetaVersionHeader, &'a [u8]), usize) {
    let version_id = latest.0.version_id;
    let comparable = |header: &FileMetaVersionHeader| {
        let mut header = header.clone();
        if !strict {
            header.signature = [0; 4];
        }
        header
    };
    let mut counts: HashMap<FileMetaVersionHeader, usize> = HashMap::new();
    for &top in tops {
        if top.0.version_id == version_id {
            *counts.entry(comparable(top.0)).or_insert(0) += 1;
        }
    }
    let mut latest_count = 0;
    for (header, count) in &counts {
        if *count < latest_count || (*count == latest_count && latest.0.sorts_before(header)) {
            continue;
        }
        for &top in tops {
            if comparable(top.0) == *header {
                latest = top;
            }
        }
        latest_count = *count;
    }
    (latest, latest_count)
}

pub(crate) fn merge_file_meta_borrowed_streams(
    mut quorum: usize,
    mut strict: bool,
    requested_versions: usize,
    mut streams: Vec<Vec<(&FileMetaVersionHeader, &[u8])>>,
) -> Vec<FileMetaShallowVersion> {
    let to_shallow = |(header, meta): (&FileMetaVersionHeader, &[u8])| FileMetaShallowVersion {
        header: header.clone(),
        meta: meta.to_vec(),
    };

    if quorum == 0 {
        quorum = 1;
    }

    if streams.len() < quorum || streams.is_empty() {
        return Vec::new();
    }

    if streams.len() == 1 {
        return streams[0].iter().copied().map(to_shallow).collect();
    }

    if quorum == 1 {
        strict = true;
    }

    let mut tops: Vec<(&FileMetaVersionHeader, &[u8])> = Vec::with_capacity(streams.len());

    let mut n_versions = 0;

    let mut merged = Vec::new();
    loop {
        tops.clear();
        let mut top_sig: Option<&FileMetaVersionHeader> = None;
        let mut consistent = true;
        for vers in &streams {
            let Some(&first) = vers.first() else {
                consistent = false;
                continue;
            };
            if let Some(sig) = top_sig {
                consistent = consistent && first.0 == sig;
            } else {
                consistent = true;
                top_sig = Some(first.0);
            }
            tops.push(first);
        }

        // check if done...
        if tops.len() < quorum {
            break;
        }

        let latest: (&FileMetaVersionHeader, &[u8]);
        if consistent {
            latest = tops[0];
            if tops.len() >= quorum {
                merged.push(to_shallow(latest));
                if !latest.0.free_version() {
                    n_versions += 1;
                }
            }
        } else {
            let mut latest_ref = tops[0];
            let mut latest_count = 1;
            let mut settled_by_version_id = false;
            for &ver in &tops[1..] {
                if ver.0 == latest_ref.0 {
                    latest_count += 1;
                    continue;
                }

                if ver.0.sorts_before(latest_ref.0) {
                    if !strict && ver.0.matches_not_strict(latest_ref.0) {
                        latest_count += 1;
                    } else {
                        latest_count = 1;
                    }
                    latest_ref = ver;
                    continue;
                }

                // Mismatch, but older.
                if !strict && ver.0.matches_not_strict(latest_ref.0) {
                    latest_count += 1;
                    continue;
                }

                if ver.0.version_id == latest_ref.0.version_id {
                    (latest_ref, latest_count) = most_common_header_for_version_id(&tops, latest_ref, strict);
                    settled_by_version_id = true;
                    break;
                }
            }
            // Readers return their heads in any order. When every older header
            // sharing the newest header's version id (an interrupted null-version
            // overwrite) came first, the scan above never compared them, and the
            // stream trim below would then drop that older committed generation.
            if !settled_by_version_id
                && tops.iter().any(|ver| {
                    ver.0 != latest_ref.0
                        && ver.0.version_id == latest_ref.0.version_id
                        && (strict || !ver.0.matches_not_strict(latest_ref.0))
                })
            {
                (latest_ref, latest_count) = most_common_header_for_version_id(&tops, latest_ref, strict);
            }
            latest = latest_ref;
            if latest_count >= quorum {
                if !latest.0.free_version() {
                    n_versions += 1;
                }
                merged.push(to_shallow(latest));
            }
        }

        // Remove from all streams up until latest modtime or if selected.
        for vers in &mut streams {
            if let Some(pos) = vers.iter().position(|ver| {
                ver.0.mod_time > latest.0.mod_time
                    || ver.0 == latest.0
                    || latest.0.version_id == ver.0.version_id
                    || merged
                        .iter()
                        .any(|merged_v: &FileMetaShallowVersion| ver.0.version_id == merged_v.header.version_id)
            }) {
                vers.remove(pos);
            }
        }
        if requested_versions > 0 && requested_versions == n_versions {
            merged.extend(streams[0].iter().copied().map(to_shallow));
            break;
        }
    }

    // Sanity check. Enable if duplicates show up.
    // todo
    merged
}

pub fn file_info_from_raw(
    ri: RawFileInfo,
    bucket: &str,
    object: &str,
    read_data: bool,
    include_free_versions: bool,
) -> Result<FileInfo> {
    get_file_info(
        &ri.buf,
        bucket,
        object,
        "",
        FileInfoOpts {
            data: read_data,
            include_free_versions,
            include_part_checksums: true,
        },
    )
}

pub struct FileInfoOpts {
    pub data: bool,
    pub include_free_versions: bool,
    pub include_part_checksums: bool,
}

/// Decode a local file and reuse its buffer for a large inline shard. Limit the
/// retained metadata to 1 KiB and avoid pinning spare capacity on oversized reads.
pub fn get_file_info_from_vec(buf: Vec<u8>, volume: &str, path: &str, version_id: &str, opts: FileInfoOpts) -> Result<FileInfo> {
    // A local read reserves one extra byte for EOF. Keep at most one eighth
    // of the file as metadata, even when the inline shard itself is tiny.
    if !opts.data || buf.len() < 8 * MAX_RETAINED_INLINE_METADATA || buf.capacity() - buf.len() > 1 {
        return get_file_info(&buf, volume, path, version_id, opts);
    }
    let file = Bytes::from(buf);
    FileMeta::decode_fileinfo_from_buf(&file, volume, path, version_id, opts.decode_options(Some(&file)))
}

pub fn get_file_info(buf: &[u8], volume: &str, path: &str, version_id: &str, opts: FileInfoOpts) -> Result<FileInfo> {
    FileMeta::decode_fileinfo_from_buf(buf, volume, path, version_id, opts.decode_options(None))
}

impl FileInfoOpts {
    fn decode_options(self, inline_owner: Option<&Bytes>) -> FileInfoDecodeOptions<'_> {
        FileInfoDecodeOptions {
            read_data: self.data,
            inline_owner,
            include_free_versions: self.include_free_versions,
            all_parts: true,
            include_part_checksums: self.include_part_checksums,
        }
    }
}

async fn read_more<R: AsyncRead + Unpin>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    total_size: usize,
    read_size: usize,
    has_full: bool,
) -> Result<()> {
    use tokio::io::AsyncReadExt;
    let has = buf.len();

    if has >= read_size {
        return Ok(());
    }

    if has_full || read_size > total_size {
        return Err(Error::other(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "Unexpected EOF")));
    }

    let extra = read_size - has;
    if buf.capacity() >= read_size {
        // Extend the buffer if we have enough space.
        buf.resize(read_size, 0);
    } else {
        buf.extend(vec![0u8; extra]);
    }

    reader.read_exact(&mut buf[has..]).await?;
    Ok(())
}

pub async fn read_xl_meta_no_data<R: AsyncRead + Unpin>(reader: &mut R, size: usize) -> Result<Vec<u8>> {
    use tokio::io::AsyncReadExt;

    let mut initial = size;
    let mut has_full = true;

    if initial > META_DATA_READ_DEFAULT {
        initial = META_DATA_READ_DEFAULT;
        has_full = false;
    }

    let mut buf = vec![0u8; initial];
    reader.read_exact(&mut buf).await?;

    let (tmp_buf, major, minor) = FileMeta::check_xl2_v1(&buf)?;

    match major {
        1 => match minor {
            0 => {
                read_more(reader, &mut buf, size, size, has_full).await?;
                Ok(buf)
            }
            // Any later minor keeps this framing; `header_ver` and `meta_ver`
            // gate incompatible payloads. MinIO AIStor writes 1.4.
            1.. => {
                let (sz, tmp_buf) = FileMeta::read_bytes_header(tmp_buf)?;
                let mut want = sz as usize + (buf.len() - tmp_buf.len());

                if minor < 2 {
                    read_more(reader, &mut buf, size, want, has_full).await?;
                    buf.truncate(want);
                    return Ok(buf);
                }

                let want_max = usize::min(want + MSGP_UINT32_SIZE, size);
                read_more(reader, &mut buf, size, want_max, has_full).await?;

                if buf.len() < want {
                    return Err(Error::FileCorrupt);
                }

                // The metadata block is followed by a 5-byte msgp uint32 CRC trailer;
                // a file truncated inside the trailer is corrupt, not a shorter meta.
                let crc_size = 5;
                if buf.len() - want < crc_size {
                    return Err(Error::FileCorrupt);
                }

                want += crc_size;

                buf.truncate(want);
                Ok(buf)
            }
        },
        _ => Err(Error::other(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Unknown major metadata version",
        ))),
    }
}

/// Synchronous twin of [`read_more`].
///
/// Line-for-line mirror of the async version; the only difference is that
/// `reader.read_exact(&mut buf[has..]).await?` becomes the blocking
/// `std::io::Read::read_exact`. std's `read_exact` reports the same
/// `ErrorKind::UnexpectedEof` on a short read as tokio's, so the `?`
/// conversion into [`Error`] is identical. Kept in lockstep with `read_more`
/// so the two paths stay byte-for-byte equivalent (see equivalence tests).
fn read_more_sync<R: std::io::Read>(
    reader: &mut R,
    buf: &mut Vec<u8>,
    total_size: usize,
    read_size: usize,
    has_full: bool,
) -> Result<()> {
    let has = buf.len();

    if has >= read_size {
        return Ok(());
    }

    if has_full || read_size > total_size {
        return Err(Error::other(std::io::Error::new(std::io::ErrorKind::UnexpectedEof, "Unexpected EOF")));
    }

    let extra = read_size - has;
    buf.try_reserve(extra.saturating_add(1)).map_err(Error::other)?;
    std::io::Read::read_to_end(&mut std::io::Read::take(reader, extra as u64), buf)?;
    if buf.len() < read_size {
        return Err(Error::from(std::io::Error::new(
            std::io::ErrorKind::UnexpectedEof,
            "failed to fill whole buffer",
        )));
    }
    Ok(())
}

/// Synchronous twin of [`read_xl_meta_no_data`].
///
/// Byte-for-byte equivalent to the async version for any input: the parsing
/// logic (`check_xl2_v1` / `read_bytes_header` / major-minor branches / `want`
/// computation / 5-byte CRC trailer handling / `truncate` / `FileCorrupt` /
/// `InvalidData` / `UnexpectedEof`) is copied verbatim; only the reads switch
/// from async `read_exact(...).await` to blocking `std::io::Read::read_exact`.
/// This lets a caller fold open+fstat+read into a single `spawn_blocking`
/// closure without changing any observable result.
pub fn read_xl_meta_no_data_sync<R: std::io::Read>(reader: &mut R, size: usize) -> Result<Vec<u8>> {
    let mut initial = size;
    let mut has_full = true;

    if initial > META_DATA_READ_DEFAULT {
        initial = META_DATA_READ_DEFAULT;
        has_full = false;
    }

    let mut buf = Vec::new();
    read_more_sync(reader, &mut buf, size, initial, false)?;

    let (tmp_buf, major, minor) = FileMeta::check_xl2_v1(&buf)?;

    match major {
        1 => match minor {
            0 => {
                read_more_sync(reader, &mut buf, size, size, has_full)?;
                Ok(buf)
            }
            // Any later minor keeps this framing; `header_ver` and `meta_ver`
            // gate incompatible payloads. MinIO AIStor writes 1.4.
            1.. => {
                let (sz, tmp_buf) = FileMeta::read_bytes_header(tmp_buf)?;
                let mut want = sz as usize + (buf.len() - tmp_buf.len());

                if minor < 2 {
                    read_more_sync(reader, &mut buf, size, want, has_full)?;
                    buf.truncate(want);
                    return Ok(buf);
                }

                let want_max = usize::min(want + MSGP_UINT32_SIZE, size);
                read_more_sync(reader, &mut buf, size, want_max, has_full)?;

                if buf.len() < want {
                    return Err(Error::FileCorrupt);
                }

                // The metadata block is followed by a 5-byte msgp uint32 CRC trailer;
                // a file truncated inside the trailer is corrupt, not a shorter meta.
                let crc_size = 5;
                if buf.len() - want < crc_size {
                    return Err(Error::FileCorrupt);
                }

                want += crc_size;

                buf.truncate(want);
                Ok(buf)
            }
        },
        _ => Err(Error::other(std::io::Error::new(
            std::io::ErrorKind::InvalidData,
            "Unknown major metadata version",
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde::Serialize;

    #[test]
    fn object_metadata_reserves_space_for_part_index_payloads() {
        let object = MetaObject {
            part_indices: vec![Bytes::from(vec![0x5a; 4096]), Bytes::from_static(b"second index")],
            ..Default::default()
        };
        let encoded = object.marshal_msg().expect("encode object with part indices");
        assert!(encoded.len() <= object.estimated_encoded_len());
        let mut decoded = MetaObject::default();
        decoded.unmarshal_msg(&encoded).expect("decode object with part indices");
        assert_eq!(decoded.part_indices, object.part_indices);
    }

    #[test]
    fn object_conversion_keeps_user_and_durable_internal_metadata_separate() {
        let mut info = FileInfo::new("key", 2, 1);
        info.set_inline_data();
        info.metadata.insert("Content-Type".to_owned(), "text/plain".to_owned());
        info.metadata.insert("x-amz-meta-user".to_owned(), "value".to_owned());
        info.metadata.insert("X-Minio-Internal-healing".to_owned(), "true".to_owned());
        info.metadata
            .insert("x-rustfs-internal-healing".to_owned(), "true".to_owned());

        let object = MetaObject::from(info);
        assert_eq!(
            object.meta_user,
            HashMap::from([
                ("Content-Type".to_owned(), "text/plain".to_owned()),
                ("x-amz-meta-user".to_owned(), "value".to_owned()),
            ])
        );
        assert_eq!(object.meta_sys.len(), 2);
        assert_eq!(get_consistent_bytes(&object.meta_sys, SUFFIX_INLINE_DATA), Some(b"true".as_slice()));
    }

    #[test]
    fn object_metadata_sort_is_stable_for_inline_and_heap_scratch() {
        let object_for = |keys: Vec<usize>| MetaObject {
            meta_sys: keys
                .iter()
                .map(|key| (format!("x-rustfs-internal-fixture-{key:02}"), key.to_string().into_bytes()))
                .collect(),
            meta_user: keys
                .into_iter()
                .map(|key| (format!("x-amz-meta-fixture-{key:02}"), key.to_string()))
                .collect(),
            ..Default::default()
        };
        for len in [0, 1, INLINE_METADATA_SORT_ENTRIES, INLINE_METADATA_SORT_ENTRIES + 1, 24] {
            let forward = object_for((0..len).collect());
            let reverse = object_for((0..len).rev().collect());
            let encoded = forward.marshal_msg().expect("encode object metadata");
            assert_eq!(encoded, reverse.marshal_msg().expect("encode in reverse insertion order"));

            let mut decoded = MetaObject::default();
            assert_eq!(decoded.unmarshal_msg(&encoded).expect("decode object metadata"), encoded.len() as u64);
            assert_eq!(decoded.meta_sys, forward.meta_sys);
            assert_eq!(decoded.meta_user, forward.meta_user);
        }
    }

    #[test]
    fn delete_marker_conversion_preserves_only_durable_internal_metadata() {
        let mut marker = FileInfo::default();
        marker
            .metadata
            .insert("x-minio-internal-purgestatus".to_string(), "pending".to_string());
        marker
            .metadata
            .insert("x-rustfs-internal-healing".to_string(), "true".to_string());
        marker.metadata.insert("content-type".to_string(), "text/plain".to_string());
        let remote_version_id = Uuid::new_v4();
        marker.transition_version = Some(remote_version_id.to_string());

        let converted = MetaDeleteMarker::from(marker);

        assert_eq!(converted.meta_sys.get("x-rustfs-internal-purgestatus"), Some(&b"pending".to_vec()));
        assert_eq!(converted.meta_sys.get("x-minio-internal-purgestatus"), Some(&b"pending".to_vec()));
        assert_eq!(
            get_bytes(&converted.meta_sys, SUFFIX_TRANSITIONED_VERSION_ID),
            Some(remote_version_id.to_string().into_bytes())
        );
        assert_eq!(
            converted
                .meta_sys
                .get(&format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_TRANSITIONED_VERSION_ID}")),
            Some(&remote_version_id.to_string().into_bytes())
        );
        assert_eq!(
            converted
                .meta_sys
                .get(&format!("{}{SUFFIX_TRANSITIONED_VERSION_ID}", rustfs_utils::http::MINIO_INTERNAL_PREFIX)),
            Some(&remote_version_id.to_string().into_bytes())
        );
        assert!(!converted.meta_sys.contains_key("x-rustfs-internal-healing"));
        assert!(!converted.meta_sys.contains_key("content-type"));
    }

    #[test]
    fn delete_marker_conversion_does_not_lowercase_dynamic_replication_targets() {
        let arn = "arn:rustfs:replication:us-east-1:TenantA:bucket";
        let reset_suffix = format!("{SUFFIX_REPLICATION_RESET_ARN_PREFIX}{arn}");
        let version_suffix = format!("{SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX}{arn}");
        let mut marker = FileInfo::default();
        marker.metadata.insert(
            format!("{}{reset_suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            "2026-08-12T00:00:00Z;COMPLETED".to_string(),
        );
        marker.metadata.insert(
            format!("{}{version_suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            "remote-version".to_string(),
        );
        marker.replication_state_internal = get_internal_replication_state(&marker.metadata);

        let converted = MetaDeleteMarker::from(marker);

        assert!(converted.meta_sys.keys().any(|key| key.ends_with(&reset_suffix)));
        assert!(converted.meta_sys.keys().any(|key| key.ends_with(&version_suffix)));
        assert!(!converted.meta_sys.keys().any(|key| key.contains("tenanta")));

        let mut conflicting = FileInfo::default();
        conflicting
            .metadata
            .insert(format!("{RUSTFS_INTERNAL_PREFIX}{version_suffix}"), "remote-version-a".to_string());
        conflicting.metadata.insert(
            format!("{}{version_suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            "remote-version-b".to_string(),
        );
        conflicting.replication_state_internal = get_internal_replication_state(&conflicting.metadata);
        assert!(
            conflicting
                .replication_state_internal
                .as_ref()
                .is_some_and(|state| state.target_delete_marker_version_ids_corrupt)
        );

        let roundtrip = MetaDeleteMarker::from(conflicting)
            .into_fileinfo("bucket", "object", false)
            .expect("dynamic replication aliases should remain decodable");
        assert!(
            roundtrip
                .replication_state_internal
                .as_ref()
                .is_some_and(|state| state.target_delete_marker_version_ids_corrupt),
            "conflicting dynamic aliases must remain corrupt across persistence"
        );
    }

    #[derive(Serialize)]
    enum LegacyDeleteVersionTypeFixture {
        #[serde(rename = "DeleteMarker")]
        DeleteMarker,
    }

    #[derive(Serialize)]
    struct LegacyDeleteMarkerFixture {
        version_id: Vec<u8>,
        mod_time: Option<OffsetDateTime>,
        meta_sys: HashMap<String, Vec<u8>>,
    }

    #[derive(Serialize)]
    struct LegacyDeleteVersionFixture {
        version_type: LegacyDeleteVersionTypeFixture,
        object: Option<()>,
        delete_marker: Option<LegacyDeleteMarkerFixture>,
        write_version: u64,
    }

    #[derive(Serialize)]
    struct LegacyDeleteMarkerNilFixture {
        version_id: Option<Vec<u8>>,
        mod_time: Option<OffsetDateTime>,
        meta_sys: HashMap<String, Vec<u8>>,
    }

    #[derive(Serialize)]
    struct LegacyDeleteVersionNilFixture {
        version_type: LegacyDeleteVersionTypeFixture,
        object: Option<()>,
        delete_marker: Option<LegacyDeleteMarkerNilFixture>,
        write_version: u64,
    }

    #[derive(Serialize)]
    enum LegacyObjectVersionTypeFixture {
        #[serde(rename = "Object")]
        Object,
    }

    #[derive(Serialize)]
    struct LegacyObjectFixture {
        version_id: Option<Vec<u8>>,
        data_dir: Option<Vec<u8>>,
        erasure_algorithm: String,
        erasure_m: usize,
        erasure_n: usize,
        erasure_block_size: usize,
        erasure_index: usize,
        erasure_dist: Vec<u8>,
        bitrot_checksum_algo: String,
        part_numbers: Vec<usize>,
        part_etags: Vec<String>,
        part_sizes: Vec<usize>,
        part_actual_sizes: Vec<i64>,
        part_indices: Vec<Vec<u8>>,
        size: i64,
        mod_time: Option<OffsetDateTime>,
        meta_sys: HashMap<String, Vec<u8>>,
        meta_user: HashMap<String, String>,
    }

    #[derive(Serialize)]
    struct LegacyObjectVersionFixture {
        version_type: LegacyObjectVersionTypeFixture,
        object: Option<LegacyObjectFixture>,
        delete_marker: Option<()>,
        write_version: u64,
    }

    fn sample_version_id() -> Uuid {
        Uuid::parse_str("01234567-89ab-cdef-0123-456789abcdef").unwrap()
    }

    fn sample_mod_time() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp_nanos(1_705_312_200_123_456_789).unwrap()
    }

    // ----------------------------------------------------------------------
    // backlog#900: MetaObject::into_fileinfo part-array length guard.
    // ----------------------------------------------------------------------

    fn object_with_parts(part_numbers: Vec<usize>, part_sizes: Vec<usize>, part_actual_sizes: Vec<i64>) -> MetaObject {
        MetaObject {
            version_id: Some(sample_version_id()),
            erasure_algorithm: ErasureAlgo::ReedSolomon,
            erasure_m: 2,
            erasure_n: 2,
            erasure_block_size: 1_048_576,
            bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
            part_numbers,
            part_sizes,
            part_actual_sizes,
            mod_time: Some(sample_mod_time()),
            ..Default::default()
        }
    }

    #[test]
    fn into_fileinfo_rejects_short_part_sizes() {
        // part_numbers=2 but part_sizes=1 -> old code indexed self.part_sizes[1] and panicked.
        let obj = object_with_parts(vec![1, 2], vec![10], vec![10, 20]);
        let res = obj.into_fileinfo("bucket", "key", true);
        assert!(matches!(res, Err(Error::FileCorrupt)), "short part_sizes must map to FileCorrupt");
    }

    #[test]
    fn into_fileinfo_rejects_conflicting_derived_internal_aliases() {
        for suffix in [
            SUFFIX_CRC,
            SUFFIX_TRANSITION_STATUS,
            SUFFIX_TRANSITIONED_OBJECTNAME,
            SUFFIX_TRANSITIONED_VERSION_ID,
            SUFFIX_TRANSITIONED_VERSION_STATE,
            SUFFIX_TRANSITION_TIER,
        ] {
            let mut meta_sys = HashMap::from([(format!("{RUSTFS_INTERNAL_PREFIX}{suffix}"), vec![0xff, 1])]);
            meta_sys.insert(format!("{}{suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX), vec![0xfe, 2]);
            let object = MetaObject {
                meta_sys,
                ..Default::default()
            };

            assert_eq!(
                object
                    .into_fileinfo("bucket", "key", false)
                    .expect_err("conflicting aliases must fail closed"),
                Error::FileCorrupt,
                "suffix {suffix}"
            );
        }
    }

    #[test]
    fn into_fileinfo_recovers_noncanonical_binary_checksum_alias() {
        let checksum = vec![0xff, 0x00, 0x80, 0x01];
        let object = MetaObject {
            meta_sys: HashMap::from([("X-Minio-Internal-crc".to_string(), checksum.clone())]),
            ..Default::default()
        };

        let file_info = object
            .into_fileinfo("bucket", "key", false)
            .expect("a single legacy checksum alias should remain readable");

        assert_eq!(file_info.checksum.as_deref(), Some(checksum.as_slice()));
    }

    #[test]
    fn into_fileinfo_prefers_canonical_rewrite_over_stale_mixed_case_alias() {
        let checksum = vec![0xff, 0x00, 0x80, 0x01];
        let mut object = MetaObject {
            meta_sys: HashMap::from([("X-Minio-Internal-crc".to_string(), b"stale".to_vec())]),
            ..Default::default()
        };
        insert_bytes(&mut object.meta_sys, SUFFIX_CRC, checksum.clone());

        let file_info = object
            .into_fileinfo("bucket", "key", false)
            .expect("canonical rewrites should supersede legacy mixed-case aliases");

        assert_eq!(file_info.checksum.as_deref(), Some(checksum.as_slice()));
    }

    #[test]
    fn into_fileinfo_recovers_data_movement_part_checksums() {
        let mut object = object_with_parts(vec![1], vec![16], vec![16]);
        insert_bytes(&mut object.meta_sys, SUFFIX_PART_CHECKSUMS, br#"[[1,[["CRC32C","AAAAAA=="]]]]"#.to_vec());

        let file_info = object
            .into_fileinfo("bucket", "key", true)
            .expect("data movement part checksums should decode");

        assert_eq!(
            file_info.parts[0]
                .checksums
                .as_ref()
                .and_then(|checksums| checksums.get("CRC32C"))
                .map(String::as_str),
            Some("AAAAAA==")
        );

        let mut deferred = object
            .to_fileinfo_with_part_checksums("bucket", "key", true, false)
            .expect("quorum candidates should retain raw checksum metadata");
        assert!(deferred.parts[0].checksums.is_none());
        deferred
            .hydrate_data_movement_part_checksums()
            .expect("the selected candidate should hydrate checksums once");
        assert_eq!(deferred.parts[0].checksums, file_info.parts[0].checksums);

        insert_bytes(&mut object.meta_sys, SUFFIX_PART_CHECKSUMS, b"not-json".to_vec());
        assert_eq!(
            object
                .into_fileinfo("bucket", "key", true)
                .expect_err("malformed data movement part checksums must fail closed"),
            Error::FileCorrupt
        );

        for encoded in [
            br#"[[1,[["CRC32C","AAAAAA=="]]],[1,[["CRC32C","BBBBBB=="]]]]"#.as_slice(),
            br#"[[1,[["CRC32C","AAAAAA=="],["CRC32C","BBBBBB=="]]]]"#.as_slice(),
        ] {
            insert_bytes(&mut object.meta_sys, SUFFIX_PART_CHECKSUMS, encoded.to_vec());
            assert_eq!(
                object
                    .into_fileinfo("bucket", "key", true)
                    .expect_err("duplicate part checksum keys must fail closed"),
                Error::FileCorrupt
            );
        }

        insert_bytes(&mut object.meta_sys, SUFFIX_PART_CHECKSUMS, br#"[[2,[["CRC32C","AAAAAA=="]]]]"#.to_vec());
        assert_eq!(
            object
                .into_fileinfo("bucket", "key", true)
                .expect_err("a sidecar for an unknown part must fail closed"),
            Error::FileCorrupt
        );

        object.meta_sys = HashMap::from([
            (
                format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_PART_CHECKSUMS}"),
                br#"[[1,[["CRC32C","AAAAAA=="]]]]"#.to_vec(),
            ),
            (
                format!("{}{}", rustfs_utils::http::MINIO_INTERNAL_PREFIX, SUFFIX_PART_CHECKSUMS),
                br#"[[1,[["CRC32C","BBBBBB=="]]]]"#.to_vec(),
            ),
        ]);
        assert_eq!(
            object
                .into_fileinfo("bucket", "key", true)
                .expect_err("conflicting sidecar aliases must fail closed"),
            Error::FileCorrupt
        );
    }

    #[test]
    fn into_fileinfo_rejects_short_part_actual_sizes_including_empty() {
        let obj = object_with_parts(vec![1, 2], vec![10, 20], vec![]);
        let res = obj.into_fileinfo("bucket", "key", true);
        assert!(matches!(res, Err(Error::FileCorrupt)), "empty part_actual_sizes must map to FileCorrupt");
    }

    #[test]
    fn into_fileinfo_rejects_over_long_part_sizes() {
        // Strict equality: an over-long array is corrupt too (MinIO would panic on any mismatch).
        let obj = object_with_parts(vec![1], vec![10, 20], vec![10]);
        let res = obj.into_fileinfo("bucket", "key", true);
        assert!(matches!(res, Err(Error::FileCorrupt)), "over-long part_sizes must map to FileCorrupt");
    }

    #[test]
    fn into_fileinfo_all_parts_false_skips_validation() {
        // all_parts=false never enters the parts loop -> Ok, empty parts. Regression guard.
        let obj = object_with_parts(vec![1, 2], vec![10], vec![10, 20]);
        let fi = obj
            .into_fileinfo("bucket", "key", false)
            .expect("all_parts=false must not validate parts");
        assert!(fi.parts.is_empty());
    }

    #[test]
    fn into_fileinfo_healthy_parts_decode_field_by_field() {
        let mut obj = object_with_parts(vec![1, 2], vec![100, 200], vec![111, 222]);
        obj.part_etags = vec!["etag-1".to_string(), "etag-2".to_string()];
        obj.part_indices = vec![Bytes::from_static(b"idx1"), Bytes::new()];

        let fi = obj.into_fileinfo("b", "k", true).expect("healthy parts must decode");
        assert_eq!(fi.parts.len(), 2);
        assert_eq!(fi.parts[0].number, 1);
        assert_eq!(fi.parts[0].size, 100);
        assert_eq!(fi.parts[0].actual_size, 111);
        assert_eq!(fi.parts[0].etag, "etag-1");
        assert_eq!(fi.parts[0].index.as_deref(), Some(&b"idx1"[..]));
        assert_eq!(fi.parts[1].number, 2);
        assert_eq!(fi.parts[1].size, 200);
        assert_eq!(fi.parts[1].actual_size, 222);
        assert_eq!(fi.parts[1].etag, "etag-2");
        assert_eq!(fi.parts[1].index, None); // empty bytes -> None
    }

    #[test]
    fn into_fileinfo_empty_part_numbers_is_valid() {
        // No-part object (empty part_numbers) is legitimate: n==0 -> no guard -> Ok, no parts.
        let obj = object_with_parts(vec![], vec![], vec![]);
        let fi = obj.into_fileinfo("b", "k", true).expect("no-part object must be valid");
        assert!(fi.parts.is_empty());
    }

    #[test]
    fn into_fileinfo_etag_soft_guard_not_regressed() {
        // size/actual match (pass hard guard) but etag length differs -> soft guard: empty etag, not corrupt.
        let mut obj = object_with_parts(vec![1, 2], vec![10, 20], vec![10, 20]);
        obj.part_etags = vec!["only-one".to_string()];
        let fi = obj.into_fileinfo("b", "k", true).expect("etag soft guard must not fail");
        assert_eq!(fi.parts.len(), 2);
        assert_eq!(fi.parts[0].etag, ""); // soft guard: len mismatch -> default empty
    }

    fn sample_header() -> FileMetaVersionHeader {
        FileMetaVersionHeader {
            version_id: Some(sample_version_id()),
            mod_time: Some(sample_mod_time()),
            signature: [0x96, 0x33, 0x4c, 0x78],
            version_type: VersionType::Object,
            flags: 0x06,
            ec_n: 4,
            ec_m: 2,
        }
    }

    fn encode_v1_header(header: &FileMetaVersionHeader) -> Vec<u8> {
        let mut wr = Vec::new();
        rmp::encode::write_array_len(&mut wr, 4).unwrap();
        rmp::encode::write_bin(&mut wr, header.version_id.unwrap().as_bytes()).unwrap();
        rmp::encode::write_i64(&mut wr, header.mod_time.unwrap().unix_timestamp_nanos() as i64).unwrap();
        rmp::encode::write_uint8(&mut wr, header.version_type.to_u8()).unwrap();
        rmp::encode::write_uint8(&mut wr, header.flags).unwrap();
        wr
    }

    fn encode_v2_header(header: &FileMetaVersionHeader) -> Vec<u8> {
        let mut wr = Vec::new();
        rmp::encode::write_array_len(&mut wr, 5).unwrap();
        rmp::encode::write_bin(&mut wr, header.version_id.unwrap().as_bytes()).unwrap();
        rmp::encode::write_i64(&mut wr, header.mod_time.unwrap().unix_timestamp_nanos() as i64).unwrap();
        rmp::encode::write_bin(&mut wr, header.signature.as_slice()).unwrap();
        rmp::encode::write_uint8(&mut wr, header.version_type.to_u8()).unwrap();
        rmp::encode::write_uint8(&mut wr, header.flags).unwrap();
        wr
    }

    fn write_legacy_time(wr: &mut Vec<u8>, ts: OffsetDateTime) {
        wr.push(MSGPACK_EXT8);
        wr.push(12);
        wr.push(MSGPACK_TIME_EXT_LEGACY as u8);
        wr.extend_from_slice(&ts.unix_timestamp().to_be_bytes());
        wr.extend_from_slice(&ts.nanosecond().to_be_bytes());
    }

    fn encode_legacy_v1_body() -> Vec<u8> {
        let mut wr = Vec::new();
        let mod_time = sample_mod_time();

        rmp::encode::write_map_len(&mut wr, 3).unwrap();

        rmp::encode::write_str(&mut wr, "Type").unwrap();
        rmp::encode::write_uint8(&mut wr, VersionType::Legacy.to_u8()).unwrap();

        rmp::encode::write_str(&mut wr, "V1Obj").unwrap();
        rmp::encode::write_map_len(&mut wr, 8).unwrap();

        rmp::encode::write_str(&mut wr, "Version").unwrap();
        rmp::encode::write_str(&mut wr, "1.0.1").unwrap();
        rmp::encode::write_str(&mut wr, "Format").unwrap();
        rmp::encode::write_str(&mut wr, "xl").unwrap();

        rmp::encode::write_str(&mut wr, "Stat").unwrap();
        rmp::encode::write_map_len(&mut wr, 5).unwrap();
        rmp::encode::write_str(&mut wr, "Size").unwrap();
        rmp::encode::write_sint(&mut wr, 11).unwrap();
        rmp::encode::write_str(&mut wr, "ModTime").unwrap();
        write_legacy_time(&mut wr, mod_time);
        rmp::encode::write_str(&mut wr, "Name").unwrap();
        rmp::encode::write_str(&mut wr, "hello.txt").unwrap();
        rmp::encode::write_str(&mut wr, "Dir").unwrap();
        rmp::encode::write_bool(&mut wr, false).unwrap();
        rmp::encode::write_str(&mut wr, "Mode").unwrap();
        rmp::encode::write_u32(&mut wr, 0o644).unwrap();

        rmp::encode::write_str(&mut wr, "Erasure").unwrap();
        rmp::encode::write_map_len(&mut wr, 7).unwrap();
        rmp::encode::write_str(&mut wr, "Algorithm").unwrap();
        rmp::encode::write_str(&mut wr, "ReedSolomon").unwrap();
        rmp::encode::write_str(&mut wr, "DataBlocks").unwrap();
        rmp::encode::write_sint(&mut wr, 4).unwrap();
        rmp::encode::write_str(&mut wr, "ParityBlocks").unwrap();
        rmp::encode::write_sint(&mut wr, 2).unwrap();
        rmp::encode::write_str(&mut wr, "BlockSize").unwrap();
        rmp::encode::write_sint(&mut wr, 1_048_576).unwrap();
        rmp::encode::write_str(&mut wr, "Index").unwrap();
        rmp::encode::write_sint(&mut wr, 1).unwrap();
        rmp::encode::write_str(&mut wr, "Distribution").unwrap();
        rmp::encode::write_array_len(&mut wr, 6).unwrap();
        for value in 1..=6 {
            rmp::encode::write_sint(&mut wr, value).unwrap();
        }
        rmp::encode::write_str(&mut wr, "Checksums").unwrap();
        rmp::encode::write_array_len(&mut wr, 0).unwrap();

        rmp::encode::write_str(&mut wr, "Meta").unwrap();
        rmp::encode::write_map_len(&mut wr, 1).unwrap();
        rmp::encode::write_str(&mut wr, "content-type").unwrap();
        rmp::encode::write_str(&mut wr, "text/plain").unwrap();

        rmp::encode::write_str(&mut wr, "Parts").unwrap();
        rmp::encode::write_array_len(&mut wr, 1).unwrap();
        rmp::encode::write_map_len(&mut wr, 5).unwrap();
        rmp::encode::write_str(&mut wr, "e").unwrap();
        rmp::encode::write_str(&mut wr, "etag-1").unwrap();
        rmp::encode::write_str(&mut wr, "n").unwrap();
        rmp::encode::write_sint(&mut wr, 1).unwrap();
        rmp::encode::write_str(&mut wr, "s").unwrap();
        rmp::encode::write_sint(&mut wr, 11).unwrap();
        rmp::encode::write_str(&mut wr, "as").unwrap();
        rmp::encode::write_sint(&mut wr, 11).unwrap();
        rmp::encode::write_str(&mut wr, "mt").unwrap();
        write_legacy_time(&mut wr, mod_time);

        rmp::encode::write_str(&mut wr, "VersionID").unwrap();
        rmp::encode::write_str(&mut wr, "").unwrap();
        rmp::encode::write_str(&mut wr, "DataDir").unwrap();
        rmp::encode::write_str(&mut wr, "legacy").unwrap();

        rmp::encode::write_str(&mut wr, "v").unwrap();
        rmp::encode::write_uint(&mut wr, 1).unwrap();

        wr
    }

    #[test]
    fn version_header_unmarshal_v1_uses_legacy_layout_defaults() {
        let expected = sample_header();
        let encoded = encode_v1_header(&expected);

        let mut decoded = FileMetaVersionHeader::default();
        decoded.unmarshal_v(1, &encoded).unwrap();

        assert_eq!(decoded.version_id, expected.version_id);
        assert_eq!(decoded.mod_time, expected.mod_time);
        assert_eq!(decoded.version_type, expected.version_type);
        assert_eq!(decoded.flags, expected.flags);
        assert_eq!(decoded.signature, [0; 4]);
        assert_eq!(decoded.ec_n, 0);
        assert_eq!(decoded.ec_m, 0);
    }

    #[test]
    fn version_header_unmarshal_v2_keeps_signature_and_zeroes_ec() {
        let expected = sample_header();
        let encoded = encode_v2_header(&expected);

        let mut decoded = FileMetaVersionHeader::default();
        decoded.unmarshal_v(2, &encoded).unwrap();

        assert_eq!(decoded.version_id, expected.version_id);
        assert_eq!(decoded.mod_time, expected.mod_time);
        assert_eq!(decoded.signature, expected.signature);
        assert_eq!(decoded.version_type, expected.version_type);
        assert_eq!(decoded.flags, expected.flags);
        assert_eq!(decoded.ec_n, 0);
        assert_eq!(decoded.ec_m, 0);
    }

    #[test]
    fn shallow_header_bin_matches_the_messagepack_encoder() -> Result<()> {
        let check = |header: FileMetaVersionHeader| -> Result<()> {
            let mut expected = vec![0xaa];
            rmp::encode::write_bin(&mut expected, &header.marshal_msg()?)?;
            let mut actual = vec![0xaa];
            header.append_bin_to(&mut actual)?;
            assert_eq!(actual, expected, "{header:?}");
            Ok(())
        };

        check(FileMetaVersionHeader::default())?;
        check(sample_header())?;
        for (flags, ec_n, ec_m) in [(127, 127, 127), (128, 1, 2), (3, 128, 4), (5, 6, 128), (255, 255, 255)] {
            check(FileMetaVersionHeader {
                version_id: Some(Uuid::nil()),
                mod_time: Some(OffsetDateTime::from_unix_timestamp_nanos(-1)?),
                version_type: VersionType::Delete,
                flags,
                ec_n,
                ec_m,
                ..sample_header()
            })?;
        }
        Ok(())
    }

    #[test]
    fn version_header_unmarshal_v3_round_trips_current_layout() {
        let expected = sample_header();
        let encoded = expected.marshal_msg().unwrap();

        let mut decoded = FileMetaVersionHeader::default();
        decoded.unmarshal_v(3, &encoded).unwrap();

        assert_eq!(decoded, expected);
    }

    #[test]
    fn legacy_v1_object_body_decodes_into_fileinfo() {
        let encoded = encode_legacy_v1_body();
        let decoded = FileMetaVersion::try_from(encoded.as_slice()).unwrap();

        assert_eq!(decoded.version_type, VersionType::Legacy);
        assert!(decoded.valid());
        assert!(decoded.legacy_object.is_some());

        let fi = decoded.into_fileinfo("bucket", "hello.txt", true).expect("into_fileinfo");
        assert_eq!(fi.volume, "bucket");
        assert_eq!(fi.name, "hello.txt");
        assert_eq!(fi.size, 11);
        assert_eq!(fi.mod_time, Some(sample_mod_time()));
        assert_eq!(fi.mode, Some(0o644));
        assert_eq!(fi.parts.len(), 1);
        assert_eq!(fi.parts[0].etag, "etag-1");
        assert_eq!(fi.parts[0].size, 11);
        assert_eq!(fi.erasure.data_blocks, 4);
        assert_eq!(fi.erasure.parity_blocks, 2);
        assert_eq!(fi.metadata.get("content-type").map(String::as_str), Some("text/plain"));
    }

    #[test]
    fn legacy_meta_v2_delete_marker_decodes_into_delete_fileinfo() {
        let payload = LegacyDeleteVersionFixture {
            version_type: LegacyDeleteVersionTypeFixture::DeleteMarker,
            object: None,
            delete_marker: Some(LegacyDeleteMarkerFixture {
                version_id: sample_version_id().as_bytes().to_vec(),
                mod_time: Some(sample_mod_time()),
                meta_sys: HashMap::from([("x-rustfs-test".to_string(), b"gone".to_vec())]),
            }),
            write_version: 9,
        };
        let encoded = rmp_serde::to_vec_named(&payload).unwrap();

        let decoded = FileMetaVersion::try_from(encoded.as_slice()).unwrap();

        assert_eq!(decoded.version_type, VersionType::Delete);
        assert!(decoded.object.is_none());
        assert!(decoded.delete_marker.is_some());
        assert!(decoded.uses_legacy_checksum);

        let fi = decoded.into_fileinfo("bucket", "gone.txt", true).expect("into_fileinfo");
        assert!(fi.deleted);
        assert_eq!(fi.volume, "bucket");
        assert_eq!(fi.name, "gone.txt");
        assert_eq!(fi.version_id, Some(sample_version_id()));
        assert_eq!(fi.mod_time, Some(sample_mod_time()));
        assert_eq!(fi.metadata.get("x-rustfs-test").map(String::as_str), Some("gone"));
        assert!(fi.uses_legacy_checksum);
    }

    #[test]
    fn legacy_meta_v2_delete_marker_decodes_into_delete_fileinfo_via_struct() {
        let version_id = sample_version_id();
        let mod_time = sample_mod_time();
        let version = LegacyMetaV2Version {
            version_type: LegacyMetaV2VersionType::DeleteMarker,
            object: None,
            delete_marker: Some(LegacyMetaV2DeleteMarker {
                version_id: version_id.as_bytes().to_vec(),
                mod_time: Some(mod_time),
                meta_sys: HashMap::from([("x-minio-internal".to_string(), b"present".to_vec())]),
            }),
            write_version: 7,
        };

        let decoded = FileMetaVersion::try_from(version).unwrap();

        assert_eq!(decoded.version_type, VersionType::Delete);
        assert!(decoded.uses_legacy_checksum);
        assert!(decoded.object.is_none());

        let delete_marker = decoded.delete_marker.as_ref().expect("delete marker should be decoded");
        assert_eq!(delete_marker.version_id, Some(version_id));
        assert_eq!(delete_marker.mod_time, Some(mod_time));

        let fi = decoded.into_fileinfo("bucket", "deleted.txt", true).expect("into_fileinfo");
        assert!(fi.deleted);
        assert_eq!(fi.version_id, Some(version_id));
        assert_eq!(fi.mod_time, Some(mod_time));
        assert_eq!(fi.metadata.get("x-minio-internal").map(String::as_str), Some("present"));
    }

    #[test]
    fn legacy_meta_v2_delete_marker_rejects_invalid_uuid_bytes() {
        let payload = LegacyDeleteVersionFixture {
            version_type: LegacyDeleteVersionTypeFixture::DeleteMarker,
            object: None,
            delete_marker: Some(LegacyDeleteMarkerFixture {
                version_id: vec![7; 15],
                mod_time: Some(sample_mod_time()),
                meta_sys: HashMap::new(),
            }),
            write_version: 10,
        };
        let encoded = rmp_serde::to_vec_named(&payload).unwrap();

        let err = FileMetaVersion::try_from(encoded.as_slice()).expect_err("invalid legacy delete marker UUID must fail");
        assert!(err.to_string().contains("legacy version_id must be 16 bytes"));
    }

    #[test]
    fn legacy_meta_v2_delete_marker_rejects_invalid_uuid_bytes_via_struct() {
        let err = MetaDeleteMarker::try_from(LegacyMetaV2DeleteMarker {
            version_id: vec![1, 2, 3],
            mod_time: Some(sample_mod_time()),
            meta_sys: HashMap::new(),
        })
        .expect_err("invalid legacy delete-marker version ids should be rejected");

        assert!(err.to_string().contains("legacy version_id must be 16 bytes"));
    }

    #[test]
    fn legacy_meta_v2_object_accepts_nil_uuid_fields() {
        let payload = LegacyObjectVersionFixture {
            version_type: LegacyObjectVersionTypeFixture::Object,
            object: Some(LegacyObjectFixture {
                version_id: None,
                data_dir: None,
                erasure_algorithm: "ReedSolomon".to_string(),
                erasure_m: 2,
                erasure_n: 4,
                erasure_block_size: 1_048_576,
                erasure_index: 1,
                erasure_dist: vec![1, 2, 3, 4, 5, 6],
                bitrot_checksum_algo: "HighwayHash".to_string(),
                part_numbers: vec![1],
                part_etags: vec!["etag-1".to_string()],
                part_sizes: vec![11],
                part_actual_sizes: vec![11],
                part_indices: vec![Vec::new()],
                size: 11,
                mod_time: Some(sample_mod_time()),
                meta_sys: HashMap::new(),
                meta_user: HashMap::from([("content-type".to_string(), "text/plain".to_string())]),
            }),
            delete_marker: None,
            write_version: 3,
        };
        let encoded = rmp_serde::to_vec_named(&payload).unwrap();

        let decoded = FileMetaVersion::try_from(encoded.as_slice()).unwrap();
        let object = decoded.object.as_ref().expect("object should be decoded");

        assert_eq!(decoded.version_type, VersionType::Object);
        assert!(decoded.uses_legacy_checksum);
        assert_eq!(object.version_id, None);
        assert_eq!(object.data_dir, None);

        let fi = decoded
            .into_fileinfo("bucket", "legacy-nil.txt", true)
            .expect("into_fileinfo");
        assert_eq!(fi.version_id, None);
        assert_eq!(fi.data_dir, None);
        assert_eq!(fi.metadata.get("content-type").map(String::as_str), Some("text/plain"));
    }

    #[test]
    fn legacy_meta_v2_delete_marker_accepts_nil_version_id() {
        let payload = LegacyDeleteVersionNilFixture {
            version_type: LegacyDeleteVersionTypeFixture::DeleteMarker,
            object: None,
            delete_marker: Some(LegacyDeleteMarkerNilFixture {
                version_id: None,
                mod_time: Some(sample_mod_time()),
                meta_sys: HashMap::from([("x-rustfs-test".to_string(), b"gone".to_vec())]),
            }),
            write_version: 11,
        };
        let encoded = rmp_serde::to_vec_named(&payload).unwrap();

        let decoded = FileMetaVersion::try_from(encoded.as_slice()).unwrap();
        let delete_marker = decoded.delete_marker.as_ref().expect("delete marker should be decoded");

        assert_eq!(decoded.version_type, VersionType::Delete);
        assert!(decoded.uses_legacy_checksum);
        assert_eq!(delete_marker.version_id, None);
        assert_eq!(delete_marker.mod_time, Some(sample_mod_time()));

        let fi = decoded.into_fileinfo("bucket", "deleted.txt", true).expect("into_fileinfo");
        assert!(fi.deleted);
        assert_eq!(fi.version_id, None);
        assert_eq!(fi.mod_time, Some(sample_mod_time()));
        assert_eq!(fi.metadata.get("x-rustfs-test").map(String::as_str), Some("gone"));
    }

    #[test]
    fn decode_data_dir_from_meta_extracts_v2_object_fast_path() {
        let data_dir = Uuid::new_v4();
        let version = FileMetaVersion {
            version_type: VersionType::Object,
            object: Some(MetaObject {
                version_id: Some(Uuid::new_v4()),
                data_dir: Some(data_dir),
                erasure_algorithm: ErasureAlgo::ReedSolomon,
                erasure_m: 2,
                erasure_n: 4,
                erasure_block_size: 1024 * 1024,
                erasure_index: 1,
                erasure_dist: vec![1, 2, 3, 4, 5, 6],
                bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
                size: 64 * 1024,
                mod_time: Some(OffsetDateTime::now_utc()),
                ..Default::default()
            }),
            ..Default::default()
        };

        let encoded = version.marshal_msg().expect("marshal");
        let decoded = FileMetaVersion::decode_data_dir_from_meta(&encoded).expect("decode data_dir");
        assert_eq!(decoded, Some(data_dir));
    }

    fn make_meta_object_with_sys(meta_sys: HashMap<String, Vec<u8>>) -> MetaObject {
        MetaObject {
            erasure_algorithm: ErasureAlgo::ReedSolomon,
            erasure_m: 2,
            erasure_n: 4,
            erasure_block_size: 1_048_576,
            erasure_index: 1,
            erasure_dist: vec![1, 2, 3, 4, 5, 6],
            bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
            meta_sys,
            ..Default::default()
        }
    }

    #[test]
    fn meta_object_transition_version_id_absent_yields_none() {
        let fi = make_meta_object_with_sys(HashMap::new())
            .into_fileinfo("b", "k", false)
            .expect("into_fileinfo");
        assert_eq!(fi.transition_version_id, None);
    }

    #[test]
    fn meta_object_transition_version_id_empty_bytes_yields_none() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, vec![]);
        let fi = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect("into_fileinfo");
        assert_eq!(fi.transition_version_id, None);
        assert_eq!(get_str(&fi.metadata, SUFFIX_TRANSITIONED_VERSION_ID), Some(String::new()));
    }

    #[test]
    fn meta_object_transition_version_id_nil_uuid_yields_none() {
        // Regression: old code used unwrap_or_default() which turned nil bytes into Some(Uuid::nil())
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, Uuid::nil().as_bytes().to_vec());
        let fi = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect("into_fileinfo");
        assert_eq!(fi.transition_version_id, None);
        assert!(
            get_str(&fi.metadata, SUFFIX_TRANSITIONED_VERSION_ID).is_some_and(|value| !value.is_empty()),
            "nil UUID bytes must remain distinguishable from an empty MinIO version"
        );
    }

    #[test]
    fn meta_object_transition_version_id_valid_uuid_round_trips() {
        let id = sample_version_id();
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, id.as_bytes().to_vec());
        let fi = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect("into_fileinfo");
        assert_eq!(fi.transition_version_id, Some(id));
        assert_eq!(fi.transition_version, Some(id.to_string()));
        assert_eq!(fi.transition_version_state, TransitionVersionState::Unknown);
        assert_eq!(get_str(&fi.metadata, SUFFIX_TRANSITIONED_VERSION_ID), Some(id.to_string()));
    }

    #[test]
    fn meta_object_transition_exact_rejects_legacy_raw_uuid_encoding() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, sample_version_id().as_bytes().to_vec());
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_STATE, b"exact".to_vec());

        let err = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect_err("exact remote versions must use their UTF-8 provider representation");

        assert_eq!(err, Error::FileCorrupt);
    }

    #[test]
    fn meta_object_transition_version_id_mixed_case_alias_is_recovered() {
        let id = sample_version_id();
        let sys = HashMap::from([("X-Minio-Internal-transitioned-versionID".to_string(), id.as_bytes().to_vec())]);
        let fi = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect("a legacy mixed-case transition version alias should decode");

        assert_eq!(fi.transition_version_id, Some(id));
        assert_eq!(fi.transition_version, Some(id.to_string()));
    }

    #[test]
    fn meta_object_transition_version_id_opaque_text_is_preserved() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, b"opaque-generation-42".to_vec());
        let fi = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect("opaque transition version id must decode");
        assert_eq!(fi.transition_version_id, None);
        assert_eq!(fi.transition_version.as_deref(), Some("opaque-generation-42"));
        assert_eq!(fi.transition_version_state, TransitionVersionState::Unknown);
    }

    #[test]
    fn meta_object_transition_version_state_explicit_unknown_is_not_legacy_missing() {
        let mut metadata = HashMap::new();
        rustfs_utils::http::metadata_compat::insert_str(
            &mut metadata,
            SUFFIX_TRANSITIONED_VERSION_STATE,
            TransitionVersionState::Unknown.as_str().to_string(),
        );
        let fi = FileInfo {
            transition_status: "complete".to_string(),
            transition_version_state: TransitionVersionState::Unknown,
            metadata,
            ..Default::default()
        };

        let object = MetaObject::from(fi);
        assert_eq!(
            get_consistent_bytes(&object.meta_sys, SUFFIX_TRANSITIONED_VERSION_STATE),
            Some(b"unknown".as_slice())
        );
        let decoded = object
            .into_fileinfo("b", "k", false)
            .expect("explicit unknown state should decode");
        assert_eq!(decoded.transition_version_state, TransitionVersionState::Unknown);
        assert_eq!(
            rustfs_utils::http::metadata_compat::get_consistent_str(&decoded.metadata, SUFFIX_TRANSITIONED_VERSION_STATE,),
            Some("unknown")
        );
    }

    #[test]
    fn object_conversion_reuses_owned_transition_version_bytes() {
        let version = "opaque-remote-generation".to_owned();
        let storage = version.as_ptr();
        let info = FileInfo {
            transition_version: Some(version),
            transition_version_id: Some(Uuid::from_u128(7)),
            ..Default::default()
        };

        let object = MetaObject::from(info);
        assert_eq!(
            get_consistent_bytes(&object.meta_sys, SUFFIX_TRANSITIONED_VERSION_ID),
            Some(b"opaque-remote-generation".as_slice()),
        );
        assert!(object.meta_sys.values().any(|value| value.as_ptr() == storage));
    }

    #[test]
    fn meta_object_transition_version_state_exact_round_trips_dual_keys() {
        let id = sample_version_id();
        let expected_version = id.to_string();
        let fi = FileInfo {
            transition_status: "complete".to_string(),
            transition_version: Some(expected_version.clone()),
            transition_version_state: TransitionVersionState::Exact,
            ..Default::default()
        };

        let object = MetaObject::from(fi);
        assert_eq!(
            object
                .meta_sys
                .get(&format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_TRANSITIONED_VERSION_STATE}"))
                .map(Vec::as_slice),
            Some(b"exact".as_slice())
        );
        assert_eq!(
            object
                .meta_sys
                .get(&format!(
                    "{}{SUFFIX_TRANSITIONED_VERSION_STATE}",
                    rustfs_utils::http::MINIO_INTERNAL_PREFIX
                ))
                .map(Vec::as_slice),
            Some(b"exact".as_slice())
        );
        let persisted_version = get_consistent_bytes(&object.meta_sys, SUFFIX_TRANSITIONED_VERSION_ID);
        assert_eq!(
            transitioned_version_from_bytes(persisted_version, TransitionVersionState::Unknown)
                .and_then(|value| Uuid::parse_str(&value).ok()),
            Some(id),
            "UUID exact writes must remain readable by the legacy UUID consumer"
        );
        let decoded = object.into_fileinfo("b", "k", false).expect("exact state should round trip");
        assert_eq!(decoded.transition_version_state, TransitionVersionState::Exact);
        assert_eq!(decoded.transition_version.as_deref(), Some(expected_version.as_str()));
    }

    #[test]
    fn meta_object_transition_version_state_exact_preserves_sixteen_byte_opaque_text() {
        let expected_version = "opaque.wasabi_01";
        assert_eq!(expected_version.len(), 16);
        let fi = FileInfo {
            transition_status: "complete".to_string(),
            transition_version: Some(expected_version.to_string()),
            transition_version_state: TransitionVersionState::Exact,
            ..Default::default()
        };

        let decoded = MetaObject::from(fi)
            .into_fileinfo("b", "k", false)
            .expect("exact opaque transition version should round trip");

        assert_eq!(decoded.transition_version.as_deref(), Some(expected_version));
        assert_eq!(decoded.transition_version_id, None);
        assert_eq!(decoded.transition_version_state, TransitionVersionState::Exact);
    }

    #[test]
    fn set_transition_known_disabled_removes_stale_version_dual_keys() {
        let mut meta_sys = HashMap::new();
        insert_bytes(&mut meta_sys, SUFFIX_TRANSITIONED_VERSION_ID, b"stale-legacy-version".to_vec());
        let mut object = make_meta_object_with_sys(meta_sys);
        object.set_transition(&FileInfo {
            transition_status: TRANSITION_COMPLETE.to_string(),
            transitioned_objname: "remote/object".to_string(),
            transition_version_state: TransitionVersionState::KnownDisabled,
            transition_tier: "WARM".to_string(),
            ..Default::default()
        });

        assert_eq!(get_bytes(&object.meta_sys, SUFFIX_TRANSITIONED_VERSION_ID), None);
        assert!(
            !object
                .meta_sys
                .contains_key(&format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_TRANSITIONED_VERSION_ID}"))
        );
        assert!(
            !object
                .meta_sys
                .contains_key(&format!("{}{SUFFIX_TRANSITIONED_VERSION_ID}", rustfs_utils::http::MINIO_INTERNAL_PREFIX))
        );
        let decoded = object
            .into_fileinfo("b", "k", false)
            .expect("known-disabled transition must remain readable after replacing stale metadata");
        assert_eq!(decoded.transition_version, None);
        assert_eq!(decoded.transition_version_state, TransitionVersionState::KnownDisabled);
    }

    #[test]
    fn meta_object_transition_version_state_conflict_fails_closed() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, sample_version_id().as_bytes().to_vec());
        sys.insert(format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_TRANSITIONED_VERSION_STATE}"), b"exact".to_vec());
        sys.insert(
            format!("{}{SUFFIX_TRANSITIONED_VERSION_STATE}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            b"known-disabled".to_vec(),
        );

        make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect_err("conflicting state keys must fail closed");
    }

    #[test]
    fn meta_object_transition_version_id_invalid_utf8_yields_none() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, vec![0xff]);
        let fi = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect("invalid transition version bytes must not fail the object read");
        assert_eq!(fi.transition_version_id, None);
        assert_eq!(fi.transition_version, None);
        assert!(
            get_str(&fi.metadata, SUFFIX_TRANSITIONED_VERSION_ID).is_some_and(|value| !value.is_empty()),
            "invalid raw bytes must remain distinguishable from an empty MinIO version"
        );
    }

    #[test]
    fn meta_object_transition_version_id_unsafe_text_yields_none() {
        for value in [b"opaque\0version".to_vec(), vec![b'x'; MAX_TRANSITION_VERSION_LEN + 1]] {
            let mut sys = HashMap::new();
            insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, value);
            let fi = make_meta_object_with_sys(sys)
                .into_fileinfo("b", "k", false)
                .expect("unsafe transition version text must not fail the object read");
            assert_eq!(fi.transition_version_id, None);
            assert_eq!(fi.transition_version, None);
        }
    }

    #[test]
    fn meta_object_transition_version_id_minio_string_form_is_recovered() {
        // MinIO-migrated tiered objects store the remote tier's version id as a
        // UUID string, not 16 raw bytes; recover it instead of dropping it.
        let id = sample_version_id();
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, id.to_string().into_bytes());
        let fi = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect("string-form transition version id must decode");
        assert_eq!(fi.transition_version_id, Some(id));
        assert_eq!(fi.transition_version, Some(id.to_string()));
    }

    #[test]
    fn delete_marker_free_version_transition_version_id_nil_uuid_yields_none() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_FREE_VERSION, vec![]);
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, Uuid::nil().as_bytes().to_vec());
        let fi = MetaDeleteMarker {
            version_id: None,
            mod_time: None,
            meta_sys: sys,
        }
        .into_fileinfo("b", "k", false)
        .expect("nil tier version should remain an absent remote version");
        assert_eq!(fi.transition_version_id, None);
        assert!(
            get_str(&fi.metadata, SUFFIX_TRANSITIONED_VERSION_ID).is_some_and(|value| !value.is_empty()),
            "nil UUID bytes must remain distinguishable from an empty MinIO version"
        );
    }

    #[test]
    fn delete_marker_free_version_transition_version_id_valid_uuid_round_trips() {
        let id = sample_version_id();
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_FREE_VERSION, vec![]);
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, id.as_bytes().to_vec());
        let fi = MetaDeleteMarker {
            version_id: None,
            mod_time: None,
            meta_sys: sys,
        }
        .into_fileinfo("b", "k", false)
        .expect("legacy binary UUID tier version should decode");
        assert_eq!(fi.transition_version_id, Some(id));
        assert_eq!(fi.transition_version, Some(id.to_string()));
        assert_eq!(get_str(&fi.metadata, SUFFIX_TRANSITIONED_VERSION_ID), Some(id.to_string()));
    }

    #[test]
    fn delete_marker_free_version_transition_version_id_opaque_text_is_preserved() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_FREE_VERSION, vec![]);
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, b"opaque-generation-42".to_vec());
        insert_bytes(&mut sys, SUFFIX_TRANSITION_TIER, b"WARM".to_vec());
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_OBJECTNAME, b"remote-object".to_vec());
        let fi = MetaDeleteMarker {
            version_id: Some(sample_version_id()),
            mod_time: Some(sample_mod_time()),
            meta_sys: sys,
        }
        .into_fileinfo("b", "k", false)
        .expect("opaque tier version should remain readable");

        assert_eq!(fi.transition_version_id, None);
        assert_eq!(fi.transition_version.as_deref(), Some("opaque-generation-42"));
        fi.validate_for_metadata_read()
            .expect("free-version record with an opaque tier id must remain readable");
    }

    #[test]
    fn delete_marker_free_version_transition_version_id_minio_string_form_is_recovered() {
        // MinIO stores the tier version id as a UUID string; recover it.
        let id = sample_version_id();
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_FREE_VERSION, vec![]);
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_VERSION_ID, id.to_string().into_bytes());
        insert_bytes(&mut sys, SUFFIX_TRANSITION_TIER, b"WARM".to_vec());
        insert_bytes(&mut sys, SUFFIX_TRANSITIONED_OBJECTNAME, b"remote-object".to_vec());
        let fi = MetaDeleteMarker {
            version_id: Some(sample_version_id()),
            mod_time: Some(sample_mod_time()),
            meta_sys: sys,
        }
        .into_fileinfo("b", "k", false)
        .expect("mixed-case tier aliases should decode");

        assert_eq!(fi.transition_version_id, Some(id));
        assert_eq!(fi.transition_version, Some(id.to_string()));
    }

    #[test]
    fn delete_marker_free_version_recovers_mixed_case_transition_aliases() {
        let id = sample_version_id();
        let id_text = id.to_string();
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_FREE_VERSION, vec![]);
        for (suffix, value) in [
            (SUFFIX_TRANSITIONED_VERSION_ID, id_text.as_bytes()),
            (SUFFIX_TRANSITIONED_VERSION_STATE, b"exact".as_slice()),
            (SUFFIX_TRANSITION_TIER, b"WARM".as_slice()),
            (SUFFIX_TRANSITIONED_OBJECTNAME, b"remote-object".as_slice()),
        ] {
            sys.insert(format!("X-Minio-Internal-{suffix}"), value.to_vec());
        }

        let fi = MetaDeleteMarker {
            version_id: Some(sample_version_id()),
            mod_time: Some(sample_mod_time()),
            meta_sys: sys,
        }
        .into_fileinfo("b", "k", false)
        .expect("mixed-case tier aliases should decode");

        assert_eq!(fi.transition_version_id, Some(id));
        assert_eq!(fi.transition_version, Some(id.to_string()));
        assert_eq!(fi.transition_version_state, TransitionVersionState::Exact);
        assert_eq!(fi.transition_tier, "WARM");
        assert_eq!(fi.transitioned_objname, "remote-object");
    }

    #[test]
    fn delete_marker_free_version_rejects_conflicting_transition_aliases() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_FREE_VERSION, vec![]);
        sys.insert(
            format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_TRANSITIONED_VERSION_ID}"),
            b"source-version".to_vec(),
        );
        sys.insert(
            format!("{}{}", rustfs_utils::http::MINIO_INTERNAL_PREFIX, SUFFIX_TRANSITIONED_VERSION_ID),
            b"target-version".to_vec(),
        );

        let err = MetaDeleteMarker {
            version_id: Some(sample_version_id()),
            mod_time: Some(sample_mod_time()),
            meta_sys: sys,
        }
        .into_fileinfo("b", "k", false)
        .expect_err("conflicting transition aliases must fail closed");

        assert_eq!(err, Error::FileCorrupt);
    }

    #[test]
    fn meta_object_transition_version_state_mixed_case_alias_conflict_fails_closed() {
        let sys = HashMap::from([
            (
                format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_TRANSITIONED_VERSION_STATE}"),
                b"unknown".to_vec(),
            ),
            ("X-Minio-Internal-transitioned-version-state".to_string(), b"exact".to_vec()),
        ]);

        let err = make_meta_object_with_sys(sys)
            .into_fileinfo("b", "k", false)
            .expect_err("mixed-case transition state aliases must agree");

        assert_eq!(err, Error::FileCorrupt);
    }

    #[test]
    fn version_header_sorts_before_prefers_object_over_delete_marker_on_equal_mod_time() {
        let object = FileMetaVersionHeader {
            version_id: Some(Uuid::from_u128(1)),
            mod_time: Some(sample_mod_time()),
            version_type: VersionType::Object,
            ..Default::default()
        };
        let delete_marker = FileMetaVersionHeader {
            version_id: Some(Uuid::from_u128(2)),
            version_type: VersionType::Delete,
            ..object
        };

        // With equal mod_time the tie is broken by "prefer lower types":
        // Object (1) sorts before Delete (2), regardless of version_id.
        assert!(object.sorts_before(&delete_marker));
        assert!(!delete_marker.sorts_before(&object));
    }

    #[test]
    fn version_header_sorts_before_equal_mod_time_is_deterministic_and_antisymmetric() {
        let a = FileMetaVersionHeader {
            version_id: Some(Uuid::from_u128(1)),
            mod_time: Some(sample_mod_time()),
            version_type: VersionType::Object,
            ..Default::default()
        };
        let b = FileMetaVersionHeader {
            version_id: Some(Uuid::from_u128(2)),
            ..a.clone()
        };

        // Equal mod_time and version_type: the higher version_id sorts first,
        // and exactly one of the two orderings holds so merge sees a stable
        // total order for distinct headers.
        assert!(b.sorts_before(&a));
        assert!(!a.sorts_before(&b));
        assert_ne!(a.sorts_before(&b), b.sorts_before(&a));

        // A header never sorts before an identical header.
        assert!(!a.sorts_before(&a.clone()));
    }

    #[test]
    fn version_header_sorts_before_breaks_signature_tie_before_version_id() {
        // Two same-type Object headers with equal mod_time but differing
        // signature and version_id. Matching MinIO's sortsBefore, the higher
        // signature wins the tie ahead of the version_id comparison, even when
        // version_id would order the two the other way.
        let lower_sig_higher_id = FileMetaVersionHeader {
            version_id: Some(Uuid::from_u128(2)),
            mod_time: Some(sample_mod_time()),
            version_type: VersionType::Object,
            signature: [0x00, 0x00, 0x00, 0x01],
            ..Default::default()
        };
        let higher_sig_lower_id = FileMetaVersionHeader {
            version_id: Some(Uuid::from_u128(1)),
            signature: [0x00, 0x00, 0x00, 0x02],
            ..lower_sig_higher_id.clone()
        };

        assert!(higher_sig_lower_id.sorts_before(&lower_sig_higher_id));
        assert!(!lower_sig_higher_id.sorts_before(&higher_sig_lower_id));
    }

    #[test]
    fn version_header_sorts_before_version_id_only_breaks_signature_tie() {
        // Equal mod_time, version_type, and signature: only then does version_id
        // decide, and the higher version_id sorts first.
        let a = FileMetaVersionHeader {
            version_id: Some(Uuid::from_u128(1)),
            mod_time: Some(sample_mod_time()),
            version_type: VersionType::Object,
            signature: [0x0a, 0x0b, 0x0c, 0x0d],
            ..Default::default()
        };
        let b = FileMetaVersionHeader {
            version_id: Some(Uuid::from_u128(2)),
            ..a.clone()
        };

        assert!(b.sorts_before(&a));
        assert!(!a.sorts_before(&b));
    }

    #[test]
    fn merge_file_meta_versions_survives_garbage_header_stream() {
        let valid = FileMetaShallowVersion {
            header: sample_header(),
            meta: Vec::new(),
        };
        let garbage = FileMetaShallowVersion {
            header: FileMetaVersionHeader {
                version_id: None,
                mod_time: None,
                signature: [0xde, 0xad, 0xbe, 0xef],
                version_type: VersionType::Invalid,
                flags: 0xff,
                ec_n: 0,
                ec_m: 0,
            },
            meta: b"not-a-valid-msgpack-version".to_vec(),
        };

        // One disk returns a garbage header alongside two healthy streams:
        // merge must not panic and must still return the quorum version.
        let merged = merge_file_meta_versions(2, true, 0, &[vec![valid.clone()], vec![valid.clone()], vec![garbage]]);

        assert_eq!(merged, vec![valid]);
    }

    /// Build a single distinct Object version header for the union tests.
    fn union_version(version_u128: u128, mod_unix: i64) -> FileMetaShallowVersion {
        FileMetaShallowVersion {
            header: FileMetaVersionHeader {
                version_id: Some(Uuid::from_u128(version_u128)),
                mod_time: Some(OffsetDateTime::from_unix_timestamp(mod_unix).expect("valid timestamp")),
                signature: [0x11, 0x22, 0x33, 0x44],
                version_type: VersionType::Object,
                flags: 0,
                ec_n: 4,
                ec_m: 2,
            },
            meta: Vec::new(),
        }
    }

    /// backlog#920: quorum==1 (union) must surface EVERY version present on ANY
    /// per-disk stream, even when the per-disk version sets are fully DISJOINT
    /// (a version living on a single disk). This is the enumeration guarantee the
    /// sub-quorum disk-walk depends on.
    #[test]
    fn merge_union_quorum1_yields_full_union_over_disjoint_disks() {
        let a = union_version(0xA, 1_705_312_300);
        let b = union_version(0xB, 1_705_312_200);
        let c = union_version(0xC, 1_705_312_100);

        // Three disks, each holding exactly ONE distinct version (disjoint sets).
        let disks = [vec![a], vec![b], vec![c]];
        let merged = merge_file_meta_versions(1, true, 0, &disks);

        let ids: std::collections::HashSet<Option<Uuid>> = merged.iter().map(|v| v.header.version_id).collect();
        assert_eq!(merged.len(), 3, "union must retain all three disjoint versions: {merged:?}");
        assert!(ids.contains(&Some(Uuid::from_u128(0xA))));
        assert!(ids.contains(&Some(Uuid::from_u128(0xB))));
        assert!(ids.contains(&Some(Uuid::from_u128(0xC))));

        // Contrast: read-quorum (2) over the same disjoint streams surfaces NONE,
        // because no version reaches two agreeing disks. This is the exact gap.
        let read_quorum = merge_file_meta_versions(2, true, 0, &disks);
        assert!(
            read_quorum.is_empty(),
            "read-quorum merge must drop every sub-quorum version, got {read_quorum:?}"
        );
    }

    /// The equal-modTime / distinct-versionId retain-and-advance branch: two
    /// versions sharing a mod_time but with different ids must BOTH survive the
    /// union merge (they are not collapsed as duplicates).
    #[test]
    fn merge_union_quorum1_retains_equal_modtime_distinct_version_ids() {
        let same_time = 1_705_312_300;
        let a = union_version(0xAA, same_time);
        let b = union_version(0xBB, same_time);

        let disks = [vec![a], vec![b]];
        let merged = merge_file_meta_versions(1, true, 0, &disks);

        let ids: std::collections::HashSet<Option<Uuid>> = merged.iter().map(|v| v.header.version_id).collect();
        assert_eq!(merged.len(), 2, "equal-modTime distinct-id versions must both survive: {merged:?}");
        assert!(ids.contains(&Some(Uuid::from_u128(0xAA))));
        assert!(ids.contains(&Some(Uuid::from_u128(0xBB))));
    }

    #[test]
    fn meta_object_init_free_version_rejects_invalid_tier_free_version_id() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITION_STATUS, TRANSITION_COMPLETE.as_bytes().to_vec());

        let obj = make_meta_object_with_sys(sys);
        let mut fi = FileInfo::new("object", 2, 2);
        fi.set_tier_free_version_id("not-a-uuid");

        let err = obj
            .init_free_version(&fi)
            .expect_err("invalid free-version UUID should return an error instead of panicking");

        assert!(matches!(err, Error::UuidParse(_)));
    }

    #[test]
    fn meta_object_init_free_version_preserves_transition_destination_identity() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITION_STATUS, TRANSITION_COMPLETE.as_bytes().to_vec());
        let identity = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_vec();
        insert_bytes(&mut sys, SUFFIX_TRANSITION_TIER_DESTINATION_ID, identity.clone());
        let obj = make_meta_object_with_sys(sys);
        let mut fi = FileInfo::new("object", 2, 2);
        fi.set_tier_free_version_id(&Uuid::new_v4().to_string());

        let (free_version, created) = obj
            .init_free_version(&fi)
            .expect("free-version initialization should succeed");
        let meta_sys = &free_version
            .delete_marker
            .expect("free-version should be a delete marker")
            .meta_sys;

        assert!(created);
        assert_eq!(get_bytes(meta_sys, SUFFIX_TRANSITION_TIER_DESTINATION_ID), Some(identity));
        assert!(meta_sys.contains_key(&format!(
            "{}{}",
            rustfs_utils::http::metadata_compat::RUSTFS_INTERNAL_PREFIX,
            SUFFIX_TRANSITION_TIER_DESTINATION_ID
        )));
        assert!(meta_sys.contains_key(&format!(
            "{}{}",
            rustfs_utils::http::metadata_compat::MINIO_INTERNAL_PREFIX,
            SUFFIX_TRANSITION_TIER_DESTINATION_ID
        )));
    }

    #[test]
    fn meta_object_init_free_version_accepts_single_prefix_transition_destination_identity() {
        let mut sys = HashMap::new();
        insert_bytes(&mut sys, SUFFIX_TRANSITION_STATUS, TRANSITION_COMPLETE.as_bytes().to_vec());
        let identity = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_vec();
        sys.insert(
            format!(
                "{}{}",
                rustfs_utils::http::metadata_compat::MINIO_INTERNAL_PREFIX,
                SUFFIX_TRANSITION_TIER_DESTINATION_ID
            ),
            identity.clone(),
        );
        let obj = make_meta_object_with_sys(sys);
        let mut fi = FileInfo::new("object", 2, 2);
        fi.set_tier_free_version_id(&Uuid::new_v4().to_string());

        let (free_version, created) = obj
            .init_free_version(&fi)
            .expect("single-prefix legacy destination identity should remain compatible");
        let meta_sys = &free_version
            .delete_marker
            .expect("free-version should be a delete marker")
            .meta_sys;

        assert!(created);
        assert_eq!(
            get_consistent_bytes(meta_sys, SUFFIX_TRANSITION_TIER_DESTINATION_ID),
            Some(identity.as_slice())
        );
    }

    #[test]
    fn meta_object_init_free_version_rejects_conflicting_or_invalid_transition_destination_identity() {
        let valid_identity = b"0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef".to_vec();
        for (rustfs_identity, minio_identity) in [
            (
                valid_identity,
                b"abcdef0123456789abcdef0123456789abcdef0123456789abcdef0123456789".to_vec(),
            ),
            (b"not-hex".to_vec(), b"not-hex".to_vec()),
            (Vec::new(), Vec::new()),
        ] {
            let mut sys = HashMap::new();
            insert_bytes(&mut sys, SUFFIX_TRANSITION_STATUS, TRANSITION_COMPLETE.as_bytes().to_vec());
            sys.insert(
                format!(
                    "{}{}",
                    rustfs_utils::http::metadata_compat::RUSTFS_INTERNAL_PREFIX,
                    SUFFIX_TRANSITION_TIER_DESTINATION_ID
                ),
                rustfs_identity,
            );
            sys.insert(
                format!(
                    "{}{}",
                    rustfs_utils::http::metadata_compat::MINIO_INTERNAL_PREFIX,
                    SUFFIX_TRANSITION_TIER_DESTINATION_ID
                ),
                minio_identity,
            );
            let obj = make_meta_object_with_sys(sys);
            let mut fi = FileInfo::new("object", 2, 2);
            fi.set_tier_free_version_id(&Uuid::new_v4().to_string());

            assert_eq!(
                obj.init_free_version(&fi)
                    .expect_err("unsafe destination identity must fail closed"),
                Error::FileCorrupt
            );
        }
    }

    #[test]
    fn delete_marker_decode_skips_unknown_fields_for_forward_compat() {
        // A newer writer emits the three known fields plus an extra one. Decoding
        // must skip the unknown field instead of erroring (backlog#799 B17).
        let vid = Uuid::from_u128(0x1234);
        let mut buf = Vec::new();
        rmp::encode::write_map_len(&mut buf, 4).unwrap();
        rmp::encode::write_str(&mut buf, "ID").unwrap();
        rmp::encode::write_bin(&mut buf, vid.as_bytes()).unwrap();
        rmp::encode::write_str(&mut buf, "MTime").unwrap();
        rmp::encode::write_sint(&mut buf, 1_700_000_000_000_000_000i64).unwrap();
        rmp::encode::write_str(&mut buf, "MetaSys").unwrap();
        rmp::encode::write_map_len(&mut buf, 0).unwrap();
        // Unknown field a future version added.
        rmp::encode::write_str(&mut buf, "FutureField").unwrap();
        rmp::encode::write_str(&mut buf, "ignored").unwrap();

        let mut dm = MetaDeleteMarker::default();
        dm.decode_from(&mut std::io::Cursor::new(buf))
            .expect("unknown fields must be skipped, not rejected");
        assert_eq!(dm.version_id, Some(vid));
        assert!(dm.mod_time.is_some());
    }

    #[test]
    fn target_delete_marker_version_metadata_is_forward_and_backward_compatible() {
        let arn = "arn:rustfs:replication:us-east-1:TenantA:bucket";
        let suffix = format!("{}{arn}", rustfs_utils::http::SUFFIX_REPLICATION_DELETE_MARKER_VERSION_ARN_PREFIX);
        let mut metadata = HashMap::from([(format!("{RUSTFS_INTERNAL_PREFIX}replication-status"), format!("{arn}=COMPLETED;"))]);

        let old = get_internal_replication_state(&metadata).expect("legacy replication metadata should parse");
        assert!(
            old.target_delete_marker_version_ids.is_empty(),
            "a new reader must treat the missing legacy field as empty"
        );

        metadata.insert(format!("{}{suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX), "target-id".to_string());
        metadata.insert(format!("{RUSTFS_INTERNAL_PREFIX}{suffix}"), "target-id".to_string());
        let current = get_internal_replication_state(&metadata).expect("new replication metadata should parse");
        assert_eq!(
            current.target_delete_marker_version_ids.get(arn).map(String::as_str),
            Some("target-id"),
            "matching dual-prefix values must remain readable"
        );
        assert_eq!(
            current.targets.get(arn),
            Some(&ReplicationStatusType::Completed),
            "the added metadata key must not disturb fields understood by old nodes"
        );

        metadata.insert(
            format!("{}{suffix}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            "conflicting-id".to_string(),
        );
        let conflicted = get_internal_replication_state(&metadata).expect("replication status should still parse");
        assert!(
            conflicted.target_delete_marker_version_ids.is_empty(),
            "a destructive version ID must fail closed when the dual prefixes disagree"
        );
        assert!(
            conflicted.target_delete_marker_version_ids_corrupt,
            "a dual-prefix conflict must remain distinguishable from missing legacy metadata"
        );
    }

    #[test]
    fn get_internal_replication_state_keeps_canonical_reset_key() {
        // The reset status is stored on disk under the full internal key; parsing
        // must keep it keyed by `target_reset_header(arn)` (not the bare ARN) so
        // `ReplicationState::target_state` finds it after a round trip
        // (backlog#799 B16).
        let arn = "arn:rustfs:replication:us-east-1:TenantA:bucket";
        let ts = "2026-06-30T00:00:00Z;reset-1".to_string();
        let key = crate::replication::target_reset_header(arn);
        let mut metadata = HashMap::new();
        metadata.insert(key.clone(), ts.clone());

        let rs = get_internal_replication_state(&metadata).expect("reset state should parse");
        assert_eq!(
            rs.reset_statuses_map.get(&key),
            Some(&ts),
            "map must be keyed by target_reset_header, not the bare ARN"
        );
        assert_eq!(
            rs.target_state(arn).resync_timestamp,
            ts,
            "lookup must find the round-tripped reset status"
        );
    }

    #[test]
    fn into_fileinfo_preserves_upload_integrity_and_non_ascii_checksum_guards() {
        for key in [
            format!("{RUSTFS_INTERNAL_PREFIX}{}", crate::shard_integrity::SUFFIX_UPLOAD_INTEGRITY),
            format!(
                "{}{}",
                rustfs_utils::http::MINIO_INTERNAL_PREFIX,
                crate::shard_integrity::SUFFIX_UPLOAD_INTEGRITY.to_ascii_uppercase()
            ),
        ] {
            for all_parts in [false, true] {
                let mut obj = MetaObject {
                    part_numbers: vec![1],
                    part_sizes: vec![1024],
                    part_actual_sizes: vec![1024],
                    ..Default::default()
                };
                obj.meta_sys.insert(key.clone(), b"1".to_vec());
                assert!(
                    matches!(obj.into_fileinfo("bucket", "object", all_parts), Err(Error::FileCorrupt)),
                    "upload-integrity marker {key} with parts must fail closed (all_parts={all_parts})"
                );
            }
        }

        for prefix in [RUSTFS_INTERNAL_PREFIX, rustfs_utils::http::MINIO_INTERNAL_PREFIX] {
            let mut obj = MetaObject {
                part_numbers: vec![1],
                part_sizes: vec![1024],
                part_actual_sizes: vec![1024],
                ..Default::default()
            };
            let non_ascii_suffix = SUFFIX_PART_CHECKSUMS.replacen('k', "\u{212A}", 1);
            obj.meta_sys
                .insert(format!("{prefix}{non_ascii_suffix}"), br#"[[1,[["CRC32","AAAAAA=="]]]]"#.to_vec());
            assert!(
                matches!(obj.into_fileinfo("bucket", "object", true), Err(Error::FileCorrupt)),
                "non-ASCII part-checksums alias under {prefix} must fail closed"
            );
        }
    }

    #[test]
    fn get_file_info_zero_copy_matches_loaded_filemeta_and_rejects_trailing_corruption() {
        for raw in [
            crate::test_data::create_real_xlmeta().expect("real xl.meta"),
            crate::test_data::create_complex_xlmeta().expect("complex xl.meta"),
            crate::test_data::create_realistic_object_xlmeta().expect("realistic xl.meta"),
        ] {
            let loaded = FileMeta::load(&raw).expect("load fixture");
            for include_part_checksums in [false, true] {
                let direct = get_file_info(
                    &raw,
                    "bucket",
                    "object",
                    "",
                    FileInfoOpts {
                        data: true,
                        include_free_versions: false,
                        include_part_checksums,
                    },
                )
                .expect("direct get_file_info");
                let via_loaded = if include_part_checksums {
                    loaded
                        .into_fileinfo("bucket", "object", "", true, false, true)
                        .expect("loaded into_fileinfo")
                } else {
                    loaded
                        .into_fileinfo_without_part_checksums("bucket", "object", "", true, false)
                        .expect("loaded into_fileinfo_without_part_checksums")
                };
                assert_eq!(direct, via_loaded);
            }
        }

        let mut fm = FileMeta::load(&crate::test_data::create_complex_xlmeta().expect("complex xl.meta")).expect("load");
        // Make version[0]'s body decode to FileCorrupt (mismatched part_sizes) while
        // truncating the trailing version entry: the trailing framing error must still
        // take precedence over version[0]'s body error, matching FileMeta::load.
        let mut v0 = fm.versions[0].parse_version_meta().expect("parse v0");
        v0.object.as_mut().expect("v0 object").part_sizes.clear();
        fm.versions[0].meta = v0.marshal_msg().expect("marshal v0");
        fm.versions[1].header = FileMetaVersionHeader::default();
        let mut bad_buf = fm.marshal_msg().expect("marshal");
        let (_, remaining) = FileMeta::read_bytes_header(&bad_buf[8..]).expect("read bytes header");
        let meta_len = remaining.len() - 5;
        let mut truncated_meta = remaining[..meta_len - 10].to_vec();
        let new_crc = xxhash_rust::xxh64::xxh64(&truncated_meta, XXHASH_SEED) as u32;
        bad_buf.truncate(8);
        bad_buf.push(0xc6);
        bad_buf.extend_from_slice(&(truncated_meta.len() as u32).to_be_bytes());
        bad_buf.append(&mut truncated_meta);
        bad_buf.push(0xce);
        bad_buf.extend_from_slice(&new_crc.to_be_bytes());

        let direct_err = get_file_info(
            &bad_buf,
            "bucket",
            "object",
            "",
            FileInfoOpts {
                data: false,
                include_free_versions: false,
                include_part_checksums: false,
            },
        )
        .expect_err("truncated trailing version entry must fail even when version[0] matches");
        let load_err = FileMeta::load(&bad_buf).expect_err("FileMeta::load must fail on truncated trailing version");
        assert_eq!(direct_err, load_err, "get_file_info must match FileMeta::load error precedence");

        // Submap non-nil error variants (`{"V2Obj": 0}` and truncated map16 `{"V2Obj": 0xde}`)
        // must remain RmpDecodeValueRead.
        for bad_ver in [&b"\x81\xa5V2Obj\x00"[..], &b"\x81\xa5V2Obj\xde"[..]] {
            let mut ver = FileMetaVersion::default();
            assert!(
                matches!(ver.unmarshal_msg(bad_ver), Err(Error::RmpDecodeValueRead(_))),
                "invalid V2Obj marker must return RmpDecodeValueRead"
            );
        }

        // InlineData validation must reject an empty key before reading a missing value.
        let err = InlineData::validate_slice(&[0x01, 0x81, 0xa0]).expect_err("empty inline key must fail");
        assert!(
            matches!(&err, Error::Io(io_err) if io_err.to_string().contains("InlineData key empty")),
            "expected InlineData key empty error, got {err:?}"
        );
    }

    #[test]
    fn get_internal_replication_state_accepts_rfc3339_and_rustfs_display_timestamps() {
        let replica_timestamp = OffsetDateTime::UNIX_EPOCH + time::Duration::SECOND;
        let replication_timestamp = replica_timestamp + time::Duration::SECOND;
        let metadata = HashMap::from([
            (format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_REPLICA_STATUS}"), "REPLICA".to_string()),
            (
                format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_REPLICA_TIMESTAMP}"),
                replica_timestamp.to_string(),
            ),
            (
                format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_REPLICATION_STATUS}"),
                "arn:rustfs:replication:us-east-1:TenantA:bucket=COMPLETED;".to_string(),
            ),
            (
                format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_REPLICATION_TIMESTAMP}"),
                replication_timestamp
                    .format(&Rfc3339)
                    .expect("RFC3339 timestamp should format"),
            ),
        ]);

        let state = get_internal_replication_state(&metadata).expect("replication metadata should parse");
        assert_eq!(state.replica_timestamp, Some(replica_timestamp));
        assert_eq!(state.replication_timestamp, Some(replication_timestamp));
    }

    // ---- Header signature (backlog#861 / B12) ----

    fn signed_object() -> MetaObject {
        MetaObject {
            version_id: Some(sample_version_id()),
            data_dir: Some(sample_version_id()),
            erasure_algorithm: ErasureAlgo::ReedSolomon,
            erasure_m: 2,
            erasure_n: 4,
            erasure_block_size: 1_048_576,
            erasure_index: 3,
            erasure_dist: vec![1, 2, 3, 4, 5, 6],
            bitrot_checksum_algo: ChecksumAlgo::HighwayHash,
            part_numbers: vec![1],
            part_etags: vec!["etag-1".to_string()],
            part_sizes: vec![11],
            part_actual_sizes: vec![11],
            size: 11,
            mod_time: Some(sample_mod_time()),
            meta_user: HashMap::from([("content-type".to_string(), "text/plain".to_string())]),
            ..Default::default()
        }
    }

    #[test]
    fn meta_object_decode_round_trips_stack_sized_keys() {
        let object = signed_object();
        let encoded = object.marshal_msg().expect("object marshal should succeed");

        let mut decoded = MetaObject::default();
        decoded
            .decode_from(&mut std::io::Cursor::new(&encoded))
            .expect("object decode should succeed");

        assert_eq!(decoded, object);
    }

    #[test]
    fn meta_object_decode_skips_unknown_valid_utf8_field() {
        let mut encoded = Vec::new();
        rmp::encode::write_map_len(&mut encoded, 1).expect("map header should encode");
        rmp::encode::write_str(&mut encoded, "UnknownFutureField").expect("field key should encode");
        rmp::encode::write_nil(&mut encoded).expect("nil payload should encode");

        let mut decoded = MetaObject::default();
        decoded
            .decode_from(&mut std::io::Cursor::new(&encoded))
            .expect("unknown valid UTF-8 field should be skipped");

        assert_eq!(decoded, MetaObject::default());
    }

    #[test]
    fn meta_object_decode_rejects_invalid_utf8_field_name() {
        let encoded = [0x81, 0xa1, 0xff, 0xc0];
        let mut decoded = MetaObject::default();

        let err = decoded
            .decode_from(&mut std::io::Cursor::new(encoded))
            .expect_err("invalid UTF-8 field name should fail");

        assert!(matches!(err, Error::FromUtf8(_)), "unexpected error: {err}");
    }

    #[test]
    fn signature_is_no_longer_hardcoded_zero() {
        // Regression for B12: the write-path header must carry a real signature.
        let version = FileMetaVersion {
            version_type: VersionType::Object,
            object: Some(signed_object()),
            ..Default::default()
        };
        let header = version.header();
        assert_ne!(header.signature, [0, 0, 0, 0], "object header signature must be computed, not zeroed");
        assert_eq!(header.signature, version.get_signature(), "header must use the computed signature");
    }

    #[test]
    fn signature_ignores_per_disk_erasure_index() {
        // Two disks in the same set hold the same version but differ only in the
        // per-disk EcIndex; their signatures must match so heal does not see a
        // false divergence.
        let mut disk_a = signed_object();
        disk_a.erasure_index = 1;
        let mut disk_b = signed_object();
        disk_b.erasure_index = 5;
        assert_eq!(disk_a.get_signature(), disk_b.get_signature());
    }

    #[test]
    fn signature_detects_tag_and_metadata_divergence() {
        // The exact bug: same version_id + same mod_time, but a PutObjectTagging
        // that only reached some disks. Signatures must differ so the divergence
        // is detectable / healable.
        let base = signed_object();

        let mut tagged = base.clone();
        tagged
            .meta_sys
            .insert("x-rustfs-internal-tags".to_string(), b"env=prod".to_vec());
        assert_ne!(base.get_signature(), tagged.get_signature(), "meta_sys change must move the signature");

        let mut user_changed = base.clone();
        user_changed
            .meta_user
            .insert("x-amz-meta-owner".to_string(), "alice".to_string());
        assert_ne!(
            base.get_signature(),
            user_changed.get_signature(),
            "meta_user change must move the signature"
        );

        let mut resized = base.clone();
        resized.size += 1;
        resized.part_sizes = vec![12];
        assert_ne!(base.get_signature(), resized.get_signature(), "body change must move the signature");
    }

    #[test]
    fn signature_is_map_order_independent() {
        // HashMap iteration order is not stable across disks; folding maps in
        // order-independently must produce the same signature regardless.
        let mut a = signed_object();
        let mut b = signed_object();
        for obj in [&mut a, &mut b] {
            obj.meta_user.clear();
        }
        a.meta_user.insert("k1".into(), "v1".into());
        a.meta_user.insert("k2".into(), "v2".into());
        a.meta_user.insert("k3".into(), "v3".into());
        // Insert in a different order into b.
        b.meta_user.insert("k3".into(), "v3".into());
        b.meta_user.insert("k1".into(), "v1".into());
        b.meta_user.insert("k2".into(), "v2".into());
        assert_eq!(a.get_signature(), b.get_signature());

        // But a different value for the same key must still diverge.
        let mut c = a.clone();
        c.meta_user.insert("k2".into(), "changed".into());
        assert_ne!(a.get_signature(), c.get_signature());
    }

    #[test]
    fn signature_treats_empty_and_all_empty_part_etags_alike() {
        let mut none = signed_object();
        none.part_etags.clear();
        let mut all_empty = signed_object();
        all_empty.part_etags = vec![String::new(), String::new()];
        assert_eq!(none.get_signature(), all_empty.get_signature());
    }

    #[test]
    fn delete_marker_signature_detects_meta_sys_divergence() {
        let base = MetaDeleteMarker {
            version_id: Some(sample_version_id()),
            mod_time: Some(sample_mod_time()),
            meta_sys: HashMap::new(),
        };
        let mut diverged = base.clone();
        diverged
            .meta_sys
            .insert("x-rustfs-internal-purgestatus".to_string(), b"pending".to_vec());
        assert_ne!(base.get_signature(), diverged.get_signature());

        // Same content is stable across recomputation.
        assert_eq!(base.get_signature(), base.get_signature());
    }

    #[test]
    fn delete_marker_stable_identity_is_order_independent_and_exact() {
        let version_id = sample_version_id();
        let mod_time = sample_mod_time();
        let mut first = MetaDeleteMarker {
            version_id: Some(version_id),
            mod_time: Some(mod_time),
            meta_sys: HashMap::new(),
        };
        first.meta_sys.insert("alpha".to_string(), vec![1, 2]);
        first.meta_sys.insert("beta".to_string(), vec![3, 4]);

        let mut reordered = MetaDeleteMarker {
            version_id: Some(version_id),
            mod_time: Some(mod_time),
            meta_sys: HashMap::new(),
        };
        reordered.meta_sys.insert("beta".to_string(), vec![3, 4]);
        reordered.meta_sys.insert("alpha".to_string(), vec![1, 2]);
        assert_eq!(first.stable_identity(), reordered.stable_identity());

        let mut changed = first.clone();
        changed.meta_sys.insert("beta".to_string(), vec![3, 5]);
        assert_ne!(first.stable_identity(), changed.stable_identity());

        changed = first.clone();
        changed.version_id = Some(Uuid::new_v4());
        assert_ne!(first.stable_identity(), changed.stable_identity());

        changed = first.clone();
        changed.mod_time = changed.mod_time.map(|value| value + time::Duration::NANOSECOND);
        assert_ne!(first.stable_identity(), changed.stable_identity());
    }

    #[test]
    fn invalid_version_uses_error_sentinel_not_zero() {
        // A version whose inner body is missing must not masquerade as an
        // all-zero legacy signature.
        let version = FileMetaVersion {
            version_type: VersionType::Object,
            object: None,
            ..Default::default()
        };
        assert_eq!(version.get_signature(), SIGNATURE_ERR);
        assert_ne!(version.get_signature(), [0, 0, 0, 0]);
    }

    /// Regression for backlog#799 B18: a Legacy (V1Obj) version must survive an
    /// encode/decode round trip. `encode_to` used to omit the `V1Obj` field
    /// entirely, silently dropping the whole legacy body on re-marshal.
    #[test]
    fn legacy_version_body_round_trips_through_encode() {
        let mut meta = HashMap::new();
        meta.insert("content-type".to_string(), "application/octet-stream".to_string());

        let mut crc = HashMap::new();
        crc.insert("crc32c".to_string(), "deadbeef".to_string());

        let legacy = MetaObjectV1 {
            version: "1.0.1".to_string(),
            format: "xl".to_string(),
            stat: MetaObjectV1Stat {
                size: 4096,
                mod_time: Some(
                    OffsetDateTime::from_unix_timestamp(1_700_000_123)
                        .unwrap()
                        .replace_nanosecond(456)
                        .unwrap(),
                ),
                name: "obj".to_string(),
                dir: false,
                mode: 0o644,
            },
            erasure: MetaObjectV1Erasure {
                algorithm: "klauspost/reedsolomon/vandermonde".to_string(),
                data_blocks: 4,
                parity_blocks: 2,
                block_size: 10 << 20,
                index: 1,
                distribution: vec![1, 2, 3, 4, 5, 6],
                checksums: vec![MetaObjectV1ChecksumInfo {
                    part_number: 1,
                    algorithm: "highwayhash256S".to_string(),
                    hash: vec![0xaa, 0xbb, 0xcc, 0xdd],
                }],
            },
            meta,
            parts: vec![MetaObjectV1Part {
                etag: "etag-1".to_string(),
                number: 1,
                size: 4096,
                actual_size: 4096,
                mod_time: Some(OffsetDateTime::from_unix_timestamp(1_700_000_100).unwrap()),
                index: Some(Bytes::from_static(&[1, 2, 3])),
                checksums: Some(crc),
                error: None,
            }],
            version_id: "00000000-0000-0000-0000-000000000001".to_string(),
            data_dir: "11111111-1111-1111-1111-111111111111".to_string(),
        };

        let version = FileMetaVersion {
            version_type: VersionType::Legacy,
            legacy_object: Some(legacy.clone()),
            ..Default::default()
        };

        let buf = version.marshal_msg().expect("marshal must succeed");
        let mut decoded = FileMetaVersion::default();
        decoded.unmarshal_msg(&buf).expect("unmarshal must succeed");

        assert_eq!(decoded.version_type, VersionType::Legacy);
        let decoded_legacy = decoded.legacy_object.expect("legacy body must survive round trip");
        assert_eq!(decoded_legacy, legacy, "legacy body must be byte-for-byte preserved");
    }

    /// A `None` `Stat.ModTime` must stay `None` across encode/decode — the
    /// encoder writes the field only when present, mirroring the decoder, so it
    /// never silently becomes `Some(UNIX_EPOCH)` (backlog#799 B18 hardening).
    #[test]
    fn legacy_stat_none_mod_time_round_trips_as_none() {
        let stat = MetaObjectV1Stat {
            size: 10,
            mod_time: None,
            name: "n".to_string(),
            dir: true,
            mode: 0o755,
        };

        let mut buf = Vec::new();
        stat.encode_to(&mut buf).expect("encode must succeed");
        let mut decoded = MetaObjectV1Stat::default();
        decoded
            .decode_from(&mut std::io::Cursor::new(&buf))
            .expect("decode must succeed");

        assert_eq!(decoded, stat);
        assert!(decoded.mod_time.is_none(), "absent mod_time must not become Some(UNIX_EPOCH)");
    }

    #[test]
    fn inspect_v2_object_slice_agrees_with_full_decoder_at_mtime_boundaries() {
        for nanos in [i64::MIN, -1_000_000_001, -1, 0, 1, 999_999_999, i64::MAX] {
            let mut object = signed_object();
            object.mod_time = Some(OffsetDateTime::from_unix_timestamp_nanos(i128::from(nanos)).expect("i64 nanoseconds fit"));
            let bytes = FileMetaVersion {
                version_type: VersionType::Object,
                object: Some(object),
                ..Default::default()
            }
            .marshal_msg()
            .expect("encode timestamp");
            let mut decoded = FileMetaVersion::default();
            decoded.unmarshal_msg(&bytes).expect("decode timestamp");
            assert_eq!(FileMetaVersion::try_from(bytes.as_slice()).is_ok(), nanos != 0);
            let time = decoded.object.expect("versioned object").mod_time;
            assert_eq!(time.map(|t| t.unix_timestamp_nanos()), (nanos != 0).then_some(i128::from(nanos)));
            assert_eq!(FileMetaVersion::inspect_v2_object_slice(&bytes).is_ok(), time.is_some(), "nanos={nanos}");
        }
    }

    #[test]
    fn inspect_v2_object_slice_matches_full_decoder_for_historical_and_mutated_records() {
        fn assert_summary(bytes: &[u8]) {
            let Ok(summary) = FileMetaVersion::inspect_v2_object_slice(bytes) else {
                return;
            };
            let decoded = FileMetaVersion::try_from(bytes).expect("an accepted scan must fully decode");
            let object = decoded.object.as_ref().expect("an accepted scan must be an object");
            let transition_complete = get_bytes(&object.meta_sys, SUFFIX_TRANSITION_STATUS)
                .is_some_and(|status| status == TRANSITION_COMPLETE.as_bytes());
            let physical_dir =
                if object.inlinedata() || (transition_complete && !crate::is_restored_object_on_disk(&object.meta_user)) {
                    None
                } else {
                    object.data_dir
                };
            assert_eq!(summary.version_id, decoded.get_version_id());
            assert_eq!(summary.data_dir, decoded.get_data_dir());
            assert_eq!(summary.physical_data_dir, physical_dir);
            assert_eq!(summary.transition_complete, transition_complete);
            assert_eq!(
                summary.has_reconciled_transition,
                contains_key_bytes(&object.meta_sys, SUFFIX_TRANSITION_TIER_DESTINATION_ID)
                    && contains_key_bytes(&object.meta_sys, SUFFIX_TRANSITIONED_VERSION_STATE)
            );
        }

        let fixtures = [
            crate::test_data::create_minio_small_object_xlmeta().expect("MinIO inline fixture"),
            crate::test_data::create_minio_large_object_xlmeta().expect("MinIO physical fixture"),
            crate::test_data::create_minio_versioned_object_xlmeta().expect("MinIO versioned fixture"),
            crate::test_data::create_legacy_v1_object_xlmeta().expect("legacy V1 fixture"),
            crate::test_data::create_issue_2288_legacy_xlmeta().expect("legacy xl.meta fixture"),
            crate::test_data::create_issue_2265_legacy_meta_v2_object_xlmeta().expect("legacy V2 fixture"),
        ];
        let mut fast_objects = 0;
        for raw in fixtures {
            let metadata = FileMeta::load(&raw).expect("load historical fixture");
            for version in metadata.versions {
                let decoded = version.parse_version_meta().expect("decode historical version");
                assert_eq!(
                    FileMetaVersion::decode_data_dir_from_meta(&version.meta).expect("historical data directory"),
                    decoded.get_data_dir()
                );
                if FileMetaVersion::inspect_v2_object_slice(&version.meta).is_ok() {
                    fast_objects += 1;
                }
                assert_summary(&version.meta);
            }
        }
        assert!(fast_objects > 0, "foreign fixtures must exercise the fast scanner");

        let mut object = signed_object();
        insert_bytes(&mut object.meta_sys, SUFFIX_TRANSITION_STATUS, TRANSITION_COMPLETE.as_bytes().to_vec());
        insert_bytes(&mut object.meta_sys, SUFFIX_TRANSITION_TIER_DESTINATION_ID, vec![b'a'; 64]);
        insert_bytes(&mut object.meta_sys, SUFFIX_TRANSITIONED_VERSION_STATE, b"exact".to_vec());
        object.meta_user.insert(
            metadata_keys::RESTORE.to_string(),
            "ongoing-request=\"false\", expiry-date=\"9999-01-01T00:00:00Z\"".to_string(),
        );
        let bytes = FileMetaVersion {
            version_type: VersionType::Object,
            object: Some(object),
            ..Default::default()
        }
        .marshal_msg()
        .expect("encode mutation seed");
        for end in 0..bytes.len() {
            assert!(FileMetaVersion::inspect_v2_object_slice(&bytes[..end]).is_err(), "truncated at {end}");
        }
        for index in 0..bytes.len() {
            for replacement in [0, 0x7f, 0xc0, 0xc1, 0xc2, 0xff] {
                let mut mutated = bytes.clone();
                mutated[index] = replacement;
                assert_summary(&mutated);
            }
        }
    }

    #[test]
    fn xxh64_writer_and_inspect_v2_object_slice_cover_boundaries_and_aliases() {
        for total_len in [0_usize, 1, 63, 255, 256, 257, 600, 1024] {
            let payload: Vec<u8> = (0..total_len).map(|i| (i * 31 + 7) as u8).collect();
            let expected = xxhash_rust::xxh64::xxh64(&payload, XXHASH_SEED);
            for chunk_size in [1_usize, 7, 64, 256, 512] {
                let mut writer = Xxh64Writer::new();
                for chunk in payload.chunks(chunk_size) {
                    writer.write_all(chunk).expect("write chunk");
                }
                assert_eq!(writer.finish(), expected, "len={total_len}, chunk={chunk_size}");
            }
        }

        let inspect = |obj: MetaObject| {
            let bytes = FileMetaVersion {
                version_type: VersionType::Object,
                object: Some(obj),
                ..Default::default()
            }
            .marshal_msg()
            .expect("marshal V2Obj");
            FileMetaVersion::inspect_v2_object_slice(&bytes)
        };

        let (vid, ddir) = (sample_version_id(), Uuid::new_v4());
        let mut plain = signed_object();
        plain.version_id = Some(vid);
        plain.data_dir = Some(ddir);
        let s = inspect(plain.clone()).expect("inspect plain");
        assert_eq!((s.version_id, s.data_dir, s.physical_data_dir), (Some(vid), Some(ddir), Some(ddir)));
        assert!(!s.transition_complete && !s.has_reconciled_transition);

        for prefix in [RUSTFS_INTERNAL_PREFIX, rustfs_utils::http::MINIO_INTERNAL_PREFIX] {
            let mut inlined = plain.clone();
            inlined
                .meta_sys
                .insert(format!("{prefix}{SUFFIX_INLINE_DATA}"), b"true".to_vec());
            assert_eq!(inspect(inlined).expect("inspect single inline alias").physical_data_dir, None);

            let mut aliased = plain.clone();
            aliased
                .meta_sys
                .insert(format!("{prefix}{SUFFIX_TRANSITION_STATUS}"), TRANSITION_COMPLETE.as_bytes().to_vec());
            aliased
                .meta_sys
                .insert(format!("{prefix}{SUFFIX_TRANSITION_TIER_DESTINATION_ID}"), vec![b'a'; 64]);
            aliased
                .meta_sys
                .insert(format!("{prefix}{SUFFIX_TRANSITIONED_VERSION_STATE}"), b"exact".to_vec());
            let s = inspect(aliased.clone()).expect("inspect single alias");
            assert!(s.physical_data_dir.is_none() && s.transition_complete && s.has_reconciled_transition);

            aliased.meta_user.insert(
                metadata_keys::RESTORE.to_string(),
                "ongoing-request=\"false\", expiry-date=\"9999-01-01T00:00:00Z\"".to_string(),
            );
            assert_eq!(inspect(aliased).expect("inspect restored").physical_data_dir, Some(ddir));
        }

        let mut precedence = plain.clone();
        precedence
            .meta_sys
            .insert(format!("{RUSTFS_INTERNAL_PREFIX}{SUFFIX_TRANSITION_STATUS}"), b"pending".to_vec());
        precedence.meta_sys.insert(
            format!("{}{SUFFIX_TRANSITION_STATUS}", rustfs_utils::http::MINIO_INTERNAL_PREFIX),
            TRANSITION_COMPLETE.as_bytes().to_vec(),
        );
        let s = inspect(precedence).expect("inspect precedence");
        assert!(!s.transition_complete && s.physical_data_dir == Some(ddir));

        let mut neg_v = FileMetaVersion {
            version_type: VersionType::Object,
            object: Some(plain.clone()),
            ..Default::default()
        }
        .marshal_msg()
        .expect("marshal neg_v");
        *neg_v.last_mut().expect("last byte") = 0xff;
        assert!(FileMetaVersion::inspect_v2_object_slice(&neg_v).is_err());

        let mut no_mtime = plain;
        no_mtime.mod_time = None;
        assert!(inspect(no_mtime).is_err());
    }

    #[test]
    fn borrowed_meta_object_covers_inline_cap_overflow_and_duplicate_keys() {
        for count in [
            BORROWED_META_SYS_INLINE_CAP - 1,
            BORROWED_META_SYS_INLINE_CAP,
            BORROWED_META_SYS_INLINE_CAP + 1,
            20,
        ] {
            let mut obj = signed_object();
            obj.version_id = Some(sample_version_id());
            obj.data_dir = Some(Uuid::new_v4());
            for idx in 0..count {
                obj.meta_sys
                    .insert(format!("{RUSTFS_INTERNAL_PREFIX}custom-key-{idx}"), format!("val-{idx}").into_bytes());
            }
            let bytes = FileMetaVersion {
                version_type: VersionType::Object,
                object: Some(obj),
                ..Default::default()
            }
            .marshal_msg()
            .expect("marshal version");

            assert!(
                BorrowedMetaObject::decode_version_slice(&bytes).is_ok(),
                "borrowed decode must succeed at count={count}"
            );
            let fast = FileMetaVersion::decode_fileinfo_from_slice(&bytes, "bucket", "object", true, true).expect("fast decode");
            let full = FileMetaVersion::try_from(bytes.as_slice())
                .expect("full decode")
                .into_fileinfo_with_part_checksums("bucket", "object", true, true)
                .expect("full into_fileinfo");
            assert_eq!(fast.metadata, full.metadata, "mismatch at MetaSys count={count}");
        }

        let mut raw = Vec::new();
        rmp::encode::write_map_len(&mut raw, 2).expect("outer map");
        rmp::encode::write_str(&mut raw, "Type").expect("Type key");
        rmp::encode::write_uint(&mut raw, 1).expect("Type=Object");
        rmp::encode::write_str(&mut raw, "V2Obj").expect("V2Obj key");
        rmp::encode::write_map_len(&mut raw, 4).expect("V2Obj map");
        rmp::encode::write_str(&mut raw, "EcAlgo").expect("EcAlgo");
        rmp::encode::write_uint(&mut raw, 1).expect("ReedSolomon");
        rmp::encode::write_str(&mut raw, "CSumAlgo").expect("CSumAlgo");
        rmp::encode::write_uint(&mut raw, 1).expect("HighwayHash");
        rmp::encode::write_str(&mut raw, "MTime").expect("MTime");
        rmp::encode::write_sint(&mut raw, 1_700_000_000_000_000_000).expect("mtime nanos");
        rmp::encode::write_str(&mut raw, "MetaSys").expect("MetaSys");
        rmp::encode::write_map_len(&mut raw, 17).expect("17 encoded MetaSys entries");
        for idx in 0..16 {
            let k = format!("{RUSTFS_INTERNAL_PREFIX}dup-key-{idx}");
            let v = format!("first-{idx}");
            rmp::encode::write_str(&mut raw, &k).expect("key");
            rmp::encode::write_bin(&mut raw, v.as_bytes()).expect("val");
        }
        let dup_k = format!("{RUSTFS_INTERNAL_PREFIX}dup-key-0");
        rmp::encode::write_str(&mut raw, &dup_k).expect("dup key");
        rmp::encode::write_bin(&mut raw, b"overwritten-0").expect("dup val");

        assert!(BorrowedMetaObject::decode_version_slice(&raw).is_ok());
        let fast = FileMetaVersion::decode_fileinfo_from_slice(&raw, "bucket", "object", true, true).expect("fast dup decode");
        let full = FileMetaVersion::try_from(raw.as_slice())
            .expect("full dup decode")
            .into_fileinfo_with_part_checksums("bucket", "object", true, true)
            .expect("full dup into_fileinfo");
        assert_eq!(fast.metadata, full.metadata);
        assert_eq!(fast.metadata.get(&dup_k).map(String::as_str), Some("overwritten-0"));

        let mut stale = Vec::new();
        rmp::encode::write_map_len(&mut stale, 4).expect("outer map");
        rmp::encode::write_str(&mut stale, "Type").expect("Type");
        rmp::encode::write_uint(&mut stale, 1).expect("Type=Object");
        rmp::encode::write_str(&mut stale, "V2Obj").expect("V2Obj 1");
        rmp::encode::write_map_len(&mut stale, 3).expect("valid V2Obj");
        rmp::encode::write_str(&mut stale, "EcAlgo").expect("EcAlgo");
        rmp::encode::write_uint(&mut stale, 1).expect("EcAlgo=1");
        rmp::encode::write_str(&mut stale, "CSumAlgo").expect("CSumAlgo");
        rmp::encode::write_uint(&mut stale, 1).expect("CSumAlgo=1");
        rmp::encode::write_str(&mut stale, "MTime").expect("MTime");
        rmp::encode::write_sint(&mut stale, 1_700_000_000_000_000_000).expect("MTime=valid");
        rmp::encode::write_str(&mut stale, "V2Obj").expect("V2Obj 2");
        rmp::encode::write_nil(&mut stale).expect("nil V2Obj");
        rmp::encode::write_str(&mut stale, "V2Obj").expect("V2Obj 3");
        rmp::encode::write_map_len(&mut stale, 0).expect("empty V2Obj");
        assert!(BorrowedMetaObject::decode_version_slice(&stale).is_err());
        assert!(FileMetaVersion::try_from(stale.as_slice()).is_err());
    }
}

/// Equivalence tests proving `read_xl_meta_no_data_sync` returns byte-for-byte
/// identical `Result`s to the async `read_xl_meta_no_data` for every code path.
///
/// This is the critical guard for HP-12 item 1: the ecstore metadata read path
/// folds open+fstat+read into one `spawn_blocking` closure that calls the sync
/// twin, and it MUST NOT drift from the async version in either the Ok bytes or
/// the Err variant.
#[cfg(test)]
mod read_xl_meta_sync_equivalence_tests {
    use super::*;
    use std::io::Cursor as StdCursor;
    // tokio implements `AsyncRead` for `std::io::Cursor`, so the same type
    // drives both the async and the sync readers.
    use std::io::Cursor as TokioCursor;

    /// 8-byte xl.meta header: "XL2 " magic + LE major + LE minor.
    fn header(major: u16, minor: u16) -> Vec<u8> {
        let mut v = Vec::with_capacity(8);
        v.extend_from_slice(&XL_FILE_HEADER);
        v.extend_from_slice(&major.to_le_bytes());
        v.extend_from_slice(&minor.to_le_bytes());
        v
    }

    /// 5-byte msgpack `bin32` length prefix (marker 0xc6 + 4-byte BE length),
    /// matching what `read_bytes_header` decodes via `read_bin_len`.
    fn bin32_prefix(len: u32) -> [u8; 5] {
        let mut p = [0u8; 5];
        p[0] = 0xc6;
        p[1..].copy_from_slice(&len.to_be_bytes());
        p
    }

    /// Build a v1.x xl.meta buffer: header + bin32(meta_len) + meta payload +
    /// `crc_bytes` trailer bytes + `inline` trailing inline-data bytes. The meta
    /// payload content is irrelevant: `read_xl_meta_no_data` never parses it.
    fn build_v1x(minor: u16, meta_len: usize, crc_bytes: usize, inline: usize) -> Vec<u8> {
        let mut v = header(1, minor);
        v.extend_from_slice(&bin32_prefix(meta_len as u32));
        v.extend(std::iter::repeat_n(0xABu8, meta_len));
        v.extend(std::iter::repeat_n(0xC1u8, crc_bytes));
        v.extend(std::iter::repeat_n(0xCDu8, inline));
        v
    }

    async fn run_async(buf: &[u8], size: usize) -> Result<Vec<u8>> {
        let mut r = TokioCursor::new(buf.to_vec());
        read_xl_meta_no_data(&mut r, size).await
    }

    fn run_sync(buf: &[u8], size: usize) -> Result<Vec<u8>> {
        let mut r = StdCursor::new(buf.to_vec());
        read_xl_meta_no_data_sync(&mut r, size)
    }

    /// Drive both implementations with the same input and assert the results
    /// are equivalent (Ok bytes equal, or Err variant equal per `Error`'s
    /// `PartialEq`, which compares io kind + message for `Error::Io`).
    async fn assert_equivalent(label: &str, buf: &[u8], size: usize) -> Result<Vec<u8>> {
        let a = run_async(buf, size).await;
        let s = run_sync(buf, size);
        match (&a, &s) {
            (Ok(ab), Ok(sb)) => assert_eq!(ab, sb, "[{label}] Ok bytes must match"),
            (Err(ae), Err(se)) => assert_eq!(ae, se, "[{label}] Err variant must match"),
            _ => panic!("[{label}] async/sync disagree on Ok vs Err: async={a:?} sync={s:?}"),
        }
        a
    }

    /// Deletes read `xl.meta` through the raw reader first, so an object that
    /// `FileMeta::load` accepts must not be rejected there.
    #[tokio::test]
    async fn aistor_v1_4_object_is_readable_and_deletable() {
        let mut buf = crate::test_data::create_minio_large_object_xlmeta().expect("MinIO multipart fixture");
        buf[6..8].copy_from_slice(&4u16.to_le_bytes());

        let raw = assert_equivalent("aistor-v1.4", &buf, buf.len()).await.unwrap();
        let mut meta = FileMeta::load(&raw).unwrap();
        let object = meta.get_idx(0).unwrap().object.unwrap();
        assert!(object.data_dir.is_some(), "fixture must own a data directory");

        let request = FileInfo {
            version_id: object.version_id,
            ..Default::default()
        };
        assert_eq!(meta.delete_version(&request).unwrap(), object.data_dir);
        assert!(meta.versions.is_empty());
    }

    #[tokio::test]
    async fn equivalence_across_all_paths() {
        // (a) v1.0: whole-file read path.
        {
            let mut buf = header(1, 0);
            buf.extend(std::iter::repeat_n(0x11u8, 24));
            let len = buf.len();
            let out = assert_equivalent("v1.0", &buf, len).await.unwrap();
            assert_eq!(out, buf, "v1.0 returns the whole file");
        }

        // (b) v1.1 / v1.2 / v1.3, each a clean well-formed buffer.
        // v1.1: minor < 2, no CRC trailer; returns header+prefix+meta.
        {
            let buf = build_v1x(1, 10, 0, 0);
            let len = buf.len();
            let out = assert_equivalent("v1.1", &buf, len).await.unwrap();
            assert_eq!(out.len(), 8 + 5 + 10, "v1.1 -> header+prefix+meta");
        }
        // v1.2: minor >= 2, 5-byte CRC trailer retained.
        {
            let buf = build_v1x(2, 15, 5, 0);
            let len = buf.len();
            let out = assert_equivalent("v1.2", &buf, len).await.unwrap();
            assert_eq!(out.len(), 8 + 5 + 15 + 5, "v1.2 -> header+prefix+meta+crc");
        }
        // v1.3: minor >= 2, 5-byte CRC trailer retained.
        {
            let buf = build_v1x(3, 20, 5, 0);
            let len = buf.len();
            let out = assert_equivalent("v1.3", &buf, len).await.unwrap();
            assert_eq!(out.len(), 8 + 5 + 20 + 5, "v1.3 -> header+prefix+meta+crc");
        }
        // v1.4 (MinIO AIStor): same framing as v1.3, inline data still dropped.
        {
            let buf = build_v1x(4, 20, 5, 100);
            let len = buf.len();
            let out = assert_equivalent("v1.4", &buf, len).await.unwrap();
            assert_eq!(out, buf[..8 + 5 + 20 + 5], "v1.4 -> header+prefix+meta+crc");
        }

        // (c) size > META_DATA_READ_DEFAULT: initial 4KiB read then read_more.
        {
            let meta_len = 5000; // total = 8 + 5 + 5000 + 5 = 5018 > 4096
            let buf = build_v1x(3, meta_len, 5, 0);
            assert!(buf.len() > META_DATA_READ_DEFAULT);
            let len = buf.len();
            let out = assert_equivalent("v1.3-large", &buf, len).await.unwrap();
            assert_eq!(out.len(), 8 + 5 + meta_len + 5);
        }

        // (d) truncated inside the header -> UnexpectedEof (initial read_exact
        // fails because the reader holds fewer bytes than the claimed size).
        {
            let buf = XL_FILE_HEADER.to_vec(); // only 4 bytes present
            assert_equivalent("truncated-header", &buf, 8).await.unwrap_err();
        }

        // (e) truncated inside the CRC trailer -> FileCorrupt (v1.3 with only
        // 2 of the 5 trailer bytes present; size matches the buffer).
        {
            let buf = build_v1x(3, 10, 2, 0); // want=23, buf.len()=25, 25-23=2 < 5
            let len = buf.len();
            let e = assert_equivalent("truncated-crc", &buf, len).await.unwrap_err();
            assert_eq!(e, Error::FileCorrupt);
        }

        // (f) unknown major -> InvalidData.
        // Unknown major: major=0 passes check_xl2_v1 (0 <= MAJOR) but misses the
        // `1 =>` arm.
        {
            let buf = header(0, 0);
            let e = assert_equivalent("unknown-major", &buf, buf.len()).await.unwrap_err();
            assert_eq!(
                e,
                Error::other(std::io::Error::new(std::io::ErrorKind::InvalidData, "Unknown major metadata version"))
            );
        }

        // (g) want boundaries.
        // Exact fit: size == want + crc, no inline data.
        {
            let buf = build_v1x(3, 20, 5, 0); // size == want+5 exactly
            let len = buf.len();
            let out = assert_equivalent("want-exact-fit", &buf, len).await.unwrap();
            assert_eq!(out, buf);
        }
        // Inline data past the trailer: truncate drops it, want_max clamps below size.
        {
            let buf = build_v1x(3, 20, 5, 100); // size = want+5+100
            let len = buf.len();
            let out = assert_equivalent("want-with-inline", &buf, len).await.unwrap();
            assert_eq!(out.len(), 8 + 5 + 20 + 5, "inline data is dropped by truncate");
        }

        // (h) read_more's own read_exact hits EOF (has_full=false, read_size
        // within claimed size but the reader is physically shorter).
        {
            // prefix claims a 5000-byte meta so size=5018, but only 4100 bytes exist.
            let mut buf = header(1, 3);
            buf.extend_from_slice(&bin32_prefix(5000));
            buf.extend(std::iter::repeat_n(0xABu8, 4100 - buf.len()));
            assert_eq!(buf.len(), 4100);
            let e = assert_equivalent("read_more-eof", &buf, 5018).await.unwrap_err();
            assert_eq!(e, Error::Unexpected, "short read surfaces as Unexpected");
        }
    }

    #[test]
    fn xl_meta_encoding_is_deterministic_across_hash_map_orders() {
        let version_id = Some(Uuid::from_u128(0x11223344_5566_7788_99aa_bbccddeeff00));
        let mod_time = Some(OffsetDateTime::from_unix_timestamp(1_735_000_000).unwrap());

        let build_obj = |reverse: bool| {
            let mut meta_sys = HashMap::new();
            let mut meta_user = HashMap::new();
            let sys_entries = [
                ("x-rustfs-internal-a", b"alpha".to_vec()),
                ("x-rustfs-internal-z", b"omega".to_vec()),
                ("x-rustfs-internal-m", b"middle".to_vec()),
                ("x-rustfs-internal-c", b"charlie".to_vec()),
            ];
            let usr_entries = [
                ("content-type", "application/octet-stream"),
                ("etag", "0123456789abcdef0123456789abcdef"),
                ("x-amz-meta-z", "last"),
                ("x-amz-meta-a", "first"),
            ];
            if reverse {
                for (k, v) in sys_entries.iter().rev() {
                    meta_sys.insert((*k).to_string(), v.clone());
                }
                for (k, v) in usr_entries.iter().rev() {
                    meta_user.insert((*k).to_string(), (*v).to_string());
                }
            } else {
                for (k, v) in sys_entries {
                    meta_sys.insert(k.to_string(), v);
                }
                for (k, v) in usr_entries {
                    meta_user.insert(k.to_string(), v.to_string());
                }
            }
            MetaObject {
                version_id,
                mod_time,
                size: 262_144,
                meta_sys,
                meta_user,
                ..Default::default()
            }
        };

        let first = build_obj(false).marshal_msg().expect("marshal first");
        for i in 0..32 {
            let candidate = build_obj(i % 2 == 1).marshal_msg().expect("marshal candidate");
            assert_eq!(first, candidate, "xl.meta object bytes must be deterministic on iteration {i}");
        }

        let build_dm = |reverse: bool| {
            let mut meta_sys = HashMap::new();
            let entries = [("k3", b"3".to_vec()), ("k1", b"1".to_vec()), ("k2", b"2".to_vec())];
            if reverse {
                for (k, v) in entries.iter().rev() {
                    meta_sys.insert((*k).to_string(), v.clone());
                }
            } else {
                for (k, v) in entries {
                    meta_sys.insert(k.to_string(), v);
                }
            }
            MetaDeleteMarker {
                version_id,
                mod_time,
                meta_sys,
            }
        };
        let dm_first = build_dm(false).marshal_msg().expect("marshal dm first");
        for i in 0..32 {
            let dm_candidate = build_dm(i % 2 == 1).marshal_msg().expect("marshal dm candidate");
            assert_eq!(dm_first, dm_candidate, "xl.meta delete marker bytes must be deterministic");
        }
    }
}
