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

//! An immutable page of 64 local, wrapped AES256 segment descriptors.
//! All integers are big endian. The page header binds the format, bucket,
//! object, first logical part and starting offset. A single byte gives the
//! opaque envelope length shared by every record. All other key providers
//! and envelope shapes continue to use the original JSON representation.
use super::*;
use rustfs_s3express::encryption::{DirectoryObjectEncryptionMeta, WrappedSegmentKey};

pub(super) const MAGIC: &[u8; 8] = b"RFSXIDX\x01";
const HEADER: usize = MAGIC.len() + 16 + 16 + 4 + 8 + 1;
const RECORD: usize = 4 + 16 + 16 + 4 + 8 + 32 + 12;

pub(super) fn local_key(part: &PhysicalSegmentRef) -> Option<(&[u8], &[u8; 12])> {
    let DirectoryObjectEncryptionMeta {
        algorithm: DirectorySseAlgorithm::Aes256,
        kms_key_id: None,
        bucket_key_enabled: false,
        format_version: DirectoryEncryptionIdentity::FORMAT_WRAPPED,
        wrapped_key: Some(WrappedSegmentKey::Local(key)),
        nonce,
    } = part.encryption.as_ref()?
    else {
        return None;
    };
    Some((key, nonce))
}

pub(super) fn encode(parts: &[PhysicalSegmentRef], bucket: Uuid, object: Uuid, first: u32) -> Option<Vec<u8>> {
    if parts.len() != WIDTH {
        return None;
    }
    let key_len = u8::try_from(local_key(&parts[0])?.0.len()).ok().filter(|n| *n != 0)?;
    let mut buf = Vec::with_capacity(HEADER + WIDTH * (RECORD + usize::from(key_len)));
    buf.extend_from_slice(MAGIC);
    buf.extend_from_slice(bucket.as_bytes());
    buf.extend_from_slice(object.as_bytes());
    buf.extend_from_slice(&first.to_be_bytes());
    buf.extend_from_slice(&parts[0].offset_in_object.to_be_bytes());
    buf.push(key_len);
    for part in parts {
        let (key, nonce) = local_key(part)?;
        // Only deterministic fields may be omitted. Never normalize an
        // existing physical key, offset or digest during conversion.
        if key.len() != usize::from(key_len)
            || part.sha256_hex.len() != 64
            || part.sha256_hex.bytes().any(|b| b.is_ascii_uppercase())
        {
            return None;
        }
        let mut digest = [0u8; 32];
        faster_hex::hex_decode(part.sha256_hex.as_bytes(), &mut digest).ok()?;
        buf.extend_from_slice(&part.segment_id.to_be_bytes());
        buf.extend_from_slice(part.attempt_id.as_bytes());
        buf.extend_from_slice(part.pool_uuid.as_bytes());
        buf.extend_from_slice(&u32::try_from(part.set_idx).ok()?.to_be_bytes());
        buf.extend_from_slice(&part.plain_len.to_be_bytes());
        buf.extend_from_slice(&digest);
        buf.extend_from_slice(nonce);
        buf.extend_from_slice(key);
    }
    Some(buf)
}

fn take<const N: usize>(input: &mut &[u8]) -> Result<[u8; N], ExpressError> {
    let (head, tail) = input.split_first_chunk::<N>().ok_or_else(invalid)?;
    *input = tail;
    Ok(*head)
}

pub(super) fn decode(
    page: &PhysicalSegmentRef,
    mut bytes: &[u8],
    bucket: Uuid,
    object: Uuid,
) -> Result<Vec<PhysicalSegmentRef>, ExpressError> {
    let mut offset = page.offset_in_object;
    if &take(&mut bytes)? != MAGIC
        || Uuid::from_bytes(take(&mut bytes)?) != bucket
        || Uuid::from_bytes(take(&mut bytes)?) != object
        || u32::from_be_bytes(take(&mut bytes)?) != page.segment_id
        || u64::from_be_bytes(take(&mut bytes)?) != offset
    {
        return Err(invalid());
    }
    let [key_len] = take(&mut bytes)?;
    let stride = RECORD + usize::from(key_len);
    if key_len == 0 || bytes.len() != WIDTH * stride {
        return Err(invalid());
    }
    let mut parts = Vec::with_capacity(WIDTH);
    for mut record in bytes.chunks_exact(stride) {
        // MPU part numbers are not necessarily the logical part ordinals.
        // Retain the original segment ID for key derivation and decryption.
        let segment_id = u32::from_be_bytes(take(&mut record)?);
        let attempt_id = Uuid::from_bytes(take(&mut record)?);
        let pool_uuid = Uuid::from_bytes(take(&mut record)?);
        let set_idx = usize::try_from(u32::from_be_bytes(take(&mut record)?)).map_err(|_| invalid())?;
        let plain_len = u64::from_be_bytes(take(&mut record)?);
        let digest = take::<32>(&mut record)?;
        let nonce = take(&mut record)?;
        parts.push(PhysicalSegmentRef {
            segment_id,
            attempt_id,
            pool_uuid,
            set_idx,
            physical_key: internal_physical_key(bucket, object, segment_id, attempt_id),
            layout_gen: 2,
            offset_in_object: offset,
            plain_len,
            sha256_hex: faster_hex::hex_string(&digest),
            encryption: Some(DirectoryObjectEncryptionMeta {
                algorithm: DirectorySseAlgorithm::Aes256,
                kms_key_id: None,
                bucket_key_enabled: false,
                format_version: DirectoryEncryptionIdentity::FORMAT_WRAPPED,
                wrapped_key: Some(WrappedSegmentKey::Local(record.to_vec())),
                nonce,
            }),
            inline_bytes: None,
        });
        offset = offset.checked_add(plain_len).ok_or_else(invalid)?;
    }
    Ok(parts)
}
