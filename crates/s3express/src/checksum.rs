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

//! Incremental length-based checksum combination for S3 Express One Zone
//! (`CRC32`, `CRC32C`, `CRC64NVME`) plus part-level `SHA1`/`SHA256` validation.

use crate::ExpressError;
use base64_simd::STANDARD as BASE64;
use crc_fast::CrcAlgorithm;
use serde::{Deserialize, Serialize};
use sha1::Sha1;
use sha2::{Digest, Sha256};

/// Checksum algorithm supported on S3 Express One Zone directory buckets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub enum ExpressChecksumAlgorithm {
    Crc32,
    Crc32c,
    Crc64Nvme,
    Sha1,
    Sha256,
}

/// Checksum combination mode (`FULL_OBJECT` vs `COMPOSITE`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExpressChecksumType {
    FullObject,
    Composite,
}

/// Persisted incremental checksum state for a directory bucket object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectChecksumState {
    pub algorithm: ExpressChecksumAlgorithm,
    pub checksum_type: ExpressChecksumType,
    /// Current combined value:
    /// - For CRC32/CRC32C: big-endian 4 bytes
    /// - For CRC64NVME: big-endian 8 bytes
    /// - For FULL_OBJECT SHA1/SHA256 (single part) or COMPOSITE SHA1/SHA256: digest bytes
    pub raw_digest: Vec<u8>,
    /// Number of parts reflected in a `COMPOSITE` checksum (`<base64>-<count>`).
    pub part_count: u32,
    /// Per-part raw digests retained for `COMPOSITE` recalculation (SHA1/SHA256 or CRC32/CRC32C composite).
    pub part_digests: Vec<Vec<u8>>,
}

impl ExpressChecksumAlgorithm {
    /// Parse an AWS checksum algorithm header value.
    pub fn parse_header(raw: &str) -> Result<Self, ExpressError> {
        match raw.trim().to_ascii_uppercase().as_str() {
            "CRC32" => Ok(Self::Crc32),
            "CRC32C" => Ok(Self::Crc32c),
            "CRC64NVME" => Ok(Self::Crc64Nvme),
            "SHA1" => Ok(Self::Sha1),
            "SHA256" => Ok(Self::Sha256),
            other => Err(ExpressError::InvalidArgument(format!("Unsupported checksum algorithm '{other}'"))),
        }
    }

    /// Canonical AWS wire name.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Crc32 => "CRC32",
            Self::Crc32c => "CRC32C",
            Self::Crc64Nvme => "CRC64NVME",
            Self::Sha1 => "SHA1",
            Self::Sha256 => "SHA256",
        }
    }

    /// Canonical AWS response header name.
    #[must_use]
    pub const fn header_name(self) -> &'static str {
        match self {
            Self::Crc32 => "x-amz-checksum-crc32",
            Self::Crc32c => "x-amz-checksum-crc32c",
            Self::Crc64Nvme => "x-amz-checksum-crc64nvme",
            Self::Sha1 => "x-amz-checksum-sha1",
            Self::Sha256 => "x-amz-checksum-sha256",
        }
    }

    /// Expected raw digest length in bytes.
    #[must_use]
    pub const fn raw_len(self) -> usize {
        match self {
            Self::Crc32 | Self::Crc32c => 4,
            Self::Crc64Nvme => 8,
            Self::Sha1 => 20,
            Self::Sha256 => 32,
        }
    }

    /// Whether this algorithm supports mathematical length-based incremental `FULL_OBJECT` combining.
    #[must_use]
    pub const fn supports_full_object_combine(self) -> bool {
        matches!(self, Self::Crc32 | Self::Crc32c | Self::Crc64Nvme)
    }

    /// Validate `(algorithm, checksum_type)` per AWS S3 Express rules:
    /// - `CRC64NVME` + `COMPOSITE` is explicitly forbidden
    /// - `SHA1`/`SHA256` support `COMPOSITE` for multi-part/appended objects and `FULL_OBJECT` only for single-shot puts
    pub fn validate_type(self, ty: ExpressChecksumType) -> Result<(), ExpressError> {
        if self == Self::Crc64Nvme && ty == ExpressChecksumType::Composite {
            return Err(ExpressError::InvalidRequest(
                "CRC64NVME checksum algorithm does not support COMPOSITE checksum type".into(),
            ));
        }
        Ok(())
    }

    /// Compute the raw digest for a byte slice.
    #[must_use]
    pub fn compute_raw(self, data: &[u8]) -> Vec<u8> {
        match self {
            Self::Crc32 => {
                let v = crc_fast::checksum(CrcAlgorithm::Crc32IsoHdlc, data) as u32;
                v.to_be_bytes().to_vec()
            }
            Self::Crc32c => {
                let v = crc_fast::checksum(CrcAlgorithm::Crc32Iscsi, data) as u32;
                v.to_be_bytes().to_vec()
            }
            Self::Crc64Nvme => {
                let v = crc_fast::checksum(CrcAlgorithm::Crc64Nvme, data);
                v.to_be_bytes().to_vec()
            }
            Self::Sha1 => Sha1::digest(data).to_vec(),
            Self::Sha256 => Sha256::digest(data).to_vec(),
        }
    }

    /// Compute the base64-encoded digest for a byte slice.
    #[must_use]
    pub fn compute_base64(self, data: &[u8]) -> String {
        BASE64.encode_to_string(self.compute_raw(data))
    }

    /// Combine two CRC digests given the exact plaintext byte length `len2` of the second slice.
    pub fn combine_crc(self, crc1: &[u8], crc2: &[u8], len2: u64) -> Result<Vec<u8>, ExpressError> {
        match self {
            Self::Crc32 => {
                let a = parse_u32_be(crc1)?;
                let b = parse_u32_be(crc2)?;
                let combined = crc_fast::checksum_combine(CrcAlgorithm::Crc32IsoHdlc, u64::from(a), u64::from(b), len2) as u32;
                Ok(combined.to_be_bytes().to_vec())
            }
            Self::Crc32c => {
                let a = parse_u32_be(crc1)?;
                let b = parse_u32_be(crc2)?;
                let combined = crc_fast::checksum_combine(CrcAlgorithm::Crc32Iscsi, u64::from(a), u64::from(b), len2) as u32;
                Ok(combined.to_be_bytes().to_vec())
            }
            Self::Crc64Nvme => {
                let a = parse_u64_be(crc1)?;
                let b = parse_u64_be(crc2)?;
                let combined = crc_fast::checksum_combine(CrcAlgorithm::Crc64Nvme, a, b, len2);
                Ok(combined.to_be_bytes().to_vec())
            }
            Self::Sha1 | Self::Sha256 => Err(ExpressError::InvalidRequest(format!(
                "{} cannot be incrementally combined into a FULL_OBJECT checksum",
                self.as_str()
            ))),
        }
    }

    /// Compute a composite checksum over part raw digests (`H(part1 || part2 || ...)`).
    pub fn compute_composite(self, part_digests: &[Vec<u8>]) -> Result<Vec<u8>, ExpressError> {
        if self == Self::Crc64Nvme {
            return Err(ExpressError::InvalidRequest("CRC64NVME does not support COMPOSITE checksums".into()));
        }
        let mut concat = Vec::with_capacity(part_digests.len() * self.raw_len());
        for digest in part_digests {
            if digest.len() != self.raw_len() {
                return Err(ExpressError::InvalidDigest(format!("Part digest length mismatch for {}", self.as_str())));
            }
            concat.extend_from_slice(digest);
        }
        Ok(self.compute_raw(&concat))
    }

    /// Verify a base64-encoded expected checksum against `data`.
    pub fn verify_base64(self, data: &[u8], expected_b64: &str) -> Result<Vec<u8>, ExpressError> {
        let actual = self.compute_raw(data);
        let expected = BASE64
            .decode_to_vec(expected_b64.trim().as_bytes())
            .map_err(|_| ExpressError::InvalidDigest(format!("Malformed base64 checksum for {}", self.as_str())))?;
        if expected.len() != self.raw_len() {
            return Err(ExpressError::InvalidDigest(format!("Invalid digest length for {}", self.as_str())));
        }
        if actual != expected {
            return Err(ExpressError::BadDigest(format!(
                "The {} you specified did not match the calculated checksum",
                self.as_str()
            )));
        }
        Ok(actual)
    }
}

impl ObjectChecksumState {
    /// Initialize checksum state from the first object write.
    pub fn new_single(
        algorithm: ExpressChecksumAlgorithm,
        checksum_type: ExpressChecksumType,
        raw_digest: Vec<u8>,
    ) -> Result<Self, ExpressError> {
        algorithm.validate_type(checksum_type)?;
        if raw_digest.len() != algorithm.raw_len() {
            return Err(ExpressError::InvalidDigest("Checksum digest length mismatch".into()));
        }
        let stored_digest = match checksum_type {
            ExpressChecksumType::FullObject => raw_digest.clone(),
            ExpressChecksumType::Composite => algorithm.compute_composite(std::slice::from_ref(&raw_digest))?,
        };
        Ok(Self {
            algorithm,
            checksum_type,
            raw_digest: stored_digest,
            part_count: 1,
            part_digests: vec![raw_digest],
        })
    }

    /// Advance checksum state with an appended segment of `append_len` plaintext bytes.
    pub fn append_segment(
        &self,
        append_algorithm: ExpressChecksumAlgorithm,
        append_raw_digest: Vec<u8>,
        append_len: u64,
    ) -> Result<Self, ExpressError> {
        if append_algorithm != self.algorithm {
            return Err(ExpressError::InvalidRequest(format!(
                "Append checksum algorithm {} does not match existing object algorithm {}",
                append_algorithm.as_str(),
                self.algorithm.as_str()
            )));
        }
        if append_raw_digest.len() != self.algorithm.raw_len() {
            return Err(ExpressError::InvalidDigest("Append digest length mismatch".into()));
        }
        match self.checksum_type {
            ExpressChecksumType::FullObject if append_len == 0 => {
                // Empty appends advance the object part count without changing its bytes,
                // including for single-shot SHA digests which cannot otherwise be combined.
                Ok(Self {
                    algorithm: self.algorithm,
                    checksum_type: self.checksum_type,
                    raw_digest: self.raw_digest.clone(),
                    part_count: self.part_count.saturating_add(1),
                    part_digests: Vec::new(),
                })
            }
            ExpressChecksumType::FullObject => {
                if !self.algorithm.supports_full_object_combine() {
                    return Err(ExpressError::InvalidRequest(format!(
                        "Cannot append with FULL_OBJECT checksum using {}; SHA1/SHA256 require COMPOSITE or CRC algorithms",
                        self.algorithm.as_str()
                    )));
                }
                let combined = self.algorithm.combine_crc(&self.raw_digest, &append_raw_digest, append_len)?;
                Ok(Self {
                    algorithm: self.algorithm,
                    checksum_type: ExpressChecksumType::FullObject,
                    raw_digest: combined,
                    part_count: self.part_count.saturating_add(1),
                    part_digests: Vec::new(),
                })
            }
            ExpressChecksumType::Composite => {
                let mut parts = self.part_digests.clone();
                parts.push(append_raw_digest);
                let composite = self.algorithm.compute_composite(&parts)?;
                let count = u32::try_from(parts.len()).unwrap_or(u32::MAX);
                Ok(Self {
                    algorithm: self.algorithm,
                    checksum_type: ExpressChecksumType::Composite,
                    raw_digest: composite,
                    part_count: count,
                    part_digests: parts,
                })
            }
        }
    }

    /// Compute the composite once rather than re-hashing every prefix while completing a large upload.
    pub(crate) fn from_multipart(
        algorithm: ExpressChecksumAlgorithm,
        checksum_type: ExpressChecksumType,
        parts: Vec<(Vec<u8>, u64)>,
    ) -> Result<Self, ExpressError> {
        let part_count = u32::try_from(parts.len()).map_err(|_| ExpressError::TooManyParts("Too many digests".into()))?;
        if parts.is_empty() {
            return Err(ExpressError::InvalidPart("No part digests to combine".into()));
        }
        if checksum_type == ExpressChecksumType::Composite {
            let part_digests: Vec<_> = parts.into_iter().map(|(raw, _)| raw).collect();
            let raw_digest = algorithm.compute_composite(&part_digests)?;
            return Ok(Self {
                algorithm,
                checksum_type,
                raw_digest,
                part_count,
                part_digests,
            });
        }
        let mut parts = parts.into_iter();
        let (first, _) = parts
            .next()
            .ok_or_else(|| ExpressError::InvalidPart("No first digest".into()))?;
        let mut state = Self::new_single(algorithm, checksum_type, first)?;
        for (raw, size) in parts {
            state = state.append_segment(algorithm, raw, size)?;
        }
        Ok(state)
    }

    /// Validate completion headers against the exact parts selected for publication.
    pub(crate) fn validate_completion(
        calculated: Option<&Self>,
        expected: Option<&(ExpressChecksumAlgorithm, String)>,
        expected_type: Option<ExpressChecksumType>,
    ) -> Result<(), ExpressError> {
        if let Some(ty) = expected_type
            && calculated.map(|cs| cs.checksum_type) != Some(ty)
        {
            return Err(ExpressError::BadDigest("Checksum type does not match the multipart upload".into()));
        }
        let Some((algorithm, value)) = expected else {
            return Ok(());
        };
        let Some(cs) = calculated.filter(|cs| cs.algorithm == *algorithm) else {
            return Err(ExpressError::BadDigest("Checksum algorithm does not match the multipart upload".into()));
        };
        let value = value.trim();
        let digest = BASE64.encode_to_string(&cs.raw_digest);
        if value != digest && !(cs.checksum_type == ExpressChecksumType::Composite && value == cs.header_value()) {
            return Err(ExpressError::BadDigest("Checksum does not match the completed object".into()));
        }
        Ok(())
    }

    /// Format the wire checksum header value (`<base64>` for `FULL_OBJECT`, `<base64>-<parts>` for `COMPOSITE`).
    #[must_use]
    pub fn header_value(&self) -> String {
        let encoded = BASE64.encode_to_string(&self.raw_digest);
        match self.checksum_type {
            ExpressChecksumType::FullObject => encoded,
            ExpressChecksumType::Composite => format!("{encoded}-{}", self.part_count),
        }
    }

    /// Canonical `x-amz-checksum-type` header value.
    #[must_use]
    pub const fn type_header_value(&self) -> &'static str {
        match self.checksum_type {
            ExpressChecksumType::FullObject => "FULL_OBJECT",
            ExpressChecksumType::Composite => "COMPOSITE",
        }
    }
}

fn parse_u32_be(bytes: &[u8]) -> Result<u32, ExpressError> {
    let arr: [u8; 4] = bytes
        .try_into()
        .map_err(|_| ExpressError::InvalidDigest("Expected 4-byte CRC32/CRC32C digest".into()))?;
    Ok(u32::from_be_bytes(arr))
}

fn parse_u64_be(bytes: &[u8]) -> Result<u64, ExpressError> {
    let arr: [u8; 8] = bytes
        .try_into()
        .map_err(|_| ExpressError::InvalidDigest("Expected 8-byte CRC64NVME digest".into()))?;
    Ok(u64::from_be_bytes(arr))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn completion_verifies_aggregate_not_the_last_part_and_checks_composite_count() {
        let alg = ExpressChecksumAlgorithm::Sha256;
        let parts = vec![(alg.compute_raw(b"first"), 5), (alg.compute_raw(b"last"), 4)];
        let raw = alg.compute_base64(&[parts[0].0.as_slice(), parts[1].0.as_slice()].concat());
        let combined = ObjectChecksumState::from_multipart(alg, ExpressChecksumType::Composite, parts).expect("composite");
        assert_eq!(combined.header_value(), format!("{raw}-2"));
        for value in [raw.clone(), format!("{raw}-2")] {
            ObjectChecksumState::validate_completion(Some(&combined), Some(&(alg, value)), None).expect("correct digest");
        }
        for value in [alg.compute_base64(b"last"), format!("{raw}-1")] {
            assert!(matches!(
                ObjectChecksumState::validate_completion(Some(&combined), Some(&(alg, value)), None),
                Err(ExpressError::BadDigest(_))
            ));
        }
    }

    #[test]
    fn incremental_crc_combine_matches_full_object_for_all_three_crcs() {
        let part1 = b"Hello, RustFS S3 Express One Zone! ";
        let part2 = b"Append segment #2 with binary bytes \x00\xff\x10\x7f.";
        let part3 = b" Final segment!";
        let mut full = Vec::new();
        full.extend_from_slice(part1);
        full.extend_from_slice(part2);
        full.extend_from_slice(part3);

        for alg in [
            ExpressChecksumAlgorithm::Crc32,
            ExpressChecksumAlgorithm::Crc32c,
            ExpressChecksumAlgorithm::Crc64Nvme,
        ] {
            let d1 = alg.compute_raw(part1);
            let d2 = alg.compute_raw(part2);
            let d3 = alg.compute_raw(part3);

            let state = ObjectChecksumState::new_single(alg, ExpressChecksumType::FullObject, d1)
                .unwrap()
                .append_segment(alg, d2, part2.len() as u64)
                .unwrap()
                .append_segment(alg, d3, part3.len() as u64)
                .unwrap();

            assert_eq!(state.raw_digest, alg.compute_raw(&full), "mismatch for {alg:?}");
        }
    }

    #[test]
    fn rejects_crc64nvme_composite_and_sha256_full_object_append() {
        assert!(
            ExpressChecksumAlgorithm::Crc64Nvme
                .validate_type(ExpressChecksumType::Composite)
                .is_err()
        );
        let d1 = ExpressChecksumAlgorithm::Sha256.compute_raw(b"abc");
        let s = ObjectChecksumState::new_single(ExpressChecksumAlgorithm::Sha256, ExpressChecksumType::FullObject, d1).unwrap();
        let d2 = ExpressChecksumAlgorithm::Sha256.compute_raw(b"def");
        assert!(s.append_segment(ExpressChecksumAlgorithm::Sha256, d2, 3).is_err());
    }
}
