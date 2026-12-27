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

//! The stream layer the storage engine reads and writes objects through.
//!
//! A build compiles in exactly one variant of it. `native` and `m_compatible`
//! export the same functions, so everything outside this module calls them
//! without naming the build; the selection below is the only place that does.

#[cfg(feature = "m-compatible")]
mod m_compatible;
#[cfg(not(feature = "m-compatible"))]
mod native;

#[cfg(feature = "m-compatible")]
use m_compatible as variant;
#[cfg(not(feature = "m-compatible"))]
use native as variant;

pub use variant::*;

use rustfs_utils::CompressionAlgorithm;
use rustfs_utils::http::object_encryption_keys::SSEType;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadCompressionBackend {
    Legacy,
    V2,
}

/// Validate that replicated compression metadata can be read by this build.
///
/// # Errors
/// Returns an error for an unsupported compression scheme.
pub fn validate_compression_scheme(scheme: &str) -> std::io::Result<()> {
    compression_scheme_to_read_plan(scheme).map(|_| ())
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReadEncryptionBackend {
    Legacy,
    // Never constructed today — every read still selects Legacy — but the
    // decrypt paths of the variants carry live match arms for it. This is the
    // rio-v2 read seam (backlog#1638 / #1835), not dead code: deleting the
    // variant would delete those arms with it.
    #[allow(dead_code, reason = "rio-v2 read seam; match arms in the variants are live (backlog#1823)")]
    V2,
}

#[derive(Debug, Clone, Copy)]
pub struct WriteEncryption {
    key_bytes: [u8; 32],
    mode: WriteEncryptionMode,
    s3_content_etag: bool,
}

#[derive(Debug, Clone, Copy)]
enum WriteEncryptionMode {
    SinglepartObjectKey,
    Singlepart {
        base_nonce: [u8; 12],
    },
    MultipartLegacy {
        base_nonce: [u8; 12],
        multipart_part_number: usize,
    },
    MultipartObjectKey {
        multipart_part_number: u32,
    },
}

impl WriteEncryption {
    pub const fn singlepart_object_key(object_key: [u8; 32]) -> Self {
        Self {
            key_bytes: object_key,
            mode: WriteEncryptionMode::SinglepartObjectKey,
            s3_content_etag: false,
        }
    }

    pub const fn singlepart(key_bytes: [u8; 32], base_nonce: [u8; 12]) -> Self {
        Self {
            key_bytes,
            mode: WriteEncryptionMode::Singlepart { base_nonce },
            s3_content_etag: false,
        }
    }

    pub const fn multipart(key_bytes: [u8; 32], base_nonce: [u8; 12], multipart_part_number: usize) -> Self {
        Self {
            key_bytes,
            mode: WriteEncryptionMode::MultipartLegacy {
                base_nonce,
                multipart_part_number,
            },
            s3_content_etag: false,
        }
    }

    pub const fn multipart_object_key(object_key: [u8; 32], multipart_part_number: u32) -> Self {
        Self {
            key_bytes: object_key,
            mode: WriteEncryptionMode::MultipartObjectKey { multipart_part_number },
            s3_content_etag: false,
        }
    }

    /// SSE-S3 clients verify a single PUT or upload part against the MD5 of the original bytes.
    pub const fn for_sse_type(mut self, scheme: SSEType) -> Self {
        self.s3_content_etag = matches!(scheme, SSEType::SseS3);
        self
    }

    fn encrypt(self, reader: impl rustfs_rio::Reader + 'static, actual_size: i64) -> std::io::Result<HashReader> {
        let key = self.key_bytes;
        let encrypted = match self.mode {
            WriteEncryptionMode::SinglepartObjectKey => variant::encrypt_under_object_key(reader, key),
            WriteEncryptionMode::Singlepart { base_nonce } => variant::encrypt_singlepart(reader, key, base_nonce),
            WriteEncryptionMode::MultipartLegacy {
                base_nonce,
                multipart_part_number,
            } => variant::encrypt_part(reader, key, base_nonce, multipart_part_number),
            WriteEncryptionMode::MultipartObjectKey { multipart_part_number } => {
                variant::encrypt_part_under_object_key(reader, key, multipart_part_number)
            }
        };
        HashReader::from_reader(encrypted, HashReader::SIZE_PRESERVE_LAYER, actual_size, None, None, false)
    }
}

#[derive(Debug, Clone, Default)]
pub struct WritePlan {
    compression: Option<CompressionAlgorithm>,
    encryption: Option<WriteEncryption>,
}

impl WritePlan {
    pub const fn new() -> Self {
        Self {
            compression: None,
            encryption: None,
        }
    }

    pub const fn with_compression(mut self, algorithm: CompressionAlgorithm) -> Self {
        self.compression = Some(algorithm);
        self
    }

    pub const fn with_encryption(mut self, encryption: WriteEncryption) -> Self {
        self.encryption = Some(encryption);
        self
    }

    pub const fn is_passthrough(&self) -> bool {
        self.compression.is_none() && self.encryption.is_none()
    }

    pub fn apply(self, mut reader: HashReader, actual_size: i64) -> std::io::Result<HashReader> {
        if self.is_passthrough() {
            reader.encrypted_etag = false;
            return Ok(reader);
        }
        reader.wrap_preserving_checksum(|reader| self.apply_transforms(reader, actual_size))
    }

    fn apply_transforms(self, mut reader: HashReader, actual_size: i64) -> std::io::Result<HashReader> {
        let delegate_inner_etag = self.compression.is_none() && reader.is_etag_reader();
        let encrypted = self.encryption.is_some();
        let s3_content_etag = self.encryption.is_some_and(|enc| enc.s3_content_etag);
        // The incoming hash may be disabled or use a bucket-specific algorithm.
        // Hash the original stream so every SSE-S3 write has the same MD5 contract,
        // unless the incoming reader already yields the plaintext MD5.
        if s3_content_etag && !reader.is_content_md5_reader() {
            reader = HashReader::from_reader(
                rustfs_rio::EtagReader::new(reader, None),
                HashReader::SIZE_PRESERVE_LAYER,
                actual_size,
                None,
                None,
                false,
            )?;
        }
        if let Some(algorithm) = self.compression {
            reader = HashReader::from_reader(
                compression_reader(reader, algorithm, encrypted),
                HashReader::SIZE_PRESERVE_LAYER,
                actual_size,
                None,
                None,
                false,
            )?;
        }

        if let Some(encryption) = self.encryption
            && encryption.s3_content_etag
        {
            reader = encryption.encrypt(reader, actual_size)?;
        } else if let Some(encryption) = self.encryption {
            let etag_nonce = match encryption.mode {
                WriteEncryptionMode::Singlepart { base_nonce } => base_nonce,
                WriteEncryptionMode::SinglepartObjectKey => [0u8; 12],
                // Each part write needs an independent fingerprint, including a
                // retry at the same part number. This salt affects only the ETag
                // MAC; encryption framing and its data nonce stay unchanged.
                WriteEncryptionMode::MultipartLegacy { .. } | WriteEncryptionMode::MultipartObjectKey { .. } => rand::random(),
            };
            let protected_reader = rustfs_rio::EtagReader::new_encrypted(reader, encryption.key_bytes, etag_nonce)?
                .with_inner_etag_delegation(delegate_inner_etag);
            reader = encryption.encrypt(protected_reader, actual_size)?;
        }

        reader.encrypted_etag = encrypted && !s3_content_etag;
        Ok(reader)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use http::{HeaderMap, HeaderValue};
    use rustfs_rio::{Checksum, ChecksumType};
    use rustfs_utils::CompressionAlgorithm;
    use std::io::Cursor;
    use tokio::io::AsyncReadExt;

    #[tokio::test]
    async fn inherited_part_checksum_tracks_plaintext_through_each_write_plan() {
        let data = b"part one payload";
        let size = i64::try_from(data.len()).expect("part size");
        let compression = CompressionAlgorithm::default();
        let encryption = WriteEncryption::multipart_object_key([1; 32], 1).for_sse_type(SSEType::SseS3);
        for plan in [
            WritePlan::new(),
            WritePlan::new().with_compression(compression),
            WritePlan::new().with_encryption(encryption),
            WritePlan::new().with_compression(compression).with_encryption(encryption),
        ] {
            let mut source = HashReader::from_stream(Cursor::new(data), size, size, None, None, false).expect("part reader");
            source.add_calculated_checksum(ChecksumType::CRC32).expect("session CRC32");
            let mut reader = plan.apply(source, size).expect("apply write plan");
            assert_eq!(reader.content_crc_type(), Some(ChecksumType::CRC32));
            assert!(reader.checksum().is_none());
            reader.read_to_end(&mut Vec::new()).await.expect("drain stored part");
            assert_eq!(reader.content_crc().get("CRC32").map(String::as_str), Some("naWZrg=="));
        }
    }

    #[tokio::test]
    async fn sse_s3_content_etag_hashes_plaintext_before_compression_and_encryption() {
        let data = b"same bytes through each write plan";
        let size = data.len() as i64;
        let mut control = HashReader::from_stream(Cursor::new(data), size, size, None, None, false).unwrap();
        control.read_to_end(&mut Vec::new()).await.unwrap();
        let expected = control.try_resolve_etag().unwrap();
        for encryption in [
            WriteEncryption::singlepart([1; 32], [2; 12]),
            WriteEncryption::singlepart_object_key([1; 32]),
            WriteEncryption::multipart([1; 32], [2; 12], 1),
            WriteEncryption::multipart_object_key([1; 32], 1),
        ] {
            for compress in [false, true] {
                let mut plan = WritePlan::new().with_encryption(encryption.for_sse_type(SSEType::SseS3));
                if compress {
                    plan = plan.with_compression(CompressionAlgorithm::default());
                }
                let source = HashReader::from_stream(Cursor::new(data), size, size, None, None, false).unwrap();
                let mut reader = plan.apply(source, size).unwrap();
                let mut stored = Vec::new();
                reader.read_to_end(&mut stored).await.unwrap();
                assert_ne!(stored, data);
                assert_eq!(reader.try_resolve_etag().as_ref(), Some(&expected));
                assert!(!reader.encrypted_etag, "a plaintext MD5 cannot attest an opaque ETag");
            }
        }
    }

    #[tokio::test]
    async fn sse_s3_content_etag_stays_md5_when_the_bucket_etag_is_xxh3() {
        let data: &[u8] = b"xxh3 bucket, md5 object";
        let size = i64::try_from(data.len()).expect("test data size");
        let md5 = plaintext_md5(data).await;
        for compress in [false, true] {
            let source = HashReader::from_stream_with_etag(
                Cursor::new(data),
                size,
                size,
                None,
                None,
                false,
                rustfs_rio::EtagAlgorithm::Xxh3,
            )
            .expect("xxh3 reader");
            let mut plan =
                WritePlan::new().with_encryption(WriteEncryption::singlepart([1; 32], [2; 12]).for_sse_type(SSEType::SseS3));
            if compress {
                plan = plan.with_compression(CompressionAlgorithm::default());
            }
            let mut reader = plan.apply(source, size).expect("apply write plan");
            reader.read_to_end(&mut Vec::new()).await.expect("drain stored object");
            assert_eq!(reader.try_resolve_etag().as_ref(), Some(&md5), "compression = {compress}");
            assert!(!reader.encrypted_etag, "a plaintext MD5 cannot attest an opaque ETag");
        }
    }

    /// The MD5 of `data`, as the ETag a plaintext reader of these bytes yields.
    async fn plaintext_md5(data: &'static [u8]) -> String {
        let size = i64::try_from(data.len()).expect("test data size");
        let mut control = HashReader::from_stream(Cursor::new(data), size, size, None, None, false).expect("control reader");
        control.read_to_end(&mut Vec::new()).await.expect("read control");
        control.try_resolve_etag().expect("control MD5")
    }

    #[tokio::test]
    async fn sse_s3_content_etag_keeps_the_client_content_md5_check() {
        let data: &[u8] = b"client supplied md5";
        let size = i64::try_from(data.len()).expect("test data size");
        let md5 = plaintext_md5(data).await;
        let plan = WritePlan::new().with_encryption(WriteEncryption::singlepart([1; 32], [2; 12]).for_sse_type(SSEType::SseS3));

        let matching =
            HashReader::from_stream(Cursor::new(data), size, size, Some(md5.clone()), None, false).expect("reader with MD5");
        let mut reader = plan.clone().apply(matching, size).expect("apply write plan");
        reader
            .read_to_end(&mut Vec::new())
            .await
            .expect("matching Content-MD5 is accepted");
        assert_eq!(reader.try_resolve_etag().as_ref(), Some(&md5));

        let wrong = HashReader::from_stream(
            Cursor::new(data),
            size,
            size,
            Some("00000000000000000000000000000000".to_owned()),
            None,
            false,
        )
        .expect("reader with wrong MD5");
        let mut reader = plan.apply(wrong, size).expect("apply write plan");
        assert!(
            reader.read_to_end(&mut Vec::new()).await.is_err(),
            "a mismatching Content-MD5 must fail the write"
        );
    }

    #[tokio::test]
    async fn write_plan_encryption_persists_protected_etags_for_every_mode() {
        let data = b"Salary 2026: 85000 EUR";
        let size = i64::try_from(data.len()).expect("test data size");
        let mut control =
            HashReader::from_stream(Cursor::new(data), size, size, None, None, false).expect("create control reader");
        control.read_to_end(&mut Vec::new()).await.expect("read control plaintext");
        let md5 = control.try_resolve_etag().expect("control MD5");
        for encryption in [
            WriteEncryption::singlepart([1; 32], [1; 12]),
            WriteEncryption::singlepart_object_key([1; 32]),
            WriteEncryption::multipart([1; 32], [1; 12], 1),
            WriteEncryption::multipart_object_key([1; 32], 1),
        ] {
            let plaintext = HashReader::from_stream(Cursor::new(data), size, size, Some(md5.clone()), None, false)
                .expect("create checked reader");
            let mut reader = WritePlan::new()
                .with_encryption(encryption)
                .apply(plaintext, size)
                .expect("apply encryption");
            let mut ciphertext = Vec::new();
            reader.read_to_end(&mut ciphertext).await.expect("stream ciphertext");
            assert_ne!(ciphertext, data);
            let tag = reader.try_resolve_etag().expect("resolve persisted encrypted ETag");
            assert_ne!(tag, md5, "stored ETag must not reveal the plaintext MD5");
            assert_eq!(tag.len(), 32, "multipart ETags require a 16-byte hexadecimal part tag");
            assert_eq!(reader.try_resolve_etag().as_ref(), Some(&tag));
        }
    }

    #[tokio::test]
    async fn multipart_etags_are_unique_per_write_without_changing_data_encryption() {
        let plaintext = b"same confidential part";
        let size = i64::try_from(plaintext.len()).expect("test length");
        for object_key_mode in [false, true] {
            let mut tags = std::collections::HashSet::new();
            for part_number in [1, 2, 1] {
                let encryption = if object_key_mode {
                    WriteEncryption::multipart_object_key([7; 32], part_number)
                } else {
                    WriteEncryption::multipart([7; 32], [9; 12], part_number as usize)
                };
                let source = HashReader::from_stream(Cursor::new(plaintext), size, size, None, None, false).expect("plaintext");
                let mut reader = WritePlan::new()
                    .with_encryption(encryption)
                    .apply(source, size)
                    .expect("part plan");
                let mut ciphertext = Vec::new();
                reader.read_to_end(&mut ciphertext).await.expect("encrypt part");
                let tag = reader.try_resolve_etag().expect("part fingerprint");
                assert_eq!(reader.try_resolve_etag().as_ref(), Some(&tag), "reading a stored result stays stable");
                assert!(
                    tags.insert(tag),
                    "different part numbers and retries must not identify matching plaintext"
                );
                let stored = Cursor::new(ciphertext);
                let mut decrypt = if object_key_mode {
                    decrypt_multipart_reader_with_object_key(stored, [7; 32], vec![part_number as usize], 0)
                } else {
                    // The backend that reads what this build's writer produced:
                    // the build's own reader, which a default build has only one of.
                    decrypt_multipart_reader(stored, [7; 32], [9; 12], vec![part_number as usize], ReadEncryptionBackend::V2, 0)
                };
                let mut decoded = Vec::new();
                decrypt
                    .read_to_end(&mut decoded)
                    .await
                    .expect("existing data nonce still decrypts");
                assert_eq!(decoded, plaintext);
            }
        }
    }

    async fn assert_non_trailing_checksum_survives(plan: WritePlan) {
        let plaintext = b"checksum-context-through-write-plan".repeat(256);
        let actual_size = plaintext.len() as i64;
        let checksum = Checksum::new_from_data(ChecksumType::CRC32, &plaintext).expect("create CRC32 checksum");
        let mut reader = HashReader::from_stream(Cursor::new(plaintext), actual_size, actual_size, None, None, false)
            .expect("create hash reader");
        reader
            .add_non_trailing_checksum(Some(checksum.clone()), false)
            .expect("attach plaintext checksum");

        let mut transformed = plan.apply(reader, actual_size).expect("apply write plan");
        assert_eq!(transformed.content_crc_type(), Some(ChecksumType::CRC32));

        let mut transformed_bytes = Vec::new();
        transformed
            .read_to_end(&mut transformed_bytes)
            .await
            .expect("stream transformed data without rehashing ciphertext");

        assert!(!transformed_bytes.is_empty());
        assert_eq!(transformed.content_crc().get("CRC32"), Some(&checksum.encoded));
    }

    #[tokio::test]
    async fn write_plan_preserves_non_trailing_checksum_context_across_transforms() {
        assert_non_trailing_checksum_survives(WritePlan::new().with_compression(CompressionAlgorithm::default())).await;
        assert_non_trailing_checksum_survives(
            WritePlan::new().with_encryption(WriteEncryption::singlepart([0x5Au8; 32], [0xA5u8; 12])),
        )
        .await;
        assert_non_trailing_checksum_survives(
            WritePlan::new()
                .with_compression(CompressionAlgorithm::default())
                .with_encryption(WriteEncryption::singlepart([0x5Au8; 32], [0xA5u8; 12])),
        )
        .await;
    }

    #[tokio::test]
    async fn write_plan_preserves_trailing_checksum_type_across_transforms() {
        let plaintext = b"trailing-checksum-context".to_vec();
        let actual_size = plaintext.len() as i64;
        let mut reader = HashReader::from_stream(Cursor::new(plaintext), actual_size, actual_size, None, None, false)
            .expect("create hash reader");
        let mut headers = HeaderMap::new();
        headers.insert("x-amz-trailer", HeaderValue::from_static("x-amz-checksum-crc32"));
        reader
            .add_checksum(&headers, None, false)
            .expect("attach trailing checksum metadata");

        let transformed = WritePlan::new()
            .with_encryption(WriteEncryption::singlepart([0x5Au8; 32], [0xA5u8; 12]))
            .apply(reader, actual_size)
            .expect("apply encryption plan");

        assert_eq!(
            transformed.content_crc_type(),
            Some(ChecksumType(ChecksumType::CRC32.0 | ChecksumType::TRAILING.0))
        );
    }

    #[tokio::test]
    async fn write_plan_passthrough_keeps_plaintext() {
        let plaintext = b"write-plan-plain".to_vec();
        let reader = HashReader::from_stream(
            Cursor::new(plaintext.clone()),
            plaintext.len() as i64,
            plaintext.len() as i64,
            None,
            None,
            false,
        )
        .expect("create hash reader");

        let mut reader = WritePlan::new()
            .apply(reader, plaintext.len() as i64)
            .expect("apply passthrough plan");

        let mut actual = Vec::new();
        reader.read_to_end(&mut actual).await.expect("read passthrough stream");

        assert_eq!(actual, plaintext);
    }

    #[tokio::test]
    async fn write_plan_compress_then_encrypt_multipart_roundtrip() {
        let plaintext = b"abcdefghijklmnopqrstuvwxyz".repeat(128);
        let actual_size = plaintext.len() as i64;
        let key_bytes = [0x5Au8; 32];
        let base_nonce = [0xA5u8; 12];
        let part_number = 7;

        let reader = HashReader::from_stream(Cursor::new(plaintext.clone()), actual_size, actual_size, None, None, false)
            .expect("create hash reader");

        let mut transformed = WritePlan::new()
            .with_compression(CompressionAlgorithm::default())
            .with_encryption(WriteEncryption::multipart(key_bytes, base_nonce, part_number))
            .apply(reader, actual_size)
            .expect("apply transform plan");

        let mut ciphertext = Vec::new();
        transformed
            .read_to_end(&mut ciphertext)
            .await
            .expect("read transformed ciphertext");

        let decrypt_reader = DecryptReader::new_multipart(Cursor::new(ciphertext), key_bytes, base_nonce, vec![part_number]);
        let mut decompressed = DecompressReader::new(Box::new(decrypt_reader), CompressionAlgorithm::default());

        let mut actual = Vec::new();
        decompressed
            .read_to_end(&mut actual)
            .await
            .expect("decrypt and decompress transformed stream");

        assert_eq!(actual, plaintext);
    }

    #[tokio::test]
    async fn ghsa_pmvm_write_plan_multipart_direct_and_object_key_never_reuse_nonce() {
        let first: Vec<u8> = (0..70_000).map(|i| ((i * 17 + 3) % 251) as u8).collect();
        let second: Vec<u8> = (0..70_000).map(|i| ((i * 29 + 11) % 241) as u8).collect();
        let part_two: Vec<u8> = (0..20_000).map(|i| ((i * 13 + 7) % 239) as u8).collect();
        let key_bytes = [0x42u8; 32];
        let base_nonce = [0x99u8; 12];

        async fn encrypt_via_plan(data: &[u8], encryption: WriteEncryption) -> Vec<u8> {
            let size = i64::try_from(data.len()).expect("part size fits i64");
            let source =
                HashReader::from_stream(Cursor::new(data.to_vec()), size, size, None, None, false).expect("part hash reader");
            let mut reader = WritePlan::new()
                .with_encryption(encryption)
                .apply(source, size)
                .expect("apply multipart write plan");
            let mut ciphertext = Vec::new();
            reader.read_to_end(&mut ciphertext).await.expect("encrypt part");
            ciphertext
        }

        temp_env::async_with_vars([(rustfs_config::ENV_RUSTFS_ENCRYPTION_MULTIPART_SEGMENT_NONCE, None::<&str>)], async {
            #[cfg(not(feature = "m-compatible"))]
            for object_key_mode in [false, true] {
                let enc_part1 = || {
                    if object_key_mode {
                        WriteEncryption::multipart_object_key(key_bytes, 1)
                    } else {
                        WriteEncryption::multipart(key_bytes, base_nonce, 1)
                    }
                };
                let enc_part2 = if object_key_mode {
                    WriteEncryption::multipart_object_key(key_bytes, 2)
                } else {
                    WriteEncryption::multipart(key_bytes, base_nonce, 2)
                };

                let ct_first = encrypt_via_plan(&first, enc_part1()).await;
                let ct_second = encrypt_via_plan(&second, enc_part1()).await;
                let ct_part_two = encrypt_via_plan(&part_two, enc_part2).await;

                // Both direct-key and object-key multipart writes must open with an
                // authenticated 37-byte 0x03 segment-nonce frame carrying a fresh 12-byte nonce.
                assert_eq!(ct_first[0], 0x03, "object_key_mode={object_key_mode}");
                assert_eq!(ct_second[0], 0x03, "object_key_mode={object_key_mode}");
                assert_ne!(
                    &ct_first[9..21],
                    &ct_second[9..21],
                    "re-uploading part 1 must draw a distinct 12-byte segment nonce (object_key_mode={object_key_mode})"
                );

                let mut combined = ct_second;
                combined.extend_from_slice(&ct_part_two);
                let mut decrypt = if object_key_mode {
                    decrypt_multipart_reader_with_object_key(Cursor::new(combined), key_bytes, vec![1, 2], 0)
                } else {
                    decrypt_multipart_reader(
                        Cursor::new(combined),
                        key_bytes,
                        base_nonce,
                        vec![1, 2],
                        ReadEncryptionBackend::Legacy,
                        0,
                    )
                };
                let mut decoded = Vec::new();
                decrypt
                    .read_to_end(&mut decoded)
                    .await
                    .expect("multi-frame multipart object decrypts");
                let mut expected = second.clone();
                expected.extend_from_slice(&part_two);
                assert_eq!(decoded, expected, "object_key_mode={object_key_mode}");
            }

            #[cfg(feature = "m-compatible")]
            {
                let ct_first = encrypt_via_plan(&first, WriteEncryption::multipart_object_key(key_bytes, 1)).await;
                let ct_second = encrypt_via_plan(&second, WriteEncryption::multipart_object_key(key_bytes, 1)).await;
                let ct_part_two = encrypt_via_plan(&part_two, WriteEncryption::multipart_object_key(key_bytes, 2)).await;

                // DARE 2.0 header bytes [4..16] carry the per-upload random 12-byte stream nonce.
                assert_ne!(&ct_first[4..16], &ct_second[4..16]);

                let mut combined = ct_second;
                combined.extend_from_slice(&ct_part_two);
                let mut decrypt = decrypt_multipart_reader_with_object_key(Cursor::new(combined), key_bytes, vec![1, 2], 0);
                let mut decoded = Vec::new();
                decrypt
                    .read_to_end(&mut decoded)
                    .await
                    .expect("multi-package object-key multipart object decrypts");
                let mut expected = second.clone();
                expected.extend_from_slice(&part_two);
                assert_eq!(decoded, expected);
            }
        })
        .await;
    }
}
