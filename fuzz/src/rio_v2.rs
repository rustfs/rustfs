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

//! Fuzzing for `rustfs-rio-v2`: MinIO-compatible S2 index codec, S2 streaming compression/decompression,
//! and DARE v2 64 KiB package authenticated encryption (`EncryptReader` / `DecryptReader`).

use std::io::Cursor;

use arbitrary::Unstructured;
use bytes::Bytes;
use rustfs_rio::TryGetIndex;
use rustfs_rio_v2::{
    CompressReader, DecompressReader, DecryptReader, EncryptReader, decode_minio_index_bytes, derive_part_key,
    minio_index_storage_bytes,
};
use rustfs_utils::CompressionAlgorithm;
use tokio::io::{AsyncRead, AsyncReadExt};

const MAX_RAW_BYTES: usize = 96 * 1024;
const MAX_DECOMPRESS_OUTPUT: usize = 256 * 1024;

pub fn fuzz_rio_v2_compress_and_dare(data: &[u8]) {
    let capped = if data.len() > MAX_RAW_BYTES {
        &data[..MAX_RAW_BYTES]
    } else {
        data
    };

    // 1. Raw untrusted S2 index decoding (`s2idx` framed and headerless varint delta streams).
    if let Some(index) = decode_minio_index_bytes(&Bytes::copy_from_slice(capped)) {
        let encoded = minio_index_storage_bytes(&index);
        let round = decode_minio_index_bytes(&encoded).expect("re-encoded S2 index must decode");
        assert_eq!(round.total_uncompressed, index.total_uncompressed);
        assert_eq!(round.total_compressed, index.total_compressed);
    }

    crate::shared_runtime().block_on(async {
        // 2. Raw untrusted bytes into `DecompressReader` and `DecryptReader` (both AES-GCM & ChaCha20 frames).
        let mut s2_dec = DecompressReader::new(Cursor::new(capped.to_vec()), CompressionAlgorithm::Snappy);
        let _ = read_bounded(&mut s2_dec, MAX_DECOMPRESS_OUTPUT).await;

        let mut dare_dec = DecryptReader::new(Cursor::new(capped.to_vec()), [0x5A; 32], [0xA5; 12]);
        let _ = read_bounded(&mut dare_dec, MAX_DECOMPRESS_OUTPUT).await;

        // 3. Structured round-trip & tamper-detection invariants across 64 KiB DARE v2 & S2 block boundaries.
        let mut u = Unstructured::new(capped);
        exercise_s2_and_dare_roundtrips(&mut u).await;
    });
}

async fn exercise_s2_and_dare_roundtrips(u: &mut Unstructured<'_>) {
    let key: [u8; 32] = u.arbitrary().unwrap_or([0x11; 32]);
    let nonce: [u8; 12] = u.arbitrary().unwrap_or([0x22; 12]);
    let use_padding: bool = u.arbitrary().unwrap_or(false);
    let block_size: usize = u.int_in_range(256..=16 * 1024).unwrap_or(4096);
    let read_step: usize = u.int_in_range(17..=4096).unwrap_or(512);

    // Build deterministic plaintext capable of crossing the 64 KiB DARE v2 package boundary!
    let target_len: usize = if u.arbitrary::<bool>().unwrap_or(false) {
        u.int_in_range(65_530..=66_000).unwrap_or(65_537)
    } else {
        u.int_in_range(0..=8192).unwrap_or(1024)
    };
    let seed_slice = u.bytes(u.len().min(2048)).unwrap_or(b"rustfs-rio-v2");
    let mut plaintext = Vec::with_capacity(target_len);
    if seed_slice.is_empty() {
        plaintext.resize(target_len, 0x3C);
    } else {
        while plaintext.len() < target_len {
            let take = (target_len - plaintext.len()).min(seed_slice.len());
            plaintext.extend_from_slice(&seed_slice[..take]);
        }
    }

    // A. S2 CompressReader -> index round-trip -> DecompressReader round-trip.
    let mut comp_reader = if use_padding {
        CompressReader::with_encrypted_padding(Cursor::new(plaintext.clone()), CompressionAlgorithm::Snappy)
    } else {
        CompressReader::with_block_size(Cursor::new(plaintext.clone()), block_size, CompressionAlgorithm::Snappy)
    };
    let compressed = read_fragmented(&mut comp_reader, read_step).await.expect("S2 compress");
    if use_padding {
        assert_eq!(compressed.len() % 256, 0, "encrypted padding must align S2 stream to 256 bytes");
    }
    if let Some(idx) = comp_reader.try_get_index() {
        let storage_idx = minio_index_storage_bytes(idx);
        let decoded_idx = decode_minio_index_bytes(&storage_idx).expect("decode generated S2 index");
        assert_eq!(decoded_idx.total_uncompressed, plaintext.len() as i64);
    }
    let mut decomp_reader = DecompressReader::new(Cursor::new(compressed), CompressionAlgorithm::Snappy);
    let recovered_s2 = read_fragmented(&mut decomp_reader, read_step)
        .await
        .expect("S2 decompress valid stream");
    assert_eq!(recovered_s2, plaintext, "S2 compress/decompress round-trip mismatch");

    // B. DARE v2 single-part EncryptReader -> DecryptReader round-trip + tamper/truncation rejection.
    assert_eq!(derive_part_key(key, 1), derive_part_key(key, 1));
    assert_ne!(derive_part_key(key, 1), derive_part_key(key, 2));

    let mut enc_reader = EncryptReader::new(Cursor::new(plaintext.clone()), key, nonce);
    let ciphertext = read_fragmented(&mut enc_reader, read_step).await.expect("DARE v2 encrypt");

    let mut dec_reader = DecryptReader::new(Cursor::new(ciphertext.clone()), key, nonce);
    let recovered_dare = read_fragmented(&mut dec_reader, read_step)
        .await
        .expect("DARE v2 decrypt valid stream");
    assert_eq!(recovered_dare, plaintext, "DARE v2 encrypt/decrypt round-trip mismatch");

    if !ciphertext.is_empty() {
        // Flipping any single bit in header, payload, or GCM tag MUST fail decryption.
        let mut tampered = ciphertext.clone();
        let idx = u.arbitrary::<usize>().unwrap_or(0) % tampered.len();
        tampered[idx] ^= 0x01;
        let mut bad_dec = DecryptReader::new(Cursor::new(tampered), key, nonce);
        assert!(
            read_fragmented(&mut bad_dec, 4096).await.is_err(),
            "DARE v2 failed to reject 1-bit tampered ciphertext at byte {idx}"
        );

        // Multi-package truncation attack: stripping the final package when > 1 package exists MUST fail!
        const DARE_PKG_WIRE_SIZE: usize = 16 + 64 * 1024 + 16;
        if ciphertext.len() > DARE_PKG_WIRE_SIZE {
            let truncated = ciphertext[..DARE_PKG_WIRE_SIZE].to_vec();
            let mut trunc_dec = DecryptReader::new(Cursor::new(truncated), key, nonce);
            assert!(
                read_fragmented(&mut trunc_dec, 4096).await.is_err(),
                "DARE v2 failed to reject truncated non-final package stream"
            );
        }
    }
}

async fn read_bounded<R: AsyncRead + Unpin>(reader: &mut R, limit: usize) -> std::io::Result<Vec<u8>> {
    let mut out = Vec::new();
    let mut buf = [0u8; 4096];
    while out.len() < limit {
        let max_chunk = (limit - out.len()).min(buf.len());
        let n = reader.read(&mut buf[..max_chunk]).await?;
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
    }
    Ok(out)
}

async fn read_fragmented<R: AsyncRead + Unpin>(reader: &mut R, step: usize) -> std::io::Result<Vec<u8>> {
    let step = step.clamp(1, 8192);
    let mut out = Vec::new();
    let mut buf = vec![0u8; step];
    loop {
        let n = reader.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        out.extend_from_slice(&buf[..n]);
    }
    Ok(out)
}
