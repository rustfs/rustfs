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

//! Fuzzing for `rustfs-checksums` (all 9 algorithms, chunk-split invariance, wire trailer sizes,
//! differential parity with `rustfs-rio::Checksum`) and `aws-chunked` trailing checksum verification
//! via `rustfs_rio::{HashReader, TrailerSource, TrailerValue}`.

use std::io::Cursor;
use std::str::FromStr;
use std::sync::Arc;

use arbitrary::Unstructured;
use http::{HeaderMap, HeaderName, HeaderValue};
use rustfs_checksums::http::HttpChecksum;
use rustfs_checksums::{Checksum as ChecksumTrait, ChecksumAlgorithm};
use rustfs_rio::{
    Checksum as RioChecksum, ChecksumType as RioChecksumType, HashReader, SharedTrailerSource, TrailerSource, TrailerValue,
    get_content_checksum,
};
use tokio::io::{AsyncReadExt, BufReader};

const MAX_BYTES: usize = 32 * 1024;

const ALL_ALGORITHMS: &[(ChecksumAlgorithm, Option<RioChecksumType>)] = &[
    (ChecksumAlgorithm::Crc32, Some(RioChecksumType::CRC32)),
    (ChecksumAlgorithm::Crc32c, Some(RioChecksumType::CRC32C)),
    (ChecksumAlgorithm::Crc64Nvme, Some(RioChecksumType::CRC64_NVME)),
    (ChecksumAlgorithm::Sha1, Some(RioChecksumType::SHA1)),
    (ChecksumAlgorithm::Sha256, Some(RioChecksumType::SHA256)),
    // Sha512 raw digest is 64 bytes: exercises the exact 64-byte stack fast-path boundary in `base64::with_encoded`!
    (ChecksumAlgorithm::Sha512, None),
    (ChecksumAlgorithm::Xxhash3, None),
    (ChecksumAlgorithm::Xxhash64, None),
    (ChecksumAlgorithm::Xxhash128, None),
];

struct FixedTrailer {
    expected_name: &'static str,
    state: TrailerValue,
}

impl TrailerSource for FixedTrailer {
    fn lookup(&self, name: &str) -> TrailerValue {
        if name.eq_ignore_ascii_case(self.expected_name) {
            self.state.clone()
        } else {
            TrailerValue::Missing
        }
    }
}

pub fn fuzz_aws_chunked_and_checksums(data: &[u8]) {
    let capped = if data.len() > MAX_BYTES { &data[..MAX_BYTES] } else { data };
    let lossy = String::from_utf8_lossy(capped);
    let text = crate::clamp_utf8(&lossy, 512);

    // 1. Algorithm name parsing invariants (`md5`/`MD5` must always fail!).
    assert!(ChecksumAlgorithm::from_str("md5").is_err());
    assert!(ChecksumAlgorithm::from_str("MD5").is_err());
    if let Ok(parsed_alg) = ChecksumAlgorithm::from_str(text) {
        assert_eq!(ChecksumAlgorithm::from_str(parsed_alg.as_str()).ok(), Some(parsed_alg));
        assert_eq!(ChecksumAlgorithm::from_str(parsed_alg.s3_algorithm_name()).ok(), Some(parsed_alg));
    }

    let mut u = Unstructured::new(capped);
    let alg_idx: usize = u.int_in_range(0..=ALL_ALGORITHMS.len() - 1).unwrap_or(0);
    let (algo, rio_match) = ALL_ALGORITHMS[alg_idx];
    let payload_len: usize = u.int_in_range(0..=capped.len().min(8192)).unwrap_or(capped.len().min(512));
    let payload = &capped[..payload_len];

    // 2. Single-shot vs arbitrary multi-chunk `update` invariance + wire trailer accounting.
    let mut single = algo.into_impl();
    ChecksumTrait::update(&mut *single, payload);
    assert_eq!(ChecksumTrait::size(&*single) as usize, algo.raw_len());
    let expected_wire_size = HttpChecksum::size(&*single) as usize;
    let single_raw = single.finalize();
    assert_eq!(single_raw.len(), algo.raw_len());

    let mut chunked_raw_hasher = algo.into_impl();
    let mut chunked_hdr_hasher = algo.into_impl();
    let mut pos = 0usize;
    while pos < payload.len() {
        let step = u.int_in_range(1..=257).unwrap_or(31).min(payload.len() - pos);
        ChecksumTrait::update(&mut *chunked_raw_hasher, &payload[pos..pos + step]);
        ChecksumTrait::update(&mut *chunked_hdr_hasher, &payload[pos..pos + step]);
        pos += step;
    }
    let chunked_raw = chunked_raw_hasher.finalize();
    assert_eq!(chunked_raw, single_raw, "multi-chunk checksum diverged from single-shot");

    let hdr_val = chunked_hdr_hasher.header_value();
    let hdr_val_str = hdr_val.to_str().expect("base64 checksum header must be visible ASCII");
    assert_eq!(
        expected_wire_size,
        algo.http_header_name().len() + 1 + hdr_val_str.len(),
        "HttpChecksum::size wire trailer length mismatch"
    );

    let mut map_hasher = algo.into_impl();
    ChecksumTrait::update(&mut *map_hasher, payload);
    let hdr_map = map_hasher.headers();
    assert_eq!(hdr_map.get(algo.http_header_name()), Some(&hdr_val));

    // 3. Differential oracle against `rustfs_rio::Checksum` + streaming `X-Amz-Trailer` HashReader state machine.
    if let Some(rio_ty) = rio_match {
        if let Some(rio_cs) = RioChecksum::new_from_data(rio_ty, payload) {
            assert!(rio_cs.valid());
            assert!(
                rio_cs.matches(payload, 0).is_ok(),
                "rustfs_rio::Checksum::matches failed on identical payload for {:?}",
                algo
            );
            if let Some(rio_map) = rio_cs.as_map()
                && let Some(rio_key) = rio_ty.key()
                && let Some(rio_b64) = rio_map.get(rio_key)
            {
                assert_eq!(
                    hdr_val_str, rio_b64,
                    "rustfs_checksums base64 digest diverged from rustfs_rio::Checksum for {:?}",
                    algo
                );
            }
        }

        exercise_trailing_checksum_stream(algo.http_header_name(), hdr_val_str, payload, text);
    }
}

fn exercise_trailing_checksum_stream(header_name: &'static str, valid_b64: &str, payload: &[u8], fuzz_text: &str) {
    crate::shared_runtime().block_on(async {
        let mut req_headers = HeaderMap::new();
        req_headers.insert(HeaderName::from_static("content-encoding"), HeaderValue::from_static("aws-chunked"));
        req_headers.insert(HeaderName::from_static("x-amz-trailer"), HeaderValue::from_static(header_name));
        let _ = get_content_checksum(&req_headers);

        // Case A: Valid trailing checksum present at EOF MUST succeed.
        let ok_trailer: SharedTrailerSource = Arc::new(FixedTrailer {
            expected_name: header_name,
            state: TrailerValue::Present(valid_b64.to_string()),
        });
        let mut ok_reader = HashReader::from_stream(
            BufReader::new(Cursor::new(payload.to_vec())),
            payload.len() as i64,
            payload.len() as i64,
            None,
            None,
            false,
        )
        .expect("HashReader::from_stream");
        ok_reader
            .add_checksum(&req_headers, Some(ok_trailer), false)
            .expect("add trailing checksum");
        let mut out = Vec::with_capacity(payload.len());
        ok_reader
            .read_to_end(&mut out)
            .await
            .expect("valid trailing checksum must pass at EOF");
        assert_eq!(out, payload);

        // Case B: Missing, Pending, or corrupted trailing checksum at EOF MUST fail closed!
        for bad_state in [
            TrailerValue::Missing,
            TrailerValue::Pending,
            TrailerValue::Present(format!("{valid_b64}X")),
            TrailerValue::Present(fuzz_text.to_string()),
        ] {
            if let TrailerValue::Present(ref candidate) = bad_state
                && candidate.trim() == valid_b64
            {
                continue;
            }
            let bad_trailer: SharedTrailerSource = Arc::new(FixedTrailer {
                expected_name: header_name,
                state: bad_state,
            });
            let mut bad_reader = HashReader::from_stream(
                BufReader::new(Cursor::new(payload.to_vec())),
                payload.len() as i64,
                payload.len() as i64,
                None,
                None,
                false,
            )
            .expect("HashReader::from_stream");
            bad_reader
                .add_checksum(&req_headers, Some(bad_trailer), false)
                .expect("add trailing checksum");
            let mut sink = Vec::new();
            assert!(
                bad_reader.read_to_end(&mut sink).await.is_err(),
                "HashReader failed to reject missing/corrupted trailing checksum for {header_name}"
            );
        }
    });
}
