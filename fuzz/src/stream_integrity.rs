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

use std::io;
use std::pin::Pin;
use std::task::{Context, Poll};

use rustfs_ecstore::fuzz_exports::multipart_object_checksum_record;
use rustfs_rio::{Checksum, ChecksumType, CompressReader, DecompressReader, read_checksums, read_part_checksums};
use rustfs_utils::compress::CompressionAlgorithm;
use tokio::io::{AsyncRead, AsyncReadExt, ReadBuf};

const MAX_PAYLOAD: usize = 16 * 1024;

pub fn fuzz_multipart_checksum(input: &[u8]) {
    let [algorithm, first, second, third, fourth, payload @ ..] = input else {
        return;
    };
    if payload.is_empty() || payload.len() > MAX_PAYLOAD {
        return;
    }

    let (algorithm, object_type) = match algorithm % 5 {
        0 => (ChecksumType::CRC32, "FULL_OBJECT"),
        1 => (ChecksumType::CRC32C, "FULL_OBJECT"),
        2 => (ChecksumType::CRC64_NVME, "FULL_OBJECT"),
        3 => (ChecksumType::CRC32C, "COMPOSITE"),
        _ => (ChecksumType::SHA256, "COMPOSITE"),
    };
    let checksum_type = ChecksumType::from_string_with_obj_type(&algorithm.to_string(), object_type);
    let mut boundaries = vec![0, payload.len()];
    boundaries.extend([first, second, third, fourth].map(|cut| usize::from(*cut) * payload.len() / 255));
    boundaries.sort_unstable();
    boundaries.dedup();

    let mut combined = Checksum {
        checksum_type,
        ..Default::default()
    };
    let mut part_checksums = Vec::new();
    let mut raw_part_checksums = Vec::new();
    for part in boundaries.windows(2) {
        let part = &payload[part[0]..part[1]];
        let computed = Checksum::new_from_data(algorithm, part).expect("compute part checksum");
        let reported = Checksum::new_with_type(combined.checksum_type, &computed.encoded).expect("parse part checksum");
        assert_eq!(reported.raw, computed.raw);
        if object_type == "FULL_OBJECT" {
            combined
                .add_part(&reported, i64::try_from(part.len()).expect("bounded part length"))
                .expect("combine part checksum");
        }
        raw_part_checksums.extend_from_slice(&computed.raw);
        part_checksums.push(computed.encoded);
    }
    let stored = multipart_object_checksum_record(combined, checksum_type, &raw_part_checksums)
        .expect("persist a completed multipart checksum");
    let algorithm_name = algorithm.to_string();
    let (object_checksums, is_multipart) = read_checksums(&stored, 0);
    assert!(is_multipart);
    let expected = if object_type == "FULL_OBJECT" {
        assert_eq!(object_checksums.get("x-amz-checksum-type").map(String::as_str), Some("FULL_OBJECT"));
        Checksum::new_from_data(algorithm, payload)
            .expect("hash original bytes")
            .encoded
    } else {
        assert!(!object_checksums.contains_key("x-amz-checksum-type"));
        let digest = Checksum::new_from_data(algorithm, &raw_part_checksums).expect("hash ordered part digests");
        format!("{}-{}", digest.encoded, part_checksums.len())
    };
    assert_eq!(object_checksums.get(&algorithm_name), Some(&expected));

    let stored_part_checksums = read_part_checksums(&stored);
    assert_eq!(stored_part_checksums.len(), part_checksums.len());
    for (index, expected) in part_checksums.iter().enumerate() {
        assert_eq!(stored_part_checksums[index].get(&algorithm_name), Some(expected));
        let part_number = i32::try_from(index + 1).expect("bounded part count");
        let (selected_part, is_multipart) = read_checksums(&stored, part_number);
        assert!(is_multipart);
        assert_eq!(selected_part.get(&algorithm_name), Some(expected));
    }
    let absent_part = i32::try_from(part_checksums.len() + 1).expect("bounded part count");
    assert!(read_checksums(&stored, absent_part).0.is_empty());
}

/// Models a backpressured reader without IO, sleeps, or a random scheduler.
struct ScheduledRead<'a> {
    remaining: &'a [u8],
    chunk_size: usize,
    pending_every: usize,
    polls: usize,
    max_polls: usize,
}

impl<'a> ScheduledRead<'a> {
    fn new(input: &'a [u8], chunk_size: usize, pending_every: usize) -> Self {
        Self {
            remaining: input,
            chunk_size,
            pending_every,
            polls: 0,
            max_polls: 2 * input.len() + 8,
        }
    }
}

impl AsyncRead for ScheduledRead<'_> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        self.polls += 1;
        assert!(self.polls <= self.max_polls, "reader stopped making progress");
        if self.remaining.is_empty() || buf.remaining() == 0 {
            return Poll::Ready(Ok(()));
        }
        if self.polls.is_multiple_of(self.pending_every) {
            cx.waker().wake_by_ref();
            return Poll::Pending;
        }
        let remaining = self.remaining;
        let length = remaining.len().min(self.chunk_size).min(buf.remaining());
        let (chunk, rest) = remaining.split_at(length);
        buf.put_slice(chunk);
        self.remaining = rest;
        Poll::Ready(Ok(()))
    }
}

pub fn fuzz_compression_stream(input: &[u8]) {
    let [
        algorithm,
        block,
        first,
        second,
        read_chunk,
        pending,
        output_chunk,
        payload @ ..,
    ] = input
    else {
        return;
    };
    if payload.len() > MAX_PAYLOAD {
        return;
    }

    let algorithm = match algorithm % 3 {
        0 => CompressionAlgorithm::Lz4,
        1 => CompressionAlgorithm::Snappy,
        _ => CompressionAlgorithm::Deflate,
    };
    let block_size = 64 << (block % 4);
    let mut boundaries = [
        0,
        usize::from(*first) * payload.len() / 255,
        usize::from(*second) * payload.len() / 255,
        payload.len(),
    ];
    boundaries.sort_unstable();

    super::shared_runtime().block_on(async {
        let mut stored = Vec::new();
        let pending_every = usize::from(pending % 7) + 2;
        // The legacy read path concatenates independent compressed multipart streams.
        for part in boundaries.windows(2) {
            let input = ScheduledRead::new(&payload[part[0]..part[1]], 32 + usize::from(*read_chunk), pending_every);
            CompressReader::with_block_size(input, block_size, algorithm)
                .read_to_end(&mut stored)
                .await
                .expect("compress multipart data");
        }
        // A nonempty stream ends in frame payload. Removing its last byte leaves
        // an incomplete frame, even when the final multipart part is empty.
        let truncated = block & 0x80 != 0 && !stored.is_empty();
        if truncated {
            stored.pop();
        }
        let source = ScheduledRead::new(&stored, usize::from(*read_chunk) + 1, pending_every);
        let mut decoder = DecompressReader::new(source, algorithm);
        let mut output = [0u8; 256];
        let output = &mut output[..usize::from(*output_chunk) + 1];
        let mut offset = 0;
        loop {
            let count = match decoder.read(output).await {
                Ok(count) => count,
                Err(error) => {
                    assert!(truncated, "valid stream failed at {offset}: {error}");
                    assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
                    assert!(offset < payload.len(), "incomplete frame returned all plaintext");
                    decoder.read(output).await.expect_err("truncated stream must remain failed");
                    return;
                }
            };
            if count == 0 {
                break;
            }
            let end = offset + count;
            assert_eq!(payload.get(offset..end), Some(&output[..count]), "decoded bytes differ at {offset}");
            offset = end;
        }
        assert!(!truncated, "truncated stream ended with clean EOF");
        assert_eq!(offset, payload.len(), "stream ended before all multipart bytes were returned");
    });
}
