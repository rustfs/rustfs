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

use bytes::Bytes;
use ecstore_disk::DiskError;
use ecstore_erasure::{BitrotReader, BitrotWriter, Erasure};
use rustfs_ecstore::api::disk as ecstore_disk;
use rustfs_ecstore::api::erasure as ecstore_erasure;
use rustfs_ecstore::fuzz_exports::fuzz_read_object_with_codec_streaming;
use rustfs_filemeta::{FileInfo, ObjectPartInfo};
use rustfs_storage_api::{HTTPRangeSpec, PartSlice};
use rustfs_utils::{HashAlgorithm, get_env_bool};
use std::io::{self, Cursor};
use std::ops::Range;

const MAX_PARTS: usize = 8;
const MAX_OBJECT_BYTES: usize = 2048;
const ERASURE_LAYOUTS: [(usize, usize); 6] = [(1, 0), (2, 1), (3, 3), (4, 2), (12, 4), (2, 2)];

fn assert_part_range(file: &FileInfo, locations: &[(usize, usize)], range: HTTPRangeSpec, expected: Range<usize>) {
    let (start, len) = range.get_offset_length(file.size).expect("nonempty satisfiable range");
    let len = usize::try_from(len).expect("range length fits usize");
    assert_eq!(start..start + len, expected, "wrong object byte range");

    // Expand the ranges into byte locations independently of the storage
    // methods, which calculate positions by skipping whole parts.
    for offset in [start, start + len - 1] {
        if offset > 0 || file.parts.first().is_some_and(|part| part.size > 0) {
            assert_eq!(
                file.to_part_offset(offset).expect("byte exists in an object part"),
                locations[offset],
                "wrong part index or part-relative offset for object byte {offset}"
            );
        }
    }
}

/// Check plaintext object ranges against the part locations used by storage reads.
pub fn fuzz_multipart_read_ranges(data: &[u8]) {
    let Some((&[part_count, start_lo, start_hi, span_lo, span_hi], body)) = data.split_first_chunk::<5>() else {
        return;
    };
    let part_count = 1 + usize::from(part_count) % MAX_PARTS;
    let Some(part_specs) = body.get(..part_count * 2) else { return };
    let mut next_number = 0_usize;
    let parts: Vec<_> = part_specs
        .as_chunks::<2>()
        .0
        .iter()
        .map(|&[gap, encoded_size]| {
            next_number += 1 + usize::from(gap % 4);
            ObjectPartInfo {
                number: next_number,
                size: usize::from(encoded_size),
                actual_size: i64::from(encoded_size),
                ..Default::default()
            }
        })
        .collect();
    let locations: Vec<_> = parts
        .iter()
        .enumerate()
        .flat_map(|(index, part)| (0..part.size).map(move |offset| (index, offset)))
        .collect();
    let size = locations.len();
    let file = FileInfo {
        size: i64::try_from(size).expect("bounded object size"),
        parts,
        ..Default::default()
    };

    let mut part_start = 0;
    for part in &file.parts {
        let part_end = part_start + part.size;
        let slice = PartSlice::from_numbered_parts(part.number, file.parts.iter().map(|entry| (entry.number, entry.actual_size)))
            .expect("existing part must resolve");
        if part.size == 0 {
            assert_eq!(slice, PartSlice::Empty, "zero-byte part must resolve to PartSlice::Empty");
        } else {
            let PartSlice::Range(range) = slice else {
                panic!("nonempty part {} must resolve to PartSlice::Range", part.number);
            };
            assert_part_range(&file, &locations, range, part_start..part_end);
        }
        part_start = part_end;
    }

    if size > 0 {
        let offset = usize::from(u16::from_le_bytes([start_lo, start_hi])) % size;
        let span = 1 + usize::from(u16::from_le_bytes([span_lo, span_hi]));
        let end = offset + span;
        let start = i64::try_from(offset).expect("bounded byte offset");
        assert_part_range(
            &file,
            &locations,
            HTTPRangeSpec {
                is_suffix_length: false,
                start,
                end: i64::try_from(end - 1).expect("bounded byte offset"),
            },
            offset..end.min(size),
        );
        assert_part_range(
            &file,
            &locations,
            HTTPRangeSpec {
                is_suffix_length: false,
                start,
                end: -1,
            },
            offset..size,
        );
        assert_part_range(
            &file,
            &locations,
            HTTPRangeSpec {
                is_suffix_length: true,
                start: -i64::try_from(span).expect("bounded suffix length"),
                end: -1,
            },
            size.saturating_sub(span)..size,
        );
    }

    let max_part_number = file.parts.last().map_or(0, |part| part.number);
    for candidate in 0..=max_part_number + 1 {
        if !file.parts.iter().any(|part| part.number == candidate) {
            assert!(
                PartSlice::from_numbered_parts(candidate, file.parts.iter().map(|entry| (entry.number, entry.actual_size)))
                    .is_none(),
                "missing sparse part {candidate} must have no slice"
            );
        }
    }
    let past_end = HTTPRangeSpec {
        is_suffix_length: false,
        start: file.size,
        end: -1,
    };
    assert!(past_end.get_offset_length(file.size).is_err());
    if size > 0 {
        assert!(file.to_part_offset(size).is_err(), "the end of the object is outside all parts");
    }
}

fn assert_read_quorum(error: Option<io::Error>) {
    let error = DiskError::from(error.expect("decode below quorum must return an error"));
    assert!(
        matches!(error, DiskError::ErasureReadQuorum),
        "expected a read-quorum error, got {error:?}"
    );
}

/// Check byte identity and fail-closed behavior while reading framed erasure-coded ranges.
pub fn fuzz_erasure_range_decode(data: &[u8]) {
    let Some((header, body)) = data.split_first_chunk::<9>() else { return };
    let [
        layout,
        block_shift,
        legacy,
        missing_lo,
        missing_hi,
        start_lo,
        start_hi,
        span_lo,
        span_hi,
    ] = *header;
    let payload = &body[..body.len().min(MAX_OBJECT_BYTES)];
    if payload.is_empty() {
        return;
    }
    let (data_shards, parity_shards) = ERASURE_LAYOUTS[usize::from(layout) % ERASURE_LAYOUTS.len()];
    let block_size = 64 << (block_shift % 4);
    let legacy = legacy & 1 != 0;
    let hash = if legacy {
        HashAlgorithm::HighwayHash256SLegacy
    } else {
        HashAlgorithm::HighwayHash256S
    };
    let erasure =
        Erasure::try_new_with_options(data_shards, parity_shards, block_size, legacy).expect("supported erasure coding layout");
    let shard_count = data_shards + parity_shards;
    let shard_size = erasure.shard_size();
    let offset = usize::from(u16::from_le_bytes([start_lo, start_hi])) % payload.len();
    let length = (1 + usize::from(u16::from_le_bytes([span_lo, span_hi]))).min(payload.len() - offset);

    let wanted_missing = u16::from_le_bytes([missing_lo, missing_hi]);
    let missing = (0..shard_count)
        .map(|slot| 1u16 << slot)
        .filter(|&bit| wanted_missing & bit != 0)
        .take(parity_shards)
        .fold(0, |mask, bit| mask | bit);
    let data_mask = (1u16 << data_shards) - 1;
    let parity_count = u32::try_from(parity_shards).expect("bounded parity count");
    // Raw Erasure::decode uses the default task policy. In the opt-in lockstep
    // mode, reconstructing a missing data shard requires one surplus source.
    let requires_surplus = get_env_bool("RUSTFS_GET_LOCKSTEP_DATA_SHARDS_ONLY_ENABLE", false);

    super::shared_runtime().block_on(async {
        let mut streams = vec![Vec::new(); shard_count];
        let mut block_positions = Vec::with_capacity(payload.len().div_ceil(block_size));
        for block in payload.chunks(block_size) {
            block_positions.push(streams[0].len());
            let shards = erasure.encode_data(block).expect("encode object block");
            assert_eq!(shards.len(), shard_count);
            for (stream, shard) in streams.iter_mut().zip(&shards) {
                let mut writer = BitrotWriter::new(stream, shard_size, hash.clone());
                assert_eq!(writer.write(shard).await.expect("write authenticated shard"), shard.len());
            }
        }
        // Range readers receive a cursor already positioned at the containing
        // stripe. Use offsets from the framed writes, rather than deriving
        // them from the range geometry being checked.
        let position = u64::try_from(block_positions[offset / block_size]).expect("bounded shard file offset");
        let shards: Vec<_> = streams.into_iter().map(Bytes::from).collect();
        let readers = |shards: &[Bytes], missing: u16, start: u64| {
            shards
                .iter()
                .enumerate()
                .map(|(slot, shard)| {
                    if missing & (1u16 << slot) != 0 {
                        return None;
                    }
                    let mut cursor = Cursor::new(shard.clone());
                    cursor.set_position(start);
                    Some(BitrotReader::new(cursor, shard_size, hash.clone(), false))
                })
                .collect()
        };

        let mut output = Vec::new();
        let (written, error) = erasure
            .decode(&mut output, readers(&shards, missing, position), offset, length, payload.len())
            .await;
        let short_of_surplus = requires_surplus && missing & data_mask != 0 && missing.count_ones() == parity_count;
        if short_of_surplus {
            assert_eq!(error.expect("reconstruction needs a surplus source").kind(), io::ErrorKind::InvalidData);
            assert_eq!(written, 0);
            assert!(output.is_empty());
        } else {
            assert!(
                error.is_none(),
                "recoverable range failed: layout={layout}, missing={missing:#018b}, {error:?}"
            );
            assert_eq!(written, length);
            assert_eq!(output, payload[offset..offset + length], "range differs from original object bytes");
        }

        // Start one shard beyond the parity budget so the first stripe
        // already lacks quorum.
        let below_quorum = (1u16 << (parity_shards + 1)) - 1;
        output.clear();
        let (written, error) = erasure
            .decode(&mut output, readers(&shards, below_quorum, position), offset, length, payload.len())
            .await;
        assert_read_quorum(error);
        assert_eq!(written, 0, "range decode reported bytes below quorum");
        assert!(output.is_empty(), "range decode emitted bytes below quorum");

        let next_stripe = offset / block_size + 1;
        let next_stripe_offset = next_stripe * block_size;
        if next_stripe_offset < offset + length {
            // The first stripe is readable, but no parity can replace a
            // corrupt data frame in the second stripe, including on EC:0.
            let parity_mask = ((1u16 << parity_shards) - 1) << data_shards;
            let changed_slot = usize::from(wanted_missing) % data_shards;
            let mut damaged = shards.clone();
            let mut changed = damaged[changed_slot].to_vec();
            changed[block_positions[next_stripe] + hash.size()] ^= 1;
            damaged[changed_slot] = Bytes::from(changed);

            output.clear();
            let (written, error) = erasure
                .decode(&mut output, readers(&damaged, parity_mask, position), offset, length, payload.len())
                .await;
            assert_read_quorum(error);
            assert_eq!(written, next_stripe_offset - offset);
            assert_eq!(
                output,
                payload[offset..next_stripe_offset],
                "only the authenticated prefix may be emitted"
            );
        }

        // The GET codec-streaming reader serves whole objects from offset 0.
        // It must return the stored bytes for both in-flight modes and for each
        // decode engine whose code matches the format (the rustfs engine
        // implements only the modern code), including layouts whose shards
        // carry padding.
        // Replay an older, locally valid frame at the same coding index.
        // The parity streams stop after stripe 1, leaving only the part digest.
        let stale = if parity_shards > 0 && payload.len() >= 2 * block_size {
            let frame = block_positions[1];
            let mut second = shards[0].to_vec();
            if second[..frame] == second[frame..2 * frame] {
                None
            } else {
                second.copy_within(..frame, frame);
                let mut late = shards.clone();
                late[0] = Bytes::from(second);
                for parity in &mut late[data_shards..] {
                    parity.truncate(frame);
                }
                Some(late)
            }
        } else {
            None
        };
        let digest = rustfs_utils::hash::FastMd5::digest(payload);
        let engines: &[bool] = if legacy { &[false] } else { &[false, true] };
        for &rustfs_engine in engines {
            for single_inflight in [true, false] {
                output.clear();
                let object = fuzz_read_object_with_codec_streaming(
                    readers(&shards, missing, 0),
                    erasure.clone(),
                    payload.len(),
                    rustfs_engine,
                    single_inflight,
                    None,
                    &mut output,
                )
                .await;
                if short_of_surplus {
                    assert_eq!(object.expect_err("missing verification source").kind(), io::ErrorKind::InvalidData);
                    assert!(output.is_empty());
                } else {
                    assert_eq!(object.expect("recoverable codec GET"), payload.len());
                    assert_eq!(output, payload, "layout={layout}, missing={missing:#018b}, rustfs_engine={rustfs_engine}, single_inflight={single_inflight}");
                }
                if let Some(stale) = &stale {
                    output.clear();
                    let error = fuzz_read_object_with_codec_streaming(
                        readers(stale, 0, 0), erasure.clone(), payload.len(), rustfs_engine, single_inflight, Some(digest), &mut output,
                    ).await.expect_err("stale frame reached a successful EOF");
                    assert_eq!(error.kind(), io::ErrorKind::InvalidData);
                    assert!(output.len() < payload.len());
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::fuzz_multipart_read_ranges;

    #[test]
    fn fuzz_multipart_read_ranges_handles_sparse_parts_and_zero_byte_tail() {
        // part_count = 2 (byte 1 => 1 + 1 % 8 = 2):
        //   Part 2 (gap=1 => number=2, size=10)
        //   Part 5 (gap=2 => number=5, size=0)
        let input = [1, 0, 0, 1, 0, 1, 10, 2, 0];
        fuzz_multipart_read_ranges(&input);
    }
}
