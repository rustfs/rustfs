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

//! Differential quorum fuzzing for `ListParts` empty-upload absence detection (#10678).

use ecstore_disk::DiskError;
use rustfs_ecstore::api::disk as ecstore_disk;
use rustfs_ecstore::fuzz_exports::fuzz_evaluate_list_parts_quorum;

const GEOMETRIES: &[(usize, usize)] = &[
    (4, 2),   // 4x1 EC:2 -> read_quorum = 2
    (4, 3),   // 4x1 EC:1 -> read_quorum = 3
    (4, 4),   // 4x1 EC:0 -> read_quorum = 4
    (6, 3),   // 3x2 EC:3 -> read_quorum = 3
    (8, 4),   // 8-drive EC:4 -> read_quorum = 4
    (16, 12), // 4x4 EC:4 -> read_quorum = 12
];

pub fn fuzz_multipart_list_parts_quorum(input: &[u8]) {
    let geom_idx = usize::from(input.first().copied().unwrap_or(0)) % GEOMETRIES.len();
    let (total_disks, read_quorum) = GEOMETRIES[geom_idx];

    let mut client_outcomes = Vec::with_capacity(total_disks);
    let mut strict_outcomes = Vec::with_capacity(total_disks);

    let mut confirmed_absent = 0usize;
    let mut unavailable = 0usize;
    let mut non_ignored = 0usize;
    let mut complete_part1 = 0usize;
    let mut torn_or_txn = 0usize;

    for slot in 0..total_disks {
        let raw = input.get(1 + slot).copied().unwrap_or(0);
        let code = raw & 7;
        let variant = (raw >> 3) & 3;
        let outcome = match code {
            0 => {
                confirmed_absent += 1;
                Err(DiskError::FileNotFound)
            }
            1 => {
                confirmed_absent += 1;
                Ok(Vec::new())
            }
            2 => {
                complete_part1 += 1;
                Ok(vec!["part.1".to_owned(), "part.1.meta".to_owned()])
            }
            3 => {
                torn_or_txn += 1;
                let txn_entry = match variant {
                    // LocalDisk::list_dir and SimDisk::list_dir emit trailing '/' on directories.
                    0 => ".part.1.rustfs-txn/",
                    1 => ".part.1.rustfs-txn",
                    2 => ".part-txn-00000000-0000-0000-0000-000000000001/",
                    _ => ".part-txn-settled-00000000-0000-0000-0000-000000000001/",
                };
                Ok(vec![txn_entry.to_owned()])
            }
            4 => {
                torn_or_txn += 1;
                Ok(vec!["part.1".to_owned()])
            }
            5 => {
                unavailable += 1;
                Err(DiskError::DiskNotFound)
            }
            6 => {
                non_ignored += 1;
                Err(DiskError::FileCorrupt)
            }
            7 => {
                non_ignored += 1;
                Err(DiskError::Unexpected)
            }
            _ => unreachable!("slot code is masked to 3 bits"),
        };
        strict_outcomes.push(outcome.clone());
        client_outcomes.push(outcome);
    }

    let rt = crate::shared_runtime();
    let client_res = rt.block_on(fuzz_evaluate_list_parts_quorum(client_outcomes, read_quorum, false));
    let strict_res = rt.block_on(fuzz_evaluate_list_parts_quorum(strict_outcomes, read_quorum, true));

    // Invariant 1 (#10678): When no part/txn artifacts or non-ignored errors exist,
    // client ListParts returns empty `Ok(vec![])` iff confirmed_absent >= read_quorum
    // and unaccounted offline slots < read_quorum.
    if complete_part1 == 0 && torn_or_txn == 0 && non_ignored == 0 {
        let should_prove_empty = confirmed_absent >= read_quorum && (total_disks - confirmed_absent) < read_quorum;
        if should_prove_empty {
            assert_eq!(
                client_res,
                Ok(Vec::new()),
                "degraded empty upload must return 200 empty list (N={total_disks}, R={read_quorum}, absent={confirmed_absent}, offline={unavailable})"
            );
        } else {
            assert!(
                client_res.is_err(),
                "sub-quorum empty observation must fail closed (N={total_disks}, R={read_quorum}, absent={confirmed_absent}, offline={unavailable})"
            );
        }
    }

    // Invariant 2: Client ListParts must never return an empty list when non-ignored errors exist,
    // or when offline disks plus live part/txn observations could hold a read quorum.
    if client_res == Ok(Vec::new()) {
        assert_eq!(non_ignored, 0, "non-ignored errors must never collapse to an empty part list");
        if unavailable > 0 {
            assert!(
                confirmed_absent >= read_quorum && (total_disks - confirmed_absent) < read_quorum,
                "degraded empty ListParts requires quorum absence proof"
            );
        }
    }
    if complete_part1 < read_quorum
        && (non_ignored > 0
            || (unavailable > 0 && (confirmed_absent < read_quorum || (total_disks - confirmed_absent) >= read_quorum)))
    {
        assert!(
            client_res.is_err(),
            "ambiguous degraded/corrupt observation without quorum absence must fail closed (N={total_disks}, R={read_quorum}, absent={confirmed_absent}, txn={torn_or_txn}, offline={unavailable}, err={non_ignored}): {client_res:?}"
        );
    }

    // Invariant 3: When a complete part reaches read_quorum and remaining errors are ignored,
    // client ListParts must surface Part 1 rather than dropping it.
    if complete_part1 >= read_quorum && non_ignored == 0 {
        assert_eq!(client_res, Ok(vec![1]));
    }

    // Invariant 4: Strict size inspection (`strict_multipart_part_sizes`) must reject ANY offline or errored disk.
    if unavailable > 0 || non_ignored > 0 {
        assert!(
            strict_res.is_err(),
            "strict size listing must fail closed when any disk is offline or errored"
        );
    }
}
