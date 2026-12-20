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
use rustfs_ecstore::api::disk as ecstore_disk;
use rustfs_ecstore::fuzz_exports::{fuzz_historical_delete_backup, fuzz_object_quorum_from_meta};
use rustfs_filemeta::{FileInfo, FileMeta};
use rustfs_utils::http::metadata_compat::{SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, insert_str};
use time::{Duration, OffsetDateTime};
use uuid::Uuid;

const DRIVES: usize = 16;
const DATA: usize = 12;
const PARITY: usize = DRIVES - DATA;

pub fn fuzz_delete_metadata_quorum(input: &[u8]) {
    let mut counts = [0; 8];
    let mut metadata = Vec::with_capacity(DRIVES);
    let mut errors = Vec::with_capacity(DRIVES);
    let mtime = OffsetDateTime::UNIX_EPOCH + Duration::seconds(1);
    for index in 0..DRIVES {
        // ASCII digits in the corpus map directly to their low three bits.
        let observation = usize::from(input.get(index).copied().unwrap_or_default() & 7);
        counts[observation] += 1;
        let mut info = FileInfo::default();
        let error = match observation {
            0 => Some(DiskError::FileNotFound),
            1 | 2 | 6 | 7 => {
                info = FileInfo::new("bucket/key", DATA, PARITY);
                info.volume = "bucket".to_owned();
                info.name = "key".to_owned();
                info.data_dir = Some(Uuid::from_u128(1));
                info.mod_time = Some(mtime);
                info.erasure.index = index + 1;
                if observation != 6 {
                    let size = if observation == 2 { 12 } else { 1024 };
                    info.size = size as i64;
                    info.add_object_part(1, String::new(), size, Some(mtime), info.size, None, None);
                }
                if observation == 2 {
                    info.set_inline_data();
                    info.data = Some(Bytes::from_static(b"x"));
                }
                if observation == 7 {
                    info.erasure.parity_blocks = usize::MAX;
                }
                None
            }
            3 => {
                info.deleted = true;
                info.mod_time = Some(mtime + Duration::seconds(1));
                None
            }
            4 => Some(DiskError::FileCorrupt),
            5 => Some(DiskError::DiskNotFound),
            _ => unreachable!("observations are limited to three bits"),
        };
        metadata.push(info);
        errors.push(error);
    }

    let result = fuzz_object_quorum_from_meta(&metadata, &errors, PARITY);
    match counts {
        [4, 11, 0, 1, 0, 0, 0, 0] => {
            assert_eq!(result, Err(DiskError::MetadataGenerationSplit));
            let marker = metadata.iter_mut().find(|info| info.deleted).expect("one marker");
            marker.version_id = Some(Uuid::from_u128(2));
            assert_eq!(fuzz_object_quorum_from_meta(&metadata, &errors, PARITY), Err(DiskError::FileCorrupt));
        }
        [6, 0, 10, 0, 0, 0, 0, 0] => assert_eq!(result, Err(DiskError::ErasureReadQuorum)),
        [3, 12, 0, 1, 0, 0, 0, 0] => assert_eq!(result, Ok((12, 12))),
        [4, 11, 0, 0, 0, 0, 0, 1] => assert_eq!(result, Err(DiskError::FileCorrupt)),
        _ if matches!(result, Err(DiskError::MetadataGenerationSplit)) => {
            assert!(
                counts[1] + counts[2] > 0 && counts[3] > 0,
                "split requires both live metadata and a marker"
            );
            assert!(
                counts[4..].iter().all(|count| *count == 0),
                "other failures must retain their classification"
            );
        }
        _ => {}
    }

    // A second row describes xl.meta.bkp on each drive independently of the
    // live votes. A backup can be the only surviving evidence of protection.
    let Some(source) = metadata.iter().find(|info| info.inline_data()) else {
        return;
    };
    for (index, byte) in input.iter().skip(DRIVES).take(DRIVES).enumerate() {
        let kind = byte & 7;
        if kind == 0 {
            continue;
        }
        let mut info = source.clone();
        info.erasure.index = index + 1;
        match kind {
            1 => {}
            2 => {
                info.metadata.insert("x-amz-object-lock-legal-hold".into(), "ON".into());
            }
            3 => {
                info.metadata.insert("X-Amz-Object-Lock-Mode".into(), "COMPLIANCE".into());
            }
            4 => insert_str(&mut info.metadata, SUFFIX_OBJECTLOCK_RETENTION_TIMESTAMP, "unknown".into()),
            5 => info.version_id = Some(Uuid::from_u128(2)),
            6 => info.transition_tier = "WARM".into(),
            7 => info.transitioned_objname = "remote".into(),
            _ => unreachable!("backup kinds are limited to three bits"),
        }
        let mut backup = FileMeta::new();
        backup.add_version(info).expect("create rollback metadata");
        let bytes = backup.marshal_msg().expect("serialize xl.meta.bkp");
        assert_eq!(fuzz_historical_delete_backup(&bytes), kind == 1, "drive {index}, backup {kind}");
        assert!(!fuzz_historical_delete_backup(&bytes[..bytes.len() / 2]));
    }
}
