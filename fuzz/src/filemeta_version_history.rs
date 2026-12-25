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

//! Shared implementations for the differential and property-based fuzz targets.

use std::cmp::Reverse;
use std::collections::BTreeMap;

use rustfs_filemeta::{ErasureAlgo, ErasureInfo, Error, FileInfo, FileMeta, ObjectPartInfo, TRANSITION_COMPLETE, metadata_keys};
use rustfs_utils::http::{RESTORE_COPYBACK_PROTOCOL_V1, SUFFIX_RESTORE_COPYBACK, metadata_compat::insert_str};
use time::{Duration, OffsetDateTime, macros::datetime};
use uuid::Uuid;

const BUCKET: &str = "fuzz-versions";
const KEY: &str = "object";

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Version {
    mod_time: OffsetDateTime,
    size: i64,
    data_dir: Option<Uuid>,
}

impl Version {
    fn from_info(info: &FileInfo) -> Self {
        assert_eq!(info.deleted, info.data_dir.is_none());
        Self {
            mod_time: info.mod_time.expect("a version has a modification time"),
            size: info.size,
            data_dir: info.data_dir,
        }
    }
}

pub fn fuzz_filemeta_version_history(data: &[u8]) {
    let mut metadata = FileMeta::new();
    let mut expected = BTreeMap::<Uuid, Version>::new();

    let (commands, _) = data.as_chunks::<3>();
    for (step, command) in commands.iter().take(24).enumerate() {
        let id = Uuid::from_u128(u128::from(command[1] % 8));
        let mut info = FileInfo {
            volume: BUCKET.to_owned(),
            name: KEY.to_owned(),
            version_id: (!id.is_nil()).then_some(id),
            ..Default::default()
        };
        let mod_time = datetime!(2026-01-01 00:00:00 UTC) + Duration::seconds(step as i64);
        match command[0] % 4 {
            0 | 1 => {
                // A metadata copy may share another version's payload directory.
                let shared_data = if command[0] & 4 != 0 {
                    expected
                        .iter()
                        .filter(|(owner, _)| **owner != id)
                        .find_map(|(_, version)| version.data_dir.map(|dir| (version.size, dir)))
                } else {
                    None
                };
                let (size, data_dir) = shared_data.unwrap_or((i64::from(command[2]), Uuid::from_u128(16 + step as u128)));
                if id.is_nil() && command[0] % 4 == 1 {
                    info.version_id = Some(Uuid::nil());
                }
                info.mod_time = Some(mod_time);
                info.size = size;
                info.data_dir = Some(data_dir);
                info.parts.push(ObjectPartInfo {
                    number: 1,
                    size: usize::try_from(size).expect("bounded object size"),
                    actual_size: size,
                    ..Default::default()
                });
                info.erasure = ErasureInfo {
                    algorithm: ErasureAlgo::ReedSolomon.to_string(),
                    data_blocks: 2,
                    parity_blocks: 2,
                    block_size: 1024 * 1024,
                    index: 1,
                    distribution: vec![1, 2, 3, 4],
                    ..Default::default()
                };
                // A pending copy-back still owns physical parts despite its completed transition.
                if command[0] & 8 != 0 {
                    info.transition_status = TRANSITION_COMPLETE.to_owned();
                    info.metadata
                        .insert(metadata_keys::RESTORE.to_owned(), r#"ongoing-request="true""#.to_owned());
                    insert_str(&mut info.metadata, SUFFIX_RESTORE_COPYBACK, RESTORE_COPYBACK_PROTOCOL_V1.to_owned());
                }
                metadata.add_version(info).expect("store object version");
                expected.insert(
                    id,
                    Version {
                        mod_time,
                        size,
                        data_dir: Some(data_dir),
                    },
                );
            }
            2 => {
                info.mod_time = Some(mod_time);
                info.deleted = true;
                info.mark_deleted = true;
                metadata.add_version(info).expect("store delete marker");
                expected.insert(
                    id,
                    Version {
                        mod_time,
                        size: 0,
                        data_dir: None,
                    },
                );
            }
            _ => {
                // Model local directory ownership without creating a remote tier cleanup record.
                info.set_skip_tier_free_version();
                let deleted = metadata.delete_version(&info);
                if let Some(version) = expected.remove(&id) {
                    let unowned_dir = version
                        .data_dir
                        .filter(|dir| expected.values().all(|remaining| remaining.data_dir != Some(*dir)));
                    assert_eq!(
                        deleted.expect("remove requested version"),
                        unowned_dir,
                        "exact-version deletion returned the wrong reclaimable directory"
                    );
                } else {
                    assert!(matches!(deleted, Err(Error::FileVersionNotFound)));
                }
            }
        }

        // Re-open after each mutation so subsequent operations also use the
        // persisted representation, including the canonical null-version slot.
        let encoded = metadata.marshal_msg().expect("encode object version history");
        metadata = FileMeta::load(&encoded).expect("reload object version history");
        let mut model: Vec<_> = expected.iter().collect();
        model.sort_by_key(|(_, version)| Reverse(version.mod_time));
        // Retirement checks use the directory iterator, independently of the version listing.
        let directories = metadata
            .iter_data_dirs()
            .map(|dir| dir.expect("decode directory").expect("local payload"));
        assert!(directories.eq(model.iter().filter_map(|(_, v)| v.data_dir)));
        let exclusive = expected.get(&id).and_then(|v| v.data_dir).filter(|dir| {
            expected
                .iter()
                .all(|(other, version)| *other == id || version.data_dir != Some(*dir))
        });
        assert_eq!(metadata.find_unshared_data_dir_for_version(Some(id)), exclusive);
        let listed = metadata.list_versions(BUCKET, KEY, true).expect("list persisted versions");
        assert_eq!(listed.len(), model.len());
        for (index, (info, (&id, &version))) in listed.iter().zip(model.iter().copied()).enumerate() {
            assert_eq!(info.version_id.unwrap_or_default(), id);
            assert_eq!(Version::from_info(info), version);
            assert_eq!(info.is_latest, index == 0);
        }
        let selected = metadata.into_fileinfo(BUCKET, KEY, &id.to_string(), false, false, true);
        if let Some(version) = expected.get(&id) {
            let info = selected.expect("read requested version");
            assert_eq!(info.version_id.unwrap_or_default(), id);
            assert_eq!(Version::from_info(&info), *version);
        } else {
            assert!(matches!(selected, Err(Error::FileVersionNotFound)));
        }
        if let Some((&id, &version)) = model.first().copied() {
            let current = metadata
                .into_fileinfo(BUCKET, KEY, "", false, false, true)
                .expect("read latest version");
            assert_eq!(current.version_id.unwrap_or_default(), id);
            assert_eq!(Version::from_info(&current), version);
        }
    }
}
