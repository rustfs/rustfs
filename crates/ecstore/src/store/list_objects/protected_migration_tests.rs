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

use super::{ECStore, MetaCacheEntry, ObjectInfo, ObjectOptions, log_listing_merge_corruption, merge_object_entry_versions};
use crate::data_movement::resolve_data_movement_overwrite_resume_result_for;
use crate::error::Error;
use crate::store::rebalance::support::{LatestObjectInfoCandidate, resolve_latest_object_info_candidates_with_pool_state};
use rustfs_filemeta::shard_integrity::{SUFFIX_INLINE_INTEGRITY, SUFFIX_SHARD_INTEGRITY};
use rustfs_utils::http::{SUFFIX_DATA_MOVED, SUFFIX_DATA_MOVED_TAGS, insert_str, internal_key_rustfs, remove_str};
use std::sync::Arc;

const BUCKET: &str = "bkt";
const KEY: &str = "large/b17";
const INLINE_BUCKET: &str = "plugins";
const INLINE_KEY: &str = "q6/obj-0006";

// Original 1.0.7 disk metadata from rustfs/rustfs#9876, after the target
// published the null version and before the source was removed.
fn entries() -> [MetaCacheEntry; 2] {
    [
        include_bytes!("../../../tests/fixtures/issue-9876/source.xl.meta").as_slice(),
        include_bytes!("../../../tests/fixtures/issue-9876/target.xl.meta").as_slice(),
    ]
    .map(|bytes| MetaCacheEntry {
        name: KEY.to_owned(),
        metadata: bytes.to_vec(),
        ..Default::default()
    })
}

fn copies() -> [ObjectInfo; 2] {
    entries().map(|entry| {
        let versions = entry.file_info_versions(BUCKET).expect("valid per-pool metadata");
        let [version] = versions.versions.as_slice() else { panic!("expected one stored version") };
        ObjectInfo::from_file_info(version, BUCKET, KEY, false)
    })
}

// Original 1.0.7 disk metadata from rustfs/rustfs#8564. The source copy was
// encoded 5+4 and the destination 2+1; both store their data inline.
fn inline_entries() -> [MetaCacheEntry; 2] {
    [
        include_bytes!("../../../tests/fixtures/issue-8564/source.xl.meta").as_slice(),
        include_bytes!("../../../tests/fixtures/issue-8564/target.xl.meta").as_slice(),
    ]
    .map(|bytes| MetaCacheEntry {
        name: INLINE_KEY.to_owned(),
        metadata: bytes.to_vec(),
        ..Default::default()
    })
}

#[test]
fn protected_decommission_lists_one_version_in_either_pool_order() {
    let [source, target] = entries();
    for (mut first, other) in [(source.clone(), target.clone()), (target, source)] {
        merge_object_entry_versions(&mut first, std::iter::once(other), log_listing_merge_corruption)
            .expect("independently encoded copies of one protected version");
        let versions = first.file_info_versions(BUCKET).expect("merged version");
        assert_eq!(versions.versions.len(), 1);
        assert_eq!(versions.versions[0].size, 64 << 20);
    }
}

#[test]
fn protected_decommission_reads_active_copy_before_and_after_clear() {
    let [source, target] = copies();
    assert_eq!((source.data_blocks, source.parity_blocks), (2, 1));
    assert_eq!((target.data_blocks, target.parity_blocks), (8, 4));
    assert_ne!(source.parts[0].integrity, target.parts[0].integrity);
    for source_suspended in [true, false] {
        let candidates = [source.clone(), target.clone()]
            .into_iter()
            .enumerate()
            .map(|(idx, info)| LatestObjectInfoCandidate {
                idx,
                info: Some(info),
                err: None,
            })
            .collect();
        let (selected, pool) = resolve_latest_object_info_candidates_with_pool_state(
            candidates,
            &[source_suspended, false],
            BUCKET,
            KEY,
            &ObjectOptions::default(),
        )
        .expect("read the existing target");
        assert_eq!(pool, 1);
        assert_eq!(selected.parts[0].integrity, target.parts[0].integrity);
    }
}

#[test]
fn protected_decommission_resumes_and_reconciles_existing_target() {
    let [source, target] = copies();
    for checksum_gate in [true, false] {
        assert!(
            resolve_data_movement_overwrite_resume_result_for(
                &Error::PreconditionFailed,
                Ok(Some(target.clone())),
                &source,
                0,
                1,
                checksum_gate
            )
            .expect("check exact target")
        );
        assert!(
            resolve_data_movement_overwrite_resume_result_for(
                &Error::PreconditionFailed,
                Ok(Some(source.clone())),
                &target,
                1,
                0,
                checksum_gate
            )
            .expect("check reverse-direction preexisting origin")
        );
    }
    assert!(ECStore::is_equivalent_decommission_capacity_target(&source, &target));
    assert!(ECStore::is_equivalent_decommission_capacity_target(&target, &source));
}

#[test]
fn protected_decommission_rejects_invalid_or_unprotected_target() {
    let [source, target] = copies();
    let rejected = |invalid: &ObjectInfo| {
        assert!(!ECStore::is_equivalent_decommission_capacity_target(&source, invalid));
        assert!(
            !resolve_data_movement_overwrite_resume_result_for(
                &Error::PreconditionFailed,
                Ok(Some(invalid.clone())),
                &source,
                0,
                1,
                true
            )
            .expect("look up conflicting target")
        );
    };
    for suffix in [SUFFIX_SHARD_INTEGRITY, SUFFIX_INLINE_INTEGRITY, SUFFIX_DATA_MOVED_TAGS] {
        let mut invalid = target.clone();
        Arc::make_mut(&mut invalid.user_defined).insert(internal_key_rustfs(suffix), "invalid".to_owned());
        rejected(&invalid);
        insert_str(Arc::make_mut(&mut invalid.user_defined), suffix, "invalid".to_owned());
        rejected(&invalid);
    }
    let mut legacy = target.clone();
    remove_str(Arc::make_mut(&mut legacy.user_defined), SUFFIX_SHARD_INTEGRITY);
    for part in Arc::make_mut(&mut legacy.parts) {
        part.integrity = None;
    }
    rejected(&legacy);
    let mut unmarked = target.clone();
    remove_str(Arc::make_mut(&mut unmarked.user_defined), SUFFIX_DATA_MOVED);
    rejected(&unmarked);
    let mut wrong_layout = target.clone();
    wrong_layout.data_blocks = source.data_blocks;
    rejected(&wrong_layout);
    let mut wrong_part = target.clone();
    Arc::make_mut(&mut wrong_part.parts)[0].integrity = source.parts[0].integrity.clone();
    rejected(&wrong_part);
    let mut different = target;
    different.etag = Some("another-body".to_owned());
    rejected(&different);
}

#[test]
fn protected_inline_decommission_lists_one_version_in_either_pool_order() {
    let entries = inline_entries();
    let [source, target] = entries.clone().map(|entry| {
        let versions = entry.file_info_versions(INLINE_BUCKET).expect("valid per-pool metadata");
        let [version] = versions.versions.as_slice() else { panic!("expected one stored version") };
        ObjectInfo::from_file_info(version, INLINE_BUCKET, INLINE_KEY, false)
    });
    assert_eq!((source.data_blocks, source.parity_blocks), (5, 4));
    assert_eq!((target.data_blocks, target.parity_blocks), (2, 1));
    assert!(source.inlined && target.inlined, "both copies must store their data inline");
    assert_ne!(source.parts[0].integrity, target.parts[0].integrity);

    for (mut first, other) in [
        (entries[0].clone(), entries[1].clone()),
        (entries[1].clone(), entries[0].clone()),
    ] {
        merge_object_entry_versions(&mut first, std::iter::once(other), log_listing_merge_corruption)
            .expect("independently encoded inline copies of one protected version");
        let versions = first.file_info_versions(INLINE_BUCKET).expect("merged version");
        assert_eq!(versions.versions.len(), 1);
        assert_eq!(versions.versions[0].size, 25_600);
    }
}
