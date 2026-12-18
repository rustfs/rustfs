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

#![no_main]

use libfuzzer_sys::fuzz_target;
use rustfs_replication::resync::{
    BucketReplicationResyncStatus, RESYNC_SCAN_INCOMPLETE_ERROR, ResyncStatusType, TargetReplicationResyncStatus,
    decode_resync_file, encode_resync_file, sanitize_resync_error_detail,
};

fuzz_target!(|data: &[u8]| {
    let _ = decode_resync_file(data);
    let detail = String::from_utf8_lossy(data);
    let mut snapshot = BucketReplicationResyncStatus::new();
    for (target, error) in [("interrupted", RESYNC_SCAN_INCOMPLETE_ERROR), ("completed", detail.as_ref())] {
        snapshot.targets_map.insert(
            target.to_owned(),
            TargetReplicationResyncStatus {
                resync_status: ResyncStatusType::ResyncFailed,
                error: Some(error.to_owned()),
                ..Default::default()
            },
        );
    }
    let bytes = encode_resync_file(&snapshot).expect("encode two resync statuses");
    let decoded = decode_resync_file(&bytes).expect("decode the resync snapshot");
    assert_eq!(decoded.targets_map["interrupted"].error.as_deref(), Some(RESYNC_SCAN_INCOMPLETE_ERROR));
    assert_eq!(decoded.targets_map["completed"].error, sanitize_resync_error_detail(&detail));
    assert!(
        decoded
            .targets_map
            .values()
            .all(|target| target.resync_status == ResyncStatusType::ResyncFailed)
    );
});
