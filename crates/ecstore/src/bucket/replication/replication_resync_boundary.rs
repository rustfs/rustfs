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

pub(crate) use rustfs_replication::resync::RESYNC_SCAN_INCOMPLETE_ERROR;
pub(crate) use rustfs_replication::{DeleteRetryRecord, DeleteRetryTarget};

use super::replication_error_boundary::{Error, Result};
use super::replication_filemeta_boundary::MrfReplicateEntry;

/// Kept test-only: the runtime consumer was the worker HEAD's fake proxy
/// counting (removed in backlog#1675 P1-5); the resyncer tests still pin the
/// classifier's semantics for the real client read-proxy failure accounting.
#[cfg(test)]
pub(crate) use rustfs_replication::should_count_head_proxy_failure;
pub use rustfs_replication::{BucketReplicationResyncStatus, ResyncOpts, ResyncStatusType, TargetReplicationResyncStatus};
pub(crate) use rustfs_replication::{
    is_version_id_mismatch, resync_state_accepts_update, resync_status_duration, sanitize_resync_error_detail,
    should_auto_resume_resync,
};

#[allow(dead_code, reason = "resync metadata format identifier (backlog#1823)")]
pub(crate) const RESYNC_META_FORMAT: u16 = rustfs_replication::resync::RESYNC_META_FORMAT;
#[allow(dead_code, reason = "resync metadata version (backlog#1823)")]
pub(crate) const RESYNC_META_VERSION: u16 = rustfs_replication::resync::RESYNC_META_VERSION;
pub(crate) const RESYNC_FILE_MAX_BYTES: usize = rustfs_replication::RESYNC_FILE_MAX_BYTES;
#[allow(dead_code, reason = "zero timestamp in replication metadata (backlog#1823)")]
pub(crate) const WIRE_ZERO_TIME_UNIX: i64 = rustfs_replication::resync::WIRE_ZERO_TIME_UNIX;
#[allow(dead_code, reason = "MRF metadata format identifier (backlog#1823)")]
pub(crate) const MRF_META_FORMAT: u16 = rustfs_replication::mrf::MRF_META_FORMAT;
#[allow(dead_code, reason = "MRF metadata version (backlog#1823)")]
pub(crate) const MRF_META_VERSION: u16 = rustfs_replication::mrf::MRF_META_VERSION;

pub(crate) fn map_replication_error(err: rustfs_replication::ResyncStateError) -> Error {
    match err {
        rustfs_replication::ResyncStateError::CorruptedFormat => Error::CorruptedFormat,
        // Keep the io error typed so its kind survives into StorageError::Io
        // instead of degrading to a stringified other() (backlog#1845).
        rustfs_replication::ResyncStateError::Io(err) => Error::Io(err),
        rustfs_replication::ResyncStateError::Other(err) => Error::other(err),
    }
}

pub(crate) fn encode_resync_file(status: &BucketReplicationResyncStatus) -> Result<Vec<u8>> {
    rustfs_replication::encode_resync_file(status).map_err(map_replication_error)
}

pub(crate) fn decode_resync_file(data: &[u8]) -> Result<BucketReplicationResyncStatus> {
    rustfs_replication::decode_resync_file(data).map_err(|error| {
        // Whatever is wrong with the contents, reading them again does not help.
        tracing::debug!(error = %map_replication_error(error), "resync status cannot be decoded");
        Error::CorruptedFormat
    })
}

pub(crate) fn encode_mrf_file(entries: &[MrfReplicateEntry]) -> Result<Vec<u8>> {
    rustfs_replication::encode_mrf_file(entries).map_err(map_replication_error)
}

pub(crate) fn decode_mrf_file(data: &[u8]) -> Result<Vec<MrfReplicateEntry>> {
    rustfs_replication::decode_mrf_file(data).map_err(map_replication_error)
}

#[cfg(test)]
mod decode_tests {
    use super::*;

    /// Whatever is wrong with the contents, a caller can tell a damaged file from a failed read.
    #[test]
    fn every_undecodable_resync_file_is_reported_as_corrupted() {
        let file = encode_resync_file(&BucketReplicationResyncStatus::new()).expect("encode");
        assert!(decode_resync_file(&file).is_ok());
        for length in [1, 3, 4, file.len() - 1] {
            let result = decode_resync_file(&file[..length]);
            assert!(matches!(result, Err(Error::CorruptedFormat)), "{length} bytes: {result:?}");
        }
    }
}
