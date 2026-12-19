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

use std::collections::HashMap;
use time::OffsetDateTime;

/// Ownership observed in the selected upload metadata.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MultipartOwner {
    /// The bucket recorded by the upload.
    pub bucket: String,
    /// The recorded object, decoded after checking the encoded storage namespace.
    pub object: String,
}

/// Authorizes Abort against the upload selected under its existing write lock.
/// An implementation must reject missing ownership and must not acquire storage locks or mutate storage.
pub trait MultipartAbortAuthorization: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Returns a refusal before storage prepares or deletes any staged data.
    fn authorize(&self, owner: Option<&MultipartOwner>) -> Result<(), Self::Error>;
}

/// Request authorization against the source selected under completion locks.
/// Implementations must not mutate storage or acquire object/upload locks again.
/// Called before comparing client checksums/parts or acknowledging a replay.
#[async_trait::async_trait]
pub trait MultipartCompletionAuthorization: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    async fn authorize(&self, metadata: &HashMap<String, String>) -> Result<(), Self::Error>;
}

/// Checks upload absence before removing a bucket's data protections.
#[async_trait::async_trait]
pub trait MultipartUploadInspection: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Unknown or unreadable upload ownership must fail this check.
    async fn ensure_no_multipart_uploads(&self, bucket: &str) -> Result<(), Self::Error>;
}

#[derive(Debug, Default, Clone)]
pub struct MultipartUploadResult {
    pub upload_id: String,
    pub version_id: Option<String>,
    pub checksum_algo: Option<String>,
    pub checksum_type: Option<String>,
    /// The block size persisted in the multipart session's authoritative
    /// `FileInfo`.  The application uses this value for the Create-MPU
    /// response; later parts never re-select the layout.
    pub effective_ec_block_size: Option<u64>,
}

#[derive(Debug, Default, Clone)]
pub struct PartInfo {
    pub part_num: usize,
    pub last_mod: Option<OffsetDateTime>,
    pub size: usize,
    pub etag: Option<String>,
    pub actual_size: i64,
    /// Checksums recorded when the part was uploaded, keyed by algorithm name.
    pub checksums: Option<HashMap<String, String>>,
}

#[derive(Debug, Clone, Default)]
pub struct MultipartInfo {
    pub bucket: String,
    pub object: String,
    pub upload_id: String,
    pub initiated: Option<OffsetDateTime>,
    /// Version identifier assigned to the upload on a versioned bucket.
    pub version_id: Option<String>,
    pub user_defined: HashMap<String, String>,
}

#[derive(Debug, Clone, Default)]
pub struct ListMultipartsInfo {
    pub key_marker: Option<String>,
    pub upload_id_marker: Option<String>,
    pub next_key_marker: Option<String>,
    pub next_upload_id_marker: Option<String>,
    pub max_uploads: usize,
    pub is_truncated: bool,
    pub uploads: Vec<MultipartInfo>,
    pub prefix: String,
    pub delimiter: Option<String>,
    pub common_prefixes: Vec<String>,
}

/// The owner found in the upload metadata used to read a ListParts page.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ListPartsOwner {
    pub bucket: String,
    /// The recorded object after decoding the storage namespace spelling.
    pub object: String,
}

#[derive(Debug, Clone, Default)]
pub struct ListPartsInfo {
    /// Present when the recorded bucket and encoded object agree with the storage namespace.
    pub recorded_owner: Option<ListPartsOwner>,
    pub bucket: String,
    pub object: String,
    pub upload_id: String,
    pub storage_class: String,
    pub part_number_marker: usize,
    pub next_part_number_marker: Option<usize>,
    pub max_parts: usize,
    pub is_truncated: bool,
    pub parts: Vec<PartInfo>,
    pub user_defined: HashMap<String, String>,
    pub checksum_algorithm: String,
    pub checksum_type: String,
}

#[derive(Debug, Clone, Default)]
pub struct CompletePart {
    pub part_num: usize,
    pub etag: Option<String>,
    pub checksum_crc32: Option<String>,
    pub checksum_crc32c: Option<String>,
    pub checksum_sha1: Option<String>,
    pub checksum_sha256: Option<String>,
    pub checksum_crc64nvme: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn complete_part_defaults_preserve_empty_checksums() {
        let part = CompletePart::default();

        assert_eq!(part.part_num, 0);
        assert!(part.etag.is_none());
        assert!(part.checksum_crc32.is_none());
        assert!(part.checksum_crc32c.is_none());
        assert!(part.checksum_sha1.is_none());
        assert!(part.checksum_sha256.is_none());
        assert!(part.checksum_crc64nvme.is_none());
    }
}
