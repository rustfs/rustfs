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

use super::replication_error_boundary::{Error, Result};
use super::replication_filemeta_boundary::metadata_keys;
use super::replication_storage_boundary::{ObjectIO as _, ObjectInfo, ObjectOptions, ReplicationObjectStore};
use crate::bucket::{metadata::validate_tag_set_entries, tagging};
use http::HeaderMap;
use rustfs_gateway_types::cors_tagging::PersistedTag;
use rustfs_rio::{Checksum, ChecksumType};
use rustfs_utils::crypto::{hex, is_sha256_checksum};
use rustfs_utils::http::is_internal_key;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::io::Write as _;
use time::OffsetDateTime;
use tokio::io::{AsyncRead, AsyncReadExt as _};
use uuid::Uuid;

pub const AUDITED_REPLICA_REPAIR_PATH: &str = "/rustfs/admin/v3/replication/replica-metadata";
pub const REPLICA_REPAIR_EVIDENCE_SHA256: &str = "x-rustfs-replication-evidence-sha256";

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum ReplicaRepairSite {
    Source,
    Target,
}

/// One explicitly authorized statement from the operator's historical source and target records.
/// The server checks live object facts independently of this statement.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyReplicaRepairEvidence {
    pub key: String,
    pub source_release: String,
    pub source: LegacyReplicaVersionSnapshot,
    pub target: LegacyReplicaVersionSnapshot,
    pub body_size: i64,
    pub body_sha256: String,
    pub source_target_receipt_id: String,
    pub target_receipt_id: String,
    pub target_last_category_write_id: String,
    pub repair: AuditedReplicaRepairKind,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct LegacyReplicaVersionSnapshot {
    pub bucket: String,
    pub bucket_incarnation_id: Uuid,
    pub version_id: Uuid,
    pub data_dir: Uuid,
    pub etag: String,
    #[serde(with = "time::serde::rfc3339")]
    pub object_mtime: OffsetDateTime,
    pub user_metadata: BTreeMap<String, String>,
    #[serde(with = "tag_wire")]
    pub tags: Vec<PersistedTag>,
}

pub(crate) mod tag_wire {
    use rustfs_gateway_types::cors_tagging::PersistedTag;
    use serde::{Deserialize, Deserializer, Serialize, Serializer};

    #[derive(Deserialize, Serialize)]
    #[serde(remote = "PersistedTag", deny_unknown_fields)]
    struct Tag {
        key: Option<String>,
        value: Option<String>,
    }

    #[derive(Serialize)]
    struct TagRef<'a>(#[serde(with = "Tag")] &'a PersistedTag);

    #[derive(Deserialize)]
    struct OwnedTag(#[serde(with = "Tag")] PersistedTag);

    pub(crate) fn serialize<S: Serializer>(tags: &[PersistedTag], serializer: S) -> Result<S::Ok, S::Error> {
        serializer.collect_seq(tags.iter().map(TagRef))
    }

    pub(crate) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<Vec<PersistedTag>, D::Error> {
        Ok(Vec::<OwnedTag>::deserialize(deserializer)?
            .into_iter()
            .map(|tag| tag.0)
            .collect())
    }
}

#[derive(Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum AuditedReplicaRepairKind {
    Tags {
        source_tag_request_id: String,
        #[serde(with = "time::serde::rfc3339")]
        source_tagging_timestamp: OffsetDateTime,
    },
    Crc32 {
        value: String,
        target_receipt: LegacyChecksumReceipt,
    },
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LegacyChecksumReceipt {
    SinglePutWithoutProtocolChecksum,
    /// The original receipt confirms the target stored the same full-object CRC32.
    SinglePutWithMatchingProtocolCrc32,
}

impl LegacyReplicaVersionSnapshot {
    fn well_formed(&self) -> bool {
        !self.bucket.is_empty()
            && !self.bucket_incarnation_id.is_nil()
            && !self.version_id.is_nil()
            && !self.data_dir.is_nil()
            && self.object_mtime > OffsetDateTime::UNIX_EPOCH
            && !self.etag.trim_matches('"').is_empty()
            && self.etag.len() <= 256
            && self.user_metadata.keys().all(|key| !key.is_empty() && !is_internal_key(key))
            && self.tags.len() <= 10
            && validate_tag_set_entries(&self.tags).is_ok()
    }

    pub(crate) fn matches_identity(&self, info: &ObjectInfo, evidence: &LegacyReplicaRepairEvidence) -> bool {
        info.bucket == self.bucket
            && info.name == evidence.key
            && info.version_id == Some(self.version_id)
            && info.data_dir == Some(self.data_dir)
            && info.mod_time == Some(self.object_mtime)
            && info.get_actual_size().ok() == Some(evidence.body_size)
            && super::replication_etags_match(info.etag.as_deref(), Some(&self.etag))
            && !info.is_dir
            && !info.delete_marker
            && info.transitioned_object.status.is_empty()
            && info.version_purge_status.is_empty()
    }
}

impl LegacyReplicaRepairEvidence {
    /// Validate the historical receipt relationship and the supported repair scope.
    pub fn is_usable(&self) -> bool {
        self.source_release == "1.0.0-beta.11"
            && !self.key.is_empty()
            && self.key.len() <= 1024
            && self.body_size >= 0
            && is_sha256_checksum(&self.body_sha256)
            && self.source.well_formed()
            && self.target.well_formed()
            && self.source.version_id == self.target.version_id
            && super::replication_etags_match(Some(&self.source.etag), Some(&self.target.etag))
            && valid_record_id(&self.target_receipt_id)
            && self.target_receipt_id == self.source_target_receipt_id
            && self.target_receipt_id == self.target_last_category_write_id
            && match &self.repair {
                AuditedReplicaRepairKind::Tags {
                    source_tag_request_id,
                    source_tagging_timestamp,
                } => {
                    valid_record_id(source_tag_request_id)
                        && *source_tagging_timestamp > OffsetDateTime::UNIX_EPOCH
                        && *source_tagging_timestamp <= OffsetDateTime::now_utc()
                        && !self.source.tags.is_empty()
                        && self.target.tags.is_empty()
                }
                AuditedReplicaRepairKind::Crc32 { value, .. } => {
                    crc32(value).is_some()
                        && !self.source.user_metadata.keys().any(|key| crc32_user_field(key))
                        && self.target.user_metadata.get("crc32") == Some(value)
                        && self.target.user_metadata.keys().filter(|key| crc32_user_field(key)).count() == 1
                }
            }
    }

    pub(crate) fn matches_source(&self, info: &ObjectInfo) -> bool {
        self.source.matches_identity(info, self)
            && replica_user_metadata(info) == self.source.user_metadata
            && snapshot_tags_match(&self.source.tags, info)
            && match &self.repair {
                AuditedReplicaRepairKind::Tags {
                    source_tagging_timestamp,
                    ..
                } => {
                    valid_tagging_clock(info).is_some_and(|clock| clock.is_none_or(|stored| stored == *source_tagging_timestamp))
                }
                AuditedReplicaRepairKind::Crc32 { value, .. } => {
                    plaintext_single_put(info)
                        && info
                            .checksum
                            .as_deref()
                            .zip(crc32(value))
                            .is_some_and(|(stored, checksum)| matches_single_put_crc32(stored, &checksum))
                }
            }
    }

    /// Read only the named local version and bind its full body to the submitted evidence.
    /// The mutation must recheck the read's data directory and metadata under its write lock.
    pub(crate) async fn verify_payload(&self, store: &ReplicationObjectStore, site: ReplicaRepairSite) -> Result<()> {
        let snapshot = match site {
            ReplicaRepairSite::Source => &self.source,
            ReplicaRepairSite::Target => &self.target,
        };
        let opts = ObjectOptions {
            version_id: Some(snapshot.version_id.to_string()),
            suppress_read_repair: true,
            ..Default::default()
        };
        let reader = store
            .get_object_reader(&snapshot.bucket, &self.key, None, HeaderMap::new(), &opts)
            .await?;
        if !snapshot.matches_identity(&reader.object_info, self)
            || (site == ReplicaRepairSite::Source && !self.matches_source(&reader.object_info))
            || (matches!(self.repair, AuditedReplicaRepairKind::Crc32 { .. }) && !plaintext_single_put(&reader.object_info))
        {
            return Err(Error::PreconditionFailed);
        }
        self.verify_body(reader).await
    }

    async fn verify_body(&self, mut reader: impl AsyncRead + Unpin) -> Result<()> {
        let mut sha256 = Sha256::new();
        let crc32 = match &self.repair {
            AuditedReplicaRepairKind::Crc32 { value, .. } => Some((
                ChecksumType::CRC32.hasher().ok_or(Error::PreconditionFailed)?,
                crc32(value).ok_or(Error::PreconditionFailed)?,
            )),
            AuditedReplicaRepairKind::Tags { .. } => None,
        };
        let mut crc32 = crc32;
        let mut buffer = vec![0; 64 * 1024];
        let mut remaining = self.body_size;
        loop {
            let read = reader.read(&mut buffer).await?;
            if read == 0 {
                break;
            }
            remaining -= i64::try_from(read).map_err(Error::other)?;
            if remaining < 0 {
                return Err(Error::PreconditionFailed);
            }
            sha256.update(&buffer[..read]);
            if let Some((hasher, _)) = crc32.as_mut() {
                hasher.write_all(&buffer[..read])?;
            }
        }
        if remaining != 0
            || hex(sha256.finalize()) != self.body_sha256
            || crc32.is_some_and(|(mut hasher, checksum)| hasher.finalize() != checksum.raw)
        {
            return Err(Error::PreconditionFailed);
        }
        Ok(())
    }
}

fn valid_record_id(id: &str) -> bool {
    !id.is_empty() && id.len() <= 256 && id.bytes().all(|byte| byte.is_ascii_graphic())
}

pub(crate) fn crc32(value: &str) -> Option<Checksum> {
    let checksum = Checksum::new_with_type(ChecksumType::CRC32, value)?;
    (checksum.checksum_type == ChecksumType::CRC32 && checksum.encoded == value).then_some(checksum)
}

pub(crate) fn matches_single_put_crc32(stored: &[u8], checksum: &Checksum) -> bool {
    let trailer = ChecksumType::TRAILING.0;
    let full = ChecksumType::FULL_OBJECT.0;
    // PUTs keep the trailer and full-object flags in the stored checksum.
    // Compare only the exact encodings of a single CRC32, with those flags.
    [0, trailer, full, trailer | full].into_iter().any(|flags| {
        let checksum = Checksum {
            checksum_type: ChecksumType(ChecksumType::CRC32.0 | flags),
            ..checksum.clone()
        };
        stored == checksum.to_bytes(&[]).as_ref()
    })
}

fn crc32_user_field(key: &str) -> bool {
    ["crc32", "x-amz-meta-crc32", "x-rustfs-meta-crc32", "x-minio-meta-crc32"]
        .into_iter()
        .any(|field| key.eq_ignore_ascii_case(field))
}

pub(crate) fn replica_user_metadata(info: &ObjectInfo) -> BTreeMap<String, String> {
    info.user_defined
        .iter()
        .filter(|(key, _)| !is_internal_key(key) && !key.eq_ignore_ascii_case(metadata_keys::REPLICATION_STATUS))
        .map(|(key, value)| (key.clone(), value.clone()))
        .collect()
}

pub(crate) fn snapshot_tags_match(expected: &[PersistedTag], info: &ObjectInfo) -> bool {
    if expected.is_empty() {
        return info.user_tags.is_empty();
    }
    let actual = tagging::decode_tags(&info.user_tags);
    if actual.len() != expected.len() || validate_tag_set_entries(&actual).is_err() {
        return false;
    }
    let actual: HashMap<_, _> = actual.into_iter().map(|tag| (tag.key, tag.value)).collect();
    expected.iter().all(|tag| actual.get(&tag.key) == Some(&tag.value))
}

pub(crate) fn plaintext_single_put(info: &ObjectInfo) -> bool {
    !info.is_encrypted() && info.is_compressed_ok().is_ok_and(|(_, compressed)| !compressed) && !info.is_multipart()
}

pub(crate) fn valid_tagging_clock(info: &ObjectInfo) -> Option<Option<OffsetDateTime>> {
    use rustfs_utils::http::{SUFFIX_TAGGING_TIMESTAMP, contains_key_str, get_consistent_str};
    use time::format_description::well_known::Rfc3339;

    if !contains_key_str(&info.user_defined, SUFFIX_TAGGING_TIMESTAMP) {
        return Some(None);
    }
    let value = get_consistent_str(&info.user_defined, SUFFIX_TAGGING_TIMESTAMP)?;
    let parsed = OffsetDateTime::parse(value, &Rfc3339).ok()?;
    (parsed > OffsetDateTime::UNIX_EPOCH).then_some(Some(parsed))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn audited_replica_evidence_checks_full_body_length_sha256_and_crc32() {
        let original = b"historical complete payload";
        let version = Uuid::new_v4();
        let snapshot = |bucket: &str, user_metadata| LegacyReplicaVersionSnapshot {
            bucket: bucket.to_owned(),
            bucket_incarnation_id: Uuid::new_v4(),
            version_id: version,
            data_dir: Uuid::new_v4(),
            etag: "f0d0aa21fa150818a2e2632b31b10329".to_owned(),
            object_mtime: OffsetDateTime::now_utc(),
            user_metadata,
            tags: Vec::new(),
        };
        let checksum = Checksum::new_from_data(ChecksumType::CRC32, original).expect("CRC32 fixture");
        let mut evidence = LegacyReplicaRepairEvidence {
            key: "object".to_owned(),
            source_release: "1.0.0-beta.11".to_owned(),
            source: snapshot("source", BTreeMap::new()),
            target: snapshot("target", BTreeMap::from([("crc32".to_owned(), checksum.encoded.clone())])),
            body_size: i64::try_from(original.len()).expect("fixture length fits"),
            body_sha256: hex(Sha256::digest(original)),
            source_target_receipt_id: "receipt".to_owned(),
            target_receipt_id: "receipt".to_owned(),
            target_last_category_write_id: "receipt".to_owned(),
            repair: AuditedReplicaRepairKind::Crc32 {
                value: checksum.encoded,
                target_receipt: LegacyChecksumReceipt::SinglePutWithoutProtocolChecksum,
            },
        };
        assert!(evidence.is_usable());
        assert!(evidence.verify_body(original.as_slice()).await.is_ok());
        assert!(matches!(
            evidence.verify_body(&original[..original.len() - 1]).await,
            Err(Error::PreconditionFailed)
        ));
        let altered = b"historical complete payloac";
        assert_eq!(altered.len(), original.len());
        assert!(matches!(evidence.verify_body(altered.as_slice()).await, Err(Error::PreconditionFailed)));
        evidence.body_sha256 = hex(Sha256::digest(altered));
        assert!(matches!(evidence.verify_body(altered.as_slice()).await, Err(Error::PreconditionFailed)));
    }
}
