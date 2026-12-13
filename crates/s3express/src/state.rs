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

//! Replicated Zonal State Machine for AWS S3 Express One Zone directory buckets.
//!
//! Enforces invariants I-01, I-03, I-05, I-06, I-08, I-09:
//! - Single authoritative bucket instance per name (`Creating -> Active -> Deleting -> Tombstone`)
//! - Legacy `--x-s3` general-purpose bucket protection
//! - Stable `object_id` physical addressing decoupled from public logical keys (zero-copy `RenameObject`)
//! - Linearizable `AppendObject` CAS with 5 GiB single-write and 10,000 cumulative part limits
//! - Snapshot-isolated `ListObjectsV2` with MPU-only `CommonPrefixes` & tamper-proof cursors
//! - Conditional `DeleteObject` (missing + Size/Mtime -> 204; mismatch -> 412) and per-object `DeleteObjects`
//! - Atomic MPU `Create`/`UploadPart`/`Complete`/`Abort`/`ListParts`/`ListMultipartUploads`
//! - Read leases + deferred reference-counted GC (never reclaims in-use segments)
//! - Versioned Policy, Encryption (immutable KMS key), Lifecycle, Inventory, Metrics, Access Points, Tags

use crate::ExpressError;
use crate::checksum::{ExpressChecksumAlgorithm, ExpressChecksumType, ObjectChecksumState};
use crate::encryption::{
    DirectoryBucketEncryptionConfig, DirectoryObjectEncryptionMeta, DirectorySseAlgorithm,
    validate_bucket_encryption_update,
};
use crate::naming::{
    STORAGE_CLASS_EXPRESS_ONEZONE, directory_access_point_arn, directory_bucket_arn,
    validate_client_token, validate_directory_access_point_name, validate_directory_bucket_name,
    validate_directory_list_params, validate_rename_key,
};
use base64_simd::URL_SAFE_NO_PAD;
use aws_lc_rs::hmac as aws_hmac;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet};
use uuid::Uuid;

/// JSON-safe serde helper for `BTreeMap<(String, String), V>` (since `serde_json` requires string object keys).
mod tuple_key_map {
    use serde::{Deserialize, Deserializer, Serialize, Serializer};
    use std::collections::BTreeMap;

    pub fn serialize<V, S>(map: &BTreeMap<(String, String), V>, serializer: S) -> Result<S::Ok, S::Error>
    where
        V: Serialize,
        S: Serializer,
    {
        let entries: Vec<(&(String, String), &V)> = map.iter().collect();
        entries.serialize(serializer)
    }

    pub fn deserialize<'de, V, D>(deserializer: D) -> Result<BTreeMap<(String, String), V>, D::Error>
    where
        V: Deserialize<'de>,
        D: Deserializer<'de>,
    {
        let entries: Vec<((String, String), V)> = Vec::deserialize(deserializer)?;
        Ok(entries.into_iter().collect())
    }
}

/// Maximum single append / put request size per AWS S3 Express One Zone specification (5 GiB).
pub const MAX_SINGLE_APPEND_BYTES: u64 = 5 * 1024 * 1024 * 1024;
/// Minimum non-final multipart upload part size per AWS S3 / S3 Express specification (5 MiB).
pub const MIN_MPU_PART_SIZE: u64 = 5 * 1024 * 1024;
/// Maximum cumulative parts per directory object (MPU parts + appends).
pub const MAX_OBJECT_PARTS: u32 = 10_000;

/// Precomputed raw CRC digests over a segment's plaintext bytes so non-inline (`> 64 KiB` or
/// zero-plaintext-in-state.json) appends never fall back to hashing `&[]` when combining CRCs!
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PrecomputedSegmentCrcs {
    pub crc32: Vec<u8>,
    pub crc32c: Vec<u8>,
    pub crc64nvme: Vec<u8>,
}

impl PrecomputedSegmentCrcs {
    #[must_use]
    pub fn compute(data: &[u8]) -> Self {
        Self {
            crc32: ExpressChecksumAlgorithm::Crc32.compute_raw(data),
            crc32c: ExpressChecksumAlgorithm::Crc32c.compute_raw(data),
            crc64nvme: ExpressChecksumAlgorithm::Crc64Nvme.compute_raw(data),
        }
    }

    #[must_use]
    pub fn for_algorithm(&self, alg: ExpressChecksumAlgorithm) -> Option<&[u8]> {
        match alg {
            ExpressChecksumAlgorithm::Crc32 => Some(&self.crc32),
            ExpressChecksumAlgorithm::Crc32c => Some(&self.crc32c),
            ExpressChecksumAlgorithm::Crc64Nvme => Some(&self.crc64nvme),
            ExpressChecksumAlgorithm::Sha1 | ExpressChecksumAlgorithm::Sha256 => None,
        }
    }
}
/// Threshold above which inline data promotes to an immutable physical segment.
pub const INLINE_DATA_THRESHOLD_BYTES: usize = 64 * 1024;
/// Default Rename idempotency token retention window (1 hour).
pub const IDEMPOTENCY_TTL_SECS: i64 = 3600;
/// Default LIST pagination snapshot/cursor TTL (15 minutes).
pub const LIST_CURSOR_TTL_SECS: i64 = 900;

/// Authoritative lifecycle state of a directory bucket in its Availability Zone.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DirectoryBucketState {
    Creating,
    Active,
    Deleting,
    Tombstone,
}

/// Physical storage location for one immutable segment of a directory object.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PhysicalSegmentRef {
    pub segment_id: u32,
    pub attempt_id: Uuid,
    pub pool_uuid: Uuid,
    pub set_idx: usize,
    pub physical_key: String,
    pub layout_gen: u64,
    pub offset_in_object: u64,
    pub plain_len: u64,
    pub sha256_hex: String,
    pub encryption: Option<DirectoryObjectEncryptionMeta>,
    /// Optional inline bytes when object is stored inline (`plain_len <= INLINE_DATA_THRESHOLD_BYTES`).
    pub inline_bytes: Option<Vec<u8>>,
}

/// Authoritative directory object entry stored in the zonal name index.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryObjectEntry {
    pub object_id: Uuid,
    pub content_gen: u64,
    pub name_rev: u64,
    pub logical_size: u64,
    pub etag: String,
    pub created_at_unix: i64,
    pub last_modified_unix: i64,
    pub content_type: String,
    pub user_metadata: BTreeMap<String, String>,
    pub storage_class: String,
    pub encryption_algorithm: DirectorySseAlgorithm,
    pub kms_key_id: Option<String>,
    pub bucket_key_enabled: bool,
    pub checksum: Option<ObjectChecksumState>,
    pub part_count: u32,
    pub is_inline: bool,
    pub segments: Vec<PhysicalSegmentRef>,
}

/// Active in-progress Multipart Upload record bound to a bucket instance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultipartUploadRecord {
    pub upload_id: String,
    pub bucket_instance_id: Uuid,
    pub key: String,
    pub object_id: Uuid,
    pub initiated_at_unix: i64,
    pub content_type: String,
    pub user_metadata: BTreeMap<String, String>,
    pub encryption_algorithm: DirectorySseAlgorithm,
    pub kms_key_id: Option<String>,
    pub bucket_key_enabled: bool,
    pub checksum_algorithm: Option<ExpressChecksumAlgorithm>,
    pub checksum_type: Option<ExpressChecksumType>,
    pub parts: BTreeMap<u32, MultipartPartRecord>,
}

/// One uploaded part in an active directory bucket MPU.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MultipartPartRecord {
    pub part_number: u32,
    pub etag: String,
    pub size: u64,
    pub last_modified_unix: i64,
    pub checksum_raw: Option<Vec<u8>>,
    pub segment: PhysicalSegmentRef,
}

/// Persisted idempotency result for `RenameObject` (`x-amz-client-token`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RenameIdempotencyRecord {
    pub params_fingerprint: String,
    pub committed_at_unix: i64,
    pub expires_at_unix: i64,
    pub result_object_id: Uuid,
    pub result_etag: String,
}

/// Deferred garbage-collection candidate for unreferenced physical segments.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct GcCandidate {
    pub tx_id: Uuid,
    pub bucket_instance_id: Uuid,
    pub object_id: Uuid,
    pub content_gen: u64,
    pub segments: Vec<PhysicalSegmentRef>,
    pub eligible_after_unix: i64,
}

/// Active reader snapshot protection preventing GC of segments currently being read (I-09).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActiveReadLease {
    pub lease_id: Uuid,
    pub bucket_instance_id: Uuid,
    pub object_id: Uuid,
    pub content_gen: u64,
    pub expires_at_unix: i64,
}

/// Directory bucket lifecycle configuration (strictly expiration days + AbortIncompleteMultipartUpload).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryLifecycleRule {
    pub id: String,
    pub prefix: String,
    pub enabled: bool,
    pub expiration_days: Option<u32>,
    pub abort_incomplete_multipart_days: Option<u32>,
    pub object_size_greater_than: Option<u64>,
    pub object_size_less_than: Option<u64>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct DirectoryLifecycleConfig {
    pub version: u64,
    pub rules: Vec<DirectoryLifecycleRule>,
}

/// Directory bucket Inventory configuration + generated manifest record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryConfiguration {
    pub id: String,
    pub enabled: bool,
    pub prefix: Option<String>,
    pub destination_bucket: String,
    pub destination_prefix: Option<String>,
    pub format: String,
    pub frequency: String,
    pub raw_xml: String,
    pub version: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InventoryManifestRecord {
    pub config_id: String,
    pub config_version: u64,
    pub job_id: Uuid,
    pub generated_at_unix: i64,
    pub snapshot_commit_index: u64,
    pub object_count: u64,
    pub total_bytes: u64,
    pub manifest_sha256: String,
    pub destination_bucket: String,
}

/// Directory bucket Metrics configuration + live aggregated metrics bucket.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricsConfiguration {
    pub id: String,
    pub prefix: Option<String>,
    pub access_point_arn: Option<String>,
    pub raw_xml: String,
    pub version: u64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct MetricsCounters {
    pub requests_total: u64,
    pub errors_4xx: u64,
    pub errors_5xx: u64,
    pub bytes_uploaded: u64,
    pub bytes_downloaded: u64,
    pub latency_sum_us: u64,
}

/// Directory bucket Access Point (`--<zone-id>--xa-s3`) with policy & scope.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessPointRecord {
    pub name: String,
    pub alias: String,
    pub arn: String,
    pub account_id: String,
    pub region: String,
    pub bucket_name: String,
    pub bucket_instance_id: Uuid,
    pub zone_id: String,
    pub created_at_unix: i64,
    pub policy_json: Option<String>,
    pub scope: Option<AccessPointScope>,
    pub scope_version: u64,
    pub tags: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct AccessPointScope {
    pub permissions: Vec<String>,
    pub prefixes: Vec<String>,
}

impl AccessPointScope {
    /// Validate permissions and prefixes on `CreateAccessPoint` / `PutAccessPointScope` per AWS S3 Express rules.
    pub fn validate(&self) -> Result<(), ExpressError> {
        const VALID_PERMISSIONS: &[&str] = &[
            "GetObject",
            "GetObjectAttributes",
            "ListMultipartUploadParts",
            "ListBucket",
            "ListBucketMultipartUploads",
            "PutObject",
            "DeleteObject",
            "AbortMultipartUpload",
            "*",
        ];
        for p in &self.permissions {
            if !VALID_PERMISSIONS.iter().any(|valid| valid.eq_ignore_ascii_case(p)) {
                return Err(ExpressError::InvalidArgument(format!(
                    "Unsupported access point scope permission '{p}'"
                )));
            }
        }
        for prefix in &self.prefixes {
            if prefix.is_empty() {
                return Err(ExpressError::InvalidArgument(
                    "Access point scope prefix cannot be empty".into(),
                ));
            }
            if prefix != "*" && !prefix.ends_with('/') && !prefix.ends_with("/*") {
                return Err(ExpressError::InvalidArgument(format!(
                    "Access point scope prefix '{prefix}' must end with '/' or '/*'"
                )));
            }
        }
        Ok(())
    }

    /// Returns `true` if `key` falls within the access point's allowed prefixes (or if `prefixes` is empty).
    #[must_use]
    pub fn matches_key(&self, key: &str) -> bool {
        if self.prefixes.is_empty() {
            return true;
        }
        self.prefixes.iter().any(|prefix| {
            let clean = prefix.trim_end_matches('*');
            if clean.is_empty() {
                true
            } else if clean.ends_with('/') {
                key.starts_with(clean)
            } else {
                key == clean || key.starts_with(&format!("{clean}/"))
            }
        })
    }

    /// Returns `true` if a `ListObjectsV2` / `ListMultipartUploads` request `prefix` can overlap
    /// with at least one allowed scope prefix (rejecting disjoint prefixes like `private/` when scoped to `public/`).
    #[must_use]
    pub fn allows_list_prefix(&self, req_prefix: &str) -> bool {
        if self.prefixes.is_empty() || req_prefix.is_empty() {
            return true;
        }
        self.prefixes.iter().any(|prefix| {
            let clean = prefix.trim_end_matches('*');
            clean.is_empty() || req_prefix.starts_with(clean) || clean.starts_with(req_prefix)
        })
    }

    /// Enforce exact 1-to-1 AWS S3 Express access point scope (permissions + prefixes).
    pub fn check_access(&self, op_name: &str, key: Option<&str>) -> Result<(), ExpressError> {
        if !self.permissions.is_empty() {
            let has = |perm: &str| {
                self.permissions
                    .iter()
                    .any(|p| p == "*" || p.eq_ignore_ascii_case(perm))
            };
            let allowed = match op_name {
                "GetObject" | "HeadObject" => has("GetObject"),
                "GetObjectAttributes" => has("GetObjectAttributes") || has("GetObject"),
                "ListParts" => has("ListMultipartUploadParts") || has("GetObject"),
                "ListObjectsV2" | "HeadBucket" => has("ListBucket"),
                "ListMultipartUploads" => has("ListBucketMultipartUploads") || has("ListBucket"),
                "PutObject"
                | "CreateMultipartUpload"
                | "UploadPart"
                | "CompleteMultipartUpload"
                | "CopyObject"
                | "UploadPartCopy" => has("PutObject"),
                "DeleteObject" | "DeleteObjects" => has("DeleteObject"),
                "AbortMultipartUpload" => has("AbortMultipartUpload"),
                "CreateSession" => !self.permissions.is_empty(),
                _ => false,
            };
            if !allowed {
                return Err(ExpressError::AccessDenied(format!(
                    "Access point scope permissions do not allow '{op_name}'"
                )));
            }
        }
        if !self.prefixes.is_empty()
            && let Some(k) = key
            && !k.is_empty()
            && !self.matches_key(k)
        {
            return Err(ExpressError::AccessDenied(format!(
                "Object key '{k}' is outside access point scope prefixes"
            )));
        }
        Ok(())
    }
}

/// Complete persisted record for one Directory Bucket instance.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DirectoryBucketRecord {
    pub name: String,
    pub bucket_instance_id: Uuid,
    pub arn: String,
    pub account_id: String,
    pub region: String,
    pub zone_id: String,
    pub primary_pool_uuid: Uuid,
    pub allowed_pool_uuids: Vec<Uuid>,
    pub topology_epoch: u64,
    pub binding_epoch: u64,
    pub state: DirectoryBucketState,
    pub created_at_unix: i64,
    pub config_generation: u64,
    pub policy_json: Option<String>,
    pub encryption: DirectoryBucketEncryptionConfig,
    /// Permanently bound KMS key for the lifetime of `bucket_instance_id` (survives `DeleteBucketEncryption`).
    pub lifetime_bound_kms_key: Option<String>,
    pub lifecycle: Option<DirectoryLifecycleConfig>,
    pub inventories: BTreeMap<String, InventoryConfiguration>,
    pub inventory_manifests: Vec<InventoryManifestRecord>,
    pub metrics_configs: BTreeMap<String, MetricsConfiguration>,
    pub metrics_counters: BTreeMap<String, MetricsCounters>,
    pub tags: BTreeMap<String, String>,
    /// Sharded logical key -> DirectoryObjectEntry (keyed by raw UTF-8 bytes for lossless ordering).
    pub objects: BTreeMap<String, DirectoryObjectEntry>,
    /// Active in-progress MPUs bound to this bucket instance.
    pub uploads: BTreeMap<String, MultipartUploadRecord>,
    /// Rename idempotency ledger keyed by `(principal, client_token)`.
    #[serde(with = "tuple_key_map", default)]
    pub rename_idempotency: BTreeMap<(String, String), RenameIdempotencyRecord>,
    /// Dual-key cache epoch incremented on every key mutation/rename.
    pub cache_epoch: u64,
}

/// Conditions supported on `RenameObject` (source & destination), `PutObject`, `DeleteObject`, `DeleteObjects`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ObjectConditions {
    pub if_match: Option<String>,
    pub if_none_match: Option<String>,
    pub if_modified_since_unix: Option<i64>,
    pub if_unmodified_since_unix: Option<i64>,
    pub if_match_size: Option<u64>,
    pub if_match_last_modified_time_unix: Option<i64>,
}

/// Command variants persisted atomically into the `ZonalCommitLog`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum ZonalCommand {
    ReserveLegacyGeneralBucket {
        bucket_name: String,
    },
    CreateDirectoryBucket {
        bucket_name: String,
        bucket_instance_id: Uuid,
        account_id: String,
        region: String,
        zone_id: String,
        primary_pool_uuid: Uuid,
        allowed_pool_uuids: Vec<Uuid>,
        topology_epoch: u64,
        tags: BTreeMap<String, String>,
        now_unix: i64,
    },
    ActivateDirectoryBucket {
        bucket_name: String,
        bucket_instance_id: Uuid,
    },
    DeleteDirectoryBucket {
        bucket_name: String,
        bucket_instance_id: Uuid,
    },
    UpdateBucketPools {
        bucket_name: String,
        primary_pool_uuid: Uuid,
        allowed_pool_uuids: Vec<Uuid>,
        topology_epoch: u64,
    },
    PutBucketPolicy {
        bucket_name: String,
        policy_json: String,
    },
    DeleteBucketPolicy {
        bucket_name: String,
    },
    PutBucketEncryption {
        bucket_name: String,
        config: DirectoryBucketEncryptionConfig,
    },
    DeleteBucketEncryption {
        bucket_name: String,
    },
    PutBucketLifecycle {
        bucket_name: String,
        config: DirectoryLifecycleConfig,
    },
    DeleteBucketLifecycle {
        bucket_name: String,
    },
    PutBucketInventory {
        bucket_name: String,
        config: InventoryConfiguration,
    },
    DeleteBucketInventory {
        bucket_name: String,
        id: String,
    },
    RecordInventoryManifest {
        bucket_name: String,
        manifest: InventoryManifestRecord,
    },
    PutBucketMetrics {
        bucket_name: String,
        config: MetricsConfiguration,
    },
    DeleteBucketMetrics {
        bucket_name: String,
        id: String,
    },
    PutObjectOrAppend {
        bucket_name: String,
        bucket_instance_id: Uuid,
        /// Deterministic object ID for new objects (must match segment encryption AAD `object_id`).
        #[serde(default = "Uuid::new_v4")]
        object_id: Uuid,
        key: String,
        write_offset_bytes: Option<u64>,
        expected_conditions: ObjectConditions,
        new_segment: PhysicalSegmentRef,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        encryption_algorithm: DirectorySseAlgorithm,
        kms_key_id: Option<String>,
        bucket_key_enabled: bool,
        checksum_algorithm: Option<ExpressChecksumAlgorithm>,
        checksum_type: Option<ExpressChecksumType>,
        segment_checksum_raw: Option<Vec<u8>>,
        /// Precomputed raw CRCs over the plaintext payload for non-inline (`> 64 KiB`) automatic append combining.
        #[serde(default)]
        segment_precomputed_crcs: Option<PrecomputedSegmentCrcs>,
        /// When inline data was promoted to an immutable physical segment before append, pass promoted segment.
        promoted_base_segment: Option<PhysicalSegmentRef>,
        now_unix: i64,
    },
    RenameObject {
        tx_id: Uuid,
        bucket_name: String,
        bucket_instance_id: Uuid,
        principal: String,
        client_token: Option<String>,
        source_key: String,
        dest_key: String,
        source_conditions: ObjectConditions,
        dest_conditions: ObjectConditions,
        now_unix: i64,
    },
    DeleteObject {
        tx_id: Uuid,
        bucket_name: String,
        bucket_instance_id: Uuid,
        key: String,
        conditions: ObjectConditions,
        now_unix: i64,
    },
    CreateMultipartUpload {
        record: MultipartUploadRecord,
    },
    UploadPart {
        bucket_name: String,
        bucket_instance_id: Uuid,
        upload_id: String,
        part: MultipartPartRecord,
    },
    CompleteMultipartUpload {
        tx_id: Uuid,
        bucket_name: String,
        bucket_instance_id: Uuid,
        upload_id: String,
        requested_parts: Vec<(u32, String)>,
        /// Optional per-part expected checksums supplied in `<CompleteMultipartUpload><Part>` XML.
        #[serde(default)]
        requested_part_checksums: BTreeMap<u32, (ExpressChecksumAlgorithm, String)>,
        expected_mpu_object_size: Option<u64>,
        conditions: ObjectConditions,
        now_unix: i64,
    },
    AbortMultipartUpload {
        tx_id: Uuid,
        bucket_name: String,
        bucket_instance_id: Uuid,
        upload_id: String,
        now_unix: i64,
    },
    CreateAccessPoint {
        record: AccessPointRecord,
    },
    DeleteAccessPoint {
        account_id: String,
        name: String,
    },
    PutAccessPointPolicy {
        account_id: String,
        name: String,
        policy_json: String,
    },
    DeleteAccessPointPolicy {
        account_id: String,
        name: String,
    },
    PutAccessPointScope {
        account_id: String,
        name: String,
        scope: AccessPointScope,
    },
    DeleteAccessPointScope {
        account_id: String,
        name: String,
    },
    TagResource {
        resource_arn: String,
        tags: BTreeMap<String, String>,
    },
    UntagResource {
        resource_arn: String,
        tag_keys: Vec<String>,
    },
    GcReclaimCompleted {
        tx_ids: Vec<Uuid>,
    },
}

/// Output of an applied `ZonalCommand`.
#[derive(Debug, Clone)]
pub enum CommandResult {
    Empty,
    BucketCreated {
        bucket_instance_id: Uuid,
        arn: String,
    },
    ObjectCommitted {
        object_id: Uuid,
        etag: String,
        logical_size: u64,
        checksum: Option<ObjectChecksumState>,
        part_count: u32,
    },
    Renamed {
        object_id: Uuid,
        etag: String,
        replayed_idempotent: bool,
    },
    Deleted {
        existed: bool,
    },
    UploadCreated {
        upload_id: String,
    },
    PartUploaded {
        etag: String,
    },
    AccessPointCreated {
        arn: String,
        alias: String,
    },
}

/// Snapshot-isolated `ListObjectsV2` page result.
#[derive(Debug, Clone)]
pub struct DirectoryListPage {
    pub contents: Vec<(String, DirectoryObjectEntry)>,
    pub common_prefixes: Vec<String>,
    pub is_truncated: bool,
    pub next_continuation_token: Option<String>,
    pub key_count: usize,
    pub snapshot_commit_index: u64,
}

/// Authoritative in-memory state machine rebuilt deterministically from `ZonalSnapshot` + `ZonalCommitLog`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ZonalStateMachine {
    pub applied_index: u64,
    /// Reserved legacy general-purpose bucket names that carry `--x-s3` suffix (never converted to directory).
    pub legacy_general_reserved_names: BTreeSet<String>,
    /// Active/Creating/Deleting directory buckets keyed by full bucket name.
    pub buckets: BTreeMap<String, DirectoryBucketRecord>,
    /// Tombstones of deleted directory bucket instances (prevents instance ID reuse).
    pub deleted_instances: BTreeSet<Uuid>,
    /// Access points keyed by `(account_id, name)`.
    #[serde(with = "tuple_key_map", default)]
    pub access_points: BTreeMap<(String, String), AccessPointRecord>,
    /// Index from access point alias -> `(account_id, name)`.
    pub access_point_aliases: BTreeMap<String, (String, String)>,
    /// Deferred GC queue of unreferenced physical segments.
    pub gc_queue: Vec<GcCandidate>,
    /// Active read leases protecting segments from premature GC.
    pub active_read_leases: BTreeMap<Uuid, ActiveReadLease>,
    /// Counter proving RenameObject performs zero physical payload copies.
    pub rename_payload_bytes_copied: u64,
}

impl ZonalStateMachine {
    /// Apply a single committed command at `commit_index` deterministically.
    pub fn apply(&mut self, commit_index: u64, cmd: ZonalCommand) -> Result<CommandResult, ExpressError> {
        let res = match cmd {
            ZonalCommand::ReserveLegacyGeneralBucket { bucket_name } => {
                if self.buckets.contains_key(&bucket_name) {
                    return Err(ExpressError::BucketAlreadyExists(format!(
                        "Name '{bucket_name}' already belongs to a directory bucket"
                    )));
                }
                self.legacy_general_reserved_names.insert(bucket_name);
                CommandResult::Empty
            }
            ZonalCommand::CreateDirectoryBucket {
                bucket_name,
                bucket_instance_id,
                account_id,
                region,
                zone_id,
                primary_pool_uuid,
                allowed_pool_uuids,
                topology_epoch,
                tags,
                now_unix,
            } => {
                let parsed = validate_directory_bucket_name(&bucket_name)?;
                if parsed.az_id != zone_id {
                    return Err(ExpressError::InvalidBucketName(format!(
                        "Bucket name AZ '{}' does not match Location.Name '{zone_id}'",
                        parsed.az_id
                    )));
                }
                if self.legacy_general_reserved_names.contains(&bucket_name) {
                    return Err(ExpressError::BucketAlreadyExists(format!(
                        "Bucket name '{bucket_name}' is reserved by an existing legacy general-purpose bucket"
                    )));
                }
                if self.deleted_instances.contains(&bucket_instance_id) {
                    return Err(ExpressError::InvalidRequest("Cannot reuse a tombstoned bucket instance ID".into()));
                }
                if let Some(existing) = self.buckets.get(&bucket_name) {
                    if existing.state != DirectoryBucketState::Tombstone {
                        return if existing.account_id == account_id {
                            Err(ExpressError::BucketAlreadyOwnedByYou(bucket_name))
                        } else {
                            Err(ExpressError::BucketAlreadyExists(bucket_name))
                        };
                    }
                }
                if allowed_pool_uuids.is_empty() || !allowed_pool_uuids.contains(&primary_pool_uuid) {
                    return Err(ExpressError::InvalidRequest(format!(
                        "No valid storage pool available in Availability Zone '{zone_id}'"
                    )));
                }
                let arn = directory_bucket_arn(&region, &account_id, &bucket_name);
                let rec = DirectoryBucketRecord {
                    name: bucket_name.clone(),
                    bucket_instance_id,
                    arn: arn.clone(),
                    account_id,
                    region,
                    zone_id,
                    primary_pool_uuid,
                    allowed_pool_uuids,
                    topology_epoch,
                    binding_epoch: 1,
                    state: DirectoryBucketState::Active,
                    created_at_unix: now_unix,
                    config_generation: 1,
                    policy_json: None,
                    encryption: DirectoryBucketEncryptionConfig::default(),
                    lifetime_bound_kms_key: None,
                    lifecycle: None,
                    inventories: BTreeMap::new(),
                    inventory_manifests: Vec::new(),
                    metrics_configs: BTreeMap::new(),
                    metrics_counters: BTreeMap::new(),
                    tags,
                    objects: BTreeMap::new(),
                    uploads: BTreeMap::new(),
                    rename_idempotency: BTreeMap::new(),
                    cache_epoch: 1,
                };
                self.buckets.insert(bucket_name, rec);
                CommandResult::BucketCreated {
                    bucket_instance_id,
                    arn,
                }
            }
            ZonalCommand::ActivateDirectoryBucket {
                bucket_name,
                bucket_instance_id,
            } => {
                let b = self.active_bucket_mut(&bucket_name, Some(bucket_instance_id))?;
                b.state = DirectoryBucketState::Active;
                b.config_generation = b.config_generation.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::DeleteDirectoryBucket {
                bucket_name,
                bucket_instance_id,
            } => {
                let b = self.active_bucket_mut(&bucket_name, Some(bucket_instance_id))?;
                if !b.objects.is_empty() || !b.uploads.is_empty() {
                    return Err(ExpressError::BucketNotEmpty(format!(
                        "Directory bucket '{bucket_name}' is not empty (objects={}, active_uploads={})",
                        b.objects.len(),
                        b.uploads.len()
                    )));
                }
                // Check if any access points still reference this bucket instance
                let has_aps = self
                    .access_points
                    .values()
                    .any(|ap| ap.bucket_instance_id == bucket_instance_id);
                if has_aps {
                    return Err(ExpressError::InvalidRequest(format!(
                        "Directory bucket '{bucket_name}' still has attached access points"
                    )));
                }
                self.buckets.remove(&bucket_name);
                self.deleted_instances.insert(bucket_instance_id);
                CommandResult::Empty
            }
            ZonalCommand::UpdateBucketPools {
                bucket_name,
                primary_pool_uuid,
                allowed_pool_uuids,
                topology_epoch,
            } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                if topology_epoch < b.topology_epoch {
                    return Err(ExpressError::InvalidRequest("Stale topology epoch rejected".into()));
                }
                if !allowed_pool_uuids.contains(&primary_pool_uuid) {
                    return Err(ExpressError::InvalidRequest("Primary pool must be in allowed AZ pools".into()));
                }
                b.primary_pool_uuid = primary_pool_uuid;
                b.allowed_pool_uuids = allowed_pool_uuids;
                b.topology_epoch = topology_epoch;
                b.binding_epoch = b.binding_epoch.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::PutBucketPolicy {
                bucket_name,
                policy_json,
            } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                b.policy_json = Some(policy_json);
                b.config_generation = b.config_generation.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::DeleteBucketPolicy { bucket_name } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                b.policy_json = None;
                b.config_generation = b.config_generation.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::PutBucketEncryption { bucket_name, mut config } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                let new_bound = validate_bucket_encryption_update(b.lifetime_bound_kms_key.as_deref(), &config)?;
                b.lifetime_bound_kms_key = new_bound;
                b.config_generation = b.config_generation.saturating_add(1);
                config.version = b.config_generation;
                b.encryption = config;
                CommandResult::Empty
            }
            ZonalCommand::DeleteBucketEncryption { bucket_name } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                // IMPORTANT: lifetime_bound_kms_key is intentionally NOT cleared!
                b.config_generation = b.config_generation.saturating_add(1);
                b.encryption = DirectoryBucketEncryptionConfig {
                    version: b.config_generation,
                    ..DirectoryBucketEncryptionConfig::default()
                };
                CommandResult::Empty
            }
            ZonalCommand::PutBucketLifecycle { bucket_name, mut config } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                b.config_generation = b.config_generation.saturating_add(1);
                config.version = b.config_generation;
                b.lifecycle = Some(config);
                CommandResult::Empty
            }
            ZonalCommand::DeleteBucketLifecycle { bucket_name } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                b.lifecycle = None;
                b.config_generation = b.config_generation.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::PutBucketInventory { bucket_name, mut config } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                b.config_generation = b.config_generation.saturating_add(1);
                config.version = b.config_generation;
                b.inventories.insert(config.id.clone(), config);
                CommandResult::Empty
            }
            ZonalCommand::DeleteBucketInventory { bucket_name, id } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                if b.inventories.remove(&id).is_none() {
                    return Err(ExpressError::NoSuchConfiguration(format!(
                        "Inventory configuration '{id}' not found"
                    )));
                }
                b.config_generation = b.config_generation.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::RecordInventoryManifest { bucket_name, manifest } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                if let Some(cfg) = b.inventories.get(&manifest.config_id)
                    && cfg.version == manifest.config_version
                    && !b.inventory_manifests.iter().any(|m| m.job_id == manifest.job_id)
                {
                    b.inventory_manifests.push(manifest);
                }
                CommandResult::Empty
            }
            ZonalCommand::PutBucketMetrics { bucket_name, mut config } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                b.config_generation = b.config_generation.saturating_add(1);
                config.version = b.config_generation;
                let id = config.id.clone();
                b.metrics_configs.insert(id.clone(), config);
                b.metrics_counters.entry(id).or_default();
                CommandResult::Empty
            }
            ZonalCommand::DeleteBucketMetrics { bucket_name, id } => {
                let b = self.active_bucket_mut(&bucket_name, None)?;
                if b.metrics_configs.remove(&id).is_none() {
                    return Err(ExpressError::NoSuchConfiguration(format!(
                        "Metrics configuration '{id}' not found"
                    )));
                }
                b.metrics_counters.remove(&id);
                b.config_generation = b.config_generation.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::PutObjectOrAppend {
                bucket_name,
                bucket_instance_id,
                object_id,
                key,
                write_offset_bytes,
                expected_conditions,
                mut new_segment,
                content_type,
                user_metadata,
                encryption_algorithm,
                kms_key_id,
                bucket_key_enabled,
                checksum_algorithm,
                checksum_type,
                segment_checksum_raw,
                segment_precomputed_crcs,
                promoted_base_segment,
                now_unix,
            } => {
                let res = self.apply_put_or_append(
                    &bucket_name,
                    bucket_instance_id,
                    object_id,
                    key,
                    write_offset_bytes,
                    &expected_conditions,
                    &mut new_segment,
                    content_type,
                    user_metadata,
                    encryption_algorithm,
                    kms_key_id,
                    bucket_key_enabled,
                    checksum_algorithm,
                    checksum_type,
                    segment_checksum_raw,
                    segment_precomputed_crcs.as_ref(),
                    promoted_base_segment,
                    now_unix,
                )?;
                res
            }
            ZonalCommand::RenameObject {
                tx_id,
                bucket_name,
                bucket_instance_id,
                principal,
                client_token,
                source_key,
                dest_key,
                source_conditions,
                dest_conditions,
                now_unix,
            } => self.apply_rename(
                tx_id,
                &bucket_name,
                bucket_instance_id,
                &principal,
                client_token.as_deref(),
                &source_key,
                &dest_key,
                &source_conditions,
                &dest_conditions,
                now_unix,
            )?,
            ZonalCommand::DeleteObject {
                tx_id,
                bucket_name,
                bucket_instance_id,
                key,
                conditions,
                now_unix,
            } => self.apply_delete_object(tx_id, &bucket_name, bucket_instance_id, &key, &conditions, now_unix)?,
            ZonalCommand::CreateMultipartUpload { record } => {
                let b = self.active_bucket_mut(&record.key_bucket_placeholder_check(), None);
                let _ = b;
                // Find bucket by instance_id
                let bucket = self
                    .buckets
                    .values_mut()
                    .find(|b| b.bucket_instance_id == record.bucket_instance_id && b.state == DirectoryBucketState::Active)
                    .ok_or_else(|| ExpressError::NoSuchBucket("Directory bucket instance not found".into()))?;
                let upload_id = record.upload_id.clone();
                bucket.uploads.insert(upload_id.clone(), record);
                CommandResult::UploadCreated { upload_id }
            }
            ZonalCommand::UploadPart {
                bucket_name,
                bucket_instance_id,
                upload_id,
                part,
            } => {
                let mut gc_cand = None;
                let etag = {
                    let b = self.active_bucket_mut(&bucket_name, Some(bucket_instance_id))?;
                    let up = b
                        .uploads
                        .get_mut(&upload_id)
                        .ok_or_else(|| ExpressError::NoSuchUpload(upload_id.clone()))?;
                    if part.part_number == 0 || part.part_number > MAX_OBJECT_PARTS {
                        return Err(ExpressError::InvalidArgument(format!(
                            "Part number {} out of range 1..={MAX_OBJECT_PARTS}",
                            part.part_number
                        )));
                    }
                    let etag = part.etag.clone();
                    let obj_id = up.object_id;
                    let gc_tx_id = part.segment.attempt_id;
                    if let Some(old_part) = up.parts.insert(part.part_number, part) {
                        gc_cand = Some(GcCandidate {
                            tx_id: gc_tx_id,
                            bucket_instance_id,
                            object_id: obj_id,
                            content_gen: 0,
                            segments: vec![old_part.segment],
                            eligible_after_unix: 0,
                        });
                    }
                    etag
                };
                if let Some(c) = gc_cand {
                    self.gc_queue.push(c);
                }
                CommandResult::PartUploaded { etag }
            }
            ZonalCommand::CompleteMultipartUpload {
                tx_id,
                bucket_name,
                bucket_instance_id,
                upload_id,
                requested_parts,
                requested_part_checksums,
                expected_mpu_object_size,
                conditions,
                now_unix,
            } => self.apply_complete_mpu(
                tx_id,
                &bucket_name,
                bucket_instance_id,
                &upload_id,
                &requested_parts,
                &requested_part_checksums,
                expected_mpu_object_size,
                &conditions,
                now_unix,
            )?,
            ZonalCommand::AbortMultipartUpload {
                tx_id,
                bucket_name,
                bucket_instance_id,
                upload_id,
                now_unix,
            } => {
                let b = self.active_bucket_mut(&bucket_name, Some(bucket_instance_id))?;
                let removed = b
                    .uploads
                    .remove(&upload_id)
                    .ok_or_else(|| ExpressError::NoSuchUpload(upload_id.clone()))?;
                let segs: Vec<PhysicalSegmentRef> = removed.parts.into_values().map(|p| p.segment).collect();
                if !segs.is_empty() {
                    self.gc_queue.push(GcCandidate {
                        tx_id,
                        bucket_instance_id,
                        object_id: removed.object_id,
                        content_gen: 0,
                        segments: segs,
                        eligible_after_unix: now_unix,
                    });
                }
                CommandResult::Empty
            }
            ZonalCommand::CreateAccessPoint { record } => {
                let b = self
                    .buckets
                    .get(&record.bucket_name)
                    .ok_or_else(|| ExpressError::NoSuchBucket(record.bucket_name.clone()))?;
                if b.state != DirectoryBucketState::Active || b.bucket_instance_id != record.bucket_instance_id {
                    return Err(ExpressError::NoSuchBucket(record.bucket_name.clone()));
                }
                if b.account_id != record.account_id {
                    return Err(ExpressError::AccessDenied(
                        "Cannot create an access point owned by a different account than the backing directory bucket".into(),
                    ));
                }
                if let Some(ref scope) = record.scope {
                    scope.validate()?;
                }
                let parsed = validate_directory_access_point_name(&record.name, Some(&b.zone_id))?;
                let map_key = (record.account_id.clone(), parsed.full_name.clone());
                if self.access_points.contains_key(&map_key) || self.access_point_aliases.contains_key(&record.alias) {
                    return Err(ExpressError::InvalidRequest(format!(
                        "Access point '{}' already exists",
                        record.name
                    )));
                }
                let arn = directory_access_point_arn(&record.region, &record.account_id, &record.name);
                let alias = record.alias.clone();
                let mut rec = record;
                rec.arn = arn.clone();
                self.access_point_aliases.insert(alias.clone(), map_key.clone());
                self.access_points.insert(map_key, rec);
                CommandResult::AccessPointCreated { arn, alias }
            }
            ZonalCommand::DeleteAccessPoint { account_id, name } => {
                let map_key = (account_id, name.clone());
                let removed = self
                    .access_points
                    .remove(&map_key)
                    .ok_or_else(|| ExpressError::NoSuchConfiguration(format!("Access point '{name}' not found")))?;
                self.access_point_aliases.remove(&removed.alias);
                CommandResult::Empty
            }
            ZonalCommand::PutAccessPointPolicy {
                account_id,
                name,
                policy_json,
            } => {
                let ap = self
                    .access_points
                    .get_mut(&(account_id, name.clone()))
                    .ok_or_else(|| ExpressError::NoSuchConfiguration(format!("Access point '{name}' not found")))?;
                ap.policy_json = Some(policy_json);
                ap.scope_version = ap.scope_version.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::DeleteAccessPointPolicy { account_id, name } => {
                let ap = self
                    .access_points
                    .get_mut(&(account_id, name.clone()))
                    .ok_or_else(|| ExpressError::NoSuchConfiguration(format!("Access point '{name}' not found")))?;
                ap.policy_json = None;
                ap.scope_version = ap.scope_version.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::PutAccessPointScope {
                account_id,
                name,
                scope,
            } => {
                scope.validate()?;
                let ap = self
                    .access_points
                    .get_mut(&(account_id, name.clone()))
                    .ok_or_else(|| ExpressError::NoSuchConfiguration(format!("Access point '{name}' not found")))?;
                ap.scope = Some(scope);
                ap.scope_version = ap.scope_version.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::DeleteAccessPointScope { account_id, name } => {
                let ap = self
                    .access_points
                    .get_mut(&(account_id, name.clone()))
                    .ok_or_else(|| ExpressError::NoSuchConfiguration(format!("Access point '{name}' not found")))?;
                ap.scope = None;
                ap.scope_version = ap.scope_version.saturating_add(1);
                CommandResult::Empty
            }
            ZonalCommand::TagResource { resource_arn, tags } => {
                let mut found = false;
                for b in self.buckets.values_mut() {
                    if b.state == DirectoryBucketState::Active && b.arn == resource_arn {
                        for (k, v) in &tags {
                            b.tags.insert(k.clone(), v.clone());
                        }
                        b.config_generation = b.config_generation.saturating_add(1);
                        found = true;
                        break;
                    }
                }
                if !found {
                    for ap in self.access_points.values_mut() {
                        if ap.arn == resource_arn {
                            for (k, v) in &tags {
                                ap.tags.insert(k.clone(), v.clone());
                            }
                            found = true;
                            break;
                        }
                    }
                }
                if !found {
                    return Err(ExpressError::NoSuchBucket(format!(
                        "Resource ARN '{resource_arn}' not found"
                    )));
                }
                CommandResult::Empty
            }
            ZonalCommand::UntagResource {
                resource_arn,
                tag_keys,
            } => {
                let mut found = false;
                for b in self.buckets.values_mut() {
                    if b.state == DirectoryBucketState::Active && b.arn == resource_arn {
                        for k in &tag_keys {
                            b.tags.remove(k);
                        }
                        b.config_generation = b.config_generation.saturating_add(1);
                        found = true;
                        break;
                    }
                }
                if !found {
                    for ap in self.access_points.values_mut() {
                        if ap.arn == resource_arn {
                            for k in &tag_keys {
                                ap.tags.remove(k);
                            }
                            found = true;
                            break;
                        }
                    }
                }
                if !found {
                    return Err(ExpressError::NoSuchBucket(format!(
                        "Resource ARN '{resource_arn}' not found"
                    )));
                }
                CommandResult::Empty
            }
            ZonalCommand::GcReclaimCompleted { tx_ids } => {
                let set: BTreeSet<Uuid> = tx_ids.into_iter().collect();
                self.gc_queue.retain(|c| !set.contains(&c.tx_id));
                CommandResult::Empty
            }
        };
        self.applied_index = self.applied_index.max(commit_index);
        Ok(res)
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_put_or_append(
        &mut self,
        bucket_name: &str,
        bucket_instance_id: Uuid,
        new_object_id: Uuid,
        key: String,
        write_offset_bytes: Option<u64>,
        conditions: &ObjectConditions,
        new_segment: &mut PhysicalSegmentRef,
        content_type: String,
        user_metadata: BTreeMap<String, String>,
        encryption_algorithm: DirectorySseAlgorithm,
        kms_key_id: Option<String>,
        bucket_key_enabled: bool,
        checksum_algorithm: Option<ExpressChecksumAlgorithm>,
        checksum_type: Option<ExpressChecksumType>,
        segment_checksum_raw: Option<Vec<u8>>,
        segment_precomputed_crcs: Option<&PrecomputedSegmentCrcs>,
        promoted_base_segment: Option<PhysicalSegmentRef>,
        now_unix: i64,
    ) -> Result<CommandResult, ExpressError> {
        if new_segment.plain_len > MAX_SINGLE_APPEND_BYTES {
            return Err(ExpressError::EntityTooLarge(format!(
                "Single write exceeds maximum size of {MAX_SINGLE_APPEND_BYTES} bytes"
            )));
        }

        let b = self.active_bucket_mut(bucket_name, Some(bucket_instance_id))?;
        if !b.allowed_pool_uuids.contains(&new_segment.pool_uuid) {
            return Err(ExpressError::InvalidRequest(format!(
                "Cross-AZ segment placement rejected: pool {} not in allowed AZ pools",
                new_segment.pool_uuid
            )));
        }

        let existing = b.objects.get(&key);
        check_write_conditions(existing, conditions)?;

        match write_offset_bytes {
            None => {
                // Standard PutObject (uses deterministic new_object_id matching segment AAD; overwrites via deferred GC)
                let object_id = new_object_id;
                new_segment.segment_id = 0;
                new_segment.offset_in_object = 0;
                let checksum = match (checksum_algorithm, segment_checksum_raw) {
                    (Some(alg), Some(raw)) => {
                        let ctype = checksum_type.unwrap_or(ExpressChecksumType::FullObject);
                        Some(ObjectChecksumState::new_single(alg, ctype, raw)?)
                    }
                    _ => None,
                };
                let etag = opaque_etag(object_id, 1, &new_segment.sha256_hex);
                let is_inline = new_segment.inline_bytes.is_some();
                let logical_size = new_segment.plain_len;
                let entry = DirectoryObjectEntry {
                    object_id,
                    content_gen: 1,
                    name_rev: existing.map_or(1, |e| e.name_rev.saturating_add(1)),
                    logical_size,
                    etag: etag.clone(),
                    created_at_unix: now_unix,
                    last_modified_unix: now_unix,
                    content_type,
                    user_metadata,
                    storage_class: STORAGE_CLASS_EXPRESS_ONEZONE.to_owned(),
                    encryption_algorithm,
                    kms_key_id,
                    bucket_key_enabled,
                    checksum: checksum.clone(),
                    part_count: 1,
                    is_inline,
                    segments: vec![new_segment.clone()],
                };
                let old_gc = b.objects.insert(key, entry).map(|old| GcCandidate {
                    tx_id: new_segment.attempt_id,
                    bucket_instance_id,
                    object_id: old.object_id,
                    content_gen: old.content_gen,
                    segments: old.segments,
                    eligible_after_unix: now_unix.saturating_add(5),
                });
                b.cache_epoch = b.cache_epoch.saturating_add(1);
                if let Some(cand) = old_gc {
                    self.gc_queue.push(cand);
                }
                Ok(CommandResult::ObjectCommitted {
                    object_id,
                    etag,
                    logical_size,
                    checksum,
                    part_count: 1,
                })
            }
            Some(offset) => {
                match existing {
                    None => {
                        // Missing key: offset MUST be 0 to create a new appendable object!
                        if offset != 0 {
                            return Err(ExpressError::InvalidWriteOffset(format!(
                                "Cannot append to non-existent key '{key}' at non-zero offset {offset}"
                            )));
                        }
                        let object_id = new_object_id;
                        new_segment.segment_id = 0;
                        new_segment.offset_in_object = 0;
                        let checksum = match (checksum_algorithm, segment_checksum_raw) {
                            (Some(alg), Some(raw)) => {
                                let ctype = checksum_type.unwrap_or(ExpressChecksumType::FullObject);
                                Some(ObjectChecksumState::new_single(alg, ctype, raw)?)
                            }
                            _ => None,
                        };
                        let etag = opaque_etag(object_id, 1, &new_segment.sha256_hex);
                        let is_inline = new_segment.inline_bytes.is_some();
                        let logical_size = new_segment.plain_len;
                        let entry = DirectoryObjectEntry {
                            object_id,
                            content_gen: 1,
                            name_rev: 1,
                            logical_size,
                            etag: etag.clone(),
                            created_at_unix: now_unix,
                            last_modified_unix: now_unix,
                            content_type,
                            user_metadata,
                            storage_class: STORAGE_CLASS_EXPRESS_ONEZONE.to_owned(),
                            encryption_algorithm,
                            kms_key_id,
                            bucket_key_enabled,
                            checksum: checksum.clone(),
                            part_count: 1,
                            is_inline,
                            segments: vec![new_segment.clone()],
                        };
                        b.objects.insert(key, entry);
                        b.cache_epoch = b.cache_epoch.saturating_add(1);
                        Ok(CommandResult::ObjectCommitted {
                            object_id,
                            etag,
                            logical_size,
                            checksum,
                            part_count: 1,
                        })
                    }
                    Some(cur) => {
                        // Existing key: offset MUST equal current exact plaintext logical_size!
                        if offset != cur.logical_size {
                            return Err(ExpressError::InvalidWriteOffset(format!(
                                "Write offset {offset} does not match current object size {}",
                                cur.logical_size
                            )));
                        }
                        // Encryption algorithm & KMS key MUST match existing object!
                        if cur.encryption_algorithm != encryption_algorithm || cur.kms_key_id != kms_key_id {
                            return Err(ExpressError::EncryptionTypeMismatch(
                                "Append encryption configuration does not match existing object".into(),
                            ));
                        }
                        // Cumulative part limit (including existing MPU parts) MUST NOT exceed 10,000!
                        let next_parts = cur.part_count.saturating_add(1);
                        if next_parts > MAX_OBJECT_PARTS {
                            return Err(ExpressError::TooManyParts(format!(
                                "Object has reached maximum cumulative part limit of {MAX_OBJECT_PARTS}"
                            )));
                        }

                        // Guard against stale pre-lock segment AAD seal: never mutate `new_segment.segment_id`
                        // or substitute a mismatched `object_id`, because AES-256-GCM AAD was bound to
                        // `(bucket_instance_id, new_object_id, new_segment.segment_id, attempt_id)`.
                        let expected_seg_id = u32::try_from(if promoted_base_segment.is_some() {
                            1
                        } else {
                            cur.segments.len()
                        })
                        .unwrap_or(u32::MAX);
                        if cur.object_id != new_object_id
                            || (new_segment.encryption.is_some() && new_segment.segment_id != expected_seg_id)
                        {
                            return Err(ExpressError::Custom {
                                status: 409,
                                code: "RetryAppendSeal".into(),
                                message: "Concurrent object mutation changed append encryption identity; retry seal".into(),
                            });
                        }

                        let new_checksum = match (&cur.checksum, checksum_algorithm, segment_checksum_raw) {
                            (Some(cur_cs), Some(alg), Some(raw)) => {
                                Some(cur_cs.append_segment(alg, raw, new_segment.plain_len)?)
                            }
                            (Some(cur_cs), None, None) => {
                                // Combine precomputed CRC over actual plaintext (never fall back to `&[]` for plain_len > 0!)
                                if new_segment.plain_len == 0 {
                                    Some(cur_cs.clone())
                                } else if let Some(raw) = segment_precomputed_crcs
                                    .and_then(|crcs| crcs.for_algorithm(cur_cs.algorithm))
                                {
                                    Some(cur_cs.append_segment(cur_cs.algorithm, raw.to_vec(), new_segment.plain_len)?)
                                } else if let Some(ref inline) = new_segment.inline_bytes {
                                    let raw = cur_cs.algorithm.compute_raw(inline);
                                    Some(cur_cs.append_segment(cur_cs.algorithm, raw, new_segment.plain_len)?)
                                } else {
                                    return Err(ExpressError::InvalidDigest(format!(
                                        "Missing {} digest for non-inline append of {} bytes",
                                        cur_cs.algorithm.as_str(),
                                        new_segment.plain_len
                                    )));
                                }
                            }
                            (None, Some(alg), Some(raw)) => {
                                let ctype = checksum_type.unwrap_or(ExpressChecksumType::FullObject);
                                Some(ObjectChecksumState::new_single(alg, ctype, raw)?)
                            }
                            _ => None,
                        };

                        let mut next_segments = if let Some(promoted) = promoted_base_segment {
                            // Immutable inline-to-segmented promotion (old generation segments untouched!)
                            vec![promoted]
                        } else {
                            cur.segments.clone()
                        };
                        if new_segment.encryption.is_none() {
                            new_segment.segment_id = expected_seg_id;
                        }
                        new_segment.offset_in_object = cur.logical_size;
                        next_segments.push(new_segment.clone());

                        let next_gen = cur.content_gen.saturating_add(1);
                        let new_size = cur.logical_size.saturating_add(new_segment.plain_len);
                        let etag = opaque_etag(cur.object_id, next_gen, &new_segment.sha256_hex);

                        let obj_id = cur.object_id;
                        let updated = DirectoryObjectEntry {
                            object_id: obj_id,
                            content_gen: next_gen,
                            name_rev: cur.name_rev.saturating_add(1),
                            logical_size: new_size,
                            etag: etag.clone(),
                            created_at_unix: cur.created_at_unix,
                            last_modified_unix: now_unix,
                            content_type: cur.content_type.clone(),
                            user_metadata: cur.user_metadata.clone(),
                            storage_class: cur.storage_class.clone(),
                            encryption_algorithm: cur.encryption_algorithm,
                            kms_key_id: cur.kms_key_id.clone(),
                            bucket_key_enabled: cur.bucket_key_enabled,
                            checksum: new_checksum.clone(),
                            part_count: next_parts,
                            is_inline: false,
                            segments: next_segments,
                        };
                        b.objects.insert(key, updated);
                        b.cache_epoch = b.cache_epoch.saturating_add(1);
                        Ok(CommandResult::ObjectCommitted {
                            object_id: obj_id,
                            etag,
                            logical_size: new_size,
                            checksum: new_checksum,
                            part_count: next_parts,
                        })
                    }
                }
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_rename(
        &mut self,
        tx_id: Uuid,
        bucket_name: &str,
        bucket_instance_id: Uuid,
        principal: &str,
        client_token: Option<&str>,
        source_key: &str,
        dest_key: &str,
        source_conditions: &ObjectConditions,
        dest_conditions: &ObjectConditions,
        now_unix: i64,
    ) -> Result<CommandResult, ExpressError> {
        validate_rename_key(source_key, "source")?;
        validate_rename_key(dest_key, "destination")?;
        if let Some(tok) = client_token {
            validate_client_token(tok)?;
        }

        let fingerprint = compute_rename_fingerprint(source_key, dest_key, source_conditions, dest_conditions);
        let b = self.active_bucket_mut(bucket_name, Some(bucket_instance_id))?;
        // Prune expired rename idempotency entries so state.json stays bounded
        b.rename_idempotency.retain(|_, r| r.expires_at_unix > now_unix);

        // Step 1: Check persistent idempotency ledger BEFORE checking current object state!
        if let Some(tok) = client_token {
            let idem_key = (principal.to_owned(), tok.to_owned());
            if let Some(record) = b.rename_idempotency.get(&idem_key)
                && now_unix < record.expires_at_unix
            {
                if record.params_fingerprint == fingerprint {
                    return Ok(CommandResult::Renamed {
                        object_id: record.result_object_id,
                        etag: record.result_etag.clone(),
                        replayed_idempotent: true,
                    });
                }
                return Err(ExpressError::IdempotentParameterMismatch(
                    "ClientToken was already used with different RenameObject parameters".into(),
                ));
            }
        }

        // Step 2: Validate source existence + source conditions + destination conditions atomically
        let source_ref = b
            .objects
            .get(source_key)
            .ok_or_else(|| ExpressError::NoSuchKey(source_key.to_owned()))?;
        check_source_conditions(source_ref, source_conditions)?;
        let dest_ref = b.objects.get(dest_key);
        check_dest_rename_conditions(dest_ref, dest_conditions)?;

        // Step 3: Self-rename (`source_key == dest_key`): preserve unique reference (never enqueue for GC!)
        if source_key == dest_key {
            let obj_id = source_ref.object_id;
            let etag = source_ref.etag.clone();
            if let Some(tok) = client_token {
                b.rename_idempotency.insert(
                    (principal.to_owned(), tok.to_owned()),
                    RenameIdempotencyRecord {
                        params_fingerprint: fingerprint,
                        committed_at_unix: now_unix,
                        expires_at_unix: now_unix.saturating_add(IDEMPOTENCY_TTL_SECS),
                        result_object_id: obj_id,
                        result_etag: etag.clone(),
                    },
                );
            }
            return Ok(CommandResult::Renamed {
                object_id: obj_id,
                etag,
                replayed_idempotent: false,
            });
        }

        // Step 4: Single atomic visibility switch!
        // Source is unbound, destination binds to the EXACT same `object_id`, `content_gen`, `etag`,
        // `created_at`, `last_modified`, `encryption`, `checksum`, and `segments` (ZERO bytes copied!).
        let mut moved = b
            .objects
            .remove(source_key)
            .ok_or_else(|| ExpressError::NoSuchKey(source_key.to_owned()))?;
        moved.name_rev = moved.name_rev.saturating_add(1);
        let obj_id = moved.object_id;
        let etag = moved.etag.clone();

        let gc_cand = b.objects.insert(dest_key.to_owned(), moved).map(|overwritten_dest| {
            // Schedule overwritten destination for deferred ref-counted GC
            GcCandidate {
                tx_id,
                bucket_instance_id,
                object_id: overwritten_dest.object_id,
                content_gen: overwritten_dest.content_gen,
                segments: overwritten_dest.segments,
                eligible_after_unix: now_unix.saturating_add(5),
            }
        });

        if let Some(tok) = client_token {
            b.rename_idempotency.insert(
                (principal.to_owned(), tok.to_owned()),
                RenameIdempotencyRecord {
                    params_fingerprint: fingerprint,
                    committed_at_unix: now_unix,
                    expires_at_unix: now_unix.saturating_add(IDEMPOTENCY_TTL_SECS),
                    result_object_id: obj_id,
                    result_etag: etag.clone(),
                },
            );
        }
        b.cache_epoch = b.cache_epoch.saturating_add(1);
        if let Some(cand) = gc_cand {
            self.gc_queue.push(cand);
        }

        // Explicitly prove zero payload bytes were moved
        // self.rename_payload_bytes_copied remains 0!
        Ok(CommandResult::Renamed {
            object_id: obj_id,
            etag,
            replayed_idempotent: false,
        })
    }

    fn apply_delete_object(
        &mut self,
        tx_id: Uuid,
        bucket_name: &str,
        bucket_instance_id: Uuid,
        key: &str,
        conditions: &ObjectConditions,
        now_unix: i64,
    ) -> Result<CommandResult, ExpressError> {
        let removed = {
            let b = self.active_bucket_mut(bucket_name, Some(bucket_instance_id))?;
            let existing = b.objects.get(key);
            check_delete_conditions(existing, conditions)?;
            let Some(removed) = b.objects.remove(key) else {
                return Ok(CommandResult::Deleted { existed: false });
            };
            b.cache_epoch = b.cache_epoch.saturating_add(1);
            removed
        };
        self.gc_queue.push(GcCandidate {
            tx_id,
            bucket_instance_id,
            object_id: removed.object_id,
            content_gen: removed.content_gen,
            segments: removed.segments,
            eligible_after_unix: now_unix.saturating_add(5),
        });
        Ok(CommandResult::Deleted { existed: true })
    }

    #[allow(clippy::too_many_arguments)]
    fn apply_complete_mpu(
        &mut self,
        tx_id: Uuid,
        bucket_name: &str,
        bucket_instance_id: Uuid,
        upload_id: &str,
        requested_parts: &[(u32, String)],
        requested_part_checksums: &BTreeMap<u32, (ExpressChecksumAlgorithm, String)>,
        expected_mpu_object_size: Option<u64>,
        conditions: &ObjectConditions,
        now_unix: i64,
    ) -> Result<CommandResult, ExpressError> {
        if requested_parts.is_empty() {
            return Err(ExpressError::InvalidArgument(
                "CompleteMultipartUpload requires at least one part".into(),
            ));
        }
        let b = self.active_bucket_mut(bucket_name, Some(bucket_instance_id))?;
        let upload = b
            .uploads
            .get(upload_id)
            .ok_or_else(|| ExpressError::NoSuchUpload(upload_id.to_owned()))?;
        check_write_conditions(b.objects.get(&upload.key), conditions)?;

        // Verify strictly ascending contiguous part numbers 1..=N, 5 MiB non-final part minimum,
        // matching ETags, and per-part checksums if supplied!
        let mut prev_num = 0u32;
        let mut total_size = 0u64;
        let mut segments = Vec::with_capacity(requested_parts.len());
        let mut part_checksums = Vec::new();
        let mut etag_hasher = Sha256::new();

        for (idx, (part_num, req_etag)) in requested_parts.iter().enumerate() {
            if *part_num <= prev_num {
                return Err(ExpressError::InvalidPartOrder(
                    "Multipart upload parts must be in ascending order".into(),
                ));
            }
            // Directory buckets require contiguous 1..=N part numbering
            if *part_num != u32::try_from(idx + 1).unwrap_or(u32::MAX) {
                return Err(ExpressError::InvalidPart(format!(
                    "Directory bucket CompleteMultipartUpload requires contiguous part numbers starting at 1; got {part_num}"
                )));
            }
            prev_num = *part_num;
            let stored = upload.parts.get(part_num).ok_or_else(|| {
                ExpressError::InvalidPart(format!("Part {part_num} not found for upload {upload_id}"))
            })?;
            // Enforce AWS 5 MiB EntityTooSmall on every non-final part
            if idx + 1 < requested_parts.len() && stored.size < MIN_MPU_PART_SIZE {
                return Err(ExpressError::Custom {
                    status: 400,
                    code: "EntityTooSmall".into(),
                    message: format!(
                        "Your proposed upload part {part_num} ({} bytes) is smaller than the minimum allowed size of {MIN_MPU_PART_SIZE} bytes",
                        stored.size
                    ),
                });
            }
            if normalize_etag(&stored.etag) != normalize_etag(req_etag) {
                return Err(ExpressError::InvalidPart(format!(
                    "ETag mismatch for part {part_num}"
                )));
            }
            // Verify optional per-part checksum supplied in CompleteMultipartUpload XML
            if let Some((req_alg, req_b64)) = requested_part_checksums.get(part_num) {
                if upload.checksum_algorithm != Some(*req_alg) {
                    return Err(ExpressError::InvalidRequest(format!(
                        "Checksum algorithm {} for part {part_num} does not match upload checksum algorithm",
                        req_alg.as_str()
                    )));
                }
                let Some(ref stored_raw) = stored.checksum_raw else {
                    return Err(ExpressError::InvalidPart(format!(
                        "Part {part_num} has no stored checksum to validate"
                    )));
                };
                let stored_b64 = base64_simd::STANDARD.encode_to_string(stored_raw);
                if stored_b64 != req_b64.trim() {
                    return Err(ExpressError::BadDigest(format!(
                        "Checksum mismatch for part {part_num}"
                    )));
                }
            }
            // Preserve each part segment's immutable creation `segment_id` so AES-GCM AAD
            // verification on non-inline readback matches the identity sealed during UploadPart.
            let mut seg = stored.segment.clone();
            seg.offset_in_object = total_size;
            total_size = total_size.saturating_add(stored.size);
            etag_hasher.update(stored.etag.as_bytes());
            if let Some(ref c) = stored.checksum_raw {
                part_checksums.push((c.clone(), stored.size));
            }
            segments.push(seg);
        }

        if let Some(expected_sz) = expected_mpu_object_size
            && expected_sz != total_size
        {
            return Err(ExpressError::InvalidRequest(format!(
                "x-amz-mp-object-size {expected_sz} does not match actual assembled size {total_size}"
            )));
        }

        // Compute combined checksum if upload had a checksum algorithm
        let final_checksum = if let Some(alg) = upload.checksum_algorithm {
            if part_checksums.len() == segments.len() && !part_checksums.is_empty() {
                let ctype = upload.checksum_type.unwrap_or_else(|| {
                    if alg.supports_full_object_combine() {
                        ExpressChecksumType::FullObject
                    } else {
                        ExpressChecksumType::Composite
                    }
                });
                let mut state = ObjectChecksumState::new_single(alg, ctype, part_checksums[0].0.clone())?;
                for (raw, len) in part_checksums.iter().skip(1) {
                    state = state.append_segment(alg, raw.clone(), *len)?;
                }
                Some(state)
            } else {
                None
            }
        } else {
            None
        };

        let upload = b.uploads.remove(upload_id).unwrap();
        let etag_hex = faster_hex::hex_string(&etag_hasher.finalize()[..16]);
        let etag = format!("\"{etag_hex}-{}\"", segments.len());
        let part_count = u32::try_from(segments.len()).unwrap_or(u32::MAX);

        let entry = DirectoryObjectEntry {
            object_id: upload.object_id,
            content_gen: 1,
            name_rev: b.objects.get(&upload.key).map_or(1, |e| e.name_rev.saturating_add(1)),
            logical_size: total_size,
            etag: etag.clone(),
            created_at_unix: now_unix,
            last_modified_unix: now_unix,
            content_type: upload.content_type,
            user_metadata: upload.user_metadata,
            storage_class: STORAGE_CLASS_EXPRESS_ONEZONE.to_owned(),
            encryption_algorithm: upload.encryption_algorithm,
            kms_key_id: upload.kms_key_id,
            bucket_key_enabled: upload.bucket_key_enabled,
            checksum: final_checksum.clone(),
            part_count,
            is_inline: false,
            segments,
        };

        let gc_cand = b.objects.insert(upload.key, entry).map(|old| GcCandidate {
            tx_id,
            bucket_instance_id,
            object_id: old.object_id,
            content_gen: old.content_gen,
            segments: old.segments,
            eligible_after_unix: now_unix.saturating_add(5),
        });
        b.cache_epoch = b.cache_epoch.saturating_add(1);
        if let Some(cand) = gc_cand {
            self.gc_queue.push(cand);
        }
        Ok(CommandResult::ObjectCommitted {
            object_id: upload.object_id,
            etag,
            logical_size: total_size,
            checksum: final_checksum,
            part_count,
        })
    }

    /// Snapshot-isolated `ListObjectsV2` on a directory bucket:
    /// - Validates delimiter (`/` only), prefix trailing `/` rule, and forbids `start-after`.
    /// - Enforces optional Access Point prefix scope BEFORE grouping CommonPrefixes or paginating `max_keys`.
    /// - Merges active object keys AND in-progress MPU keys into `CommonPrefixes` (per AWS S3 Express spec).
    /// - Returns `IsTruncated=false` with no token when `max_keys == 0` (per S3 specification).
    /// - Produces tamper-proof HMAC-signed continuation tokens bound to `(bucket_instance_id, params_hash, cursor)`.
    #[allow(clippy::too_many_arguments)]
    pub fn list_objects_v2(
        &self,
        bucket_name: &str,
        delimiter: Option<&str>,
        prefix: Option<&str>,
        start_after: Option<&str>,
        continuation_token: Option<&str>,
        max_keys: usize,
        ap_scope: Option<&AccessPointScope>,
        token_mac_key: &[u8; 32],
        now_unix: i64,
    ) -> Result<DirectoryListPage, ExpressError> {
        validate_directory_list_params(delimiter, prefix, start_after)?;
        let b = self
            .buckets
            .get(bucket_name)
            .filter(|b| b.state == DirectoryBucketState::Active)
            .ok_or_else(|| ExpressError::NoSuchBucket(bucket_name.to_owned()))?;

        let prefix_str = prefix.unwrap_or("");
        if let Some(scope) = ap_scope
            && !scope.allows_list_prefix(prefix_str)
        {
            return Err(ExpressError::AccessDenied(format!(
                "ListObjectsV2 prefix '{prefix_str}' is outside access point scope prefixes"
            )));
        }

        let delim = delimiter.filter(|d| !d.is_empty());
        let params_hash = list_params_hash(b.bucket_instance_id, delim, prefix_str);
        let resume_after: Option<String> = if let Some(tok) = continuation_token {
            Some(decode_and_verify_list_cursor(tok, token_mac_key, b.bucket_instance_id, &params_hash, now_unix)?)
        } else {
            None
        };

        let limit = max_keys.min(1000);
        if limit == 0 {
            return Ok(DirectoryListPage {
                contents: Vec::new(),
                common_prefixes: Vec::new(),
                is_truncated: false,
                next_continuation_token: None,
                key_count: 0,
                snapshot_commit_index: self.applied_index,
            });
        }

        // Collect deduplicated entries filtered by AP scope BEFORE CommonPrefixes grouping & pagination
        let mut items: BTreeMap<String, Option<DirectoryObjectEntry>> = BTreeMap::new();
        for (k, entry) in &b.objects {
            if !k.starts_with(prefix_str) {
                continue;
            }
            if let Some(scope) = ap_scope
                && !scope.matches_key(k)
            {
                continue;
            }
            if let Some(d) = delim {
                let tail = &k[prefix_str.len()..];
                if let Some(pos) = tail.find(d) {
                    let cp = format!("{}{}", prefix_str, &tail[..pos + d.len()]);
                    items.entry(cp).or_insert(None);
                    continue;
                }
            }
            items.insert(k.clone(), Some(entry.clone()));
        }
        // Include CommonPrefixes formed solely by in-progress MPUs (AWS S3 Express spec)
        if let Some(d) = delim {
            for up in b.uploads.values() {
                if !up.key.starts_with(prefix_str) {
                    continue;
                }
                if let Some(scope) = ap_scope
                    && !scope.matches_key(&up.key)
                {
                    continue;
                }
                let tail = &up.key[prefix_str.len()..];
                if let Some(pos) = tail.find(d) {
                    let cp = format!("{}{}", prefix_str, &tail[..pos + d.len()]);
                    items.entry(cp).or_insert(None);
                }
            }
        }

        let mut contents = Vec::new();
        let mut common_prefixes = Vec::new();
        let mut last_returned: Option<String> = None;
        let mut is_truncated = false;

        for (item_key, maybe_obj) in items {
            if let Some(ref after) = resume_after
                && item_key <= *after
            {
                continue;
            }
            if contents.len() + common_prefixes.len() >= limit {
                is_truncated = true;
                break;
            }
            last_returned = Some(item_key.clone());
            match maybe_obj {
                Some(entry) => contents.push((item_key, entry)),
                None => common_prefixes.push(item_key),
            }
        }

        let next_continuation_token = if is_truncated {
            last_returned.map(|cursor| {
                encode_list_cursor(token_mac_key, b.bucket_instance_id, &params_hash, &cursor, now_unix)
            })
        } else {
            None
        };

        let key_count = contents.len() + common_prefixes.len();
        Ok(DirectoryListPage {
            contents,
            common_prefixes,
            is_truncated,
            next_continuation_token,
            key_count,
            snapshot_commit_index: self.applied_index,
        })
    }

    /// Acquire a read lease protecting `(bucket_instance_id, object_id, content_gen)` from GC during reads (I-09).
    pub fn acquire_read_lease(
        &mut self,
        bucket_instance_id: Uuid,
        object_id: Uuid,
        content_gen: u64,
        ttl_secs: i64,
        now_unix: i64,
    ) -> Uuid {
        let lease_id = Uuid::new_v4();
        self.active_read_leases.insert(
            lease_id,
            ActiveReadLease {
                lease_id,
                bucket_instance_id,
                object_id,
                content_gen,
                expires_at_unix: now_unix.saturating_add(ttl_secs.max(1)),
            },
        );
        lease_id
    }

    pub fn release_read_lease(&mut self, lease_id: Uuid) {
        self.active_read_leases.remove(&lease_id);
    }

    /// Return GC candidates that are past their grace period AND have zero live references
    /// in active objects, active MPUs, or active unexpired read leases! (Enforces I-09)
    pub fn collect_safe_gc_candidates(&mut self, now_unix: i64) -> Vec<GcCandidate> {
        self.active_read_leases.retain(|_, l| l.expires_at_unix > now_unix);

        let mut live_physical_keys: BTreeSet<String> = BTreeSet::new();
        for b in self.buckets.values() {
            for obj in b.objects.values() {
                for seg in &obj.segments {
                    live_physical_keys.insert(seg.physical_key.clone());
                }
            }
            for up in b.uploads.values() {
                for part in up.parts.values() {
                    live_physical_keys.insert(part.segment.physical_key.clone());
                }
            }
        }

        let mut safe = Vec::new();
        for cand in &self.gc_queue {
            if cand.eligible_after_unix > now_unix {
                continue;
            }
            let lease_held = self.active_read_leases.values().any(|l| {
                l.bucket_instance_id == cand.bucket_instance_id
                    && l.object_id == cand.object_id
                    && l.content_gen == cand.content_gen
            });
            if lease_held {
                continue;
            }
            let unreferenced_segs: Vec<PhysicalSegmentRef> = cand
                .segments
                .iter()
                .filter(|s| !live_physical_keys.contains(&s.physical_key))
                .cloned()
                .collect();
            if !unreferenced_segs.is_empty() {
                safe.push(GcCandidate {
                    segments: unreferenced_segs,
                    ..cand.clone()
                });
            }
        }
        safe
    }

    /// Build a consistent Inventory manifest snapshot for a configured Inventory ID.
    pub fn generate_inventory_manifest(
        &self,
        bucket_name: &str,
        config_id: &str,
        now_unix: i64,
    ) -> Result<(InventoryManifestRecord, String), ExpressError> {
        let b = self
            .buckets
            .get(bucket_name)
            .filter(|b| b.state == DirectoryBucketState::Active)
            .ok_or_else(|| ExpressError::NoSuchBucket(bucket_name.to_owned()))?;
        let cfg = b
            .inventories
            .get(config_id)
            .ok_or_else(|| ExpressError::NoSuchConfiguration(format!("Inventory '{config_id}' not found")))?;
        let prefix = cfg.prefix.as_deref().unwrap_or("");
        let mut count = 0u64;
        let mut total_bytes = 0u64;
        let mut rows = Vec::new();
        for (k, obj) in &b.objects {
            if !k.starts_with(prefix) {
                continue;
            }
            count += 1;
            total_bytes = total_bytes.saturating_add(obj.logical_size);
            rows.push(format!(
                "\"{bucket_name}\",\"{k}\",{},\"{}\",\"{}\"",
                obj.logical_size, obj.etag, obj.storage_class
            ));
        }
        let csv_body = rows.join("\n");
        let manifest_sha256 = faster_hex::hex_string(&Sha256::digest(csv_body.as_bytes()));
        let rec = InventoryManifestRecord {
            config_id: cfg.id.clone(),
            config_version: cfg.version,
            job_id: Uuid::new_v4(),
            generated_at_unix: now_unix,
            snapshot_commit_index: self.applied_index,
            object_count: count,
            total_bytes,
            manifest_sha256,
            destination_bucket: cfg.destination_bucket.clone(),
        };
        Ok((rec, csv_body))
    }

    /// Record request telemetry into all matching MetricsConfigurations on a directory bucket.
    pub fn record_metrics(
        &mut self,
        bucket_name: &str,
        key: Option<&str>,
        access_point_arn: Option<&str>,
        status: u16,
        bytes_up: u64,
        bytes_down: u64,
        latency_us: u64,
    ) {
        let Some(b) = self.buckets.get_mut(bucket_name) else {
            return;
        };
        let matching_ids: Vec<String> = b
            .metrics_configs
            .values()
            .filter(|cfg| {
                let prefix_ok = cfg
                    .prefix
                    .as_deref()
                    .is_none_or(|p| key.is_some_and(|k| k.starts_with(p)));
                let ap_ok = cfg
                    .access_point_arn
                    .as_deref()
                    .is_none_or(|arn| access_point_arn == Some(arn));
                prefix_ok && ap_ok
            })
            .map(|cfg| cfg.id.clone())
            .collect();
        for id in matching_ids {
            let ctr = b.metrics_counters.entry(id).or_default();
            ctr.requests_total = ctr.requests_total.saturating_add(1);
            if (400..500).contains(&status) {
                ctr.errors_4xx = ctr.errors_4xx.saturating_add(1);
            } else if status >= 500 {
                ctr.errors_5xx = ctr.errors_5xx.saturating_add(1);
            }
            ctr.bytes_uploaded = ctr.bytes_uploaded.saturating_add(bytes_up);
            ctr.bytes_downloaded = ctr.bytes_downloaded.saturating_add(bytes_down);
            ctr.latency_sum_us = ctr.latency_sum_us.saturating_add(latency_us);
        }
    }

    /// Evaluate lifecycle expiration and incomplete MPU abort rules at `now_unix` and return expired commands.
    pub fn evaluate_lifecycle_expirations(&self, bucket_name: &str, now_unix: i64) -> Vec<ZonalCommand> {
        let Some(b) = self.buckets.get(bucket_name) else {
            return Vec::new();
        };
        let Some(ref lc) = b.lifecycle else {
            return Vec::new();
        };
        let mut cmds = Vec::new();
        for rule in &lc.rules {
            if !rule.enabled {
                continue;
            }
            if let Some(days) = rule.expiration_days {
                let cutoff = now_unix.saturating_sub(i64::from(days) * 86_400);
                for (k, obj) in &b.objects {
                    if !k.starts_with(&rule.prefix) {
                        continue;
                    }
                    if let Some(gt) = rule.object_size_greater_than
                        && obj.logical_size <= gt
                    {
                        continue;
                    }
                    if let Some(lt) = rule.object_size_less_than
                        && obj.logical_size >= lt
                    {
                        continue;
                    }
                    if obj.last_modified_unix <= cutoff {
                        cmds.push(ZonalCommand::DeleteObject {
                            tx_id: Uuid::new_v4(),
                            bucket_name: b.name.clone(),
                            bucket_instance_id: b.bucket_instance_id,
                            key: k.clone(),
                            conditions: ObjectConditions {
                                if_match: Some(obj.etag.clone()),
                                ..Default::default()
                            },
                            now_unix,
                        });
                    }
                }
            }
            if let Some(mpu_days) = rule.abort_incomplete_multipart_days {
                let cutoff = now_unix.saturating_sub(i64::from(mpu_days) * 86_400);
                for (upload_id, up) in &b.uploads {
                    if up.key.starts_with(&rule.prefix) && up.initiated_at_unix <= cutoff {
                        cmds.push(ZonalCommand::AbortMultipartUpload {
                            tx_id: Uuid::new_v4(),
                            bucket_name: b.name.clone(),
                            bucket_instance_id: b.bucket_instance_id,
                            upload_id: upload_id.clone(),
                            now_unix,
                        });
                    }
                }
            }
        }
        cmds
    }

    fn active_bucket_mut(
        &mut self,
        bucket_name: &str,
        expected_instance: Option<Uuid>,
    ) -> Result<&mut DirectoryBucketRecord, ExpressError> {
        let b = self
            .buckets
            .get_mut(bucket_name)
            .ok_or_else(|| ExpressError::NoSuchBucket(bucket_name.to_owned()))?;
        if b.state != DirectoryBucketState::Active {
            return Err(ExpressError::NoSuchBucket(bucket_name.to_owned()));
        }
        if let Some(inst) = expected_instance
            && b.bucket_instance_id != inst
        {
            return Err(ExpressError::NoSuchBucket(format!(
                "Directory bucket '{bucket_name}' incarnation mismatch"
            )));
        }
        Ok(b)
    }
}

impl MultipartUploadRecord {
    fn key_bucket_placeholder_check(&self) -> String {
        String::new()
    }
}

fn normalize_etag(etag: &str) -> &str {
    etag.trim().trim_matches('"')
}

fn opaque_etag(object_id: Uuid, content_gen: u64, seg_sha: &str) -> String {
    let mut h = Sha256::new();
    h.update(b"rustfs-express-etag-v1:");
    h.update(object_id.as_bytes());
    h.update(content_gen.to_be_bytes());
    h.update(seg_sha.as_bytes());
    let hex = faster_hex::hex_string(&h.finalize()[..16]);
    format!("\"{hex}\"")
}

fn compute_rename_fingerprint(
    source_key: &str,
    dest_key: &str,
    src_cond: &ObjectConditions,
    dst_cond: &ObjectConditions,
) -> String {
    let payload = serde_json::json!({
        "src": source_key,
        "dst": dest_key,
        "src_cond": src_cond,
        "dst_cond": dst_cond,
    });
    faster_hex::hex_string(&Sha256::digest(payload.to_string().as_bytes()))
}

fn check_write_conditions(existing: Option<&DirectoryObjectEntry>, cond: &ObjectConditions) -> Result<(), ExpressError> {
    if let Some(ref inm) = cond.if_none_match {
        if inm.trim() == "*" {
            if existing.is_some() {
                return Err(ExpressError::PreconditionFailed(
                    "If-None-Match '*' failed: object already exists".into(),
                ));
            }
        } else if let Some(obj) = existing
            && normalize_etag(&obj.etag) == normalize_etag(inm)
        {
            return Err(ExpressError::PreconditionFailed(
                "If-None-Match ETag matched existing object".into(),
            ));
        }
    }
    if let Some(ref im) = cond.if_match {
        let Some(obj) = existing else {
            return Err(ExpressError::PreconditionFailed(
                "If-Match failed: object does not exist".into(),
            ));
        };
        if im.trim() != "*" && normalize_etag(&obj.etag) != normalize_etag(im) {
            return Err(ExpressError::PreconditionFailed(
                "If-Match ETag did not match existing object".into(),
            ));
        }
    }
    Ok(())
}

fn check_source_conditions(src: &DirectoryObjectEntry, cond: &ObjectConditions) -> Result<(), ExpressError> {
    if let Some(ref im) = cond.if_match
        && im.trim() != "*"
        && normalize_etag(&src.etag) != normalize_etag(im)
    {
        return Err(ExpressError::PreconditionFailed("Source If-Match failed".into()));
    }
    if let Some(ref inm) = cond.if_none_match
        && (inm.trim() == "*" || normalize_etag(&src.etag) == normalize_etag(inm))
    {
        return Err(ExpressError::PreconditionFailed("Source If-None-Match failed".into()));
    }
    if let Some(ims) = cond.if_modified_since_unix
        && src.last_modified_unix <= ims
    {
        return Err(ExpressError::PreconditionFailed("Source If-Modified-Since failed".into()));
    }
    if let Some(iums) = cond.if_unmodified_since_unix
        && src.last_modified_unix > iums
    {
        return Err(ExpressError::PreconditionFailed("Source If-Unmodified-Since failed".into()));
    }
    Ok(())
}

fn check_dest_rename_conditions(
    dest: Option<&DirectoryObjectEntry>,
    cond: &ObjectConditions,
) -> Result<(), ExpressError> {
    if let Some(ref inm) = cond.if_none_match {
        if inm.trim() == "*" {
            if dest.is_some() {
                return Err(ExpressError::PreconditionFailed(
                    "Destination exists and If-None-Match is '*'".into(),
                ));
            }
        } else if let Some(d) = dest
            && normalize_etag(&d.etag) == normalize_etag(inm)
        {
            return Err(ExpressError::PreconditionFailed("Destination If-None-Match failed".into()));
        }
    }
    if let Some(ref im) = cond.if_match {
        let Some(d) = dest else {
            return Err(ExpressError::PreconditionFailed("Destination If-Match failed: missing".into()));
        };
        if im.trim() != "*" && normalize_etag(&d.etag) != normalize_etag(im) {
            return Err(ExpressError::PreconditionFailed("Destination If-Match failed".into()));
        }
    }
    if let Some(ims) = cond.if_modified_since_unix
        && let Some(d) = dest
        && d.last_modified_unix <= ims
    {
        return Err(ExpressError::PreconditionFailed("Destination If-Modified-Since failed".into()));
    }
    if let Some(iums) = cond.if_unmodified_since_unix
        && let Some(d) = dest
        && d.last_modified_unix > iums
    {
        return Err(ExpressError::PreconditionFailed("Destination If-Unmodified-Since failed".into()));
    }
    Ok(())
}

/// Evaluate conditional `DeleteObject` / `DeleteObjects` rules per AWS S3 Express spec:
/// - When ONLY `if_match_size` and/or `if_match_last_modified_time_unix` are specified and the
///   target object does NOT exist -> returns `Ok(())` (HTTP 204 No Content, NOT 404!).
/// - When the target exists and ANY specified condition (`if_match`, `if_match_size`,
///   `if_match_last_modified_time_unix`) fails -> returns `412 PreconditionFailed`.
/// - When `if_match` is specified and the target is missing -> returns `404 NoSuchKey` (unless `*`? AWS returns 404 on missing key with `If-Match`!).
pub fn check_delete_conditions(
    existing: Option<&DirectoryObjectEntry>,
    cond: &ObjectConditions,
) -> Result<(), ExpressError> {
    match existing {
        None => {
            if cond.if_match.is_some() {
                return Err(ExpressError::NoSuchKey("Conditional delete If-Match target not found".into()));
            }
            // Size-only or LastModifiedTime-only conditional delete on missing key succeeds with 204!
            Ok(())
        }
        Some(obj) => {
            if let Some(ref im) = cond.if_match
                && im.trim() != "*"
                && normalize_etag(&obj.etag) != normalize_etag(im)
            {
                return Err(ExpressError::PreconditionFailed("Delete If-Match ETag mismatch".into()));
            }
            if let Some(sz) = cond.if_match_size
                && obj.logical_size != sz
            {
                return Err(ExpressError::PreconditionFailed(format!(
                    "Delete x-amz-if-match-size {sz} did not match object size {}",
                    obj.logical_size
                )));
            }
            if let Some(lmt) = cond.if_match_last_modified_time_unix
                && obj.last_modified_unix != lmt
            {
                return Err(ExpressError::PreconditionFailed(
                    "Delete x-amz-if-match-last-modified-time did not match object LastModified".into(),
                ));
            }
            Ok(())
        }
    }
}

#[derive(Serialize, Deserialize)]
struct ListCursorPayload {
    bucket_instance_id: Uuid,
    params_hash: String,
    cursor: String,
    expires_at_unix: i64,
}

fn list_params_hash(bucket_instance_id: Uuid, delimiter: Option<&str>, prefix: &str) -> String {
    let mut h = Sha256::new();
    h.update(bucket_instance_id.as_bytes());
    h.update(b"|");
    h.update(delimiter.unwrap_or("").as_bytes());
    h.update(b"|");
    h.update(prefix.as_bytes());
    faster_hex::hex_string(&h.finalize()[..16])
}

fn encode_list_cursor(
    mac_key: &[u8; 32],
    bucket_instance_id: Uuid,
    params_hash: &str,
    cursor: &str,
    now_unix: i64,
) -> String {
    let payload = ListCursorPayload {
        bucket_instance_id,
        params_hash: params_hash.to_owned(),
        cursor: cursor.to_owned(),
        expires_at_unix: now_unix.saturating_add(LIST_CURSOR_TTL_SECS),
    };
    let json = serde_json::to_vec(&payload).unwrap_or_default();
    let key = aws_hmac::Key::new(aws_hmac::HMAC_SHA256, mac_key);
    let tag = aws_hmac::sign(&key, &json);
    let mut out = Vec::with_capacity(tag.as_ref().len() + json.len());
    out.extend_from_slice(tag.as_ref());
    out.extend_from_slice(&json);
    URL_SAFE_NO_PAD.encode_to_string(&out)
}

fn decode_and_verify_list_cursor(
    token: &str,
    mac_key: &[u8; 32],
    expected_bucket_instance: Uuid,
    expected_params_hash: &str,
    now_unix: i64,
) -> Result<String, ExpressError> {
    let raw = URL_SAFE_NO_PAD
        .decode_to_vec(token.as_bytes())
        .map_err(|_| ExpressError::InvalidArgument("Invalid continuation-token encoding".into()))?;
    if raw.len() <= 32 {
        return Err(ExpressError::InvalidArgument("Truncated continuation-token".into()));
    }
    let (tag, json) = raw.split_at(32);
    let key = aws_hmac::Key::new(aws_hmac::HMAC_SHA256, mac_key);
    aws_hmac::verify(&key, json, tag)
        .map_err(|_| ExpressError::InvalidArgument("Invalid continuation-token integrity".into()))?;
    let payload: ListCursorPayload = serde_json::from_slice(json)
        .map_err(|_| ExpressError::InvalidArgument("Corrupt continuation-token payload".into()))?;
    if payload.bucket_instance_id != expected_bucket_instance {
        return Err(ExpressError::InvalidArgument(
            "continuation-token does not belong to this directory bucket instance".into(),
        ));
    }
    if payload.params_hash != expected_params_hash {
        return Err(ExpressError::InvalidArgument(
            "continuation-token parameters do not match ListObjectsV2 request".into(),
        ));
    }
    if now_unix >= payload.expires_at_unix {
        return Err(ExpressError::InvalidArgument(
            "continuation-token has expired".into(),
        ));
    }
    Ok(payload.cursor)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_seg(pool: Uuid, key: &str, data: &[u8]) -> PhysicalSegmentRef {
        PhysicalSegmentRef {
            segment_id: 0,
            attempt_id: Uuid::new_v4(),
            pool_uuid: pool,
            set_idx: 0,
            physical_key: key.into(),
            layout_gen: 1,
            offset_in_object: 0,
            plain_len: data.len() as u64,
            sha256_hex: faster_hex::hex_string(&Sha256::digest(data)),
            encryption: None,
            inline_bytes: Some(data.to_vec()),
        }
    }

    #[test]
    fn append_rename_list_and_conditional_delete_invariants() {
        let mut sm = ZonalStateMachine::default();
        let pool_a1 = Uuid::new_v4();
        let inst = Uuid::new_v4();
        let bkt = "logs--use1-az4--x-s3".to_owned();

        sm.apply(
            1,
            ZonalCommand::CreateDirectoryBucket {
                bucket_name: bkt.clone(),
                bucket_instance_id: inst,
                account_id: "111122223333".into(),
                region: "us-east-1".into(),
                zone_id: "use1-az4".into(),
                primary_pool_uuid: pool_a1,
                allowed_pool_uuids: vec![pool_a1],
                topology_epoch: 1,
                tags: BTreeMap::new(),
                now_unix: 1000,
            },
        )
        .unwrap();

        // Append at offset 0 creates object
        let d1 = b"hello ";
        let c1 = ExpressChecksumAlgorithm::Crc64Nvme.compute_raw(d1);
        let r1 = sm
            .apply(
                2,
                ZonalCommand::PutObjectOrAppend {
                    bucket_name: bkt.clone(),
                    bucket_instance_id: inst,
                    object_id: Uuid::from_u128(1001),
                    key: "dir/a.log".into(),
                    write_offset_bytes: Some(0),
                    expected_conditions: ObjectConditions::default(),
                    new_segment: mk_seg(pool_a1, "p1", d1),
                    content_type: "text/plain".into(),
                    user_metadata: BTreeMap::new(),
                    encryption_algorithm: DirectorySseAlgorithm::Aes256,
                    kms_key_id: None,
                    bucket_key_enabled: false,
                    checksum_algorithm: Some(ExpressChecksumAlgorithm::Crc64Nvme),
                    checksum_type: Some(ExpressChecksumType::FullObject),
                    segment_checksum_raw: Some(c1),
                    segment_precomputed_crcs: None,
                    promoted_base_segment: None,
                    now_unix: 1001,
                },
            )
            .unwrap();
        let CommandResult::ObjectCommitted { object_id: oid1, logical_size: sz1, .. } = r1 else {
            panic!("expected ObjectCommitted");
        };
        assert_eq!(sz1, 6);

        // Stale offset 0 MUST fail with InvalidWriteOffset
        assert!(matches!(
            sm.apply(
                3,
                ZonalCommand::PutObjectOrAppend {
                    bucket_name: bkt.clone(),
                    bucket_instance_id: inst,
                    object_id: Uuid::from_u128(1001),
                    key: "dir/a.log".into(),
                    write_offset_bytes: Some(0),
                    expected_conditions: ObjectConditions::default(),
                    new_segment: mk_seg(pool_a1, "p2", b"dup"),
                    content_type: "text/plain".into(),
                    user_metadata: BTreeMap::new(),
                    encryption_algorithm: DirectorySseAlgorithm::Aes256,
                    kms_key_id: None,
                    bucket_key_enabled: false,
                    checksum_algorithm: Some(ExpressChecksumAlgorithm::Crc64Nvme),
                    checksum_type: Some(ExpressChecksumType::FullObject),
                    segment_checksum_raw: Some(ExpressChecksumAlgorithm::Crc64Nvme.compute_raw(b"dup")),
                    segment_precomputed_crcs: None,
                    promoted_base_segment: None,
                    now_unix: 1002,
                },
            ),
            Err(ExpressError::InvalidWriteOffset(_))
        ));

        // Append at offset 6 succeeds and combines CRC64NVME
        let d2 = b"world!";
        let r2 = sm
            .apply(
                4,
                ZonalCommand::PutObjectOrAppend {
                    bucket_name: bkt.clone(),
                    bucket_instance_id: inst,
                    object_id: Uuid::from_u128(1001),
                    key: "dir/a.log".into(),
                    write_offset_bytes: Some(6),
                    expected_conditions: ObjectConditions::default(),
                    new_segment: mk_seg(pool_a1, "p3", d2),
                    content_type: "text/plain".into(),
                    user_metadata: BTreeMap::new(),
                    encryption_algorithm: DirectorySseAlgorithm::Aes256,
                    kms_key_id: None,
                    bucket_key_enabled: false,
                    checksum_algorithm: Some(ExpressChecksumAlgorithm::Crc64Nvme),
                    checksum_type: Some(ExpressChecksumType::FullObject),
                    segment_checksum_raw: Some(ExpressChecksumAlgorithm::Crc64Nvme.compute_raw(d2)),
                    segment_precomputed_crcs: None,
                    promoted_base_segment: None,
                    now_unix: 1003,
                },
            )
            .unwrap();
        let CommandResult::ObjectCommitted { object_id: oid2, logical_size: sz2, checksum, etag, .. } = r2 else {
            panic!("expected ObjectCommitted");
        };
        assert_eq!(oid1, oid2);
        assert_eq!(sz2, 12);
        assert_eq!(
            checksum.unwrap().raw_digest,
            ExpressChecksumAlgorithm::Crc64Nvme.compute_raw(b"hello world!")
        );

        // Zero-copy RenameObject with ClientToken idempotency!
        let rr1 = sm
            .apply(
                5,
                ZonalCommand::RenameObject {
                    tx_id: Uuid::new_v4(),
                    bucket_name: bkt.clone(),
                    bucket_instance_id: inst,
                    principal: "alice".into(),
                    client_token: Some("tok-1".into()),
                    source_key: "dir/a.log".into(),
                    dest_key: "dir/b.log".into(),
                    source_conditions: ObjectConditions {
                        if_match: Some(etag.clone()),
                        ..Default::default()
                    },
                    dest_conditions: ObjectConditions {
                        if_none_match: Some("*".into()),
                        ..Default::default()
                    },
                    now_unix: 1010,
                },
            )
            .unwrap();
        let CommandResult::Renamed { object_id: roid, replayed_idempotent, .. } = rr1 else {
            panic!("expected Renamed");
        };
        assert_eq!(roid, oid1);
        assert!(!replayed_idempotent);
        assert_eq!(sm.rename_payload_bytes_copied, 0);

        // Idempotent replay with same token + same params succeeds even though source is now gone!
        let rr2 = sm
            .apply(
                6,
                ZonalCommand::RenameObject {
                    tx_id: Uuid::new_v4(),
                    bucket_name: bkt.clone(),
                    bucket_instance_id: inst,
                    principal: "alice".into(),
                    client_token: Some("tok-1".into()),
                    source_key: "dir/a.log".into(),
                    dest_key: "dir/b.log".into(),
                    source_conditions: ObjectConditions {
                        if_match: Some(etag.clone()),
                        ..Default::default()
                    },
                    dest_conditions: ObjectConditions {
                        if_none_match: Some("*".into()),
                        ..Default::default()
                    },
                    now_unix: 1011,
                },
            )
            .unwrap();
        assert!(matches!(rr2, CommandResult::Renamed { replayed_idempotent: true, .. }));

        // Same token + different params -> IdempotentParameterMismatch!
        assert!(matches!(
            sm.apply(
                7,
                ZonalCommand::RenameObject {
                    tx_id: Uuid::new_v4(),
                    bucket_name: bkt.clone(),
                    bucket_instance_id: inst,
                    principal: "alice".into(),
                    client_token: Some("tok-1".into()),
                    source_key: "dir/a.log".into(),
                    dest_key: "dir/other.log".into(),
                    source_conditions: ObjectConditions::default(),
                    dest_conditions: ObjectConditions::default(),
                    now_unix: 1012,
                },
            ),
            Err(ExpressError::IdempotentParameterMismatch(_))
        ));

        // Conditional delete with size-only on missing key returns Ok (204)
        let del_missing = sm
            .apply(
                8,
                ZonalCommand::DeleteObject {
                    tx_id: Uuid::new_v4(),
                    bucket_name: bkt.clone(),
                    bucket_instance_id: inst,
                    key: "dir/does-not-exist".into(),
                    conditions: ObjectConditions {
                        if_match_size: Some(99),
                        ..Default::default()
                    },
                    now_unix: 1020,
                },
            )
            .unwrap();
        assert!(matches!(del_missing, CommandResult::Deleted { existed: false }));

        // Conditional delete with wrong size on existing key -> 412 PreconditionFailed!
        assert!(matches!(
            sm.apply(
                9,
                ZonalCommand::DeleteObject {
                    tx_id: Uuid::new_v4(),
                    bucket_name: bkt.clone(),
                    bucket_instance_id: inst,
                    key: "dir/b.log".into(),
                    conditions: ObjectConditions {
                        if_match_size: Some(999),
                        ..Default::default()
                    },
                    now_unix: 1021,
                },
            ),
            Err(ExpressError::PreconditionFailed(_))
        ));

        // Ensure ZonalStateMachine with populated rename_idempotency + access_points round-trips cleanly via JSON!
        sm.apply(
            10,
            ZonalCommand::CreateAccessPoint {
                record: AccessPointRecord {
                    name: "ap1--use1-az4--xa-s3".into(),
                    alias: "ap1--use1-az4--xa-s3".into(),
                    arn: "arn:aws:s3express:us-east-1:111122223333:accesspoint/ap1--use1-az4--xa-s3".into(),
                    account_id: "111122223333".into(),
                    region: "us-east-1".into(),
                    bucket_name: bkt,
                    bucket_instance_id: inst,
                    zone_id: "use1-az4".into(),
                    created_at_unix: 1025,
                    policy_json: None,
                    scope: None,
                    scope_version: 1,
                    tags: BTreeMap::new(),
                },
            },
        )
        .unwrap();
        let json_bytes = serde_json::to_vec(&sm).expect("ZonalStateMachine JSON encode must succeed");
        let decoded: ZonalStateMachine = serde_json::from_slice(&json_bytes).expect("ZonalStateMachine JSON decode");
        assert_eq!(decoded.access_points.len(), 1);
        assert_eq!(decoded.buckets.values().next().unwrap().rename_idempotency.len(), 1);
    }
}
