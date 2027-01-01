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

//! Graceful-shutdown handoff for administrator heals. This namespace is
//! separate from erasure-set checkpoints and replacement generations, which
//! cannot represent an admitted admin control-plane request. One coordinator
//! disk owns each record; never create a fallback copy after an uncertain write
//! or deletion.

use super::*;
use crate::heal::outcome::HealExecutionOutcome;
use crate::heal::resume::CheckpointManager;
use crate::heal::storage_api::owner::{EcstoreConditionalFileUpdate, EcstoreDiskAPI, EcstoreDiskBytes};
use crate::heal::{DiskStore, EcstoreError, RUSTFS_META_BUCKET};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use tokio::io::AsyncReadExt;
use uuid::Uuid;

mod report;
use report::{ROOT_REPORT_PREFIX, RootHealReport, read_report, remove_report, write_report};

// The metadata bucket already exists and its parent is durable. Creating a
// nested journal directory here would also require syncing every ancestor.
const ROOT_RECOVERY_PREFIX: &str = "root-heal-";
const ROOT_TERMINAL_PREFIX: &str = "terminal-root-heal-";
const LEGACY_ROOT_RECOVERY_SCHEMA: u32 = 1;
const SCOPED_ROOT_RECOVERY_SCHEMA: u32 = 2;
const BUCKET_ROOT_RECOVERY_SCHEMA: u32 = 3;
const ROOT_RECOVERY_SCHEMA: u32 = 4;
const ROOT_TERMINAL_SCHEMA: u32 = 1;
const ROOT_QUARANTINE_INTENT_PREFIX: &str = "quarantined-root-heal-intent-";
const ROOT_QUARANTINE_TERMINAL_PREFIX: &str = "quarantined-root-heal-terminal-";
const ROOT_QUARANTINE_SCHEMA: u32 = 1;
pub(super) const MAX_ROOT_RECOVERY_BYTES: usize = 64 * 1024;
// Cluster checkpoints additionally retain a frozen inventory and the bounded outcome window.
pub(super) const MAX_CLUSTER_RECOVERY_BYTES: usize = 16 * 1024 * 1024;
const ROOT_TERMINAL_GC_SCAN_BUDGET: usize = 1024;
const ROOT_TERMINAL_GC_DELETE_BUDGET: usize = 64;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
enum RecoveryHealType {
    Cluster,
    Bucket {
        bucket: String,
    },
    Object {
        bucket: String,
        object: String,
        version_id: Option<String>,
    },
    Prefix {
        bucket: String,
        prefix: String,
    },
    ErasureSet {
        buckets: Vec<String>,
        set_disk_id: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        all_buckets: Option<bool>,
    },
    Metadata {
        bucket: String,
        object: String,
    },
    EcDecode {
        bucket: String,
        object: String,
        version_id: Option<String>,
    },
}

impl RecoveryHealType {
    fn normalize_legacy_scope(&mut self) {
        if let Self::ErasureSet {
            buckets, all_buckets, ..
        } = self
            && buckets.is_empty()
            && all_buckets.is_none()
        {
            *all_buckets = Some(true);
        }
        if let Self::ErasureSet {
            buckets, all_buckets, ..
        } = self
            && !buckets.is_empty()
            && *all_buckets == Some(false)
        {
            *all_buckets = None;
        }
    }

    fn validate(&self) -> Result<()> {
        match self {
            Self::Cluster => {}
            Self::Bucket { bucket } => validate_recovery_component("bucket", bucket)?,
            Self::Object {
                bucket,
                object,
                version_id,
            }
            | Self::EcDecode {
                bucket,
                object,
                version_id,
            } => {
                validate_recovery_component("bucket", bucket)?;
                validate_recovery_component("object", object)?;
                if let Some(version_id) = version_id {
                    validate_recovery_component("version id", version_id)?;
                }
            }
            Self::Prefix { bucket, prefix } => {
                validate_recovery_component("bucket", bucket)?;
                validate_recovery_component("prefix", prefix)?;
            }
            Self::ErasureSet {
                buckets,
                set_disk_id,
                all_buckets,
            } => {
                crate::heal::utils::parse_set_disk_id(set_disk_id)?;
                // RUSTFS_COMPAT_TODO(backlog-2539): Remove after all pre-marker administrator ErasureSet intents are retired.
                // Admission historically emitted an omitted marker with an empty list.
                let all_buckets = all_buckets.unwrap_or(buckets.is_empty());
                if all_buckets != buckets.is_empty() {
                    return Err(Error::Other(
                        "Admin heal recovery bucket scope conflicts with its bucket list".to_string(),
                    ));
                }
                for bucket in buckets {
                    validate_recovery_component("bucket", bucket)?;
                }
            }
            Self::Metadata { bucket, object } => {
                validate_recovery_component("bucket", bucket)?;
                validate_recovery_component("object", object)?;
            }
        }
        Ok(())
    }
}

impl TryFrom<&HealType> for RecoveryHealType {
    type Error = Error;

    fn try_from(heal_type: &HealType) -> Result<Self> {
        Ok(match heal_type {
            HealType::Cluster => Self::Cluster,
            HealType::Bucket { bucket } => Self::Bucket { bucket: bucket.clone() },
            HealType::Object {
                bucket,
                object,
                version_id,
            } => Self::Object {
                bucket: bucket.clone(),
                object: object.clone(),
                version_id: version_id.clone(),
            },
            HealType::Prefix { bucket, prefix } => Self::Prefix {
                bucket: bucket.clone(),
                prefix: prefix.clone(),
            },
            HealType::ErasureSet { buckets, set_disk_id } => Self::ErasureSet {
                buckets: buckets.clone(),
                set_disk_id: set_disk_id.clone(),
                all_buckets: buckets.is_empty().then_some(true),
            },
            HealType::Metadata { bucket, object } => Self::Metadata {
                bucket: bucket.clone(),
                object: object.clone(),
            },
            HealType::ECDecode {
                bucket,
                object,
                version_id,
            } => Self::EcDecode {
                bucket: bucket.clone(),
                object: object.clone(),
                version_id: version_id.clone(),
            },
            HealType::DeleteMarkerPurge { .. } => {
                return Err(Error::Other("Delete-marker purge recovery is owned by the MRF journal".to_string()));
            }
        })
    }
}

impl From<RecoveryHealType> for HealType {
    fn from(heal_type: RecoveryHealType) -> Self {
        match heal_type {
            RecoveryHealType::Cluster => Self::Cluster,
            RecoveryHealType::Bucket { bucket } => Self::Bucket { bucket },
            RecoveryHealType::Object {
                bucket,
                object,
                version_id,
            } => Self::Object {
                bucket,
                object,
                version_id,
            },
            RecoveryHealType::Prefix { bucket, prefix } => Self::Prefix { bucket, prefix },
            RecoveryHealType::ErasureSet {
                buckets, set_disk_id, ..
            } => Self::ErasureSet { buckets, set_disk_id },
            RecoveryHealType::Metadata { bucket, object } => Self::Metadata { bucket, object },
            RecoveryHealType::EcDecode {
                bucket,
                object,
                version_id,
            } => Self::ECDecode {
                bucket,
                object,
                version_id,
            },
        }
    }
}

fn validate_recovery_component(label: &str, value: &str) -> Result<()> {
    if value.is_empty() || value.contains('\0') {
        return Err(Error::Other(format!("Invalid admin heal recovery {label}")));
    }
    Ok(())
}

fn default_recovery_heal_type() -> RecoveryHealType {
    RecoveryHealType::Cluster
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct AdminClusterScope {
    #[serde(deserialize_with = "decode_cluster_buckets")]
    pub(crate) buckets: std::collections::BTreeMap<String, Uuid>,
    pub(crate) next_bucket_index: usize,
    pub(crate) outcome: HealTaskOutcome,
    pub(crate) progress: HealProgress,
}

fn decode_cluster_buckets<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> std::result::Result<std::collections::BTreeMap<String, Uuid>, D::Error> {
    struct Buckets;
    impl<'de> serde::de::Visitor<'de> for Buckets {
        type Value = std::collections::BTreeMap<String, Uuid>;
        fn expecting(&self, formatter: &mut std::fmt::Formatter) -> std::fmt::Result {
            formatter.write_str("unique bucket generation bindings")
        }
        fn visit_map<M: serde::de::MapAccess<'de>>(self, mut map: M) -> std::result::Result<Self::Value, M::Error> {
            let mut buckets = std::collections::BTreeMap::new();
            while let Some((bucket, incarnation)) = map.next_entry::<String, Uuid>()? {
                if buckets.insert(bucket, incarnation).is_some() {
                    return Err(serde::de::Error::custom("duplicate administrator cluster bucket"));
                }
            }
            Ok(buckets)
        }
    }
    deserializer.deserialize_map(Buckets)
}

impl AdminClusterScope {
    pub(crate) fn checkpoint_interval(&self) -> usize {
        // Cap full-inventory rewrites per traversal, including many empty buckets.
        self.buckets.len().div_ceil(32).max(1)
    }

    fn validate(&self) -> Result<()> {
        if self.next_bucket_index > self.buckets.len()
            || self.outcome.execution != HealExecutionOutcome::Running
            || self.outcome.coverage != crate::heal::outcome::HealTraversalCoverage::Partial
            || self.outcome.counters.failed != 0
        {
            return Err(Error::InvalidCheckpoint("Invalid administrator cluster checkpoint progress".to_string()));
        }
        for (bucket, incarnation) in &self.buckets {
            if bucket.contains('/')
                || bucket.trim() != bucket
                || crate::heal::storage_api::owner::ecstore_is_reserved_or_invalid_bucket(bucket, false)
            {
                return Err(Error::InvalidCheckpoint("Invalid administrator cluster bucket name".to_string()));
            }
            if incarnation.is_nil() {
                return Err(Error::InvalidCheckpoint(
                    "Administrator cluster checkpoint lacks a bucket incarnation".to_string(),
                ));
            }
        }
        let completed_through = self
            .next_bucket_index
            .checked_sub(1)
            .and_then(|index| self.buckets.keys().nth(index));
        if self.outcome.objects.iter().any(|item| {
            completed_through.is_none_or(|last| item.identity.bucket > *last)
                || self.buckets.get(&item.identity.bucket).copied() != item.identity.bucket_incarnation_id
        }) || (self.next_bucket_index == 0 && self.outcome.counters.processed != 0)
        {
            return Err(Error::InvalidCheckpoint(
                "Administrator cluster checkpoint outcome is outside its completed scope".to_string(),
            ));
        }
        Ok(())
    }
}

#[derive(Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootHealIntent {
    schema: u32,
    task_id: String,
    #[serde(default = "default_recovery_heal_type")]
    heal_type: RecoveryHealType,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    bucket_incarnation_id: Option<Uuid>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    cluster_scope: Option<AdminClusterScope>,
    #[serde(deserialize_with = "decode_options")]
    options: HealOptions,
    priority: HealPriority,
    retry_attempts: u32,
    created_at: SystemTime,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootHealTerminal {
    schema: u32,
    task_id: String,
    heal_type: RecoveryHealType,
    status: HealTaskStatus,
    #[serde(default, deserialize_with = "decode_options")]
    options: HealOptions,
    progress: Option<HealProgress>,
    completed_at: SystemTime,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum RootHealRecordKind {
    Intent,
    Terminal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RootHealQuarantine {
    schema: u32,
    task_id: String,
    record_kind: RootHealRecordKind,
    source_prefix_len: usize,
    source_prefix_sha256: Vec<u8>,
    source_oversized: bool,
    reason: String,
    quarantined_at: SystemTime,
}

struct RootHealSource {
    bytes: EcstoreDiskBytes,
    source_prefix_sha256: Vec<u8>,
    source_oversized: bool,
}

impl RootHealQuarantine {
    fn matches_source(&self, source: &RootHealSource) -> bool {
        if self.source_prefix_len == source.bytes.len()
            && self.source_prefix_sha256 == source.source_prefix_sha256
            && self.source_oversized == source.source_oversized
        {
            return true;
        }
        // Before schema 4, oversized intents retained only the 64 KiB prefix.
        // Keep that quarantine fence across upgrades without reinterpreting its source.
        self.record_kind == RootHealRecordKind::Intent
            && self.source_oversized
            && self.source_prefix_len == MAX_ROOT_RECOVERY_BYTES + 1
            && source
                .bytes
                .get(..self.source_prefix_len)
                .is_some_and(|prefix| Sha256::digest(prefix).as_slice() == self.source_prefix_sha256.as_slice())
    }
}

#[derive(Debug, Default)]
pub(super) struct RootHealInventory {
    pub(super) requests: Vec<HealRequest>,
    pub(super) quarantined_task_ids: HashSet<String>,
    quarantined_reasons: BTreeMap<String, String>,
    /// Records that can neither be admitted nor quarantined, with the reason.
    /// They are reported, refused for admission, and retained for operator
    /// repair; every other record keeps replaying.
    pub(super) conflicted: BTreeMap<String, String>,
}

impl RootHealInventory {
    /// Why a durable record cannot run, for admission refusals and status.
    pub(super) fn record_issue(&self, task_id: &str) -> Option<String> {
        if let Some(reason) = self.conflicted.get(task_id) {
            return Some(reason.clone());
        }
        self.quarantined_task_ids
            .contains(task_id)
            .then(|| "durable record is quarantined".to_string())
    }
}

impl RootHealTerminal {
    fn validate(&self, task_id: &str) -> Result<()> {
        let _ = terminal_path(task_id)?;
        if self.schema != ROOT_TERMINAL_SCHEMA || self.task_id != task_id {
            return Err(Error::Other(format!("Unsupported or mismatched root heal terminal record {task_id}")));
        }
        self.heal_type.validate()?;
        if !matches!(
            self.status,
            HealTaskStatus::Completed | HealTaskStatus::Cancelled | HealTaskStatus::Timeout | HealTaskStatus::Failed { .. }
        ) {
            return Err(Error::Other(format!("Non-terminal root heal receipt {task_id}")));
        }
        Ok(())
    }

    fn from_completed(task_id: &str, completed: &CompletedHealStatus) -> Result<Self> {
        Ok(Self {
            schema: ROOT_TERMINAL_SCHEMA,
            task_id: task_id.to_owned(),
            heal_type: RecoveryHealType::try_from(&completed.heal_type)?,
            status: completed.status.clone(),
            options: completed.options.clone(),
            progress: completed.progress.clone(),
            completed_at: completed.completed_at,
        })
    }

    fn cancelled(task_id: &str, heal_type: &HealType, options: HealOptions) -> Result<Self> {
        Ok(Self {
            schema: ROOT_TERMINAL_SCHEMA,
            task_id: task_id.to_owned(),
            heal_type: RecoveryHealType::try_from(heal_type)?,
            status: HealTaskStatus::Cancelled,
            options,
            progress: None,
            completed_at: SystemTime::now(),
        })
    }

    fn into_completed(self) -> CompletedHealStatus {
        CompletedHealStatus {
            task_id: self.task_id,
            source: HealRequestSource::Admin,
            outcome: None,
            progress: self.progress,
            retained_bytes: std::sync::OnceLock::new(),
            heal_type: self.heal_type.into(),
            options: self.options,
            status: self.status,
            result_items_truncated: false,
            completed_at: self.completed_at,
            seqed_items: Vec::new(),
            next_seq: 0,
            min_seq: 0,
        }
    }

    fn retained_at(&self, now: SystemTime) -> bool {
        now.duration_since(self.completed_at)
            .map(|age| age <= KEEP_HEAL_TASK_STATUS_DURATION)
            .unwrap_or(true)
    }
}

impl RootHealIntent {
    fn encode(&self) -> Result<EcstoreDiskBytes> {
        let limit = match &self.cluster_scope {
            // Reserve headroom for the bounded outcome window and progress so
            // completing work cannot overflow an inventory admitted at the limit.
            Some(scope) if scope.next_bucket_index == 0 => MAX_CLUSTER_RECOVERY_BYTES - 1024 * 1024,
            Some(_) => MAX_CLUSTER_RECOVERY_BYTES,
            None => MAX_ROOT_RECOVERY_BYTES,
        };
        encode_root_record(self, limit)
    }

    fn validate_task(&self, task: &HealTask) -> Result<()> {
        let mut options = self.options.clone();
        options.timeout = task.options.timeout;
        if HealType::from(self.heal_type.clone()) != task.heal_type
            || self.bucket_incarnation_id != task.bucket_incarnation_id
            || self.created_at != task.created_at
            || self.priority != task.priority
            || options != task.options
        {
            return Err(Error::InvalidCheckpoint(format!("Root heal recovery owner changed for {}", task.id)));
        }
        Ok(())
    }

    fn from_request(request: &HealRequest) -> Result<Self> {
        Ok(Self {
            schema: ROOT_RECOVERY_SCHEMA,
            task_id: request.id.clone(),
            heal_type: RecoveryHealType::try_from(&request.heal_type)?,
            bucket_incarnation_id: request.bucket_incarnation_id,
            cluster_scope: None,
            options: request.options.clone(),
            priority: request.priority,
            retry_attempts: request.retry_attempts,
            created_at: request.created_at,
        })
    }

    fn into_request(self) -> HealRequest {
        let mut request = HealRequest::new(self.heal_type.into(), self.options, self.priority);
        request.id = self.task_id;
        request.bucket_incarnation_id = self.bucket_incarnation_id;
        request.source = HealRequestSource::Admin;
        request.retry_attempts = self.retry_attempts;
        request.created_at = self.created_at;
        request
    }
}

fn encode_root_record(value: &impl Serialize, limit: usize) -> Result<EcstoreDiskBytes> {
    struct BoundedWriter {
        bytes: Vec<u8>,
        limit: usize,
    }
    impl std::io::Write for BoundedWriter {
        fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
            if bytes.len() > self.limit.saturating_sub(self.bytes.len()) {
                return Err(std::io::Error::other("root heal record exceeds its size limit"));
            }
            self.bytes.extend_from_slice(bytes);
            Ok(bytes.len())
        }
        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut writer = BoundedWriter {
        bytes: Vec::new(),
        limit,
    };
    serde_json::to_writer(&mut writer, value)
        .map_err(|error| Error::Serialization(format!("Serialize root heal record: {error}")))?;
    Ok(writer.bytes.into())
}

#[derive(Default)]
pub(crate) struct RootHealRecovery {
    mutation: Mutex<()>,
    retired_ids: std::sync::Mutex<HashSet<String>>,
    #[cfg(any(test, feature = "test-util", feature = "dst"))]
    disabled_for_tests: bool,
    #[cfg(test)]
    disks: Option<Vec<DiskStore>>,
    #[cfg(test)]
    pub(super) fail_after_terminal_write: std::sync::atomic::AtomicBool,
}

pub(super) fn is_admin_heal_recovery(heal_type: &HealType, source: HealRequestSource) -> bool {
    source == HealRequestSource::Admin
        && matches!(
            heal_type,
            HealType::Cluster
                | HealType::Bucket { .. }
                | HealType::Object { .. }
                | HealType::Prefix { .. }
                | HealType::ErasureSet { .. }
                | HealType::Metadata { .. }
                | HealType::ECDecode { .. }
        )
}

fn decode_options<'de, D: serde::Deserializer<'de>>(deserializer: D) -> std::result::Result<HealOptions, D::Error> {
    let value = serde_json::Value::deserialize(deserializer)?;
    let object = value
        .as_object()
        .ok_or_else(|| serde::de::Error::custom("root heal options must be an object"))?;
    const FIELDS: &[&str] = &[
        "scan_mode",
        "remove_corrupted",
        "recreate_missing",
        "update_parity",
        "recursive",
        "dry_run",
        "no_lock",
        "timeout",
        "pool_index",
        "set_index",
    ];
    if object.keys().any(|key| !FIELDS.contains(&key.as_str())) {
        return Err(serde::de::Error::custom("unknown root heal recovery option"));
    }
    let options: HealOptions = serde_json::from_value(value).map_err(serde::de::Error::custom)?;
    if options.no_lock {
        return Err(serde::de::Error::custom("administrator root heal cannot skip namespace locking"));
    }
    Ok(options)
}

fn intent_path(task_id: &str) -> Result<String> {
    let parsed = uuid::Uuid::parse_str(task_id).map_err(|_| Error::Other("Invalid root heal recovery task id".to_string()))?;
    if parsed.to_string() != task_id {
        return Err(Error::Other("Noncanonical root heal recovery task id".to_string()));
    }
    Ok(format!("{ROOT_RECOVERY_PREFIX}{task_id}.json"))
}

fn terminal_path(task_id: &str) -> Result<String> {
    let parsed = uuid::Uuid::parse_str(task_id).map_err(|_| Error::Other("Invalid root heal terminal task id".to_string()))?;
    if parsed.to_string() != task_id {
        return Err(Error::Other("Noncanonical root heal terminal task id".to_string()));
    }
    Ok(format!("{ROOT_TERMINAL_PREFIX}{task_id}.json"))
}

fn quarantine_path(record_kind: RootHealRecordKind, task_id: &str) -> Result<String> {
    let _ = match record_kind {
        RootHealRecordKind::Intent => intent_path(task_id)?,
        RootHealRecordKind::Terminal => terminal_path(task_id)?,
    };
    let prefix = match record_kind {
        RootHealRecordKind::Intent => ROOT_QUARANTINE_INTENT_PREFIX,
        RootHealRecordKind::Terminal => ROOT_QUARANTINE_TERMINAL_PREFIX,
    };
    Ok(format!("{prefix}{task_id}.json"))
}

fn parse_quarantine_entry(entry: &str) -> Option<(RootHealRecordKind, &str)> {
    let (record_kind, suffix) = if let Some(suffix) = entry
        .strip_prefix(ROOT_QUARANTINE_INTENT_PREFIX)
        .and_then(|entry| entry.strip_suffix(".json"))
    {
        (RootHealRecordKind::Intent, suffix)
    } else {
        let suffix = entry
            .strip_prefix(ROOT_QUARANTINE_TERMINAL_PREFIX)
            .and_then(|entry| entry.strip_suffix(".json"))?;
        (RootHealRecordKind::Terminal, suffix)
    };
    Uuid::parse_str(suffix).ok().filter(|id| id.to_string() == suffix)?;
    Some((record_kind, suffix))
}

async fn read_bounded(disk: &DiskStore, path: &str) -> Result<Option<EcstoreDiskBytes>> {
    let reader = match EcstoreDiskAPI::read_file(disk.as_ref(), RUSTFS_META_BUCKET, path).await {
        Ok(reader) => reader,
        Err(DiskError::FileNotFound) => return Ok(None),
        Err(error) => return Err(Error::Disk(error)),
    };
    let mut bytes = Vec::new();
    reader
        .take(u64::try_from(root_record_read_limit(path) + 1).map_err(Error::other)?)
        .read_to_end(&mut bytes)
        .await?;
    Ok(Some(bytes.into()))
}

fn root_record_read_limit(path: &str) -> usize {
    if path.starts_with(ROOT_RECOVERY_PREFIX) {
        MAX_CLUSTER_RECOVERY_BYTES
    } else {
        MAX_ROOT_RECOVERY_BYTES
    }
}

async fn read_source(disk: &DiskStore, path: &str) -> Result<Option<RootHealSource>> {
    let Some(bytes) = read_bounded(disk, path).await? else {
        return Ok(None);
    };
    Ok(Some(RootHealSource {
        source_prefix_sha256: Sha256::digest(&bytes).to_vec(),
        source_oversized: bytes.len() > root_record_read_limit(path),
        bytes,
    }))
}

const ROOT_RECOVERY_CAS_LOCK_RETRY_BACKOFFS_MS: [u64; 10] = [10, 15, 20, 30, 40, 50, 50, 50, 50, 50];

fn is_transient_cas_lock_contention(err: &DiskError) -> bool {
    matches!(err, DiskError::Io(io_err) if io_err.kind() == std::io::ErrorKind::WouldBlock)
        && err.is_conditional_file_not_committed()
}

async fn retry_transient_cas_lock_contention<F, Fut>(mut op: F) -> std::result::Result<EcstoreConditionalFileUpdate, DiskError>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = std::result::Result<EcstoreConditionalFileUpdate, DiskError>>,
{
    let mut backoffs = ROOT_RECOVERY_CAS_LOCK_RETRY_BACKOFFS_MS.iter().copied();
    loop {
        match op().await {
            Ok(update) => return Ok(update),
            Err(err) if is_transient_cas_lock_contention(&err) => {
                let Some(delay_ms) = backoffs.next() else {
                    return Err(err);
                };
                tokio::time::sleep(Duration::from_millis(delay_ms)).await;
            }
            Err(err) => return Err(err),
        }
    }
}

pub(super) async fn compare_and_update_with_lock_retry(
    disk: &DiskStore,
    volume: &str,
    path: &str,
    expected: Option<EcstoreDiskBytes>,
    replacement: Option<EcstoreDiskBytes>,
) -> std::result::Result<EcstoreConditionalFileUpdate, DiskError> {
    retry_transient_cas_lock_contention(|| {
        EcstoreDiskAPI::compare_and_update_file(disk.as_ref(), volume, path, expected.clone(), replacement.clone())
    })
    .await
}

fn decode_quarantine(task_id: &str, record_kind: RootHealRecordKind, bytes: &[u8]) -> Result<RootHealQuarantine> {
    let marker: RootHealQuarantine = serde_json::from_slice(bytes)
        .map_err(|error| Error::Other(format!("Invalid root heal quarantine marker {task_id}: {error}")))?;
    if marker.schema != ROOT_QUARANTINE_SCHEMA
        || marker.task_id != task_id
        || marker.record_kind != record_kind
        || marker.source_prefix_sha256.len() != 32
    {
        return Err(Error::Other(format!("Unsupported or mismatched root heal quarantine marker {task_id}")));
    }
    let _ = quarantine_path(record_kind, task_id)?;
    Ok(marker)
}

fn encode_quarantine(
    task_id: &str,
    record_kind: RootHealRecordKind,
    source: &RootHealSource,
    reason: &str,
) -> Result<EcstoreDiskBytes> {
    let marker = RootHealQuarantine {
        schema: ROOT_QUARANTINE_SCHEMA,
        task_id: task_id.to_owned(),
        record_kind,
        source_prefix_len: source.bytes.len(),
        source_prefix_sha256: source.source_prefix_sha256.clone(),
        source_oversized: source.source_oversized,
        reason: reason.chars().take(256).collect(),
        quarantined_at: SystemTime::now(),
    };
    serde_json::to_vec(&marker)
        .map(EcstoreDiskBytes::from)
        .map_err(|error| Error::Serialization(format!("Serialize root heal quarantine marker: {error}")))
}

fn decode_intent(task_id: &str, bytes: &[u8]) -> Result<RootHealIntent> {
    let _ = intent_path(task_id)?;
    if bytes.len() > MAX_CLUSTER_RECOVERY_BYTES {
        return Err(Error::Other(format!("Root heal recovery record exceeds its size limit {task_id}")));
    }
    let mut intent: RootHealIntent = serde_json::from_slice(bytes)
        .map_err(|error| Error::Other(format!("Invalid root heal recovery record {task_id}: {error}")))?;
    if intent.task_id != task_id {
        return Err(Error::Other(format!("Unsupported or mismatched root heal recovery record {task_id}")));
    }
    match intent.schema {
        LEGACY_ROOT_RECOVERY_SCHEMA
            if intent.heal_type == RecoveryHealType::Cluster && intent.bucket_incarnation_id.is_none() => {}
        SCOPED_ROOT_RECOVERY_SCHEMA if intent.bucket_incarnation_id.is_none() => {}
        BUCKET_ROOT_RECOVERY_SCHEMA if intent.cluster_scope.is_none() => {}
        ROOT_RECOVERY_SCHEMA => {}
        _ => return Err(Error::Other(format!("Unsupported or mismatched root heal recovery record {task_id}"))),
    }
    if intent.heal_type == RecoveryHealType::Cluster && intent.schema != ROOT_RECOVERY_SCHEMA {
        return Err(Error::InvalidCheckpoint(
            "Legacy cluster heal has no frozen bucket generations; start a fresh task".to_string(),
        ));
    }
    match &intent.cluster_scope {
        Some(scope) if intent.schema == ROOT_RECOVERY_SCHEMA && intent.heal_type == RecoveryHealType::Cluster => {
            scope.validate()?;
        }
        Some(_) => return Err(Error::InvalidCheckpoint("Unexpected administrator cluster scope".to_string())),
        None if bytes.len() > MAX_ROOT_RECOVERY_BYTES => {
            return Err(Error::InvalidCheckpoint("Root heal recovery record exceeds its size limit".to_string()));
        }
        None => {}
    }
    if !matches!(intent.heal_type, RecoveryHealType::Bucket { .. }) && intent.bucket_incarnation_id.is_some() {
        return Err(Error::Other(format!(
            "Unexpected bucket incarnation in root heal recovery record {task_id}"
        )));
    }
    intent.heal_type.normalize_legacy_scope();
    intent.heal_type.validate()?;
    Ok(intent)
}

fn decode_terminal(task_id: &str, bytes: &[u8]) -> Result<RootHealTerminal> {
    let _ = terminal_path(task_id)?;
    if bytes.len() > MAX_ROOT_RECOVERY_BYTES {
        return Err(Error::Other(format!("Root heal terminal record exceeds its size limit {task_id}")));
    }
    let terminal: RootHealTerminal = serde_json::from_slice(bytes)
        .map_err(|error| Error::Other(format!("Invalid root heal terminal record {task_id}: {error}")))?;
    terminal.validate(task_id)?;
    Ok(terminal)
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(super) struct RootTerminalGcReport {
    pub(super) scanned: usize,
    pub(super) retained: usize,
    pub(super) pending_removed: usize,
    pub(super) terminals_removed: usize,
    pub(super) reports_removed: usize,
    pub(super) budget_exhausted: bool,
}

impl RootHealRecovery {
    #[cfg(test)]
    pub(super) fn with_disks(disks: Vec<DiskStore>) -> Self {
        Self {
            mutation: Mutex::new(()),
            retired_ids: Default::default(),
            disabled_for_tests: false,
            disks: Some(disks),
            fail_after_terminal_write: Default::default(),
        }
    }

    #[cfg(any(test, feature = "test-util", feature = "dst"))]
    pub(super) fn disabled_for_tests() -> Self {
        Self {
            mutation: Mutex::new(()),
            retired_ids: Default::default(),
            disabled_for_tests: true,
            #[cfg(test)]
            disks: None,
            #[cfg(test)]
            fail_after_terminal_write: Default::default(),
        }
    }

    fn mark_retired(&self, task_id: &str) {
        self.retired_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .insert(task_id.to_string());
    }

    pub(super) fn is_retired(&self, task_id: &str) -> bool {
        self.retired_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .contains(task_id)
    }

    async fn disks(&self) -> Result<Vec<DiskStore>> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(Vec::new());
        }
        #[cfg(test)]
        if let Some(disks) = &self.disks {
            return Ok(disks.clone());
        }
        let map = local_disk_map_read().await;
        if map.values().any(Option::is_none) {
            return Err(Error::Other("Root heal recovery owner may be on an unavailable local disk".to_string()));
        }
        let mut disks = map.values().flatten().cloned().collect::<Vec<_>>();
        disks.sort_by_key(|disk| EcstoreDiskAPI::endpoint(disk.as_ref()).to_string());
        Ok(disks)
    }

    pub(crate) async fn resume_disk(&self, task_id: &str) -> Result<Option<DiskStore>> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(None);
        }
        let _guard = self.mutation.lock().await;
        Self::find(&self.disks().await?, task_id)
            .await?
            .map(|(disk, _)| Some(disk))
            .ok_or_else(|| Error::other("Administrator heal recovery owner is missing"))
    }

    async fn find(disks: &[DiskStore], task_id: &str) -> Result<Option<(DiskStore, EcstoreDiskBytes)>> {
        let path = intent_path(task_id)?;
        let mut found = None;
        for disk in disks {
            // read_all reports FileNotFound even when the whole metadata
            // volume is absent; that is an unknown owner, not empty state.
            EcstoreDiskAPI::stat_volume(disk.as_ref(), RUSTFS_META_BUCKET).await?;
            if let Some(bytes) = read_bounded(disk, &path).await? {
                decode_intent(task_id, &bytes)?;
                if found.is_some() {
                    return Err(Error::Other(format!("Multiple root heal recovery owners for {task_id}")));
                }
                found = Some((disk.clone(), bytes));
            }
        }
        Ok(found)
    }

    async fn find_terminal(disks: &[DiskStore], task_id: &str) -> Result<Option<(DiskStore, EcstoreDiskBytes)>> {
        let path = terminal_path(task_id)?;
        let mut found = None;
        for disk in disks {
            EcstoreDiskAPI::stat_volume(disk.as_ref(), RUSTFS_META_BUCKET).await?;
            if let Some(bytes) = read_bounded(disk, &path).await? {
                decode_terminal(task_id, &bytes)?;
                if found.is_some() {
                    return Err(Error::Other(format!("Multiple root heal terminal owners for {task_id}")));
                }
                found = Some((disk.clone(), bytes));
            }
        }
        Ok(found)
    }

    async fn find_retained_terminal(
        disks: &[DiskStore],
        task_id: &str,
        now: SystemTime,
    ) -> Result<Option<(DiskStore, EcstoreDiskBytes)>> {
        let Some((disk, bytes)) = Self::find_terminal(disks, task_id).await? else {
            return Ok(None);
        };
        if decode_terminal(task_id, &bytes)?.retained_at(now) {
            return Ok(Some((disk, bytes)));
        }
        Ok(None)
    }

    async fn read_raw(disks: &[DiskStore], path: &str) -> Result<Vec<(DiskStore, RootHealSource)>> {
        let mut found = Vec::new();
        for disk in disks {
            if let Some(source) = read_source(disk, path).await? {
                found.push((disk.clone(), source));
            }
        }
        Ok(found)
    }

    async fn write_quarantine(
        owner: &DiskStore,
        task_id: &str,
        record_kind: RootHealRecordKind,
        source: &RootHealSource,
        reason: &str,
    ) -> Result<RootHealQuarantine> {
        let marker = encode_quarantine(task_id, record_kind, source, reason)?;
        let path = quarantine_path(record_kind, task_id)?;
        let result = compare_and_update_with_lock_retry(owner, RUSTFS_META_BUCKET, &path, None, Some(marker.clone())).await?;
        let marker_bytes = match result {
            EcstoreConditionalFileUpdate::Updated => marker,
            EcstoreConditionalFileUpdate::Mismatch => read_bounded(owner, &path)
                .await?
                .ok_or_else(|| Error::other(format!("Root heal quarantine marker disappeared {task_id}")))?,
            EcstoreConditionalFileUpdate::Missing => {
                return Err(Error::other(format!("Root heal quarantine owner is unavailable {task_id}")));
            }
        };
        let marker = decode_quarantine(task_id, record_kind, &marker_bytes)?;
        if !marker.matches_source(source) {
            return Err(Error::other(format!("Root heal quarantine source changed {task_id}")));
        }
        Ok(marker)
    }

    /// Index quarantine markers by record. A marker that cannot be read or
    /// decoded, or that has several owners, marks its task as conflicted
    /// instead of failing the whole inventory; such a task is never replayed.
    async fn quarantine_marker_map(
        disks: &[DiskStore],
        conflicted: &mut BTreeMap<String, String>,
    ) -> Result<HashMap<(RootHealRecordKind, String), (DiskStore, RootHealQuarantine)>> {
        let mut markers = HashMap::new();
        for disk in disks {
            let entries = match EcstoreDiskAPI::list_dir(disk.as_ref(), "", RUSTFS_META_BUCKET, "", -1).await {
                Ok(entries) => entries,
                Err(DiskError::FileNotFound) => continue,
                Err(error) => return Err(Error::Disk(error)),
            };
            for entry in entries {
                let Some((record_kind, task_id)) = parse_quarantine_entry(&entry) else {
                    continue;
                };
                let Some(bytes) = read_bounded(disk, &entry).await? else {
                    conflicted.insert(task_id.to_owned(), format!("Root heal quarantine marker disappeared {task_id}"));
                    continue;
                };
                let marker = match decode_quarantine(task_id, record_kind, &bytes) {
                    Ok(marker) => marker,
                    Err(error) => {
                        conflicted.insert(task_id.to_owned(), error.to_string());
                        continue;
                    }
                };
                let key = (record_kind, task_id.to_owned());
                if markers.insert(key, (disk.clone(), marker)).is_some() {
                    conflicted.insert(task_id.to_owned(), format!("Multiple root heal quarantine owners for {task_id}"));
                }
            }
        }
        for task_id in conflicted.keys() {
            markers.retain(|(_, marked), _| marked != task_id);
        }
        Ok(markers)
    }

    async fn inventory_locked(&self, disks: &[DiskStore], persist_quarantine: bool) -> Result<RootHealInventory> {
        let mut intent_ids = HashSet::new();
        let mut terminal_ids = HashSet::new();
        for disk in disks {
            let entries = match EcstoreDiskAPI::list_dir(disk.as_ref(), "", RUSTFS_META_BUCKET, "", -1).await {
                Ok(entries) => entries,
                Err(DiskError::FileNotFound) => continue,
                Err(error) => return Err(Error::Disk(error)),
            };
            for entry in entries {
                if let Some(task_id) = entry
                    .strip_prefix(ROOT_RECOVERY_PREFIX)
                    .and_then(|entry| entry.strip_suffix(".json"))
                {
                    let _ = intent_path(task_id)?;
                    intent_ids.insert(task_id.to_owned());
                } else if let Some(task_id) = entry
                    .strip_prefix(ROOT_TERMINAL_PREFIX)
                    .and_then(|entry| entry.strip_suffix(".json"))
                {
                    let _ = terminal_path(task_id)?;
                    terminal_ids.insert(task_id.to_owned());
                }
            }
        }

        let mut conflicted = BTreeMap::new();
        let markers = Self::quarantine_marker_map(disks, &mut conflicted).await?;
        for (record_kind, task_id) in markers.keys() {
            match record_kind {
                RootHealRecordKind::Intent => {
                    intent_ids.insert(task_id.clone());
                }
                RootHealRecordKind::Terminal => {
                    terminal_ids.insert(task_id.clone());
                }
            }
        }
        let mut inventory = RootHealInventory {
            requests: Vec::new(),
            quarantined_task_ids: markers.keys().map(|(_, task_id)| task_id.clone()).collect(),
            quarantined_reasons: markers
                .iter()
                .map(|((_, task_id), (_, marker))| (task_id.clone(), marker.reason.clone()))
                .collect(),
            conflicted,
        };
        // One record's conflict never postpones the others: it is recorded
        // with its reason, refused for admission, and retained for repair.
        for task_id in intent_ids.union(&terminal_ids) {
            if inventory.conflicted.contains_key(task_id) {
                continue;
            }
            let terminal_raw = Self::read_raw(disks, &terminal_path(task_id)?).await?;
            if terminal_raw.len() > 1 {
                inventory
                    .conflicted
                    .insert(task_id.clone(), format!("Multiple root heal terminal owners for {task_id}"));
                continue;
            }
            if let Some((owner, source)) = terminal_raw.into_iter().next() {
                if let Some(marker) = markers.get(&(RootHealRecordKind::Terminal, task_id.clone())) {
                    if EcstoreDiskAPI::endpoint(marker.0.as_ref()) != EcstoreDiskAPI::endpoint(owner.as_ref())
                        || !marker.1.matches_source(&source)
                    {
                        inventory
                            .conflicted
                            .insert(task_id.clone(), format!("Root heal quarantine source changed {task_id}"));
                        continue;
                    }
                    inventory.quarantined_reasons.insert(task_id.clone(), marker.1.reason.clone());
                    inventory.quarantined_task_ids.insert(task_id.clone());
                    continue;
                }
                match decode_terminal(task_id, &source.bytes) {
                    Ok(_) => continue,
                    Err(error) => {
                        if persist_quarantine {
                            Self::write_quarantine(&owner, task_id, RootHealRecordKind::Terminal, &source, &error.to_string())
                                .await?;
                        }
                        inventory.quarantined_reasons.insert(task_id.clone(), error.to_string());
                        inventory.quarantined_task_ids.insert(task_id.clone());
                        continue;
                    }
                }
            }
            if let Some(marker) = markers.get(&(RootHealRecordKind::Terminal, task_id.clone())) {
                inventory.conflicted.insert(
                    task_id.clone(),
                    format!(
                        "Root heal quarantine marker has no retained terminal source {} ({} bytes)",
                        task_id, marker.1.source_prefix_len
                    ),
                );
                continue;
            }

            let intent_raw = Self::read_raw(disks, &intent_path(task_id)?).await?;
            if intent_raw.len() > 1 {
                inventory
                    .conflicted
                    .insert(task_id.clone(), format!("Multiple root heal recovery owners for {task_id}"));
                continue;
            }
            let Some((owner, source)) = intent_raw.into_iter().next() else {
                if let Some(marker) = markers.get(&(RootHealRecordKind::Intent, task_id.clone())) {
                    inventory.conflicted.insert(
                        task_id.clone(),
                        format!(
                            "Root heal quarantine marker has no retained intent source {} ({} bytes)",
                            task_id, marker.1.source_prefix_len
                        ),
                    );
                }
                continue;
            };
            if let Some(marker) = markers.get(&(RootHealRecordKind::Intent, task_id.clone())) {
                if EcstoreDiskAPI::endpoint(marker.0.as_ref()) != EcstoreDiskAPI::endpoint(owner.as_ref())
                    || !marker.1.matches_source(&source)
                {
                    inventory
                        .conflicted
                        .insert(task_id.clone(), format!("Root heal quarantine source changed {task_id}"));
                    continue;
                }
                inventory.quarantined_reasons.insert(task_id.clone(), marker.1.reason.clone());
                inventory.quarantined_task_ids.insert(task_id.clone());
                continue;
            }
            match decode_intent(task_id, &source.bytes) {
                Ok(intent) => inventory.requests.push(intent.into_request()),
                Err(error) => {
                    if persist_quarantine {
                        Self::write_quarantine(&owner, task_id, RootHealRecordKind::Intent, &source, &error.to_string()).await?;
                    }
                    inventory.quarantined_reasons.insert(task_id.clone(), error.to_string());
                    inventory.quarantined_task_ids.insert(task_id.clone());
                }
            }
        }
        inventory
            .quarantined_task_ids
            .retain(|task_id| !inventory.conflicted.contains_key(task_id));
        inventory
            .requests
            .sort_by(|left, right| left.created_at.cmp(&right.created_at).then_with(|| left.id.cmp(&right.id)));
        Ok(inventory)
    }

    async fn persist_terminal_locked(
        disks: &[DiskStore],
        task_id: &str,
        terminal: RootHealTerminal,
        completed: &CompletedHealStatus,
    ) -> Result<Option<(DiskStore, EcstoreDiskBytes)>> {
        let path = terminal_path(task_id)?;
        if let Some((disk, bytes)) = Self::find_terminal(disks, task_id).await? {
            let current = decode_terminal(task_id, &bytes)?;
            // Only cancellation has a second publication: the worker may finish
            // recording its last object after cancellation retired active ownership.
            let cancelled_refinement = current.status == HealTaskStatus::Cancelled
                && terminal.status == HealTaskStatus::Cancelled
                && current.heal_type == terminal.heal_type
                && current.options == terminal.options;
            if current != terminal && !cancelled_refinement {
                return Err(Error::Other(format!("Root heal terminal record changed for {task_id}")));
            }
            write_report(&disk, task_id, &RootHealReport::from_completed(current, completed)).await?;
            return Self::find(disks, task_id).await;
        }
        let pending = Self::find(disks, task_id).await?;
        let disk = pending
            .as_ref()
            .map(|(disk, _)| disk.clone())
            .or_else(|| disks.first().cloned())
            .ok_or_else(|| Error::Other("No local disk available for root heal terminal receipt".to_string()))?;
        let bytes = serde_json::to_vec(&terminal)
            .map_err(|error| Error::Other(format!("Serialize root heal terminal receipt: {error}")))?;
        // RUSTFS_COMPAT_TODO(backlog-2519): preserve rollback fences. Remove after supported readers accept standalone reports.
        // A crash before the marker leaves the pending responsibility intact.
        write_report(&disk, task_id, &RootHealReport::from_completed(terminal, completed)).await?;
        match compare_and_update_with_lock_retry(&disk, RUSTFS_META_BUCKET, &path, None, Some(bytes.into())).await? {
            EcstoreConditionalFileUpdate::Updated => Ok(pending),
            _ => Err(Error::Other(format!("Root heal terminal record changed for {task_id}"))),
        }
    }

    pub(super) async fn persist(&self, request: &HealRequest) -> Result<()> {
        if !is_admin_heal_recovery(&request.heal_type, request.source) {
            return Ok(());
        }
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(());
        }
        let _guard = self.mutation.lock().await;
        self.retired_ids
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&request.id);
        let disks = self.disks().await?;
        let existing = Self::find(&disks, &request.id).await?;
        if request.options.no_lock {
            return Err(Error::Other("Administrator root heal cannot skip namespace locking".to_string()));
        }
        let mut intent = RootHealIntent::from_request(request)?;
        intent.heal_type.validate()?;
        let path = intent_path(&request.id)?;
        if let Some((disk, expected)) = existing {
            let previous = decode_intent(&request.id, &expected)?;
            let mut previous_options = previous.options.clone();
            previous_options.timeout = intent.options.timeout;
            if previous.heal_type != intent.heal_type
                || previous.bucket_incarnation_id != intent.bucket_incarnation_id
                || previous.created_at != intent.created_at
                || previous.priority != intent.priority
                || previous_options != intent.options
            {
                return Err(Error::InvalidCheckpoint("Root heal recovery owner changed during handoff".to_string()));
            }
            intent.cluster_scope = previous.cluster_scope;
            let bytes = intent.encode()?;
            return match compare_and_update_with_lock_retry(&disk, RUSTFS_META_BUCKET, &path, Some(expected), Some(bytes)).await?
            {
                EcstoreConditionalFileUpdate::Updated => Ok(()),
                _ => Err(Error::Other(format!("Root heal recovery record changed for {}", request.id))),
            };
        }

        let bytes = intent.encode()?;

        if disks.is_empty() {
            return Err(Error::Other("No local disk available for root heal shutdown recovery".to_string()));
        }
        let mut last_not_committed = None;
        for disk in &disks {
            match compare_and_update_with_lock_retry(disk, RUSTFS_META_BUCKET, &path, None, Some(bytes.clone())).await {
                Ok(EcstoreConditionalFileUpdate::Updated) => return Ok(()),
                Ok(_) => return Err(Error::Other(format!("Root heal recovery record changed for {}", request.id))),
                Err(error) if error.is_conditional_file_not_committed() => last_not_committed = Some(error),
                Err(error) => return Err(Error::Disk(error)),
            }
        }
        match last_not_committed {
            Some(error) => Err(Error::Disk(error)),
            None => Err(Error::Other("No local disk accepted the root heal recovery record".to_string())),
        }
    }

    pub(crate) async fn cluster_scope(&self, task: &HealTask) -> Result<Option<AdminClusterScope>> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(None);
        }
        let _guard = self.mutation.lock().await;
        let (_, bytes) = Self::find(&self.disks().await?, &task.id)
            .await?
            .ok_or_else(|| Error::InvalidCheckpoint("Administrator cluster intent is missing".to_string()))?;
        let intent = decode_intent(&task.id, &bytes)?;
        intent.validate_task(task)?;
        Ok(intent.cluster_scope)
    }

    pub(crate) async fn checkpoint_cluster_scope(&self, task: &HealTask, scope: &AdminClusterScope) -> Result<()> {
        scope.validate()?;
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(());
        }
        let _guard = self.mutation.lock().await;
        let (disk, expected) = Self::find(&self.disks().await?, &task.id)
            .await?
            .ok_or_else(|| Error::InvalidCheckpoint("Administrator cluster intent is missing".to_string()))?;
        let mut intent = decode_intent(&task.id, &expected)?;
        intent.validate_task(task)?;
        if intent.heal_type != RecoveryHealType::Cluster {
            return Err(Error::InvalidCheckpoint("Cluster scope requires a cluster task".to_string()));
        }
        if let Some(previous) = &intent.cluster_scope {
            if previous.buckets != scope.buckets
                || scope.next_bucket_index < previous.next_bucket_index
                || scope.next_bucket_index > previous.next_bucket_index.saturating_add(scope.checkpoint_interval())
            {
                return Err(Error::InvalidCheckpoint(
                    "Administrator cluster scope changed during recovery".to_string(),
                ));
            }
        } else if scope.next_bucket_index != 0 {
            return Err(Error::InvalidCheckpoint("Administrator cluster scope was not initialized".to_string()));
        }
        intent.cluster_scope = Some(scope.clone());
        let bytes = intent.encode()?;
        match compare_and_update_with_lock_retry(&disk, RUSTFS_META_BUCKET, &intent_path(&task.id)?, Some(expected), Some(bytes))
            .await?
        {
            EcstoreConditionalFileUpdate::Updated => Ok(()),
            _ => Err(Error::InvalidCheckpoint("Administrator cluster checkpoint owner changed".to_string())),
        }
    }

    pub(super) async fn remove(&self, task_id: &str, heal_type: &HealType, source: HealRequestSource) -> Result<bool> {
        if !is_admin_heal_recovery(heal_type, source) {
            return Ok(false);
        }
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(false);
        }
        self.remove_pending_by_id(task_id).await
    }

    async fn remove_pending_by_id(&self, task_id: &str) -> Result<bool> {
        let _guard = self.mutation.lock().await;
        let Some((disk, bytes)) = Self::find(&self.disks().await?, task_id).await? else {
            return Ok(false);
        };
        match compare_and_update_with_lock_retry(&disk, RUSTFS_META_BUCKET, &intent_path(task_id)?, Some(bytes), None).await? {
            EcstoreConditionalFileUpdate::Updated => {
                self.mark_retired(task_id);
                Ok(true)
            }
            _ => Err(Error::Other(format!("Root heal recovery record changed while retiring {task_id}"))),
        }
    }

    pub(super) async fn checkpoint_failed_execution(&self, task: &HealTask) -> Result<()> {
        if !is_admin_heal_recovery(&task.heal_type, task.source) {
            return Ok(());
        }
        let remaining = match task.retry_request_with_remaining_timeout().await {
            Ok(request) => request.options.timeout,
            Err(Error::TaskTimeout) => Some(Duration::ZERO),
            Err(error) => return Err(error),
        };
        let _guard = self.mutation.lock().await;
        let Some((disk, expected)) = Self::find(&self.disks().await?, &task.id).await? else {
            // A first execution that failed has no restart handoff to update.
            return Ok(());
        };
        let mut intent = decode_intent(&task.id, &expected)?;
        intent.validate_task(task)?;
        // Checkpoint consumed execution budget before retrying or handing off;
        // never refund time if an earlier checkpoint is already stricter.
        intent.options.timeout = match (intent.options.timeout, remaining) {
            (Some(previous), Some(remaining)) => Some(previous.min(remaining)),
            (previous, remaining) => previous.or(remaining),
        };
        intent.retry_attempts = intent.retry_attempts.max(task.retry_attempts);
        let bytes = intent.encode()?;
        match compare_and_update_with_lock_retry(&disk, RUSTFS_META_BUCKET, &intent_path(&task.id)?, Some(expected), Some(bytes))
            .await?
        {
            EcstoreConditionalFileUpdate::Updated => Ok(()),
            _ => Err(Error::Other(format!("Root heal recovery record changed while checkpointing {}", task.id))),
        }
    }

    pub(super) async fn cancel_pending(&self, task_id: &str) -> Result<bool> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(false);
        }
        if intent_path(task_id).is_err() {
            return Ok(false);
        }
        let _guard = self.mutation.lock().await;
        let disks = self.disks().await?;
        if Self::find_terminal(&disks, task_id).await?.is_some() {
            if let Some((disk, bytes)) = Self::find(&disks, task_id).await? {
                match compare_and_update_with_lock_retry(&disk, RUSTFS_META_BUCKET, &intent_path(task_id)?, Some(bytes), None)
                    .await?
                {
                    EcstoreConditionalFileUpdate::Updated => {}
                    _ => return Err(Error::Other(format!("Root heal recovery record changed while cancelling {task_id}"))),
                }
            }
            self.mark_retired(task_id);
            return Ok(true);
        }
        let Some((disk, bytes)) = Self::find(&disks, task_id).await? else {
            return Ok(false);
        };
        let pending = decode_intent(task_id, &bytes)?;
        let heal_type = HealType::from(pending.heal_type);
        let terminal = RootHealTerminal::cancelled(task_id, &heal_type, pending.options)?;
        let completed = terminal.clone().into_completed();
        let _ = Self::persist_terminal_locked(&disks, task_id, terminal, &completed).await?;
        match compare_and_update_with_lock_retry(&disk, RUSTFS_META_BUCKET, &intent_path(task_id)?, Some(bytes), None).await? {
            EcstoreConditionalFileUpdate::Updated => {
                self.mark_retired(task_id);
                Ok(true)
            }
            _ => Err(Error::Other(format!("Root heal recovery record changed while cancelling {task_id}"))),
        }
    }

    pub(super) async fn persist_terminal(
        &self,
        task_id: &str,
        heal_type: &HealType,
        source: HealRequestSource,
        completed: &CompletedHealStatus,
    ) -> Result<bool> {
        if !is_admin_heal_recovery(heal_type, source) || completed.heal_type != *heal_type {
            return Ok(false);
        }
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(false);
        }
        let _guard = self.mutation.lock().await;
        let disks = self.disks().await?;
        let pending =
            Self::persist_terminal_locked(&disks, task_id, RootHealTerminal::from_completed(task_id, completed)?, completed)
                .await?;
        #[cfg(test)]
        if self
            .fail_after_terminal_write
            .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            return Err(Error::Io(std::io::Error::other("injected failure after terminal report publication")));
        }
        if let Some((disk, bytes)) = pending {
            match compare_and_update_with_lock_retry(&disk, RUSTFS_META_BUCKET, &intent_path(task_id)?, Some(bytes), None).await?
            {
                EcstoreConditionalFileUpdate::Updated => {
                    if matches!(heal_type, HealType::ErasureSet { .. }) && CheckpointManager::has_checkpoint(&disk, task_id).await
                    {
                        let checkpoint = CheckpointManager::load_from_disk(disk.clone(), task_id).await?;
                        if checkpoint.get_checkpoint().await.admin.is_some_and(|admin| admin.completed) {
                            checkpoint.cleanup().await?;
                            if ResumeManager::has_resume_state(&disk, task_id).await {
                                ResumeManager::load_from_disk(disk, task_id).await?.cleanup().await?;
                            }
                        }
                    }
                }
                _ => {
                    return Err(Error::Other(format!(
                        "Root heal recovery record changed while publishing terminal {task_id}"
                    )));
                }
            }
        }
        self.mark_retired(task_id);
        Ok(true)
    }

    pub(super) async fn completed(&self, task_id: &str) -> Result<Option<CompletedHealStatus>> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(None);
        }
        if terminal_path(task_id).is_err() {
            return Ok(None);
        }
        let _guard = self.mutation.lock().await;
        let disks = self.disks().await?;
        let Some((disk, bytes)) = Self::find_retained_terminal(&disks, task_id, SystemTime::now()).await? else {
            return Ok(None);
        };
        let terminal = decode_terminal(task_id, &bytes)?;
        if let Some((report, _)) = read_report(&disk, task_id).await? {
            if *report.terminal() != terminal {
                return Err(Error::Other(format!("Root heal report does not match its terminal receipt {task_id}")));
            }
            return Ok(Some(report.into_completed()));
        }
        // Legacy receipts cannot reconstruct counters or the retained result window.
        let mut completed = terminal.into_completed();
        completed.result_items_truncated = true;
        Ok(Some(completed))
    }

    pub(super) async fn completed_matches_path(&self, heal_path: &str) -> Result<bool> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(false);
        }
        let _guard = self.mutation.lock().await;
        let disks = self.disks().await?;
        for disk in &disks {
            EcstoreDiskAPI::stat_volume(disk.as_ref(), RUSTFS_META_BUCKET).await?;
            let entries = match EcstoreDiskAPI::list_dir(disk.as_ref(), "", RUSTFS_META_BUCKET, "", -1).await {
                Ok(entries) => entries,
                Err(DiskError::FileNotFound) => continue,
                Err(error) => return Err(Error::Disk(error)),
            };
            for entry in entries {
                let Some(task_id) = entry
                    .strip_prefix(ROOT_TERMINAL_PREFIX)
                    .and_then(|entry| entry.strip_suffix(".json"))
                else {
                    continue;
                };
                let Some((_, bytes)) = Self::find_retained_terminal(&disks, task_id, SystemTime::now()).await? else {
                    continue;
                };
                let heal_type = HealType::from(decode_terminal(task_id, &bytes)?.heal_type);
                if heal_type_matches_path(&heal_type, heal_path) {
                    return Ok(true);
                }
            }
        }
        Ok(false)
    }

    pub(super) async fn gc_terminal_receipts_once(&self, now: SystemTime) -> Result<RootTerminalGcReport> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(RootTerminalGcReport::default());
        }
        let _guard = self.mutation.lock().await;
        let disks = self.disks().await?;
        let mut report = RootTerminalGcReport::default();
        let mut ids = HashSet::new();
        for disk in &disks {
            if report.scanned >= ROOT_TERMINAL_GC_SCAN_BUDGET {
                report.budget_exhausted = true;
                break;
            }
            EcstoreDiskAPI::stat_volume(disk.as_ref(), RUSTFS_META_BUCKET).await?;
            let remaining = ROOT_TERMINAL_GC_SCAN_BUDGET.saturating_sub(report.scanned);
            let count = i32::try_from(remaining).unwrap_or(i32::MAX);
            let mut entries = match EcstoreDiskAPI::list_dir(disk.as_ref(), "", RUSTFS_META_BUCKET, "", count).await {
                Ok(entries) => entries,
                Err(DiskError::FileNotFound) => continue,
                Err(error) => return Err(Error::Disk(error)),
            };
            entries.sort_unstable();
            for entry in entries {
                if report.scanned >= ROOT_TERMINAL_GC_SCAN_BUDGET {
                    report.budget_exhausted = true;
                    break;
                }
                report.scanned += 1;
                let Some(task_id) = entry
                    .strip_prefix(ROOT_TERMINAL_PREFIX)
                    .or_else(|| entry.strip_prefix(ROOT_REPORT_PREFIX))
                    .and_then(|entry| entry.strip_suffix(".json"))
                else {
                    continue;
                };
                let _ = terminal_path(task_id)?;
                ids.insert(task_id.to_string());
            }
        }

        let mut ids = ids.into_iter().collect::<Vec<_>>();
        ids.sort();
        let mut deletes = 0usize;
        for task_id in ids {
            if deletes >= ROOT_TERMINAL_GC_DELETE_BUDGET {
                report.budget_exhausted = true;
                break;
            }
            let Some((terminal_disk, terminal_bytes)) = Self::find_terminal(&disks, &task_id).await? else {
                // A crash before terminal publication, or an old-version GC,
                // can leave an uncommitted report. It never authorizes replay.
                for disk in &disks {
                    if deletes >= ROOT_TERMINAL_GC_DELETE_BUDGET {
                        report.budget_exhausted = true;
                        break;
                    }
                    if let Some((snapshot, bytes)) = read_report(disk, &task_id).await? {
                        if snapshot.terminal().retained_at(now) {
                            report.retained += 1;
                        } else {
                            remove_report(disk, &task_id, bytes).await?;
                            deletes += 1;
                            report.reports_removed += 1;
                        }
                    }
                }
                continue;
            };
            let terminal = decode_terminal(&task_id, &terminal_bytes)?;
            if terminal.retained_at(now) {
                report.retained += 1;
                continue;
            }
            if let Some((pending_disk, pending_bytes)) = Self::find(&disks, &task_id).await? {
                match compare_and_update_with_lock_retry(
                    &pending_disk,
                    RUSTFS_META_BUCKET,
                    &intent_path(&task_id)?,
                    Some(pending_bytes),
                    None,
                )
                .await?
                {
                    EcstoreConditionalFileUpdate::Updated => {
                        deletes += 1;
                        report.pending_removed += 1;
                        report.retained += 1;
                        continue;
                    }
                    _ => {
                        return Err(Error::Other(format!(
                            "Root heal recovery record changed while pruning terminal receipt {task_id}"
                        )));
                    }
                }
            }
            if let Some((snapshot, bytes)) = read_report(&terminal_disk, &task_id).await? {
                if *snapshot.terminal() != terminal {
                    return Err(Error::Other(format!("Root heal report does not match expired receipt {task_id}")));
                }
                remove_report(&terminal_disk, &task_id, bytes).await?;
                deletes += 1;
                report.reports_removed += 1;
                if deletes >= ROOT_TERMINAL_GC_DELETE_BUDGET {
                    report.retained += 1;
                    report.budget_exhausted = true;
                    break;
                }
            }
            match compare_and_update_with_lock_retry(
                &terminal_disk,
                RUSTFS_META_BUCKET,
                &terminal_path(&task_id)?,
                Some(terminal_bytes),
                None,
            )
            .await?
            {
                EcstoreConditionalFileUpdate::Updated => {
                    deletes += 1;
                    report.terminals_removed += 1;
                }
                _ => return Err(Error::Other(format!("Root heal terminal record changed while pruning {task_id}"))),
            }
        }
        Ok(report)
    }

    pub(super) async fn inventory(&self) -> Result<RootHealInventory> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return Ok(RootHealInventory::default());
        }
        let _guard = self.mutation.lock().await;
        let disks = self.disks().await?;
        for disk in &disks {
            EcstoreDiskAPI::stat_volume(disk.as_ref(), RUSTFS_META_BUCKET).await?;
        }
        self.inventory_locked(&disks, true).await
    }

    pub(super) async fn diagnostics(&self) -> Result<crate::LocalHealRecoveryDiagnostics> {
        let _guard = self.mutation.lock().await;
        let disks = self.disks().await?;
        for disk in &disks {
            EcstoreDiskAPI::stat_volume(disk.as_ref(), RUSTFS_META_BUCKET).await?;
        }
        let inventory = self.inventory_locked(&disks, false).await?;
        // Checkpoints have their own persistence locks; their read-only
        // listing must not hold up root admission or terminal publication.
        drop(_guard);
        let mut blocked = inventory.quarantined_reasons;
        blocked.extend(inventory.conflicted);
        let root_blocked = blocked
            .into_iter()
            .map(|(task_id, reason)| crate::RootHealRecoveryBlock { task_id, reason })
            .collect();
        let mut checkpoint_blocked = Vec::new();
        for disk in &disks {
            checkpoint_blocked.extend(CheckpointManager::blocked_records(disk).await?);
        }
        Ok(crate::LocalHealRecoveryDiagnostics {
            scope: "local_disks",
            definitive: true,
            reason: None,
            root_blocked,
            checkpoint_blocked,
        })
    }

    pub(super) async fn pending(&self) -> Result<Vec<HealRequest>> {
        Ok(self.inventory().await?.requests)
    }

    /// Why a durable record for `task_id` cannot run, if the inventory can be
    /// read. Status queries are best-effort: an unreadable inventory reports
    /// no issue rather than failing the query.
    pub(crate) async fn record_issue(&self, task_id: &str) -> Option<String> {
        #[cfg(any(test, feature = "test-util", feature = "dst"))]
        if self.disabled_for_tests {
            return None;
        }
        self.inventory().await.ok()?.record_issue(task_id)
    }
}

pub(super) fn is_permanent_root_recovery_error(error: &Error) -> bool {
    matches!(
        error,
        Error::Config(_)
            | Error::Serialization(_)
            | Error::InvalidCheckpoint(_)
            | Error::InvalidClientToken
            | Error::Disk(DiskError::FileCorrupt | DiskError::FileAccessDenied)
    )
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(super) struct RootReplayOutcome {
    pub(super) restored: usize,
    pub(super) deferred: usize,
}

fn scan_mode_rank(mode: rustfs_heal_contracts::heal_channel::HealScanMode) -> u8 {
    use rustfs_heal_contracts::heal_channel::HealScanMode;
    match mode {
        HealScanMode::Unknown => 0,
        HealScanMode::Normal => 1,
        HealScanMode::Deep => 2,
    }
}

fn live_admin_covers_root_request(
    live_type: &HealType,
    live_opts: &HealOptions,
    req_type: &HealType,
    req_opts: &HealOptions,
) -> bool {
    if (live_opts.dry_run && !req_opts.dry_run) || (req_opts.recursive && !live_opts.recursive) {
        return false;
    }
    if scan_mode_rank(live_opts.scan_mode) < scan_mode_rank(req_opts.scan_mode)
        || (req_opts.remove_corrupted && !live_opts.remove_corrupted)
        || (req_opts.recreate_missing && !live_opts.recreate_missing)
        || (req_opts.update_parity && !live_opts.update_parity)
    {
        return false;
    }
    // Bucket metadata removal is disabled during recursive traversal, even with remove_corrupted.
    if matches!(req_type, HealType::Cluster | HealType::Bucket { .. })
        && (req_opts.remove_corrupted && !req_opts.recursive) != (live_opts.remove_corrupted && !live_opts.recursive)
    {
        return false;
    }
    let live_scope = heal_scope_indices(live_type, live_opts);
    let req_scope = heal_scope_indices(req_type, req_opts);
    if (live_scope.0.is_some() && live_scope.0 != req_scope.0) || (live_scope.1.is_some() && live_scope.1 != req_scope.1) {
        return false;
    }
    match (live_type, req_type) {
        (HealType::Cluster, HealType::Cluster | HealType::Bucket { .. }) => true,
        (
            HealType::Cluster,
            HealType::Prefix { .. } | HealType::Object { .. } | HealType::Metadata { .. } | HealType::ECDecode { .. },
        ) => live_opts.recursive,
        (
            HealType::ErasureSet {
                buckets: live_bkts,
                set_disk_id: live_set,
            },
            HealType::ErasureSet {
                buckets: req_bkts,
                set_disk_id: req_set,
            },
        ) => {
            live_set == req_set
                && (live_bkts.is_empty() || (!req_bkts.is_empty() && req_bkts.iter().all(|b| live_bkts.contains(b))))
        }
        (HealType::Bucket { bucket: lb }, HealType::Bucket { bucket: rb }) => lb == rb,
        (
            HealType::Bucket { bucket: lb },
            HealType::Prefix { bucket: rb, .. }
            | HealType::Object { bucket: rb, .. }
            | HealType::Metadata { bucket: rb, .. }
            | HealType::ECDecode { bucket: rb, .. },
        ) => live_opts.recursive && lb == rb,
        (HealType::Prefix { bucket: lb, prefix: lp }, HealType::Prefix { bucket: rb, prefix: rp }) => {
            lb == rb
                && if live_opts.recursive {
                    rp.starts_with(lp.as_str())
                } else {
                    lp == rp
                }
        }
        (
            HealType::Prefix { bucket: lb, prefix: lp },
            HealType::Object {
                bucket: rb, object: ro, ..
            }
            | HealType::Metadata { bucket: rb, object: ro }
            | HealType::ECDecode {
                bucket: rb, object: ro, ..
            },
        ) => {
            lb == rb
                && ro
                    .strip_prefix(lp.as_str())
                    .is_some_and(|rest| live_opts.recursive || !rest.contains('/'))
        }
        (
            HealType::Object {
                bucket: lb,
                object: lo,
                version_id: lv,
            },
            HealType::Object {
                bucket: rb,
                object: ro,
                version_id: rv,
            },
        ) => lb == rb && lo == ro && (lv.is_none() || lv == rv),
        _ => live_type == req_type && live_scope == req_scope,
    }
}

pub(super) async fn replay_root_heals_with_handles(
    root_recovery: &RootHealRecovery,
    storage: &Arc<dyn HealStorageAPI>,
    active_heals: &Mutex<HashMap<String, Arc<HealTask>>>,
    heal_queue: &Mutex<PriorityHealQueue>,
    retrying_heals: &Mutex<HashMap<String, RetryingHeal>>,
    completed_heals: &Mutex<HashMap<String, Arc<CompletedHealStatus>>>,
    admin_gate: Option<(&Mutex<()>, &CancellationToken)>,
) -> Result<RootReplayOutcome> {
    // Phase 1 (lock-free I/O): decode durable records and validate bucket
    // incarnations WITHOUT holding `admin_start_shutdown` or runtime state locks,
    // so concurrent admin heals and `HealManager::stop()` never block on disk I/O.
    let inventory = root_recovery.inventory().await?;
    for (task_id, reason) in &inventory.conflicted {
        warn!(
            target: "rustfs::heal::manager",
            event = EVENT_HEAL_MANAGER_STATE,
            component = LOG_COMPONENT_HEAL,
            subsystem = LOG_SUBSYSTEM_MANAGER,
            task_id,
            result = "conflicting_record_skipped",
            reason,
            "Root heal recovery record skipped; operator repair required"
        );
    }
    let pending = inventory.requests;
    let mut requests = Vec::with_capacity(pending.len());
    for request in pending {
        if let HealType::Bucket { bucket } = &request.heal_type {
            match storage
                .validate_bucket_incarnation(bucket, request.bucket_incarnation_id)
                .await
            {
                Ok(()) => {}
                Err(error @ Error::StaleBucketIncarnation { .. }) => {
                    let mut terminal = RootHealTerminal::cancelled(&request.id, &request.heal_type, request.options.clone())?;
                    terminal.status = HealTaskStatus::Failed {
                        error: error.to_string(),
                    };
                    root_recovery
                        .persist_terminal(&request.id, &request.heal_type, request.source, &terminal.into_completed())
                        .await?;
                    continue;
                }
                Err(Error::Storage(EcstoreError::BucketNotFound(_) | EcstoreError::VolumeNotFound))
                | Err(Error::Disk(DiskError::VolumeNotFound)) => {
                    continue;
                }
                Err(error) => return Err(error),
            }
        }
        requests.push(request);
    }

    // Phase 2 (microsecond in-memory commit): acquire `admin_start_shutdown`
    // only across the in-memory duplicate/overlap checks and queue insertion.
    let mut superseded_ids = Vec::new();
    let outcome = {
        let _admin_guard = match admin_gate {
            Some((gate, cancel)) => {
                let guard = gate.lock().await;
                if cancel.is_cancelled() {
                    return Ok(RootReplayOutcome::default());
                }
                Some(guard)
            }
            None => None,
        };
        let active = active_heals.lock().await;
        let mut queue = heal_queue.lock().await;
        let retrying = retrying_heals.lock().await;
        let completed = completed_heals.lock().await;

        // Snapshot pre-existing live Admin heals BEFORE admitting recovered pre-boot
        // records so pre-boot tasks never self-suppress each other (`@overtrue` P1 #5b).
        let live_admin_heals: Vec<(HealType, HealOptions)> = if admin_gate.is_some() {
            active
                .values()
                .filter(|task| task.source == HealRequestSource::Admin)
                .map(|task| (task.heal_type.clone(), task.options.clone()))
                .chain(
                    queue
                        .requests()
                        .chain(retrying.values().map(|r| &r.request))
                        .filter(|req| req.source == HealRequestSource::Admin)
                        .map(|req| (req.heal_type.clone(), req.options.clone())),
                )
                .collect()
        } else {
            Vec::new()
        };

        let mut restored = 0usize;
        let mut deferred = 0usize;
        for mut request in requests {
            request.force_start = true;
            // Reject any pre-boot task that completed or was cancelled during unlocked Phase 1.
            if root_recovery.is_retired(&request.id) || completed.contains_key(&request.id) {
                continue;
            }
            let existing = active
                .get(&request.id)
                .map(|task| request_matches_task(&request, task))
                .or_else(|| {
                    queue
                        .requests()
                        .find(|queued| queued.id == request.id)
                        .map(|queued| request_matches_request(&request, queued))
                })
                .or_else(|| {
                    retrying
                        .get(&request.id)
                        .map(|retrying| request_matches_request(&request, &retrying.request))
                });
            match existing {
                Some(true) => continue,
                Some(false) => {
                    if admin_gate.is_some() {
                        warn!(
                            target: "rustfs::heal::manager",
                            event = EVENT_HEAL_MANAGER_STATE,
                            component = LOG_COMPONENT_HEAL,
                            subsystem = LOG_SUBSYSTEM_MANAGER,
                            task_id = %request.id,
                            result = "conflicting_live_task_skipped",
                            "Skipping delayed root heal recovery task due to conflicting live task id"
                        );
                        continue;
                    }
                    return Err(Error::Other(format!("Conflicting root heal recovery task {}", request.id)));
                }
                None => {}
            }

            if admin_gate.is_some() {
                let covered_by_live_admin = live_admin_heals.iter().any(|(live_type, live_opts)| {
                    live_admin_covers_root_request(live_type, live_opts, &request.heal_type, &request.options)
                });
                if covered_by_live_admin {
                    info!(
                        target: "rustfs::heal::manager",
                        event = EVENT_HEAL_MANAGER_STATE,
                        component = LOG_COMPONENT_HEAL,
                        subsystem = LOG_SUBSYSTEM_MANAGER,
                        task_id = %request.id,
                        result = "superseded_by_live_admin_heal",
                        "Delayed root heal recovery task superseded by covering live admin heal"
                    );
                    superseded_ids.push(request.id);
                    continue;
                }
                let partially_overlapped = live_admin_heals.iter().any(|(live_type, live_opts)| {
                    heal_scopes_overlap(&request.heal_type, &request.options, live_type, live_opts) != OverlapVerdict::Disjoint
                });
                if partially_overlapped {
                    // A narrow (`Object`) or `dry_run` live Admin heal overlaps this
                    // broader durable root heal without covering it. Retain the on-disk
                    // record and defer admission until the narrow live task finishes.
                    deferred += 1;
                    continue;
                }
            }
            queue.push(request);
            restored += 1;
        }
        publish_heal_queue_length(&queue);
        RootReplayOutcome { restored, deferred }
    };

    // Retire superseded on-disk pending records outside `admin_start_shutdown`.
    for task_id in superseded_ids {
        root_recovery.cancel_pending(&task_id).await?;
    }

    Ok(outcome)
}

impl HealManager {
    pub(super) async fn replay_root_heals(&self) -> Result<()> {
        replay_root_heals_with_handles(
            &self.root_recovery,
            &self.storage,
            &self.active_heals,
            &self.heal_queue,
            &self.retrying_heals,
            &self.completed_heals,
            None,
        )
        .await
        .map(|_| ())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn retry_transient_cas_lock_contention_does_not_retry_non_would_block_or_unmarked_errors() {
        use std::sync::atomic::AtomicUsize;

        let fatal_attempts = AtomicUsize::new(0);
        let fatal_err = retry_transient_cas_lock_contention(|| {
            fatal_attempts.fetch_add(1, Ordering::AcqRel);
            async { Err(DiskError::FileCorrupt) }
        })
        .await
        .expect_err("non-WouldBlock error must fail immediately");
        assert_eq!(fatal_err, DiskError::FileCorrupt);
        assert_eq!(fatal_attempts.load(Ordering::Acquire), 1);

        let unmarked_attempts = AtomicUsize::new(0);
        let unmarked_err = retry_transient_cas_lock_contention(|| {
            unmarked_attempts.fetch_add(1, Ordering::AcqRel);
            async { Err(DiskError::Io(std::io::Error::from(std::io::ErrorKind::WouldBlock))) }
        })
        .await
        .expect_err("unmarked WouldBlock must fail closed without retrying");
        assert!(matches!(
            &unmarked_err,
            DiskError::Io(io_err) if io_err.kind() == std::io::ErrorKind::WouldBlock
        ));
        assert!(!unmarked_err.is_conditional_file_not_committed());
        assert_eq!(unmarked_attempts.load(Ordering::Acquire), 1);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn compare_and_update_with_lock_retry_succeeds_after_transient_would_block() {
        use std::sync::atomic::AtomicUsize;

        let temp = tempfile::TempDir::new().expect("temporary CAS retry disk");
        let endpoint = Endpoint::try_from(temp.path().to_string_lossy().as_ref()).expect("disk endpoint");
        let disk = crate::heal::new_disk(
            &endpoint,
            &crate::heal::DiskOption {
                cleanup: false,
                health_check: false,
            },
        )
        .await
        .expect("local disk");
        match EcstoreDiskAPI::make_volume(disk.as_ref(), RUSTFS_META_BUCKET).await {
            Ok(()) | Err(DiskError::VolumeExists) => {}
            Err(error) => panic!("metadata volume setup failed: {error}"),
        }

        // Capture a genuine LocalDisk conditional_file_not_committed(WouldBlock) error
        // produced when `.rustfs-cas.lock` is held.
        let lock_path = temp.path().join(RUSTFS_META_BUCKET).join(".rustfs-cas.lock");
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .expect("open CAS lock file");
        lock_file.lock().expect("acquire exclusive CAS lock");
        let contended_err = EcstoreDiskAPI::compare_and_update_file(
            disk.as_ref(),
            RUSTFS_META_BUCKET,
            "cas-probe.json",
            None,
            Some(EcstoreDiskBytes::from_static(b"probe")),
        )
        .await
        .expect_err("contended CAS must return WouldBlock");
        assert!(
            is_transient_cas_lock_contention(&contended_err),
            "expected conditional_file_not_committed(WouldBlock), got {contended_err:?}"
        );
        drop(lock_file);

        // Succeeds when the first 2 attempts return conditional_file_not_committed(WouldBlock).
        let retry_attempts = AtomicUsize::new(0);
        let retry_result = retry_transient_cas_lock_contention(|| {
            let attempt = retry_attempts.fetch_add(1, Ordering::AcqRel);
            let err = contended_err.clone();
            async move {
                if attempt < 2 {
                    Err(err)
                } else {
                    Ok(EcstoreConditionalFileUpdate::Updated)
                }
            }
        })
        .await;
        assert_eq!(retry_result.expect("3rd attempt must succeed"), EcstoreConditionalFileUpdate::Updated);
        assert_eq!(retry_attempts.load(Ordering::Acquire), 3);

        // End-to-end against a real transiently-locked `.rustfs-cas.lock` on LocalDisk.
        let lock_file = std::fs::OpenOptions::new()
            .create(true)
            .truncate(false)
            .read(true)
            .write(true)
            .open(&lock_path)
            .expect("reopen CAS lock file");
        lock_file.lock().expect("re-acquire exclusive CAS lock");
        let releaser = std::thread::spawn(move || {
            std::thread::sleep(Duration::from_millis(35));
            drop(lock_file);
        });
        let outcome = compare_and_update_with_lock_retry(
            &disk,
            RUSTFS_META_BUCKET,
            "cas-retry-e2e.json",
            None,
            Some(EcstoreDiskBytes::from_static(b"committed")),
        )
        .await
        .expect("transient CAS contention must recover via bounded retry");
        releaser.join().expect("lock releaser thread should finish");
        assert_eq!(outcome, EcstoreConditionalFileUpdate::Updated);
        assert_eq!(
            EcstoreDiskAPI::read_all(disk.as_ref(), RUSTFS_META_BUCKET, "cas-retry-e2e.json")
                .await
                .expect("committed CAS file should be readable"),
            EcstoreDiskBytes::from_static(b"committed")
        );
    }

    #[test]
    fn live_admin_heal_must_perform_the_requested_work() {
        let shallow = HealOptions::default();
        let recursive = HealOptions {
            recursive: true,
            ..Default::default()
        };
        let bucket = HealType::Bucket { bucket: "bucket".into() };
        let set = HealType::ErasureSet {
            buckets: Vec::new(),
            set_disk_id: "pool_0_set_0".into(),
        };
        for scope in [&HealType::Cluster, &bucket, &set] {
            assert!(!live_admin_covers_root_request(scope, &shallow, scope, &recursive));
            assert!(live_admin_covers_root_request(scope, &recursive, scope, &recursive));
        }
        assert!(!live_admin_covers_root_request(&HealType::Cluster, &recursive, &set, &shallow));
        let remove = HealOptions {
            remove_corrupted: true,
            ..Default::default()
        };
        let sweep = HealOptions {
            recursive: true,
            ..remove
        };
        for live in [&HealType::Cluster, &bucket] {
            assert!(!live_admin_covers_root_request(live, &sweep, &bucket, &remove));
            assert!(!live_admin_covers_root_request(live, &remove, &bucket, &shallow));
            assert!(live_admin_covers_root_request(live, &remove, &bucket, &remove));
            for request in [
                HealType::Prefix {
                    bucket: "bucket".into(),
                    prefix: "p/".into(),
                },
                HealType::Object {
                    bucket: "bucket".into(),
                    object: "o".into(),
                    version_id: None,
                },
                HealType::Metadata {
                    bucket: "bucket".into(),
                    object: "o".into(),
                },
                HealType::ECDecode {
                    bucket: "bucket".into(),
                    object: "o".into(),
                    version_id: None,
                },
            ] {
                assert!(!live_admin_covers_root_request(live, &shallow, &request, &shallow));
                assert!(live_admin_covers_root_request(live, &recursive, &request, &shallow));
            }
        }
    }
}
