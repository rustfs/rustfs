// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Only the ten backup members are restorable. Build new rows from the
//! archive, never from the destination's live credentials or unrelated files.
use super::super::bucket_meta::{
    ImportedProtection, apply_imported_bucket_config, imported_configs_to_persist, prepare_imported_config, read_import_archive,
    validate_imported_protection,
};
use super::*;
use crate::admin::storage_api::bucket::{
    metadata::{BUCKET_POLICY_CONFIG, BUCKET_QUOTA_CONFIG_FILE, BUCKET_TARGETS_FILE},
    quota::{BucketQuota, QUOTA_RESERVATION_PROTOCOL_V2},
    target::BucketTargets,
    utils::deserialize,
};
use rustfs_config::{MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE, MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE};
use rustfs_gateway_types::persistence::PersistedObjectLockConfiguration;
use rustfs_policy::policy::{BucketPolicy, Validator as _};
use rustfs_s3_types::s3_error;
use std::collections::{HashMap, HashSet};

fn invalid() -> S3Error {
    s3_error!(InvalidRequest, "invalid bucket metadata archive")
}

fn targets(bucket: &str, bytes: &[u8]) -> S3Result<Vec<u8>> {
    let mut config: BucketTargets = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    for target in &mut config.targets {
        if (!target.source_bucket.is_empty() && target.source_bucket != bucket)
            || target
                .credentials
                .as_ref()
                .is_some_and(|creds| !creds.secret_key.is_empty() || creds.effective_session_token().is_some())
        {
            return Err(invalid());
        }
        // The source cluster's repair authority is not a local peer binding.
        target.replica_repair_endpoint = None;
    }
    serde_json::to_vec(&config.redacted_credentials()).map_err(|_| invalid())
}

pub(super) struct Backup {
    pub(super) metadata: BucketMetadata,
    protection: ImportedProtection,
}

pub(super) struct Changes {
    pub(super) files: Vec<(&'static str, Vec<u8>)>,
    /// The items for the other sites, each with the file it describes. Their time is that of the archive, see [`Changes::stamped`].
    pub(super) hooks: Vec<(&'static str, SRBucketMeta)>,
    pub(super) versioning: bool,
    pub(super) lock: Option<PersistedObjectLockConfiguration>,
    pub(super) quota: Option<BucketQuota>,
}

impl Backup {
    pub(super) fn decode(body: &[u8]) -> S3Result<Vec<Self>> {
        let files = read_import_archive(
            body,
            MAX_BUCKET_METADATA_IMPORT_MEMBER_SIZE,
            MAX_BUCKET_METADATA_IMPORT_EXPANDED_SIZE,
            Some(MAX_BUCKETS),
        )
        .map_err(|_| invalid())?;
        let mut seen = HashSet::new();
        let mut protections: HashMap<String, ImportedProtection> = HashMap::new();
        let mut rows = HashMap::new();
        let now = OffsetDateTime::now_utc();
        for (path, bytes) in files {
            if bytes.is_empty() || !seen.insert(path.clone()) {
                return Err(invalid());
            }
            let (bucket, file) = path.split_once('/').ok_or_else(invalid)?;
            if !valid_bucket(bucket) {
                return Err(invalid());
            }
            let protection = protections.entry(bucket.to_owned()).or_default();
            protection.record(file, &bytes).map_err(|_| invalid())?;
            let row = rows.entry(bucket.to_owned()).or_insert_with(|| BucketMetadata::new(bucket));
            match file {
                BUCKET_POLICY_CONFIG => {
                    let policy: BucketPolicy = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                    if policy.version.is_empty() || policy.is_valid().is_err() {
                        return Err(invalid());
                    }
                    row.policy_config_json = serde_json::to_vec(&policy).map_err(|_| invalid())?;
                    row.policy_config_updated_at = now;
                }
                BUCKET_QUOTA_CONFIG_FILE => {
                    let quota: BucketQuota = serde_json::from_slice(&bytes).map_err(|_| invalid())?;
                    if quota.has_unsupported_reservation_protocol() {
                        return Err(invalid());
                    }
                    // Do not copy a source cluster's internal quota commit marker.
                    row.quota_config_json = serde_json::to_vec(&quota).map_err(|_| invalid())?;
                    row.quota_config_updated_at = now;
                }
                BUCKET_TARGETS_FILE => {
                    row.bucket_targets_config_json = targets(bucket, &bytes)?;
                    row.bucket_targets_config_updated_at = now;
                }
                _ => {
                    if !apply_imported_bucket_config(&mut rows, bucket, file, bytes, now).map_err(|_| invalid())? {
                        return Err(invalid());
                    }
                }
            }
            if rows.len() > MAX_BUCKETS {
                return Err(invalid());
            }
        }
        if rows.is_empty() {
            return Err(invalid());
        }
        let mut result = Vec::with_capacity(rows.len());
        for (bucket, metadata) in rows {
            result.push(Self {
                metadata,
                protection: protections.remove(&bucket).ok_or_else(invalid)?,
            });
        }
        result.sort_unstable_by(|a, b| a.metadata.name.cmp(&b.metadata.name));
        Ok(result)
    }

    pub(super) fn changes(&self, current: Option<&BucketMetadata>) -> S3Result<Changes> {
        let bucket = &self.metadata.name;
        let mut row = current.cloned().unwrap_or_else(|| BucketMetadata::new(bucket));
        if !row.versioning_config_xml.is_empty() {
            row.versioning_config = Some(deserialize(&row.versioning_config_xml).map_err(|_| invalid())?);
        }
        validate_imported_protection(&row, self.protection.object_lock, self.protection.versioning.as_ref())?;
        let versioning = self.protection.versioning.as_ref().and_then(|v| v.status.as_deref()) == Some("Enabled");
        let lock = self
            .protection
            .object_lock
            .then(|| deserialize(&self.metadata.object_lock_config_xml))
            .transpose()
            .map_err(|_| invalid())?;
        let quota: Option<BucketQuota> = (!self.metadata.quota_config_json.is_empty())
            .then(|| serde_json::from_slice(&self.metadata.quota_config_json))
            .transpose()
            .map_err(|_| invalid())?;
        if let Some(next) = &quota
            && row
                .quota_config
                .as_ref()
                .is_some_and(|q| q.reservation_protocol == Some(QUOTA_RESERVATION_PROTOCOL_V2))
            && next.reservation_protocol != Some(QUOTA_RESERVATION_PROTOCOL_V2)
        {
            return Err(invalid());
        }
        let mut files = imported_configs_to_persist(&self.metadata);
        let mut hooks = Vec::new();
        for (file, data) in &mut files {
            if let Some(hook) = prepare_imported_config(bucket, &self.metadata, file, data).map_err(|_| invalid())? {
                hooks.push((*file, hook));
            }
            // Exercise exactly the persisted validators, including S3 tag and
            // replication shape checks, before admitting any bucket.
            row.update_config(file, data.clone()).map_err(|_| invalid())?;
        }
        Ok(Changes {
            files,
            hooks,
            versioning,
            lock,
            quota,
        })
    }
}
