// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Reserve an ARN before the metadata CAS. A retry can resume only from the same
//! inputs, or return the matching committed target. The record holds no credentials.

use super::super::find_target;
use super::{
    Arc, BucketMetadata, BucketTarget, ECStore, Input, S3Result, StorageError, Uuid, WriteCommitGuard, settings_etag_mismatch,
    valid_id,
};
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, write_operation_record};
use crate::admin::handlers::upload_v5::request_id_reused;
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use rustfs_s3_types::s3_error;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use zeroize::Zeroizing;

pub(super) struct Attempt {
    pub(super) path: String,
    binding: [u8; 32],
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    version: u8,
    binding: [u8; 32],
    incarnation: Uuid,
    before: [u8; 32],
    pub(super) arn: String,
    selected: [u8; 32],
}

fn digest(value: &impl Serialize) -> S3Result<[u8; 32]> {
    let bytes = Zeroizing::new(serde_json::to_vec(value).map_err(|_| s3_error!(ServiceUnavailable))?);
    Ok(Sha256::digest(bytes.as_slice()).into())
}

fn revision(row: &BucketMetadata) -> [u8; 32] {
    let mut hash = Sha256::new();
    hash.update(row.bucket_targets_config_updated_at.unix_timestamp_nanos().to_be_bytes());
    hash.update(row.replication_config_updated_at.unix_timestamp_nanos().to_be_bytes());
    for bytes in [
        &row.bucket_targets_config_json,
        &row.bucket_targets_config_meta_json,
        &row.replication_config_xml,
    ] {
        hash.update((bytes.len() as u64).to_be_bytes());
        hash.update(bytes);
    }
    hash.finalize().into()
}

impl Record {
    pub(super) fn replay<'a>(&self, row: &'a BucketMetadata) -> S3Result<Option<&'a BucketTarget>> {
        if row.bucket_incarnation_id != self.incarnation {
            return Err(request_id_reused());
        }
        if self.before == revision(row) {
            return Ok(None);
        }
        let targets = &row.bucket_target_config.as_ref().ok_or_else(settings_etag_mismatch)?.targets;
        let index = find_target(targets, &self.arn).map_err(|_| settings_etag_mismatch())?;
        let item = &targets[index];
        if digest(item)? != self.selected {
            return Err(settings_etag_mismatch());
        }
        Ok(Some(item))
    }
}

impl Attempt {
    pub(super) fn new(
        deployment: Uuid,
        caller: &[u8; 32],
        id: Uuid,
        updating: bool,
        bucket: &str,
        input: &Input,
    ) -> S3Result<Self> {
        if deployment.is_nil() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let method = if updating { "update" } else { "create" };
        let path = format!(
            "admin-v5/operations/replication-targets/{deployment}/{method}/{}/{id}.json",
            faster_hex::hex_string(caller)
        );
        let binding = digest(&(&path, bucket, input))?;
        Ok(Self { path, binding })
    }

    pub(super) async fn lookup(&self, store: &Arc<ECStore>, row: &BucketMetadata) -> S3Result<Option<Record>> {
        let (bytes, _) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path,
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        {
            Ok(result) => result,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(s3_error!(ServiceUnavailable)),
        };
        let record: Record = serde_json::from_slice(&bytes).map_err(|_| s3_error!(ServiceUnavailable))?;
        if record.version != 1 || !valid_id(&record.arn) || record.incarnation.is_nil() {
            return Err(s3_error!(ServiceUnavailable));
        }
        if record.binding != self.binding || record.incarnation != row.bucket_incarnation_id {
            return Err(request_id_reused());
        }
        Ok(Some(record))
    }

    pub(super) async fn admit(
        &self,
        store: &Arc<ECStore>,
        row: &BucketMetadata,
        candidate: &BucketTarget,
        prior: Option<&Record>,
        guard: &WriteCommitGuard,
    ) -> S3Result<()> {
        if guard.is_lock_lost() {
            return Err(s3_error!(ServiceUnavailable));
        }
        let record = Record {
            version: 1,
            binding: self.binding,
            incarnation: row.bucket_incarnation_id,
            before: revision(row),
            arn: candidate.arn.clone(),
            selected: digest(candidate)?,
        };
        if let Some(previous) = prior {
            return if previous == &record {
                Ok(())
            } else {
                Err(settings_etag_mismatch())
            };
        }
        let condition = HTTPPreconditions {
            if_none_match: Some("*".into()),
            ..Default::default()
        };
        write_operation_record(store.clone(), &self.path, &record, condition)
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        if self.lookup(store, row).await?.as_ref() != Some(&record) {
            return Err(s3_error!(ServiceUnavailable));
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::super::{BucketTargetType, BucketTargets, Credentials};
    use super::*;
    use serde_json::json;

    #[test]
    fn admission_pins_the_selected_arn_input_and_bucket_without_storing_secrets() {
        let mut row = BucketMetadata::new("source");
        row.bucket_incarnation_id = Uuid::new_v4();
        let cluster = Uuid::new_v4();
        let id = Uuid::new_v4();
        let secret = Uuid::new_v4().to_string();
        let make = |value: &str| {
            let input: Input = serde_json::from_value(json!({"credentials":{"accessKey":"example","secretKey":value},
                "source":{"provider":"S3","endpoint":"https://replica.example","bucket":"destination"}}))
            .unwrap();
            Attempt::new(cluster, &[1; 32], id, false, "source", &input).unwrap()
        };
        let first = make(&secret);
        let changed = make("changed");
        assert_eq!(first.path, changed.path);
        assert_ne!(first.binding, changed.binding);
        let candidate = BucketTarget {
            arn: "arn:rustfs:replication::remote:destination".to_owned(),
            target_type: BucketTargetType::ReplicationService,
            credentials: Some(Credentials {
                access_key: "example".to_owned(),
                secret_key: secret.clone(),
                ..Default::default()
            }),
            ..Default::default()
        };
        let record = Record {
            version: 1,
            binding: first.binding,
            incarnation: row.bucket_incarnation_id,
            before: revision(&row),
            arn: candidate.arn.clone(),
            selected: digest(&candidate).unwrap(),
        };
        assert!(!serde_json::to_string(&record).unwrap().contains(&secret));
        assert!(record.replay(&row).unwrap().is_none());
        row.replication_config_xml = b"changed".to_vec();
        assert!(record.replay(&row).is_err());
        row.bucket_target_config = Some(BucketTargets {
            targets: vec![candidate],
        });
        row.bucket_targets_config_json = serde_json::to_vec(row.bucket_target_config.as_ref().unwrap()).unwrap();
        assert_eq!(record.replay(&row).unwrap().unwrap().arn, record.arn);
        row.bucket_target_config.as_mut().unwrap().targets[0].replication_sync = true;
        assert!(record.replay(&row).is_err());
        row.bucket_target_config.as_mut().unwrap().targets[0].replication_sync = false;
        row.bucket_incarnation_id = Uuid::new_v4();
        assert!(record.replay(&row).is_err());
    }
}
