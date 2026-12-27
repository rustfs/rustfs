// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A request ID names one method and caller in a deployment. Persist the
//! selected job before publishing it. A completed retry only reads that job.

use super::*;
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, write_operation_record};
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_object::WriteCommitGuard,
};
use rustfs_s3_types::s3_error;

fn digest(value: &impl Serialize) -> S3Result<[u8; 32]> {
    let bytes = serde_json::to_vec(value).map_err(|_| unavailable())?;
    Ok(Sha256::digest(bytes).into())
}

impl Change {
    pub(super) fn path(&self, deployment: Uuid, caller: &[u8; 32], request: Uuid) -> S3Result<String> {
        if deployment.is_nil() {
            return Err(unavailable());
        }
        let method = match self {
            Self::Create { .. } => "create",
            Self::Control { action, .. } => match action {
                service::JobControl::Pause => "pause",
                service::JobControl::Resume => "resume",
                service::JobControl::Cancel => "cancel",
            },
        };
        Ok(format!(
            "admin-v5/operations/integrity/{deployment}/{method}/{}/{request}.json",
            faster_hex::hex_string(caller)
        ))
    }
}

#[derive(Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
struct Record {
    version: u8,
    binding: [u8; 32],
    job: Uuid,
    selection: Option<[u8; 32]>,
    completed: bool,
}

async fn read(store: &Arc<ECStore>, path: &str) -> S3Result<Option<(Record, String)>> {
    let (bytes, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
        store.clone(),
        path,
        &StorageObjectOptions::default(),
        MAX_RECORD_BYTES,
    )
    .await
    {
        Ok(value) => value,
        Err(StorageError::ConfigNotFound) => return Ok(None),
        Err(_) => return Err(unavailable()),
    };
    let record: Record = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
    if record.version != 1 || record.job.is_nil() {
        return Err(unavailable());
    }
    let revision = info.etag.filter(|value| !value.is_empty()).ok_or_else(unavailable)?;
    Ok(Some((record, revision)))
}

pub(super) struct Claim<'a> {
    path: &'a str,
    guard: &'a WriteCommitGuard,
    incarnation: Uuid,
    record: Record,
    revision: Option<String>,
}

impl<'a> Claim<'a> {
    pub(super) async fn lookup(
        store: &Arc<ECStore>,
        path: &'a str,
        change: &Change,
        bucket: &str,
        guard: &'a WriteCommitGuard,
    ) -> S3Result<Self> {
        let incarnation = store
            .bucket_incarnation_id_from_disk(bucket)
            .await
            .map_err(|error| match error {
                StorageError::BucketNotFound(_) => s3_error!(NoSuchBucket),
                _ => unavailable(),
            })?;
        let prior = read(store, path).await?;
        let job = match change {
            Change::Create { .. } => prior.as_ref().map_or_else(Uuid::new_v4, |(record, _)| record.job),
            Change::Control { id, .. } => *id,
        };
        let binding = digest(&(path, bucket, incarnation, change, job))?;
        let (record, revision) = if let Some((prior, revision)) = prior {
            if prior.binding != binding || prior.job != job {
                return Err(request_id_reused());
            }
            if prior.selection.is_some() != matches!(change, Change::Create { .. }) {
                return Err(unavailable());
            }
            (prior, Some(revision))
        } else {
            (
                Record {
                    version: 1,
                    binding,
                    job,
                    selection: None,
                    completed: false,
                },
                None,
            )
        };
        Ok(Self {
            path,
            guard,
            incarnation,
            record,
            revision,
        })
    }

    pub(super) fn id(&self) -> Uuid {
        self.record.job
    }

    pub(super) async fn replay(&self, store: &Arc<ECStore>, bucket: &str) -> S3Result<Option<service::Job>> {
        if self.revision.is_none() || (!self.record.completed && self.record.selection.is_none()) {
            return Ok(None);
        }
        match service::get_job(store.clone(), bucket, self.id()).await {
            Ok(job) if job.bucket_incarnation == self.incarnation => Ok(Some(job)),
            Ok(_) => Err(request_id_reused()),
            Err(service::IntegrityError::NotFound) if !self.record.completed => Ok(None),
            Err(error) => Err(map_error(error)),
        }
    }

    pub(super) async fn admit(&mut self, store: &Arc<ECStore>, pending: &Pending) -> S3Result<()> {
        let (job, selection) = match pending {
            Pending::Create(plan) => (plan.snapshot(), Some(digest(plan.snapshot())?)),
            Pending::Control(job, _) => (job, None),
        };
        if job.bucket_incarnation != self.incarnation || job.id != self.id() {
            return Err(request_id_reused());
        }
        if self.revision.is_some() {
            // An interrupted create may be recovered only with the very same
            // versions and fingerprints. A control still has its original CAS.
            if self.record.selection != selection {
                return Err(etag_mismatch());
            }
        } else {
            self.record.selection = selection;
            self.write(
                store,
                HTTPPreconditions {
                    if_none_match: Some("*".into()),
                    ..Default::default()
                },
            )
            .await?;
            let (record, revision) = read(store, self.path).await?.ok_or_else(unavailable)?;
            if record != self.record {
                return Err(unavailable());
            }
            self.revision = Some(revision);
        }
        if self.guard.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(())
    }

    pub(super) async fn finish(mut self, store: &Arc<ECStore>) -> S3Result<()> {
        let revision = self.revision.take().ok_or_else(unavailable)?;
        self.record.completed = true;
        self.write(
            store,
            HTTPPreconditions {
                if_match: Some(revision),
                ..Default::default()
            },
        )
        .await
    }

    async fn write(&self, store: &Arc<ECStore>, condition: HTTPPreconditions) -> S3Result<()> {
        if self.guard.is_lock_lost() {
            return Err(unavailable());
        }
        write_operation_record(store.clone(), self.path, &self.record, condition)
            .await
            .map_err(|_| unavailable())
    }
}
