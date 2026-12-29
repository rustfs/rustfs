// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A durable job identity precedes worker admission. Retries only inspect the
//! original run, including after an ambiguous worker or metadata commit.

use super::*;
use crate::admin::handlers::operation_claims_v5::{MAX_RECORD_BYTES, write_operation_record};
use crate::storage::storage_api::{StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com};
use rustfs_s3_types::s3_error;
use serde::de::DeserializeOwned;

pub(super) struct Scope {
    pub(super) store: Arc<ECStore>,
    pub(super) caller: [u8; 32],
}

#[derive(Clone, Copy, Debug, Deserialize, Serialize, PartialEq, Eq)]
pub(super) enum Phase {
    Admitted,
    Accepted,
    Conflict,
    Invalid,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Job {
    version: u8,
    deployment: Uuid,
    caller: [u8; 32],
    pub(super) id: Uuid,
    pub(super) run: Uuid,
    pub(super) cutoff: OffsetDateTime,
    pub(super) started: Option<OffsetDateTime>,
    pub(super) incarnation: Uuid,
    pub(super) specification: Specification,
    phase: Phase,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct CancelClaim {
    job: Uuid,
    etag: String,
    phase: Phase,
}

fn new_record() -> HTTPPreconditions {
    HTTPPreconditions {
        if_none_match: Some("*".into()),
        ..Default::default()
    }
}

fn replace(revision: String) -> HTTPPreconditions {
    HTTPPreconditions {
        if_match: Some(revision),
        ..Default::default()
    }
}

impl Job {
    pub(super) fn new(scope: &Scope, id: Uuid, incarnation: Uuid, specification: Specification) -> Self {
        Self {
            version: 1,
            deployment: scope.store.id,
            caller: scope.caller,
            id,
            run: Uuid::new_v4(),
            cutoff: OffsetDateTime::now_utc(),
            started: None,
            incarnation,
            specification,
            phase: Phase::Admitted,
        }
    }

    pub(super) fn etag(&self) -> S3Result<String> {
        // Progress can change between the GET and cancel. Only a change of
        // job identity, definition or underlying run invalidates this tag.
        let identity = (
            "batch-replication-v1",
            self.deployment,
            self.caller,
            self.id,
            self.run,
            self.cutoff,
            self.started,
            self.incarnation,
            &self.specification,
        );
        let bytes = serde_json::to_vec(&identity).map_err(|_| unavailable())?;
        Ok(format!("\"{}\"", faster_hex::hex_string(&Sha256::digest(bytes))))
    }

    pub(super) fn validate(&self, deployment: Uuid, caller: &[u8; 32], id: Uuid) -> S3Result<()> {
        if self.version != 1
            || self.deployment != deployment
            || &self.caller != caller
            || self.id != id
            || self.run.is_nil()
            || self.incarnation.is_nil()
            || (self.phase == Phase::Accepted) != self.started.is_some()
        {
            return Err(unavailable());
        }
        self.specification.validate().map_err(|_| unavailable())
    }

    pub(super) fn check_replay(&self, proposed: &Self) -> S3Result<()> {
        if self.specification != proposed.specification || self.incarnation != proposed.incarnation {
            return Err(request_id_reused());
        }
        match self.phase {
            Phase::Accepted => Ok(()),
            Phase::Admitted => Err(unavailable()),
            Phase::Conflict => Err(conflict()),
            Phase::Invalid => Err(invalid()),
        }
    }
}

impl Scope {
    pub(super) fn prefix(&self) -> String {
        format!("admin-v5/batch-jobs/{}/{}/", self.store.id, faster_hex::hex_string(&self.caller))
    }

    async fn read<T: DeserializeOwned>(&self, path: &str) -> S3Result<(T, String)> {
        let (bytes, info) = com::read_config_limited_preserve_empty_with_metadata_opts(
            self.store.clone(),
            path,
            &StorageObjectOptions::default(),
            MAX_RECORD_BYTES,
        )
        .await
        .map_err(|e| {
            if e == StorageError::ConfigNotFound {
                s3_error!(NoSuchKey)
            } else {
                unavailable()
            }
        })?;
        let value = serde_json::from_slice(&bytes).map_err(|_| unavailable())?;
        let revision = info.etag.filter(|s| !s.is_empty()).ok_or_else(unavailable)?;
        Ok((value, revision))
    }

    async fn create(&self, path: &str, record: &impl Serialize) -> S3Result<bool> {
        match write_operation_record(self.store.clone(), path, record, new_record()).await {
            Ok(()) => Ok(true),
            Err(StorageError::PreconditionFailed) => Ok(false),
            Err(_) => Err(unavailable()),
        }
    }

    pub(super) async fn lookup(&self, id: Uuid) -> S3Result<Job> {
        let (job, _) = self.read::<Job>(&format!("{}{id}.json", self.prefix())).await?;
        job.validate(self.store.id, &self.caller, id)?;
        if matches!(job.phase, Phase::Invalid | Phase::Conflict) {
            return Err(s3_error!(NoSuchKey));
        }
        Ok(job)
    }

    // A lost receipt may be repaired only from this run's durable intent and
    // target record. Never admit the reset again to resolve an uncertain write.
    async fn replay(&self, path: &str, mut saved: Job, revision: String, proposed: &Job) -> S3Result<Job> {
        saved.validate(self.store.id, &self.caller, proposed.id)?;
        if saved.phase != Phase::Admitted {
            saved.check_replay(proposed)?;
            return Ok(saved);
        }
        if saved.specification != proposed.specification || saved.incarnation != proposed.incarnation {
            return Err(request_id_reused());
        }
        let target = saved.target(&self.store).await?.ok_or_else(unavailable)?;
        let targets = metadata_sys::list_bucket_targets_from_disk(&saved.specification.bucket)
            .await
            .map_err(|_| unavailable())?;
        if !targets.targets.iter().any(|t| {
            t.arn == saved.specification.target_arn && t.reset_id == target.resync_id && t.reset_before_date == Some(saved.cutoff)
        }) {
            return Err(unavailable());
        }
        saved.started = Some(target.start_time.ok_or_else(unavailable)?);
        saved.phase = Phase::Accepted;
        write_operation_record(self.store.clone(), path, &saved, replace(revision))
            .await
            .map_err(|_| unavailable())?;
        Ok(saved)
    }

    pub(super) async fn submit(&self, proposed: Job) -> S3Result<Job> {
        let path = format!("{}{}.json", self.prefix(), proposed.id);
        // A completed request may refer to a target which was later removed.
        // A replay must not revalidate the target or resubmit to its successor.
        match self.read::<Job>(&path).await {
            Ok((saved, revision)) => return self.replay(&path, saved, revision, &proposed).await,
            Err(e) if e.code() == &S3ErrorCode::NoSuchKey => {}
            Err(e) => return Err(e),
        }
        proposed.start(true).await?;
        let owner = self.create(&path, &proposed).await?;
        let (mut saved, revision) = self.read::<Job>(&path).await?;
        saved.validate(self.store.id, &self.caller, proposed.id)?;
        if !owner {
            return self.replay(&path, saved, revision, &proposed).await;
        }
        if saved.etag()? != proposed.etag()? || saved.phase != Phase::Admitted {
            return Err(unavailable());
        }
        let result = saved.start(false).await;
        saved.phase = match &result {
            Ok(()) => {
                let target = saved.target(&self.store).await?.ok_or_else(unavailable)?;
                saved.started = Some(target.start_time.ok_or_else(unavailable)?);
                Phase::Accepted
            }
            Err(e) if e.code() == &S3ErrorCode::OperationAborted => Phase::Conflict,
            Err(e) if e.code() == &S3ErrorCode::InvalidArgument => Phase::Invalid,
            Err(_) => return result.map(|()| saved),
        };
        write_operation_record(self.store.clone(), &path, &saved, replace(revision))
            .await
            .map_err(|_| unavailable())?;
        result.map(|()| saved)
    }

    pub(super) async fn cancel(&self, job: &Job, request: Option<Uuid>) -> S3Result<()> {
        let Some(id) = request else {
            return job.stop().await;
        };
        let path = format!(
            "admin-v5/batch-cancels/{}/{}/{id}.json",
            self.store.id,
            faster_hex::hex_string(&self.caller)
        );
        let mut claim = CancelClaim {
            job: job.id,
            etag: job.etag()?,
            phase: Phase::Admitted,
        };
        let owner = self.create(&path, &claim).await?;
        let (saved, revision) = self.read::<CancelClaim>(&path).await?;
        if claim.job != saved.job || claim.etag != saved.etag {
            return Err(request_id_reused());
        }
        if !owner {
            return match saved.phase {
                Phase::Accepted => Ok(()),
                Phase::Conflict => Err(etag_mismatch()),
                Phase::Admitted
                    if job
                        .target(&self.store)
                        .await?
                        .is_some_and(|t| t.resync_status == replication::ResyncStatusType::ResyncCanceled) =>
                {
                    Ok(())
                }
                Phase::Admitted | Phase::Invalid => Err(unavailable()),
            };
        }
        let result = job.stop().await;
        claim.phase = match &result {
            Ok(()) => Phase::Accepted,
            Err(e) if e.status_code() == Some(StatusCode::CONFLICT) => Phase::Conflict,
            Err(_) => return result,
        };
        write_operation_record(self.store.clone(), &path, &claim, replace(revision))
            .await
            .map_err(|_| unavailable())?;
        result
    }
}
