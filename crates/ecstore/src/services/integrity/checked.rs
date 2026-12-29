// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Bounded audit selection and controls bound to an observed job checkpoint.

use super::*;
use crate::error::{is_err_object_not_found, is_err_version_not_found};

/// A read-only selection. Publishing keeps the observed bucket and object identities.
pub struct AuditPlan(Job);

impl AuditPlan {
    pub fn snapshot(&self) -> &Job {
        &self.0
    }

    pub async fn publish(self, api: &Arc<ECStore>) -> Result<Job> {
        save(api, &self.0, None, None).await?;
        Ok(self.0)
    }
}

/// Select every version under a bounded prefix. With a version, the prefix is
/// the exact object key, including for a literal S3 null-version selector.
pub async fn plan_audit(api: Arc<ECStore>, bucket: &str, prefix: &str, version: Option<&str>, id: Uuid) -> Result<AuditPlan> {
    check_bucket(bucket)?;
    if id.is_nil() || prefix.len() > 1024 || prefix.contains('\0') || crate::bucket::utils::has_bad_path_component(prefix) {
        return Err(IntegrityError::Invalid("invalid integrity selection"));
    }
    let (incarnation, observed) = if let Some(version) = version {
        model::validate_key(prefix)?;
        let selector = match version {
            "null" => Uuid::nil(),
            _ => Uuid::parse_str(version)
                .ok()
                .filter(|id| !id.is_nil() && id.to_string() == version)
                .ok_or(IntegrityError::Invalid("invalid version id"))?,
        };
        let incarnation = api.bucket_incarnation_id_from_disk(bucket).await?;
        let opts = ObjectOptions {
            version_id: Some(selector.to_string()),
            include_part_checksums: true,
            suppress_read_repair: true,
            ..Default::default()
        };
        let info = api.get_object_info(bucket, prefix, &opts).await.map_err(|err| {
            if is_err_object_not_found(&err) || is_err_version_not_found(&err) {
                IntegrityError::NotFound
            } else {
                err.into()
            }
        })?;
        let item = Item::from_info(&info);
        if item.key != prefix || item.version_id != version {
            return Err(IntegrityError::Conflict);
        }
        (incarnation, vec![item])
    } else {
        let limit = i32::try_from(model::MAX_ITEMS).map_err(|_| IntegrityError::Invalid("invalid audit limit"))?;
        let page = inventory(api, bucket, prefix, None, None, limit).await?;
        if page.is_truncated {
            return Err(IntegrityError::Invalid("more than 64 versions; narrow the prefix"));
        }
        (page.bucket_incarnation, page.items)
    };
    let mut items = Vec::with_capacity(observed.len());
    let mut results = Vec::with_capacity(observed.len());
    for item in observed {
        if item.observation_error.is_some() || item.protection == Protection::Unknown || !item.key.starts_with(prefix) {
            return Err(IntegrityError::Conflict);
        }
        if item.protection == Protection::NoPayload {
            continue;
        }
        items.push(ItemRequest {
            key: item.key,
            version_id: Some(item.version_id),
            expected_sha256: None,
            target_key: None,
        });
        // The worker compares the fingerprint again before using a stored
        // digest, even if the same unversioned key has since been overwritten.
        results.push(ItemResult {
            source_fingerprint: Some(item.source_fingerprint),
            ..Default::default()
        });
    }
    if items.is_empty() {
        return Err(IntegrityError::Invalid("no object versions selected"));
    }
    let request = JobRequest {
        mode: JobMode::Audit,
        items,
        bytes_per_second: 16 * 1024 * 1024,
        max_object_bytes: model::MAX_OBJECT_BYTES,
    };
    request.validate()?;
    Ok(AuditPlan(Job {
        format_version: 1,
        id,
        bucket: bucket.into(),
        bucket_incarnation: incarnation,
        request,
        state: JobState::Paused,
        revision: 0,
        results,
        last_error: None,
    }))
}

#[derive(Clone, Copy)]
pub enum JobControl {
    Pause,
    Resume,
    Cancel,
}

pub(super) fn require_checkpoint(job: &Job, expected: Option<&Job>) -> Result<()> {
    if expected.is_some_and(|old| {
        job.id != old.id
            || job.bucket != old.bucket
            || job.bucket_incarnation != old.bucket_incarnation
            || job.revision != old.revision
    }) {
        return Err(IntegrityError::Conflict);
    }
    Ok(())
}

/// Compare the observed revision on the same load that provides the write
/// precondition. A resumed job also takes the worker lock before this load.
pub async fn control_if_current(api: Arc<ECStore>, expected: &Job, action: JobControl) -> Result<Job> {
    let cancel = match action {
        JobControl::Resume => return resume_current(api, &expected.bucket, expected.id, Some(expected)).await,
        JobControl::Cancel => true,
        JobControl::Pause => false,
    };
    let intent = control_current(&api, &expected.bucket, expected.id, cancel, Some(expected)).await?;
    if !matches!(intent.state, JobState::PauseRequested | JobState::CancelRequested) {
        return Ok(intent);
    }
    // The intent CAS has already released the bucket fence. Wait for the
    // active worker to drain. If it was interrupted, finish its pending
    // checkpoint under the same worker -> bucket -> object lock order.
    let guard = worker_lock(&api, Duration::from_secs(5)).await?;
    let (mut job, etag) = load(&api, &intent.bucket, intent.id).await?;
    if job.bucket_incarnation != intent.bucket_incarnation {
        return Err(IntegrityError::Conflict);
    }
    let target = if intent.state == JobState::CancelRequested {
        JobState::Cancelled
    } else {
        JobState::Paused
    };
    if job.state == target {
        return Ok(job);
    }
    require_checkpoint(&job, Some(&intent))?;
    job.state = target;
    job.revision = job.revision.checked_add(1).ok_or(IntegrityError::Conflict)?;
    save(&api, &job, Some(&etag), Some(&guard)).await?;
    Ok(job)
}
