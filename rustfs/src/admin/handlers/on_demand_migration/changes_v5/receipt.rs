// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

use super::*;
use crate::admin::handlers::operation_claims_v5::{TERMINAL_RETENTION, list_operation_ids};
use crate::storage::storage_api::{
    StorageObjectOptions, contract::object::HTTPPreconditions, ecstore_config::com, ecstore_object::WriteCompletion,
};

// Update receipts contain the public projection of a configuration, which can
// include a legacy CA bundle. Never store the update body or source credentials.
const MAX_BYTES: usize = 4 * 1024 * 1024;

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub(super) enum Method {
    Update,
    Reset,
    Start,
}

impl Method {
    fn label(self) -> &'static str {
        match self {
            Self::Update => "update-bucket-migration",
            Self::Reset => "reset-bucket-migration",
            Self::Start => "start-bucket-backfill",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Key {
    method: Method,
    deployment: Uuid,
    owner: [u8; 32],
    id: Uuid,
}

fn prefix(method: Method, deployment: Uuid, owner: &[u8; 32]) -> String {
    format!("admin-v5/operations/{}/{deployment}/{}/", method.label(), faster_hex::hex_string(owner))
}

impl Key {
    pub(super) fn new(store: &ECStore, owner: [u8; 32], method: Method, id: Uuid) -> S3Result<Self> {
        if store.id.is_nil() {
            return Err(unavailable());
        }
        Ok(Self {
            method,
            deployment: store.id,
            owner,
            id,
        })
    }

    fn path(self) -> String {
        format!("{}{}.json", prefix(self.method, self.deployment, &self.owner), self.id)
    }

    pub(super) fn lock(self) -> String {
        format!("{}:attempt", self.path())
    }

    pub(super) async fn read(self, store: &Arc<ECStore>) -> S3Result<Option<(Record, String)>> {
        let (raw, info) = match com::read_config_limited_preserve_empty_with_metadata_opts(
            store.clone(),
            &self.path(),
            &StorageObjectOptions::default(),
            MAX_BYTES,
        )
        .await
        {
            Ok(value) => value,
            Err(StorageError::ConfigNotFound) => return Ok(None),
            Err(_) => return Err(unavailable()),
        };
        let record: Record = serde_json::from_slice(&raw).map_err(|_| unavailable())?;
        if record.version != 1
            || record.key != self
            || record.instance.is_nil()
            || !record.matches_method()
            || check_valid_bucket_name_strict(&record.bucket).is_err()
        {
            return Err(unavailable());
        }
        Ok(Some((record, info.etag.filter(|etag| !etag.is_empty()).ok_or_else(unavailable)?)))
    }
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) enum Outcome {
    Configuration { after: String, response: Value },
    Backfill { run_id: Uuid, terminal: Option<Value> },
    Conflict,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub(super) struct Record {
    version: u8,
    key: Key,
    digest: [u8; 32],
    bucket: String,
    instance: Uuid,
    created: OffsetDateTime,
    finished: Option<OffsetDateTime>,
    outcome: Outcome,
}

impl Record {
    pub(super) fn new(key: Key, digest: [u8; 32], row: &BucketMetadata, outcome: Outcome) -> Self {
        Self {
            version: 1,
            key,
            digest,
            bucket: row.name.clone(),
            instance: row.bucket_incarnation_id,
            created: OffsetDateTime::now_utc(),
            finished: None,
            outcome,
        }
    }

    fn matches_method(&self) -> bool {
        match &self.outcome {
            Outcome::Configuration { after, response } => {
                self.key.method != Method::Start && valid_etag(after) && response.is_object()
            }
            Outcome::Backfill { run_id, terminal } => {
                self.key.method == Method::Start && !run_id.is_nil() && terminal.is_some() == self.finished.is_some()
            }
            Outcome::Conflict => self.finished.is_some(),
        }
    }

    pub(super) fn check(&self, bucket: &str, instance: Uuid, digest: [u8; 32]) -> S3Result<()> {
        if self.bucket != bucket || self.instance != instance || self.digest != digest {
            return Err(request_id_reused());
        }
        Ok(())
    }

    async fn save(&self, store: &Arc<ECStore>, existing: Option<String>) -> S3Result<()> {
        let data = serde_json::to_vec(self).map_err(|_| unavailable())?;
        if data.len() > MAX_BYTES {
            return Err(unavailable());
        }
        let options = StorageObjectOptions {
            max_parity: true,
            write_completion: WriteCompletion::TailDrained,
            http_preconditions: Some(HTTPPreconditions {
                if_none_match: existing.is_none().then(|| "*".to_owned()),
                if_match: existing,
                ..Default::default()
            }),
            ..Default::default()
        };
        com::save_config_with_opts_quiet(store.clone(), &self.key.path(), data, &options)
            .await
            .map_err(|_| unavailable())
    }

    pub(super) async fn admit(&self, store: &Arc<ECStore>, guard: &WriteCommitGuard) -> S3Result<String> {
        if guard.is_lock_lost() {
            return Err(unavailable());
        }
        self.save(store, None).await?;
        let (row, tag) = self.key.read(store).await?.ok_or_else(unavailable)?;
        if row.digest != self.digest || row.instance != self.instance || row.created != self.created || guard.is_lock_lost() {
            return Err(unavailable());
        }
        Ok(tag)
    }

    pub(super) async fn finish(mut self, store: &Arc<ECStore>, tag: String, conflict: bool) -> S3Result<()> {
        self.finished = Some(OffsetDateTime::now_utc());
        if conflict {
            self.outcome = Outcome::Conflict;
        }
        self.save(store, Some(tag)).await
    }

    pub(super) async fn replay(self, store: &Arc<ECStore>, tag: String, row: &BucketMetadata) -> S3Result<Value> {
        match &self.outcome {
            Outcome::Configuration { after, response } => {
                if self.finished.is_some() {
                    return Ok(response.clone());
                }
                // The intent alone is never proof. A lost completion write can
                // be confirmed only from the exact reserved revision and bytes.
                if *after != config_etag(row) {
                    return Err(unavailable());
                }
                let result = response.clone();
                self.finish(store, tag, false).await?;
                Ok(result)
            }
            Outcome::Conflict => Err(etag_mismatch()),
            Outcome::Backfill { .. } => self.read_operation(store, tag).await,
        }
    }

    pub(super) fn render(&self, checkpoint: Option<&BackfillCheckpoint>) -> S3Result<Value> {
        let Outcome::Backfill { run_id, .. } = &self.outcome else { return Err(unavailable()) };
        let job = checkpoint.filter(|job| job.job_id == *run_id);
        let (state, done) = match job.map(|job| job.state) {
            Some(BackfillState::Pending) => ("PENDING", false),
            Some(BackfillState::Running) => ("RUNNING", false),
            Some(BackfillState::Completed) => ("SUCCEEDED", true),
            Some(BackfillState::CompletedWithFailures) => ("PARTIAL", true),
            Some(BackfillState::Failed) => ("FAILED", true),
            Some(BackfillState::Cancelled) => ("CANCELLED", true),
            Some(BackfillState::Paused) | None => ("UNKNOWN", false),
        };
        let mut operation = json!({
            "name": format!("operations/{}-{}",Method::Start.label(),self.key.id),
            "done":done,
            "metadata":{
                "state":state,"runId":run_id,"target":format!("buckets/{}/backfill",self.bucket),
                "createTime": format_updated_at(self.created)?, "resultsAvailable":false, "cancelable":false,
            }
        });
        if let Some(job) = job {
            operation["metadata"]["updateTime"] = json!(format_updated_at(job.updated_at)?);
            if done {
                match job.state {
                    BackfillState::Failed => operation["error"] = json!({"code":13,"message":"Backfill failed.","details":[]}),
                    BackfillState::Cancelled => {
                        operation["error"] = json!({"code":1,"message":"Backfill cancelled.","details":[]})
                    }
                    _ => {
                        operation["response"] = json!({"name":format!("buckets/{}/backfill",self.bucket),
                        "bucketIncarnationId": self.instance, "job":public_migration_backfill(job)?})
                    }
                }
            }
        }
        Ok(operation)
    }

    async fn read_operation(mut self, store: &Arc<ECStore>, tag: String) -> S3Result<Value> {
        if let Outcome::Backfill {
            terminal: Some(value), ..
        } = self.outcome
        {
            return Ok(value);
        }
        // A legacy start can replace the sole per-bucket checkpoint. Never
        // attribute a different run's progress or completion to this claim.
        let checkpoint = global_backfill_runner()
            .ok_or_else(unavailable)?
            .status(&self.bucket)
            .await
            .map_err(|_| unavailable())?;
        let result = self.render(checkpoint.as_ref())?;
        if result["done"] == true
            && let Outcome::Backfill { terminal, .. } = &mut self.outcome
        {
            *terminal = Some(result.clone());
            self.finished = Some(OffsetDateTime::now_utc());
            if self.save(store, Some(tag)).await.is_err() {
                let (updated, _) = self.key.read(store).await?.ok_or_else(unavailable)?;
                if let Outcome::Backfill {
                    terminal: Some(confirmed),
                    ..
                } = updated.outcome
                    && confirmed == result
                {
                    return Ok(confirmed);
                }
                return Err(unavailable());
            }
        }
        Ok(result)
    }
}

pub(in crate::admin::handlers) async fn visible(
    req: &AdminRequest,
    store: &Arc<ECStore>,
    id: Uuid,
    admitted_by: Option<OffsetDateTime>,
) -> S3Result<Option<Value>> {
    let key = Key::new(store, caller_digest(req)?, Method::Start, id)?;
    let Some((receipt, tag)) = key.read(store).await? else { return Ok(None) };
    if !matches!(receipt.outcome, Outcome::Backfill { .. })
        || admitted_by.is_some_and(|cutoff| receipt.created > cutoff)
        || receipt
            .finished
            .is_some_and(|time| OffsetDateTime::now_utc() - time >= TERMINAL_RETENTION)
    {
        return Ok(None);
    }
    authorize_admin_envelope(req.envelope(), vec![Action::AdminAction(AdminAction::GetBucketOnDemandMigrationAction)]).await?;
    let snapshot = BucketSettingsSnapshot::read(store.clone(), &receipt.bucket)
        .await
        .map_err(|_| unavailable())?;
    if snapshot
        .metadata()
        .is_none_or(|row| row.bucket_incarnation_id != receipt.instance)
    {
        return Ok(None);
    }
    receipt.read_operation(store, tag).await.map(Some)
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix("start-bucket-backfill-").and_then(canonical_id) else {
        return Ok(None);
    };
    Ok(Some(
        visible(req, store, id, None)
            .await?
            .ok_or_else(|| s3_error!(NoSuchKey, "operation not found"))?,
    ))
}

pub(in crate::admin::handlers) async fn list_ids(
    store: Arc<ECStore>,
    owner: &[u8; 32],
    after: Option<Uuid>,
    continuation: Option<String>,
) -> Result<(Vec<Uuid>, Option<String>), StorageError> {
    let path = prefix(Method::Start, store.id, owner);
    list_operation_ids(store, path, after, continuation).await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::admin::handlers::on_demand_migration::tests::fixture_job;
    use crate::storage::storage_api::{
        contract::bucket::{BucketOperations as _, MakeBucketOptions},
        ecstore_bucket::metadata_sys::{
            init_bucket_metadata_sys,
            test_support::{isolated_store_over_temp_disks, open_store_over_temp_disks},
        },
    };

    #[tokio::test]
    async fn migration_receipt_needs_the_exact_commit_and_survives_reopen() {
        let (dirs, store) = isolated_store_over_temp_disks().await;
        init_bucket_metadata_sys(store.clone(), Vec::new()).await;
        let bucket = "migration-receipt";
        store
            .make_bucket(bucket, &MakeBucketOptions::default())
            .await
            .expect("make bucket");
        let snapshot = BucketSettingsSnapshot::read(store.clone(), bucket)
            .await
            .expect("read initial snapshot");
        let row = snapshot.metadata().expect("row exists");
        let id = Uuid::new_v4();
        let key = Key::new(&store, [1; 32], Method::Reset, id).expect("deployment identity");
        let next = row.on_demand_migration_config_updated_at + time::Duration::seconds(1);
        let claim = Record::new(
            key,
            [2; 32],
            row,
            Outcome::Configuration {
                after: reserved_etag(row, next, &[]),
                response: json!({}),
            },
        );
        claim.save(&store, None).await.expect("persist admission");
        assert!(claim.save(&store, None).await.is_err(), "must not replace a previous admission");
        let (pending, tag) = key.read(&store).await.expect("read receipt").expect("pending");
        assert!(pending.check(bucket, row.bucket_incarnation_id, [3; 32]).is_err());
        assert!(pending.check(bucket, Uuid::new_v4(), [2; 32]).is_err());
        assert!(pending.check("other", row.bucket_incarnation_id, [2; 32]).is_err());
        assert!(pending.replay(&store, tag, row).await.is_err(), "an intent is not proof of success");
        snapshot
            .replace_migration_config(Vec::new(), next, None)
            .await
            .expect("commit after admission");
        let reopened = open_store_over_temp_disks(&dirs).await;
        init_bucket_metadata_sys(reopened.clone(), Vec::new()).await;
        let updated = BucketSettingsSnapshot::read(reopened.clone(), bucket)
            .await
            .expect("read disk");
        let (pending, tag) = key.read(&reopened).await.expect("reopen").expect("pending");
        assert_eq!(
            pending
                .replay(&reopened, tag, updated.metadata().expect("bucket"))
                .await
                .expect("recover acknowledgement"),
            json!({})
        );
        let (confirmed, _) = key.read(&reopened).await.expect("read terminal").expect("confirmed");
        assert!(confirmed.finished.is_some());
        for other in [
            Key {
                method: Method::Update,
                ..key
            },
            Key { owner: [9; 32], ..key },
            Key {
                deployment: Uuid::new_v4(),
                ..key
            },
        ] {
            assert!(other.read(&reopened).await.expect("other request scope").is_none());
        }
    }

    #[test]
    fn operation_tracks_only_its_run_and_does_not_infer_success_from_lost_checkpoints() {
        let key = Key {
            deployment: Uuid::new_v4(),
            owner: [1; 32],
            method: Method::Start,
            id: Uuid::new_v4(),
        };
        let mut job = fixture_job();
        let mut row = BucketMetadata::new("photos");
        row.bucket_incarnation_id = Uuid::new_v4();
        let claim = Record::new(
            key,
            [2; 32],
            &row,
            Outcome::Backfill {
                run_id: job.job_id,
                terminal: None,
            },
        );
        for (state, expected, done, error) in [
            (BackfillState::Running, "RUNNING", false, false),
            (BackfillState::Paused, "UNKNOWN", false, false),
            (BackfillState::Failed, "FAILED", true, true),
            (BackfillState::CompletedWithFailures, "PARTIAL", true, false),
            (BackfillState::Completed, "SUCCEEDED", true, false),
            (BackfillState::Cancelled, "CANCELLED", true, true),
        ] {
            job.state = state;
            let operation = claim.render(Some(&job)).expect("render");
            assert_eq!(operation["metadata"]["state"], expected);
            assert_eq!(operation["done"], done);
            assert_eq!(operation.get("error").is_some(), error);
            assert_eq!(operation.get("response").is_some(), done && !error);
            assert!(!operation.to_string().contains("continuation_token"));
        }
        job.job_id = Uuid::new_v4();
        let unknown = claim.render(None).expect("unconfirmed checkpoint");
        assert_eq!(unknown, claim.render(Some(&job)).expect("different run"));
        assert_eq!(unknown["done"], false);
        assert_eq!(unknown["metadata"]["state"], "UNKNOWN");
    }
}
