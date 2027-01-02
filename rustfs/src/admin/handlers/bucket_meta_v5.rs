// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Restoring a bucket archive requires a read-only preview of this exact
//! upload and destination. An interrupted import is never applied a second
//! time, including when a bucket with the same name has been recreated.

mod archive;
mod receipt;
#[cfg(test)]
mod tests;

use super::admin_v5::{deployment_methods, etag_mismatch, read_json_body_with_validated_query};
use super::bucket_meta::stamp_imported_item;
use super::bucket_settings_v5::{authenticate_settings_request, present_value};
use super::operation_claims_v5::{caller_digest, credential_digest};
use super::pagination_v5::parse_query;
use super::upload_v5::{
    canonical_id,
    metadata::{ArchiveUploads as MetadataUploads, parse_name},
    request_id, request_id_reused,
};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::bucket::{
    metadata::{BUCKET_LIFECYCLE_CONFIG, BUCKET_REPLICATION_CONFIG, BUCKET_TARGETS_FILE, BucketMetadata},
    metadata_sys::{BucketSettingsSnapshot, ImportedMetadata},
    utils::check_valid_bucket_name_strict,
};
use crate::admin::utils::owned_json_response;
use crate::site_replication::{
    site_replication_bucket_meta_hook, site_replication_inactive_on, with_site_replication_bucket_mutation_lock,
};
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{
    ECStore, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, lock_bucket_targets_metadata,
    with_config_object_write_lock,
};
use archive::{Backup, Changes};
use http::StatusCode;
use matchit::Params;
use receipt::{Key, Outcome, Receipt};
pub(super) use receipt::{list_ids, visible};
use rustfs_madmin::SRBucketMeta;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

pub(super) struct CreateBucketMetadataImportV5Handler;

const METHOD: &str = "create-bucket-metadata-import";
const MAX_BUCKETS: usize = 1000;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Import {
    upload: String,
    validate_only: bool,
    #[serde(default, deserialize_with = "present_value")]
    plan_id: Option<String>,
}

fn valid_plan(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|ch| matches!(ch,b'0'..=b'9' | b'a'..=b'f'))
}

impl Import {
    fn upload_id(&self) -> S3Result<Uuid> {
        match (self.validate_only, self.plan_id.as_deref()) {
            (true, None) => {}
            (false, Some(plan)) if valid_plan(plan) => {}
            _ => return Err(s3_error!(InvalidArgument, "provide planId only when applying a validated import")),
        }
        parse_name(&self.upload)
    }
}

pub(super) fn valid_bucket(bucket: &str) -> bool {
    check_valid_bucket_name_strict(bucket).is_ok() && !BucketMetadata::is_canonical_vector_storage_bucket_id(bucket)
}

fn validate_upload_scope(bucket: Option<&str>, backups: &[Backup]) -> S3Result<()> {
    if let Some(bucket) = bucket
        && !matches!(backups, [only] if only.metadata.name == bucket)
    {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

async fn authorize(req: &AdminRequest, bucket: &str, owner: [u8; 32]) -> S3Result<()> {
    let cred = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::ImportBucketMetadataAction)],
        AdminResourceScope::bucket(bucket),
    )
    .await?;
    if credential_digest(&cred) != owner {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

struct Target {
    backup: Backup,
    revision: Option<[u8; 32]>,
}

struct Plan {
    targets: Vec<Target>,
    upload_revision: Uuid,
    receipt: Receipt,
}

fn plan_digest(key: Key, upload: Uuid, revision: Uuid, sha256: &str, targets: &[Target]) -> S3Result<String> {
    let versions: Vec<_> = targets
        .iter()
        .map(|target| (&target.backup.metadata.name, target.revision))
        .collect();
    let binding = serde_json::to_vec(&(METHOD, key.deployment, key.owner, upload, revision, sha256, versions))
        .map_err(|_| unavailable())?;
    Ok(faster_hex::hex_string(&Sha256::digest(binding)))
}

async fn snapshot(store: &Arc<ECStore>, bucket: &str) -> S3Result<BucketSettingsSnapshot> {
    BucketSettingsSnapshot::read(store.clone(), bucket)
        .await
        .map_err(|_| unavailable())
}

impl Plan {
    async fn inspect(uploads: &MetadataUploads, req: &mut AdminRequest, key: Key, upload: Uuid) -> S3Result<Self> {
        let archive = uploads.read(req, upload).await?;
        let backups = tokio::task::spawn_blocking(move || Backup::decode(&archive.body))
            .await
            .map_err(|_| unavailable())??;
        validate_upload_scope(uploads.bucket(), &backups)?;
        let store = uploads.store();
        let mut targets = Vec::with_capacity(backups.len());
        let mut entries = Vec::with_capacity(backups.len());
        for backup in backups {
            let bucket = &backup.metadata.name;
            authorize(req, bucket, key.owner).await?;
            let current = snapshot(store, bucket).await?;
            let revision = current.metadata_import_revision().map_err(|_| unavailable())?;
            if revision.is_none() && !site_replication_inactive_on(store.clone()).await? {
                return Err(s3_error!(OperationAborted, "new bucket restore is unavailable during site replication"));
            }
            backup.changes(current.metadata())?;
            entries.push((bucket.clone(), Outcome::Pending));
            targets.push(Target { backup, revision });
        }
        let plan = plan_digest(key, upload, archive.revision, &archive.digest, &targets)?;
        let receipt = Receipt {
            version: 1,
            key,
            upload,
            plan,
            entries,
            created: OffsetDateTime::now_utc(),
            finished: None,
        };
        receipt.authorize_report(req).await?;
        Ok(Self {
            targets,
            upload_revision: archive.revision,
            receipt,
        })
    }

    async fn execute(
        self,
        req: AdminRequest,
        store: &Arc<ECStore>,
        lock: &WriteCommitGuard,
        mut etag: String,
    ) -> S3Result<Value> {
        let req = Arc::new(req);
        let mut row = self.receipt;
        for (index, target) in self.targets.into_iter().enumerate() {
            if lock.is_lock_lost() {
                return Err(unavailable());
            }
            row.entries[index].1 = target.apply(&req, store, row.key.owner, lock).await;
            if (index + 1).is_multiple_of(32) && index + 1 < row.entries.len() {
                etag = row.save(store, lock, Some(etag)).await?;
            }
        }
        row.finished = Some(OffsetDateTime::now_utc());
        row.save(store, lock, Some(etag)).await?;
        row.authorize_report(&req).await?;
        row.render(false)
    }
}

impl Target {
    async fn apply(self, req: &Arc<AdminRequest>, store: &Arc<ECStore>, owner: [u8; 32], lock: &WriteCommitGuard) -> Outcome {
        let bucket = self.backup.metadata.name.clone();
        if authorize(req, &bucket, owner).await.is_err() {
            return Outcome::Failed;
        }
        let Ok(current) = snapshot(store, &bucket).await else {
            return Outcome::Failed;
        };
        if current.metadata_import_revision().ok() != Some(self.revision) {
            return Outcome::Failed;
        }
        let Ok(changes) = self.backup.changes(current.metadata()) else {
            return Outcome::Failed;
        };
        if self.revision.is_some() {
            return changes.commit(current, &bucket, lock).await;
        }
        let req = req.clone();
        let store = store.clone();
        let lock = lock.clone();
        let name = bucket.clone();
        with_site_replication_bucket_mutation_lock(store.clone(), &bucket, move || async move {
            if !site_replication_inactive_on(store.clone()).await? || lock.is_lock_lost() {
                return Ok(Outcome::Failed);
            }
            authorize(&req, &name, owner).await?;
            let incarnation = Uuid::new_v4();
            match store
                .provision_bucket(
                    &name,
                    incarnation,
                    changes.versioning,
                    changes.lock.as_ref(),
                    changes.quota.as_ref(),
                    &lock,
                )
                .await
            {
                Ok(()) => {}
                Err(StorageError::BucketExists(_)) => return Ok(Outcome::Failed),
                Err(_) => return Ok(Outcome::Unconfirmed),
            }
            let Ok(created) = snapshot(&store, &name).await else {
                return Ok(Outcome::Unconfirmed);
            };
            if created.metadata().is_none_or(|row| row.bucket_incarnation_id != incarnation)
                || authorize(&req, &name, owner).await.is_err()
            {
                return Ok(Outcome::Unconfirmed);
            }
            // Provisioning is a separate commit. Recheck the companion fields
            // before importing into the freshly published incarnation.
            let Ok(confirmed) = self.backup.changes(created.metadata()) else {
                return Ok(Outcome::Unconfirmed);
            };
            Ok(match confirmed.commit(created, &name, &lock).await {
                Outcome::Applied => Outcome::Applied,
                _ => Outcome::Unconfirmed,
            })
        })
        .await
        .and_then(std::convert::identity)
        .unwrap_or(Outcome::Unconfirmed)
    }
}

impl Changes {
    async fn commit(self, current: BucketSettingsSnapshot, bucket: &str, lock: &WriteCommitGuard) -> Outcome {
        let targets_guard = if self
            .files
            .iter()
            .any(|(file, _)| matches!(*file, BUCKET_REPLICATION_CONFIG | BUCKET_TARGETS_FILE))
        {
            Some(lock_bucket_targets_metadata(bucket).await)
        } else {
            None
        };
        let result = current.import_metadata(self.files, lock).await;
        drop(targets_guard);
        let imported = match result {
            Err(StorageError::PreconditionFailed | StorageError::BucketNotFound(_)) => return Outcome::Failed,
            Err(_) => return Outcome::Unconfirmed,
            Ok(imported) => imported,
        };
        let mut outcome = Outcome::Applied;
        for hook in self.hooks {
            let sent = match Self::stamped(hook, &imported) {
                Some(item) => site_replication_bucket_meta_hook(item).await.is_ok(),
                None => false,
            };
            if !sent {
                outcome = Outcome::Unconfirmed;
            }
        }
        outcome
    }

    /// The item with the time at which its file was stored. Without that time it must not be sent: a site with a setting that
    /// is newer than the archive would accept the request and ignore the item.
    fn stamped((file, item): (&'static str, SRBucketMeta), imported: &ImportedMetadata) -> Option<SRBucketMeta> {
        let (_, written_at) = imported.written.iter().find(|(name, _)| *name == file)?;
        let lifecycle = match file {
            BUCKET_LIFECYCLE_CONFIG => Some(imported.lifecycle.as_ref()?),
            _ => None,
        };
        stamp_imported_item(item, *written_at, lifecycle).ok()
    }
}

#[async_trait::async_trait]
impl Operation for CreateBucketMetadataImportV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let query: Query = parse_query(req.uri().query())?;
        let id = request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4);
        let body: Import = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        let upload = body.upload_id()?;
        let uploads = MetadataUploads::bucket_metadata(&req, store.clone(), upload).await?;
        let key = Key {
            deployment: store.id,
            owner: caller_digest(&req)?,
            id,
        };
        if store.id.is_nil() || !deployment_methods(&req, &store).await.contains(&"CreateBucketMetadataImport") {
            return Err(unavailable());
        }
        if body.validate_only {
            let plan = Plan::inspect(&uploads, &mut req, key, upload).await?;
            return owned_json_response(StatusCode::OK, &plan.receipt.render(true)?);
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut worker = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), uploads.lock(), move |lock| async move {
                if let Some((mut receipt, revision)) = key.read(&store).await? {
                    if upload != receipt.upload || body.plan_id.as_ref() != Some(&receipt.plan) {
                        return Err(request_id_reused());
                    }
                    receipt.authorize_report(&req).await?;
                    if receipt.finished.is_none() {
                        // The owner lock proves the previous worker has stopped.
                        // Never replay an uncertain write against newer metadata.
                        receipt.interrupt();
                        receipt.save(&store, &lock, Some(revision)).await?;
                    }
                    return receipt.render(false);
                }
                let plan = Plan::inspect(&uploads, &mut req, key, upload).await?;
                if body.plan_id.as_ref() != Some(&plan.receipt.plan) {
                    return Err(etag_mismatch());
                }
                let revision = plan.receipt.save(&store, &lock, None).await?;
                uploads.consume(&mut req, upload, plan.upload_revision).await?;
                let _ = tx.send(plan.receipt.render(false)?);
                plan.execute(req, &store, &lock, revision).await
            })
            .await
            .map_err(|_| unavailable())?
        });
        let operation = tokio::select! {
            biased;
            result=&mut worker=>result,
            admitted=rx=>match admitted{
                Ok(operation)=>return owned_json_response(StatusCode::ACCEPTED,&operation),
                Err(_)=>worker.await,
            }
        }
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &operation)
    }
}

impl Receipt {
    fn interrupt(&mut self) {
        for (_, outcome) in &mut self.entries {
            if *outcome == Outcome::Pending {
                *outcome = Outcome::Unconfirmed;
            }
        }
        self.finished = Some(OffsetDateTime::now_utc());
    }
}

pub(super) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix("create-bucket-metadata-import-").and_then(canonical_id) else {
        return Ok(None);
    };
    visible(req, store, id, None).await
}
