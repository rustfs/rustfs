// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Migrate explicitly selected snapshot quotas to sharded reservations.
//! A preview never acquires an operation lock, creates a receipt, or installs
//! a legacy bucket identity.

mod receipt;
#[cfg(test)]
mod tests;

use super::admin_v5::{deployment_methods, read_limited_json_body, valid_etag};
use super::bucket_settings_v5::{authenticate_settings_request, present_value};
use super::operation_claims_v5::{caller_digest, credential_digest};
use super::quota::{BucketQuotaV5, validate_quota_bucket_name};
use super::upload_v5::{canonical_id, request_id, request_id_reused};
use crate::admin::auth::{AdminResourceScope, authorize_admin_envelope_with_context_and_scope};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::storage_api::bucket::{
    metadata::BucketMetadata,
    quota::{QUOTA_RESERVATION_PROTOCOL_V2, checker::BucketQuotaSnapshot},
};
use crate::admin::utils::owned_json_response;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{
    ECStore, StorageObjectOptions, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard,
    with_config_object_write_lock,
};
use futures::{StreamExt as _, stream};
use http::StatusCode;
use matchit::Params;
use receipt::{Key, Receipt};
pub(super) use receipt::{list_ids, visible};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashSet;
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

pub(super) struct MigrateQuotaProtocolV5Handler;

const METHOD: &str = "migrate-quota-protocol";
const MAX_BODY: usize = 128 * 1024;
const MAX_BUCKETS: usize = 1000;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Plan {
    buckets: Vec<String>,
    target_protocol: u32,
    validate_only: bool,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

fn validate_buckets<'a>(buckets: impl ExactSizeIterator<Item = &'a str>) -> S3Result<()> {
    if !(1..=MAX_BUCKETS).contains(&buckets.len()) {
        return Err(s3_error!(InvalidArgument));
    }
    let mut seen = HashSet::new();
    for bucket in buckets {
        validate_quota_bucket_name(bucket)?;
        if !seen.insert(bucket) {
            return Err(s3_error!(InvalidArgument));
        }
    }
    Ok(())
}

impl Plan {
    fn id(&self) -> S3Result<Uuid> {
        validate_buckets(self.buckets.iter().map(String::as_str))?;
        if self.target_protocol != QUOTA_RESERVATION_PROTOCOL_V2 {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(request_id(self.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4))
    }
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

async fn authorize(req: &AdminRequest, bucket: &str, owner: [u8; 32]) -> S3Result<()> {
    let credentials = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::SetBucketQuotaAdminAction)],
        AdminResourceScope::bucket(bucket),
    )
    .await?;
    if credential_digest(&credentials) != owner {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

#[derive(Serialize, Deserialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Outcome {
    Pending,
    Migrated,
    AlreadyDurable,
    NoQuota,
    NotFound,
    UnsupportedBucket,
    UnsupportedProtocol,
    AccessDenied,
    QuotaChanged,
    Unavailable,
    CommitUnconfirmed,
}

impl Outcome {
    fn failed(self) -> bool {
        !matches!(self, Self::Pending | Self::Migrated | Self::AlreadyDurable | Self::NoQuota)
    }
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Binding {
    incarnation: Uuid,
    legacy_created: Option<OffsetDateTime>,
    etag: String,
    marker: Uuid,
}

#[derive(Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
struct Entry {
    bucket: String,
    outcome: Outcome,
    binding: Option<Binding>,
}

impl Entry {
    async fn inspect(req: &AdminRequest, store: &Arc<ECStore>, owner: [u8; 32], bucket: String) -> Self {
        let mut entry = Self {
            bucket,
            outcome: Outcome::Pending,
            binding: None,
        };
        entry.outcome = if authorize(req, &entry.bucket, owner).await.is_err() {
            Outcome::AccessDenied
        } else if BucketMetadata::is_canonical_vector_storage_bucket_id(&entry.bucket) {
            // The original sweep excludes vector storage buckets.
            Outcome::UnsupportedBucket
        } else {
            match BucketQuotaSnapshot::read_for_migration(store, &entry.bucket).await {
                Ok((snapshot, created)) => entry.classify(&snapshot, created),
                Err(StorageError::BucketNotFound(_)) => Outcome::NotFound,
                Err(_) => Outcome::Unavailable,
            }
        };
        entry
    }

    fn classify(&mut self, snapshot: &BucketQuotaSnapshot, created: Option<OffsetDateTime>) -> Outcome {
        if snapshot.config.has_unsupported_reservation_protocol() {
            return Outcome::UnsupportedProtocol;
        }
        let Ok(quota) = BucketQuotaV5::from_snapshot(&self.bucket, snapshot) else {
            return Outcome::Unavailable;
        };
        if snapshot.config.get_quota_limit().is_none() {
            return Outcome::NoQuota;
        }
        // This is the legacy migration, not an upgrade of existing v1 ledgers.
        if !snapshot.config.needs_reservation_protocol_migration() {
            return Outcome::AlreadyDurable;
        }
        self.binding = Some(Binding {
            incarnation: snapshot.bucket_incarnation,
            legacy_created: created,
            etag: quota.etag,
            marker: Uuid::new_v4(),
        });
        Outcome::Pending
    }

    async fn migrate(&mut self, store: &Arc<ECStore>, lock: &WriteCommitGuard) -> S3Result<Outcome> {
        let binding = self.binding.as_mut().ok_or_else(unavailable)?;
        let (mut snapshot, created) = match BucketQuotaSnapshot::read_for_migration(store, &self.bucket).await {
            Ok(value) => value,
            Err(StorageError::BucketNotFound(_)) => return Ok(Outcome::QuotaChanged),
            Err(_) => return Ok(Outcome::Unavailable),
        };
        // An interrupted batch can observe an already committed bucket before
        // the next progress checkpoint. No quota is issued twice.
        if !snapshot.bucket_incarnation.is_nil()
            && (binding.incarnation == snapshot.bucket_incarnation || binding.legacy_created.is_some())
            && snapshot
                .matches_receipt(store, &self.bucket, binding.marker)
                .await
                .map_err(|_| unavailable())?
        {
            binding.incarnation = snapshot.bucket_incarnation;
            binding.legacy_created = None;
            return Ok(Outcome::Migrated);
        }
        if created != binding.legacy_created
            || snapshot.bucket_incarnation != binding.incarnation
            || BucketQuotaV5::from_snapshot(&self.bucket, &snapshot).map_or(true, |quota| quota.etag != binding.etag)
        {
            return Ok(Outcome::QuotaChanged);
        }
        let Some(migrated) = snapshot.config.migrated_to_sharded_reservations() else {
            return Ok(Outcome::QuotaChanged);
        };
        if let Some(created) = created {
            if !BucketQuotaSnapshot::migration_supported().await {
                return Ok(Outcome::Unavailable);
            }
            if let Err(error) = snapshot.bind_legacy_quota(store, &self.bucket, created, lock).await {
                return Ok(classify_error(error));
            }
            binding.incarnation = snapshot.bucket_incarnation;
            binding.legacy_created = None;
        }
        match snapshot
            .replace_with_receipt(store, &self.bucket, &migrated, binding.marker, lock)
            .await
        {
            Ok(_) => Ok(Outcome::Migrated),
            Err(error) => Ok(classify_error(error)),
        }
    }
}

fn classify_error(error: StorageError) -> Outcome {
    match error {
        StorageError::PreconditionFailed | StorageError::BucketNotFound(_) => Outcome::QuotaChanged,
        StorageError::NamespaceLockQuorumUnavailable { .. } => Outcome::Unavailable,
        _ => Outcome::CommitUnconfirmed,
    }
}

#[async_trait::async_trait]
impl Operation for MigrateQuotaProtocolV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let owner = caller_digest(&req)?;
        authorize(&req, "", owner).await?;
        let plan: Plan = read_limited_json_body(&mut req, MAX_BODY).await?;
        let id = plan.id()?;
        let key = Key {
            deployment: store.id,
            owner,
            id,
        };
        if store.id.is_nil() || !deployment_methods(&req, &store).await.contains(&"MigrateQuotaProtocol") {
            return Err(unavailable());
        }
        if plan.validate_only {
            let report = Receipt::inspect(key, &req, &store, plan.buckets).await?;
            return owned_json_response(StatusCode::OK, &report.render(true)?);
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut worker = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), key.lock(), move |lock| async move {
                authorize(&req, "", owner).await?;
                let (mut row, revision) = match key.read(&store).await? {
                    Some((row, revision)) => {
                        if !row.entries.iter().map(|entry| &entry.bucket).eq(plan.buckets.iter()) {
                            return Err(request_id_reused());
                        }
                        if row.finished.is_some() {
                            row.authorize_report(&req).await?;
                            return row.render(false);
                        }
                        if !BucketQuotaSnapshot::migration_supported().await {
                            return Err(unavailable());
                        }
                        (row, revision)
                    }
                    None => {
                        let row = Receipt::inspect(key, &req, &store, plan.buckets).await?;
                        let revision = row.save(&store, &lock, None).await?;
                        (row, revision)
                    }
                };
                if row.finished.is_none() {
                    let _ = tx.send(row.render(false)?);
                    row.execute(&req, &store, &lock, revision).await?;
                }
                row.render(false)
            })
            .await
            .map_err(|_| unavailable())?
        });
        let report = tokio::select! {
            biased;
            result = &mut worker => result,
            admitted = rx => match admitted {
                Ok(operation) => return owned_json_response(StatusCode::ACCEPTED, &operation),
                Err(_) => worker.await,
            }
        }
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &report)
    }
}

impl Receipt {
    async fn inspect(key: Key, req: &AdminRequest, store: &Arc<ECStore>, buckets: Vec<String>) -> S3Result<Self> {
        let created = OffsetDateTime::now_utc();
        let entries: Vec<Entry> = stream::iter(
            buckets
                .into_iter()
                .map(|bucket| Entry::inspect(req, store, key.owner, bucket)),
        )
        .buffered(8)
        .collect()
        .await;
        let pending = entries.iter().any(|entry| entry.outcome == Outcome::Pending);
        if pending && !BucketQuotaSnapshot::migration_supported().await {
            return Err(unavailable());
        }
        Ok(Self {
            version: 1,
            key,
            entries,
            created,
            finished: (!pending).then(OffsetDateTime::now_utc),
        })
    }

    async fn execute(
        &mut self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        lock: &WriteCommitGuard,
        mut revision: String,
    ) -> S3Result<()> {
        // The per-bucket marker is atomic with the quota. Bound the number of
        // whole-batch record rewrites even for a thousand selected buckets.
        let mut changed = 0_usize;
        for i in 0..self.entries.len() {
            if self.entries[i].outcome != Outcome::Pending {
                continue;
            }
            if lock.is_lock_lost() {
                return Err(unavailable());
            }
            authorize(req, "", self.key.owner).await?;
            let entry = &mut self.entries[i];
            entry.outcome = if authorize(req, &entry.bucket, self.key.owner).await.is_err() {
                Outcome::AccessDenied
            } else {
                entry.migrate(store, lock).await?
            };
            changed += 1;
            if changed.is_multiple_of(32) && self.entries[i + 1..].iter().any(|entry| entry.outcome == Outcome::Pending) {
                revision = self.save(store, lock, Some(revision)).await?;
            }
        }
        self.finished = Some(OffsetDateTime::now_utc());
        self.save(store, lock, Some(revision)).await?;
        Ok(())
    }
}

pub(super) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix("migrate-quota-protocol-").and_then(canonical_id) else {
        return Ok(None);
    };
    visible(req, store, id, None).await
}
