// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Apply only the exact candidate set in a caller-bound legacy preview.
//! Repeating an interrupted request reports unknown outcomes instead of
//! resending requests that may have reached an independent deployment.
mod receipt;
#[cfg(test)]
mod tests;

use super::*;
use crate::admin::auth::authorize_admin_envelope_with_context_and_scope;
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_limited_json_body, valid_etag},
    bucket_settings_v5::present_value,
    operation_claims_v5::{caller_digest, credential_digest},
    replication::metadata_repair::site_resolver,
    upload_v5::{canonical_id, request_id, request_id_reused},
};
use crate::admin::storage_api::replication::repair_previewed_replica_tags;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{
    ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
};
use receipt::{Key, Receipt};
pub(in crate::admin::handlers) use receipt::{list_ids, visible};
use rustfs_s3_types::s3_error;
use time::OffsetDateTime;

pub(crate) struct RepairLegacyReplicaMetadataV5Handler;

const METHOD: &str = "repair-legacy-replica-metadata";

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Repair {
    plan_id: String,
    etag: String,
    validate_only: bool,
    #[serde(default, deserialize_with = "present_value")]
    request_id: Option<String>,
}

impl Repair {
    fn selection(&self, scope: &PageScope) -> S3Result<Query> {
        if !valid_etag(&self.etag) {
            return Err(invalid());
        }
        let (bucket, prefix, etag): (String, String, String) = scope.decode(Some(&self.plan_id))?.ok_or_else(invalid)?;
        self.checked_selection(bucket, prefix, &etag)
    }

    fn checked_selection(&self, bucket: String, prefix: String, etag: &str) -> S3Result<Query> {
        if bucket_id(&bucket)? != bucket || prefix.len() > 1024 || prefix.contains('\0') {
            return Err(invalid());
        }
        if etag != self.etag {
            return Err(etag_mismatch());
        }
        Ok(Query { bucket, prefix })
    }
}

async fn authorize(req: &AdminRequest, bucket: &str, key: &str, owner: [u8; 32]) -> S3Result<()> {
    let credentials = authorize_admin_envelope_with_context_and_scope(
        req.envelope(),
        vec![Action::AdminAction(AdminAction::RepairReplicationMetadata)],
        AdminResourceScope::bucket_object(bucket, key),
    )
    .await?;
    if credential_digest(&credentials) != owner {
        return Err(s3_error!(AccessDenied));
    }
    Ok(())
}

impl Candidate {
    fn matches(&self, stamp: &Stamp, current: &BucketMetadata, tag_revision: Option<[u8; 32]>, report: &impl Serialize) -> bool {
        if current.name.is_empty() || Stamp::new(current) != *stamp {
            return false;
        }
        let Some(tag_revision) = tag_revision else {
            return false;
        };
        digest(&(&self.key, self.version, &self.arn, tag_revision, report)).is_ok_and(|hash| hash == self.approval)
    }

    async fn apply(&self, reader: &Reader<'_>, row: &Receipt, stamp: &Stamp, lock: &WriteCommitGuard) -> S3Result<bool> {
        authorize(reader.req, &row.bucket, &self.key, row.key.owner).await?;
        reader.recheck(&row.bucket, stamp).await?;
        let resolver = site_resolver(reader.store.clone());
        repair_previewed_replica_tags(
            reader.store.clone(),
            &row.bucket,
            &self.key,
            self.version,
            &self.arn,
            &resolver,
            |source, current, report| {
                !lock.is_lock_lost()
                    && current.name == row.bucket
                    && source.version_id == Some(self.version)
                    && source.name == self.key
                    && source.bucket == row.bucket
                    && self.matches(stamp, current, source.tag_revision(row.incarnation), report)
            },
        )
        .await
        .map_err(|_| unavailable())
    }
}

struct Plan {
    stamp: Stamp,
    selected: Vec<Candidate>,
    row: Receipt,
}

impl Plan {
    async fn inspect(reader: &Reader<'_>, key: Key, query: Query, etag: &str, binding: [u8; 32]) -> S3Result<Self> {
        let snapshot = reader.snapshot(&query.bucket).await?;
        let current = configured(&snapshot, true)?.ok_or_else(unavailable)?;
        if current.engine_config().is_some() {
            return Err(s3_error!(AccessDenied));
        }
        let stamp = Stamp::new(current);
        let mut selected = Vec::new();
        let matches = preview(reader, &query, current, Some(&mut selected)).await?;
        reader.recheck(&query.bucket, &stamp).await?;
        if revision(reader.store.id, &query, &stamp, &matches)? != etag {
            return Err(etag_mismatch());
        }
        if matches.len() != selected.len() {
            return Err(unavailable());
        }
        let now = OffsetDateTime::now_utc();
        let row = Receipt {
            version: 1,
            key,
            binding,
            bucket: query.bucket,
            prefix: query.prefix,
            incarnation: stamp.incarnation,
            total: matches.len(),
            completed: 0,
            failed: 0,
            uncertain: 0,
            created: now,
            finished: selected.is_empty().then_some(now),
        };
        Ok(Self { stamp, selected, row })
    }

    async fn execute(mut self, reader: &Reader<'_>, lock: &WriteCommitGuard, mut etag: String) -> S3Result<Value> {
        for (index, candidate) in self.selected.iter().enumerate() {
            if lock.is_lock_lost() {
                return Err(unavailable());
            }
            match candidate.apply(reader, &self.row, &self.stamp, lock).await {
                Ok(true) => self.row.completed += 1,
                Ok(false) => self.row.failed += 1,
                Err(_) => {
                    self.row.failed += 1;
                    self.row.uncertain += 1;
                }
            }
            if (index + 1).is_multiple_of(32) && index + 1 < self.selected.len() {
                etag = self.row.save(&reader.store, lock, Some(etag)).await?;
            }
        }
        self.row.finished = Some(OffsetDateTime::now_utc());
        self.row.save(&reader.store, lock, Some(etag)).await?;
        self.row.authorize(reader.req, &reader.store).await?;
        self.row.render(false)
    }
}

#[async_trait::async_trait]
impl Operation for RepairLegacyReplicaMetadataV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let input: Repair = read_limited_json_body(&mut req, 64 * 1024).await?;
        let selection = PageScope::new(&req, "GetLegacyReplicaMetadata", &())?;
        let query = input.selection(&selection)?;
        let key = Key {
            deployment: store.id,
            owner: caller_digest(&req)?,
            id: request_id(input.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4),
        };
        let binding = digest(&(&input.plan_id, &input.etag))?;
        let method = AdminAction::RepairReplicationMetadata;
        if store.id.is_nil()
            || !deployment_methods(&req, &store)
                .await
                .contains(&"RepairLegacyReplicaMetadata")
        {
            return Err(unavailable());
        }
        if input.validate_only {
            let reader = Reader::new(&mut req, method, Some(&query.bucket), &query.prefix).await?;
            let plan = Plan::inspect(&reader, key, query, &input.etag, binding).await?;
            return owned_json_response(StatusCode::OK, &plan.row.render(true)?);
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut worker = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), key.lock(), move |lock| async move {
                let reader = Reader::new(&mut req, method, Some(&query.bucket), &query.prefix).await?;
                if !Arc::ptr_eq(&reader.store, &store) || caller_digest(reader.req)? != key.owner {
                    return Err(s3_error!(AccessDenied));
                }
                if let Some((mut row, revision)) = key.read(&store).await? {
                    if row.binding != binding {
                        return Err(request_id_reused());
                    }
                    row.authorize(reader.req, &store).await?;
                    if row.finished.is_none() {
                        row.interrupt();
                        row.save(&store, &lock, Some(revision)).await?;
                    }
                    return row.render(false);
                }
                let plan = Plan::inspect(&reader, key, query, &input.etag, binding).await?;
                let revision = plan.row.save(&store, &lock, None).await?;
                if plan.row.finished.is_some() {
                    return plan.row.render(false);
                }
                let _ = tx.send(plan.row.render(false)?);
                plan.execute(&reader, &lock, revision).await
            })
            .await
            .map_err(|_| unavailable())?
        });
        let operation = tokio::select! {
            biased;
            result=&mut worker=>result,
            admitted=rx=>match admitted{
                Ok(operation)=> return owned_json_response(StatusCode::ACCEPTED,&operation),
                Err(_)=>worker.await,
            },
        }
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &operation)
    }
}

pub(in crate::admin::handlers) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix("repair-legacy-replica-metadata-").and_then(canonical_id) else {
        return Ok(None);
    };
    visible(req, store, id, None).await
}
