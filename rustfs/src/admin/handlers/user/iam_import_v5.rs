// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Only a validated upload can be claimed. Each IAM change gets its own durable
//! intent. Neither response loss nor a worker restart grants a second attempt.

mod archive;
mod receipt;
#[cfg(test)]
mod tests;

use crate::admin::handlers::admin_v5::{
    deployment_methods, etag_mismatch, read_json_body_with_validated_query, single_node_deployment,
};
use crate::admin::handlers::bucket_settings_v5::present_value;
use crate::admin::handlers::groups_v5::{batch, standalone_write};
use crate::admin::handlers::iam_directory_v5::authorize;
use crate::admin::handlers::pagination_v5::{parse_query, valid_id};
use crate::admin::handlers::upload_v5::{canonical_id, metadata::ArchiveUploads, request_id, request_id_reused};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::utils::owned_json_response;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{
    ECStore, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard, with_config_object_write_lock,
};
use http::StatusCode;
use matchit::Params;
use receipt::{Category, Key, Outcome, Receipt};
pub(in crate::admin::handlers) use receipt::{get, list_ids, visible};
use rustfs_policy::policy::action::AdminAction;
use rustfs_s3_types::{S3Error, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

pub(in crate::admin::handlers) struct CreateIamImportV5Handler;

const PREFIX: &str = "create-iam-import-";
const LIMIT: usize = 4096;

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

fn digest(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|ch| matches!(ch,b'0'..=b'9'|b'a'..=b'f'))
}

// The prefix locates a preview under this owner, the full value must match
// that record. Only a successful validation returns the opaque plan.
fn preview_id(value: &str) -> Option<Uuid> {
    if !digest(value) {
        return None;
    }
    Uuid::try_parse(&value[..32]).ok().filter(|id| !id.is_nil())
}

pub(in crate::admin::handlers) fn operation_id(name: &str) -> Option<Uuid> {
    name.strip_prefix(PREFIX).and_then(canonical_id)
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable, "IAM import unavailable")
}

impl Import {
    async fn replay(&self, req: &mut AdminRequest, uploads: &ArchiveUploads, upload: Uuid, receipt: Receipt) -> S3Result<Value> {
        uploads.reauthorize(req).await?;
        let store = uploads.store();
        if !deployment_methods(req, store).await.contains(&"CreateIamImport")
            || !crate::site_replication::site_replication_inactive_on(store.clone()).await?
        {
            return Err(unavailable());
        }
        if !receipt.matches(self, upload) {
            return Err(request_id_reused());
        }
        get(req, store, receipt.key.id).await?.render()
    }

    fn upload_id(&self) -> S3Result<Uuid> {
        match (self.validate_only, self.plan_id.as_deref()) {
            (true, None) => {}
            (false, Some(plan)) if preview_id(plan).is_some() => {}
            _ => return Err(s3_error!(InvalidArgument, "provide planId only when applying a validated IAM import")),
        }
        self.upload
            .strip_prefix("uploads/")
            .and_then(canonical_id)
            .ok_or_else(|| s3_error!(InvalidArgument, "expected an IAM upload"))
    }
}

struct Plan {
    receipt: Receipt,
    changes: Vec<archive::Change>,
}

// An import may stop after any row. Publish its effect before recording
// success, including when the local write may only have partially committed.
async fn confirm_change((outcome, changed): (Outcome, bool), revocation: impl Future<Output = S3Result<()>>) -> Outcome {
    if changed && revocation.await.is_err() {
        return Outcome::Unconfirmed;
    }
    outcome
}

impl Plan {
    async fn inspect(
        req: &mut AdminRequest,
        uploads: &ArchiveUploads,
        key: Key,
        input: Import,
        upload: Uuid,
        worker: Uuid,
    ) -> S3Result<Self> {
        let previous = if let Some(id) = input.plan_id.as_deref().and_then(preview_id) {
            let preview = Key { id, ..key }.load(uploads.store()).await?.ok_or_else(etag_mismatch)?.0;
            if !preview.validate_only || preview.upload != upload || input.plan_id.as_ref() != Some(&preview.plan) {
                return Err(etag_mismatch());
            }
            Some(preview)
        } else {
            None
        };
        let archive = uploads.read(req, upload).await?;
        let body = archive.body;
        let mut changes = tokio::task::spawn_blocking(move || archive::parse(&body))
            .await
            .map_err(|_| unavailable())??;
        let entries = archive::inspect(req, &mut changes).await?;
        let now = OffsetDateTime::now_utc();
        let mut receipt = Receipt {
            key,
            upload,
            revision: archive.revision,
            sha256: archive.digest,
            entries,
            worker,
            plan: input
                .plan_id
                .unwrap_or_else(|| format!("{}{}", key.id.simple(), Uuid::new_v4().simple())),
            validate_only: input.validate_only,
            created: now,
            updated: now,
        };
        if let Some(previous) = previous {
            if !previous.confirms(&receipt) {
                return Err(etag_mismatch());
            }
            for (_, state) in &mut receipt.entries {
                *state = Outcome::Pending
            }
        }
        Ok(Self { receipt, changes })
    }

    async fn execute(
        mut self,
        req: &mut AdminRequest,
        uploads: &ArchiveUploads,
        lock: &WriteCommitGuard,
        mut revision: String,
    ) -> S3Result<Value> {
        let store = uploads.store();
        for (index, change) in self.changes.into_iter().enumerate() {
            self.receipt.entries[index].1 = Outcome::Applying;
            self.receipt.updated = OffsetDateTime::now_utc();
            revision = self.receipt.save(store, lock, Some(revision)).await?;
            // A prior entry may have modified the importer's own permissions.
            if uploads.reauthorize(req).await.is_err() {
                self.receipt.entries[index].1 = Outcome::Failed;
                self.receipt.interrupt();
            } else {
                let iam = authorize(req, AdminAction::ImportIAMAction).await?;
                if lock.is_lock_lost() {
                    return Err(unavailable());
                }
                let caller = req
                    .req_info()
                    .and_then(|info| info.cred.as_ref())
                    .ok_or_else(|| s3_error!(AccessDenied))?;
                let app = app_context_from_envelope(req.envelope()).ok_or_else(unavailable)?;
                let root = app.action_credentials().get().ok_or_else(unavailable)?;
                let outcome = rustfs_iam::sys::with_scoped_root_credentials(Some(root), change.apply(&iam, caller)).await;
                let outcome =
                    confirm_change(outcome, crate::app::express_usecase::revoke_express_iam_policy_cluster_wide(Some(&app)))
                        .await;
                self.receipt.entries[index].1 = outcome;
                if outcome != Outcome::Applied {
                    // Subsequent items can depend on a policy, user or group that
                    // is no longer known to have been created.
                    self.receipt.interrupt();
                }
            }
            self.receipt.updated = OffsetDateTime::now_utc();
            revision = self.receipt.save(store, lock, Some(revision)).await?;
            if self.receipt.done() {
                break;
            }
        }
        uploads.reauthorize(req).await?;
        self.receipt.render()
    }
}

#[async_trait::async_trait]
impl Operation for CreateIamImportV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let uploads = ArchiveUploads::authenticate_iam(&mut req).await?;
        let store = uploads.store().clone();
        let query: Query = parse_query(req.uri().query())?;
        let input: Import = read_json_body_with_validated_query(&mut req, 16 * 1024).await?;
        let upload = input.upload_id()?;
        let key = Key {
            deployment: store.id,
            owner: batch::owner(&req).await?,
            id: request_id(query.request_id.as_deref())?.unwrap_or_else(Uuid::new_v4),
        };
        if store.id.is_nil() || !deployment_methods(&req, &store).await.contains(&"CreateIamImport") {
            return Err(unavailable());
        }
        authorize(&req, AdminAction::ImportIAMAction).await?;
        let published = receipt::PUBLISHED.notified();
        if let Some((receipt, _)) = key.load(&store).await? {
            let operation = input.replay(&mut req, &uploads, upload, receipt).await?;
            return owned_json_response(StatusCode::OK, &operation);
        }
        let (tx, rx) = tokio::sync::oneshot::channel();
        let mut task = spawn_detached_mutation_owner(async move {
            let guards = tokio::select! {
                biased;
                receipt = key.wait_for_claim(&store, published) => {
                    return input.replay(&mut req, &uploads, upload, receipt?).await;
                }
                result = standalone_write(store.clone()) => match result {
                    Ok(guards) => guards,
                    Err(error) => {
                        // The lock deadline can race with publication.
                        let Some((receipt, _)) = key.load(&store).await? else { return Err(error) };
                        return input.replay(&mut req, &uploads, upload, receipt).await;
                    }
                },
            };
            with_config_object_write_lock(store.clone(), uploads.lock(), move |lock| async move {
                let _guards = guards;
                if let Some((receipt, _)) = key.load(&store).await? {
                    return input.replay(&mut req, &uploads, upload, receipt).await;
                }
                uploads.reauthorize(&mut req).await?;
                let worker = batch::Worker::reserve()?;
                let plan = Plan::inspect(&mut req, &uploads, key, input, upload, worker.id()).await?;
                uploads.reauthorize(&mut req).await?;
                let revision = plan.receipt.save(&store, &lock, None).await?;
                if plan.receipt.validate_only {
                    return plan.receipt.render();
                }
                uploads.consume(&mut req, upload, plan.receipt.revision).await?;
                let _ = tx.send(plan.receipt.render()?);
                plan.execute(&mut req, &uploads, &lock, revision).await
            })
            .await
            .map_err(|_| unavailable())?
        });
        let operation = tokio::select! {
            biased;
            result=&mut task=>result,
            admitted=rx=>match admitted{
                Ok(operation)=>return owned_json_response(StatusCode::ACCEPTED,&operation),
                Err(_)=>task.await,
            }
        }
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &operation)
    }
}
