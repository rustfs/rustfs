// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Same-deployment object transfers use the native S3 mutation paths. A receipt
//! is durable before publication, and a confirmed copy is never attempted again.

mod access;
mod multipart;
mod receipt;
#[cfg(test)]
mod tests;

use super::admin_v5::{deployment_methods, read_json_body_with_validated_query};
use super::bucket_settings_v5::{authenticate_settings_request, named_fields, present_value};
use super::inspection_v5::Inspect;
use super::operation_claims_v5::caller_digest;
use super::pagination_v5::parse_query;
use super::upload_v5::{canonical_id, request_id_reused};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::{metadata_sys::BucketSettingsSnapshot, utils::check_valid_bucket_name_strict};
use crate::admin::utils::owned_json_response;
use crate::app::RequestEnvelope;
use crate::app::object::shared::{local_replication_delete_code, s3_response_version_id};
use crate::app::object_usecase::{CopyObjectWriteInput, DefaultObjectUsecase};
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{
    ECStore, StorageObjectInfo, StorageObjectOptions, ecstore_error::Error as StorageError, ecstore_object::WriteCommitGuard,
    is_err_object_not_found, is_err_version_not_found, with_config_object_write_lock,
};
use http::{HeaderMap, HeaderValue, Method, StatusCode};
use matchit::Params;
use receipt::{Key, Receipt, State};
pub(super) use receipt::{list_ids, visible};
use rustfs_gateway_types::CopySourceValue;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use time::OffsetDateTime;
use uuid::Uuid;

pub(super) struct CreateObjectTransferV5Handler;

const METHOD: &str = "object-transfer";
const SINGLE_COPY_LIMIT: u64 = 64 * 1024 * 1024;

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    request_id: String,
}

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub(super) struct ObjectRef {
    pub(super) bucket: String,
    pub(super) object: String,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    pub(super) version_id: Option<String>,
}

impl ObjectRef {
    pub(super) fn selector(&self) -> Inspect {
        Inspect {
            object: self.object.clone(),
            version_id: self.version_id.clone(),
        }
    }

    pub(super) fn validate(&self) -> S3Result<()> {
        check_valid_bucket_name_strict(&self.bucket).map_err(|_| s3_error!(InvalidBucketName))?;
        self.selector().validate(&self.bucket)?;
        if self.object.starts_with('/') || self.object.ends_with('/') || self.object.len() > 1024 {
            return Err(s3_error!(InvalidArgument, "expected one file key"));
        }
        Ok(())
    }

    pub(super) fn copy_source(&self) -> CopySourceValue {
        CopySourceValue::Bucket {
            bucket: self.bucket.clone(),
            key: self.object.clone(),
            version_id: self.version_id.clone(),
        }
    }
}

#[derive(Clone, Copy, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "UPPERCASE")]
enum Mode {
    Copy,
    Move,
}

#[derive(Clone, Deserialize, Serialize, Eq, PartialEq)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Plan {
    #[serde(deserialize_with = "named_fields")]
    source: ObjectRef,
    #[serde(deserialize_with = "named_fields")]
    destination: ObjectRef,
    mode: Mode,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    expected_source_content_etag: Option<String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    source_revision: Option<String>,
    #[serde(default, deserialize_with = "present_value", skip_serializing_if = "Option::is_none")]
    destination_bucket_etag: Option<String>,
}

impl Plan {
    fn validate(&self) -> S3Result<()> {
        self.source.validate()?;
        self.destination.validate()?;
        if self.destination.version_id.is_some()
            || (self.source.bucket == self.destination.bucket && self.source.object == self.destination.object)
            || [&self.source_revision, &self.destination_bucket_etag]
                .into_iter()
                .flatten()
                .any(|condition| {
                    condition.is_empty() || condition.len() > 128 || !condition.bytes().all(|byte| byte.is_ascii_graphic())
                })
            || self
                .expected_source_content_etag
                .as_ref()
                .is_some_and(|tag| tag.is_empty() || tag.len() > 128 || !tag.bytes().all(|byte| byte.is_ascii_graphic()))
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }
}

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn precondition() -> S3Error {
    s3_error!(PreconditionFailed)
}

#[async_trait::async_trait]
impl Operation for CreateObjectTransferV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let query: Query = parse_query(req.uri().query())?;
        let id = canonical_id(&query.request_id).ok_or_else(|| s3_error!(InvalidArgument))?;
        let plan: Plan = read_json_body_with_validated_query(&mut req, 64 * 1024).await?;
        plan.validate()?;
        if !crate::admin::route_table::is_object_api_path(req.uri().path())
            && (plan.source_revision.is_some() || plan.destination_bucket_etag.is_some())
        {
            return Err(s3_error!(InvalidArgument));
        }
        let key = Key::new(&req, &store, id)?;
        // A running transfer may hold the claim longer than the lock timeout.
        // Reject revoked callers before waiting and recheck after acquiring it.
        plan.authorize(&req).await?;
        let (tx, rx) = tokio::sync::oneshot::channel();
        // Keep the same distributed claim across admission and execution. The
        // storage task, including multipart cleanup, survives an HTTP disconnect.
        let mut worker = spawn_detached_mutation_owner(async move {
            with_config_object_write_lock(store.clone(), key.lock(), move |guard| async move {
                let copy = plan.authorize(&req).await?;
                let existing = key.read(&store).await?;
                if let Some((record, _)) = &existing {
                    if record.plan != plan {
                        return Err(request_id_reused());
                    }
                    if record.finished.is_some() {
                        record.check_buckets(&store).await?;
                        return record.render();
                    }
                }
                let enabled = if crate::admin::route_table::is_object_api_path(req.uri().path()) {
                    super::admin_v5::object_writes_available(&req, &store, "CreateObjectTransfer").await
                } else {
                    deployment_methods(&req, &store).await.contains(&"CreateObjectTransfer")
                };
                if !enabled {
                    return Err(unavailable());
                }
                let (mut row, revision) = match existing {
                    Some(existing) => existing,
                    None => {
                        let row = Receipt::admit(key, plan, &req, &store, &copy).await?;
                        let revision = row.save(&store, &guard, None).await?;
                        (row, revision)
                    }
                };
                let _ = tx.send(row.render()?);
                row.execute(&req, &store, &guard, revision, copy).await?;
                row.render()
            })
            .await
            .map_err(|_| unavailable())?
        });
        let op = tokio::select! {
            biased;
            result = &mut worker => result,
            admitted = rx => match admitted {
                Ok(pending) => return owned_json_response(StatusCode::ACCEPTED, &pending),
                Err(_) => worker.await,
            }
        }
        .map_err(|_| unavailable())??;
        owned_json_response(StatusCode::OK, &op)
    }
}

impl Receipt {
    async fn execute(
        &mut self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        mut revision: String,
        copy: RequestEnvelope,
    ) -> S3Result<()> {
        // A lost process between publication and its durable receipt cannot
        // identify a replacement at the destination. Never copy or delete on
        // the strength of just a matching name or content ETag.
        if matches!(self.state, State::Publishing | State::Aborting) {
            let state = if self.state == State::Publishing {
                State::Unconfirmed
            } else {
                State::Failed
            };
            self.abort(req).await?;
            return self.finish(store, guard, revision, state).await;
        }
        if self.state == State::Deleting {
            return self.finish(store, guard, revision, State::DeleteUnconfirmed).await;
        }
        if self.state == State::Pending {
            let result = self.publish(req, store, guard, &mut revision, copy).await;
            match result {
                Ok((version, body)) => {
                    self.destination_version = version;
                    self.destination_body = body;
                }
                Err(error) => {
                    let state = if error.code() == &S3ErrorCode::PreconditionFailed {
                        State::Conflict
                    } else {
                        State::Failed
                    };
                    if self.upload_id.is_some() {
                        // A failed cleanup is itself resumable. Do not let a retry
                        // create a second upload or publish the aborted staging set.
                        self.state = State::Aborting;
                        revision = self.save(store, guard, Some(revision)).await?;
                        self.abort(req).await?;
                    }
                    return self.finish(store, guard, revision, state).await;
                }
            }
            if self.plan.mode == Mode::Copy {
                return self.finish(store, guard, revision, State::Complete).await;
            }
            self.state = State::Copied;
            revision = self.save(store, guard, Some(revision)).await?;
        }
        // Reauthorize the delete after the copy. A new write with identical
        // content must be retained as well, even when its ETag is unchanged.
        let Ok(delete) = self.plan.delete_request(req).await else {
            return self.finish(store, guard, revision, State::Retained).await;
        };
        if self.check_buckets(store).await.is_err() || !self.destination_present(store).await {
            return self.finish(store, guard, revision, State::Retained).await;
        }
        self.state = State::Deleting;
        revision = self.save(store, guard, Some(revision)).await?;
        let src = &self.plan.source;
        let deletion = DefaultObjectUsecase::with_context(app_context_from_envelope(req.envelope()))
            .execute_guarded_delete_object_fields(
                delete,
                src.bucket.clone(),
                src.object.clone(),
                src.version_id.clone(),
                self.source_bucket,
                self.source_revision,
            )
            .await;
        let state = if deletion.is_ok() { State::Complete } else { State::Retained };
        self.finish(store, guard, revision, state).await
    }

    async fn publish(
        &mut self,
        req: &AdminRequest,
        store: &Arc<ECStore>,
        guard: &WriteCommitGuard,
        revision: &mut String,
        copy: RequestEnvelope,
    ) -> S3Result<(Option<String>, Option<Uuid>)> {
        self.check_generation(&copy)?;
        let info = self.plan.source_info(store, self.source_bucket, &copy).await?;
        if info.deletion_revision(self.source_bucket) != Some(self.source_revision) {
            return Err(precondition());
        }
        if self.size > SINGLE_COPY_LIMIT {
            let mut tagged = copy;
            crate::storage::access_owned::object_commit::authorize_copy_object_tags(
                &mut tagged,
                self.plan.source.source_facts(),
                true,
                &info.user_tags,
                &info.user_tags,
            )
            .await?;
            return self.multipart(req, store, guard, revision, &info).await;
        }
        self.mark_publishing(store, guard, revision).await?;
        let target = &self.plan.destination;
        let input = CopyObjectWriteInput {
            bucket: target.bucket.clone(),
            key: target.object.clone(),
            copy_source: Some(self.plan.source.copy_source()),
            ..Default::default()
        };
        let mut envelope = copy;
        envelope.transfer_source_revision = Some(self.source_revision);
        let (output, body) = DefaultObjectUsecase::with_context(app_context_from_envelope(req.envelope()))
            .execute_transfer_copy(envelope, input)
            .await?;
        Ok((output.version_id, body))
    }
}

pub(super) async fn get(req: &AdminRequest, store: &Arc<ECStore>, name: &str) -> S3Result<Option<Value>> {
    let Some(id) = name.strip_prefix("object-transfer-").and_then(canonical_id) else {
        return Ok(None);
    };
    visible(req, store, id, None).await
}
