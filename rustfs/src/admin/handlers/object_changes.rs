// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Object writes use the caller's native S3 authorization and mutation paths.
//! A retry may confirm a publication, but it cannot publish a second version.

mod protection;
mod restore;
#[cfg(test)]
mod tests;

use super::admin_v5::read_json_body;
use super::bucket_settings_v5::{authenticate_settings_request, named_fields, present_value};
use super::bucket_summaries_v5::bucket_etag;
use super::inspection_v5::{bind_tag_conditions, project_lock, revision};
use super::mutation_receipt_v5::{Admission, ObjectReplay, Permit, Request};
use super::object_transfer_v5::ObjectRef;
use super::object_versions_v5::version_revision;
use super::upload_v5::canonical_id;
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::app_context_from_envelope;
use crate::admin::storage_api::bucket::utils::check_valid_bucket_name_strict;
use crate::admin::utils::owned_json_response;
use crate::app::RequestEnvelope;
use crate::app::object::shared::s3_response_version_id;
use crate::app::object_usecase::{CopyObjectWriteInput, DefaultObjectUsecase, PutObjectWriteInput};
use crate::storage::access_owned::object_write::{PutObjectAuthorization, authorize_put_object};
use crate::storage::authorization::apply_bucket_generation_guard;
use crate::storage::helper::spawn_detached_mutation_owner;
use crate::storage::storage_api::{ECStore, StorageObjectInfo, StorageObjectOptions};
use http::{HeaderMap, HeaderValue, Method, StatusCode, header::IF_NONE_MATCH};
use matchit::Params;
use protection::Protection;
use restore::Restore;
use rustfs_gateway_stream::Body;
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use rustfs_utils::http::try_get_consistent_str;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use time::{UtcOffset, format_description::well_known::Rfc3339};
use uuid::Uuid;

pub(crate) struct CreateEmptyObjectHandler;
pub(crate) struct RestoreObjectVersionHandler;
pub(crate) struct UpdateObjectProtectionHandler;

fn unavailable() -> S3Error {
    s3_error!(ServiceUnavailable)
}

fn precondition() -> S3Error {
    s3_error!(PreconditionFailed)
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "UPPERCASE")]
enum Kind {
    File,
    Folder,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum WritePolicy {
    CreateOnly,
    Overwrite,
}

#[derive(Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Empty {
    object: String,
    kind: Kind,
    request_id: String,
    #[serde(default, deserialize_with = "present_value")]
    bucket_etag: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    if_none_match: Option<String>,
    #[serde(default, deserialize_with = "present_value")]
    write_policy: Option<WritePolicy>,
}

impl Empty {
    fn validate(&self) -> S3Result<()> {
        if (self.kind == Kind::Folder) != self.object.ends_with('/')
            || self
                .if_none_match
                .as_deref()
                .is_some_and(|value| value != "*" || self.write_policy == Some(WritePolicy::Overwrite))
            || self.bucket_etag.as_ref().is_some_and(|value| !valid_condition(value))
        {
            return Err(s3_error!(InvalidArgument));
        }
        Ok(())
    }

    async fn authorize(&self, req: &AdminRequest, target: &ObjectRef) -> S3Result<RequestEnvelope> {
        let mut headers = HeaderMap::new();
        headers.insert(http::header::CONTENT_LENGTH, HeaderValue::from_static("0"));
        if self.write_policy != Some(WritePolicy::Overwrite) {
            headers.insert(IF_NONE_MATCH, HeaderValue::from_static("*"));
        }
        let mut put = target.request(req, Method::PUT, "", headers)?;
        authorize_put_object(
            &mut put,
            req.envelope().server_context().ok_or_else(unavailable)?,
            PutObjectAuthorization {
                bucket: &target.bucket,
                key: &target.object,
                version_id: None,
                retain_until: None,
                specific_etag: false,
                legal_hold: false,
                retention: false,
                post: false,
            },
            |_| Ok(()),
        )
        .await?;
        Ok(put)
    }

    async fn publish(&self, context: &Context, put: RequestEnvelope) -> S3Result<StorageObjectInfo> {
        let attempt = put.admin_publication_id.ok_or_else(unavailable)?;
        let input = PutObjectWriteInput {
            bucket: context.target.bucket.clone(),
            key: self.object.clone(),
            body: Some(Body::from_bytes(bytes::Bytes::new())),
            content_length: Some(0),
            content_type: Some(
                if self.kind == Kind::Folder {
                    "application/x-directory"
                } else {
                    "application/octet-stream"
                }
                .to_owned(),
            ),
            ..Default::default()
        };
        let output = DefaultObjectUsecase::with_context(app_context_from_envelope(context.req.envelope()))
            .execute_put_object(put, input)
            .await?;
        context.confirm(output.version_id, attempt, false).await
    }
}

fn valid_condition(value: &str) -> bool {
    !value.is_empty() && value.len() <= 128 && value.bytes().all(|byte| byte.is_ascii_graphic())
}

#[derive(Serialize)]
enum Change {
    Empty(Empty),
    Restore(Restore),
    Protection(Protection),
}

impl Change {
    fn method(&self) -> &'static str {
        match self {
            Self::Empty(_) => "CreateEmptyObject",
            Self::Restore(_) => "RestoreObjectVersion",
            Self::Protection(_) => "UpdateObjectProtection",
        }
    }

    fn id(&self) -> &str {
        match self {
            Self::Empty(input) => &input.request_id,
            Self::Restore(input) => &input.request_id,
            Self::Protection(input) => &input.request_id,
        }
    }

    fn target(&self, bucket: &str) -> S3Result<ObjectRef> {
        if canonical_id(self.id()).is_none() {
            return Err(s3_error!(InvalidArgument));
        }
        let (object, version_id) = match self {
            Self::Empty(input) => {
                input.validate()?;
                (&input.object, None)
            }
            Self::Restore(input) => {
                input.validate()?;
                (&input.object, Some(input.version_id.clone()))
            }
            Self::Protection(input) => {
                input.validate()?;
                (&input.object, input.version_id.clone())
            }
        };
        let target = ObjectRef {
            bucket: bucket.to_owned(),
            object: object.clone(),
            version_id,
        };
        target.selector().validate(bucket)?;
        Ok(target)
    }

    async fn execute(self, mut req: AdminRequest, bucket: String) -> S3Result<Value> {
        let target = self.target(&bucket)?;
        let store = authenticate_settings_request(&mut req).await?;
        crate::bucket_engine::dispatch::refuse_unrouted(&bucket, self.method())?;
        let mut write = match &self {
            Self::Empty(input) => input.authorize(&req, &target).await?,
            Self::Restore(_) => {
                target
                    .authorize_copy_to(
                        &req,
                        &ObjectRef {
                            version_id: None,
                            ..target.clone()
                        },
                        false,
                    )
                    .await?
            }
            Self::Protection(input) => input.authorize(&req, &target).await?,
        };
        let mut options = StorageObjectOptions::default();
        apply_bucket_generation_guard(&write, &bucket, &mut options)?;
        let incarnation = options
            .expected_bucket_incarnation_id
            .filter(|id| !id.is_nil())
            .ok_or_else(unavailable)?;
        // Validate the instance and engine even on replay. A newly created
        // bucket with the same name never inherits an old request.
        target.options(&store, incarnation).await?;
        let request = Request::new(&req, self.method(), Some(self.id()), &(&bucket, incarnation, &self))?;
        let context = Context {
            req,
            target,
            store,
            incarnation,
        };
        if let Some(replay) = request.lookup_object(&context.store).await? {
            return match replay {
                ObjectReplay::Complete(value) => self.render(&context, value, None).await,
                ObjectReplay::Verify(pending) => {
                    let protection = matches!(&self, Self::Protection(_));
                    let version_id = if protection { context.target.version_id.clone() } else { None };
                    let info = context.confirm(version_id, pending.object_attempt()?, protection).await?;
                    self.record(&context, pending, info).await
                }
            };
        }
        match &self {
            Self::Empty(input) => {
                if let Some(etag) = &input.bucket_etag
                    && *etag != bucket_etag(context.store.id, &bucket, incarnation)
                {
                    return Err(precondition());
                }
            }
            Self::Restore(input) => input.prepare(&context, &mut write).await?,
            Self::Protection(input) => input.prepare(&context, &mut write).await?,
        }
        let permit = match request.begin(&context.store).await? {
            Admission::Fresh(permit) => permit,
            Admission::Replay(value) => return self.render(&context, value, None).await,
        };
        write.admin_publication_id = Some(permit.object_attempt()?);
        let committed = match &self {
            Self::Empty(input) => input.publish(&context, write).await,
            Self::Restore(input) => input.publish(&context, write).await,
            Self::Protection(input) => input.publish(&context, write).await,
        };
        match committed {
            Ok(info) => self.record(&context, permit, info).await,
            Err(error) => {
                // An I/O error may follow a successful publication. Keep that
                // claim pending until another node can prove the result.
                if let Some(code) = terminal_failure(error.code()) {
                    permit.finish(&json!({"failure":code})).await?;
                }
                Err(error)
            }
        }
    }

    async fn record(&self, context: &Context, permit: Permit, info: StorageObjectInfo) -> S3Result<Value> {
        let key = &context.target.object;
        let mut value = json!({"object":key});
        if let Some(id) = s3_response_version_id(info.version_id) {
            value["versionId"] = json!(id);
        }
        match self {
            Self::Protection(input) => {
                // Only the selected section token is durable. Read permissions
                // for actual values are evaluated again on each replay.
                value["revision"] = json!(input.token(context.incarnation, &info)?);
            }
            _ => {
                value["revision"] = json!(revision(context.incarnation, key, &info)?);
                let size = u64::try_from(info.get_actual_size().map_err(|_| unavailable())?).map_err(|_| unavailable())?;
                value["sizeBytes"] = json!(size.to_string());
                value["lastModified"] = json!(
                    info.mod_time
                        .and_then(|time| time.checked_to_offset(UtcOffset::UTC))
                        .and_then(|time| time.format(&Rfc3339).ok())
                        .ok_or_else(unavailable)?
                );
            }
        }
        permit.finish(&value).await?;
        self.render(context, value, None).await
    }

    async fn render(&self, context: &Context, value: Value, info: Option<&StorageObjectInfo>) -> S3Result<Value> {
        if let Some(code) = value.get("failure") {
            return Err(match code.as_str() {
                Some("PreconditionFailed") => precondition(),
                Some("AccessDenied") => s3_error!(AccessDenied),
                Some("InvalidArgument") => s3_error!(InvalidArgument),
                Some("InvalidRequest") => s3_error!(InvalidRequest),
                Some("NoSuchVersion") => s3_error!(NoSuchVersion),
                Some("NoSuchKey") => s3_error!(NoSuchKey),
                _ => unavailable(),
            });
        }
        if let Self::Protection(input) = self {
            return input.render(context, value, info).await;
        }
        Ok(value)
    }
}

fn terminal_failure(code: &S3ErrorCode) -> Option<&'static str> {
    match code {
        S3ErrorCode::PreconditionFailed => Some("PreconditionFailed"),
        S3ErrorCode::AccessDenied => Some("AccessDenied"),
        S3ErrorCode::InvalidArgument => Some("InvalidArgument"),
        S3ErrorCode::InvalidRequest => Some("InvalidRequest"),
        S3ErrorCode::NoSuchVersion => Some("NoSuchVersion"),
        S3ErrorCode::NoSuchKey => Some("NoSuchKey"),
        _ => None,
    }
}

struct Context {
    req: AdminRequest,
    target: ObjectRef,
    store: Arc<ECStore>,
    incarnation: Uuid,
}

impl Context {
    async fn confirm(&self, version_id: Option<String>, attempt: Uuid, protection: bool) -> S3Result<StorageObjectInfo> {
        let proof = self
            .store
            .read_admin_publication(&self.target.bucket, &self.target.object, self.incarnation, attempt)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(unavailable)?;
        if version_id
            .as_deref()
            .is_some_and(|id| s3_response_version_id(proof.version_id).as_deref().unwrap_or("null") != id)
        {
            return Err(unavailable());
        }
        verify_attempt(
            &proof,
            if protection {
                "admin-protection-id"
            } else {
                "admin-publication-id"
            },
            attempt,
        )?;
        Ok(proof)
    }
}

fn verify_attempt(info: &StorageObjectInfo, suffix: &str, attempt: Uuid) -> S3Result<()> {
    let stored = try_get_consistent_str(&info.user_defined, suffix).map_err(|_| unavailable())?;
    if attempt.is_nil() || stored != Some(attempt.to_string().as_str()) {
        return Err(unavailable());
    }
    Ok(())
}

async fn run(req: AdminRequest, params: Params<'_, '_>, change: Change) -> S3Result<AdminResponse> {
    let bucket = params.get("bucket").ok_or_else(|| s3_error!(InvalidBucketName))?;
    check_valid_bucket_name_strict(bucket).map_err(|_| s3_error!(InvalidBucketName))?;
    let bucket = bucket.to_owned();
    let result = spawn_detached_mutation_owner(async move { Box::pin(change.execute(req, bucket)).await })
        .await
        .map_err(|_| unavailable())??;
    owned_json_response(StatusCode::OK, &result)
}

#[async_trait::async_trait]
impl Operation for CreateEmptyObjectHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let input = read_json_body(&mut req).await?;
        run(req, params, Change::Empty(input)).await
    }
}

#[async_trait::async_trait]
impl Operation for RestoreObjectVersionHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let input = read_json_body(&mut req).await?;
        run(req, params, Change::Restore(input)).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdateObjectProtectionHandler {
    async fn call(&self, mut req: AdminRequest, params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let input = read_json_body(&mut req).await?;
        run(req, params, Change::Protection(input)).await
    }
}
