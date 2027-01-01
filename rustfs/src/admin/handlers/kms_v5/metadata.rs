// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Metadata changes are available only where the provider itself can check
//! the observed key revision and modify its labels under one write lock.

use super::{
    AdminRequest, AdminResourceScope, AdminResponse, KmsAdminAudit, KmsAdminOperation, KmsServiceStatus, Operation,
    app_context_from_envelope, authenticate_settings_request, authorize_authenticated_admin_envelope_with_context_and_scope,
    keys::{encode_id, key_id, state_name},
    write::{refusal, reply},
};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, read_json_body_with_validated_query, read_limited_json_body, valid_etag},
    bucket_settings_v5::present_request_id,
    mutation_receipt_v5::{Admission, Request},
    pagination_v5::parse_query,
    recovery_identity,
};
use crate::admin::runtime_sources::AppContext;
use matchit::Params;
use rustfs_kms::{KeyMetadata, KeyMetadataEdit, KmsBackend, KmsError, service_manager::KmsAdminSnapshot};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;

const BODY_LIMIT: usize = 16 * 1024;

#[derive(Clone, Copy)]
pub(in crate::admin::handlers) enum KmsMetadataV5Handler {
    Update,
    AddTags,
    RemoveTags,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Query {
    update_mask: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Update {
    name: String,
    etag: String,
    description: String,
}

#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Tag {
    key: String,
    value: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct AddTags {
    etag: String,
    tags: Vec<Tag>,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct RemoveTags {
    etag: String,
    tag_keys: Vec<String>,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

#[derive(Serialize)]
enum Change {
    Description(Option<String>),
    Add(Vec<Tag>),
    Remove(Vec<String>),
}

fn validate_keys<'a>(keys: impl Iterator<Item = &'a str>) -> S3Result<()> {
    let mut seen = BTreeSet::new();
    for key in keys {
        if key == "name"
            || key.trim().is_empty()
            || key.len() > 128
            || key.chars().any(char::is_control)
            || !seen.insert(key)
            || seen.len() > 50
        {
            return Err(s3_error!(InvalidArgument));
        }
    }
    if seen.is_empty() {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(())
}

pub(super) fn revision(etag: &str) -> S3Result<[u8; 32]> {
    if !valid_etag(etag) || etag.bytes().any(|byte| byte.is_ascii_uppercase()) {
        return Err(s3_error!(InvalidArgument));
    }
    let mut result = [0u8; 32];
    faster_hex::hex_decode(&etag.as_bytes()[1..65], &mut result).map_err(|_| s3_error!(InvalidArgument))?;
    Ok(result)
}

pub(super) fn revision_etag(revision: &[u8; 32]) -> String {
    format!("\"{}\"", faster_hex::hex_string(revision))
}

fn metadata_etag(key: &KeyMetadata) -> S3Result<String> {
    Ok(revision_etag(&key.revision().map_err(|_| s3_error!(ServiceUnavailable))?))
}

pub(super) fn receipt(key: &KeyMetadata) -> S3Result<Value> {
    // A metadata writer need not have DescribeKey. Never persist or return
    // other tag values, a description or a key impact report on this path.
    Ok(json!({
        "name":format!("kmsKeys/{}",encode_id(&key.key_id)),
        "state":state_name(&key.key_state),
        "etag":metadata_etag(key)?,
    }))
}

pub(super) fn supported(snapshot: &KmsAdminSnapshot) -> bool {
    snapshot.status == KmsServiceStatus::Running && snapshot.backend == Some(KmsBackend::Local)
}

pub(super) fn transit_deletion(snapshot: &KmsAdminSnapshot) -> bool {
    snapshot.status == KmsServiceStatus::Running && snapshot.backend == Some(KmsBackend::VaultTransit)
}

pub(in crate::admin::handlers) fn transit_deletion_available(req: &AdminRequest) -> bool {
    app_context_from_envelope(req.envelope()).is_some_and(|app| transit_deletion(&app.kms().handle().admin_snapshot(false)))
}

pub(in crate::admin::handlers) fn conditional_writes_available(req: &AdminRequest) -> bool {
    app_context_from_envelope(req.envelope()).is_some_and(|app| supported(&app.kms().handle().admin_snapshot(false)))
}

impl KmsMetadataV5Handler {
    fn details(self) -> (&'static str, &'static str, KmsAction, KmsAdminOperation) {
        match self {
            Self::Update => (
                "UpdateKmsKey",
                "",
                KmsAction::UpdateKeyDescriptionAction,
                KmsAdminOperation::UpdateKeyDescription,
            ),
            Self::AddTags => ("AddKmsKeyTags", ":addTags", KmsAction::TagResourceAction, KmsAdminOperation::TagResource),
            Self::RemoveTags => (
                "RemoveKmsKeyTags",
                ":removeTags",
                KmsAction::UntagResourceAction,
                KmsAdminOperation::UntagResource,
            ),
        }
    }
}

async fn read_metadata_change(
    handler: KmsMetadataV5Handler,
    req: &mut AdminRequest,
    id: &str,
) -> S3Result<(String, Change, Option<String>)> {
    match handler {
        KmsMetadataV5Handler::Update => {
            let query: Query = parse_query(req.uri().query())?;
            let body: Update = read_json_body_with_validated_query(req, BODY_LIMIT).await?;
            if query.update_mask != "description"
                || body.name != format!("kmsKeys/{}", encode_id(id))
                || body.description.len() > 8192
            {
                return Err(s3_error!(InvalidArgument));
            }
            let description = (!body.description.is_empty()).then_some(body.description);
            Ok((body.etag, Change::Description(description), query.request_id))
        }
        KmsMetadataV5Handler::AddTags => {
            let body: AddTags = read_limited_json_body(req, BODY_LIMIT).await?;
            validate_keys(body.tags.iter().map(|tag| tag.key.as_str()))?;
            if body
                .tags
                .iter()
                .any(|tag| tag.value.len() > 256 || tag.value.chars().any(char::is_control))
            {
                return Err(s3_error!(InvalidArgument));
            }
            Ok((body.etag, Change::Add(body.tags), body.request_id))
        }
        KmsMetadataV5Handler::RemoveTags => {
            let body: RemoveTags = read_limited_json_body(req, BODY_LIMIT).await?;
            validate_keys(body.tag_keys.iter().map(String::as_str))?;
            Ok((body.etag, Change::Remove(body.tag_keys), body.request_id))
        }
    }
}

struct Mutation {
    id: String,
    expected: [u8; 32],
    change: Change,
    audit: KmsAdminAudit,
    operation: KmsAdminOperation,
}

impl Mutation {
    async fn perform(self, app: Arc<AppContext>, request: Request) -> S3Result<Value> {
        let store = app.object_store();
        let manager = app.kms().handle();
        let mut guard = manager.admin_write().await;
        if !supported(&guard.admin_snapshot(false)) {
            self.audit.finish_with_class(self.operation, Some("service_unavailable"));
            return Err(s3_error!(PreconditionFailed));
        }
        if let Some(saved) = request.lookup(&store).await? {
            return Ok(saved);
        }
        let permit = match request.begin(&store).await? {
            Admission::Replay(saved) => return Ok(saved),
            Admission::Fresh(permit) => permit,
        };
        let additions;
        let edit = match self.change {
            Change::Description(ref text) => KeyMetadataEdit::Description(text.as_deref()),
            Change::Add(tags) => {
                additions = tags.into_iter().map(|tag| (tag.key, tag.value)).collect::<HashMap<_, _>>();
                KeyMetadataEdit::AddTags(&additions)
            }
            Change::Remove(ref names) => KeyMetadataEdit::RemoveTags(names),
        };
        let outcome = guard.update_local_key_metadata(&self.id, &self.expected, edit).await;
        drop(guard);
        let result = match outcome {
            Ok(Some(key)) => {
                self.audit.finish(self.operation, Some(&self.id), None);
                receipt(&key)?
            }
            Ok(None) => {
                let error = KmsError::invalid_operation("key metadata revision changed");
                self.audit.finish(self.operation, Some(&self.id), Some(&error));
                json!({"rejection":"ETAG_MISMATCH"})
            }
            Err(error) => {
                self.audit.finish(self.operation, Some(&self.id), Some(&error));
                refusal(&error)?
            }
        };
        permit.finish(&result).await?;
        Ok(result)
    }
}

#[async_trait::async_trait]
impl Operation for KmsMetadataV5Handler {
    async fn call(&self, mut req: AdminRequest, _: Params<'_, '_>) -> S3Result<AdminResponse> {
        let store = authenticate_settings_request(&mut req).await?;
        let (name, suffix, action, operation) = self.details();
        let id = key_id(
            req.uri()
                .path()
                .strip_suffix(suffix)
                .ok_or_else(|| s3_error!(InvalidArgument))?,
        )?;
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        let audit = KmsAdminAudit::from_envelope(req.envelope(), caller);
        let allowed = authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            caller,
            info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
            vec![Action::KmsAction(action)],
            AdminResourceScope::kms_key(&id),
        )
        .await;
        audit.gate_admin(allowed, operation, Some(&id))?;
        recovery_identity::check(req.headers(), req.uri().query(), store.id)?;
        let (etag, change, request_id) = read_metadata_change(*self, &mut req, &id).await?;
        let expected = revision(&etag)?;
        let request = Request::new(&req, name, request_id.as_deref(), &(&id, &etag, &change))?;
        if !deployment_methods(&req, &store).await.contains(&name) {
            audit.finish_with_class(operation, Some("service_unavailable"));
            return Err(s3_error!(PreconditionFailed));
        }
        let app = app_context_from_envelope(req.envelope()).ok_or_else(|| s3_error!(ServiceUnavailable))?;
        let mutation = Mutation {
            id,
            expected,
            change,
            audit,
            operation,
        };
        let result = tokio::spawn(mutation.perform(app, request))
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))??;
        reply(result)
    }
}

#[cfg(test)]
mod tests;
