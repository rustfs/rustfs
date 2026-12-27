// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! A default change and creating a key are separate outcomes. A replay never
//! starts a second provider call, even if the first result is still unknown.

use super::{Access, authorize, config_view, etag};
use crate::admin::auth::{AdminResourceScope, authorize_authenticated_admin_envelope_with_context_and_scope};
use crate::admin::handlers::{
    admin_v5::{deployment_methods, etag_mismatch, read_json_body_with_validated_query, valid_etag},
    bucket_settings_v5::present_value,
    kms_audit::{KmsAdminAudit, KmsAdminOperation},
    kms_dynamic::{broadcast_kms_config_reload_for_context, default_key::DefaultKeyWrite},
    mutation_receipt_v5::{Admission, Request},
    pagination_v5::parse_query,
    recovery_identity,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::runtime_sources::AppContext;
use crate::admin::utils::owned_json_response;
use http::StatusCode;
use matchit::Params;
use percent_encoding::{AsciiSet, NON_ALPHANUMERIC, utf8_percent_encode};
use rustfs_kms::{
    KmsBackend, KmsError, KmsServiceStatus,
    service_manager::KmsAdminWriteGuard,
    types::{CreateKeyRequest, CreateKeyResponse, KeyState, KeyUsage},
};
use rustfs_policy::policy::action::{Action, KmsAction};
use rustfs_s3_types::{S3Error, S3ErrorCode, S3Result, s3_error};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::sync::Arc;
use uuid::Uuid;

pub(in crate::admin::handlers) struct CreateKmsKeyV5Handler;
pub(in crate::admin::handlers) struct UpdateKmsConfigV5Handler;

const BODY_LIMIT: usize = 16 * 1024;
const SEGMENT: &AsciiSet = &NON_ALPHANUMERIC.remove(b'-').remove(b'_').remove(b'.').remove(b'~');

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    request_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct UpdateQuery {
    update_mask: String,
    request_id: Option<String>,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Update {
    name: String,
    etag: String,
    default_key: String,
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct Tag {
    key: String,
    value: String,
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
enum Usage {
    #[default]
    EncryptDecrypt,
    SignVerify,
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Create {
    #[serde(default)]
    key_usage: Usage,
    #[serde(default, deserialize_with = "present_value")]
    description: Option<String>,
    #[serde(default)]
    tags: Vec<Tag>,
    #[serde(default, deserialize_with = "present_value")]
    default_config_etag: Option<String>,
}

fn valid_id(id: &str) -> bool {
    !id.trim().is_empty() && id.len() <= 2048 && !matches!(id, "." | "..") && !id.chars().any(char::is_control)
}

impl Create {
    fn into_request(self) -> S3Result<CreateKeyRequest> {
        if self.tags.len() > 50
            || self.description.as_ref().is_some_and(|s| s.len() > 8192)
            || self
                .default_config_etag
                .as_deref()
                .is_some_and(|s| !valid_etag(s) || matches!(self.key_usage, Usage::SignVerify))
        {
            return Err(s3_error!(InvalidArgument));
        }
        let mut input = CreateKeyRequest {
            description: self.description,
            key_usage: match self.key_usage {
                Usage::EncryptDecrypt => KeyUsage::EncryptDecrypt,
                Usage::SignVerify => KeyUsage::SignVerify,
            },
            origin: Some("AWS_KMS".into()),
            ..Default::default()
        };
        for Tag { key, value } in self.tags {
            if key.trim().is_empty()
                || key.len() > 128
                || key.chars().any(char::is_control)
                || value.len() > 256
                || value.chars().any(char::is_control)
                || (key == "name" && !valid_id(&value))
                || input.tags.insert(key, value).is_some()
            {
                return Err(s3_error!(InvalidArgument));
            }
        }
        input.key_name = input.tags.get("name").cloned();
        Ok(input)
    }
}

enum Change {
    Create(CreateKeyRequest, Option<String>),
    Default(Update),
}

impl Change {
    async fn authorize_target(&self, req: &AdminRequest, audit: &KmsAdminAudit) -> S3Result<()> {
        let id = match self {
            Self::Create(input, _) => input.key_name.as_deref(),
            Self::Default(update) => Some(update.default_key.as_str()),
        };
        let Some(id) = id else { return Ok(()) };
        let info = req.req_info().ok_or_else(|| s3_error!(AccessDenied))?;
        let caller = info.cred.as_ref().ok_or_else(|| s3_error!(AccessDenied))?;
        let result = authorize_authenticated_admin_envelope_with_context_and_scope(
            req.envelope(),
            caller,
            info.is_owner && caller.session_token.is_empty() && !caller.is_service_account(),
            vec![Action::KmsAction(KmsAction::ConfigureAction)],
            AdminResourceScope::kms_key(id),
        )
        .await;
        match self {
            Self::Create(..) => audit.gate(result, rustfs_kms::KmsAuditOperation::CreateKey, Some(id)),
            Self::Default(_) => audit.gate_admin(result, KmsAdminOperation::Reconfigure, Some(id)),
        }
    }

    fn expected(&self) -> Option<&str> {
        match self {
            Self::Create(_, expected) => expected.as_deref(),
            Self::Default(update) => Some(&update.etag),
        }
    }

    fn preflight(&self, provider: Option<&KmsBackend>, revision: Uuid) -> S3Result<()> {
        if self.expected().is_some_and(|expected| expected != etag(revision)) {
            return Err(etag_mismatch());
        }
        match (self, provider) {
            (_, None) => Err(s3_error!(ServiceUnavailable)),
            (_, Some(KmsBackend::Static)) => Err(s3_error!(PreconditionFailed)),
            (Self::Create(input, _), Some(KmsBackend::Aws))
                if input.key_name.is_some() || input.key_usage != KeyUsage::EncryptDecrypt =>
            {
                Err(s3_error!(InvalidArgument))
            }
            _ => Ok(()),
        }
    }
}

fn created(result: &CreateKeyResponse) -> Value {
    let state = match result.key_metadata.key_state {
        KeyState::Enabled => "ENABLED",
        KeyState::Disabled => "DISABLED",
        KeyState::PendingDeletion => "PENDING_DELETION",
        KeyState::PendingImport => "PENDING_IMPORT",
        KeyState::Unavailable => "UNAVAILABLE",
    };
    json!({
        "name":format!("kmsKeys/{}", utf8_percent_encode(&result.key_id, SEGMENT)),
        "state":state,
        "keyUsage":match result.key_metadata.key_usage {
            KeyUsage::EncryptDecrypt => "ENCRYPT_DECRYPT",
            KeyUsage::SignVerify => "SIGN_VERIFY",
        }
    })
}

fn reply(result: Value) -> S3Result<AdminResponse> {
    match result.get("rejection").and_then(Value::as_str) {
        None => owned_json_response(StatusCode::OK, &result),
        Some("NOT_FOUND") => Err(s3_error!(NoSuchKey)),
        Some("INVALID_ARGUMENT") => Err(s3_error!(InvalidArgument)),
        Some("PERMISSION_DENIED") => Err(s3_error!(AccessDenied)),
        Some("FAILED_PRECONDITION") => Err(s3_error!(PreconditionFailed)),
        Some("ALREADY_EXISTS") => {
            let mut error = S3Error::new(S3ErrorCode::Custom("KmsKeyAlreadyExists".into()));
            error.set_status_code(StatusCode::CONFLICT);
            Err(error)
        }
        _ => Err(s3_error!(ServiceUnavailable)),
    }
}

// Only definitive refusals may end a provider attempt. Transport and storage
// failures can follow an external commit and must leave the claim pending.
fn refusal(error: &KmsError) -> S3Result<Value> {
    let code = match error {
        KmsError::KeyNotFound { .. } => "NOT_FOUND",
        KmsError::KeyAlreadyExists { .. } => "ALREADY_EXISTS",
        KmsError::AccessDenied { .. } => "PERMISSION_DENIED",
        KmsError::ValidationError { .. } | KmsError::InvalidKey { .. } => "INVALID_ARGUMENT",
        KmsError::InvalidOperation { .. } | KmsError::UnsupportedCapability { .. } => "FAILED_PRECONDITION",
        _ => return Err(s3_error!(ServiceUnavailable)),
    };
    Ok(json!({"rejection": code}))
}

async fn set_default(
    guard: &mut KmsAdminWriteGuard<'_>,
    write: DefaultKeyWrite,
    id: &str,
    audit: &KmsAdminAudit,
) -> Result<Uuid, KmsError> {
    let result = guard
        .set_default_key_with_persistence(id, |config, _| write.persist(config))
        .await;
    audit.finish(KmsAdminOperation::Reconfigure, None, result.as_ref().err());
    result
}

fn assignment_failure(error: &KmsError) -> Value {
    // The key already exists. This is an embedded RpcStatus, not the HTTP
    // status of the successful creation request.
    let code = match error {
        KmsError::InvalidOperation { .. } => tonic::Code::Aborted,
        _ => tonic::Code::FailedPrecondition,
    };
    json!({"state":"FAILED","error":{
        "code":code as i32,
        "message":"The key was created. Verify the default before assigning it again.",
        "details":[]
    }})
}

async fn execute(
    guard: &mut KmsAdminWriteGuard<'_>,
    change: Change,
    write: Option<DefaultKeyWrite>,
    audit: &KmsAdminAudit,
) -> S3Result<Value> {
    match change {
        Change::Create(input, _) => {
            let response = match guard.create_key_with_context(input, audit.context()).await {
                Ok(response) => response,
                Err(error) => return refusal(&error),
            };
            let mut result = created(&response);
            if let Some(write) = write {
                result["defaultAssignment"] = match set_default(guard, write, &response.key_id, audit).await {
                    Ok(revision) => json!({"state":"APPLIED","configEtag":etag(revision)}),
                    Err(error) => assignment_failure(&error),
                };
            }
            Ok(result)
        }
        Change::Default(update) => {
            let write = write.ok_or_else(|| s3_error!(ServiceUnavailable))?;
            match set_default(guard, write, &update.default_key, audit).await {
                Ok(revision) => {
                    let snapshot = guard.admin_snapshot(true);
                    let summary = snapshot.configuration.as_ref().ok_or_else(|| s3_error!(ServiceUnavailable))?;
                    Ok(config_view(summary, revision, Some(&update.default_key)))
                }
                Err(error) => refusal(&error),
            }
        }
    }
}

async fn perform(app: Arc<AppContext>, audit: KmsAdminAudit, request: Request, change: Change) -> S3Result<Value> {
    let store = app.object_store();
    let manager = app.kms().handle();
    let mut guard = manager.admin_write().await;
    // Check before the current revision: a successful replay can carry an old ETag.
    if let Some(saved) = request.lookup(&store).await? {
        return Ok(saved);
    }
    let snapshot = guard.admin_snapshot(false);
    if snapshot.status != KmsServiceStatus::Running {
        return Err(s3_error!(PreconditionFailed));
    }
    change.preflight(snapshot.backend.as_ref(), snapshot.config_revision)?;
    let write = if change.expected().is_some() {
        let config = manager.get_config().await.ok_or_else(|| s3_error!(ServiceUnavailable))?;
        Some(DefaultKeyWrite::prepare(store.clone(), &config).await?)
    } else {
        None
    };
    let permit = match request.begin(&store).await? {
        Admission::Replay(saved) => return Ok(saved),
        Admission::Fresh(permit) => permit,
    };
    let result = execute(&mut guard, change, write, &audit).await?;
    let changed = guard.admin_snapshot(false).config_revision != snapshot.config_revision;
    drop(guard);
    let saved = permit.finish(&result).await;
    if changed {
        broadcast_kms_config_reload_for_context(Some(&app)).await;
    }
    saved?;
    Ok(result)
}

async fn run(
    req: AdminRequest,
    app: Arc<AppContext>,
    audit: KmsAdminAudit,
    request: Request,
    change: Change,
) -> S3Result<AdminResponse> {
    recovery_identity::check(req.headers(), req.uri().query(), app.object_store().id)?;
    change.authorize_target(&req, &audit).await?;
    let methods = deployment_methods(&req, &app.object_store()).await;
    if (matches!(change, Change::Create(..)) && !methods.contains(&"CreateKmsKey"))
        || (change.expected().is_some() && !methods.contains(&"UpdateKmsConfig"))
    {
        return Err(s3_error!(PreconditionFailed));
    }
    // Once a signed request is admitted, losing its HTTP connection must not
    // interrupt the write between provider acceptance and receipt publication.
    let result = tokio::spawn(perform(app, audit, request, change))
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))??;
    reply(result)
}

#[async_trait::async_trait]
impl Operation for CreateKmsKeyV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, _, audit) = authorize(&mut req, Access::CreateKey).await?;
        let query: CreateQuery = parse_query(req.uri().query())?;
        let body: Create = read_json_body_with_validated_query(&mut req, BODY_LIMIT).await?;
        let request = Request::new(&req, "CreateKmsKey", Some(&query.request_id), &body)?;
        let expected = body.default_config_etag.clone();
        let change = Change::Create(body.into_request()?, expected);
        run(req, app, audit, request, change).await
    }
}

#[async_trait::async_trait]
impl Operation for UpdateKmsConfigV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (app, _, audit) = authorize(&mut req, Access::SetDefault).await?;
        let query: UpdateQuery = parse_query(req.uri().query())?;
        let body: Update = read_json_body_with_validated_query(&mut req, BODY_LIMIT).await?;
        if query.update_mask != "defaultKey"
            || body.name != "kms/config"
            || !valid_etag(&body.etag)
            || !valid_id(&body.default_key)
        {
            return Err(s3_error!(InvalidArgument));
        }
        let request = Request::new(&req, "UpdateKmsConfig", query.request_id.as_deref(), &body)?;
        run(req, app, audit, request, Change::Default(body)).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use proptest::prelude::*;

    fn input(value: Value) -> S3Result<CreateKeyRequest> {
        serde_json::from_value::<Create>(value)
            .map_err(|_| s3_error!(InvalidArgument))?
            .into_request()
    }

    #[test]
    fn create_rejects_ambiguous_tags_and_unsupported_assignment_before_admission() {
        let base = input(json!({"tags":[{"key":"name","value":"one"}]})).unwrap();
        assert_eq!(base.key_name.as_deref(), Some("one"));
        assert_eq!(base.key_usage, KeyUsage::EncryptDecrypt);
        let duplicate = json!({"tags":[{"key":"name","value":"one"},{"key":"name","value":"two"}]});
        for invalid in [
            duplicate,
            json!({"tags":[{"key":"name","value":"   "}]}),
            json!({"defaultConfigEtag":null}),
            json!({"keyUsage":"SIGN_VERIFY","defaultConfigEtag":etag(Uuid::new_v4())}),
            json!({"description":null}),
            json!({"tags":[{"key":"invalid","value":"one","other":true}]}),
            json!({"credentials":{}}),
        ] {
            assert!(input(invalid).is_err());
        }
        assert!(parse_query::<CreateQuery>(None).is_err());
        assert!(parse_query::<CreateQuery>(Some("requestId=a&requestId=b")).is_err());
        assert!(parse_query::<UpdateQuery>(Some("updateMask=defaultKey&other=value")).is_err());
        assert!(
            serde_json::from_value::<Update>(json!({
                "name":"kms/config","etag":etag(Uuid::new_v4()),"defaultKey":"a","provider":"LOCAL"
            }))
            .is_err()
        );
    }

    #[test]
    fn default_preconditions_are_checked_before_the_provider_call() {
        let rev = Uuid::new_v4();
        let input = input(json!({"tags":[{"key":"name","value":"new-key"}]})).unwrap();
        let change = Change::Create(input, Some(etag(rev)));
        assert!(change.preflight(Some(&KmsBackend::Local), rev).is_ok());
        assert_eq!(
            change
                .preflight(Some(&KmsBackend::Local), Uuid::new_v4())
                .unwrap_err()
                .code()
                .as_str(),
            "EtagMismatch"
        );
        for provider in [Some(&KmsBackend::Static), Some(&KmsBackend::Aws), None] {
            assert!(change.preflight(provider, rev).is_err());
        }
        let plain = Change::Create(CreateKeyRequest::default(), None);
        assert!(plain.preflight(Some(&KmsBackend::Aws), rev).is_ok());
        assert!(plain.expected().is_none());
    }

    #[test]
    fn partial_success_uses_a_redacted_rpc_status_for_the_default_assignment() {
        for (error, code) in [
            (KmsError::backend_error("provider detail"), 9),
            (KmsError::invalid_operation("concurrent update"), 10),
        ] {
            assert_eq!(
                assignment_failure(&error),
                json!({"state":"FAILED","error":{
                    "code":code,
                    "message":"The key was created. Verify the default before assigning it again.",
                    "details":[]
                }})
            );
        }
    }

    #[test]
    fn unconfirmed_provider_errors_cannot_be_replayed_as_definitive_refusals() {
        let failure = KmsError::backend_error("connection lost after commit");
        assert!(refusal(&failure).is_err());
        let conflict = KmsError::KeyAlreadyExists {
            key_id: "private".into(),
        };
        assert_eq!(refusal(&conflict).unwrap(), json!({"rejection":"ALREADY_EXISTS"}));
    }

    proptest! {
        #[test]
        fn named_keys_have_one_reversible_segment_and_a_bounded_name(value in "(?s).{0,285}") {
            let result = input(json!({"tags":[{"key":"name","value":value}]}));
            let valid = valid_id(&value) && value.len() <= 256;
            prop_assert_eq!(result.is_ok(), valid);
            if valid {
                let encoded = utf8_percent_encode(&value, SEGMENT).to_string();
                prop_assert!(!encoded.contains('/'));
                let decoded = percent_encoding::percent_decode_str(&encoded).decode_utf8().unwrap();
                prop_assert_eq!(decoded.as_ref(), value.as_str());
            }
        }
    }
}
