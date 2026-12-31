// Copyright 2026 RustFS Team
// SPDX-License-Identifier: Apache-2.0

//! Local credential changes accept a caller-supplied secret only in the signed
//! body. No operation, receipt or response contains a recoverable credential.

use super::{DirectoryRequest, User, mutations::write_error, user_etag};
use crate::admin::handlers::account_audit::{
    AccountAuditContext, AccountAuditFailure, AccountAuditOperation, AccountAuditRecord, emit as emit_audit,
};
use crate::admin::handlers::admin_v5::{etag_mismatch, read_json_body_with_validated_query, read_limited_json_body, valid_etag};
use crate::admin::handlers::bucket_settings_v5::{authenticate_settings_request, present_request_id};
use crate::admin::handlers::groups_v5::batch;
use crate::admin::handlers::iam_directory_v5::IamWrite;
use crate::admin::handlers::iam_directory_v5::{MAX_IAM_PATH_SEGMENT_BYTES, user_action_id};
use crate::admin::handlers::mutation_receipt_v5::{Admission, Request};
use crate::admin::handlers::pagination_v5::{parse_query, valid_id};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::service::caller_identity::CallerIdentity;
use crate::admin::utils::owned_json_response;
use crate::app::express_usecase::revoke_express_principal_cluster_wide;
use http::{Method, StatusCode};
use matchit::Params;
use rustfs_iam::sys::SITE_REPLICATOR_SERVICE_ACCOUNT;
use rustfs_madmin::AccountStatus;
use rustfs_policy::auth::{contains_reserved_chars, is_access_key_valid, is_secret_key_valid};
use rustfs_policy::policy::action::AdminAction;
use rustfs_protos::IamCacheRevision;
use rustfs_s3_types::{S3Result, s3_error};
use rustfs_utils::crypto::{HmacSha256, Mac};
use serde::Deserialize;
use serde_json::{Value, json};
use zeroize::Zeroizing;

const MAX_BYTES: usize = 16 * 1024;
// A regular user's direct policy mapping is stored as "{id}.json".
const MAX_NEW_USER_ID_BYTES: usize = MAX_IAM_PATH_SEGMENT_BYTES - ".json".len();

#[derive(Clone, Copy)]
pub(in crate::admin::handlers) enum UserCredentialV5Handler {
    Create,
    Reset,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateQuery {
    user_id: String,
    request_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct CreateBody {
    secret_key: String,
    #[serde(default, deserialize_with = "initial_access")]
    initial_access: Option<InitialAccess>,
}

#[derive(Deserialize, Default)]
#[serde(deny_unknown_fields)]
struct InitialAccess {
    #[serde(default)]
    groups: Vec<String>,
    #[serde(default)]
    policies: Vec<String>,
}

// Nested struct deserialization otherwise accepts positional arrays as well.
fn initial_access<'de, D: serde::Deserializer<'de>>(input: D) -> Result<Option<InitialAccess>, D::Error> {
    use serde::de::{MapAccess, Visitor, value::MapAccessDeserializer};
    struct Object;
    impl<'de> Visitor<'de> for Object {
        type Value = InitialAccess;

        fn expecting(&self, output: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            output.write_str("an initial access object")
        }

        fn visit_map<A: MapAccess<'de>>(self, fields: A) -> Result<Self::Value, A::Error> {
            InitialAccess::deserialize(MapAccessDeserializer::new(fields))
        }
    }
    input.deserialize_map(Object).map(Some)
}

impl InitialAccess {
    fn normalize(&mut self) -> S3Result<()> {
        if self.groups.is_empty() && self.policies.is_empty() {
            return Err(s3_error!(InvalidArgument));
        }
        for (prefix, items) in [("groups/", &mut self.groups), ("policies/", &mut self.policies)] {
            if items.len() > 100 {
                return Err(s3_error!(InvalidArgument));
            }
            for resource in items.iter_mut() {
                let id = resource
                    .strip_prefix(prefix)
                    .filter(|s| {
                        valid_id(s)
                            && s.len() <= MAX_IAM_PATH_SEGMENT_BYTES
                            && !s.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
                            && !(prefix == "policies/" && s.contains(','))
                    })
                    .ok_or_else(|| s3_error!(InvalidArgument))?;
                *resource = id.to_owned();
            }
            items.sort_unstable();
            if items.windows(2).any(|p| p[0] == p[1]) {
                return Err(s3_error!(InvalidArgument));
            }
        }
        Ok(())
    }

    async fn authorize(&self, directory: &DirectoryRequest<'_>) -> S3Result<()> {
        // Match each selected legacy action. The IAM directory gate never
        // treats a user-creation grant as authorization to assign access.
        for _group in &self.groups {
            directory.require(AdminAction::AddUserToGroupAdminAction, None).await?;
        }
        if !self.policies.is_empty() {
            directory.require(AdminAction::AttachPolicyAdminAction, None).await?;
        }
        Ok(())
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ResetBody {
    new_secret_key: String,
    etag: String,
    #[serde(default, deserialize_with = "present_request_id")]
    request_id: Option<String>,
}

fn create_query(raw: Option<&str>) -> S3Result<CreateQuery> {
    let query = parse_query::<CreateQuery>(raw)?;
    let name = &query.user_id;
    if !valid_id(name)
        || name.len() > MAX_NEW_USER_ID_BYTES
        || !is_access_key_valid(name)
        || contains_reserved_chars(name)
        || name.ends_with(rustfs_utils::path::GLOBAL_DIR_SUFFIX)
    {
        return Err(s3_error!(InvalidArgument));
    }
    Ok(query)
}

fn secret_binding(key: &[u8], secret: &str) -> S3Result<[u8; 32]> {
    if key.is_empty() {
        return Err(s3_error!(ServiceUnavailable));
    }
    // The generic mutation receipt stores a public request digest. Key the
    // credential contribution before passing it to that shared mechanism.
    let mut mac =
        <HmacSha256 as rustfs_utils::crypto::KeyInit>::new_from_slice(key).map_err(|_| s3_error!(ServiceUnavailable))?;
    mac.update(b"rustfs.admin.v5.CreateUser.secret.v1\0");
    mac.update(secret.as_bytes());
    Ok(mac.finalize().into_bytes().into())
}

fn created(id: &str, receipt: &Value) -> S3Result<AdminResponse> {
    let fields = receipt.as_object().ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let etag = fields
        .get("etag")
        .and_then(Value::as_str)
        .filter(|value| fields.len() == 1 && valid_etag(value))
        .ok_or_else(|| s3_error!(ServiceUnavailable))?;
    let mut user = User::basic(id.to_owned(), AccountStatus::Enabled);
    user.etag = Some(etag.to_owned());
    owned_json_response(StatusCode::OK, &user)
}

fn password_change(revoked: Option<usize>) -> Value {
    json!({"sessionsRevoked":revoked.is_some(), "propagationState":"NOT_CONFIGURED"})
}

#[async_trait::async_trait]
impl Operation for UserCredentialV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.method() != Method::POST {
            return Err(s3_error!(InvalidRequest));
        }
        let store = authenticate_settings_request(&mut req).await?;
        let action = AdminAction::CreateUserAdminAction;
        let (id, mut request_id) = match self {
            Self::Create => {
                let query = create_query(req.uri().query())?;
                (query.user_id, query.request_id)
            }
            Self::Reset => (user_action_id(req.uri().path(), ":resetSecret")?, None),
        };
        let audit = AccountAuditContext::from_envelope(req.envelope());
        let identity = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;
        let actor = identity.access_key;
        let kind = identity.identity_type;
        let operation = AccountAuditOperation::ResetUserPassword;
        let denied = |_: &rustfs_s3_types::S3Error| {
            if matches!(self, Self::Reset) {
                emit_audit(
                    &audit,
                    AccountAuditRecord::failure(operation, &id, kind, AccountAuditFailure::AccessDenied)
                        .with_session_access_key(Some(&actor)),
                );
            }
        };
        DirectoryRequest::resolve(&req)
            .await?
            .require(action, None)
            .await
            .inspect_err(denied)?;
        let (secret, condition, mut access) = match self {
            Self::Create => {
                let body: CreateBody = read_json_body_with_validated_query(&mut req, MAX_BYTES).await?;
                (body.secret_key, None, body.initial_access)
            }
            Self::Reset => {
                let body: ResetBody = read_limited_json_body(&mut req, MAX_BYTES).await?;
                if !valid_etag(&body.etag) {
                    return Err(s3_error!(InvalidArgument));
                }
                request_id = body.request_id;
                (body.new_secret_key, Some(body.etag), None)
            }
        };
        if let Some(selected) = &mut access {
            selected.normalize()?;
        }
        if !is_secret_key_valid(&secret) {
            return Err(s3_error!(InvalidArgument));
        }
        let guards = IamWrite::acquire(
            &req,
            &store,
            if condition.is_some() {
                "ResetUserSecret"
            } else {
                "CreateUser"
            },
            access.is_none(),
        )
        .await?;
        let current = authenticate_settings_request(&mut req).await?;
        guards.check(&current)?;
        let directory = DirectoryRequest::resolve(&req).await?;
        directory.require(action, None).await.inspect_err(denied)?;
        let context = directory.shared_context()?;
        let root = context
            .action_credentials()
            .get()
            .ok_or_else(|| s3_error!(ServiceUnavailable))?;
        if id == root.access_key || id == SITE_REPLICATOR_SERVICE_ACCOUNT || directory.is_current_user(&id) {
            return Err(s3_error!(InvalidArgument));
        }
        let iam = context.iam().handle();
        let (owner, binding) = if request_id.is_some() {
            let key = Zeroizing::new(root.secret_key.into_bytes());
            (Some(batch::owner(&req).await?), Some(secret_binding(&key, &secret)?))
        } else {
            (None, None)
        };
        let caller = || owner.ok_or_else(|| s3_error!(AccessDenied));
        if let Some(etag) = condition {
            let replay = Request::for_owner(&req, "ResetUserSecret", request_id.as_deref(), &(&id, &etag, binding), caller)?;
            if let Some(receipt) = guards.lookup(&replay, &context, &id).await? {
                return owned_json_response(StatusCode::OK, &receipt);
            }
            return tokio::spawn(async move {
                let matches = |revision| user_etag(store.id, &id, revision) == etag;
                // Reject a known stale observation before claiming the ID.
                // The actual mutation repeats the check under the user lock.
                if request_id.is_some()
                    && !iam
                        .user_status_with_revision(&id)
                        .await
                        .map_err(write_error)?
                        .1
                        .is_some_and(matches)
                {
                    return Err(etag_mismatch());
                }
                let permit = match replay.begin(&store).await? {
                    Admission::Replay(receipt) => return owned_json_response(StatusCode::OK, &receipt),
                    Admission::Fresh(permit) => permit,
                };
                let mut changed = false;
                let result = iam
                    .reset_user_secret_with_revision(&id, secret, matches, guards.site(), &mut changed)
                    .await;
                let record = match &result {
                    Ok((Some(count), _)) => AccountAuditRecord::success(operation, &id, kind).with_sessions_revoked(*count),
                    _ => AccountAuditRecord::failure(operation, &id, kind, AccountAuditFailure::Internal),
                };
                emit_audit(&audit, record.with_session_access_key(Some(&actor)));
                let (revoked, revision) = guards
                    .confirm(
                        result.map_err(write_error),
                        changed,
                        revoke_express_principal_cluster_wide(Some(&context), [id.as_str()]),
                    )
                    .await?;
                let mut receipt = password_change(revoked);
                if request_id.is_some() {
                    receipt["etag"] = json!(user_etag(store.id, &id, revision));
                }
                guards
                    .finish(permit, &context, &id, IamCacheRevision::User(Some(revision)), &receipt)
                    .await?;
                owned_json_response(StatusCode::OK, &receipt)
            })
            .await
            .map_err(|_| s3_error!(ServiceUnavailable))?;
        }

        if let Some(selected) = &access {
            selected.authorize(&directory).await?;
        }
        let replay = if let Some(selected) = &access {
            Request::for_owner(
                &req,
                "CreateUser",
                request_id.as_deref(),
                &(&id, binding, &selected.groups, &selected.policies),
                caller,
            )?
        } else {
            // Keep existing empty-account receipts replayable after upgrade.
            Request::for_owner(&req, "CreateUser", request_id.as_deref(), &(&id, binding), caller)?
        };
        if let Some(value) = guards.lookup(&replay, &context, &id).await? {
            return created(&id, &value);
        }
        tokio::spawn(async move {
            let selected = access.unwrap_or_default();
            let edit = if guards.creation_lock().is_some() {
                iam.prepare_user_creation(&id, secret).await
            } else {
                iam.prepare_user_with_access(&id, secret, &selected.groups, &selected.policies)
                    .await
            }
            .map_err(write_error)?;
            let replicate = match guards.creation_lock() {
                Some(site) => crate::site_replication::prepare_site_user_creation(store.clone(), site).await?,
                None => false,
            };
            let permit = match replay.begin(&store).await? {
                Admission::Replay(value) => return created(&id, &value),
                Admission::Fresh(permit) => permit,
            };
            let revision = match guards.site() {
                Some(site) => edit.commit_fenced(site).await,
                None => edit.commit().await,
            }
            .map_err(write_error)?;
            let receipt = json!({"etag":user_etag(store.id, &id, revision)});
            let published = guards
                .finish(permit, &context, &id, IamCacheRevision::User(Some(revision)), &receipt)
                .await;
            drop(guards);
            if replicate {
                crate::site_replication::deliver_site_user_creation().await;
            }
            published?;
            created(&id, &receipt)
        })
        .await
        .map_err(|_| s3_error!(ServiceUnavailable))?
    }
}

#[cfg(test)]
mod tests;
