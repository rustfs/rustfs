// Copyright 2024 RustFS Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Two-factor authentication endpoints.
//!
//! Self-service, acting on the caller:
//!
//! * `GET  /rustfs/admin/v3/account/mfa`                 — current state
//! * `POST /rustfs/admin/v3/account/mfa/enroll`          — start enrollment
//! * `POST /rustfs/admin/v3/account/mfa/activate`         — confirm enrollment
//! * `POST /rustfs/admin/v3/account/mfa/disable`          — turn it off
//! * `POST /rustfs/admin/v3/account/mfa/recovery-codes`   — replace the codes
//!
//! Login:
//!
//! * `GET  /rustfs/admin/v3/mfa/challenge`                — is a factor needed?
//!
//! Administrative, acting on another identity:
//!
//! * `GET    /rustfs/admin/v3/user/mfa?accessKey=…`       — inspect
//! * `DELETE /rustfs/admin/v3/user/mfa?accessKey=…`       — break-glass reset
//!
//! Every handler here is HTTP plumbing: authorization, deserialization,
//! serialization and audit. The state machine lives in
//! [`rustfs_iam::mfa`], so the console and the CLI exercise identical logic.
//!
//! `disable` is a `POST` rather than a `DELETE` because it carries a body — the
//! second factor *and* the account password. A `DELETE` with a signed body is
//! legal but awkward for enough HTTP clients that it is not worth the purity.

use super::account_audit::{
    AccountAuditContext, AccountAuditFailure, AccountAuditOperation, AccountAuditRecord, MfaMethod, emit as emit_audit,
};
use super::{admin_v5::json_headers, owned_admin_json_response};
use super::{admin_v5::read_limited_json_body, self_service_v5};
use crate::admin::auth::{AdminRequestOrigin, SelfServiceMutation, action_credentials_from_envelope, validate_admin_request};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{current_token_signing_key, object_store_from_envelope};
use crate::admin::service::caller_identity::CallerIdentity;
use crate::admin::storage_api::runtime::ECStore;
use crate::admin::storage_api::s3::{self, S3Error, S3ErrorCode, S3Result};
use crate::admin::utils::{owned_json_response, read_admin_body, read_compatible_admin_body};
use crate::app::RequestEnvelope;
use crate::auth::constant_time_eq;
use futures::future::BoxFuture;
use http::StatusCode;
use hyper::Method;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::mfa::{MfaServiceError, MfaVerification, service as mfa_service};
use rustfs_iam::store::object::ObjectStore;
use rustfs_iam::sys::{BindingTarget, IamSys};
use rustfs_madmin::account::{MfaChallengeResponse, MfaCodeRequest, MfaDisableRequest, UserMfaStatus};
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_s3_types::Body;
use rustfs_utils::MaskedAccessKey;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use time::OffsetDateTime;
use tracing::{info, warn};

const LOG_COMPONENT_ADMIN: &str = "admin";
const LOG_SUBSYSTEM_MFA: &str = "mfa";
const EVENT_ADMIN_MFA_STATE: &str = "admin_mfa_state";

pub(crate) const ACCOUNT_MFA_ROUTE: &str = "/rustfs/admin/v3/account/mfa";
pub(crate) const ACCOUNT_MFA_ENROLL_ROUTE: &str = "/rustfs/admin/v3/account/mfa/enroll";
pub(crate) const ACCOUNT_MFA_ACTIVATE_ROUTE: &str = "/rustfs/admin/v3/account/mfa/activate";
pub(crate) const ACCOUNT_MFA_DISABLE_ROUTE: &str = "/rustfs/admin/v3/account/mfa/disable";
pub(crate) const ACCOUNT_MFA_RECOVERY_CODES_ROUTE: &str = "/rustfs/admin/v3/account/mfa/recovery-codes";
pub(crate) const MFA_CHALLENGE_ROUTE: &str = "/rustfs/admin/v3/mfa/challenge";
pub(crate) const USER_MFA_ROUTE: &str = "/rustfs/admin/v3/user/mfa";

pub fn register_mfa_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(Method::GET, ACCOUNT_MFA_ROUTE, AdminOperation(&AccountMfaStatusHandler {}))?;
    r.insert(
        Method::POST,
        ACCOUNT_MFA_ENROLL_ROUTE,
        AdminOperation(&AccountMfaEnrollHandler::Compatible),
    )?;
    r.insert(
        Method::POST,
        ACCOUNT_MFA_ACTIVATE_ROUTE,
        AdminOperation(&AccountMfaActivateHandler::Compatible),
    )?;
    r.insert(
        Method::POST,
        ACCOUNT_MFA_DISABLE_ROUTE,
        AdminOperation(&AccountMfaDisableHandler::Compatible),
    )?;
    r.insert(
        Method::POST,
        ACCOUNT_MFA_RECOVERY_CODES_ROUTE,
        AdminOperation(&AccountMfaRecoveryCodesHandler::Compatible),
    )?;
    r.insert(Method::GET, MFA_CHALLENGE_ROUTE, AdminOperation(&MfaChallengeHandler {}))?;
    r.insert(Method::GET, USER_MFA_ROUTE, AdminOperation(&UserMfaStatusHandler {}))?;
    r.insert(Method::DELETE, USER_MFA_ROUTE, AdminOperation(&UserMfaResetHandler {}))?;

    Ok(())
}

/// Map a service failure onto the wire.
///
/// `InvalidCode` becomes `AccessDenied` with a fixed message: the service has
/// already collapsed wrong, replayed and malformed codes into one variant, and
/// the message must not reintroduce the distinction.
fn map_service_error(error: MfaServiceError) -> S3Error {
    match error {
        MfaServiceError::EnrollmentUnavailable(reason) => S3Error::with_message(S3ErrorCode::NotImplemented, reason.to_string()),
        MfaServiceError::NotEnabled => {
            S3Error::with_message(S3ErrorCode::InvalidRequest, "two-factor authentication is not enabled".to_string())
        }
        MfaServiceError::NoPendingEnrollment => S3Error::with_message(
            S3ErrorCode::InvalidRequest,
            "there is no pending enrollment to confirm; start setup again".to_string(),
        ),
        MfaServiceError::AlreadyEnabled => {
            S3Error::with_message(S3ErrorCode::InvalidRequest, "two-factor authentication is already enabled".to_string())
        }
        MfaServiceError::InvalidCode => {
            S3Error::with_message(S3ErrorCode::AccessDenied, "the verification code is invalid".to_string())
        }
        // `SlowDown` is the S3 vocabulary's closest analogue to 429, and clients
        // already treat it as "back off" rather than "retry immediately".
        MfaServiceError::Locked { retry_after_seconds } => S3Error::with_message(
            S3ErrorCode::SlowDown,
            format!("too many failed attempts; try again in {retry_after_seconds} seconds"),
        ),
        MfaServiceError::InvalidChallenge => {
            S3Error::with_message(S3ErrorCode::AccessDenied, "the login challenge is invalid or has expired".to_string())
        }
        MfaServiceError::Internal(message) => S3Error::with_message(S3ErrorCode::InternalError, message),
    }
}

/// Audit class for a service failure, so every handler classifies the same way.
fn audit_failure_for(error: &MfaServiceError) -> AccountAuditFailure {
    match error {
        MfaServiceError::EnrollmentUnavailable(_) => AccountAuditFailure::EnrollmentUnavailable,
        MfaServiceError::NotEnabled | MfaServiceError::NoPendingEnrollment => AccountAuditFailure::NotEnrolled,
        MfaServiceError::AlreadyEnabled => AccountAuditFailure::NotPermittedForCredential,
        MfaServiceError::InvalidCode => AccountAuditFailure::InvalidCode,
        MfaServiceError::Locked { .. } => AccountAuditFailure::RateLimited,
        MfaServiceError::InvalidChallenge => AccountAuditFailure::ChallengeInvalid,
        MfaServiceError::Internal(_) => AccountAuditFailure::Internal,
    }
}

fn store_from_req(req: &AdminRequest) -> S3Result<Arc<ECStore>> {
    object_store_from_envelope(req.envelope())
        .ok_or_else(|| s3::error(S3ErrorCode::ServiceUnavailable, "the object store is not ready"))
}

/// Resolve the caller and confirm this credential kind may manage a second
/// factor for its identity.
fn resolve_self_service_caller(req: &AdminRequest) -> BoxFuture<'_, S3Result<CallerIdentity>> {
    Box::pin(async move {
        let caller = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;
        // The MFA capability, not the password one: a root identity may enroll a
        // second factor even though its secret key is fixed for the life of the
        // process.
        caller.ensure_mfa_management_allowed()?;
        SelfServiceMutation::Mfa
            .check(req, &caller.credentials, caller.is_owner)
            .await?;
        if caller.identity_type == rustfs_madmin::account::IdentityType::Sts
            && caller.credentials_source == rustfs_madmin::account::CredentialsSource::Iam
        {
            let context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope())
                .filter(|ctx| ctx.iam().is_ready())
                .ok_or_else(|| s3::error(S3ErrorCode::ServiceUnavailable, "iam unavailable"))?;
            let parent = context.iam().handle().get_user(&caller.access_key).await;
            caller.ensure_active_mfa_parent(parent.as_ref().map(|u| &u.credentials))?;
        }
        Ok(caller)
    })
}

/// Step-up: confirm the caller knows the identity's long-term secret key.
///
/// The console signs with a short-lived STS session, so a signature alone does
/// not prove it. Shared by every operation that removes or replaces an active
/// second factor.
fn ensure_current_secret_key<'a>(
    envelope: &'a RequestEnvelope,
    caller: &'a CallerIdentity,
    audit: &'a AccountAuditContext,
    operation: AccountAuditOperation,
    current_secret_key: &'a str,
) -> BoxFuture<'a, S3Result<()>> {
    Box::pin(async move {
        let stored_secret = if caller.credentials_source == rustfs_madmin::account::CredentialsSource::Env {
            crate::admin::runtime_sources::app_context_from_envelope(envelope)
                .and_then(|ctx| ctx.action_credentials().get())
                .filter(|root| constant_time_eq(&root.access_key, &caller.access_key))
                .map(|root| root.secret_key)
        } else {
            None
        };
        let stored_secret = match stored_secret {
            Some(secret) => secret,
            None => {
                let iam_store = crate::admin::runtime_sources::app_context_from_envelope(envelope)
                    .filter(|ctx| ctx.iam().is_ready())
                    .map(|ctx| ctx.iam().handle())
                    .ok_or_else(|| s3::error(S3ErrorCode::InternalError, "iam is not initialized"))?;
                let Some(stored) = iam_store.get_user(&caller.access_key).await else {
                    return Err(s3::error(S3ErrorCode::InvalidRequest, "the calling identity no longer exists"));
                };
                stored.credentials.secret_key
            }
        };

        if !constant_time_eq(current_secret_key, &stored_secret) {
            emit_audit(
                audit,
                AccountAuditRecord::failure(
                    operation,
                    &caller.access_key,
                    caller.identity_type,
                    AccountAuditFailure::InvalidCurrentSecret,
                )
                .with_session_access_key(caller.session_access_key.as_deref()),
            );
            return Err(s3::error(S3ErrorCode::AccessDenied, "the current secret key is incorrect"));
        }
        Ok(())
    })
}

/// `GET /rustfs/admin/v3/account/mfa`
pub struct AccountMfaStatusHandler {}

#[async_trait::async_trait]
impl Operation for AccountMfaStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        // Reading state is allowed for every credential kind: a service account
        // may need to know whether its parent is protected, even though it may
        // not change that.
        let caller = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;
        let store = store_from_req(&req)?;

        let status = mfa_service::status(store, &caller.access_key, OffsetDateTime::now_utc())
            .await
            .map_err(map_service_error)?;

        owned_admin_json_response(req.uri().path(), &caller.credentials.secret_key, StatusCode::OK, &status)
    }
}

// Enrolling a new factor must not outlive the identity that requested it.
// Pin the same parent as user deletion only after consuming the request body.
struct EnrollmentOwner {
    iam: Arc<IamSys<ObjectStore>>,
    revision: Option<[u8; 16]>,
}

impl EnrollmentOwner {
    async fn observe(req: &AdminRequest, store: &ECStore, caller: &CallerIdentity) -> S3Result<Option<Self>> {
        if caller.credentials_source != rustfs_madmin::account::CredentialsSource::Iam {
            return Ok(None);
        }
        if !super::admin_v5::supports_revisioned_writes(store) {
            if super::admin_v5::single_node_deployment(store) {
                return Ok(None);
            }
            return Err(S3Error::new(S3ErrorCode::ServiceUnavailable));
        }
        let iam = crate::admin::runtime_sources::app_context_from_envelope(req.envelope())
            .filter(|app| app.iam().is_ready())
            .ok_or_else(|| S3Error::new(S3ErrorCode::ServiceUnavailable))?
            .iam()
            .handle();
        let (status, revision) = iam
            .user_status_with_revision(&caller.access_key)
            .await
            .map_err(|_| S3Error::new(S3ErrorCode::AccessDenied))?;
        if status != rustfs_madmin::AccountStatus::Enabled {
            return Err(S3Error::new(S3ErrorCode::AccessDenied));
        }
        if revision.is_none() && !super::admin_v5::single_node_deployment(store) {
            return Err(S3Error::new(S3ErrorCode::ServiceUnavailable));
        }
        Ok(Some(Self { iam, revision }))
    }

    async fn pin<'a>(owner: Option<&'a Self>, id: &str) -> S3Result<Option<BindingTarget<'a>>> {
        let Some(owner) = owner else { return Ok(None) };
        let guard = owner
            .iam
            .lock_binding_target(id, false)
            .await
            .map_err(|_| S3Error::new(S3ErrorCode::ServiceUnavailable))?;
        let (status, revision) = owner
            .iam
            .user_status_with_revision(id)
            .await
            .map_err(|_| S3Error::new(S3ErrorCode::AccessDenied))?;
        if status != rustfs_madmin::AccountStatus::Enabled || revision != owner.revision {
            return Err(S3Error::new(S3ErrorCode::AccessDenied));
        }
        Ok(Some(guard))
    }
}

/// `POST /rustfs/admin/v3/account/mfa/enroll`
pub(super) enum AccountMfaEnrollHandler {
    Compatible,
    V5,
}

#[async_trait::async_trait]
impl Operation for AccountMfaEnrollHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = resolve_self_service_caller(&req).await?;
        let audit = AccountAuditContext::from_envelope(req.envelope());
        let store = store_from_req(&req)?;
        let owner = EnrollmentOwner::observe(&req, &store, &caller).await?;
        let path = req.uri().path().to_string();
        let now = OffsetDateTime::now_utc();

        // Step-up: confirming the new secret replaces the active factor and its
        // recovery codes, so starting a replacement over an active factor
        // requires the same proof (`code` + `current_secret_key`) as `disable`.
        // The service re-checks the code inside the CAS update against live state.
        let current_code = if mfa_service::is_enabled(store.clone(), &caller.access_key, now)
            .await
            .map_err(map_service_error)?
        {
            let request: MfaDisableRequest = match self {
                Self::V5 => read_limited_json_body::<self_service_v5::FactorProof>(&mut req, self_service_v5::LIMIT)
                    .await?
                    .into(),
                Self::Compatible => {
                    let body = read_compatible_admin_body(
                        req.take_body(),
                        MAX_ADMIN_REQUEST_BODY_SIZE,
                        &path,
                        &caller.credentials.secret_key,
                    )
                    .await?;
                    serde_json::from_slice(&body).map_err(|e| {
                        s3::error(
                            S3ErrorCode::InvalidRequest,
                            format!("replacing an active second factor requires a code from it and the current secret key: {e}"),
                        )
                    })?
                }
            };
            ensure_current_secret_key(
                req.envelope(),
                &caller,
                &audit,
                AccountAuditOperation::MfaEnroll,
                &request.current_secret_key,
            )
            .await?;
            Some(request.code)
        } else {
            // First-time enrollment has no input fields, but the stream must be
            // verified before the handler persists the pending factor.
            match self {
                Self::Compatible => {
                    read_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE).await?;
                }
                Self::V5 => {
                    read_limited_json_body::<self_service_v5::FirstEnrollment>(&mut req, self_service_v5::LIMIT).await?;
                }
            }
            None
        };

        let _parent = EnrollmentOwner::pin(owner.as_ref(), &caller.access_key).await?;
        let response = match mfa_service::enroll_for_owner(
            store,
            &caller.access_key,
            current_code.as_deref(),
            now,
            owner.as_ref().and_then(|o| o.revision),
        )
        .await
        {
            Ok(response) => response,
            Err(err) => {
                emit_audit(
                    &audit,
                    AccountAuditRecord::failure(
                        AccountAuditOperation::MfaEnroll,
                        &caller.access_key,
                        caller.identity_type,
                        audit_failure_for(&err),
                    )
                    .with_session_access_key(caller.session_access_key.as_deref()),
                );
                return Err(map_service_error(err));
            }
        };

        emit_audit(
            &audit,
            AccountAuditRecord::success(AccountAuditOperation::MfaEnroll, &caller.access_key, caller.identity_type)
                .with_session_access_key(caller.session_access_key.as_deref()),
        );
        info!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_MFA,
            event = EVENT_ADMIN_MFA_STATE,
            action = "enroll",
            access_key = %MaskedAccessKey(&caller.access_key),
            result = "pending",
            "admin mfa state"
        );

        match self {
            Self::V5 => self_service_v5::enrollment(response),
            Self::Compatible => owned_admin_json_response(&path, &caller.credentials.secret_key, StatusCode::OK, &response),
        }
    }
}

/// `POST /rustfs/admin/v3/account/mfa/activate`
pub(super) enum AccountMfaActivateHandler {
    Compatible,
    V5,
}

#[async_trait::async_trait]
impl Operation for AccountMfaActivateHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = resolve_self_service_caller(&req).await?;
        let audit = AccountAuditContext::from_envelope(req.envelope());
        let store = store_from_req(&req)?;
        let owner = EnrollmentOwner::observe(&req, &store, &caller).await?;
        let path = req.uri().path().to_string();

        let request: MfaCodeRequest = match self {
            Self::V5 => read_limited_json_body::<self_service_v5::Code>(&mut req, self_service_v5::LIMIT)
                .await?
                .into(),
            Self::Compatible => {
                let body = read_compatible_admin_body(
                    req.take_body(),
                    MAX_ADMIN_REQUEST_BODY_SIZE,
                    &path,
                    &caller.credentials.secret_key,
                )
                .await?;
                serde_json::from_slice(&body)
                    .map_err(|e| s3::error(S3ErrorCode::InvalidRequest, format!("invalid activation request: {e}")))?
            }
        };

        let _parent = EnrollmentOwner::pin(owner.as_ref(), &caller.access_key).await?;
        let response = match mfa_service::activate_for_owner(
            store,
            &caller.access_key,
            &request.code,
            OffsetDateTime::now_utc(),
            owner.as_ref().and_then(|o| o.revision),
        )
        .await
        {
            Ok(response) => response,
            Err(err) => {
                warn!(
                    component = LOG_COMPONENT_ADMIN,
                    subsystem = LOG_SUBSYSTEM_MFA,
                    event = EVENT_ADMIN_MFA_STATE,
                    action = "activate",
                    access_key = %MaskedAccessKey(&caller.access_key),
                    result = %err.audit_class(),
                    "admin mfa state"
                );
                emit_audit(
                    &audit,
                    AccountAuditRecord::failure(
                        AccountAuditOperation::MfaActivate,
                        &caller.access_key,
                        caller.identity_type,
                        audit_failure_for(&err),
                    )
                    .with_session_access_key(caller.session_access_key.as_deref()),
                );
                return Err(map_service_error(err));
            }
        };

        emit_audit(
            &audit,
            AccountAuditRecord::success(AccountAuditOperation::MfaActivate, &caller.access_key, caller.identity_type)
                .with_session_access_key(caller.session_access_key.as_deref())
                .with_recovery_codes_remaining(response.recovery_codes.len() as u32),
        );

        match self {
            Self::V5 => self_service_v5::recovery(response),
            Self::Compatible => owned_admin_json_response(&path, &caller.credentials.secret_key, StatusCode::OK, &response),
        }
    }
}

/// `POST /rustfs/admin/v3/account/mfa/disable`
pub(super) enum AccountMfaDisableHandler {
    Compatible,
    V5,
}

#[async_trait::async_trait]
impl Operation for AccountMfaDisableHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = resolve_self_service_caller(&req).await?;
        let audit = AccountAuditContext::from_envelope(req.envelope());
        let store = store_from_req(&req)?;
        let path = req.uri().path().to_string();

        let request: MfaDisableRequest = match self {
            Self::V5 => read_limited_json_body::<self_service_v5::FactorProof>(&mut req, self_service_v5::LIMIT)
                .await?
                .into(),
            Self::Compatible => {
                let body = read_compatible_admin_body(
                    req.take_body(),
                    MAX_ADMIN_REQUEST_BODY_SIZE,
                    &path,
                    &caller.credentials.secret_key,
                )
                .await?;
                serde_json::from_slice(&body)
                    .map_err(|e| s3::error(S3ErrorCode::InvalidRequest, format!("invalid disable request: {e}")))?
            }
        };

        // Step-up: the second factor alone is not enough to remove the second
        // factor. The console signs with a short-lived STS session, so a
        // hijacked tab would otherwise be able to strip the protection using
        // only a code shoulder-surfed once.
        ensure_current_secret_key(
            req.envelope(),
            &caller,
            &audit,
            AccountAuditOperation::MfaDisable,
            &request.current_secret_key,
        )
        .await?;

        if let Err(err) = mfa_service::disable(store, &caller.access_key, &request.code, OffsetDateTime::now_utc()).await {
            emit_audit(
                &audit,
                AccountAuditRecord::failure(
                    AccountAuditOperation::MfaDisable,
                    &caller.access_key,
                    caller.identity_type,
                    audit_failure_for(&err),
                )
                .with_session_access_key(caller.session_access_key.as_deref()),
            );
            return Err(map_service_error(err));
        }

        emit_audit(
            &audit,
            AccountAuditRecord::success(AccountAuditOperation::MfaDisable, &caller.access_key, caller.identity_type)
                .with_session_access_key(caller.session_access_key.as_deref()),
        );
        info!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_MFA,
            event = EVENT_ADMIN_MFA_STATE,
            action = "disable",
            access_key = %MaskedAccessKey(&caller.access_key),
            result = "disabled",
            "admin mfa state"
        );

        match self {
            Self::Compatible => Ok(empty_ok()),
            Self::V5 => owned_json_response(StatusCode::OK, &serde_json::json!({})),
        }
    }
}

/// `POST /rustfs/admin/v3/account/mfa/recovery-codes`
pub(super) enum AccountMfaRecoveryCodesHandler {
    Compatible,
    V5,
}

#[async_trait::async_trait]
impl Operation for AccountMfaRecoveryCodesHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = resolve_self_service_caller(&req).await?;
        let audit = AccountAuditContext::from_envelope(req.envelope());
        let store = store_from_req(&req)?;
        let path = req.uri().path().to_string();

        let request: MfaCodeRequest = match self {
            Self::V5 => read_limited_json_body::<self_service_v5::Code>(&mut req, self_service_v5::LIMIT)
                .await?
                .into(),
            Self::Compatible => {
                let body = read_compatible_admin_body(
                    req.take_body(),
                    MAX_ADMIN_REQUEST_BODY_SIZE,
                    &path,
                    &caller.credentials.secret_key,
                )
                .await?;
                serde_json::from_slice(&body)
                    .map_err(|e| s3::error(S3ErrorCode::InvalidRequest, format!("invalid recovery-code request: {e}")))?
            }
        };

        let response =
            match mfa_service::regenerate_recovery_codes(store, &caller.access_key, &request.code, OffsetDateTime::now_utc())
                .await
            {
                Ok(response) => response,
                Err(err) => {
                    emit_audit(
                        &audit,
                        AccountAuditRecord::failure(
                            AccountAuditOperation::MfaRecoveryCodesRegenerated,
                            &caller.access_key,
                            caller.identity_type,
                            audit_failure_for(&err),
                        )
                        .with_session_access_key(caller.session_access_key.as_deref()),
                    );
                    return Err(map_service_error(err));
                }
            };

        emit_audit(
            &audit,
            AccountAuditRecord::success(
                AccountAuditOperation::MfaRecoveryCodesRegenerated,
                &caller.access_key,
                caller.identity_type,
            )
            .with_session_access_key(caller.session_access_key.as_deref())
            .with_recovery_codes_remaining(response.recovery_codes.len() as u32),
        );

        match self {
            Self::V5 => self_service_v5::recovery(response),
            Self::Compatible => owned_admin_json_response(&path, &caller.credentials.secret_key, StatusCode::OK, &response),
        }
    }
}

/// `GET /rustfs/admin/v3/mfa/challenge`
///
/// Answers "does this identity need a second factor?" for a caller that has
/// already proved it holds the identity's secret key, since the request is
/// signed. That signature requirement is what keeps this from being an
/// enumeration oracle: a caller only ever learns about the identity whose
/// credentials it already has.
pub struct MfaChallengeHandler {}

#[async_trait::async_trait]
impl Operation for MfaChallengeHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;
        let response = login_challenge(&req, &caller).await?;
        owned_admin_json_response(req.uri().path(), &caller.credentials.secret_key, StatusCode::OK, &response)
    }
}

async fn login_challenge(req: &AdminRequest, caller: &CallerIdentity) -> S3Result<MfaChallengeResponse> {
    let audit = AccountAuditContext::from_envelope(req.envelope());
    let store = store_from_req(req)?;
    let now = OffsetDateTime::now_utc();

    let required = mfa_service::is_enabled(store, &caller.access_key, now)
        .await
        .map_err(map_service_error)?;

    Ok(if required {
        let Some(signing_key) = action_credentials_from_envelope(req.envelope()).map(|cred| cred.secret_key) else {
            return Err(s3::error(S3ErrorCode::InternalError, "the session signing key is not initialized"));
        };
        let challenge = mfa_service::issue_challenge(&caller.access_key, now, signing_key.as_bytes());

        emit_audit(
            &audit,
            AccountAuditRecord::success(AccountAuditOperation::MfaChallengeIssued, &caller.access_key, caller.identity_type)
                .with_session_access_key(caller.session_access_key.as_deref()),
        );

        MfaChallengeResponse {
            required: true,
            challenge: Some(challenge),
            expires_at: Some(now + time::Duration::seconds(mfa_service::challenge_ttl_seconds() as i64)),
        }
    } else {
        MfaChallengeResponse {
            required: false,
            challenge: None,
            expires_at: None,
        }
    })
}

pub(super) struct BeginMfaChallengeV5Handler;

#[derive(Serialize)]
#[serde(rename_all = "camelCase")]
struct V5MfaChallenge {
    required: bool,
    #[serde(skip_serializing_if = "Option::is_none")]
    challenge: Option<String>,
    #[serde(with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    expire_time: Option<OffsetDateTime>,
}

#[async_trait::async_trait]
impl Operation for BeginMfaChallengeV5Handler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        if req.uri().query().is_some_and(|query| !query.is_empty()) || req.take_body().store_all_limited(0).await.is_err() {
            return Err(s3::error(S3ErrorCode::InvalidRequest, "MFA challenge accepts no query or body"));
        }
        let caller = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;
        let challenge = login_challenge(&req, &caller).await?;
        let (status, mut headers, body) = owned_json_response(
            StatusCode::OK,
            &V5MfaChallenge {
                required: challenge.required,
                challenge: challenge.challenge,
                expire_time: challenge.expires_at,
            },
        )?
        .into_parts();
        json_headers(&mut headers);
        Ok(AdminResponse::with_headers(status, body, headers))
    }
}

#[derive(Debug, Deserialize, Default)]
struct UserMfaQuery {
    #[serde(rename = "accessKey", alias = "access-key")]
    access_key: Option<String>,
}

fn parse_user_mfa_query(req: &AdminRequest) -> S3Result<String> {
    let query: UserMfaQuery = match req.uri().query() {
        Some(query) => {
            serde_urlencoded::from_str(query).map_err(|_| s3::error(S3ErrorCode::InvalidArgument, "failed to decode query"))?
        }
        None => UserMfaQuery::default(),
    };

    let access_key = query.access_key.unwrap_or_default();
    if access_key.is_empty() {
        return Err(s3::error(S3ErrorCode::InvalidArgument, "access key is empty"));
    }
    Ok(access_key)
}

/// `GET /rustfs/admin/v3/user/mfa?accessKey=…`
pub struct UserMfaStatusHandler {}

#[async_trait::async_trait]
impl Operation for UserMfaStatusHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let target = parse_user_mfa_query(&req)?;
        let caller = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;

        validate_admin_request(
            req.headers(),
            &caller.credentials,
            caller.is_owner,
            false,
            vec![Action::AdminAction(AdminAction::GetUserAdminAction)],
            AdminRequestOrigin::with_server_context(req.envelope()),
        )
        .await?;

        let store = store_from_req(&req)?;
        let status: UserMfaStatus = mfa_service::admin_status(store, &target, OffsetDateTime::now_utc())
            .await
            .map_err(map_service_error)?;

        owned_admin_json_response(req.uri().path(), &caller.credentials.secret_key, StatusCode::OK, &status)
    }
}

/// `DELETE /rustfs/admin/v3/user/mfa?accessKey=…`
///
/// The break-glass path: an administrator clears the second factor for a user
/// who lost both their authenticator and their recovery codes.
///
/// Gated on `EnableUser`, not on a bespoke action, because the capability being
/// exercised is the same one that can already re-enable a disabled account —
/// anyone who can do that can already take over the identity, so a separate
/// action would be a distinction without a security difference.
pub struct UserMfaResetHandler {}

#[async_trait::async_trait]
impl Operation for UserMfaResetHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let target = parse_user_mfa_query(&req)?;
        let caller = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;
        let audit = AccountAuditContext::from_envelope(req.envelope());

        validate_admin_request(
            req.headers(),
            &caller.credentials,
            caller.is_owner,
            false,
            vec![Action::AdminAction(AdminAction::EnableUserAdminAction)],
            AdminRequestOrigin::with_server_context(req.envelope()),
        )
        .await
        .inspect_err(|_| {
            emit_audit(
                &audit,
                AccountAuditRecord::failure(
                    AccountAuditOperation::AdminResetUserMfa,
                    &target,
                    caller.identity_type,
                    AccountAuditFailure::AccessDenied,
                )
                .with_session_access_key(Some(caller.access_key.as_str())),
            );
        })?;

        if target == caller.access_key {
            caller.ensure_mfa_management_allowed()?;
            SelfServiceMutation::Mfa
                .check(&req, &caller.credentials, caller.is_owner)
                .await?;
        }
        let store = store_from_req(&req)?;
        mfa_service::admin_reset(store, &target).await.map_err(map_service_error)?;

        emit_audit(
            &audit,
            AccountAuditRecord::success(AccountAuditOperation::AdminResetUserMfa, &target, caller.identity_type)
                // The acting administrator, recorded so a reset is always
                // attributable to a person and not just to the target.
                .with_session_access_key(Some(caller.access_key.as_str())),
        );
        warn!(
            component = LOG_COMPONENT_ADMIN,
            subsystem = LOG_SUBSYSTEM_MFA,
            event = EVENT_ADMIN_MFA_STATE,
            action = "admin_reset",
            target_access_key = %MaskedAccessKey(&target),
            actor_access_key = %MaskedAccessKey(&caller.access_key),
            result = "reset",
            "admin mfa state"
        );

        Ok(empty_ok())
    }
}

/// Verify a second factor on behalf of the session-minting path.
///
/// Lives here so the STS handler does not have to know the MFA service, the
/// audit vocabulary, or how a challenge is validated.
pub(crate) fn verify_for_session<'a>(
    store: Arc<ECStore>,
    audit: &'a AccountAuditContext,
    access_key: &'a str,
    identity_type: rustfs_madmin::account::IdentityType,
    challenge: Option<&'a str>,
    code: &'a str,
) -> BoxFuture<'a, S3Result<MfaVerification>> {
    Box::pin(async move {
        let now = OffsetDateTime::now_utc();

        // The challenge is validated first: it is cheap, and a stale one should not
        // consume an attempt against the rate limiter.
        if let Some(challenge) = challenge.filter(|value| !value.is_empty()) {
            let Some(signing_key) = current_token_signing_key() else {
                return Err(s3::error(S3ErrorCode::InternalError, "the session signing key is not initialized"));
            };
            if let Err(err) = mfa_service::validate_challenge(challenge, access_key, now, signing_key.as_bytes()) {
                emit_audit(
                    audit,
                    AccountAuditRecord::failure(
                        AccountAuditOperation::MfaVerify,
                        access_key,
                        identity_type,
                        AccountAuditFailure::ChallengeInvalid,
                    ),
                );
                return Err(map_service_error(err));
            }
        }

        match mfa_service::verify(store, access_key, code, now).await {
            Ok(verification) => {
                let method = match verification {
                    MfaVerification::Totp => MfaMethod::Totp,
                    MfaVerification::RecoveryCode { .. } => MfaMethod::RecoveryCode,
                };
                let mut record = AccountAuditRecord::success(AccountAuditOperation::MfaVerify, access_key, identity_type)
                    .with_mfa_method(method);
                if let MfaVerification::RecoveryCode { remaining } = verification {
                    record = record.with_recovery_codes_remaining(remaining);
                    warn!(
                        component = LOG_COMPONENT_ADMIN,
                        subsystem = LOG_SUBSYSTEM_MFA,
                        event = EVENT_ADMIN_MFA_STATE,
                        action = "verify",
                        access_key = %MaskedAccessKey(access_key),
                        recovery_codes_remaining = remaining,
                        result = "recovery_code_used",
                        "admin mfa state"
                    );
                }
                emit_audit(audit, record);
                Ok(verification)
            }
            Err(err) => {
                emit_audit(
                    audit,
                    AccountAuditRecord::failure(
                        AccountAuditOperation::MfaVerify,
                        access_key,
                        identity_type,
                        audit_failure_for(&err),
                    ),
                );
                Err(map_service_error(err))
            }
        }
    })
}

fn empty_ok() -> AdminResponse {
    let mut header = hyper::HeaderMap::new();
    header.insert(http::header::CONTENT_LENGTH, "0".parse().expect("valid header value"));
    AdminResponse::with_headers(StatusCode::OK, Body::empty(), header)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::ADMIN_PREFIX;

    #[test]
    fn routes_are_registered() {
        let mut router: S3Router<AdminOperation> = S3Router::new(false);
        register_mfa_route(&mut router).expect("register mfa routes");

        assert!(router.contains_route(Method::GET, ACCOUNT_MFA_ROUTE));
        assert!(router.contains_route(Method::POST, ACCOUNT_MFA_ENROLL_ROUTE));
        assert!(router.contains_route(Method::POST, ACCOUNT_MFA_ACTIVATE_ROUTE));
        assert!(router.contains_route(Method::POST, ACCOUNT_MFA_DISABLE_ROUTE));
        assert!(router.contains_route(Method::POST, ACCOUNT_MFA_RECOVERY_CODES_ROUTE));
        assert!(router.contains_route(Method::GET, MFA_CHALLENGE_ROUTE));
        assert!(router.contains_route(Method::GET, USER_MFA_ROUTE));
        assert!(router.contains_route(Method::DELETE, USER_MFA_ROUTE));
    }

    #[test]
    fn route_constants_stay_under_the_admin_prefix() {
        for route in [
            ACCOUNT_MFA_ROUTE,
            ACCOUNT_MFA_ENROLL_ROUTE,
            ACCOUNT_MFA_ACTIVATE_ROUTE,
            ACCOUNT_MFA_DISABLE_ROUTE,
            ACCOUNT_MFA_RECOVERY_CODES_ROUTE,
            MFA_CHALLENGE_ROUTE,
            USER_MFA_ROUTE,
        ] {
            assert!(route.starts_with(ADMIN_PREFIX), "{route} is outside the admin prefix");
        }
    }

    #[test]
    fn wrong_and_replayed_codes_produce_the_same_response() {
        // The service already collapses them; this pins that the HTTP layer does
        // not reintroduce the distinction through its message or status.
        let first = map_service_error(MfaServiceError::InvalidCode);
        let second = map_service_error(MfaServiceError::InvalidCode);

        assert_eq!(first.code(), &S3ErrorCode::AccessDenied);
        assert_eq!(first.to_string(), second.to_string());
        assert!(!first.to_string().contains("replay"));
    }

    #[test]
    fn a_lockout_is_reported_as_backpressure_with_its_retry_hint() {
        let error = map_service_error(MfaServiceError::Locked {
            retry_after_seconds: 900,
        });

        assert_eq!(error.code(), &S3ErrorCode::SlowDown);
        assert!(error.to_string().contains("900"), "{error}");
    }

    #[test]
    fn an_unavailable_enrollment_reports_the_remedy() {
        let error = map_service_error(MfaServiceError::EnrollmentUnavailable(
            rustfs_iam::mfa::store::ENROLLMENT_UNAVAILABLE_REASON,
        ));

        assert_eq!(error.code(), &S3ErrorCode::NotImplemented);
        assert!(error.to_string().contains("RUSTFS_IAM_MASTER_KEY"), "{error}");
    }

    #[test]
    fn service_failures_all_have_an_audit_class() {
        for error in [
            MfaServiceError::NotEnabled,
            MfaServiceError::NoPendingEnrollment,
            MfaServiceError::AlreadyEnabled,
            MfaServiceError::InvalidCode,
            MfaServiceError::Locked { retry_after_seconds: 1 },
            MfaServiceError::InvalidChallenge,
            MfaServiceError::Internal("x".to_string()),
            MfaServiceError::EnrollmentUnavailable("x"),
        ] {
            // Every variant must map, so a new one cannot silently audit as a
            // wrong code.
            let class = audit_failure_for(&error);
            assert!(!class.as_str().is_empty());
        }
    }

    #[test]
    fn the_target_access_key_is_required_for_the_administrative_routes() {
        let request = |uri: &str| crate::admin::operation::test_support::TestRequest::new(Method::GET, uri).build();

        // No query at all, and an explicitly empty value, must both be refused
        // rather than resolving to some default identity.
        assert!(parse_user_mfa_query(&request("http://localhost/rustfs/admin/v3/user/mfa")).is_err());
        assert!(parse_user_mfa_query(&request("http://localhost/rustfs/admin/v3/user/mfa?accessKey=")).is_err());
        assert_eq!(
            parse_user_mfa_query(&request("http://localhost/rustfs/admin/v3/user/mfa?accessKey=sinan")).expect("parse"),
            "sinan"
        );
    }

    #[test]
    #[serial_test::serial]
    fn enrollment_waiting_for_user_deletion_cannot_target_the_replacement() {
        use rustfs_iam::store::{Store as _, object::IAM_CONFIG_PREFIX};
        use rustfs_iam::sys::UserChange;
        use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq};
        crate::app::gating_test_env::run_large_stack_test("mfa-owner-replacement", || async {
            let (_directory, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
            ObjectStore::new(store.clone())
                .save_iam_config(serde_json::json!({"version":1}), format!("{}/format.json", *IAM_CONFIG_PREFIX))
                .await
                .unwrap();
            let iam = rustfs_iam::build_iam_sys(store).await.unwrap();
            let name = format!("mfa-owner-{}", uuid::Uuid::new_v4().simple());
            let input = AddOrUpdateUserReq {
                secret_key: "mfa-owner-fixture".to_owned(),
                policy: None,
                status: AccountStatus::Enabled,
            };
            iam.create_user(&name, &input).await.unwrap();
            let owner = EnrollmentOwner {
                iam: iam.clone(),
                revision: iam.user_status_with_revision(&name).await.unwrap().1,
            };
            assert!(owner.revision.is_some());
            let deletion = iam.prepare_user_change(&name, UserChange::Delete, |_| true).await.unwrap();
            let mut waiting = Box::pin(EnrollmentOwner::pin(Some(&owner), &name));
            assert!(futures::poll!(&mut waiting).is_pending());
            deletion.commit().await.unwrap();
            assert!(waiting.await.is_err());
            iam.create_user(&name, &input).await.unwrap();
            assert!(EnrollmentOwner::pin(Some(&owner), &name).await.is_err());
        });
    }

    #[test]
    #[serial_test::serial]
    fn reenroll_requires_step_up_and_enforces_lockout() {
        crate::app::gating_test_env::run_large_stack_test("admin-mfa-reenroll-step-up", || async {
            use crate::admin::operation::test_support::TestRequest;
            use rustfs_iam::mfa::TotpSecret;
            use rustfs_iam::sys::SESSION_POLICY_NAME;
            use rustfs_madmin::account::{MfaEnrollResponse, RecoveryCodesResponse};
            use rustfs_policy::auth::get_new_credentials_with_metadata;
            use serde_json::json;
            use std::collections::HashMap;

            temp_env::async_with_vars([("RUSTFS_IAM_MASTER_KEY", Some("mfa-handler-step-up-master-key"))], async {
                let root_cred = rustfs_credentials::get_global_action_cred().unwrap_or_else(|| {
                    let _ = rustfs_credentials::init_global_action_credentials(
                        Some("root-mfa-test".to_owned()),
                        Some("root-secret-mfa-test".to_owned()),
                    );
                    rustfs_credentials::get_global_action_cred().expect("global action credentials initialized")
                });
                let canonical = crate::app::gating_test_env::shared_gating_ambient().await;
                if canonical.action_credentials().get().is_none() {
                    let _ = canonical.publish_action_credentials(root_cred.clone());
                }
                let iam = canonical.iam().handle();
                let active_root = canonical
                    .action_credentials()
                    .get()
                    .expect("canonical AppContext must expose action credentials");

                let suffix = uuid::Uuid::new_v4().simple().to_string();
                let user_a = format!("mfa-lock-user-{suffix}");
                let user_b = format!("mfa-reenroll-user-{suffix}");
                let secret = "mfa-user-secret-0123456789";

                for user in [&user_a, &user_b] {
                    iam.create_user(
                        user,
                        &rustfs_madmin::AddOrUpdateUserReq {
                            secret_key: secret.to_owned(),
                            policy: None,
                            status: rustfs_madmin::AccountStatus::Enabled,
                        },
                    )
                    .await
                    .expect("create MFA test user");
                }

                let exp_ts = (OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp();
                let user_a_cred = iam.get_user(&user_a).await.expect("user_a exists").credentials;
                let user_b_cred = iam.get_user(&user_b).await.expect("user_b exists").credentials;

                // Restricted STS session must be refused enrollment outright (#3353).
                let s3_only_b64 = base64_simd::URL_SAFE_NO_PAD.encode_to_string(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::public/*"]}]}"#,
                );
                let restricted_claims = HashMap::from([
                    ("parent".to_owned(), json!(user_a)),
                    ("exp".to_owned(), json!(exp_ts)),
                    (SESSION_POLICY_NAME.to_owned(), json!(s3_only_b64)),
                ]);
                let mut restricted_sts = get_new_credentials_with_metadata(&restricted_claims, &active_root.secret_key)
                    .expect("mint restricted sts");
                restricted_sts.parent_user = user_a.clone();
                iam.set_temp_user_from_parent(&restricted_sts, &user_a_cred)
                    .await
                    .expect("persist restricted sts");

                let restricted_enroll_req = TestRequest::new(Method::POST, ACCOUNT_MFA_ENROLL_ROUTE)
                    .header("x-amz-security-token", &restricted_sts.session_token)
                    .credentials(
                        &restricted_sts.access_key,
                        &restricted_sts.secret_key,
                        Some(&restricted_sts.session_token),
                    )
                    .build();
                assert_eq!(
                    AccountMfaEnrollHandler::Compatible
                        .call(restricted_enroll_req, Params::new())
                        .await
                        .expect_err("restricted STS must not enroll parent MFA")
                        .code(),
                    &S3ErrorCode::InvalidRequest
                );

                // Unrestricted Console STS sessions for user_a and user_b.
                let mut console_a = get_new_credentials_with_metadata(
                    &HashMap::from([("parent".to_owned(), json!(user_a)), ("exp".to_owned(), json!(exp_ts))]),
                    &active_root.secret_key,
                )
                .expect("mint console_a sts");
                console_a.parent_user = user_a.clone();
                iam.set_temp_user_from_parent(&console_a, &user_a_cred)
                    .await
                    .expect("persist console_a sts");

                let mut console_b = get_new_credentials_with_metadata(
                    &HashMap::from([("parent".to_owned(), json!(user_b)), ("exp".to_owned(), json!(exp_ts))]),
                    &active_root.secret_key,
                )
                .expect("mint console_b sts");
                console_b.parent_user = user_b.clone();
                iam.set_temp_user_from_parent(&console_b, &user_b_cred)
                    .await
                    .expect("persist console_b sts");

                // First-time enrollment works without a body for an unrestricted Console STS session.
                let enroll_first = async |sts: &rustfs_credentials::Credentials| -> RecoveryCodesResponse {
                    let req = TestRequest::new(Method::POST, ACCOUNT_MFA_ENROLL_ROUTE)
                        .header("x-amz-security-token", &sts.session_token)
                        .credentials(&sts.access_key, &sts.secret_key, Some(&sts.session_token))
                        .build();
                    let (status, _, mut body) = AccountMfaEnrollHandler::Compatible
                        .call(req, Params::new())
                        .await
                        .expect("first-time enroll should succeed")
                        .into_parts();
                    assert_eq!(status, StatusCode::OK);
                    let bytes = body.store_all_limited(65536).await.expect("read enroll response");
                    let enrolled: MfaEnrollResponse = serde_json::from_slice(&bytes).expect("parse enroll response");
                    let totp = TotpSecret::from_base32(&enrolled.secret_base32).expect("valid base32 secret");
                    let code = totp.code_at(OffsetDateTime::now_utc().unix_timestamp() as u64);

                    let activate_req = TestRequest::new(Method::POST, ACCOUNT_MFA_ACTIVATE_ROUTE)
                        .header("x-amz-security-token", &sts.session_token)
                        .credentials(&sts.access_key, &sts.secret_key, Some(&sts.session_token))
                        .body(serde_json::to_vec(&json!({ "code": code })).expect("serialize activate"))
                        .build();
                    let (status, _, mut body) = AccountMfaActivateHandler::Compatible
                        .call(activate_req, Params::new())
                        .await
                        .expect("activate should succeed")
                        .into_parts();
                    assert_eq!(status, StatusCode::OK);
                    let bytes = body.store_all_limited(65536).await.expect("read activate response");
                    serde_json::from_slice(&bytes).expect("parse recovery codes")
                };

                let codes_a = enroll_first(&console_a).await;
                let codes_b = enroll_first(&console_b).await;

                let challenge_request = TestRequest::new(Method::POST, "/rustfs/admin/v5/account:beginMfaChallenge")
                    .credentials(&user_a, secret, None)
                    .build();
                let (status, headers, mut body) = BeginMfaChallengeV5Handler
                    .call(challenge_request, Params::new())
                    .await
                    .expect("enrolled user's v5 challenge")
                    .into_parts();
                assert_eq!(status, StatusCode::OK);
                assert_eq!(headers[http::header::CACHE_CONTROL], "no-store");
                let payload = body.store_all_limited(4096).await.expect("small challenge response");
                let challenge: serde_json::Value = serde_json::from_slice(&payload).expect("JSON challenge");
                assert_eq!(challenge["required"], true);
                assert!(challenge["challenge"].as_str().is_some_and(|token| !token.is_empty()));
                assert!(
                    challenge["expireTime"]
                        .as_str()
                        .and_then(|value| OffsetDateTime::parse(value, &time::format_description::well_known::Rfc3339).ok())
                        .is_some_and(|expiry| expiry > OffsetDateTime::now_utc())
                );
                assert_eq!(challenge.as_object().expect("challenge resource").len(), 3);

                // Re-enrolling without a body is refused with 400 InvalidRequest.
                let empty_reenroll = TestRequest::new(Method::POST, ACCOUNT_MFA_ENROLL_ROUTE)
                    .header("x-amz-security-token", &console_a.session_token)
                    .credentials(&console_a.access_key, &console_a.secret_key, Some(&console_a.session_token))
                    .body(b"{}".to_vec())
                    .build();
                assert_eq!(
                    AccountMfaEnrollHandler::Compatible
                        .call(empty_reenroll, Params::new())
                        .await
                        .expect_err("re-enroll without step-up payload must fail")
                        .code(),
                    &S3ErrorCode::InvalidRequest
                );

                // Re-enrolling with a wrong current_secret_key is refused with 403 AccessDenied.
                let wrong_secret_reenroll = TestRequest::new(Method::POST, ACCOUNT_MFA_ENROLL_ROUTE)
                    .header("x-amz-security-token", &console_a.session_token)
                    .credentials(&console_a.access_key, &console_a.secret_key, Some(&console_a.session_token))
                    .body(
                        serde_json::to_vec(&json!({
                            "code": codes_a.recovery_codes[0],
                            "current_secret_key": "wrong-secret-0123456789",
                        }))
                        .expect("serialize wrong-secret payload"),
                    )
                    .build();
                assert_eq!(
                    AccountMfaEnrollHandler::Compatible
                        .call(wrong_secret_reenroll, Params::new())
                        .await
                        .expect_err("re-enroll with wrong secret key must fail")
                        .code(),
                    &S3ErrorCode::AccessDenied
                );

                // Five wrong step-up codes during re-enroll persist failures and trigger 503 SlowDown.
                for attempt in 1..=5 {
                    let wrong_code_req = TestRequest::new(Method::POST, ACCOUNT_MFA_ENROLL_ROUTE)
                        .header("x-amz-security-token", &console_a.session_token)
                        .credentials(&console_a.access_key, &console_a.secret_key, Some(&console_a.session_token))
                        .body(
                            serde_json::to_vec(&json!({
                                "code": "ZZZZ-ZZZZ-ZZZZ-ZZZZ-ZZZZ",
                                "current_secret_key": secret,
                            }))
                            .expect("serialize wrong-code payload"),
                        )
                        .build();
                    let err = AccountMfaEnrollHandler::Compatible
                        .call(wrong_code_req, Params::new())
                        .await
                        .expect_err("wrong step-up code must fail");
                    assert_eq!(err.code(), &S3ErrorCode::AccessDenied, "attempt {attempt}");
                }
                let locked_req = TestRequest::new(Method::POST, ACCOUNT_MFA_ENROLL_ROUTE)
                    .header("x-amz-security-token", &console_a.session_token)
                    .credentials(&console_a.access_key, &console_a.secret_key, Some(&console_a.session_token))
                    .body(
                        serde_json::to_vec(&json!({
                            "code": codes_a.recovery_codes[0],
                            "current_secret_key": secret,
                        }))
                        .expect("serialize locked payload"),
                    )
                    .build();
                assert_eq!(
                    AccountMfaEnrollHandler::Compatible
                        .call(locked_req, Params::new())
                        .await
                        .expect_err("locked identity must receive SlowDown even with a valid code")
                        .code(),
                    &S3ErrorCode::SlowDown
                );

                // Valid step-up proof (current_secret_key + valid recovery code) succeeds on user_b.
                let valid_reenroll = TestRequest::new(Method::POST, ACCOUNT_MFA_ENROLL_ROUTE)
                    .header("x-amz-security-token", &console_b.session_token)
                    .credentials(&console_b.access_key, &console_b.secret_key, Some(&console_b.session_token))
                    .body(
                        serde_json::to_vec(&json!({
                            "code": codes_b.recovery_codes[0],
                            "current_secret_key": secret,
                        }))
                        .expect("serialize valid re-enroll payload"),
                    )
                    .build();
                let (status, _, mut body) = AccountMfaEnrollHandler::Compatible
                    .call(valid_reenroll, Params::new())
                    .await
                    .expect("proven re-enrollment should succeed")
                    .into_parts();
                assert_eq!(status, StatusCode::OK);
                let bytes = body.store_all_limited(65536).await.expect("read re-enroll response");
                let replacement: MfaEnrollResponse = serde_json::from_slice(&bytes).expect("parse replacement response");
                assert!(!replacement.secret_base32.is_empty());

                // GHSA-grp4-cc26-r43m: the administrative reset must honor the parent identity boundary.
                let policy = rustfs_policy::policy::Policy::parse_config(
                    br#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["admin:EnableUser"]}]}"#,
                )
                .expect("reset permission");
                iam.set_policy(&user_a, policy).await.expect("store policy");
                iam.policy_db_set(&user_a, rustfs_iam::store::UserType::Reg, false, &user_a).await.expect("grant reset");
                let (service, _) = iam.new_service_account(&user_a, None, rustfs_iam::sys::NewServiceAccountOpts {
                    access_key: format!("svc-{suffix}"),
                    secret_key: secret.to_owned(),
                    ..Default::default()
                }).await.expect("create inherited service account");
                let reset = |key: &str, secret: &str| {
                    TestRequest::new(Method::DELETE, format!("{USER_MFA_ROUTE}?accessKey={user_a}"))
                        .credentials(key, secret, None)
                        .build()
                };
                let req = reset(&service.access_key, secret);
                let store = store_from_req(&req).expect("MFA store");
                let err = UserMfaResetHandler {}.call(req, Params::new()).await.expect_err("parent reset must be refused");
                assert_eq!(err.code(), &S3ErrorCode::InvalidRequest);
                assert!(mfa_service::is_enabled(store.clone(), &user_a, OffsetDateTime::now_utc()).await.expect("preserved MFA"));
                UserMfaResetHandler {}.call(reset(&active_root.access_key, &active_root.secret_key), Params::new()).await.expect("admin reset for another user");
                assert!(!mfa_service::is_enabled(store, &user_a, OffsetDateTime::now_utc()).await.expect("reset MFA"));
            })
            .await;
        });
    }
}
