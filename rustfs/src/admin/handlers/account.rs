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

//! Self-service account endpoints.
//!
//! * `GET  /rustfs/admin/v3/account/info`     — describe the caller to itself
//! * `POST /rustfs/admin/v3/account/password` — rotate the caller's own secret
//!
//! These act on whoever is calling rather than on a target named in the
//! request. Rotation honors explicit policy denials and requires a proof-of-
//! knowledge check, because a signature only proves that a credential was
//! *used* — the Console signs with a short-lived STS session, so a hijacked
//! browser tab could otherwise rewrite the parent identity's password without
//! ever knowing it.
//!
//! Who may rotate a secret at all is decided by
//! [`crate::admin::service::caller_identity`], not here.

use super::account_audit::{
    AccountAuditContext, AccountAuditFailure, AccountAuditOperation, AccountAuditRecord, emit as emit_audit,
};
use super::iam_error::iam_error_to_s3_error;
use super::owned_admin_json_response;
use super::site_replication::site_replication_iam_change_hook;
use super::supervise_admin_mutation;
use super::{admin_v5::read_limited_json_body, self_service_v5};
use crate::admin::auth::{
    AdminResourceScope, SelfServiceMutation, action_credentials_from_envelope,
    authorize_authenticated_admin_envelope_with_context_and_scope, ready_iam_handle_from_envelope, validate_admin_request,
};
use crate::admin::operation::{AdminRequest, AdminResponse, Operation};
use crate::admin::router::{AdminOperation, S3Router};
use crate::admin::runtime_sources::{
    AppContext, app_context_from_envelope, current_action_credentials, current_ready_iam_handle, object_store_from_envelope,
};
use crate::admin::service::caller_identity::{CallerIdentity, OidcProfileFields, oidc_profile_fields};
use crate::admin::storage_api::s3::{self, S3ErrorCode, S3Result};
use crate::admin::utils::{owned_json_response, read_compatible_admin_body};
use crate::auth::constant_time_eq;
use futures::future::BoxFuture;
use http::StatusCode;
use hyper::Method;
use matchit::Params;
use rustfs_config::MAX_ADMIN_REQUEST_BODY_SIZE;
use rustfs_iam::error::{Error as IamError, is_err_config_not_found, is_err_no_such_policy, is_err_no_such_user};
use rustfs_iam::mfa::{service as mfa_service, store as mfa_store};
use rustfs_iam::sys::{
    PLUGIN_ATTEMPT_CREDENTIAL_CLAIM, claims_have_policy_boundary, is_rustfs_oidc_claims, with_scoped_root_credentials,
};
use rustfs_madmin::account::{AccountMfaSummary, ChangePasswordRequest, IdentityType, SelfAccountInfo, SetUserSecretKeyRequest};
use rustfs_madmin::{AccountStatus, AddOrUpdateUserReq, SITE_REPL_API_VERSION, SRIAMItem, SRIAMUser};
use rustfs_policy::auth::is_secret_key_valid;
use rustfs_policy::policy::action::{Action, AdminAction};
use rustfs_utils::MaskedAccessKey;
use std::sync::Arc;
use time::OffsetDateTime;
use tracing::{info, warn};

pub(super) const LOG_COMPONENT_ADMIN: &str = "admin";
pub(super) const LOG_SUBSYSTEM_ACCOUNT: &str = "account";
pub(super) const EVENT_ADMIN_ACCOUNT_STATE: &str = "admin_account_state";

pub(crate) const ACCOUNT_INFO_ROUTE: &str = "/rustfs/admin/v3/account/info";
pub(crate) const ACCOUNT_PASSWORD_ROUTE: &str = "/rustfs/admin/v3/account/password";

pub fn register_account_route(r: &mut S3Router<AdminOperation>) -> std::io::Result<()> {
    r.insert(Method::GET, ACCOUNT_INFO_ROUTE, AdminOperation(&SelfAccountInfoHandler {}))?;
    r.insert(
        Method::POST,
        ACCOUNT_PASSWORD_ROUTE,
        AdminOperation(&ChangeOwnPasswordHandler::Compatible),
    )?;

    Ok(())
}

/// Records absent builtin identity or policy data that legitimately falls
/// back to a federated/STS or empty-policy view. Any other IAM error is a
/// backend failure rather than absence.
fn is_absent_identity_record(error: &IamError) -> bool {
    is_err_no_such_user(error) || is_err_config_not_found(error) || matches!(error, IamError::IAMActionNotAllowed)
}

fn is_absent_policy_record(error: &IamError) -> bool {
    is_err_no_such_policy(error)
        || is_err_no_such_user(error)
        || is_err_config_not_found(error)
        || matches!(error, IamError::IAMActionNotAllowed)
}

fn account_info_iam_unavailable() -> rustfs_s3_types::S3Error {
    s3::error(S3ErrorCode::ServiceUnavailable, "failed to load account information from IAM")
}

/// `GET /rustfs/admin/v3/account/info`
pub struct SelfAccountInfoHandler {}

#[derive(Debug, serde::Serialize)]
struct SelfAccountInfoResponse {
    #[serde(flatten)]
    account: SelfAccountInfo,
    #[serde(flatten)]
    profile: OidcProfileFields,
}

#[async_trait::async_trait]
impl Operation for SelfAccountInfoHandler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let caller = CallerIdentity::resolve_envelope(req.envelope()).await?;
        let iam_store =
            current_ready_iam_handle().map_err(|_| s3::error(S3ErrorCode::InternalError, "iam is not initialized"))?;

        let is_oidc = is_rustfs_oidc_claims(caller.credentials.claims_or_empty());
        // Root has no IAM record at all — `check_key` special-cases it — so its
        // status and memberships are synthesized rather than looked up.
        let (status, member_of, has_builtin_user) = if matches!(caller.identity_type, IdentityType::Root) || is_oidc {
            ("enabled".to_string(), Vec::new(), false)
        } else {
            match iam_store.get_user_info(&caller.access_key).await {
                Ok(info) => (info.status.as_ref().to_string(), info.member_of.unwrap_or_default(), true),
                // A federated, STS, or service-account session has no builtin
                // user record; that is not an error, it just means there is
                // nothing builtin to report.
                Err(error) if is_absent_identity_record(&error) => ("enabled".to_string(), Vec::new(), false),
                Err(_) => return Err(account_info_iam_unavailable()),
            }
        };

        let policies = if matches!(caller.identity_type, IdentityType::Sts) {
            let (sts_policies, has_sts_mapping) = iam_store
                .sts_policy_db_get_with_identity_mapping(&caller.access_key, &caller.credentials.groups)
                .await
                .map_err(|_| account_info_iam_unavailable())?;
            if is_oidc || !has_builtin_user || has_sts_mapping {
                sts_policies
            } else {
                match iam_store.policy_db_get(&caller.access_key, &caller.credentials.groups).await {
                    Ok(policies) => policies,
                    Err(error) if is_absent_policy_record(&error) => sts_policies,
                    Err(_) => return Err(account_info_iam_unavailable()),
                }
            }
        } else {
            match iam_store.policy_db_get(&caller.access_key, &caller.credentials.groups).await {
                Ok(policies) => policies,
                Err(error) if is_absent_policy_record(&error) => Vec::new(),
                Err(_) => return Err(account_info_iam_unavailable()),
            }
        };

        let mfa = account_mfa(&req, &caller).await?;
        let profile = oidc_profile_fields(&caller.credentials);
        let info = SelfAccountInfoResponse {
            account: SelfAccountInfo {
                access_key: caller.access_key.clone(),
                identity_type: caller.identity_type,
                session_access_key: caller.session_access_key.clone(),
                is_admin: caller.is_owner,
                status,
                member_of,
                policies,
                credentials_source: caller.credentials_source,
                mutable: caller.mutability(),
                mfa,
            },
            profile,
        };

        owned_admin_json_response(req.uri().path(), &caller.credentials.secret_key, StatusCode::OK, &info)
    }
}

async fn account_mfa(req: &AdminRequest, caller: &CallerIdentity) -> S3Result<AccountMfaSummary> {
    let mfa = match object_store_from_envelope(req.envelope()) {
        Some(store) => {
            let status = mfa_service::status(store, &caller.access_key, OffsetDateTime::now_utc())
                .await
                .map_err(|err| s3::error(S3ErrorCode::InternalError, format!("{err}")))?;
            AccountMfaSummary {
                enabled: status.enabled,
                pending: status.pending,
                activated_at: status.activated_at,
                recovery_codes_remaining: status.recovery_codes_remaining,
                last_verified_at: status.last_verified_at,
                // Enrollment availability is the MFA capability, not the
                // password one: a root identity may protect its console
                // login even though its secret key is fixed.
                enrollment_available: status.enrollment_available && caller.mfa_denial.is_none(),
                enrollment_blocked_reason: match caller.mfa_denial {
                    Some(denial) => Some(denial.message().to_string()),
                    None => status.enrollment_blocked_reason,
                },
            }
        }
        None => return Err(s3::error(S3ErrorCode::ServiceUnavailable, "the object store is not ready")),
    };

    Ok(mfa)
}

/// The BASIC view deliberately omits policy documents, policy attachments, and credential material.
pub struct GetAccountV5Handler;
pub struct GetAccountAdminStatusV5Handler;
pub struct GetAccountMfaV5Handler;

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountV5 {
    name: &'static str,
    access_key: String,
    identity_type: &'static str,
    credentials_source: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    session_access_key: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    display_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    email: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    picture: Option<String>,
    status: &'static str,
    is_owner: bool,
    is_admin: bool,
    member_of: Vec<String>,
    mutable: rustfs_madmin::account::AccountMutability,
    mfa: MfaSummaryV5,
    #[serde(flatten)]
    session: Option<SessionPolicyV5>,
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct SessionPolicyV5 {
    policy_status: PolicyStatusV5,
    #[serde(skip_serializing_if = "Option::is_none")]
    policies: Option<Vec<String>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    policy: Option<rustfs_policy::policy::Policy>,
}

#[derive(serde::Serialize)]
struct PolicyStatusV5 {
    state: &'static str,
}

impl SessionPolicyV5 {
    fn hidden(state: &'static str) -> Self {
        Self {
            policy_status: PolicyStatusV5 { state },
            policies: None,
            policy: None,
        }
    }
}

async fn session_policy(
    req: &AdminRequest,
    caller: &CallerIdentity,
    iam: &rustfs_iam::sys::IamSys<rustfs_iam::store::object::ObjectStore>,
) -> S3Result<SessionPolicyV5> {
    use rustfs_madmin::account::CredentialsSource;

    let cred = &caller.credentials;
    let claims = cred.claims_or_empty();
    // The combined IAM document does not express credential-specific boundaries.
    // Never show an unconstrained parent's grants to a delegated credential.
    if matches!(caller.identity_type, IdentityType::ServiceAccount)
        || (matches!(caller.identity_type, IdentityType::Sts) && caller.session_access_key.is_none())
        || claims_have_policy_boundary(claims)
        || [
            PLUGIN_ATTEMPT_CREDENTIAL_CLAIM,
            "rustfs:table-bucket",
            "rustfs:table-id",
            "rustfs:credential-scope-prefix",
        ]
        .iter()
        .any(|key| claims.contains_key(*key))
    {
        return Ok(SessionPolicyV5::hidden("PERMISSION_DENIED"));
    }
    if caller.federated && !is_rustfs_oidc_claims(claims) {
        return Ok(SessionPolicyV5::hidden("UNSUPPORTED"));
    }
    let root = action_credentials_from_envelope(req.envelope())
        .ok_or_else(|| s3::error(S3ErrorCode::ServiceUnavailable, "account authority unavailable"))?;
    let is_root = matches!(caller.credentials_source, CredentialsSource::Env) && !caller.federated;
    with_scoped_root_credentials(Some(root), async {
        // The effective role document is prepared by IAM, not by the parent's attachments.
        let names = if is_root || claims.contains_key("roleArn") {
            Ok(Vec::new())
        } else if matches!(caller.identity_type, IdentityType::Sts) {
            match iam
                .sts_policy_db_get_with_identity_mapping(&caller.access_key, &cred.groups)
                .await
            {
                Ok((names, mapped)) if caller.federated || mapped => Ok(names),
                Ok(_) => iam.policy_db_get(&caller.access_key, &cred.groups).await,
                Err(err) => Err(err),
            }
        } else {
            iam.policy_db_get(&caller.access_key, &cred.groups).await
        };
        let Ok(mut names) = names else {
            return Ok(SessionPolicyV5::hidden("UNAVAILABLE"));
        };
        let policy = super::account_info::account_display_policy(iam, cred, caller.is_owner, is_root).await;
        let state = if policy.is_some() {
            "AVAILABLE"
        } else if matches!(caller.identity_type, IdentityType::Iam) && names.is_empty() {
            "NOT_CONFIGURED"
        } else {
            return Ok(SessionPolicyV5::hidden("UNAVAILABLE"));
        };
        names.sort_unstable();
        names.dedup();
        Ok(SessionPolicyV5 {
            policy_status: PolicyStatusV5 { state },
            policies: Some(names),
            policy,
        })
    })
    .await
}

#[derive(Default, serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct MfaSummaryV5 {
    enabled: bool,
    #[serde(with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    activated_at: Option<OffsetDateTime>,
    #[serde(with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    last_verified_at: Option<OffsetDateTime>,
    remaining_codes: u32,
    enrollment_available: bool,
}

async fn account_admin_status(req: &AdminRequest, caller: &CallerIdentity) -> S3Result<bool> {
    // Match is-admin's root/parent check, independently of account/info's owner flag.
    if action_credentials_from_envelope(req.envelope()).is_some_and(|root| {
        constant_time_eq(&caller.credentials.access_key, &root.access_key)
            || constant_time_eq(&caller.credentials.parent_user, &root.access_key)
    }) {
        return Ok(true);
    }
    match authorize_authenticated_admin_envelope_with_context_and_scope(
        req.envelope(),
        &caller.credentials,
        false,
        vec![Action::AdminAction(AdminAction::AllAdminActions)],
        AdminResourceScope::bucket_object("", ""),
    )
    .await
    {
        Ok(()) => Ok(true),
        Err(err) if err.code() == &S3ErrorCode::AccessDenied => Ok(false),
        Err(err) => Err(err),
    }
}

async fn v5_account_mfa(context: &AppContext, caller: &CallerIdentity) -> S3Result<MfaSummaryV5> {
    if caller.federated {
        // A virtual parent never identifies a local MFA record.
        return Ok(MfaSummaryV5::default());
    }
    let summary = mfa_store::account_enrollment(context.object_store(), &caller.access_key)
        .await
        .map_err(|_| s3::error(S3ErrorCode::ServiceUnavailable, "account MFA status unavailable"))?;
    Ok(MfaSummaryV5 {
        enabled: summary.enabled,
        activated_at: summary.activated_at,
        last_verified_at: summary.last_verified_at,
        remaining_codes: summary.recovery_codes_remaining,
        enrollment_available: caller.mfa_denial.is_none() && mfa_store::at_rest_protection_available(),
    })
}

async fn account_caller(req: &AdminRequest) -> S3Result<(Arc<AppContext>, CallerIdentity)> {
    let context = app_context_from_envelope(req.envelope())
        .ok_or_else(|| s3::error(S3ErrorCode::ServiceUnavailable, "account authority unavailable"))?;
    let caller = CallerIdentity::resolve_envelope_with_context(req.envelope()).await?;
    Ok((context, caller))
}

async fn summary_caller(req: &AdminRequest) -> S3Result<(Arc<AppContext>, CallerIdentity)> {
    if req.uri().query().is_some_and(|query| !query.is_empty()) {
        return Err(s3::error(S3ErrorCode::InvalidArgument, "unexpected account query"));
    }
    account_caller(req).await
}

fn account_response(req: &AdminRequest, context: &Arc<AppContext>, value: &impl serde::Serialize) -> S3Result<AdminResponse> {
    // Do not combine credentials, policy and MFA from different server generations.
    if !app_context_from_envelope(req.envelope()).is_some_and(|live| Arc::ptr_eq(&live, context)) {
        return Err(s3::error(S3ErrorCode::ServiceUnavailable, "account authority changed"));
    }
    owned_json_response(StatusCode::OK, value)
}

#[async_trait::async_trait]
impl Operation for GetAccountAdminStatusV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (context, caller) = summary_caller(&req).await?;
        let is_admin = account_admin_status(&req, &caller).await?;
        account_response(&req, &context, &serde_json::json!({"name":"account/adminStatus", "isAdmin":is_admin}))
    }
}

#[derive(serde::Serialize)]
#[serde(rename_all = "camelCase")]
struct AccountMfaV5 {
    name: &'static str,
    enabled: bool,
    #[serde(with = "time::serde::rfc3339::option", skip_serializing_if = "Option::is_none")]
    activated_at: Option<OffsetDateTime>,
    remaining_codes: u32,
}

#[async_trait::async_trait]
impl Operation for GetAccountMfaV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let (context, caller) = summary_caller(&req).await?;
        let mfa = v5_account_mfa(&context, &caller).await?;
        account_response(
            &req,
            &context,
            &AccountMfaV5 {
                name: "account/mfa",
                enabled: mfa.enabled,
                activated_at: mfa.activated_at,
                remaining_codes: mfa.remaining_codes,
            },
        )
    }
}

#[async_trait::async_trait]
impl Operation for GetAccountV5Handler {
    async fn call(&self, req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        use rustfs_madmin::account::CredentialsSource;

        let session_view = match req.uri().query() {
            None | Some("" | "view=BASIC") => false,
            Some("view=SESSION") => true,
            _ => return Err(s3::error(S3ErrorCode::InvalidArgument, "unsupported account query")),
        };
        let (context, caller) = account_caller(&req).await?;
        let iam = ready_iam_handle_from_envelope(Some(req.envelope()))?;
        let (status, member_of) = if matches!(caller.credentials_source, CredentialsSource::Env) || caller.federated {
            // Neither bootstrap credentials nor federated subjects have a local IAM user record.
            ("ENABLED", Vec::new())
        } else {
            let user = iam.get_user_info(&caller.access_key).await.map_err(iam_error_to_s3_error)?;
            let status = match user.status {
                AccountStatus::Enabled => "ENABLED",
                AccountStatus::Disabled => "DISABLED",
            };
            (status, user.member_of.unwrap_or_default())
        };
        let is_admin = account_admin_status(&req, &caller).await?;
        let mfa = v5_account_mfa(&context, &caller).await?;
        let session = if session_view {
            Some(session_policy(&req, &caller, &iam).await?)
        } else {
            None
        };
        let profile = oidc_profile_fields(&caller.credentials);
        let info = AccountV5 {
            name: "account",
            mutable: caller.mutability(),
            access_key: caller.access_key,
            identity_type: match caller.identity_type {
                IdentityType::Root => "ROOT",
                IdentityType::Iam => "IAM",
                IdentityType::Sts => "STS",
                IdentityType::ServiceAccount => "SERVICE_ACCOUNT",
            },
            credentials_source: match caller.credentials_source {
                CredentialsSource::Env => "ENV",
                CredentialsSource::Iam => "IAM",
            },
            session_access_key: caller.session_access_key,
            display_name: profile.display_name.or(profile.username),
            email: profile.email,
            picture: profile.picture,
            status,
            is_owner: caller.is_owner,
            is_admin,
            member_of,
            session,
            mfa,
        };
        account_response(&req, &context, &info)
    }
}

/// `POST /rustfs/admin/v3/account/password`
pub(super) enum ChangeOwnPasswordHandler {
    Compatible,
    V5,
}

#[async_trait::async_trait]
impl Operation for ChangeOwnPasswordHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let signing_secret = req
            .credentials()
            .ok_or_else(|| s3::error(S3ErrorCode::AccessDenied, "authentication required"))?
            .require_secret_key()
            .map_err(|_| s3::error(S3ErrorCode::AccessDenied, "the request credential carries no secret key"))?
            .to_string();
        let caller = match self {
            Self::Compatible => CallerIdentity::resolve_envelope(req.envelope()).await?,
            Self::V5 => CallerIdentity::resolve_envelope_with_context(req.envelope()).await?,
        };
        let audit = AccountAuditContext::from_envelope(req.envelope());

        if let Err(err) = caller.ensure_credential_mutation_allowed() {
            emit_audit(
                &audit,
                AccountAuditRecord::failure(
                    AccountAuditOperation::ChangeOwnPassword,
                    &caller.access_key,
                    caller.identity_type,
                    AccountAuditFailure::NotPermittedForCredential,
                )
                .with_session_access_key(caller.session_access_key.as_deref()),
            );
            return Err(err);
        }

        let iam_store = match self {
            Self::Compatible => {
                current_ready_iam_handle().map_err(|_| s3::error(S3ErrorCode::ServiceUnavailable, "iam unavailable"))?
            }
            Self::V5 => ready_iam_handle_from_envelope(Some(req.envelope()))?,
        };
        SelfServiceMutation::Password
            .check_for_iam(iam_store.clone(), &req, &caller.credentials, caller.is_owner)
            .await?;

        let path = req.uri().path().to_string();
        let request: ChangePasswordRequest = match self {
            Self::V5 => read_limited_json_body::<self_service_v5::ChangePassword>(&mut req, self_service_v5::LIMIT)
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
                    .map_err(|e| s3::error(S3ErrorCode::InvalidRequest, format!("invalid change-password request: {e}")))?
            }
        };

        // An STS session signs with its own secret. A direct IAM request must
        // have been signed with the same password the caller is replacing.
        let expected_signing_secret = if caller.identity_type == IdentityType::Sts {
            &caller.credentials.secret_key
        } else {
            &request.current_secret_key
        };
        if !constant_time_eq(expected_signing_secret, &signing_secret) {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_ACCOUNT,
                event = EVENT_ADMIN_ACCOUNT_STATE,
                action = "change_own_password",
                access_key = %MaskedAccessKey(&caller.access_key),
                result = "invalid_current_secret",
                "admin account state"
            );
            emit_audit(
                &audit,
                AccountAuditRecord::failure(
                    AccountAuditOperation::ChangeOwnPassword,
                    &caller.access_key,
                    caller.identity_type,
                    AccountAuditFailure::InvalidCurrentSecret,
                )
                .with_session_access_key(caller.session_access_key.as_deref()),
            );
            // Deliberately the same message the validation failures below use,
            // so a caller cannot distinguish "wrong current password" from
            // "new password rejected" by probing.
            return Err(s3::error(S3ErrorCode::InvalidRequest, "the current secret key is incorrect"));
        }

        if let Err(err) = validate_new_secret_key(&request) {
            emit_audit(
                &audit,
                AccountAuditRecord::failure(
                    AccountAuditOperation::ChangeOwnPassword,
                    &caller.access_key,
                    caller.identity_type,
                    AccountAuditFailure::InvalidNewSecret,
                )
                .with_session_access_key(caller.session_access_key.as_deref()),
            );
            return Err(err);
        }

        let access_key = caller.access_key.clone();
        let current_secret_key = request.current_secret_key;
        let new_secret_key = request.new_secret_key;
        let identity_type = caller.identity_type;
        let session_credentials = (identity_type == IdentityType::Sts).then(|| caller.credentials.clone());
        let session_access_key = caller.session_access_key.clone();
        let audit_for_task = audit.clone();
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());

        // Detached from request cancellation: a client that disconnects between
        // the secret write and the session revocation must not leave the old
        // sessions alive against a rotated secret.
        let sessions_revoked = supervise_admin_mutation("change own password", async move {
            let rotation = match session_credentials.as_ref() {
                Some(session) => {
                    iam_store
                        .change_own_secret_key_from_session(&access_key, &current_secret_key, &new_secret_key, session)
                        .await
                }
                None => {
                    iam_store
                        .change_own_secret_key(&access_key, &current_secret_key, &new_secret_key)
                        .await
                }
            };
            let (updated_at, status, revoked) = rotation.map_err(|error| {
                if matches!(error, rustfs_iam::error::Error::IAMActionNotAllowed) {
                    emit_audit(
                        &audit_for_task,
                        AccountAuditRecord::failure(
                            AccountAuditOperation::ChangeOwnPassword,
                            &access_key,
                            identity_type,
                            AccountAuditFailure::InvalidCurrentSecret,
                        )
                        .with_session_access_key(session_access_key.as_deref()),
                    );
                    s3::error(S3ErrorCode::InvalidRequest, "the current secret key is incorrect")
                } else {
                    iam_error_to_s3_error(error)
                }
            })?;

            emit_audit(
                &audit_for_task,
                AccountAuditRecord::success(AccountAuditOperation::ChangeOwnPassword, &access_key, identity_type)
                    .with_session_access_key(session_access_key.as_deref())
                    .with_sessions_revoked(revoked),
            );

            info!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_ACCOUNT,
                event = EVENT_ADMIN_ACCOUNT_STATE,
                action = "change_own_password",
                access_key = %MaskedAccessKey(&access_key),
                sessions_revoked = revoked,
                result = "changed",
                "admin account state"
            );

            // After the local revocation: peer delivery has no ordering
            // dependency on it, and a slow peer must not delay killing the
            // old sessions here.
            let express_revocation = crate::app::express_usecase::revoke_express_principal_cluster_wide(
                revocation_context.as_deref(),
                [access_key.as_str()],
            )
            .await;
            broadcast_secret_key_rotation("change_own_password", &access_key, &new_secret_key, status, updated_at).await;
            express_revocation?;

            Ok(revoked)
        })
        .await?;

        if matches!(self, Self::V5) {
            // A successful IAM rotation also confirms session cleanup, even
            // when the caller had no outstanding sessions.
            return owned_json_response(StatusCode::OK, &serde_json::json!({"sessionsRevoked": true}));
        }
        owned_admin_json_response(
            &path,
            &caller.credentials.secret_key,
            StatusCode::OK,
            &ChangePasswordResult {
                sessions_revoked: sessions_revoked as u32,
            },
        )
    }
}

/// `PUT /rustfs/admin/v3/set-user-secret-key?accessKey=…`
///
/// Administrative reset of another identity's secret key.
///
/// Exists because the only way to change a password before this was to re-POST
/// the whole user through `add-user`, which rewrites `status` and drops the
/// policy field along with it — a password reset that silently re-enabled a
/// disabled account. This touches the secret and nothing else.
pub struct SetUserSecretKeyHandler {}

#[derive(Debug, serde::Deserialize, Default)]
struct SetUserSecretKeyQuery {
    #[serde(rename = "accessKey", alias = "access-key")]
    access_key: Option<String>,
}

#[async_trait::async_trait]
impl Operation for SetUserSecretKeyHandler {
    async fn call(&self, mut req: AdminRequest, _params: Params<'_, '_>) -> S3Result<AdminResponse> {
        let query: SetUserSecretKeyQuery = match req.uri().query() {
            Some(query) => serde_urlencoded::from_str(query)
                .map_err(|_| s3::error(S3ErrorCode::InvalidArgument, "failed to decode query"))?,
            None => SetUserSecretKeyQuery::default(),
        };
        let target = query.access_key.unwrap_or_default();
        if target.is_empty() {
            return Err(s3::error(S3ErrorCode::InvalidArgument, "access key is empty"));
        }

        let caller = CallerIdentity::resolve_envelope(req.envelope()).await?;
        let audit = AccountAuditContext::from_envelope(req.envelope());

        // The root identity is provisioned from the environment; its secret is a
        // process-wide `OnceLock` that also derives the internode RPC secret, so
        // there is nothing here that could change it.
        if current_action_credentials().is_some_and(|root| constant_time_eq(&root.access_key, &target)) {
            return Err(s3::error(
                S3ErrorCode::InvalidRequest,
                "the root identity is provisioned from the server environment and cannot be changed at runtime",
            ));
        }

        // A derived credential must not rewrite the secret of the identity it
        // was minted from: the session would otherwise be able to promote
        // itself into permanent control of that account.
        if caller.session_access_key.is_some() && caller.access_key == target {
            return Err(s3::error(
                S3ErrorCode::InvalidRequest,
                "cannot change the credentials of the parent identity of this session",
            ));
        }

        validate_admin_request(
            req.headers(),
            &caller.credentials,
            caller.is_owner,
            false,
            vec![Action::AdminAction(AdminAction::CreateUserAdminAction)],
            req.envelope(),
        )
        .await
        .inspect_err(|_| {
            emit_audit(
                &audit,
                AccountAuditRecord::failure(
                    AccountAuditOperation::ResetUserPassword,
                    &target,
                    caller.identity_type,
                    AccountAuditFailure::AccessDenied,
                )
                .with_session_access_key(Some(caller.access_key.as_str())),
            );
        })?;

        if target == caller.access_key {
            SelfServiceMutation::Password
                .check(&req, &caller.credentials, caller.is_owner)
                .await?;
        }

        let path = req.uri().path().to_string();
        let body =
            read_compatible_admin_body(req.take_body(), MAX_ADMIN_REQUEST_BODY_SIZE, &path, &caller.credentials.secret_key)
                .await?;
        let request: SetUserSecretKeyRequest = serde_json::from_slice(&body)
            .map_err(|e| s3::error(S3ErrorCode::InvalidRequest, format!("invalid set-user-secret-key request: {e}")))?;

        if !is_secret_key_valid(&request.secret_key) {
            return Err(s3::error(S3ErrorCode::InvalidArgument, "the new secret key is too short"));
        }

        let actor = caller.access_key.clone();
        let identity_type = caller.identity_type;
        let audit_for_task = audit.clone();
        let revocation_context = crate::admin::runtime_sources::app_context_from_envelope(req.envelope());

        let sessions_revoked = supervise_admin_mutation("set user secret key", async move {
            let iam_store =
                current_ready_iam_handle().map_err(|_| s3::error(S3ErrorCode::InternalError, "iam is not initialized"))?;

            // Derived credentials live outside the `iam-user` replication
            // item: rotating one here would succeed locally and silently skip
            // the peer broadcast, leaving the sites permanently diverged.
            if let Some(existing) = iam_store.get_user(&target).await
                && (existing.credentials.is_temp() || existing.credentials.is_service_account())
            {
                return Err(s3::error(
                    S3ErrorCode::InvalidRequest,
                    "the target access key is a derived credential; rotate service accounts through update-service-account",
                ));
            }

            let (updated_at, status, revoked) = iam_store
                .rotate_user_secret_key(&target, &request.secret_key)
                .await
                .map_err(iam_error_to_s3_error)?;

            emit_audit(
                &audit_for_task,
                AccountAuditRecord::success(AccountAuditOperation::ResetUserPassword, &target, identity_type)
                    .with_session_access_key(Some(actor.as_str()))
                    .with_sessions_revoked(revoked),
            );
            info!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_ACCOUNT,
                event = EVENT_ADMIN_ACCOUNT_STATE,
                action = "set_user_secret_key",
                access_key = %MaskedAccessKey(&target),
                actor_access_key = %MaskedAccessKey(&actor),
                sessions_revoked = revoked,
                result = "changed",
                "admin account state"
            );

            // After the local revocation: peer delivery has no ordering
            // dependency on it, and a slow peer must not delay killing the
            // old sessions here.
            let express_revocation = crate::app::express_usecase::revoke_express_principal_cluster_wide(
                revocation_context.as_deref(),
                [target.as_str()],
            )
            .await;
            broadcast_secret_key_rotation("set_user_secret_key", &target, &request.secret_key, status, updated_at).await;
            express_revocation?;

            Ok(revoked)
        })
        .await?;

        owned_admin_json_response(
            &path,
            &caller.credentials.secret_key,
            StatusCode::OK,
            &ChangePasswordResult {
                sessions_revoked: sessions_revoked as u32,
            },
        )
    }
}

/// Number of sessions the rotation invalidated, so a client can tell the user
/// they have been signed out elsewhere.
#[derive(Debug, serde::Serialize)]
struct ChangePasswordResult {
    sessions_revoked: u32,
}

/// The `iam-user` item a secret rotation fans out to peer sites.
///
/// The non-empty secret routes the peer through its create-user path (not the
/// status-only path), so the persisted status must ride along or a disabled
/// account would be re-enabled on the peer.
fn secret_key_rotation_item(access_key: &str, secret_key: &str, status: AccountStatus, updated_at: OffsetDateTime) -> SRIAMItem {
    SRIAMItem {
        r#type: "iam-user".to_string(),
        iam_user: Some(SRIAMUser {
            access_key: access_key.to_string(),
            is_delete_req: false,
            user_req: Some(AddOrUpdateUserReq {
                secret_key: secret_key.to_string(),
                policy: None,
                status,
            }),
            api_version: Some(SITE_REPL_API_VERSION.to_string()),
        }),
        updated_at: Some(updated_at),
        api_version: Some(SITE_REPL_API_VERSION.to_string()),
        ..Default::default()
    }
}

/// Fan a rotated secret out to peer sites.
///
/// The rotation is already durable locally; a broadcast failure only logs,
/// matching the other IAM site-replication hooks. `status` and `updated_at`
/// come from the persisting write itself, so the item carries exactly the
/// state that was stored.
fn broadcast_secret_key_rotation<'a>(
    action: &'static str,
    access_key: &'a str,
    secret_key: &'a str,
    status: AccountStatus,
    updated_at: OffsetDateTime,
) -> BoxFuture<'a, ()> {
    Box::pin(async move {
        if let Err(err) =
            site_replication_iam_change_hook(secret_key_rotation_item(access_key, secret_key, status, updated_at)).await
        {
            warn!(
                component = LOG_COMPONENT_ADMIN,
                subsystem = LOG_SUBSYSTEM_ACCOUNT,
                event = EVENT_ADMIN_ACCOUNT_STATE,
                action,
                access_key = %MaskedAccessKey(access_key),
                result = "site_replication_hook_failed",
                error = ?err,
                "admin account state"
            );
        }
    })
}

/// Reject a new secret that would be useless or a no-op.
fn validate_new_secret_key(request: &ChangePasswordRequest) -> S3Result<()> {
    if !is_secret_key_valid(&request.new_secret_key) {
        return Err(s3::error(S3ErrorCode::InvalidArgument, "the new secret key is too short"));
    }

    if constant_time_eq(&request.current_secret_key, &request.new_secret_key) {
        return Err(s3::error(
            S3ErrorCode::InvalidArgument,
            "the new secret key must differ from the current one",
        ));
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::server::ADMIN_PREFIX;

    #[tokio::test]
    async fn account_rejects_target_identities_and_unimplemented_views() {
        use crate::admin::operation::test_support::TestRequest;
        for query in [
            "target=other",
            "accessKey=root",
            "view=FULL",
            "view=SESSION&view=BASIC",
            "view=SESSION&target=other",
            "view=BASIC&view=BASIC",
            "view=BASIC&target=other",
        ] {
            let uri = format!("{ADMIN_PREFIX}/v5/account?{query}")
                .parse::<http::Uri>()
                .expect("test URI");
            let error = GetAccountV5Handler
                .call(TestRequest::new(Method::GET, uri).build(), Params::new())
                .await
                .expect_err("only the caller's supported account views are available");
            assert_eq!(error.code(), &S3ErrorCode::InvalidArgument);
        }
    }

    #[tokio::test]
    async fn basic_account_does_not_borrow_a_different_servers_identity() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::ServerContextSlot;
        let req = TestRequest::new(Method::GET, "/rustfs/admin/v5/account?view=BASIC")
            .extension(ServerContextSlot::new())
            .credentials("account-user", "test-account-secret", None)
            .build();
        let err = GetAccountV5Handler
            .call(req, Params::new())
            .await
            .expect_err("unready server");
        assert_eq!(err.code(), &S3ErrorCode::ServiceUnavailable);
    }

    #[tokio::test]
    async fn change_own_password_without_a_secret_key_is_access_denied() {
        let req = crate::admin::operation::test_support::TestRequest::new(
            Method::POST,
            format!("{ADMIN_PREFIX}/v3/change-own-password")
                .parse::<http::Uri>()
                .expect("uri"),
        )
        .credentials_without_secret("account-user", None)
        .build();
        let err = ChangeOwnPasswordHandler::Compatible
            .call(req, Params::new())
            .await
            .expect_err("a credential without a secret key cannot rotate its password");
        assert_eq!(err.code(), &S3ErrorCode::AccessDenied);
    }
    use rustfs_madmin::account::{AccountMutability, CredentialsSource};

    #[test]
    fn self_account_info_response_adds_oidc_display_fields_without_changing_base_type() {
        let mut response = SelfAccountInfoResponse {
            account: SelfAccountInfo {
                access_key: "virtual-parent".to_string(),
                identity_type: IdentityType::Sts,
                session_access_key: Some("temporary-key".to_string()),
                is_admin: false,
                status: "enabled".to_string(),
                member_of: Vec::new(),
                policies: Vec::new(),
                credentials_source: CredentialsSource::Iam,
                mutable: AccountMutability::default(),
                mfa: AccountMfaSummary::default(),
            },
            profile: OidcProfileFields {
                username: Some("oidc-user".to_string()),
                email: Some("oidc-user@example.test".to_string()),
                display_name: Some("OIDC User".to_string()),
                picture: Some("https://idp.example.test/oidc-user.png".to_string()),
            },
        };

        let value = serde_json::to_value(&response).expect("serialize account response");
        assert_eq!(value["access_key"], "virtual-parent");
        assert_eq!(value["username"], "oidc-user");
        assert_eq!(value["email"], "oidc-user@example.test");
        assert_eq!(value["display_name"], "OIDC User");
        assert_eq!(value["picture"], "https://idp.example.test/oidc-user.png");

        response.profile = OidcProfileFields::default();
        let legacy_shape = serde_json::to_value(&response).expect("serialize account response without OIDC fields");
        for key in ["username", "email", "display_name", "picture"] {
            assert!(!legacy_shape.as_object().unwrap().contains_key(key), "{key} must be omitted");
        }
    }

    fn change_request(current: &str, new: &str) -> ChangePasswordRequest {
        ChangePasswordRequest {
            current_secret_key: current.to_string(),
            new_secret_key: new.to_string(),
        }
    }

    #[test]
    fn new_secret_key_must_meet_the_length_floor() {
        // Same floor the IAM layer enforces, checked here so the caller gets a
        // useful message instead of a generic IAM error.
        let err = validate_new_secret_key(&change_request("old-secret-key", "short")).expect_err("must reject");
        assert!(err.to_string().contains("too short"), "{err}");
    }

    #[test]
    fn new_secret_key_must_differ_from_the_current_one() {
        let err = validate_new_secret_key(&change_request("same-secret-key", "same-secret-key")).expect_err("must reject");
        assert!(err.to_string().contains("must differ"), "{err}");
    }

    #[test]
    fn a_valid_rotation_passes_validation() {
        validate_new_secret_key(&change_request("old-secret-key", "new-secret-key")).expect("must accept");
    }

    #[test]
    fn rotation_item_takes_the_peer_create_path_and_preserves_status() {
        let ts = OffsetDateTime::now_utc();
        let item = secret_key_rotation_item("rotated-user", "new-secret-key", AccountStatus::Disabled, ts);

        assert_eq!(item.r#type, "iam-user");
        assert_eq!(item.updated_at, Some(ts));
        assert!(item.api_version.is_some());

        let user = item.iam_user.expect("iam-user payload");
        assert_eq!(user.access_key, "rotated-user");
        assert!(!user.is_delete_req);

        let req = user.user_req.expect("user_req payload");
        // A non-empty secret is what routes the peer through create-user
        // instead of the status-only path.
        assert_eq!(req.secret_key, "new-secret-key");
        // Policy must stay unset so the peer's policy mapping is untouched.
        assert!(req.policy.is_none());
        // A disabled account must stay disabled on the peer.
        assert_eq!(req.status, AccountStatus::Disabled);
    }

    #[test]
    fn both_rotation_handlers_broadcast_after_revoking_sessions() {
        let src = include_str!("account.rs");
        // Session revocation now runs inside the IAM rotation call, under the
        // per-key mutation lock, so the handler must reach that call before it
        // broadcasts the new secret to peer sites.
        for (marker, rotation) in [
            ("impl Operation for ChangeOwnPasswordHandler", "change_own_secret_key("),
            ("impl Operation for SetUserSecretKeyHandler", "rotate_user_secret_key("),
        ] {
            let start = src.find(marker).expect("handler should exist");
            let block = &src[start..];
            let block = &block[..block.find("\n}\n").expect("handler block end")];
            let revoke = block
                .find(rotation)
                .expect("handler must rotate through the IAM call that revokes sessions");
            assert!(
                !block.contains("revoke_sts_sessions_for_parent"),
                "{marker}: revocation belongs to the locked IAM rotation, not a separate handler step"
            );
            let broadcast = block
                .find("broadcast_secret_key_rotation(")
                .expect("handler must broadcast the rotation to peer sites");
            assert!(revoke < broadcast, "{marker}: peer broadcast must not delay the local session revocation");
        }
    }

    #[test]
    fn self_account_info_absorbs_only_absent_iam_records() {
        assert!(is_absent_identity_record(&IamError::NoSuchUser("federated".to_string())));
        assert!(is_absent_identity_record(&IamError::ConfigNotFound));
        assert!(is_absent_identity_record(&IamError::IAMActionNotAllowed));
        assert!(!is_absent_identity_record(&IamError::StringError("backend offline".to_string())));

        assert!(is_absent_policy_record(&IamError::NoSuchPolicy));
        assert!(is_absent_policy_record(&IamError::NoSuchUser("federated".to_string())));
        assert!(is_absent_policy_record(&IamError::ConfigNotFound));
        assert!(is_absent_policy_record(&IamError::IAMActionNotAllowed));
        assert!(!is_absent_policy_record(&IamError::StringError("backend offline".to_string())));
    }

    #[test]
    fn route_constants_stay_under_the_admin_prefix() {
        // The constants spell the full path so registration has a single source
        // of truth; this pins them to the prefix the router canonicalises on.
        assert!(ACCOUNT_INFO_ROUTE.starts_with(ADMIN_PREFIX));
        assert!(ACCOUNT_PASSWORD_ROUTE.starts_with(ADMIN_PREFIX));
    }

    #[test]
    fn routes_are_registered_under_the_admin_prefix() {
        let mut router: S3Router<AdminOperation> = S3Router::new(false);
        register_account_route(&mut router).expect("register account routes");

        assert!(router.contains_route(Method::GET, ACCOUNT_INFO_ROUTE));
        assert!(router.contains_route(Method::POST, ACCOUNT_PASSWORD_ROUTE));
    }

    #[tokio::test]
    #[serial_test::serial]
    async fn self_account_info_uses_sts_policy_db_get_for_sts_identity() {
        use crate::admin::operation::test_support::TestRequest;
        use crate::admin::runtime_sources::{AppContext, IamInterface, KmsInterface, ServerContextSlot};
        use rustfs_credentials::Credentials;
        use rustfs_iam::store::{Store as _, object::ObjectStore};
        use rustfs_kms::KmsServiceManager;
        use rustfs_policy::auth::get_new_credentials_with_metadata;
        use std::collections::HashMap;
        use std::sync::Arc;

        struct ReadyIam(Arc<rustfs_iam::sys::IamSys<ObjectStore>>);
        impl IamInterface for ReadyIam {
            fn handle(&self) -> Arc<rustfs_iam::sys::IamSys<ObjectStore>> {
                Arc::clone(&self.0)
            }
            fn is_ready(&self) -> bool {
                true
            }
        }

        struct TestKms;
        impl KmsInterface for TestKms {
            fn handle(&self) -> Arc<KmsServiceManager> {
                Arc::new(KmsServiceManager::new())
            }
        }

        let (_dir, _paths, store) = crate::app::gating_test_env::isolated_multi_pool_ecstore().await;
        ObjectStore::new(store.clone())
            .save_iam_config(
                serde_json::json!({"version": 1}),
                format!("{}/format.json", *rustfs_iam::store::object::IAM_CONFIG_PREFIX),
            )
            .await
            .expect("seed IAM format");
        let iam = rustfs_iam::build_iam_sys(store.clone()).await.expect("init IAM");
        let context = Arc::new(AppContext::new(store, Arc::new(ReadyIam(Arc::clone(&iam))), Arc::new(TestKms)));
        let root_secret = "account-sts-root-secret";
        let root_cred = Credentials {
            access_key: "account-sts-root".to_string(),
            secret_key: root_secret.to_string(),
            status: "on".to_string(),
            ..Default::default()
        };
        assert!(context.publish_action_credentials(root_cred.clone()));

        let policy: rustfs_policy::policy::Policy = serde_json::from_str(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:*"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("parse sts policy");
        iam.set_policy("sts-self-policy", policy).await.expect("create sts policy");

        let parent = "oidc:test-idp:user-123";
        let claims = HashMap::from([
            ("iss".to_string(), serde_json::json!("rustfs-oidc")),
            ("oidc_provider".to_string(), serde_json::json!("test-idp")),
            ("sub".to_string(), serde_json::json!("user-123")),
            ("parent".to_string(), serde_json::json!(parent)),
            (
                "exp".to_string(),
                serde_json::json!((OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp()),
            ),
        ]);
        let mut sts_cred = get_new_credentials_with_metadata(&claims, root_secret).expect("mint temporary STS credentials");
        sts_cred.parent_user = parent.to_string();
        rustfs_iam::sys::with_scoped_root_credentials(Some(root_cred.clone()), async {
            iam.set_temp_user(&sts_cred.access_key, &sts_cred, Some("sts-self-policy"))
                .await
                .expect("persist STS session with STS policy mapping");
        })
        .await;

        let slot = ServerContextSlot::new();
        assert!(slot.install(Arc::clone(&context)));
        let req = TestRequest::new(Method::GET, ACCOUNT_INFO_ROUTE)
            .credentials(&sts_cred.access_key, &sts_cred.secret_key, Some(&sts_cred.session_token))
            .extension(slot.clone())
            .body(rustfs_s3_types::Body::empty())
            .build();

        let response = rustfs_iam::sys::with_scoped_root_credentials(
            Some(root_cred.clone()),
            crate::runtime_sources::with_test_global_app_context(Arc::clone(&context), async {
                SelfAccountInfoHandler {}.call(req, Params::new()).await
            }),
        )
        .await
        .expect("SelfAccountInfoHandler must succeed for STS identity");
        let (status, _headers, resp_body) = response.into_parts();
        assert_eq!(status, StatusCode::OK);
        let body = crate::admin::utils::read_compatible_admin_body(
            resp_body,
            MAX_ADMIN_REQUEST_BODY_SIZE,
            ACCOUNT_INFO_ROUTE,
            &sts_cred.secret_key,
        )
        .await
        .expect("decode account info response");
        let parsed: serde_json::Value = serde_json::from_slice(&body).expect("parse account info json");
        let policies: Vec<&str> = parsed["policies"]
            .as_array()
            .expect("policies array")
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(
            policies.contains(&"sts-self-policy"),
            "IdentityType::Sts must resolve STS policies via sts_policy_db_get; got {policies:?}"
        );

        // Builtin IAM user signed in via STS without an explicit STS mapping must still retain its regular IAM policies.
        let regular_policy: rustfs_policy::policy::Policy = serde_json::from_str(
            r#"{"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":["s3:GetObject"],"Resource":["arn:aws:s3:::*"]}]}"#,
        )
        .expect("parse regular policy");
        iam.set_policy("regular-self-policy", regular_policy)
            .await
            .expect("create regular policy");
        iam.create_user(
            "builtin-sts-user",
            &AddOrUpdateUserReq {
                secret_key: "builtin-sts-user-secret".to_string(),
                policy: None,
                status: AccountStatus::Enabled,
            },
        )
        .await
        .expect("create builtin user");
        iam.policy_db_set("builtin-sts-user", rustfs_iam::store::UserType::Reg, false, "regular-self-policy")
            .await
            .expect("attach regular policy");
        let builtin_parent_cred = Credentials {
            access_key: "builtin-sts-user".to_string(),
            secret_key: "builtin-sts-user-secret".to_string(),
            status: "on".to_string(),
            ..Default::default()
        };
        let builtin_claims = HashMap::from([
            ("parent".to_string(), serde_json::json!("builtin-sts-user")),
            (
                "exp".to_string(),
                serde_json::json!((OffsetDateTime::now_utc() + time::Duration::hours(1)).unix_timestamp()),
            ),
        ]);
        let mut builtin_sts_cred =
            get_new_credentials_with_metadata(&builtin_claims, root_secret).expect("mint builtin STS session");
        builtin_sts_cred.parent_user = "builtin-sts-user".to_string();
        rustfs_iam::sys::with_scoped_root_credentials(Some(root_cred.clone()), async {
            iam.set_temp_user_from_parent(&builtin_sts_cred, &builtin_parent_cred)
                .await
                .expect("persist builtin STS session");
        })
        .await;
        let req2 = TestRequest::new(Method::GET, ACCOUNT_INFO_ROUTE)
            .credentials(
                &builtin_sts_cred.access_key,
                &builtin_sts_cred.secret_key,
                Some(&builtin_sts_cred.session_token),
            )
            .extension(slot)
            .body(rustfs_s3_types::Body::empty())
            .build();
        let response2 = rustfs_iam::sys::with_scoped_root_credentials(
            Some(root_cred),
            crate::runtime_sources::with_test_global_app_context(Arc::clone(&context), async {
                SelfAccountInfoHandler {}.call(req2, Params::new()).await
            }),
        )
        .await
        .expect("SelfAccountInfoHandler must succeed for builtin STS session");
        let (status2, _headers2, resp_body2) = response2.into_parts();
        assert_eq!(status2, StatusCode::OK);
        let body2 = crate::admin::utils::read_compatible_admin_body(
            resp_body2,
            MAX_ADMIN_REQUEST_BODY_SIZE,
            ACCOUNT_INFO_ROUTE,
            &builtin_sts_cred.secret_key,
        )
        .await
        .expect("decode builtin STS account info response");
        let parsed2: serde_json::Value = serde_json::from_slice(&body2).expect("parse builtin STS account info json");
        let policies2: Vec<&str> = parsed2["policies"]
            .as_array()
            .expect("policies array")
            .iter()
            .filter_map(|v| v.as_str())
            .collect();
        assert!(
            policies2.contains(&"regular-self-policy"),
            "builtin user STS session must still resolve regular IAM policies; got {policies2:?}"
        );
    }
}
